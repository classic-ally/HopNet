use super::types::{NewUser, UpdateUserOnboardingPayload, UpdateUserProfilePayload};
use crate::{
    db::{
        DatabaseError, roots,
        users::{insert_user_tx, update_user_onboarding_tx, update_user_profile_tx},
    },
    handlers::{HandlerCtx, HandlerResult, TransactionHandler, TxMeta},
    rekey::handlers::install_root_generation,
};

use hopnet_storage::groups;

/// Store someone new with the root generation they start on. Generation 0
/// ends at once: nothing is sealed to it, and nothing may be.
pub fn insert_new_user(
    db_tx: &rusqlite::Transaction,
    new: NewUser,
    height: u64,
) -> Result<i32, DatabaseError> {
    let user_id = insert_user_tx(db_tx, new.user)?;
    install_root_generation(db_tx, user_id, new.root, height)?;
    roots::retire_generation(db_tx, user_id, 0, height)?;
    Ok(user_id)
}

pub struct InsertUserHandler;

impl TransactionHandler for InsertUserHandler {
    fn name(&self) -> &'static str {
        "insert_user"
    }

    fn process(
        &self,
        tx: &TxMeta<'_>,
        _execute: bool,
        ctx: &HandlerCtx<'_>,
        db_tx: &rusqlite::Transaction<'_>,
    ) -> HandlerResult {
        let (payload, _) = bincode::serde::decode_from_slice::<
            crate::users::types::InsertUserPayload,
            _,
        >(tx.payload, bincode::config::standard())
        .map_err(|_| DatabaseError::InvalidPayload)?;

        // Anyone signed in may add someone; a node on its own may not.
        tx.user_id.ok_or(DatabaseError::AuthorizationError)?;

        // The grant must be of the newest mesh key, to the new user's own key:
        // any other would strand the member outside all-users blobs. One made
        // just before the mesh key rotated is refused; the creator retries.
        let mesh_key = groups::newest_key(db_tx, &groups::GroupRef::mesh())
            .map_err(|e| DatabaseError::of_storage(e, DatabaseError::RecallError))?
            .ok_or(DatabaseError::InvalidPayload)?;
        if payload.mesh_grant.group_key != mesh_key.public_key.key_id()
            || payload.mesh_grant.grant.recipient() != payload.new.root.kem_key.key_id()
        {
            return Err(DatabaseError::InvalidPayload);
        }

        insert_new_user(db_tx, payload.new, ctx.height)?;
        groups::insert_grant(db_tx, &payload.mesh_grant)
            .map_err(|e| DatabaseError::of_storage(e, DatabaseError::InsertError))?;
        Ok(())
    }
}

inventory::submit! {
    &InsertUserHandler as &dyn TransactionHandler
}

pub struct UpdateUserProfileHandler;

impl TransactionHandler for UpdateUserProfileHandler {
    fn name(&self) -> &'static str {
        "update_user_profile"
    }

    fn process(
        &self,
        tx: &TxMeta<'_>,
        _execute: bool,
        _ctx: &HandlerCtx<'_>,
        db_tx: &rusqlite::Transaction<'_>,
    ) -> HandlerResult {
        let (payload, _) = bincode::serde::decode_from_slice::<UpdateUserProfilePayload, _>(
            tx.payload,
            bincode::config::standard(),
        )
        .map_err(|_| DatabaseError::InvalidPayload)?;

        // Authorization: must be the authenticated user
        let user_id = tx.user_id.ok_or(DatabaseError::AuthorizationError)?;
        if user_id != payload.user_id {
            return Err(DatabaseError::AuthorizationError);
        }

        // Validation: user exists
        db_tx
            .query_row(
                "SELECT 1 FROM users WHERE user_id = ?",
                [payload.user_id],
                |_| Ok(()),
            )
            .map_err(|_| DatabaseError::NotFound)?;

        // Validation: name fields <= 32 chars
        if let Some(Some(ref name)) = payload.first_name
            && name.len() > 32
        {
            return Err(DatabaseError::InvalidPayload);
        }
        if let Some(Some(ref name)) = payload.last_name
            && name.len() > 32
        {
            return Err(DatabaseError::InvalidPayload);
        }

        // Validation: avatar <= 128KB
        if let Some(Some(ref bytes)) = payload.avatar {
            tracing::debug!("Avatar payload size: {} bytes", bytes.len());
            if bytes.len() > 128_000 {
                tracing::warn!("Avatar rejected: {} bytes exceeds 128KB limit", bytes.len());
                return Err(DatabaseError::InvalidPayload);
            }
        }

        update_user_profile_tx(
            db_tx,
            payload.user_id,
            payload.first_name.as_ref().map(|v| v.as_deref()),
            payload.last_name.as_ref().map(|v| v.as_deref()),
            payload.avatar.as_ref().map(|v| v.as_deref()),
        )?;

        Ok(())
    }
}

inventory::submit! {
    &UpdateUserProfileHandler as &dyn TransactionHandler
}

pub struct UpdateUserOnboardingHandler;

impl TransactionHandler for UpdateUserOnboardingHandler {
    fn name(&self) -> &'static str {
        "update_user_onboarding"
    }

    fn process(
        &self,
        tx: &TxMeta<'_>,
        _execute: bool,
        _ctx: &HandlerCtx<'_>,
        db_tx: &rusqlite::Transaction<'_>,
    ) -> HandlerResult {
        let (payload, _) = bincode::serde::decode_from_slice::<UpdateUserOnboardingPayload, _>(
            tx.payload,
            bincode::config::standard(),
        )
        .map_err(|_| DatabaseError::InvalidPayload)?;

        // Authorization: must be the authenticated user
        let user_id = tx.user_id.ok_or(DatabaseError::AuthorizationError)?;
        if user_id != payload.user_id {
            return Err(DatabaseError::AuthorizationError);
        }

        // Validation: user exists
        db_tx
            .query_row(
                "SELECT 1 FROM users WHERE user_id = ?",
                [payload.user_id],
                |_| Ok(()),
            )
            .map_err(|_| DatabaseError::NotFound)?;

        update_user_onboarding_tx(db_tx, &payload)?;
        Ok(())
    }
}

inventory::submit! {
    &UpdateUserOnboardingHandler as &dyn TransactionHandler
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::consensus::tests::create_test_app_state;
    use crate::db::roots::PassphraseUnlock;
    use crate::db::users::get_user_by_userid_conn;
    use crate::users::types::InsertUserPayload;
    use hopnet_crypto::{Custody, GroupCustody, GroupKind, KemSuite, UserCustody};
    use hopnet_projection::user_keys;

    fn insert(conn: &mut rusqlite::Connection, payload: &InsertUserPayload) -> HandlerResult {
        insert_by(Some(0), conn, payload)
    }

    fn insert_by(
        user_id: Option<i32>,
        conn: &mut rusqlite::Connection,
        payload: &InsertUserPayload,
    ) -> HandlerResult {
        let payload = bincode::serde::encode_to_vec(payload, bincode::config::standard()).unwrap();
        let meta = TxMeta {
            function: "insert_user",
            payload: &payload,
            submitter_node: 1,
            user_id,
            user_key: None,
        };
        let ctx = HandlerCtx {
            fragments_dir: "",
            node_id: Some(1),
            height: 10,
            notifier: &hopnet_projection::NullNotifier,
            work: &hopnet_projection::NullScheduler,
        };
        let tx = conn.transaction().unwrap();
        InsertUserHandler.process(&meta, true, &ctx, &tx)?;
        tx.commit().unwrap();
        Ok(())
    }

    // Impact: whoever joins from now on must never have anything sealed to a
    // key a quantum computer can break.
    // Should: store someone new on a hybrid key, opened by their passphrase
    // alone, and holding the mesh key.
    // Should not: take a request no user signed, leave their classical key
    // usable, take someone without a hybrid one, or take a grant of the mesh
    // key for another key of theirs.
    #[test]
    fn new_users_start_on_a_hybrid_key() {
        let state = create_test_app_state();
        let mut conn = state.db_pool.get().unwrap();
        conn.execute(
            "INSERT OR REPLACE INTO sequences (name, next_id) VALUES ('users', 5)",
            [],
        )
        .unwrap();
        let mesh = GroupCustody::generate(GroupKind::Mesh, KemSuite::XWing768V1);
        let mesh_key = mesh.public_key();
        groups::insert_key(&conn, &groups::GroupRef::mesh(), 0, &mesh_key, 0).unwrap();

        let identity = UserCustody::generate();
        let (new, _) = NewUser::mint("ann".into(), &identity, "words").unwrap();
        let good = InsertUserPayload {
            mesh_grant: hopnet_storage::GroupGrant {
                group_key: mesh_key.key_id(),
                grant: mesh.grant_to(&new.root.kem_key).unwrap(),
            },
            new,
        };
        let invalid = Err(DatabaseError::InvalidPayload);
        let mut classical = good.clone();
        classical.new.root.kem_key = UserCustody::generate().kem_key();
        assert_eq!(insert(&mut conn, &classical), invalid);
        let mut to_identity = good.clone();
        let kind = GroupKind::Mesh;
        to_identity.mesh_grant.grant = hopnet_crypto::seal(
            &kind.domain(),
            &kind.grant_id(&mesh_key),
            &hopnet_crypto::SymKey::generate(),
            &identity.kem_key(),
        )
        .unwrap();
        assert_eq!(insert(&mut conn, &to_identity), invalid);
        assert_eq!(
            insert_by(None, &mut conn, &good),
            Err(DatabaseError::AuthorizationError)
        );
        assert_eq!(insert(&mut conn, &good), Ok(()));

        let user = get_user_by_userid_conn(&conn, 5).unwrap().unwrap();
        let custody = PassphraseUnlock::load(&conn, &user)
            .unwrap()
            .open("words")
            .unwrap();
        assert_eq!(custody.kem_key(), good.new.root.kem_key);
        assert_eq!(
            user_keys::kem_key_ids(&conn, 5).unwrap(),
            [good.new.root.kem_key.key_id()]
        );
        assert_eq!(custody.key_ids().len(), 1);
        let opened = GroupCustody::open(kind, &custody, &good.mesh_grant.grant, &mesh_key);
        assert_eq!(opened.unwrap().public_key(), mesh_key);
    }

    #[test]
    fn test_profile_payload_roundtrip_with_avatar() {
        // Simulate a realistic avatar: 256x256 JPEG encoded image
        let img = image::RgbImage::from_fn(256, 256, |x, y| {
            image::Rgb([(x % 256) as u8, (y % 256) as u8, ((x + y) % 256) as u8])
        });
        let dynamic = image::DynamicImage::ImageRgb8(img);
        let mut buf = std::io::Cursor::new(Vec::new());
        let encoder = image::codecs::jpeg::JpegEncoder::new_with_quality(&mut buf, 85);
        dynamic.write_with_encoder(encoder).unwrap();
        let jpeg_bytes = buf.into_inner();

        println!("Generated 256x256 JPEG avatar: {} bytes", jpeg_bytes.len());
        assert!(
            jpeg_bytes.len() < 128_000,
            "JPEG avatar {} bytes exceeds 128KB handler limit",
            jpeg_bytes.len()
        );

        let payload = UpdateUserProfilePayload {
            user_id: 1,
            first_name: Some(Some("Alice".to_string())),
            last_name: Some(None), // clear last name
            avatar: Some(Some(jpeg_bytes.clone())),
        };

        // Encode then decode — this is the exact path the consensus handler takes
        let encoded = bincode::serde::encode_to_vec(&payload, bincode::config::standard()).unwrap();
        let (decoded, _) = bincode::serde::decode_from_slice::<UpdateUserProfilePayload, _>(
            &encoded,
            bincode::config::standard(),
        )
        .unwrap();

        assert_eq!(decoded.user_id, 1);
        assert_eq!(decoded.first_name, Some(Some("Alice".to_string())));
        assert_eq!(decoded.last_name, Some(None));
        assert_eq!(
            decoded.avatar.as_ref().unwrap().as_ref().unwrap().len(),
            jpeg_bytes.len()
        );
    }

    #[test]
    fn test_avatar_resize_pipeline() {
        // Simulate the full route pipeline: large input image → resize → JPEG
        let large_img = image::RgbImage::from_fn(2048, 1536, |x, y| {
            image::Rgb([
                ((x * 7 + y * 3) % 256) as u8,
                ((x * 11 + y * 5) % 256) as u8,
                ((x * 13 + y * 17) % 256) as u8,
            ])
        });

        // Encode as PNG (what the frontend canvas toBlob produces)
        let mut png_buf = std::io::Cursor::new(Vec::new());
        large_img
            .write_to(&mut png_buf, image::ImageFormat::Png)
            .unwrap();
        let png_bytes = png_buf.into_inner();
        println!("Input PNG: {} bytes ({}x{})", png_bytes.len(), 2048, 1536);

        // Server-side pipeline: decode → resize → JPEG (matches put_avatar route)
        let img = image::load_from_memory(&png_bytes).unwrap();
        let resized = img.resize_to_fill(256, 256, image::imageops::FilterType::Lanczos3);

        let mut jpeg_buf = std::io::Cursor::new(Vec::new());
        let encoder = image::codecs::jpeg::JpegEncoder::new_with_quality(&mut jpeg_buf, 85);
        resized.write_with_encoder(encoder).unwrap();
        let jpeg_bytes = jpeg_buf.into_inner();
        println!("Output JPEG: {} bytes (256x256)", jpeg_bytes.len());

        assert!(
            jpeg_bytes.len() < 128_000,
            "Resized avatar JPEG {} bytes exceeds 128KB handler limit",
            jpeg_bytes.len()
        );

        // Verify it round-trips through the consensus payload
        let payload = UpdateUserProfilePayload {
            user_id: 42,
            first_name: None,
            last_name: None,
            avatar: Some(Some(jpeg_bytes)),
        };
        let encoded = bincode::serde::encode_to_vec(&payload, bincode::config::standard()).unwrap();
        let (decoded, _) = bincode::serde::decode_from_slice::<UpdateUserProfilePayload, _>(
            &encoded,
            bincode::config::standard(),
        )
        .unwrap();
        assert!(!decoded.avatar.unwrap().unwrap().is_empty());
    }

    #[test]
    fn test_onboarding_payload_roundtrip() {
        let payload = UpdateUserOnboardingPayload {
            user_id: 7,
            set_flags: hopnet_common::OnboardingFlags::IMPORT_OFFERED
                | hopnet_common::OnboardingFlags::IMPORT_COMPLETED,
            clear_flags: hopnet_common::OnboardingFlags::NONE,
        };
        let encoded = bincode::serde::encode_to_vec(&payload, bincode::config::standard()).unwrap();
        let (decoded, _) = bincode::serde::decode_from_slice::<UpdateUserOnboardingPayload, _>(
            &encoded,
            bincode::config::standard(),
        )
        .unwrap();
        assert_eq!(decoded.user_id, 7);
        assert_eq!(decoded.set_flags.raw(), 0b11);
        assert_eq!(decoded.clear_flags.raw(), 0);
    }

    #[test]
    fn test_onboarding_flag_iter_collect() {
        use hopnet_common::{OnboardingFlag, OnboardingFlags};
        let flags: OnboardingFlags = vec![
            OnboardingFlag::ImportOffered,
            OnboardingFlag::ImportCompleted,
        ]
        .into_iter()
        .collect();
        assert_eq!(flags.raw(), 0b11);
        let empty: OnboardingFlags = std::iter::empty::<OnboardingFlag>().collect();
        assert_eq!(empty, OnboardingFlags::NONE);
    }

    #[test]
    fn test_profile_payload_no_change_fields() {
        // All None = no changes — should round-trip cleanly
        let payload = UpdateUserProfilePayload {
            user_id: 5,
            first_name: None,
            last_name: None,
            avatar: None,
        };
        let encoded = bincode::serde::encode_to_vec(&payload, bincode::config::standard()).unwrap();
        let (decoded, _) = bincode::serde::decode_from_slice::<UpdateUserProfilePayload, _>(
            &encoded,
            bincode::config::standard(),
        )
        .unwrap();
        assert_eq!(decoded.user_id, 5);
        assert!(decoded.first_name.is_none());
        assert!(decoded.avatar.is_none());
    }
}

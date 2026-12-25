use super::types::{RegisterDevicePayload, RevokeDevicePayload};
use crate::{
    db::{
        DatabaseError,
        devices::{delete_device_token_tx, insert_device_token_tx},
        roots::newest_generation,
    },
    handlers::{HandlerCtx, HandlerResult, TransactionHandler, TxMeta},
};

/// Handler for register_device consensus transactions
pub struct RegisterDeviceHandler;

impl TransactionHandler for RegisterDeviceHandler {
    fn name(&self) -> &'static str {
        "register_device"
    }

    fn process(
        &self,
        tx: &TxMeta<'_>,
        _execute: bool,
        _ctx: &HandlerCtx<'_>,
        db_tx: &rusqlite::Transaction<'_>,
    ) -> HandlerResult {
        let (payload, _) = bincode::serde::decode_from_slice::<RegisterDevicePayload, _>(
            tx.payload,
            bincode::config::standard(),
        )
        .map_err(|_| DatabaseError::InvalidPayload)?;

        // Authorization: user in transaction must match payload user_id
        if let Some(user_id) = tx.user_id {
            if payload.user_id != user_id {
                tracing::warn!(
                    "Authorization failed: user {} attempted to register device for user {}",
                    user_id,
                    payload.user_id
                );
                return Err(DatabaseError::AuthorizationError);
            }
        } else {
            tracing::warn!("Authorization failed: register_device requires user authentication");
            return Err(DatabaseError::AuthorizationError);
        }

        // A device paired with an older root could not open what is sealed to
        // the user now, and would outlive the passphrase change.
        if payload.root_generation != newest_generation(db_tx, payload.user_id)? {
            tracing::warn!(
                "register_device: root generation {} of user {} is not the newest",
                payload.root_generation,
                payload.user_id
            );
            return Err(DatabaseError::ValidationError);
        }

        insert_device_token_tx(
            db_tx,
            &payload.id,
            payload.user_id,
            &payload.api_key_hash,
            &payload.encrypted_device_name,
            &payload.wrapped_user_key,
            payload.root_generation,
        )?;

        Ok(())
    }
}

inventory::submit! {
    &RegisterDeviceHandler as &dyn TransactionHandler
}

/// Handler for revoke_device consensus transactions
pub struct RevokeDeviceHandler;

impl TransactionHandler for RevokeDeviceHandler {
    fn name(&self) -> &'static str {
        "revoke_device"
    }

    fn process(
        &self,
        tx: &TxMeta<'_>,
        _execute: bool,
        _ctx: &HandlerCtx<'_>,
        db_tx: &rusqlite::Transaction<'_>,
    ) -> HandlerResult {
        let (payload, _) = bincode::serde::decode_from_slice::<RevokeDevicePayload, _>(
            tx.payload,
            bincode::config::standard(),
        )
        .map_err(|_| DatabaseError::InvalidPayload)?;

        // Authorization: user in transaction must match payload user_id
        if let Some(user_id) = tx.user_id {
            if payload.user_id != user_id {
                tracing::warn!(
                    "Authorization failed: user {} attempted to revoke device for user {}",
                    user_id,
                    payload.user_id
                );
                return Err(DatabaseError::AuthorizationError);
            }
        } else {
            tracing::warn!("Authorization failed: revoke_device requires user authentication");
            return Err(DatabaseError::AuthorizationError);
        }

        hopnet_photos::db::photos::delete_ingress_responsibility_of_device(
            db_tx,
            payload.user_id,
            &payload.device_id,
        )?;
        // Idempotent delete - succeeds even if device doesn't exist
        delete_device_token_tx(db_tx, &payload.device_id, payload.user_id)?;

        Ok(())
    }
}

inventory::submit! {
    &RevokeDeviceHandler as &dyn TransactionHandler
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::consensus::dispatch::process_transaction;
    use crate::consensus::tests::{
        MockNode, MockUser, create_test_app_state, custody_of, insert_test_user,
    };
    use crate::consensus::types::Transaction;
    use crate::db::CustomUUID;

    // Impact: the responsibility row names the device by foreign key, so the
    // delete failed and a device that ingests photos could not be revoked.
    // Should: revoke a device that is responsible for photo ingress, and give
    // up that responsibility with it.
    // Should not: touch another device's responsibility.
    #[test]
    fn a_device_responsible_for_ingress_can_be_revoked() {
        let app_state = create_test_app_state();
        let (node, user) = (MockNode::new(0), MockUser::new(100));
        let (revoked, kept) = (CustomUUID::new(None), CustomUUID::new(None));
        let mut conn = app_state.db_pool.get().unwrap();
        for (user_id, device) in [(100, &revoked), (101, &kept)] {
            insert_test_user(&conn, user_id);
            conn.execute(
                "INSERT INTO device_tokens
                     (id, user_id, api_key_hash, encrypted_device_name, wrapped_user_key)
                 VALUES (?1, ?2, x'00', '', x'00')",
                rusqlite::params![device, user_id],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO photo_ingress_responsibility (user_id, device_id, operation_id)
                 VALUES (?1, ?2, 'op')",
                rusqlite::params![user_id, device],
            )
            .unwrap();
        }

        let payload = bincode::serde::encode_to_vec(
            &RevokeDevicePayload {
                device_id: revoked.clone(),
                user_id: 100,
            },
            bincode::config::standard(),
        )
        .unwrap();
        let tx = Transaction::new_with_user(
            &node.chain_id(),
            "revoke_device".to_string(),
            payload,
            node.node_id,
            &node.signing_key,
            100,
            &custody_of(&user.signing_key),
        )
        .unwrap();
        let db_tx = conn.transaction().unwrap();
        process_transaction(&tx, &app_state, true, 1, &db_tx).expect("revoke");

        let left: Vec<CustomUUID> = db_tx
            .prepare("SELECT device_id FROM photo_ingress_responsibility")
            .unwrap()
            .query_map([], |r| r.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(left, [kept]);
    }

    // Should: register a device holding the user's newest root.
    // Should not: register one holding a root the user has since replaced.
    #[test]
    fn a_device_is_registered_with_the_newest_root_only() {
        use crate::db::roots::tests::{IDENTITY, insert_user, rotate};

        let app_state = create_test_app_state();
        let node = MockNode::new(0);
        let custody = hopnet_crypto::UserCustody::from_keychain(&IDENTITY);
        let mut conn = app_state.db_pool.get().unwrap();
        let user_id = insert_user(&mut conn, &custody);
        rotate(&mut conn, user_id);
        let mut register = |root_generation: u32| {
            let payload = RegisterDevicePayload {
                id: CustomUUID::new(None),
                user_id,
                api_key_hash: crate::db::Blake3Hash::new(blake3::hash(b"")),
                encrypted_device_name: String::new(),
                wrapped_user_key: vec![],
                root_generation,
            };
            let tx = Transaction::new_with_user(
                &node.chain_id(),
                "register_device".to_string(),
                bincode::serde::encode_to_vec(&payload, bincode::config::standard()).unwrap(),
                node.node_id,
                &node.signing_key,
                user_id,
                &custody,
            )
            .unwrap();
            let db_tx = conn.transaction().unwrap();
            process_transaction(&tx, &app_state, true, 1, &db_tx)
        };
        assert!(register(0).is_err());
        register(1).expect("newest root");
    }
}

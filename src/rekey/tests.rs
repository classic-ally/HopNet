use hopnet_common::CustomUUID;
use hopnet_crypto::{Grant, GroupCustody, GroupKind, SymKey, UserCustody, WrapDomain, seal};
use hopnet_projection::{NullNotifier, NullScheduler};
use hopnet_storage::groups::GroupRef;
use hopnet_storage::{BlobAccess, GroupGrant, store};
use rusqlite::params;

use super::handlers::CreateRootGenerationPayload;
use super::routes::status;
use super::*;
use crate::consensus::tests::{create_test_app_state, insert_test_user};
use crate::db::roots;
use crate::db::roots::tests::{IDENTITY, ROTATED, insert_user, rotate, rotated_custody};
use crate::handlers::{HandlerCtx, HandlerResult, TransactionHandler, TxMeta};

const SENDER: i32 = 99;

fn submit(conn: &mut Connection, user_id: i32, payload: &GrantRewrapPayload) -> HandlerResult {
    process(conn, user_id, &handlers::GrantRewrapHandler, payload)
}

/// Decide a transaction of `user_id`'s with `payload`.
pub(super) fn process(
    conn: &mut Connection,
    user_id: i32,
    handler: &dyn TransactionHandler,
    payload: &impl serde::Serialize,
) -> HandlerResult {
    let payload = bincode::serde::encode_to_vec(payload, bincode::config::standard()).unwrap();
    process_bytes(conn, user_id, handler, &payload)
}

pub(super) fn process_bytes(
    conn: &mut Connection,
    user_id: i32,
    handler: &dyn TransactionHandler,
    payload: &[u8],
) -> HandlerResult {
    let meta = TxMeta {
        function: handler.name(),
        payload,
        submitter_node: 1,
        user_id: Some(user_id),
        user_key: None,
    };
    let ctx = HandlerCtx {
        fragments_dir: "",
        node_id: Some(1),
        height: 10,
        notifier: &NullNotifier,
        work: &NullScheduler,
    };
    let tx = conn.transaction().unwrap();
    handler.process(&meta, true, &ctx, &tx)?;
    tx.commit().unwrap();
    Ok(())
}

/// What the worker does, with each batch applied as soon as it is made.
pub(super) fn run_worker(conn: &mut Connection, user_id: i32, custody: UserCustody) {
    let ring = ring(conn, custody);
    for step in moves(conn, user_id, &ring).unwrap() {
        for holder in rekey::holders() {
            let mut skip = 0;
            while let Some((payload, unreadable)) =
                next_batch(conn, holder, &ring, &step, skip).unwrap()
            {
                skip += unreadable;
                submit(conn, user_id, &payload).unwrap();
            }
        }
    }
}

fn ring(conn: &Connection, custody: UserCustody) -> KeyRing {
    let ring = KeyRing::new(Arc::new(custody));
    ring.set_groups(groups::open_granted(conn, &**ring.user()).unwrap());
    ring
}

/// A blob whose key is granted to `to`.
fn add_blob(conn: &mut Connection, key: &SymKey, to: &PublicKeyBundle) -> CustomUUID {
    let id = CustomUUID::new(None);
    conn.execute(
        "INSERT INTO data_blocks (id, file_hash, fragment_count, added_bytes, file_size)
         VALUES (?1, X'00', 1, 0, 1)",
        [&id],
    )
    .unwrap();
    let grant = seal(&WrapDomain::BLOB, id.as_bytes(), key, to).unwrap();
    let tx = conn.transaction().unwrap();
    let access = BlobAccess {
        blob_id: id.clone(),
        grant,
    };
    store::apply_blob_access_add(&tx, &[access]).unwrap();
    tx.commit().unwrap();
    id
}

fn blob_grant(conn: &Connection, blob: &CustomUUID, to: &PublicKeyBundle) -> Option<Grant> {
    store::get_blob_access(conn, blob, &to.key_id())
        .unwrap()
        .map(|access| access.grant)
}

/// The mesh's key of `generation`, as strong as `member`'s.
fn add_group(conn: &Connection, generation: u32, member: &PublicKeyBundle) -> GroupCustody {
    let suite = member.suite().kem().unwrap();
    let group = GroupCustody::generate(GroupKind::Mesh, suite);
    groups::insert_key(conn, &GroupRef::mesh(), generation, &group.public_key(), 1).unwrap();
    let grant = GroupGrant {
        group_key: group.public_key().key_id(),
        grant: group.grant_to(member).unwrap(),
    };
    groups::insert_grant(conn, &grant).unwrap();
    group
}

/// A share of `blob` waiting for `recipient`, as `share_file` stores it.
fn add_share(
    conn: &mut Connection,
    blob: &CustomUUID,
    key: &SymKey,
    recipient: i32,
    to: &PublicKeyBundle,
) -> CustomUUID {
    let id = CustomUUID::new(None);
    let (display_name_grant, encrypted_display_name) =
        hopnet_drive::display_name::seal("notes.txt", &id, to).unwrap();
    let share = hopnet_drive::envelopes::ShareFilePayload {
        id: id.clone(),
        data_block_id: blob.clone(),
        sender_id: SENDER,
        recipient_id: recipient,
        file_access: BlobAccess {
            blob_id: blob.clone(),
            grant: seal(&WrapDomain::BLOB, blob.as_bytes(), key, to).unwrap(),
        },
        display_name_grant,
        encrypted_display_name,
    };
    let tx = conn.transaction().unwrap();
    hopnet_drive::db::shares::insert_incoming_share(&tx, &share).unwrap();
    tx.commit().unwrap();
    id
}

/// A photo of a library whose key is `key`, `user` a member of it and also
/// invited to it: every kind of grant photos stores, all to `to`.
fn add_library_photo(conn: &Connection, key: &SymKey, user: i32, to: &PublicKeyBundle) {
    let (library, photo) = (CustomUUID::new(None), CustomUUID::new(None));
    let grant = |domain, id: &CustomUUID| seal(domain, id.as_bytes(), key, to).unwrap();
    let library_grant = grant(&WrapDomain::PHOTO_LIBRARY, &library);
    conn.execute(
        "INSERT INTO shared_libraries VALUES (?1, X'00', X'00')",
        [&library],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO photos (id, library_id, uploaded_by, encrypted_metadata, metadata_nonce)
         VALUES (?1, ?2, ?3, X'00', X'00')",
        params![photo, library, user],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO shared_library_keys VALUES (?1, ?2, ?3)",
        params![library, to.key_id(), library_grant],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO shared_library_invites VALUES (?1, ?2, ?2, 'op', ?3)",
        params![library, user, library_grant],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO photo_metadata_access VALUES (?1, ?2, ?3)",
        params![
            photo,
            to.key_id(),
            grant(&WrapDomain::PHOTO_METADATA, &photo)
        ],
    )
    .unwrap();
}

// Impact: the older root is destroyed once nothing is counted under it, so
// whatever this leaves behind uncounted is lost.
// Should: move every grant of the user's to their newest key, each still
// opening to the key it held, and report nothing left.
// Should not: touch another user's grants.
#[test]
fn everything_moves_to_the_newest_key() {
    let state = create_test_app_state();
    let mut conn = state.db_pool.get().unwrap();
    let old = UserCustody::from_keychain(&IDENTITY).kem_key();
    let user = insert_user(&mut conn, &UserCustody::from_keychain(&IDENTITY));
    insert_test_user(&conn, SENDER);
    let stranger = user_keys::kem_key(&conn, SENDER).unwrap().unwrap();

    let (key, shared_key) = (SymKey::generate(), SymKey::generate());
    let blob = add_blob(&mut conn, &key, &old);
    let shared = add_blob(&mut conn, &shared_key, &stranger);
    let share = add_share(&mut conn, &shared, &shared_key, user, &old);
    add_library_photo(&conn, &key, user, &old);
    let mesh = add_group(&conn, 0, &old);
    rotate(&mut conn, user);
    let before = status(&conn, user).unwrap();
    let left = serde_json::to_value(&before).unwrap();
    assert_eq!(
        left,
        serde_json::json!({"generation": 1, "post_quantum": true, "waiting_libraries": [], "older": [{"generation": 0, "remaining":
            {"blob": 1, "drive_share": 1, "drive_share_name": 1, "group_key": 1,
             "photo_library": 1, "photo_library_invite": 1, "photo_metadata": 1}}]})
    );

    run_worker(&mut conn, user, rotated_custody());

    let left = serde_json::to_value(status(&conn, user).unwrap()).unwrap();
    assert_eq!(left["older"][0]["remaining"], serde_json::json!({}));
    let custody = rotated_custody();
    let new = custody.kem_key();
    let moved = blob_grant(&conn, &blob, &new).unwrap();
    let opened = custody.open(&moved, &WrapDomain::BLOB, blob.as_bytes());
    assert_eq!(opened.unwrap().expose_bytes(), key.expose_bytes());

    let row = hopnet_drive::db::shares::get_incoming_share_by_id(&conn, &share)
        .unwrap()
        .unwrap();
    assert_eq!(row.file_access.recipient(), new.key_id());
    let opened = custody.open(&row.file_access.grant, &WrapDomain::BLOB, shared.as_bytes());
    assert_eq!(opened.unwrap().expose_bytes(), shared_key.expose_bytes());
    let name = hopnet_drive::display_name::open(&row.display_name, &share, &custody);
    assert_eq!(name.unwrap(), "notes.txt");

    for (table, id, domain) in [
        (
            "photo_metadata_access",
            "photo_id",
            WrapDomain::PHOTO_METADATA,
        ),
        (
            "shared_library_keys",
            "library_id",
            WrapDomain::PHOTO_LIBRARY,
        ),
        (
            "shared_library_invites",
            "library_id",
            WrapDomain::PHOTO_LIBRARY,
        ),
    ] {
        let (id, grant): (CustomUUID, Grant) = conn
            .query_row(&format!("SELECT {id}, grant FROM {table}"), [], |r| {
                Ok((r.get(0)?, r.get(1)?))
            })
            .unwrap();
        assert_eq!(grant.recipient(), new.key_id(), "{table}");
        let opened = custody.open(&grant, &domain, id.as_bytes()).unwrap();
        assert_eq!(opened.expose_bytes(), key.expose_bytes(), "{table}");
    }

    let ring = ring(&conn, custody);
    assert!(ring.group(&mesh.public_key().key_id()).is_some());
    assert!(blob_grant(&conn, &shared, &stranger).is_some());
}

// Impact: a name sealed before RFC-028 has no grant to move, and only
// generation 0's key reads it.
// Should: keep generation 0 counted while such a share is pending.
#[test]
fn an_old_display_name_holds_generation_0() {
    let state = create_test_app_state();
    let mut conn = state.db_pool.get().unwrap();
    let identity = UserCustody::from_keychain(&IDENTITY);
    let old = identity.kem_key();
    let user = insert_user(&mut conn, &identity);
    insert_test_user(&conn, SENDER);
    let key = SymKey::generate();
    let blob = add_blob(&mut conn, &key, &old);
    let share = add_share(&mut conn, &blob, &key, user, &old);
    conn.execute(
        "UPDATE incoming_shares SET display_name_grant = NULL, display_ephemeral_pubkey = X'01'
         WHERE id = ?1",
        [&share],
    )
    .unwrap();
    rotate(&mut conn, user);

    run_worker(&mut conn, user, rotated_custody());

    let left = serde_json::to_value(status(&conn, user).unwrap()).unwrap();
    assert_eq!(
        left["older"][0]["remaining"],
        serde_json::json!({"drive_share_name": 1})
    );
}

// Impact: the batch is made from what a node saw a moment ago; the grant it
// would write over may by now be for other content, with another key.
// Should: leave a row alone whose grant changed since, and accept the batch.
#[test]
fn a_row_that_changed_meanwhile_is_left_alone() {
    let state = create_test_app_state();
    let mut conn = state.db_pool.get().unwrap();
    let old = UserCustody::from_keychain(&IDENTITY).kem_key();
    let user = insert_user(&mut conn, &UserCustody::from_keychain(&IDENTITY));
    let blob = add_blob(&mut conn, &SymKey::generate(), &old);
    rotate(&mut conn, user);
    let ring = ring(&conn, rotated_custody());
    let step = moves(&conn, user, &ring).unwrap().remove(0);
    let holder = rekey::holder("blob").unwrap();
    let (payload, _) = next_batch(&conn, holder, &ring, &step, 0).unwrap().unwrap();

    let newer = seal(
        &WrapDomain::BLOB,
        blob.as_bytes(),
        &SymKey::generate(),
        &old,
    )
    .unwrap();
    conn.execute(
        "UPDATE blob_access SET grant = ?1 WHERE blob_id = ?2",
        params![newer, blob],
    )
    .unwrap();
    submit(&mut conn, user, &payload).unwrap();

    assert_eq!(blob_grant(&conn, &blob, &old), Some(newer));
    assert_eq!(blob_grant(&conn, &blob, &ring.kem_key()), None);
}

// Impact: without these checks anyone could swap a user's grants for ones
// that open to nothing.
// Should: refuse a move by another user, to an older key, to a revoked key,
// with a grant to some other key, or in a holder nobody knows.
#[test]
fn a_move_that_is_not_the_users_to_make_is_refused() {
    let state = create_test_app_state();
    let mut conn = state.db_pool.get().unwrap();
    let old = UserCustody::from_keychain(&IDENTITY).kem_key();
    let user = insert_user(&mut conn, &UserCustody::from_keychain(&IDENTITY));
    insert_test_user(&conn, SENDER);
    let stranger = user_keys::kem_key(&conn, SENDER).unwrap().unwrap();
    let blob = add_blob(&mut conn, &SymKey::generate(), &old);
    rotate(&mut conn, user);
    let ring = ring(&conn, rotated_custody());
    let step = moves(&conn, user, &ring).unwrap().remove(0);
    let holder = rekey::holder("blob").unwrap();
    let (good, _) = next_batch(&conn, holder, &ring, &step, 0).unwrap().unwrap();

    let refused = Err(DatabaseError::AuthorizationError);
    assert_eq!(submit(&mut conn, SENDER, &good), refused);
    let backwards = GrantRewrapPayload {
        from: good.to,
        to: good.from,
        ..good.clone()
    };
    assert_eq!(submit(&mut conn, user, &backwards), refused);
    let to_stranger = GrantRewrapPayload {
        to: stranger.key_id(),
        ..good.clone()
    };
    assert_eq!(submit(&mut conn, user, &to_stranger), refused);

    let invalid = Err(DatabaseError::InvalidPayload);
    let mut misaddressed = good.clone();
    let key = SymKey::generate();
    misaddressed.rows[0].grant = seal(&WrapDomain::BLOB, blob.as_bytes(), &key, &stranger).unwrap();
    assert_eq!(submit(&mut conn, user, &misaddressed), invalid);
    let unknown = GrantRewrapPayload {
        holder: "attic".into(),
        ..good.clone()
    };
    assert_eq!(submit(&mut conn, user, &unknown), invalid);

    conn.execute(
        "UPDATE user_keys SET revoked_height = 5 WHERE user_id = ?1 AND generation = 1",
        [user],
    )
    .unwrap();
    assert_eq!(submit(&mut conn, user, &good), refused);
    assert!(blob_grant(&conn, &blob, &old).is_some());
}

// Impact: a removed member keeps the old group key; what moves to the new
// one must come from someone who was given it.
// Should: let a member who holds the new group key move the group's grants
// to it, and refuse one who does not.
#[test]
fn a_groups_grants_move_by_a_member_of_its_new_key() {
    let state = create_test_app_state();
    let mut conn = state.db_pool.get().unwrap();
    let member = UserCustody::from_keychain(&IDENTITY).kem_key();
    let user = insert_user(&mut conn, &UserCustody::from_keychain(&IDENTITY));
    let removed = UserCustody::generate();
    let removed_id = {
        let conn: &mut Connection = &mut conn;
        conn.execute("UPDATE users SET username = 'first'", [])
            .unwrap();
        insert_user(conn, &removed)
    };
    let first = add_group(&conn, 0, &member);
    let grant = GroupGrant {
        group_key: first.public_key().key_id(),
        grant: first.grant_to(&removed.kem_key()).unwrap(),
    };
    groups::insert_grant(&conn, &grant).unwrap();
    let key = SymKey::generate();
    let blob = add_blob(&mut conn, &key, &first.public_key());
    let second = add_group(&conn, 1, &member);

    let removed_ring = ring(&conn, removed);
    assert_eq!(moves(&conn, removed_id, &removed_ring).unwrap(), []);
    let step = Move {
        from: first.public_key().key_id(),
        to: second.public_key(),
    };
    let holder = rekey::holder("blob").unwrap();
    let (forged, _) = next_batch(&conn, holder, &removed_ring, &step, 0)
        .unwrap()
        .unwrap();
    let refused = Err(DatabaseError::AuthorizationError);
    assert_eq!(submit(&mut conn, removed_id, &forged), refused);

    run_worker(&mut conn, user, UserCustody::from_keychain(&IDENTITY));
    assert_eq!(blob_grant(&conn, &blob, &first.public_key()), None);
    let moved = blob_grant(&conn, &blob, &second.public_key()).unwrap();
    let ring = ring(&conn, UserCustody::from_keychain(&IDENTITY));
    let opened = ring.open(&moved, &WrapDomain::BLOB, blob.as_bytes());
    assert_eq!(opened.unwrap().expose_bytes(), key.expose_bytes());
}

// Should: skip a grant that does not open, move the ones behind it, and keep
// counting the one that stayed.
#[test]
fn an_unreadable_grant_does_not_hold_up_the_rest() {
    let state = create_test_app_state();
    let mut conn = state.db_pool.get().unwrap();
    let old = UserCustody::from_keychain(&IDENTITY).kem_key();
    let user = insert_user(&mut conn, &UserCustody::from_keychain(&IDENTITY));
    let key = SymKey::generate();
    let broken = add_blob(&mut conn, &key, &old);
    let whole = add_blob(&mut conn, &key, &old);
    let elsewhere = seal(&WrapDomain::BLOB, whole.as_bytes(), &key, &old).unwrap();
    conn.execute(
        "UPDATE blob_access SET grant = ?1 WHERE blob_id = ?2",
        params![elsewhere, broken],
    )
    .unwrap();
    rotate(&mut conn, user);

    run_worker(&mut conn, user, rotated_custody());

    let new = rotated_custody().kem_key();
    assert!(blob_grant(&conn, &whole, &new).is_some());
    assert!(blob_grant(&conn, &broken, &old).is_some());
    let left = serde_json::to_value(status(&conn, user).unwrap()).unwrap();
    assert_eq!(
        left["older"][0]["remaining"],
        serde_json::json!({"blob": 1})
    );
}

// Impact: only a session holds the keys, so a worker that outlived it would
// keep them in memory, and one that died with it must come back.
// Should: run one worker per user while they have a session, end it when the
// session is gone, and start another with the next session.
#[test]
fn a_worker_lives_as_long_as_the_session() {
    let state = create_test_app_state();
    let user = insert_user(
        &mut state.db_pool.get().unwrap(),
        &UserCustody::from_keychain(&IDENTITY),
    );
    let session = || {
        let expires_at = chrono::Utc::now() + chrono::Duration::hours(1);
        crate::auth::SessionEntry::new(UserCustody::from_keychain(&IDENTITY), expires_at).unwrap()
    };
    let running = || async { state.rekey.workers.lock().await.len() };
    state.runtime.block_on(async {
        for _ in 0..2 {
            state.open_session(user, session()).await;
            state.open_session(user, session()).await;
            assert_eq!(running().await, 1);

            state.session_store.write().await.remove(&user);
            state.rekey.poke(user).await;
            let ended = async {
                while running().await > 0 {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            };
            tokio::time::timeout(Duration::from_secs(20), ended)
                .await
                .expect("the worker ends with the session");
        }
    });
    assert_eq!(
        roots::newest_generation(&state.db_pool.get().unwrap(), user).unwrap(),
        0
    );
}

// Impact: a passphrase is changed on one node. On the others nobody may ask
// for anything for hours, while their workers hold keys that open nothing new.
// Should: end a session once the passphrase was changed elsewhere.
// Should not: end one opened since.
#[test]
fn a_worker_ends_a_session_older_than_the_passphrase() {
    let state = create_test_app_state();
    let user = insert_user(
        &mut state.db_pool.get().unwrap(),
        &UserCustody::from_keychain(&IDENTITY),
    );
    let open = async |custody| {
        let expires_at = chrono::Utc::now() + chrono::Duration::hours(1);
        let session = crate::auth::SessionEntry::new(custody, expires_at).unwrap();
        state.open_session(user, session).await;
    };
    let is_open = async || state.session_store.read().await.contains_key(&user);
    state.runtime.block_on(async {
        open(UserCustody::from_keychain(&IDENTITY)).await;
        rotate(&mut state.db_pool.get().unwrap(), user);
        state.rekey.poke(user).await;
        let ended = async {
            while is_open().await {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        };
        tokio::time::timeout(Duration::from_secs(20), ended)
            .await
            .expect("the outdated session ends");

        open(rotated_custody()).await;
        state.rekey.poke(user).await;
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(is_open().await);
    });
}

// Impact: two nodes may change one user's passphrase at once, and a root minted
// from one that is no longer the newest would cut off everything after it.
// Should: start the next generation, once.
// Should not: skip one, take a key someone already has, or accept keys of the
// wrong kind, or a KEM key a quantum computer can break.
#[test]
fn a_rotation_starts_exactly_the_next_generation() {
    let state = create_test_app_state();
    let mut conn = state.db_pool.get().unwrap();
    let user = insert_user(&mut conn, &UserCustody::from_keychain(&IDENTITY));
    let mut create = |payload: &handlers::CreateRootGenerationPayload| {
        process(
            &mut conn,
            user,
            &handlers::CreateRootGenerationHandler,
            payload,
        )
    };
    let good = CreateRootGenerationPayload::of(&ROTATED).unwrap();
    let with = |change: fn(&mut handlers::CreateRootGenerationPayload)| {
        let mut payload = good.clone();
        change(&mut payload);
        payload
    };
    let conflict = Err(DatabaseError::ConflictError);
    let invalid = Err(DatabaseError::InvalidPayload);

    assert_eq!(create(&with(|p| p.generation = 2)), conflict);
    assert_eq!(create(&with(|p| p.passphrase_wrap.clear())), invalid);
    assert_eq!(create(&with(|p| p.kem_key = p.sig_key.clone())), invalid);
    let classical = with(|p| p.kem_key = UserCustody::generate().kem_key());
    assert_eq!(create(&classical), invalid);
    let taken = with(|p| p.sig_key = UserCustody::from_keychain(&IDENTITY).sig_key());
    assert_eq!(create(&taken), conflict);
    assert_eq!(create(&good), Ok(()));
    assert_eq!(create(&good), conflict);
    assert_eq!(create(&with(|p| p.generation = 2)), conflict);
    assert_eq!(roots::newest_generation(&conn, user).unwrap(), 1);
}

// Impact: retiring a key that something is still sealed to loses that thing
// for good.
// Should: retire a generation once every grant has moved off it, and leave the
// user's data open to the newest key.
// Should not: retire one that is still sealed to, one behind it, or the newest;
// or leave its keys usable or its root within reach afterwards.
#[test]
fn a_generation_retires_once_nothing_is_sealed_to_it() {
    let state = create_test_app_state();
    let mut conn = state.db_pool.get().unwrap();
    let identity = UserCustody::from_keychain(&IDENTITY);
    let old = identity.kem_key();
    let user = insert_user(&mut conn, &identity);
    let key = SymKey::generate();
    let blob = add_blob(&mut conn, &key, &old);
    let retire = |conn: &mut Connection, generation: u32| {
        let payload = handlers::RetireRootGenerationPayload { generation };
        process(conn, user, &handlers::RetireRootGenerationHandler, &payload)
    };
    let refused = Err(DatabaseError::ValidationError);
    assert_eq!(retire(&mut conn, 0), refused);

    rotate(&mut conn, user);
    assert_eq!(handlers::retirable_generation(&conn, user).unwrap(), None);
    assert_eq!(retire(&mut conn, 0), refused);
    assert_eq!(retire(&mut conn, 1), refused);

    run_worker(&mut conn, user, rotated_custody());
    assert_eq!(
        handlers::retirable_generation(&conn, user).unwrap(),
        Some(0)
    );
    assert_eq!(retire(&mut conn, 1), refused);
    assert_eq!(retire(&mut conn, 0), Ok(()));
    assert_eq!(retire(&mut conn, 0), refused);

    let new = rotated_custody().kem_key();
    assert_eq!(user_keys::kem_key_ids(&conn, user).unwrap(), [new.key_id()]);
    let root = hopnet_crypto::Root::from_keychain(1, &rotated_custody().keychain_secret());
    let custody = UserCustody::unlock(root, &roots::records(&conn, user).unwrap()).unwrap();
    assert_eq!(custody.key_ids(), [new.key_id()]);
    let grant = blob_grant(&conn, &blob, &new).unwrap();
    let opened = custody.open(&grant, &WrapDomain::BLOB, blob.as_bytes());
    assert_eq!(opened.unwrap().expose_bytes(), key.expose_bytes());
}

// Should: retire the oldest generation first, whatever is empty before it.
#[test]
fn generations_retire_in_order() {
    let state = create_test_app_state();
    let mut conn = state.db_pool.get().unwrap();
    let identity = UserCustody::from_keychain(&IDENTITY);
    let user = insert_user(&mut conn, &identity);
    let blob = add_blob(&mut conn, &SymKey::generate(), &identity.kem_key());
    rotate(&mut conn, user);
    let third = UserCustody::from_keychain(&[3; 32]);
    let tx = conn.transaction().unwrap();
    let record = hopnet_crypto::RootRecord {
        generation: 2,
        kem: KemSuite::XWing768V1,
        carried: vec![1],
        previous_root: Some(vec![1]),
    };
    roots::insert_generation(
        &tx,
        user,
        &[1],
        &record,
        &third.sig_key(),
        &third.kem_key(),
        9,
    )
    .unwrap();
    tx.commit().unwrap();

    let next = |conn: &Connection| handlers::retirable_generation(conn, user).unwrap();
    assert_eq!(next(&conn), None);
    conn.execute("DELETE FROM blob_access WHERE blob_id = ?1", [&blob])
        .unwrap();
    for generation in [0, 1] {
        assert_eq!(next(&conn), Some(generation));
        let payload = handlers::RetireRootGenerationPayload { generation };
        let handler = &handlers::RetireRootGenerationHandler;
        process(&mut conn, user, handler, &payload).unwrap();
    }
    assert_eq!(next(&conn), None);
}

// Impact: RFC-028 I9. Moved to an X25519 key, a hybrid grant is worth no more
// than one.
// Should not: move a group's grants to a newer key of a weaker suite.
#[test]
fn a_move_to_a_weaker_suite_is_refused() {
    let state = create_test_app_state();
    let mut conn = state.db_pool.get().unwrap();
    let old = UserCustody::from_keychain(&IDENTITY).kem_key();
    let user = insert_user(&mut conn, &UserCustody::from_keychain(&IDENTITY));
    rotate(&mut conn, user);
    let strong = add_group(&conn, 0, &rotated_custody().kem_key());
    let blob = add_blob(&mut conn, &SymKey::generate(), &strong.public_key());
    let weak = add_group(&conn, 1, &old);
    let step = Move {
        from: strong.public_key().key_id(),
        to: weak.public_key(),
    };
    let holder = rekey::holder("blob").unwrap();
    let ring = ring(&conn, rotated_custody());
    let (payload, _) = next_batch(&conn, holder, &ring, &step, 0).unwrap().unwrap();
    assert_eq!(
        submit(&mut conn, user, &payload),
        Err(DatabaseError::AuthorizationError)
    );
    assert!(blob_grant(&conn, &blob, &strong.public_key()).is_some());
}

// Impact: the mesh key reaches every user, so one who is left out loses what
// is sealed to it, and a classical grant of it undoes it for everybody.
// Should: replace a classical mesh key once every user could open a hybrid
// one, granted to all of them.
// Should not: do so earlier, twice, with someone missing, or through anyone's
// older key.
#[test]
fn the_mesh_key_goes_hybrid_with_its_last_user() {
    let state = create_test_app_state();
    let mut conn = state.db_pool.get().unwrap();
    let identity = UserCustody::from_keychain(&IDENTITY);
    let user = insert_user(&mut conn, &identity);
    insert_test_user(&conn, SENDER);
    add_group(&conn, 0, &identity.kem_key());
    rotate(&mut conn, user);
    let own = rotated_custody().kem_key();
    let make = |to: &[&PublicKeyBundle]| {
        let mesh = GroupCustody::generate(GroupKind::Mesh, KemSuite::XWing768V1);
        handlers::MeshRotateKeyPayload {
            generation: 1,
            public_key: mesh.public_key(),
            grants: to
                .iter()
                .map(|key| {
                    let kind = GroupKind::Mesh;
                    let id = kind.grant_id(&mesh.public_key());
                    seal(&kind.domain(), &id, &SymKey::generate(), key).unwrap()
                })
                .collect(),
        }
    };
    let submit = |conn: &mut Connection, payload: &handlers::MeshRotateKeyPayload| {
        process(conn, user, &handlers::MeshRotateKeyHandler, payload)
    };
    let conflict = Err(DatabaseError::ConflictError);
    let classical = user_keys::kem_key(&conn, SENDER).unwrap().unwrap();
    assert_eq!(handlers::mesh_key_to_replace(&conn).unwrap(), None);
    assert_eq!(submit(&mut conn, &make(&[&own, &classical])), conflict);

    let other = UserCustody::generate().rotate("words").unwrap().custody;
    user_keys::insert_generation(&conn, SENDER, 1, &other.sig_key(), &other.kem_key()).unwrap();
    let found = handlers::mesh_key_to_replace(&conn).unwrap().unwrap();
    assert_eq!((found.key.generation, found.users.len()), (0, 2));
    assert_eq!(submit(&mut conn, &make(&[&own])), conflict);
    assert_eq!(submit(&mut conn, &make(&[&own, &own])), conflict);
    assert_eq!(submit(&mut conn, &make(&[&own, &classical])), conflict);
    let good = make(&[&own, &other.kem_key()]);
    assert_eq!(submit(&mut conn, &good), Ok(()));
    assert_eq!(submit(&mut conn, &good), conflict);
    let again = handlers::MeshRotateKeyPayload {
        generation: 2,
        ..make(&[&own, &other.kem_key()])
    };
    assert_eq!(submit(&mut conn, &again), conflict);
    let newest = groups::newest_key(&conn, &GroupRef::mesh()).unwrap();
    assert_eq!(newest.unwrap().public_key, good.public_key);
}

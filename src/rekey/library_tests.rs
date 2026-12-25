//! Shared libraries end to end: several members' workers, their real keys,
//! and the handlers their transactions meet.

use hopnet_common::CustomUUID;
use hopnet_crypto::{SymKey, UserCustody, WrapDomain, seal};
use hopnet_photos::db::libraries;
use hopnet_photos::envelopes::{
    CreateSharedLibraryPayload, LibraryGroupKey, LibraryRemoveMemberPayload,
};
use rusqlite::params;

use super::tests::{process, process_bytes, run_worker};
use super::*;
use crate::consensus::tests::create_test_app_state;
use crate::db::roots::tests::insert_user;
use crate::handlers::HandlerResult;
use crate::photos::{converge, query};

type Pool = r2d2::Pool<r2d2_sqlite::SqliteConnectionManager>;

struct Member {
    id: i32,
    seed: [u8; 32],
    ring: KeyRing,
}

impl Member {
    fn custody(&self) -> UserCustody {
        UserCustody::from_keychain(&self.seed)
    }
}

/// A library, and one photo's metadata and blob keys per photo added.
struct Library {
    pool: Pool,
    id: CustomUUID,
    key: SymKey,
    photos: Vec<(CustomUUID, SymKey)>,
}

fn members(pool: &Pool, count: u8) -> Vec<Member> {
    let mut conn = pool.get().unwrap();
    (1..=count)
        .map(|n| {
            let seed = [n; 32];
            let id = insert_user(&mut conn, &UserCustody::from_keychain(&seed));
            conn.execute(
                "UPDATE users SET username = ?1 WHERE user_id = ?2",
                params![format!("user{n}"), id],
            )
            .unwrap();
            let ring = KeyRing::new(Arc::new(UserCustody::from_keychain(&seed)));
            Member { id, seed, ring }
        })
        .collect()
}

impl Library {
    /// One from before group keys: every member holds its key in their own
    /// name.
    fn old(pool: &Pool, of: &[&Member]) -> Self {
        let conn = pool.get().unwrap();
        let (id, key) = (CustomUUID::new(None), SymKey::generate());
        conn.execute(
            "INSERT INTO shared_libraries (id, encrypted_name, name_nonce)
             VALUES (?1, X'00', zeroblob(12))",
            [&id],
        )
        .unwrap();
        for member in of {
            let grant = seal(
                &WrapDomain::PHOTO_LIBRARY,
                id.as_bytes(),
                &key,
                &member.ring.kem_key(),
            )
            .unwrap();
            conn.execute(
                "INSERT INTO shared_library_members (library_id, user_id) VALUES (?1, ?2)",
                params![id, member.id],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO shared_library_keys (library_id, recipient_key_id, grant)
                 VALUES (?1, ?2, ?3)",
                params![id, grant.recipient(), grant],
            )
            .unwrap();
        }
        Library {
            pool: pool.clone(),
            id,
            key,
            photos: Vec::new(),
        }
    }

    /// Publish a photo as `by`'s client does: sealed to whom the node says.
    fn publish(&mut self, by: &Member) {
        let sealed_to =
            query::read_library_membership(&self.pool, by.id, Some(self.id.clone())).unwrap();
        self.publish_to(by, &sealed_to.recipients);
    }

    fn publish_to(&mut self, by: &Member, recipients: &[PublicKeyBundle]) {
        let conn = self.pool.get().unwrap();
        let (id, key) = (CustomUUID::new(None), SymKey::generate());
        conn.execute(
            "INSERT INTO data_blocks (id, file_hash, fragment_count, added_bytes, file_size)
             VALUES (?1, X'00', 1, 0, 1)",
            [&id],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO photos (id, library_id, uploaded_by, encrypted_metadata, metadata_nonce)
             VALUES (?1, ?2, ?3, X'00', zeroblob(12))",
            params![id, self.id, by.id],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO photo_resources (photo_id, resource_type, data_block_id)
             VALUES (?1, 0, ?1)",
            [&id],
        )
        .unwrap();
        for to in recipients {
            for (table, column, domain) in GRANTS {
                let grant = seal(&domain, id.as_bytes(), &key, to).unwrap();
                conn.execute(
                    &format!(
                        "INSERT INTO {table} ({column}, recipient_key_id, grant)
                         VALUES (?1, ?2, ?3)"
                    ),
                    params![id, to.key_id(), grant],
                )
                .unwrap();
            }
        }
        self.photos.push((id, key));
    }

    /// Which photos `member` can open now, metadata and blob, in order.
    fn readable(&self, member: &Member) -> Vec<bool> {
        let conn = self.pool.get().unwrap();
        refresh_groups(&conn, &member.ring).unwrap();
        self.photos
            .iter()
            .map(|(id, key)| {
                let opens = GRANTS.map(|(table, column, domain)| {
                    let sql = format!(
                        "SELECT grant FROM {table} WHERE {column} = ?1
                         AND recipient_key_id IN {}",
                        user_keys::openable_by("?2")
                    );
                    let mut stmt = conn.prepare(&sql).unwrap();
                    let grants: Vec<hopnet_crypto::Grant> = stmt
                        .query_map(params![id, member.id], |r| r.get(0))
                        .unwrap()
                        .map(Result::unwrap)
                        .collect();
                    let opened = |g| member.ring.open(g, &domain, id.as_bytes()).unwrap() == *key;
                    grants.iter().all(opened) && !grants.is_empty()
                });
                assert_eq!(opens[0], opens[1], "metadata and blob go together");
                opens[0]
            })
            .collect()
    }

    /// The next step `member`'s worker would take.
    fn next(&self, member: &Member) -> Option<(&'static str, Vec<u8>)> {
        let conn = self.pool.get().unwrap();
        refresh_groups(&conn, &member.ring).unwrap();
        converge::next_transaction(&conn, member.id, &member.ring, &mut Default::default()).unwrap()
    }

    fn submit(&self, by: &Member, (name, payload): (&'static str, Vec<u8>)) -> HandlerResult {
        let mut conn = self.pool.get().unwrap();
        process_bytes(&mut conn, by.id, crate::DISPATCH_TABLE[name], &payload)
    }

    /// Everything `member`'s worker does, until it is done.
    fn work(&self, member: &Member) {
        run_worker(&mut self.pool.get().unwrap(), member.id, member.custody());
        while let Some(step) = self.next(member) {
            self.submit(member, step).unwrap();
        }
    }

    fn remove(&self, by: &Member, gone: &Member) {
        let mut conn = self.pool.get().unwrap();
        let group_key = (by.id != gone.id).then(|| {
            refresh_groups(&conn, &by.ring).unwrap();
            converge::mint_group_key(&conn, by.id, &by.ring, &self.id, Some(gone.id)).unwrap()
        });
        let payload = LibraryRemoveMemberPayload {
            library_id: self.id.clone(),
            user_id: gone.id,
            group_key,
            operation_id: CustomUUID::new(None),
        };
        let handler = crate::DISPATCH_TABLE["library_remove_member"];
        process(&mut conn, by.id, handler, &payload).unwrap();
    }

    /// Grants per photo, metadata and blob.
    fn grants_per_photo(&self) -> Vec<[i64; 2]> {
        let conn = self.pool.get().unwrap();
        let count = |id: &CustomUUID, (table, column, _): (&str, &str, WrapDomain)| {
            let sql = format!("SELECT COUNT(*) FROM {table} WHERE {column} = ?1");
            conn.query_row(&sql, [id], |r| r.get(0)).unwrap()
        };
        let photos = self.photos.iter();
        photos.map(|(id, _)| GRANTS.map(|t| count(id, t))).collect()
    }

    /// Whether `member` can open the library's own key.
    fn opens_library_key(&self, member: &Member) -> bool {
        let conn = self.pool.get().unwrap();
        let grant = query::read_own_library_key(&conn, member.id, &self.id).unwrap();
        grant.is_some_and(|grant| {
            let opened = member
                .ring
                .open(&grant, &WrapDomain::PHOTO_LIBRARY, self.id.as_bytes());
            opened.unwrap() == self.key
        })
    }
}

const GRANTS: [(&str, &str, WrapDomain); 2] = [
    (
        "photo_metadata_access",
        "photo_id",
        WrapDomain::PHOTO_METADATA,
    ),
    ("blob_access", "blob_id", WrapDomain::BLOB),
];

// Impact: this is how every library made before group keys gets one, on a
// mesh where each member is signed in at a different time.
// Should: end with one grant per photo that all members open, whichever
// member's worker went first, or when two go at once.
// Should not: leave a member unable to read a photo at any step.
#[test]
fn an_old_library_moves_to_a_group_key() {
    let state = create_test_app_state();
    let people = members(&state.db_pool, 3);
    let [ann, ben, cat] = &people[..] else {
        unreachable!()
    };
    let mut library = Library::old(&state.db_pool, &[ann, ben, cat]);
    library.publish(ann);
    library.publish(ben);
    assert_eq!(library.grants_per_photo(), [[3, 3]; 2]);

    // Ann and Ben both mint, and Ann is decided first.
    let (first, second) = (library.next(ann).unwrap(), library.next(ben).unwrap());
    assert_eq!(
        (first.0, second.0),
        ("library_rotate_key", "library_rotate_key")
    );
    library.submit(ann, first).unwrap();
    let conflict = Err(DatabaseError::ConflictError);
    assert_eq!(library.submit(ben, second), conflict);

    // Both hand over at once: only one of the two grants made is kept.
    let (first, second) = (library.next(ann).unwrap(), library.next(ben).unwrap());
    library.submit(ann, first).unwrap();
    library.submit(ben, second).unwrap();
    for member in &people {
        assert_eq!(library.readable(member), [true, true]);
    }
    for member in &people {
        library.work(member);
        for member in &people {
            assert_eq!(library.readable(member), [true, true]);
            assert!(library.opens_library_key(member));
        }
    }
    assert_eq!(library.grants_per_photo(), [[1, 1]; 2]);

    library.publish(cat);
    assert_eq!(library.grants_per_photo()[2], [1, 1]);
    for member in &people {
        assert_eq!(library.readable(member), [true; 3]);
        assert_eq!(library.next(member), None);
    }
}

// Impact: a removed member may have kept every key they were ever given.
// Should: let those who remain read the old photos and the new.
// Should not: seal a new photo to a key the removed member has, or leave
// them a way to the old ones.
#[test]
fn a_removed_member_opens_no_new_photos() {
    let state = create_test_app_state();
    let people = members(&state.db_pool, 3);
    let [ann, ben, cat] = &people[..] else {
        unreachable!()
    };
    let mut library = Library::old(&state.db_pool, &[ann, ben, cat]);
    library.publish(ann);
    for member in &people {
        library.work(member);
    }
    let before = library.next_recipients(ann);
    assert_eq!(library.readable(cat), [true]);
    // What Cat keeps: a ring nobody refreshes any more.
    let kept = KeyRing::new(Arc::new(cat.custody()));
    let opened = groups::open_granted(&state.db_pool.get().unwrap(), &**kept.user()).unwrap();
    kept.set_groups(opened);

    library.remove(ann, cat);
    library.publish(ben);
    // A client that asked just before the removal.
    library.publish_to(ben, &before);

    assert_eq!(library.readable(cat), [false; 3]);
    let after = library.next_recipients(ann);
    assert!(kept.group(&before[0].key_id()).is_some());
    assert!(kept.group(&after[0].key_id()).is_none());
    for member in [ann, ben] {
        library.work(member);
        assert_eq!(library.readable(member), [true; 3]);
        assert!(library.opens_library_key(member));
    }
    assert_eq!(library.grants_per_photo(), [[1, 1]; 3]);
    let conn = state.db_pool.get().unwrap();
    for (table, _, _) in GRANTS {
        let sql = format!("SELECT COUNT(*) FROM {table} WHERE recipient_key_id = ?1");
        let left: i64 = conn
            .query_row(&sql, [before[0].key_id()], |r| r.get(0))
            .unwrap();
        assert_eq!(left, 0, "{table}: nothing stays sealed to the old key");
    }
}

// Impact: whoever leaves cannot replace the key themself, and publishing must
// not wait for a member to sign in.
// Should: seal photos to the remaining members one by one until one of them
// has minted the next group key, then to that.
#[test]
fn a_remaining_member_replaces_the_key_of_one_who_left() {
    let state = create_test_app_state();
    let people = members(&state.db_pool, 3);
    let [ann, ben, cat] = &people[..] else {
        unreachable!()
    };
    let mut library = Library::old(&state.db_pool, &[ann, ben, cat]);
    library.publish(ann);
    for member in &people {
        library.work(member);
    }
    library.remove(cat, cat);
    let own_keys = [ann, ben].map(|m| m.ring.kem_key());
    assert_eq!(library.next_recipients(ann), own_keys);
    library.publish(ann);
    assert_eq!(library.readable(cat), [false, false]);

    for member in [ben, ann, ben] {
        library.work(member);
    }
    assert_eq!(library.next_recipients(ann).len(), 1);
    assert!(!own_keys.contains(&library.next_recipients(ann)[0]));
    for member in [ann, ben] {
        assert_eq!(library.readable(member), [true, true]);
    }
    assert_eq!(library.grants_per_photo(), [[1, 1]; 2]);
}

// Impact: a member's own grant may be the last one that opens a photo.
// Should: keep it when the library's grant holds another key, and still hand
// over the rest.
#[test]
fn a_member_keeps_what_the_library_cannot_open() {
    let state = create_test_app_state();
    let people = members(&state.db_pool, 2);
    let [ann, ben] = &people[..] else {
        unreachable!()
    };
    let mut library = Library::old(&state.db_pool, &[ann, ben]);
    library.publish(ann);
    library.publish(ann);
    let mint = library.next(ann).unwrap();
    library.submit(ann, mint).unwrap();
    let group = library.next_recipients(ann).remove(0);
    let (photo, _) = &library.photos[0];
    let bogus = seal(
        &WrapDomain::PHOTO_METADATA,
        photo.as_bytes(),
        &SymKey::generate(),
        &group,
    )
    .unwrap();
    state
        .db_pool
        .get()
        .unwrap()
        .execute(
            "INSERT INTO photo_metadata_access (photo_id, recipient_key_id, grant)
             VALUES (?1, ?2, ?3)",
            params![photo, bogus.recipient(), bogus],
        )
        .unwrap();

    // `work` starts over each time; one pass has to remember what it skips.
    let mut skip = Default::default();
    let conn = state.db_pool.get().unwrap();
    for member in [ann, ben] {
        refresh_groups(&conn, &member.ring).unwrap();
        while let Some(step) =
            converge::next_transaction(&conn, member.id, &member.ring, &mut skip).unwrap()
        {
            library.submit(member, step).unwrap();
        }
        skip = Default::default();
    }
    assert_eq!(library.grants_per_photo(), [[3, 1], [1, 1]]);
}

// Should: give a new library its group key at once.
#[test]
fn a_new_library_starts_with_a_group_key() {
    let state = create_test_app_state();
    let people = members(&state.db_pool, 1);
    let ann = &people[0];
    let mut library = Library {
        pool: state.db_pool.clone(),
        id: CustomUUID::new(None),
        key: SymKey::generate(),
        photos: Vec::new(),
    };
    let group_key: LibraryGroupKey =
        converge::new_group_key(&library.id, &library.key, 0, &[ann.ring.kem_key()]).unwrap();
    let payload = CreateSharedLibraryPayload {
        library_id: library.id.clone(),
        encrypted_name: vec![0; 17],
        name_nonce: [0; 12],
        group_key,
        operation_id: CustomUUID::new(None),
    };
    let handler = crate::DISPATCH_TABLE["create_shared_library"];
    process(&mut state.db_pool.get().unwrap(), ann.id, handler, &payload).unwrap();
    let current = libraries::current_group_key(&state.db_pool.get().unwrap(), &library.id);
    assert_eq!(
        library.next_recipients(ann),
        [current.unwrap().unwrap().public_key]
    );
    library.publish(ann);
    assert_eq!(library.readable(ann), [true]);
    assert!(library.opens_library_key(ann));
    assert_eq!(library.next(ann), None);
}

impl Library {
    /// Whom a client of `by`'s would seal to now.
    fn next_recipients(&self, by: &Member) -> Vec<PublicKeyBundle> {
        query::read_library_membership(&self.pool, by.id, Some(self.id.clone()))
            .unwrap()
            .recipients
    }
}

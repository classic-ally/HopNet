//! Starting an upgrade that retires an encryption suite (RFC-028 §Suite
//! Floor): who is listed, and who may accept it.

use axum::extract::State;
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::{Extension, Json};
use hopnet_crypto::{Custody, GroupCustody, GroupKind, KemSuite, SuiteFloors, UserCustody};
use hopnet_storage::groups::{self, GroupRef};
use serde_json::json;

use super::*;
use crate::auth::SessionEntry;
use crate::consensus::dispatch::process_transaction;
use crate::consensus::types::Transaction;
use crate::db::DatabaseError;
use crate::db::regenesis::{RegenesisPhase, read_regenesis_state};
use crate::db::roots::tests::{IDENTITY, insert_user, rotate};
use crate::regenesis::cut::{Affected, AffectedKind, affected};
use crate::regenesis::routes::{StartRequest, post_regenesis_start, start_transaction};
use crate::upgrade::{NodeStagedVersion, Staged};

const RUNNING: u32 = 20260800;
const TARGET: u32 = 20260801;

/// Phase 5, and phase 6.
const WRITE_CUT: SuiteFloors = SuiteFloors {
    kem_write_floor: 2,
    kem_read_floor: 0,
};
const READ_CUT: SuiteFloors = SuiteFloors {
    kem_write_floor: 2,
    kem_read_floor: 2,
};

/// A seated node and its owner, ann, whose keys are classical.
struct Mesh {
    node: MockNode,
    ann: i32,
}

impl Mesh {
    fn new(staged: Option<SuiteFloors>) -> Self {
        let node = MockNode::new(3);
        node.app_state.node_id.set(3).unwrap();
        node.app_state.chain_id.set(node.chain_id()).unwrap();
        let mut conn = node.app_state.db_pool.get().unwrap();
        let ann = insert_user(&mut conn, &UserCustody::from_keychain(&IDENTITY));
        rename(&conn, ann, "ann");
        node.app_state.user_id.set(ann).unwrap();
        drop(conn);
        let mesh = Self { node, ann };
        mesh.seat(3, &mesh.node.verifying_key, staged);
        mesh.sign_in(ann, UserCustody::from_keychain(&IDENTITY));
        mesh
    }

    fn conn(&self) -> r2d2::PooledConnection<crate::db::SqliteConnectionManager> {
        self.node.app_state.db_pool.get().unwrap()
    }

    /// Seat a validator that staged [`TARGET`], which answers `suites`.
    fn seat(&self, node_id: i32, key: &crate::db::PubKey, suites: Option<SuiteFloors>) {
        let mut conn = self.conn();
        crate::db::nodes::insert_node_row(&conn, node_id, "n", self.ann, key).unwrap();
        conn.execute(
            "INSERT INTO validators (effective_height, node_id, is_active, departure_kind)
             VALUES (0, ?, 1, NULL)",
            [node_id],
        )
        .unwrap();
        let report = NodeStagedVersion {
            node_id,
            running_code: RUNNING,
            staged: Some(Staged {
                code: TARGET,
                suites,
            }),
            attested_height: 0,
        };
        let tx = conn.transaction().unwrap();
        crate::db::versions::set_node_version_tx(&tx, &report).unwrap();
        tx.commit().unwrap();
    }

    fn sign_in(&self, user_id: i32, custody: UserCustody) {
        let until = chrono::Utc::now() + chrono::Duration::hours(1);
        let session = SessionEntry::new(custody, until).unwrap();
        let store = &self.node.app_state.session_store;
        test_iroh_rt()
            .block_on(store.write())
            .insert(user_id, session);
    }

    /// Another user with classical keys.
    fn ben(&self) -> i32 {
        let custody = UserCustody::generate();
        let ben = insert_user(&mut self.conn(), &custody);
        rename(&self.conn(), ben, "ben");
        self.sign_in(ben, custody);
        ben
    }

    /// The start `user_id` would send, applied.
    fn start(&self, user_id: i32, target: u32, accepted: &[Affected]) -> Result<(), DatabaseError> {
        let state = &self.node.app_state;
        let tx = start_transaction(state, user_id, target, accepted.to_vec());
        self.apply(&test_iroh_rt().block_on(tx).unwrap())
    }

    fn apply(&self, start: &Transaction) -> Result<(), DatabaseError> {
        let mut conn = self.conn();
        let tx = conn.transaction().unwrap();
        process_transaction(start, &self.node.app_state, true, 0, &tx)?;
        tx.commit().unwrap();
        Ok(())
    }

    fn started(&self) -> bool {
        read_regenesis_state(&self.conn()).unwrap().phase == RegenesisPhase::Moratorium
    }

    fn affected(&self, target: SuiteFloors) -> Vec<Affected> {
        affected(&self.conn(), &SuiteFloors::CURRENT, &[target]).unwrap()
    }

    fn post(
        &self,
        user_id: i32,
        target: &str,
        accept: Vec<Affected>,
    ) -> (StatusCode, serde_json::Value) {
        test_iroh_rt().block_on(async {
            let request = StartRequest {
                target_version: target.into(),
                accept,
            };
            let state = State(self.node.app_state.clone());
            let response = post_regenesis_start(state, Extension(user_id), Json(request))
                .await
                .into_response();
            let status = response.status();
            let body = axum::body::to_bytes(response.into_body(), 1 << 20).await;
            (
                status,
                serde_json::from_slice(&body.unwrap()).unwrap_or_default(),
            )
        })
    }
}

fn rename(conn: &rusqlite::Connection, user_id: i32, name: &str) {
    conn.execute(
        "UPDATE users SET username = ?1 WHERE user_id = ?2",
        rusqlite::params![name, user_id],
    )
    .unwrap();
}

fn user(id: i32) -> Affected {
    Affected {
        kind: AffectedKind::User,
        id: id.to_string(),
    }
}

// Should: start an upgrade that retires a suite nobody uses any more like any
// other, and one that retires nothing whoever still uses it.
#[test]
fn an_upgrade_that_cuts_nobody_off_just_starts() {
    let mesh = Mesh::new(Some(WRITE_CUT));
    rotate(&mut mesh.conn(), mesh.ann);
    mesh.start(mesh.ann, TARGET, &[]).unwrap();
    assert!(mesh.started());

    let mesh = Mesh::new(Some(SuiteFloors::CURRENT));
    mesh.start(mesh.ann, TARGET, &[]).unwrap();
    assert!(mesh.started());
}

// Impact: once sealed there is no way back to a release that can still seal to
// these users.
// Should: start once the owner accepts exactly who is cut off.
// Should not: start with nobody, someone else, or only some of them named.
#[test]
fn a_cut_starts_only_with_everyone_it_affects_named() {
    let mesh = Mesh::new(Some(WRITE_CUT));
    let ben = mesh.ben();
    let (ann, both) = (mesh.ann, [user(mesh.ann), user(ben)]);
    let refused = Err(DatabaseError::ProcessingError);
    assert_eq!(mesh.affected(WRITE_CUT), both);

    let one_too_many = [user(ann), user(ben), user(99)];
    for wrong in [&[][..], &both[..1], &[user(ben), user(ann)], &one_too_many] {
        assert_eq!(mesh.start(ann, TARGET, wrong), refused);
    }
    assert!(!mesh.started());

    // Ben changes his passphrase: what was accepted is out of date.
    rotate(&mut mesh.conn(), ben);
    assert_eq!(mesh.start(ann, TARGET, &both), refused);
    mesh.start(ann, TARGET, &both[..1]).unwrap();
    assert!(mesh.started());
}

// Impact: a validator's node key alone may start an ordinary upgrade; taking
// something from a person is not a machine's call.
// Should not: take an acceptance from the node alone, or from a user who does
// not own it.
#[test]
fn only_the_owner_accepts_a_cut() {
    let mesh = Mesh::new(Some(WRITE_CUT));
    let ben = mesh.ben();
    let both = [user(mesh.ann), user(ben)];
    let unauthorized = Err(DatabaseError::AuthorizationError);
    assert_eq!(mesh.start(ben, TARGET, &both), unauthorized);

    let start = crate::regenesis::RegenesisStart {
        target_version_code: TARGET,
        accepted: both.to_vec(),
    };
    let by_node = crate::consensus::dispatch::create_signed_transaction(
        &mesh.node.app_state,
        "regenesis_start".into(),
        bincode::serde::encode_to_vec(&start, bincode::config::standard()).unwrap(),
    );
    assert_eq!(mesh.apply(&by_node.unwrap()), unauthorized);
    assert!(!mesh.started());
}

// Should: list the libraries, and the mesh, whose current key would no longer
// be sealed to.
// Should not: list one with a newer hybrid key, or with no key in use.
#[test]
fn groups_on_a_classical_key_are_affected() {
    let mesh = Mesh::new(None);
    rotate(&mut mesh.conn(), mesh.ann);
    let conn = mesh.conn();
    let add = |group: &GroupRef, generation: u32, suite: KemSuite| {
        let key = GroupCustody::generate(group.kind, suite).public_key();
        groups::insert_key(&conn, group, generation, &key, 0).unwrap();
    };
    let libraries: Vec<GroupRef> = (0..3)
        .map(|_| GroupRef::photo_library(&crate::db::CustomUUID::new(None)))
        .collect();
    for group in libraries.iter().chain([&GroupRef::mesh()]) {
        add(group, 0, KemSuite::X25519V1);
    }
    add(&libraries[1], 1, KemSuite::XWing768V1);
    conn.execute(
        "UPDATE group_keys SET retired_height = 1 WHERE group_id = ?1",
        [&libraries[2].id],
    )
    .unwrap();

    let listed = [
        Affected {
            kind: AffectedKind::Mesh,
            id: String::new(),
        },
        Affected {
            kind: AffectedKind::PhotoLibrary,
            id: libraries[0].id.clone(),
        },
    ];
    assert_eq!(mesh.affected(WRITE_CUT), listed);
}

// Impact: what is still sealed to an X25519 key when reading it is retired is
// lost for good.
// Should: list whoever has something left under an old key, though their
// current one is hybrid, until it has moved.
// Should not: list them when only writing is retired.
#[test]
fn a_raised_read_floor_counts_what_is_left_behind() {
    let mesh = Mesh::new(None);
    rotate(&mut mesh.conn(), mesh.ann);
    let conn = mesh.conn();
    assert_eq!(mesh.affected(READ_CUT), []);

    let old = UserCustody::from_keychain(&IDENTITY).kem_key();
    let group = GroupCustody::generate(GroupKind::Mesh, KemSuite::X25519V1);
    let grant = hopnet_storage::GroupGrant {
        group_key: group.public_key().key_id(),
        grant: group.grant_to(&old).unwrap(),
    };
    groups::insert_key(&conn, &GroupRef::mesh(), 0, &group.public_key(), 0).unwrap();
    groups::insert_grant(&conn, &grant).unwrap();
    let hybrid = GroupCustody::generate(GroupKind::Mesh, KemSuite::XWing768V1);
    groups::insert_key(&conn, &GroupRef::mesh(), 1, &hybrid.public_key(), 0).unwrap();
    assert_eq!(mesh.affected(READ_CUT), [user(mesh.ann)]);
    assert_eq!(mesh.affected(WRITE_CUT), []);

    groups::remove_grant(&conn, &group.public_key().key_id(), &old.key_id()).unwrap();
    assert_eq!(mesh.affected(READ_CUT), []);
}

// Impact: after the cut every later release has the same floors; asking again
// about the same people each time would teach the owner to accept blindly.
// Should not: list anyone for what the running release already retired.
#[test]
fn an_earlier_cut_is_not_asked_about_again() {
    let mesh = Mesh::new(None);
    let lost = |current, target| affected(&mesh.conn(), &current, &[target]).unwrap();
    assert_eq!(lost(SuiteFloors::CURRENT, WRITE_CUT), [user(mesh.ann)]);
    assert_eq!(lost(WRITE_CUT, WRITE_CUT), []);
}

// Impact: validators can have different builds of one version staged; the one
// that retires more is the one somebody loses by.
// Should: go by the strictest answer.
// Should not: start towards a version that some validator cannot describe, or
// hold up a restart on the same version.
#[test]
fn every_validator_has_to_say_what_the_target_retires() {
    let other = MockUser::new(4).verifying_key;
    let mesh = Mesh::new(Some(SuiteFloors::CURRENT));
    mesh.seat(4, &other, Some(WRITE_CUT));
    let refused = Err(DatabaseError::ProcessingError);
    assert_eq!(mesh.start(mesh.ann, TARGET, &[]), refused);
    mesh.start(mesh.ann, TARGET, &[user(mesh.ann)]).unwrap();

    let mesh = Mesh::new(Some(SuiteFloors::CURRENT));
    mesh.seat(4, &other, None);
    assert_eq!(mesh.start(mesh.ann, TARGET, &[]), refused);
    mesh.start(mesh.ann, RUNNING, &[]).unwrap();
    assert!(mesh.started());
}

// Should: answer 409 with who is cut off, by name, in the form `accept` takes.
// Should not: take an acceptance from anyone but the node's owner.
#[test]
fn the_route_lists_who_is_cut_off() {
    let mesh = Mesh::new(Some(WRITE_CUT));
    let (status, body) = mesh.post(mesh.ann, "2026.8.1", vec![]);
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(
        body["affected"],
        json!([{"kind": "user", "id": mesh.ann.to_string(), "username": "ann"}])
    );
    assert_eq!(
        body["target_suites"],
        json!([{"kem_write_floor": 2, "kem_read_floor": 0}])
    );
    assert!(body["devices"].is_array());

    let request = json!({"target_version": "2026.8.1", "accept": body["affected"]});
    let accept = serde_json::from_value::<StartRequest>(request)
        .unwrap()
        .accept;
    assert_eq!(accept, [user(mesh.ann)]);
    let ben = mesh.ben();
    let (status, _) = mesh.post(ben, "2026.8.1", accept);
    assert_eq!(status, StatusCode::FORBIDDEN);
}

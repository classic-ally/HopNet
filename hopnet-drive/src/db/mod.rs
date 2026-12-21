//! Drive-owned schema unit (RFC-015 schema seam).
//!
//! The drive's tables install and uninstall as ONE unit, so the projection
//! is genuinely add/removable. Install order matters: drive FKs point at
//! the host's `users` and the substrate's `data_blocks` — the host chains
//! host DDL → consensus → storage → drive.

pub mod documentprovider;
pub mod fileprovider;
pub mod files;
pub mod mount;
pub mod shares;
pub mod users;

/// The tables this projection owns, in dependency order (parents first).
/// Exposed for divergence tooling and the host's boot tripwire.
pub const TABLES: &[&str] = &["inodes", "modification_log", "incoming_shares", "shares"];

/// The tables in this projection's snapshot section.
const SECTION_TABLES: &[hopnet_common::TableSpec] = &[
    hopnet_common::TableSpec::exported("inodes"),
    hopnet_common::TableSpec::exported("incoming_shares"),
    hopnet_common::TableSpec::exported("shares"),
];

/// This projection's section of the canonical state snapshot (RFC-019 S1).
pub const SNAPSHOT_SECTION: hopnet_common::SectionSpec = hopnet_common::SectionSpec {
    name: "drive",
    format_version: 2,
    tables: SECTION_TABLES,
};

/// The drive section as sealed by 2026.10.14 and 2026.10.15 (ordinal 1):
/// raw X25519 wraps in pending shares. FROZEN — the import mapping for
/// drive@1 artifacts; step 0002 converts their wraps after import.
pub const PRE_GRANT_SNAPSHOT_SECTION: hopnet_common::SectionSpec = hopnet_common::SectionSpec {
    name: "drive",
    format_version: 1,
    tables: SECTION_TABLES,
};

/// Node-local tables — outside the snapshot universe entirely.
pub const NODE_LOCAL_TABLES: &[&str] = &["modification_log"];

/// This module's schema chain (RFC-020): replay is the only installer.
/// Head ordinal == SNAPSHOT_SECTION.format_version, pinned by host
/// registry tests.
pub static CHAIN: hopnet_common::Chain = hopnet_common::Chain {
    module: "drive",
    steps: &[
        hopnet_common::Step::sql(
            1,
            "init",
            include_str!("../../migrations/drive/0001_init.sql"),
        ),
        hopnet_common::Step::rust(2, "grants", step_0002_grants::grants),
    ],
};

#[path = "../../migrations/drive/0002_grants.rs"]
mod step_0002_grants;

/// Current decided consensus height — the projection layer's canonical
/// reader (RFC-017 Stage 3; this crate's verbatim SQL copy died with it,
/// same 0-pre-genesis / RecallError semantics).
pub(crate) use hopnet_projection::current_height;

/// Drop the drive's tables (reverse dependency order). Nothing in the host
/// or other projections FKs INTO drive tables, so this is a clean unit.
pub fn uninstall_schema(conn: &rusqlite::Connection) -> Result<(), rusqlite::Error> {
    conn.execute_batch(
        "
        DROP TABLE IF EXISTS shares;
        DROP TABLE IF EXISTS incoming_shares;
        DROP TABLE IF EXISTS modification_log;
        DROP TABLE IF EXISTS inodes;
        ",
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use hopnet_crypto::Custody;

    /// Should: install cleanly on top of host-fixture + storage tables,
    /// enforce the FK surface (inode → user/data_block), and uninstall as
    /// a clean unit leaving host + storage tables intact.
    /// Should not: leave any drive table behind after uninstall.
    /// Impact: the schema unit IS the projection's modularity contract —
    /// a hidden dependency breaks add/remove of the drive.
    #[test]
    fn install_fk_integrity_uninstall_round_trip() {
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        conn.execute_batch(
            "PRAGMA foreign_keys = ON;
             CREATE TABLE users (user_id INTEGER PRIMARY KEY, username TEXT);
             CREATE TABLE nodes (node_id INTEGER PRIMARY KEY);",
        )
        .unwrap();
        hopnet_storage::store::CHAIN.install(&conn).unwrap();
        CHAIN.install(&conn).unwrap();

        conn.execute("INSERT INTO users (user_id, username) VALUES (1, 'a')", [])
            .unwrap();
        conn.execute(
            "INSERT INTO data_blocks (id, file_hash, fragment_count, added_bytes, file_size)
             VALUES ('blob1', x'00', 1, 0, 10)",
            [],
        )
        .unwrap();

        // FK surface holds: valid insert passes, dangling refs fail.
        conn.execute(
            "INSERT INTO inodes (id, owner_id, path, type, data_id)
             VALUES ('i1', 1, '/a', 0, 'blob1')",
            [],
        )
        .unwrap();
        assert!(
            conn.execute(
                "INSERT INTO inodes (id, owner_id, path, type, data_id)
                 VALUES ('i2', 99, '/b', 0, NULL)",
                [],
            )
            .is_err(),
            "unknown owner must be rejected"
        );
        assert!(
            conn.execute(
                "INSERT INTO inodes (id, owner_id, path, type, data_id)
                 VALUES ('i3', 1, '/c', 0, 'nope')",
                [],
            )
            .is_err(),
            "dangling blob reference must be rejected"
        );

        // Uninstall drops exactly the drive unit.
        conn.execute("DELETE FROM inodes", []).unwrap();
        uninstall_schema(&conn).unwrap();
        for table in TABLES {
            let exists: bool = conn
                .query_row(
                    "SELECT COUNT(*) > 0 FROM sqlite_master WHERE type='table' AND name=?",
                    [table],
                    |r| r.get(0),
                )
                .unwrap();
            assert!(!exists, "{table} must be gone after uninstall");
        }
        // Host + storage tables intact
        for table in ["users", "data_blocks", "fragment_hashes"] {
            let exists: bool = conn
                .query_row(
                    "SELECT COUNT(*) > 0 FROM sqlite_master WHERE type='table' AND name=?",
                    [table],
                    |r| r.get(0),
                )
                .unwrap();
            assert!(exists, "{table} must survive drive uninstall");
        }
    }

    /// The drive at ordinal 1 with one pending share from user 1 to user 2
    /// whose `file_access` is as given.
    fn v1_share_table(file_access: &[u8]) -> rusqlite::Connection {
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        conn.execute_batch(
            "CREATE TABLE users (user_id INTEGER PRIMARY KEY, username TEXT);
             CREATE TABLE nodes (node_id INTEGER PRIMARY KEY);",
        )
        .unwrap();
        hopnet_storage::store::CHAIN.install(&conn).unwrap();
        hopnet_common::chain::replay(&conn, &CHAIN, 1).unwrap();
        conn.execute_batch(
            "INSERT INTO users VALUES (1, 'a'), (2, 'b');
             INSERT INTO data_blocks (id, file_hash, fragment_count, added_bytes, file_size)
             VALUES ('b1', x'00', 1, 0, 10);",
        )
        .unwrap();
        conn.execute(
            "INSERT INTO incoming_shares VALUES ('s1', 'b1', 1, 2, ?1, X'AD', X'AE')",
            [file_access],
        )
        .unwrap();
        conn
    }

    // Impact: a share pending across the RFC-028 boundary is accepted
    // after it; the recipient must still open the file it carries.
    // Should: turn a pending share's raw X25519 file access into a grant
    // that opens to the same blob key for its recipient.
    // Should: keep the v0 display name and leave the share without a
    // display-name grant.
    #[test]
    fn step_0002_converts_a_pending_wrap_into_a_grant() {
        let bob = hopnet_crypto::UserCustody::from_keychain(&[2; 32]);
        let blob_id: hopnet_common::CustomUUID =
            "00000000-0000-7000-8000-0000000000b1".parse().unwrap();
        let key = hopnet_crypto::SymKey::generate();
        let access = hopnet_storage::crypto::wrap_blob_key(&blob_id, &bob.kem_key(), &key).unwrap();
        let (ephemeral, wrapped) = access.grant.to_x25519_v1().unwrap();
        let recipient = *bob.kem_key().as_legacy_bytes().unwrap();
        let v1 = bincode::serde::encode_to_vec(
            (&blob_id, recipient, ephemeral, wrapped.to_vec()),
            bincode::config::standard(),
        )
        .unwrap();
        let conn = v1_share_table(&v1);

        step_0002_grants::grants(&conn).unwrap();

        let (file_access, ephemeral, grant): (Vec<u8>, Vec<u8>, Option<Vec<u8>>) = conn
            .query_row(
                "SELECT file_access, display_ephemeral_pubkey, display_name_grant
                 FROM incoming_shares WHERE id = 's1'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .unwrap();
        let (converted, _) = bincode::serde::decode_from_slice::<hopnet_storage::BlobAccess, _>(
            &file_access,
            bincode::config::standard(),
        )
        .unwrap();
        assert_eq!(converted.blob_id, blob_id);
        assert_eq!(converted.recipient(), bob.kem_key().key_id());
        let opened = hopnet_storage::crypto::unwrap_blob_key(&converted, &bob).unwrap();
        assert_eq!(opened.expose_bytes(), key.expose_bytes());
        assert_eq!(ephemeral, vec![0xAD]);
        assert_eq!(grant, None);
    }

    // Should: fail the step on a file access that is not a v1 wrap,
    // leaving the table as it was.
    #[test]
    fn step_0002_refuses_a_malformed_file_access() {
        let conn = v1_share_table(&[0xAC]);
        conn.execute_batch("SAVEPOINT step").unwrap();
        assert!(step_0002_grants::grants(&conn).is_err());
        conn.execute_batch("ROLLBACK TO step; RELEASE step")
            .unwrap();
        let file_access: Vec<u8> = conn
            .query_row("SELECT file_access FROM incoming_shares", [], |r| r.get(0))
            .unwrap();
        assert_eq!(file_access, vec![0xAC]);
    }
}

//! Byzantine-input tests at the APPLICATION seam: forged transaction
//! signatures and invalid transactions must make `HopNetApplication`'s
//! Rule-8 validation reject the whole block before any node votes for it.
//!
//! The certificate-level adversarial cases (duplicate signers, forged vote
//! signatures, non-validator votes, sub-quorum certificates) live in
//! hopnet-consensus's `verify` tests — the engine crate owns that layer.

use crate::consensus::malachite::app::HopNetApplication;
use crate::consensus::tests::{MockNetwork, MockUser};
use crate::consensus::types::Transactions;
use hopnet_consensus::context::Height;
use hopnet_consensus::store::SqliteStorage;
use hopnet_consensus::traits::ValidationVerdict;
use hopnet_consensus::traits::{Application, ValidationOrigin};
use hopnet_consensus::types as engine;

type PoolStorage = SqliteStorage<r2d2::PooledConnection<r2d2_sqlite::SqliteConnectionManager>>;

/// A function whose handler accepts everything, so that only the checks
/// under test can refuse a block.
const ACCEPTED_FN: &str = "test.stale_proposal_ok";

/// Build the engine-shape block at height 1 (parent = the installed genesis)
/// containing `txs`, then run the receiver-side Rule-8 validation the way the
/// host does: inside a rolled-back DB transaction. Shared with the regenesis
/// boundary tests (RFC-019 S5).
pub(super) fn validate_at_height_1(
    app_state: &crate::AppState,
    txs: Vec<crate::consensus::types::Transaction>,
) -> ValidationVerdict {
    let mut conn = app_state.db_pool.get().expect("pool");
    let parent: Vec<u8> = conn
        .query_row(
            "SELECT block_hash FROM decided_blocks WHERE height = 0",
            [],
            |row| row.get(0),
        )
        .expect("genesis installed");
    let parent_hash =
        engine::Blake3Hash::from_bytes(parent.as_slice().try_into().expect("32 bytes"));

    let block = engine::Block::new(engine::BlockData {
        height: 1,
        round: 0,
        parent_hash: Some(parent_hash),
        transactions: Transactions(txs),
    })
    .expect("block build");

    let app_conn = app_state.db_pool.get().expect("app conn");
    let mut app = HopNetApplication::new(app_state.clone(), app_conn);
    let mut db_tx = conn.transaction().expect("tx");
    // Rolled back on drop — validation must not mutate state.
    <HopNetApplication as Application<PoolStorage>>::validate_block(
        &mut app,
        Height(1),
        &block,
        &mut db_tx,
        ValidationOrigin::Live,
    )
}

// Should: reject a block containing a transaction that claims node 0's
// identity but carries node 1's signature.
// Should not: let submitter identity and signature diverge.
// Impact: Byzantine proposers cannot impersonate other nodes in proposals.
#[test]
fn test_forged_node_signature() {
    let network = MockNetwork::setup_with_validators(3);
    let node0 = &network.nodes[0];
    let node1 = &network.nodes[1];

    // Claims to be node 0, signed with node 1's key.
    let forged_tx = crate::consensus::types::Transaction::new(
        &node0.chain_id(),
        ACCEPTED_FN.to_string(),
        vec![1, 2, 3],
        node0.node_id,
        &node1.signing_key,
    )
    .expect("sign");

    assert_eq!(
        validate_at_height_1(&node0.app_state, vec![forged_tx]),
        ValidationVerdict::Invalid,
        "Block with forged node signature must be rejected"
    );
}

// Should: reject a block containing a transaction that claims user 0's
// identity but carries user 1's signature.
// Should not: accept user identity theft even when the node signature is valid.
// Impact: a compromised node cannot forge user-authorized operations.
#[test]
fn test_forged_user_signature() {
    let network = MockNetwork::setup_with_validators(3);
    let node = &network.nodes[0];
    let user0 = &network.users[0];
    let user1 = MockUser::new(1);

    // Add user1 to the database so pubkey lookup works
    for net_node in &network.nodes {
        let db = net_node.app_state.db_pool.get().expect("Failed to get DB");
        let (_, x25519_pubkey) =
            crate::auth::user_public_keys(&super::custody_of(&user1.signing_key)).unwrap();
        db.execute(
            "INSERT INTO users (user_id, username, pubkey, x25519_pubkey, encrypted_privkey, key_salt) VALUES (?, ?, ?, ?, ?, ?)",
            rusqlite::params![
                user1.user_id,
                format!("user_{}", user1.user_id),
                user1.verifying_key,
                x25519_pubkey,
                vec![0u8; 44],
                vec![0u8; 16]
            ]
        ).expect("Failed to insert user1");
    }

    // Claims to be user 0, signed with user 1's key.
    let forged_tx = crate::consensus::types::Transaction::new_with_user(
        &node.chain_id(),
        ACCEPTED_FN.to_string(),
        vec![1, 2, 3],
        node.node_id,
        &node.signing_key,
        user0.user_id,
        &super::custody_of(&user1.signing_key),
    )
    .expect("sign");

    assert_eq!(
        validate_at_height_1(&node.app_state, vec![forged_tx]),
        ValidationVerdict::Invalid,
        "Block with forged user signature must be rejected"
    );
}

// Should: reject the ENTIRE block when one of its transactions carries a
// forged signature, even if the others are valid (all-or-nothing).
// Should not: partially accept a block.
// Impact: a Byzantine proposer cannot smuggle one bad transaction inside a
// batch of good ones.
#[test]
fn test_one_invalid_tx_rejects_block() {
    let network = MockNetwork::setup_with_validators(3);
    let node0 = &network.nodes[0];
    let node1 = &network.nodes[1];

    // 5 well-signed transactions
    let mut transactions = Vec::new();
    for i in 0..5 {
        let tx = crate::consensus::types::Transaction::new(
            &node0.chain_id(),
            ACCEPTED_FN.to_string(),
            vec![i as u8; 10],
            node0.node_id,
            &node0.signing_key,
        )
        .expect("Failed to create valid transaction");
        transactions.push(tx);
    }

    // 1 transaction with a corrupted (wrong-key) signature
    let invalid_tx = crate::consensus::types::Transaction::new(
        &node0.chain_id(),
        ACCEPTED_FN.to_string(),
        vec![99; 10],
        node0.node_id,
        &node1.signing_key,
    )
    .expect("Failed to create transaction");
    transactions.push(invalid_tx);

    assert_eq!(
        validate_at_height_1(&node0.app_state, transactions),
        ValidationVerdict::Invalid,
        "Block containing one forged transaction must be rejected wholesale"
    );
}

fn signed(node: &super::MockNode, chain_id: &engine::Blake3Hash) -> engine::Transaction {
    engine::Transaction::new(
        chain_id,
        ACCEPTED_FN.to_string(),
        vec![7],
        node.node_id,
        &node.signing_key,
    )
    .expect("sign")
}

// Should: accept a block of transactions signed for this chain.
#[test]
fn a_block_signed_for_this_chain_is_votable() {
    let network = MockNetwork::setup_with_validators(1);
    let node = &network.nodes[0];
    assert_eq!(
        validate_at_height_1(&node.app_state, vec![signed(node, &node.chain_id())]),
        ValidationVerdict::Valid,
    );
}

// Impact: before format 2 a decided transaction could be replayed under a
// fresh nonce, in a later epoch, or in another mesh sharing a key.
// Should: refuse a block carrying a genuine transaction under another nonce,
// or one signed for another chain.
#[test]
fn a_replayed_transaction_is_refused() {
    let network = MockNetwork::setup_with_validators(1);
    let node = &network.nodes[0];

    let mut renonced = signed(node, &node.chain_id());
    renonced.nonce = hopnet_common::CustomUUID::new(None);
    assert_eq!(
        validate_at_height_1(&node.app_state, vec![renonced]),
        ValidationVerdict::Invalid,
        "a fresh nonce must not revive a signature"
    );

    let elsewhere = engine::Blake3Hash::from_bytes([0x5A; 32]);
    assert_eq!(
        validate_at_height_1(&node.app_state, vec![signed(node, &elsewhere)]),
        ValidationVerdict::Invalid,
        "a signature for another chain must not count here"
    );
}

/// A transaction as releases before compat generation 2 signed it.
fn signed_v1(node: &super::MockNode) -> engine::Transaction {
    let rpc = engine::RpcCall {
        function: ACCEPTED_FN.to_string(),
        payload: vec![7],
    };
    let signature = rpc.sign_v1(&node.signing_key).expect("sign");
    engine::Transaction {
        rpc,
        nonce: hopnet_common::CustomUUID::new(None),
        auth: engine::TxAuth::V1 {
            submitter: engine::SignedIdentity {
                id: node.node_id,
                signature,
            },
            user: None,
        },
    }
}

// Impact: format-1 signatures bind neither chain nor nonce; accepting one
// anywhere new keeps the replay open.
// Should: refuse a proposed block and a forward carrying a correctly signed
// format-1 transaction.
#[test]
fn format_1_is_refused_in_new_blocks_and_forwards() {
    let network = MockNetwork::setup_with_validators(1);
    let node = &network.nodes[0];
    assert_eq!(
        validate_at_height_1(&node.app_state, vec![signed_v1(node)]),
        ValidationVerdict::Invalid,
    );

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let response = rt.block_on(crate::consensus::rpc::handle_transaction_forward(
        crate::consensus::rpc::TransactionForwardRequest {
            transactions: vec![signed_v1(node)],
            height: 1,
        },
        &node.app_state,
    ));
    assert!(matches!(
        response.results.as_slice(),
        [crate::consensus::rpc::TransactionForwardResult::Rejected { .. }]
    ));
}

//! Epoch join (RFC-019 S7): the ONLINE half of a straggler's rejoin.
//!
//! A node that slept through a regenesis wakes with a sealed epoch's
//! history and peers that refuse it — the structured epoch-mismatch
//! refusal is its signpost here. This module fetches the lineage chain
//! and the boundary snapshot from peers, verifies both against the
//! node's own last-trusted state (never against the server), STAGES the
//! verified inputs beside the database, and requests a restart. The
//! rebuild itself belongs to the boot path: swapping the live database
//! is only safe before the pool opens, and the machinery to do it —
//! certified import, node-local carry, atomic swap, rollback window —
//! already exists there from S6.
//!
//! Nothing here ever touches the live database. The worst outcome of a
//! lying peer is a wasted download: no staged input is acted on until
//! the boot path re-verifies it.

use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;
use std::time::Duration;

use hopnet_comms::{BoxFuture, PeerRef, Rpc};
use serde::{Deserialize, Serialize};

use crate::AppState;
use crate::first_join::FirstJoin;
use crate::net::{decode_payload, encode_payload};
use crate::regenesis::genesis::{self, ChainAnchor, LineageRecord};
use crate::regenesis::rpc::{RegenesisNetRequest, RegenesisNetResponse, SNAPSHOT_CHUNK_MAX};

/// Staging lives beside the database, like the awaiting-upgrade marker.
pub const JOIN_STAGING_DIR: &str = "join-staging";

/// Written LAST: its presence means every other staged file is complete
/// and verified. Anything else on disk is a resumable partial.
const MANIFEST_FILENAME: &str = "manifest.bin";
const SNAPSHOT_FILENAME: &str = "snapshot.bin";
const SNAPSHOT_PARTIAL_SUFFIX: &str = ".bin.partial";

/// Lineage records are small, but the first snapshot request makes the
/// server hash its whole artifact.
const INFO_TIMEOUT: Duration = Duration::from_secs(10);
const SNAPSHOT_INFO_TIMEOUT: Duration = Duration::from_secs(60);
const CHUNK_TIMEOUT: Duration = Duration::from_secs(60);
/// What one request asks for, below the 4 MiB a server allows: a chunk that
/// times out is lost whole, so this over CHUNK_TIMEOUT is the slowest link
/// that can still join (17 KiB/s).
const CHUNK_LEN: u64 = 1024 * 1024;
const _: () = assert!(CHUNK_LEN <= SNAPSHOT_CHUNK_MAX);

/// What the boot path needs to know about a completed staging, and the
/// completion marker itself.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StagedJoinManifest {
    pub format_version: u16,
    /// The epoch this node was on when it staged (the anchor's epoch).
    pub from_epoch: u64,
    pub target_epoch: u64,
    /// Contiguous `from_epoch + 1 ..= target_epoch`.
    pub lineage_epochs: Vec<u64>,
    /// The version the target epoch requires. Carried here so the boot
    /// path can run its version gate before reading, verifying, or
    /// importing anything — an old binary must never build the new
    /// epoch's database.
    pub required_version_code: u32,
    pub snapshot_hash: [u8; 32],
    pub snapshot_len: u64,
    /// Operator re-trust: the epoch identity the operator named out of
    /// band. `Some` swaps the OVERLAP check for a fingerprint match on the
    /// epoch actually reached; chain-id linkage, per-hop quorum and the
    /// snapshot hash are enforced either way.
    ///
    /// Persisted rather than recomputed because the boot path re-verifies
    /// the staged chain from scratch after a restart, and must reach the
    /// same verdict — dropping the anchor to "trust anything" there would
    /// reopen the hole the online side just closed.
    pub manual_fingerprint: Option<[u8; 32]>,
}

/// One request/response against a peer's "regenesis" scope. Abstracted
/// so the fetch, resume, and verification logic is exercised without a
/// mesh — the wire hop itself is covered by the in-process mesh tests.
pub trait JoinTransport: Send + Sync {
    fn request(
        &self,
        peer: PeerRef,
        req: RegenesisNetRequest,
        timeout: Duration,
    ) -> BoxFuture<'_, Result<RegenesisNetResponse, String>>;
}

/// Production transport: the "regenesis" comms scope.
pub struct CommsTransport {
    pub comms: hopnet_comms::IrohComms,
}

impl JoinTransport for CommsTransport {
    fn request(
        &self,
        peer: PeerRef,
        req: RegenesisNetRequest,
        timeout: Duration,
    ) -> BoxFuture<'_, Result<RegenesisNetResponse, String>> {
        Box::pin(async move {
            // Plain rpc is enough while generations 1 and 2 are
            // byte-identical for this scope (the compat_g2 equality
            // goldens); the first divergent mint moves this to
            // rpc_negotiated and decodes per generation.
            let reply = self
                .comms
                .rpc(&peer, "regenesis", encode_payload(&req), timeout)
                .await
                .map_err(|e| e.to_string())?;
            decode_payload(&reply).map_err(|e| e.to_string())
        })
    }
}

/// Where the trust root comes from.
pub enum JoinAnchor {
    /// This node's own last-trusted state (the ordinary straggler).
    OwnDb,
    /// An operator named a peer AND the epoch identity they expect: fetch
    /// from that peer alone, and root the chain in the fingerprint instead
    /// of the overlap rule (the join ceremony, re-invoked).
    ///
    /// The fingerprint is required, not optional. Without it the record's
    /// own declared validator set would be verifying the record's own
    /// certificate, so any peer could serve a wholly fabricated epoch and
    /// have it accepted — the overlap rule was the only thing making a
    /// peer-supplied record trustworthy.
    Manual {
        peer: PeerRef,
        /// Expected chain id of the target epoch, supplied out of band.
        expect_chain_id: [u8; 32],
    },
}

/// Progress/last-error for the status surface — latest wins, exactly
/// like the boot path's boundary error.
static JOIN_STATE: std::sync::Mutex<Option<String>> = std::sync::Mutex::new(None);

pub fn join_state() -> Option<String> {
    JOIN_STATE.lock().ok().and_then(|g| g.clone())
}

/// Logged when it changes: a node that stays behind is triggered, and says
/// the same thing, every probe.
fn set_state(s: impl Into<String>) {
    let s = s.into();
    if let Ok(mut slot) = JOIN_STATE.lock() {
        if slot.as_ref() != Some(&s) {
            tracing::info!("epoch join: {s}");
        }
        *slot = Some(s);
    }
}

/// Keep a failed attempt's reason on the status surface until the next one.
pub(crate) fn record_join_failure(reason: &str) {
    if let Ok(mut slot) = JOIN_STATE.lock() {
        *slot = Some(format!("failed: {reason}"));
    }
}

pub fn staging_path(db_path: &str) -> PathBuf {
    Path::new(db_path)
        .parent()
        .map(|p| p.join(JOIN_STAGING_DIR))
        .unwrap_or_else(|| PathBuf::from(JOIN_STAGING_DIR))
}

pub fn manifest_path(staging: &Path) -> PathBuf {
    staging.join(MANIFEST_FILENAME)
}

pub fn staged_snapshot_path(staging: &Path) -> PathBuf {
    staging.join(SNAPSHOT_FILENAME)
}

/// Named by the snapshot it holds a prefix of: the mesh may move to
/// another epoch between attempts, and its bytes must not be appended to
/// this one's.
fn staged_partial_path(staging: &Path, snapshot_hash: &[u8; 32]) -> PathBuf {
    let id = hex::encode(&snapshot_hash[..8]);
    staging.join(format!("snapshot-{id}{SNAPSHOT_PARTIAL_SUFFIX}"))
}

/// Up to a GiB each, and no use to anyone once the mesh has moved on.
fn remove_other_partials(staging: &Path, keep: &Path) {
    let Ok(entries) = std::fs::read_dir(staging) else {
        return;
    };
    for path in entries.flatten().map(|e| e.path()) {
        let is_partial = path
            .file_name()
            .is_some_and(|n| n.to_string_lossy().ends_with(SNAPSHOT_PARTIAL_SUFFIX));
        if is_partial && path != keep {
            tracing::info!(path = %path.display(), "removing another snapshot's partial download");
            let _ = std::fs::remove_file(&path);
        }
    }
}

fn staged_lineage_path(staging: &Path, epoch: u64) -> PathBuf {
    staging.join(format!("epoch-{epoch}.bin"))
}

/// Read a COMPLETE staging's manifest, if one is present.
pub fn read_manifest(staging: &Path) -> Option<StagedJoinManifest> {
    let bytes = std::fs::read(manifest_path(staging)).ok()?;
    bincode::serde::decode_from_slice(&bytes, bincode::config::standard())
        .ok()
        .map(|(m, _)| m)
}

/// Read the staged lineage records named by a manifest, in order.
pub fn read_staged_lineage(
    staging: &Path,
    manifest: &StagedJoinManifest,
) -> Result<Vec<LineageRecord>, String> {
    manifest
        .lineage_epochs
        .iter()
        .map(|&epoch| {
            let path = staged_lineage_path(staging, epoch);
            let bytes =
                std::fs::read(&path).map_err(|e| format!("staged lineage epoch {epoch}: {e}"))?;
            genesis::decode_lineage(&bytes)
        })
        .collect()
}

pub fn clear_staging(staging: &Path) {
    if staging.exists()
        && let Err(e) = std::fs::remove_dir_all(staging)
    {
        tracing::warn!(path = %staging.display(), "join staging cleanup failed: {e}");
    }
}

fn write_atomic(path: &Path, bytes: &[u8]) -> Result<(), String> {
    let tmp = path.with_extension(format!("tmp.{}", std::process::id()));
    std::fs::write(&tmp, bytes).map_err(|e| format!("write {}: {e}", tmp.display()))?;
    std::fs::rename(&tmp, path).map_err(|e| format!("rename to {}: {e}", path.display()))
}

/// The whole online side: fetch, verify, stage, request restart. Never
/// touches the live database.
///
/// `Ok(())` means staging is complete: `finish_staged` then restarts into
/// the epoch, activating the release it requires if that is staged here, or
/// marks the node as awaiting the upgrade. The boot path checks the version
/// again before anything schema-touching, so the wrong binary never builds
/// the new epoch database.
pub async fn run_epoch_join(
    app_state: &AppState,
    db_path: &str,
    anchor: JoinAnchor,
    peers: Vec<PeerRef>,
) -> Result<(), String> {
    let activation = crate::upgrade::ActivationEnv::from_env();
    let transport = CommsTransport {
        comms: app_state.comms.clone(),
    };
    run_epoch_join_with(
        app_state,
        db_path,
        anchor,
        peers,
        &transport,
        crate::version::effective_running_code(),
        activation.as_ref(),
    )
    .await
}

/// `run_epoch_join` over an explicit transport, with `running_code`
/// injected by the caller — the same shape as `boot_transition`, so the
/// version gate is testable without touching process env.
pub async fn run_epoch_join_with(
    app_state: &AppState,
    db_path: &str,
    anchor: JoinAnchor,
    peers: Vec<PeerRef>,
    transport: &dyn JoinTransport,
    running_code: u32,
    activation: Option<&crate::upgrade::ActivationEnv>,
) -> Result<(), String> {
    let staging = staging_path(db_path);

    // Idempotent: a complete staging is already verified, so re-signal
    // rather than refetching (a restart that raced the signal, or a
    // second trigger firing — several can observe the same epoch-ahead
    // peer at once).
    //
    // The version gate applies here EXACTLY as it does on the fetch
    // path. Signalling unconditionally would restart a node into a
    // binary that can only park again: the boot path's staged-join gate
    // refuses the epoch, so the node exits, boots, parks, and is briefly
    // unreachable for nothing.
    if let Some(m) = read_manifest(&staging) {
        finish_staged(
            app_state,
            db_path,
            m.target_epoch,
            m.required_version_code,
            running_code,
            activation,
        )
        .await;
        return Ok(());
    }
    if peers.is_empty() {
        return Err("no peers to join from".into());
    }

    let manual_fingerprint = match anchor {
        JoinAnchor::Manual {
            expect_chain_id, ..
        } => Some(expect_chain_id),
        JoinAnchor::OwnDb => None,
    };
    let chain_anchor = {
        let conn = app_state
            .db_pool
            .get()
            .map_err(|e| format!("db conn: {e}"))?;
        let mut a = ChainAnchor::from_db(&conn)?;
        if let Some(fp) = manual_fingerprint {
            // The operator is overriding weak subjectivity, so their
            // fingerprint takes its place as the root. NOT a waiver: the
            // chain must terminate in exactly this identity.
            a.trust = genesis::ChainTrust::Fingerprint(fp);
        }
        a
    };
    let my_epoch = chain_anchor.epoch;

    set_state(format!("fetching lineage from epoch {}", my_epoch + 1));
    let records = fetch_lineage_chain(transport, &peers, my_epoch).await?;
    let target = genesis::verify_lineage_chain(&records, chain_anchor)?;
    let target_record = &target.record;
    set_state(format!(
        "verified lineage to epoch {} ({} hop(s))",
        target_record.epoch,
        records.len()
    ));

    // Fetched whatever version the epoch requires: the download is the
    // slow part and the bytes are certified, so the right binary boots
    // straight into the rebuild.
    std::fs::create_dir_all(&staging).map_err(|e| format!("staging dir: {e}"))?;
    let len = fetch_snapshot(
        transport,
        &peers,
        target_record.epoch,
        &target_record.snapshot_hash,
        &staging,
        &app_state.first_join,
    )
    .await?;
    stage_manifest(
        &staging,
        &records,
        target_record,
        my_epoch,
        len,
        manual_fingerprint,
    )?;
    finish_staged(
        app_state,
        db_path,
        target_record.epoch,
        target_record.required_version_code,
        running_code,
        activation,
    )
    .await;
    Ok(())
}

/// What a complete staging leads to: a restart when this binary, or a
/// release already staged on this node, can build the epoch; otherwise
/// the awaiting-upgrade marker. The triggers keep firing while the node is
/// behind, so a release staged later is picked up by the next one.
async fn finish_staged(
    app_state: &AppState,
    db_path: &str,
    epoch: u64,
    required: u32,
    running: u32,
    activation: Option<&crate::upgrade::ActivationEnv>,
) {
    if running == required {
        set_state(format!("staged for epoch {epoch} — requesting restart"));
        app_state.restart_signal.notify_one();
        return;
    }
    let version = crate::version::format_code(required);
    let refusal = match activation.cloned() {
        // Blocking: it hashes the staged release or runs its `--version`.
        Some(env) => tokio::task::spawn_blocking(move || env.try_activate(required))
            .await
            .unwrap_or_else(|e| Err(format!("activation task: {e}")))
            .err(),
        None => Some("this deployment does not activate releases itself".to_string()),
    };
    match refusal {
        None => {
            set_state(format!(
                "staged for epoch {epoch}, activated {version} — requesting restart"
            ));
            // An earlier trigger may have marked the node before the
            // release was staged.
            crate::regenesis::boot::clear_awaiting_marker(db_path);
            app_state.restart_signal.notify_one();
        }
        Some(reason) => {
            set_state(format!(
                "staged for epoch {epoch}, but it requires version {version} (running {}) — \
                 awaiting upgrade: {reason}",
                crate::version::format_code(running),
            ));
            crate::regenesis::boot::write_awaiting_marker(db_path, required);
        }
    }
}

fn stage_manifest(
    staging: &Path,
    records: &[LineageRecord],
    target: &genesis::EpochGenesisRecord,
    from_epoch: u64,
    snapshot_len: u64,
    manual_fingerprint: Option<[u8; 32]>,
) -> Result<(), String> {
    let mut lineage_epochs = Vec::with_capacity(records.len());
    for lr in records {
        let bytes = bincode::serde::encode_to_vec(lr, bincode::config::standard())
            .map_err(|e| format!("lineage encode: {e}"))?;
        write_atomic(&staged_lineage_path(staging, lr.record.epoch), &bytes)?;
        lineage_epochs.push(lr.record.epoch);
    }
    let manifest = StagedJoinManifest {
        format_version: 1,
        from_epoch,
        target_epoch: target.epoch,
        lineage_epochs,
        required_version_code: target.required_version_code,
        snapshot_hash: target.snapshot_hash,
        snapshot_len,
        manual_fingerprint,
    };
    let bytes = bincode::serde::encode_to_vec(&manifest, bincode::config::standard())
        .map_err(|e| format!("manifest encode: {e}"))?;
    // LAST — the completion marker.
    write_atomic(&manifest_path(staging), &bytes)
}

/// Fetch lineage records from `my_epoch + 1` up to whatever the mesh's
/// current epoch is, rotating peers on failure and looping batches until
/// a peer reports it has no more.
async fn fetch_lineage_chain(
    transport: &dyn JoinTransport,
    peers: &[PeerRef],
    my_epoch: u64,
) -> Result<Vec<LineageRecord>, String> {
    let mut records: Vec<LineageRecord> = Vec::new();
    let mut last_err = "no peer served lineage".to_string();

    'outer: loop {
        let next_epoch = my_epoch + 1 + records.len() as u64;
        let mut progressed = false;
        for peer in peers {
            match request(
                transport,
                *peer,
                RegenesisNetRequest::LineageFetch {
                    from_epoch: next_epoch,
                },
                INFO_TIMEOUT,
            )
            .await
            {
                Ok(RegenesisNetResponse::Lineage { records: raw }) => {
                    for bytes in &raw {
                        records.push(genesis::decode_lineage(bytes)?);
                    }
                    progressed = !raw.is_empty();
                    if progressed {
                        continue 'outer;
                    }
                }
                Ok(RegenesisNetResponse::NotAvailable { reason }) => {
                    // No record at next_epoch: this peer has nothing
                    // further. With records already in hand that is the
                    // end of the chain.
                    last_err = reason;
                    if !records.is_empty() {
                        break 'outer;
                    }
                }
                Ok(other) => last_err = format!("node {}: unexpected {other:?}", peer.node_id),
                Err(e) => last_err = format!("node {}: {e}", peer.node_id),
            }
        }
        if !progressed {
            break;
        }
    }

    if records.is_empty() {
        return Err(format!("lineage fetch: {last_err}"));
    }
    Ok(records)
}

/// Download the boundary artifact into staging and verify it against the
/// certified hash. Resumes from whatever the partial already holds —
/// across peer rotations AND across restarts.
async fn fetch_snapshot(
    transport: &dyn JoinTransport,
    peers: &[PeerRef],
    epoch: u64,
    expected: &[u8; 32],
    staging: &Path,
    first_join: &FirstJoin,
) -> Result<u64, String> {
    let staged = staged_snapshot_path(staging);
    if let Ok(bytes) = std::fs::read(&staged)
        && blake3::hash(&bytes).as_bytes() == expected
    {
        // Downloaded by an attempt that was cut short after it.
        return Ok(bytes.len() as u64);
    }
    let partial = staged_partial_path(staging, expected);
    remove_other_partials(staging, &partial);
    let mut last_err = "no peer served the snapshot".to_string();

    for peer in peers {
        let total = match request(
            transport,
            *peer,
            RegenesisNetRequest::SnapshotInfo { epoch },
            SNAPSHOT_INFO_TIMEOUT,
        )
        .await
        {
            Ok(RegenesisNetResponse::SnapshotInfo {
                total_len,
                snapshot_hash,
                ..
            }) => {
                if &snapshot_hash != expected {
                    last_err = format!(
                        "node {} offers a snapshot the lineage does not certify",
                        peer.node_id
                    );
                    continue;
                }
                total_len
            }
            Ok(RegenesisNetResponse::NotAvailable { reason }) => {
                last_err = format!("node {}: {reason}", peer.node_id);
                continue;
            }
            Ok(other) => {
                last_err = format!("node {}: unexpected {other:?}", peer.node_id);
                continue;
            }
            Err(e) => {
                last_err = format!("node {}: {e}", peer.node_id);
                continue;
            }
        };

        match download_from(transport, peer, epoch, total, &partial, first_join).await {
            Ok(()) => {}
            Err(e) => {
                last_err = format!("node {}: {e}", peer.node_id);
                continue;
            }
        }

        let bytes = std::fs::read(&partial).map_err(|e| format!("read staged snapshot: {e}"))?;
        if blake3::hash(&bytes).as_bytes() != expected {
            // Certified bytes did not materialize: discard and rotate —
            // never import what the lineage does not vouch for.
            let _ = std::fs::remove_file(&partial);
            last_err = format!("node {} served a snapshot failing its hash", peer.node_id);
            continue;
        }
        std::fs::rename(&partial, staged_snapshot_path(staging))
            .map_err(|e| format!("stage snapshot: {e}"))?;
        return Ok(bytes.len() as u64);
    }
    Err(format!("snapshot fetch: {last_err}"))
}

async fn download_from(
    transport: &dyn JoinTransport,
    peer: &PeerRef,
    epoch: u64,
    total: u64,
    partial: &Path,
    first_join: &FirstJoin,
) -> Result<(), String> {
    use std::io::Write as _;

    let mut have = std::fs::metadata(partial).map(|m| m.len()).unwrap_or(0);
    if have > total {
        // A shorter artifact than we already hold: the partial belongs to
        // a different attempt. Start over.
        let _ = std::fs::remove_file(partial);
        have = 0;
    }
    let mut file = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(partial)
        .map_err(|e| format!("open partial: {e}"))?;

    first_join.downloading(have, total);
    while have < total {
        let len = CHUNK_LEN.min(total - have);
        let resp = request(
            transport,
            *peer,
            RegenesisNetRequest::SnapshotChunk {
                epoch,
                offset: have,
                len,
            },
            CHUNK_TIMEOUT,
        )
        .await?;
        let RegenesisNetResponse::SnapshotChunk { data } = resp else {
            return Err(format!("unexpected chunk response: {resp:?}"));
        };
        if data.is_empty() {
            return Err(format!("empty chunk at offset {have} of {total}"));
        }
        file.write_all(&data).map_err(|e| format!("append: {e}"))?;
        have += data.len() as u64;
        first_join.downloading(have, total);
        set_state(format!(
            "snapshot {}/{} KiB from node {}",
            have / 1024,
            total / 1024,
            peer.node_id
        ));
    }
    file.flush().map_err(|e| format!("flush: {e}"))?;
    Ok(())
}

async fn request(
    transport: &dyn JoinTransport,
    peer: PeerRef,
    req: RegenesisNetRequest,
    timeout: Duration,
) -> Result<RegenesisNetResponse, String> {
    transport.request(peer, req, timeout).await
}

/// A brand-new node joining a mesh that is already past epoch 1
/// (RFC-019 S7): epoch join SUBSUMES the height-0 bootstrap.
///
/// Unlike a straggler this runs IN PROCESS, with no restart. There is no
/// file to swap and no pool-visible state to invalidate: a joining
/// database holds exactly one row (`this_node`), and the import refuses
/// outright unless every exported table is empty, so the precondition is
/// machine-checked rather than assumed.
///
/// Trust is rooted in the join ceremony itself — the same TOFU the
/// original height-0 bootstrap uses — and from there the FULL lineage
/// chain is verified, so the joiner ends up with every record it needs
/// to answer the next straggler.
pub async fn epoch_join_bootstrap(
    app_state: &AppState,
    data_dir: &Path,
    target_epoch: u64,
    peers: &[PeerRef],
    running_code: u32,
) -> Result<(), crate::consensus::malachite::engine::JoinError> {
    let transport = CommsTransport {
        comms: app_state.comms.clone(),
    };
    epoch_join_bootstrap_with(
        app_state,
        data_dir,
        target_epoch,
        peers,
        running_code,
        &transport,
    )
    .await
}

/// Genesis + fresh consensus meta for an in-process join — one shape
/// for the direct and scratch paths.
fn install_join_genesis(
    tx: &rusqlite::Connection,
    block: &hopnet_consensus::types::Block,
    cert: &hopnet_consensus::codec::WireCommitCertificate,
    profile: &hopnet_consensus::config::QuorumProfile,
    record: &genesis::EpochGenesisRecord,
) -> Result<(), String> {
    // Belt-and-braces (RFC-020 S6): the fresh in-process path never
    // wipes consensus_meta wholesale (unlike the epoch build's prune),
    // and a join lands verified state — any dissent record is stale.
    // Unreachable by a dissenter today (this path refuses non-empty
    // exported tables), but cheap; the clear_seal_state precedent.
    tx.execute(
        "DELETE FROM consensus_meta WHERE key = ?1",
        [crate::regenesis::seal::META_DISSENT_AT],
    )
    .map_err(|e| format!("dissent clear: {e}"))?;
    hopnet_consensus::store::install_genesis(tx, block, cert)
        .map_err(|e| format!("install genesis: {e}"))?;
    hopnet_consensus::store::meta_put(
        tx,
        hopnet_consensus::store::META_CHAIN_ID,
        block.block_hash.as_bytes().as_slice(),
    )
    .map_err(|e| format!("chain id: {e}"))?;
    hopnet_consensus::store::meta_put(
        tx,
        hopnet_consensus::store::META_QUORUM_PROFILE,
        profile.as_str().as_bytes(),
    )
    .map_err(|e| format!("quorum profile: {e}"))?;
    hopnet_consensus::store::meta_put(tx, genesis::META_EPOCH, &record.epoch.to_be_bytes())
        .map_err(|e| format!("epoch: {e}"))?;
    hopnet_consensus::store::meta_put(
        tx,
        genesis::META_EPOCH_GENESIS_HEIGHT,
        &record.seal_height.to_be_bytes(),
    )
    .map_err(|e| format!("epoch genesis height: {e}"))?;
    Ok(())
}

/// `epoch_join_bootstrap` over an explicit transport.
pub async fn epoch_join_bootstrap_with(
    app_state: &AppState,
    data_dir: &Path,
    target_epoch: u64,
    peers: &[PeerRef],
    running_code: u32,
    transport: &dyn JoinTransport,
) -> Result<(), crate::consensus::malachite::engine::JoinError> {
    set_state(format!("joining epoch {target_epoch} from scratch"));

    // The whole chain from the first boundary: cheap (records are bytes),
    // and it leaves this node able to serve any straggler afterwards.
    let records = fetch_lineage_chain(transport, peers, 1).await?;

    // Install-time anchor check (RFC-025 S5): the first record's
    // back-pointer IS the epoch-1 chain id — the same field mesh_magic
    // later derives the boot magic from, so agreement with the entered
    // code holds by construction. Defense against a lying coordinator;
    // gated on a code being present (stragglers never entered one).
    if let Some(entered) = app_state.entered_join_code.get() {
        let installed = records[0].record.prev_chain_id;
        if installed[..4] != entered[..] {
            return Err(
                crate::consensus::malachite::engine::JoinError::AnchorMismatch {
                    installed,
                    entered: *entered,
                },
            );
        }
    }

    let target = genesis::verify_lineage_chain(&records, ChainAnchor::tofu(&records[0]))?;
    let record = &target.record;
    // Newer is the mesh having moved on since it sent the JoinInfo: the
    // chain verifies the same. Older is a peer that is behind.
    if record.epoch < target_epoch {
        return Err(format!(
            "mesh offered epoch {} but the coordinator said {target_epoch}",
            record.epoch
        )
        .into());
    }
    if running_code != record.required_version_code {
        return Err(
            crate::consensus::malachite::engine::JoinError::VersionMismatch {
                epoch: record.epoch,
                required: record.required_version_code,
                running: running_code,
            },
        );
    }

    // Reuse the straggler's staging for the download: resumable, and
    // cleaned up once imported.
    let staging = data_dir.join(JOIN_STAGING_DIR);
    std::fs::create_dir_all(&staging).map_err(|e| format!("staging dir: {e}"))?;
    fetch_snapshot(
        transport,
        peers,
        record.epoch,
        &record.snapshot_hash,
        &staging,
        &app_state.first_join,
    )
    .await?;
    app_state.first_join.importing();
    let artifact = std::fs::read(staged_snapshot_path(&staging))
        .map_err(|e| format!("staged snapshot: {e}"))?;

    let block = genesis::genesis_block_for(record)?;
    let cert = genesis::synthetic_genesis_cert(&block);
    let profile = hopnet_consensus::config::QuorumProfile::parse(&record.quorum_profile)
        .ok_or_else(|| format!("unknown quorum profile {:?}", record.quorum_profile))?;

    // The artifact's shape decides the path (RFC-020 S5): an artifact
    // at every module's head imports directly (the common case — every
    // epoch not following a schema migration); anything older-shaped
    // (the pre-split cutover artifact, or back-ordinal sections after
    // a migration boundary) is built and verified at ITS shape in a
    // scratch database and transplanted — all in-process, no restart.
    let headers = hopnet_common::snapshot::read_section_headers(&artifact)
        .map_err(|e| format!("artifact headers: {e}"))?;
    let plan = crate::db::snapshot::resolve_import_plan(&headers)
        .map_err(|e| format!("import plan: {e}"))?;
    let at_head = !plan.pre_split
        && crate::db::chains::chains().iter().all(|c| {
            plan.targets
                .get(c.module)
                .is_none_or(|target| *target == c.head())
        });

    // Keep every verified record — a joiner becomes a server. BEFORE the
    // import commits: a database past epoch 1 without them can't derive
    // its mesh code, and would refuse every boot.
    for lr in &records {
        let bytes = bincode::serde::encode_to_vec(lr, bincode::config::standard())
            .map_err(|e| format!("lineage encode: {e}"))?;
        genesis::write_lineage_bytes(data_dir, lr.record.epoch, &bytes)?;
    }

    // The imported inventory's flags are unreconciled until the pass
    // below completes; an interruption is walked on the next boot.
    // (`data_dir` is the database's directory: see the engine's caller.)
    let db_path = data_dir.join("database.db").to_string_lossy().into_owned();
    crate::regenesis::boot::mark_reconcile_pending(&db_path)?;
    {
        let mut conn = app_state.db_pool.get().map_err(|e| e.to_string())?;
        if at_head {
            // ONE transaction, mirroring the height-0 bootstrap's shape.
            let tx = conn.transaction().map_err(|e| format!("tx: {e}"))?;
            let report = crate::db::snapshot::import_snapshot_tx(&tx, &artifact)
                .map_err(|e| format!("import: {e}"))?;
            if !report.skipped.is_empty() {
                // Same rule as the boot rebuild: a skipped section means
                // this binary and the artifact disagree about the schema,
                // and a partial import is not a state anyone can verify.
                return Err(format!(
                    "snapshot import skipped sections {:?} — refusing a partial epoch join",
                    report.skipped
                )
                .into());
            }
            install_join_genesis(&tx, &block, &cert, &profile, record)?;
            crate::db::shared::commit_timed(tx).map_err(|e| format!("join commit: {e}"))?;
        } else {
            if plan.pre_split {
                tracing::info!(
                    "fresh join consuming a pre-split (cutover) artifact via the host@3 mapping"
                );
            }
            let scratch_path = staging.join("scratch.db");
            let _ = std::fs::remove_file(&scratch_path);
            {
                let sconn = rusqlite::Connection::open(&scratch_path)
                    .map_err(|e| format!("scratch open: {e}"))?;
                crate::db::shared::apply_connection_pragmas(&sconn)
                    .map_err(|e| format!("scratch pragmas: {e}"))?;
                crate::db::chains::build_artifact_db(
                    &sconn,
                    &plan,
                    &artifact,
                    &record.snapshot_hash,
                )
                .map_err(|e| format!("artifact build: {e}"))?;
                sconn
                    .execute_batch("PRAGMA wal_checkpoint(TRUNCATE);")
                    .map_err(|e| format!("scratch checkpoint: {e}"))?;
            }
            conn.execute(
                "ATTACH DATABASE ?1 AS scratch",
                [scratch_path.to_string_lossy()],
            )
            .map_err(|e| format!("attach scratch: {e}"))?;
            // FK enforcement off for the whole-table replacement (the
            // SQLite-recommended shape; node-local rows reference the
            // rows being replaced); the explicit foreign_key_check is
            // the integrity gate.
            conn.execute_batch("PRAGMA foreign_keys = OFF;")
                .map_err(|e| format!("fk off: {e}"))?;
            let spliced = (|| -> Result<(), String> {
                let tx = conn.transaction().map_err(|e| format!("tx: {e}"))?;
                crate::db::chains::transplant_from_scratch(&tx, &plan)
                    .map_err(|e| format!("transplant: {e}"))?;
                install_join_genesis(&tx, &block, &cert, &profile, record)?;
                crate::db::chains::assert_fk_clean(&tx).map_err(|e| e.to_string())?;
                crate::db::shared::commit_timed(tx).map_err(|e| format!("join commit: {e}"))
            })();
            // The pooled connection outlives this join: ALWAYS restore
            // enforcement and detach, success or not.
            let _ = conn.execute_batch("PRAGMA foreign_keys = ON;");
            let _ = conn.execute_batch("DETACH DATABASE scratch");
            let _ = std::fs::remove_file(&scratch_path);
            spliced?;
        }
    }

    app_state.epoch.store(record.epoch, Ordering::Relaxed);
    // The joined epoch's consensus-agreed version becomes this node's
    // agreement (the join version gate already proved we run it).
    crate::regenesis::boot::write_agreed_version(
        &crate::db::shared::get_database_path(),
        record.required_version_code,
    );
    clear_staging(&staging);

    // A re-registered node may already hold fragments from a previous
    // life; the imported inventory does not know that yet. This path
    // imports into an empty database (it refuses non-empty exported
    // tables), so there are no flags to carry: the reconcile walks.
    // The pending marker is cleared only once this pass completes.
    match app_state
        .db_pool
        .get()
        .map_err(|e| e.to_string())
        .and_then(|conn| {
            reconcile_fragment_store(
                &conn,
                &app_state.fragments_dir,
                &crate::db::chains::CarriedFlags::default(),
            )
        }) {
        Ok(_) => crate::regenesis::boot::clear_reconcile_pending(&db_path),
        // The join does not complete: no engine on partial flags. The
        // marker stays, so the next boot walks the store before its
        // engine starts; ask the binary to restart into that boot (a
        // boot whose walk fails again holds its engine and retries after
        // a delay, so this cannot spin). Restarting is safe: the import
        // committed, and a joined node's next boot is an ordinary one.
        Err(e) => {
            app_state.restart_signal.notify_one();
            return Err(
                format!("fragment reconcile after join failed (retried next boot): {e}").into(),
            );
        }
    }

    set_state(format!(
        "joined epoch {} at height {}",
        record.epoch, record.seal_height
    ));
    Ok(())
}

/// What one [`reconcile_fragment_store`] pass did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReconcileReport {
    /// Rows the epoch build carried across the transplant (0 when the
    /// reconcile had to walk the store).
    pub carried: usize,
    /// Rows this pass flagged.
    pub remarked: usize,
    /// On-disk fragments with no row in the new inventory. `None` when
    /// the pass did not walk the store (the targeted plan never lists it).
    pub unbacked: Option<usize>,
    pub elapsed_ms: u64,
}

/// Hashes checked, and rows flagged, per transaction on the targeted plan.
const RECONCILE_MARK_BATCH: usize = 8192;
/// INFO progress on a long reconcile: every this many units (shards on
/// the walk, batches on the targeted plan) ...
const RECONCILE_PROGRESS_UNITS: usize = 16;
/// ... or this much time, whichever comes first.
const RECONCILE_PROGRESS_EVERY: Duration = Duration::from_secs(60);
/// First-level directories in the fragment store (one per hash byte).
const FRAGMENT_SHARDS: usize = 256;

/// Whether a long pass is due an INFO progress line: `done` units now,
/// `logged` units at the last line, `since` the last line.
pub fn reconcile_progress_due(done: usize, logged: usize, since: Duration) -> bool {
    done.saturating_sub(logged) >= RECONCILE_PROGRESS_UNITS || since >= RECONCILE_PROGRESS_EVERY
}

/// Linear ETA for `done` of `total` units after `elapsed`.
fn reconcile_eta(done: usize, total: usize, elapsed: Duration) -> Duration {
    if done == 0 || done >= total {
        return Duration::ZERO;
    }
    elapsed.mul_f64((total - done) as f64 / done as f64)
}

/// Tracks the INFO progress cadence for one reconcile plan.
struct ReconcileProgress {
    plan: &'static str,
    total: usize,
    started: std::time::Instant,
    logged: usize,
    logged_at: std::time::Instant,
}

impl ReconcileProgress {
    fn new(plan: &'static str, total: usize, started: std::time::Instant) -> Self {
        ReconcileProgress {
            plan,
            total,
            started,
            logged: 0,
            logged_at: started,
        }
    }

    fn tick(&mut self, done: usize, remarked: usize) {
        if done >= self.total
            || !reconcile_progress_due(done, self.logged, self.logged_at.elapsed())
        {
            return;
        }
        self.logged = done;
        self.logged_at = std::time::Instant::now();
        tracing::info!(
            plan = self.plan,
            done,
            of = self.total,
            remarked,
            pct = done * 100 / self.total,
            eta_s = reconcile_eta(done, self.total, self.started.elapsed()).as_secs(),
            "fragment reconcile progress"
        );
    }
}

/// Reconcile the fragment store against a freshly imported inventory
/// (RFC-019 S7) so the node starts consensus with `stored_locally`
/// matching its disk. BLOCKING by design: starting with flags missing
/// makes the self-check differential report a mass removal. So it must
/// be cheap, and it is EXISTENCE-ONLY: a present file is flagged without
/// being read. Content verification is deferred to the rolling sweep's
/// scrub and to serve-time verification (`fetch_and_verify_fragment`).
/// Reading and hashing every unflagged row here cost thor an estimated
/// ~31 hours on an HDD (consensus-bugs 22).
///
/// Two plans, chosen by what the epoch build carried:
///
/// * **Targeted** (`carried.carried > 0`, the straggler's staged join):
///   the build already re-applied the old database's flags by hash
///   ([`crate::db::chains::transplant_preserving_local_flags`]). Those
///   flags are the sweep's own record of this disk, so they are trusted
///   as they are, and a row the old inventory knew but had unflagged
///   stays unflagged for the same reason. That leaves `carried.unknown`:
///   the hashes the old inventory never had, i.e. fragments that
///   appeared in the epochs this node missed. It can hold some of those
///   (its own upload whose commit it never saw, consensus-bugs 20), so
///   each gets one `stat`, in path order, and nothing else. The cost is
///   one stat per fragment new to this node instead of one full read per
///   row of the inventory. A carried flag whose file has since vanished
///   is left for the sweep to unflag (its flagged-but-missing pass).
///   The store is not walked, so `unbacked` is `None`.
/// * **Walk** (nothing carried, or the carried flags are untrusted): a
///   fresh node, the in-process join into an empty database, or a boot
///   that finds an earlier reconcile was interrupted (see
///   `regenesis::boot`'s reconcile-pending marker). List the store one
///   shard at a time (`list_shard_hashes`: directory reads only, no
///   per-file stat, no content read) and flag every unflagged row whose
///   hash is present, one transaction per shard. It only ever adds
///   flags, so any flags already set stay set. Listed files with no row
///   are counted as unbacked.
///
/// Fails (and the caller holds the engine, keeping the pending marker)
/// when the store root is missing, a shard cannot be listed, or a path
/// cannot be examined: an unreadable store must never read as an empty
/// one.
///
/// Known limitation: partial flags left by 2026.10.12 or earlier (whose
/// reconcile ran before staging was cleared and wrote no marker) are
/// detected only while that staging is still on disk. A node that has
/// already rebooted past an interrupted reconcile, or an older
/// in-process join, is not detected; there is deliberately no one-off
/// walk on every node's first boot of this release. The rolling sweep's
/// present-but-unflagged pass re-flags such files as it rotates.
///
/// Never deletes anything. A file the new inventory does not back is
/// the existence sweep's job (`hopnet_storage::sweep`,
/// `storage_host::jobs::reap_orphans`): a rowless file past the sweep's
/// grace is deleted unless this node's upload ledger names it. A join is
/// not a quiet moment: this node's own upload writes its fragments
/// before its transaction commits, and a straggler can join before it
/// sees that commit. Deleting rowless files here lost two uploaded
/// videos in production (consensus-bugs 20).
///
/// Direct SQL, deliberately NOT the attestation path: a self-check rides
/// a consensus round, and at boot there is no engine yet to carry a
/// wholesale post-import reconciliation. `self_verified_height` is left
/// as imported; the self-check cron re-attests at its own pace.
pub fn reconcile_fragment_store(
    conn: &rusqlite::Connection,
    fragments_dir: &str,
    carried: &crate::db::chains::CarriedFlags,
) -> Result<ReconcileReport, String> {
    let started = std::time::Instant::now();
    let rows: i64 = conn
        .query_row("SELECT COUNT(*) FROM fragment_hashes", [], |r| r.get(0))
        .map_err(|e| format!("row count: {e}"))?;
    // An absent root lists every shard as empty, which would read as
    // "this node holds nothing" — an unmounted store must fail instead.
    if !Path::new(fragments_dir).is_dir() {
        return Err(format!(
            "fragment store {fragments_dir:?} is missing or not a directory"
        ));
    }
    let targeted = carried.carried > 0;
    tracing::info!(
        rows,
        carried = carried.carried,
        unknown = carried.unknown.len(),
        plan = if targeted { "targeted" } else { "walk" },
        "fragment reconcile starting (existence-only)"
    );

    conn.execute_batch(
        "CREATE TEMP TABLE IF NOT EXISTS reconcile_present (
             fragment_hash BLOB PRIMARY KEY
         ) WITHOUT ROWID;",
    )
    .map_err(|e| format!("present table: {e}"))?;
    let outcome = if targeted {
        reconcile_targeted(conn, fragments_dir, &carried.unknown, started)
            .map(|remarked| (remarked, None))
    } else {
        reconcile_walk(conn, fragments_dir, started)
            .map(|(remarked, unbacked)| (remarked, Some(unbacked)))
    };
    let _ = conn.execute_batch("DROP TABLE IF EXISTS temp.reconcile_present;");
    let (remarked, unbacked) = outcome?;

    let report = ReconcileReport {
        carried: carried.carried,
        remarked,
        unbacked,
        elapsed_ms: started.elapsed().as_millis() as u64,
    };
    tracing::info!(
        carried = report.carried,
        remarked = report.remarked,
        unbacked = ?report.unbacked,
        elapsed_ms = report.elapsed_ms,
        "fragment reconcile done (unbacked files left for the sweep; content checks deferred to scrub and serve)"
    );
    Ok(report)
}

/// The targeted plan: one `stat` per unknown hash, flags set in
/// [`RECONCILE_MARK_BATCH`]-sized transactions.
fn reconcile_targeted(
    conn: &rusqlite::Connection,
    fragments_dir: &str,
    unknown: &[[u8; 32]],
    started: std::time::Instant,
) -> Result<usize, String> {
    let mut remarked = 0usize;
    let mut progress = ReconcileProgress::new(
        "targeted",
        unknown.len().div_ceil(RECONCILE_MARK_BATCH),
        started,
    );
    for (i, batch) in unknown.chunks(RECONCILE_MARK_BATCH).enumerate() {
        let mut present: Vec<&[u8; 32]> = Vec::with_capacity(batch.len());
        for raw in batch {
            if fragment_file_present(fragments_dir, raw)? {
                present.push(raw);
            }
        }
        remarked += mark_present(conn, &present, false)?.0;
        progress.tick(i + 1, remarked);
    }
    Ok(remarked)
}

/// Whether `hash`'s file is in the store, judged the way the walk's
/// listing judges it: a regular file (a symlink is not followed). Only
/// `NotFound` means absent; any other error (EACCES, EIO) fails the
/// reconcile rather than silently under-flagging.
fn fragment_file_present(fragments_dir: &str, hash: &[u8; 32]) -> Result<bool, String> {
    let hex = hex::encode(hash);
    let path = format!("{fragments_dir}/{}/{}/{hex}", &hex[0..2], &hex[2..4]);
    match std::fs::symlink_metadata(&path) {
        Ok(m) => Ok(m.file_type().is_file()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(format!("stat {path}: {e}")),
    }
}

/// The walk plan: list each shard, flag what is present, count what has
/// no row — one transaction per non-empty shard. Any shard that cannot be
/// listed fails the walk: a missing shard would read as fragments lost.
fn reconcile_walk(
    conn: &rusqlite::Connection,
    fragments_dir: &str,
    started: std::time::Instant,
) -> Result<(usize, usize), String> {
    let mut remarked = 0usize;
    let mut unbacked = 0usize;
    let mut progress = ReconcileProgress::new("walk", FRAGMENT_SHARDS, started);
    for shard in 0..=u8::MAX {
        let listed = hopnet_storage::fragstore::list_shard_hashes(fragments_dir, shard)
            .map_err(|e| format!("listing shard {shard:02x}: {e:?}"))?;
        let hashes: Vec<&[u8; 32]> = listed.iter().map(|h| h.0.as_bytes()).collect();
        let (marked, rowless) = mark_present(conn, &hashes, true)?;
        remarked += marked;
        unbacked += rowless;
        progress.tick(shard as usize + 1, remarked);
    }
    Ok((remarked, unbacked))
}

/// Flag every unflagged row whose hash is in `present`, in ONE
/// transaction; optionally count the hashes with no row at all.
/// Returns `(rows flagged, rowless hashes)`.
fn mark_present(
    conn: &rusqlite::Connection,
    present: &[&[u8; 32]],
    count_rowless: bool,
) -> Result<(usize, usize), String> {
    if present.is_empty() {
        return Ok((0, 0));
    }
    let tx = conn
        .unchecked_transaction()
        .map_err(|e| format!("reconcile tx: {e}"))?;
    {
        let mut insert = tx
            .prepare_cached(
                "INSERT OR IGNORE INTO temp.reconcile_present (fragment_hash) VALUES (?)",
            )
            .map_err(|e| format!("present prepare: {e}"))?;
        for hash in present {
            insert
                .execute([hash.as_slice()])
                .map_err(|e| format!("present insert: {e}"))?;
        }
    }
    let marked = tx
        .execute(
            "UPDATE fragment_hashes SET stored_locally = 1
             WHERE stored_locally = 0
               AND fragment_hash IN (SELECT fragment_hash FROM temp.reconcile_present)",
            [],
        )
        .map_err(|e| format!("re-mark: {e}"))?;
    let rowless = if count_rowless {
        tx.query_row(
            "SELECT COUNT(*) FROM temp.reconcile_present p
             WHERE NOT EXISTS (SELECT 1 FROM fragment_hashes fh
                               WHERE fh.fragment_hash = p.fragment_hash)",
            [],
            |r| r.get::<_, i64>(0),
        )
        .map_err(|e| format!("unbacked count: {e}"))? as usize
    } else {
        0
    };
    tx.execute("DELETE FROM temp.reconcile_present", [])
        .map_err(|e| format!("present clear: {e}"))?;
    crate::db::shared::commit_timed(tx).map_err(|e| format!("reconcile commit: {e}"))?;
    Ok((marked, rowless))
}

/// Spawn an epoch join unless one is already inflight. The trigger seam
/// shared by the sync classification, the tip poll, and the probe pong —
/// all of which can observe an epoch-ahead peer concurrently.
pub fn spawn_epoch_join(app_state: &AppState, anchor: JoinAnchor, peers: Vec<PeerRef>) {
    if app_state
        .epoch_join_inflight
        .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
        .is_err()
    {
        return;
    }
    let app_state = app_state.clone();
    crate::consensus::queue::queue_rt().spawn(async move {
        let db_path = crate::db::shared::get_database_path();
        if let Err(e) = run_epoch_join(&app_state, &db_path, anchor, peers).await {
            set_state(format!("failed: {e}"));
            tracing::warn!("epoch join attempt failed: {e}");
        }
        app_state
            .epoch_join_inflight
            .store(false, Ordering::Release);
    });
}

/// The parked node's retry loop. A node parked by a boot gate has no
/// engine, so no tip poll and no probe scheduler ever run — this is its
/// ONLY path back to the mesh. Ends as soon as staging completes (the
/// restart follows), or when the boundary resolves some other way.
pub fn spawn_parked_epoch_join(app_state: &AppState) {
    const RETRY: Duration = Duration::from_secs(30);
    let app_state = app_state.clone();
    crate::consensus::queue::queue_rt().spawn(async move {
        loop {
            let db_path = crate::db::shared::get_database_path();
            if read_manifest(&staging_path(&db_path)).is_some() {
                app_state.restart_signal.notify_one();
                return;
            }
            let my_id = app_state.get_node_id().unwrap_or(-1);
            let peers =
                crate::consensus::malachite::sync::peer_list(&app_state.db_pool, my_id, None);
            if !peers.is_empty()
                && let Err(e) = run_epoch_join(&app_state, &db_path, JoinAnchor::OwnDb, peers).await
            {
                set_state(format!("failed: {e}"));
                tracing::warn!("parked epoch join attempt failed (retrying): {e}");
            }
            if read_manifest(&staging_path(&db_path)).is_some() {
                return;
            }
            tokio::time::sleep(RETRY).await;
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::first_join::{JoinProgress, JoinStage};
    use crate::regenesis::boot::tests::{TARGET, sealed_db};
    use crate::regenesis::rpc::serve_request;

    /// Serve one request straight from a peer's database directory —
    /// the wire hop is exercised by the in-process mesh tests; here the
    /// client logic is what matters.
    fn served(db_path: &str, req: RegenesisNetRequest) -> RegenesisNetResponse {
        serve_request(db_path, req)
    }

    fn transitioned(dir: &Path) -> String {
        let db_path = sealed_db(dir);
        match crate::regenesis::boot::tests::boot_transition(&db_path, TARGET) {
            crate::regenesis::boot::BootOutcome::Transitioned { epoch: 2 } => {}
            other => panic!("fixture transition failed: {other:?}"),
        }
        db_path
    }

    // Impact: the manifest IS the completion marker — if it could be
    // read while a staged file is missing, the boot path would build
    // from an incomplete download.
    // Should: round-trip a manifest and the lineage records it names.
    #[test]
    fn manifest_round_trips_with_its_lineage() {
        let dir = tempfile::tempdir().unwrap();
        let server = transitioned(dir.path());
        let raw = match served(&server, RegenesisNetRequest::LineageFetch { from_epoch: 2 }) {
            RegenesisNetResponse::Lineage { records } => records,
            other => panic!("unexpected: {other:?}"),
        };
        let records: Vec<LineageRecord> = raw
            .iter()
            .map(|b| genesis::decode_lineage(b).unwrap())
            .collect();

        let staging = dir.path().join("staging-under-test");
        std::fs::create_dir_all(&staging).unwrap();
        stage_manifest(&staging, &records, &records[0].record, 1, 4096, None).unwrap();

        let manifest = read_manifest(&staging).expect("manifest readable");
        assert_eq!(manifest.target_epoch, 2);
        assert_eq!(manifest.lineage_epochs, vec![2]);
        assert_eq!(manifest.snapshot_hash, records[0].record.snapshot_hash);
        assert!(manifest.manual_fingerprint.is_none());

        let back = read_staged_lineage(&staging, &manifest).unwrap();
        assert_eq!(back.len(), 1);
        assert_eq!(back[0].record, records[0].record);
    }

    // Should: report no manifest while staging holds only partials, and
    // report one once staging completes.
    // Should not: treat a staging directory with a missing lineage file
    // as usable.
    #[test]
    fn incomplete_staging_is_not_complete() {
        let dir = tempfile::tempdir().unwrap();
        let staging = dir.path().join(JOIN_STAGING_DIR);
        std::fs::create_dir_all(&staging).unwrap();
        std::fs::write(staged_partial_path(&staging, &[0; 32]), b"half a snapshot").unwrap();
        assert!(read_manifest(&staging).is_none());

        let manifest = StagedJoinManifest {
            format_version: 1,
            from_epoch: 1,
            target_epoch: 2,
            lineage_epochs: vec![2],
            required_version_code: TARGET,
            snapshot_hash: [0; 32],
            snapshot_len: 0,
            manual_fingerprint: None,
        };
        let bytes = bincode::serde::encode_to_vec(&manifest, bincode::config::standard()).unwrap();
        write_atomic(&manifest_path(&staging), &bytes).unwrap();
        let read = read_manifest(&staging).expect("manifest present");
        // The named lineage file was never staged: reading it must fail
        // rather than silently yield a short chain.
        assert!(read_staged_lineage(&staging, &read).is_err());
    }

    // Should: place staging beside the database, next to the other
    // boundary files.
    #[test]
    fn staging_sits_beside_the_database() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir
            .path()
            .join("database.db")
            .to_string_lossy()
            .into_owned();
        assert_eq!(staging_path(&db_path), dir.path().join(JOIN_STAGING_DIR));
    }

    // Impact: a rejoining node's fragment store survives the boundary
    // but the inventory it is measured against is replaced wholesale —
    // without this pass a joiner reports holding nothing it actually
    // holds.
    // Should: walk the store when the build carried no flags, re-marking
    // on-disk fragments the new inventory backs.
    // Should: count on-disk fragments it does not back.
    // Should not: re-mark a row whose bytes are absent.
    // Should not: delete a fragment the new inventory does not back.
    #[test]
    fn reconcile_remarks_local_fragments_and_leaves_unbacked_files() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = sealed_db(dir.path());
        let frag_dir = dir.path().join("fragments");
        std::fs::create_dir_all(&frag_dir).unwrap();
        let frags = frag_dir.to_string_lossy().into_owned();

        let backed = b"a fragment the new epoch still backs".to_vec();
        let backed_hash = hopnet_storage::Blake3Hash::from_bytes(*blake3::hash(&backed).as_bytes());
        let orphan = b"a fragment nothing backs any more".to_vec();
        let orphan_hash = hopnet_storage::Blake3Hash::from_bytes(*blake3::hash(&orphan).as_bytes());
        hopnet_storage::fragstore::store_fragment(&frags, &backed_hash, backed).unwrap();
        hopnet_storage::fragstore::store_fragment(&frags, &orphan_hash, orphan).unwrap();

        let conn = rusqlite::Connection::open(&db_path).unwrap();
        crate::db::shared::apply_connection_pragmas(&conn).unwrap();
        // The imported inventory backs the first fragment but, having
        // come from a snapshot, claims nothing is stored locally. Add a
        // second row whose bytes were never on disk.
        conn.execute(
            "UPDATE fragment_hashes SET fragment_hash = ?, stored_locally = 0",
            rusqlite::params![backed_hash.0.as_bytes().to_vec()],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO fragment_hashes
             (data_block_id, chunk_number, local_index, fragment_id, fragment_hash, chunk_type, stored_locally)
             VALUES ('blob1', 0, 1, 'frag2', ?, 0, 0)",
            rusqlite::params![vec![0xEEu8; 32]],
        )
        .unwrap();

        let report = reconcile_fragment_store(&conn, &frags, &CarriedFlags::default()).unwrap();
        assert_eq!(report.carried, 0);
        assert_eq!(report.remarked, 1, "only the fragment actually on disk");
        assert_eq!(report.unbacked, Some(1), "the unbacked file is counted");

        let marked: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM fragment_hashes WHERE stored_locally = 1",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(marked, 1);
        assert!(hopnet_storage::fragstore::fragment_exists_and_valid(
            &frags,
            &backed_hash
        ));
        assert!(hopnet_storage::fragstore::fragment_exists_and_valid(
            &frags,
            &orphan_hash
        ));
    }

    use crate::db::chains::CarriedFlags;

    /// A sealed fixture database with an empty inventory and a fragment
    /// directory beside it.
    fn reconcile_fixture(dir: &Path) -> (rusqlite::Connection, String) {
        let db_path = sealed_db(dir);
        let frag_dir = dir.join("fragments");
        std::fs::create_dir_all(&frag_dir).unwrap();
        let conn = rusqlite::Connection::open(&db_path).unwrap();
        crate::db::shared::apply_connection_pragmas(&conn).unwrap();
        conn.execute("DELETE FROM fragment_hashes", []).unwrap();
        (conn, frag_dir.to_string_lossy().into_owned())
    }

    /// Unflagged inventory rows for `hashes`, in one transaction.
    fn add_unflagged_rows(conn: &rusqlite::Connection, hashes: &[[u8; 32]]) {
        let tx = conn.unchecked_transaction().unwrap();
        {
            let mut stmt = tx
                .prepare(
                    "INSERT INTO fragment_hashes
                     (data_block_id, chunk_number, local_index, fragment_id, fragment_hash, chunk_type, stored_locally)
                     VALUES ('blob1', 0, ?, ?, ?, 0, 0)",
                )
                .unwrap();
            for (i, hash) in hashes.iter().enumerate() {
                stmt.execute(rusqlite::params![
                    i as i64,
                    format!("frag{i}"),
                    hash.as_slice()
                ])
                .unwrap();
            }
        }
        tx.commit().unwrap();
    }

    fn is_flagged(conn: &rusqlite::Connection, hash: &[u8; 32]) -> bool {
        conn.query_row(
            "SELECT MAX(stored_locally) FROM fragment_hashes WHERE fragment_hash = ?",
            [hash.as_slice()],
            |r| r.get::<_, Option<i64>>(0),
        )
        .unwrap()
            == Some(1)
    }

    /// Store `n` fragments with real content; returns their hashes.
    fn store_fragments(frags: &str, n: usize, tag: &str) -> Vec<[u8; 32]> {
        (0..n)
            .map(|i| {
                let bytes = format!("{tag} fragment {i}").into_bytes();
                let hash = *blake3::hash(&bytes).as_bytes();
                hopnet_storage::fragstore::store_fragment(
                    frags,
                    &hopnet_storage::Blake3Hash::from_bytes(hash),
                    bytes,
                )
                .unwrap();
                hash
            })
            .collect()
    }

    // Impact: the reconcile blocks consensus start; reading and hashing
    // every fragment took thor an estimated ~31 hours on an HDD
    // (consensus-bugs 22). Content is checked later by the sweep's scrub
    // and by serve-time verification, which delete or refuse bad bytes.
    // Should: flag a row whose file is present even when the bytes do
    // not match the hash, on both the walk and the targeted plan.
    #[test]
    fn reconcile_marks_present_files_without_reading_them() {
        for targeted in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let (conn, frags) = reconcile_fixture(dir.path());
            let hash = [0x5Au8; 32];
            hopnet_storage::fragstore::store_fragment(
                &frags,
                &hopnet_storage::Blake3Hash::from_bytes(hash),
                b"bytes that do not hash to the name".to_vec(),
            )
            .unwrap();
            add_unflagged_rows(&conn, &[hash]);

            let carried = if targeted {
                CarriedFlags {
                    carried: 1,
                    unknown: vec![hash],
                }
            } else {
                CarriedFlags::default()
            };
            let report = reconcile_fragment_store(&conn, &frags, &carried).unwrap();
            assert_eq!(report.remarked, 1, "targeted={targeted}");
            assert!(is_flagged(&conn, &hash), "targeted={targeted}");
        }
    }

    // Impact: the build carried the old database's flags, which the
    // sweep maintains; re-deriving them from disk is the hours-long work
    // this plan exists to avoid.
    // Should: flag a present fragment the old inventory never knew.
    // Should not: look at rows the old inventory already knew, even
    // when a file for one is present (the sweep owns those).
    // Should not: walk the store (no unbacked count).
    #[test]
    fn reconcile_with_carried_flags_checks_only_unknown_hashes() {
        let dir = tempfile::tempdir().unwrap();
        let (conn, frags) = reconcile_fixture(dir.path());
        let stored = store_fragments(&frags, 2, "targeted");
        let (known, unknown, absent) = (stored[0], stored[1], [0xA5u8; 32]);
        add_unflagged_rows(&conn, &[known, unknown, absent]);

        let carried = CarriedFlags {
            carried: 5,
            unknown: vec![unknown, absent],
        };
        let report = reconcile_fragment_store(&conn, &frags, &carried).unwrap();
        assert_eq!(report.carried, 5);
        assert_eq!(report.remarked, 1);
        assert_eq!(report.unbacked, None);
        assert!(is_flagged(&conn, &unknown));
        assert!(!is_flagged(&conn, &known), "known rows are the sweep's");
        assert!(!is_flagged(&conn, &absent));
    }

    /// Run `f` with `path`'s mode set to `mode`, restoring 0o755 after.
    /// Returns `None` when the mode bits do not bind (running as root).
    fn with_mode<T>(path: &Path, mode: u32, f: impl FnOnce() -> T) -> Option<T> {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap();
        let binds = std::fs::read_dir(path).is_err();
        let out = binds.then(f);
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o755)).unwrap();
        out
    }

    // Impact: a shard that cannot be listed would read as every fragment
    // in it lost, and the self-check would report their removal.
    // Should: fail the walk when any shard cannot be listed.
    // Should not: flag anything as if the shard were empty and succeed.
    #[test]
    fn reconcile_walk_fails_when_a_shard_cannot_be_listed() {
        let dir = tempfile::tempdir().unwrap();
        let (conn, frags) = reconcile_fixture(dir.path());
        let hashes = store_fragments(&frags, 1, "unlistable");
        add_unflagged_rows(&conn, &hashes);
        let shard = Path::new(&frags).join(&hex::encode(hashes[0])[0..2]);

        let Some(result) = with_mode(&shard, 0o000, || {
            reconcile_fragment_store(&conn, &frags, &CarriedFlags::default())
        }) else {
            return;
        };
        assert!(result.is_err(), "got {result:?}");
    }

    // Impact: an unmounted store lists every shard as empty.
    // Should: fail on both plans when the store root is missing.
    #[test]
    fn reconcile_fails_when_the_fragment_store_is_missing() {
        let dir = tempfile::tempdir().unwrap();
        let (conn, _) = reconcile_fixture(dir.path());
        let missing = dir
            .path()
            .join("not-mounted")
            .to_string_lossy()
            .into_owned();
        add_unflagged_rows(&conn, &[[0x11; 32]]);
        for carried in [
            CarriedFlags::default(),
            CarriedFlags {
                carried: 1,
                unknown: vec![[0x11; 32]],
            },
        ] {
            assert!(reconcile_fragment_store(&conn, &missing, &carried).is_err());
        }
    }

    // Impact: treating EACCES or EIO as "absent" under-flags silently.
    // Should: fail the targeted plan when a fragment path cannot be
    // examined.
    #[test]
    fn targeted_reconcile_fails_on_an_unreadable_path() {
        let dir = tempfile::tempdir().unwrap();
        let (conn, frags) = reconcile_fixture(dir.path());
        let hashes = store_fragments(&frags, 1, "unreadable");
        add_unflagged_rows(&conn, &hashes);
        let shard = Path::new(&frags).join(&hex::encode(hashes[0])[0..2]);

        let carried = CarriedFlags {
            carried: 1,
            unknown: hashes.clone(),
        };
        let Some(result) = with_mode(&shard, 0o000, || {
            reconcile_fragment_store(&conn, &frags, &carried)
        }) else {
            return;
        };
        assert!(result.is_err(), "got {result:?}");
    }

    // Should not: flag a fragment whose name is a symlink, on either
    // plan (both judge a file by its own entry, not its target).
    #[test]
    fn reconcile_does_not_follow_symlinks() {
        for targeted in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let (conn, frags) = reconcile_fixture(dir.path());
            let target = dir.path().join("elsewhere");
            std::fs::write(&target, b"bytes outside the store").unwrap();
            let hash = [0x77u8; 32];
            let leaf = hopnet_storage::fragstore::create_fragment_path(
                &frags,
                &hopnet_storage::Blake3Hash::from_bytes(hash),
            )
            .unwrap();
            std::fs::create_dir_all(&leaf).unwrap();
            std::os::unix::fs::symlink(&target, format!("{leaf}/{}", hex::encode(hash))).unwrap();
            add_unflagged_rows(&conn, &[hash]);

            let carried = if targeted {
                CarriedFlags {
                    carried: 1,
                    unknown: vec![hash],
                }
            } else {
                CarriedFlags::default()
            };
            reconcile_fragment_store(&conn, &frags, &carried).unwrap();
            assert!(!is_flagged(&conn, &hash), "targeted={targeted}");
        }
    }

    // Impact: per-row autocommit turned every flag write into its own
    // commit (consensus-bugs 22).
    // Should: flag 20k present fragments in at most one transaction per
    // shard on the walk, and one per batch on the targeted plan.
    #[test]
    fn reconcile_commits_in_batches_not_per_row() {
        use std::sync::Arc;
        use std::sync::atomic::AtomicUsize;

        const N: usize = 20_000;
        let dir = tempfile::tempdir().unwrap();
        let (conn, frags) = reconcile_fixture(dir.path());
        let hashes = store_fragments(&frags, N, "batched");
        add_unflagged_rows(&conn, &hashes);

        let commits = Arc::new(AtomicUsize::new(0));
        let hook = Arc::clone(&commits);
        conn.commit_hook(Some(move || {
            hook.fetch_add(1, Ordering::Relaxed);
            false
        }))
        .unwrap();

        let report = reconcile_fragment_store(&conn, &frags, &CarriedFlags::default()).unwrap();
        assert_eq!(report.remarked, N);
        let walk_commits = commits.swap(0, Ordering::Relaxed);
        assert!(
            walk_commits <= FRAGMENT_SHARDS + 2,
            "walk committed {walk_commits} times for {N} rows"
        );

        conn.execute("UPDATE fragment_hashes SET stored_locally = 0", [])
            .unwrap();
        commits.store(0, Ordering::Relaxed);
        let mut unknown = hashes;
        unknown.sort();
        let carried = CarriedFlags {
            carried: 1,
            unknown,
        };
        let report = reconcile_fragment_store(&conn, &frags, &carried).unwrap();
        assert_eq!(report.remarked, N);
        let targeted_commits = commits.load(Ordering::Relaxed);
        assert!(
            targeted_commits <= N.div_ceil(RECONCILE_MARK_BATCH) + 2,
            "targeted committed {targeted_commits} times for {N} rows"
        );
    }

    // Should: report progress every 16 units or every minute, whichever
    // comes first, with a linear ETA.
    // Should not: report again before either threshold is crossed.
    #[test]
    fn reconcile_progress_is_due_every_sixteen_units_or_minute() {
        assert!(!reconcile_progress_due(15, 0, Duration::from_secs(59)));
        assert!(reconcile_progress_due(16, 0, Duration::ZERO));
        assert!(reconcile_progress_due(1, 0, Duration::from_secs(60)));
        assert!(!reconcile_progress_due(40, 32, Duration::from_secs(10)));
        assert!(reconcile_progress_due(48, 32, Duration::from_secs(10)));
        assert_eq!(
            reconcile_eta(64, 256, Duration::from_secs(10)),
            Duration::from_secs(30)
        );
        assert_eq!(
            reconcile_eta(0, 256, Duration::from_secs(10)),
            Duration::ZERO
        );
    }

    /// The reconcile as it was before consensus-bugs 22: read and hash
    /// every unflagged row, one autocommit UPDATE per hit.
    fn legacy_reconcile(conn: &rusqlite::Connection, frags: &str) -> usize {
        let unmarked: Vec<(String, i64, i64, Vec<u8>)> = conn
            .prepare(
                "SELECT data_block_id, chunk_number, local_index, fragment_hash
                 FROM fragment_hashes WHERE stored_locally = 0",
            )
            .unwrap()
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        let mut remarked = 0;
        for (block_id, chunk, index, hash) in unmarked {
            let hash = hopnet_storage::Blake3Hash::from_bytes(hash.try_into().unwrap());
            if hopnet_storage::fragstore::fragment_exists_and_valid(frags, &hash) {
                conn.execute(
                    "UPDATE fragment_hashes SET stored_locally = 1
                     WHERE data_block_id = ? AND chunk_number = ? AND local_index = ?",
                    rusqlite::params![block_id, chunk, index],
                )
                .unwrap();
                remarked += 1;
            }
        }
        remarked
    }

    // Not a test: before/after timing of the join reconcile.
    //   cargo test --lib reconcile_timing_harness -- --ignored --nocapture
    #[test]
    #[ignore = "timing harness; run explicitly"]
    fn reconcile_timing_harness() {
        const ROWS: usize = 200_000;
        const FILES: usize = 50_000;
        let dir = tempfile::tempdir().unwrap();
        let (conn, frags) = reconcile_fixture(dir.path());
        let mut hashes = store_fragments(&frags, FILES, "timing");
        hashes.extend(
            (FILES..ROWS).map(|i| *blake3::hash(format!("remote {i}").as_bytes()).as_bytes()),
        );
        add_unflagged_rows(&conn, &hashes);
        let reset = || {
            conn.execute("UPDATE fragment_hashes SET stored_locally = 0", [])
                .unwrap();
        };

        let t = std::time::Instant::now();
        assert_eq!(legacy_reconcile(&conn, &frags), FILES);
        println!("legacy (read+hash, per-row commit): {:?}", t.elapsed());

        reset();
        let t = std::time::Instant::now();
        let r = reconcile_fragment_store(&conn, &frags, &CarriedFlags::default()).unwrap();
        assert_eq!(r.remarked, FILES);
        println!("walk (listing, per-shard commit):   {:?}", t.elapsed());

        // A straggler that carried all but 1% of its flags, plus 1% of
        // the remote rows new to it.
        reset();
        let carried = FILES - FILES / 100;
        let tx = conn.unchecked_transaction().unwrap();
        {
            let mut stmt = tx
                .prepare("UPDATE fragment_hashes SET stored_locally = 1 WHERE fragment_hash = ?")
                .unwrap();
            for hash in &hashes[..carried] {
                stmt.execute([hash.as_slice()]).unwrap();
            }
        }
        tx.commit().unwrap();
        let mut unknown: Vec<[u8; 32]> = hashes[carried..FILES].to_vec();
        unknown.extend_from_slice(&hashes[FILES..FILES + FILES / 100]);
        unknown.sort();
        let stats = unknown.len();
        let t = std::time::Instant::now();
        let r =
            reconcile_fragment_store(&conn, &frags, &CarriedFlags { carried, unknown }).unwrap();
        assert_eq!(r.remarked, FILES / 100);
        println!("targeted ({stats} stats):           {:?}", t.elapsed());
    }

    // ------------------------------------------------------------------
    // The fetch/verify/stage path, driven over a local transport: one
    // "peer" per database directory, answering from the real scope
    // handler. The wire hop is covered by the in-process mesh tests.
    // ------------------------------------------------------------------

    /// Serves from a per-peer database, optionally truncating snapshot
    /// chunks (a slow or dying link) or corrupting them (a lying peer).
    struct LocalTransport {
        peers: Vec<(i32, String)>,
        /// Serve at most this many bytes per chunk, forcing resumes.
        chunk_cap: Option<u64>,
        /// Peers that corrupt every chunk they serve.
        liars: Vec<i32>,
        /// The link drops for good once this many chunks were served.
        drop_after_chunks: Option<usize>,
        calls: std::sync::Mutex<Vec<(i32, String)>>,
        /// What the node's page would show at each request.
        watched: Option<std::sync::Arc<FirstJoin>>,
        seen: std::sync::Mutex<Vec<Option<JoinProgress>>>,
    }

    impl LocalTransport {
        fn new(peers: Vec<(i32, String)>) -> Self {
            LocalTransport {
                peers,
                chunk_cap: None,
                liars: Vec::new(),
                drop_after_chunks: None,
                calls: std::sync::Mutex::new(Vec::new()),
                watched: None,
                seen: std::sync::Mutex::new(Vec::new()),
            }
        }

        fn db_of(&self, node_id: i32) -> Option<&str> {
            self.peers
                .iter()
                .find(|(id, _)| *id == node_id)
                .map(|(_, p)| p.as_str())
        }

        fn chunk_calls(&self) -> usize {
            self.calls
                .lock()
                .unwrap()
                .iter()
                .filter(|(_, kind)| kind == "chunk")
                .count()
        }
    }

    impl JoinTransport for LocalTransport {
        fn request(
            &self,
            peer: PeerRef,
            req: RegenesisNetRequest,
            _timeout: Duration,
        ) -> BoxFuture<'_, Result<RegenesisNetResponse, String>> {
            if let Some(first_join) = &self.watched {
                self.seen.lock().unwrap().push(first_join.progress());
            }
            let kind = match &req {
                RegenesisNetRequest::EpochInfo => "epoch",
                RegenesisNetRequest::LineageFetch { .. } => "lineage",
                RegenesisNetRequest::SnapshotInfo { .. } => "info",
                RegenesisNetRequest::SnapshotChunk { .. } => "chunk",
            };
            self.calls
                .lock()
                .unwrap()
                .push((peer.node_id, kind.to_string()));

            if kind == "chunk"
                && self
                    .drop_after_chunks
                    .is_some_and(|n| self.chunk_calls() > n)
            {
                return Box::pin(async { Err("timeout".to_string()) });
            }
            let Some(db) = self.db_of(peer.node_id) else {
                return Box::pin(async { Err("unreachable peer".to_string()) });
            };
            // Cap the requested length to force multi-chunk downloads.
            let req = match (req, self.chunk_cap) {
                (RegenesisNetRequest::SnapshotChunk { epoch, offset, len }, Some(cap)) => {
                    RegenesisNetRequest::SnapshotChunk {
                        epoch,
                        offset,
                        len: len.min(cap),
                    }
                }
                (other, _) => other,
            };
            let lying = self.liars.contains(&peer.node_id);
            let resp = served(db, req);
            let resp = match (resp, lying) {
                (RegenesisNetResponse::SnapshotChunk { mut data }, true) => {
                    for b in data.iter_mut() {
                        *b ^= 0xFF;
                    }
                    RegenesisNetResponse::SnapshotChunk { data }
                }
                (other, _) => other,
            };
            Box::pin(async move { Ok(resp) })
        }
    }

    /// A straggler: the S6 sealed fixture left UNTRANSITIONED, so it is
    /// still on epoch 1 with the seated set it last trusted.
    fn straggler(dir: &Path) -> (AppState, String) {
        let db_path = sealed_db(dir);
        // Clear the seal so the node looks like an ordinary epoch-1 node
        // that simply slept through the boundary.
        {
            let conn = rusqlite::Connection::open(&db_path).unwrap();
            crate::db::shared::apply_connection_pragmas(&conn).unwrap();
            conn.execute("DELETE FROM regenesis_state", []).unwrap();
            conn.execute(
                "DELETE FROM consensus_meta WHERE key = ?",
                [crate::regenesis::seal::META_SEALED_AT],
            )
            .unwrap();
        }
        let signing = crate::db::PrivKey(ed25519_dalek::SigningKey::from_bytes(&[1u8; 32]));
        let verifying = crate::db::PubKey(signing.0.verifying_key());
        let app_state = crate::consensus::tests::create_test_app_state_file_backed(
            signing, verifying, &db_path,
        );
        (app_state, db_path)
    }

    fn rt() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
    }

    fn peer(node_id: i32) -> PeerRef {
        PeerRef {
            node_id,
            pubkey: [0u8; 32],
        }
    }

    // Impact: this is the straggler's whole online half — everything the
    // boot path later acts on is produced here, and the manifest is what
    // tells it the download finished.
    // Should: fetch and verify the lineage chain, download the certified
    // snapshot, stage both with the manifest last, and request a restart.
    #[test]
    fn stages_a_verified_join_and_requests_restart() {
        let server_dir = tempfile::tempdir().unwrap();
        let server = transitioned(server_dir.path());
        let client_dir = tempfile::tempdir().unwrap();
        let (app_state, db_path) = straggler(client_dir.path());

        let transport = LocalTransport::new(vec![(2, server.clone())]);
        rt().block_on(run_epoch_join_with(
            &app_state,
            &db_path,
            JoinAnchor::OwnDb,
            vec![peer(2)],
            &transport,
            TARGET,
            None,
        ))
        .expect("join stages");

        let staging = staging_path(&db_path);
        let manifest = read_manifest(&staging).expect("staging completed");
        assert_eq!(manifest.target_epoch, 2);
        assert_eq!(manifest.from_epoch, 1);
        assert!(manifest.manual_fingerprint.is_none());

        let snapshot = std::fs::read(staged_snapshot_path(&staging)).unwrap();
        assert_eq!(blake3::hash(&snapshot).as_bytes(), &manifest.snapshot_hash);
        assert_eq!(snapshot.len() as u64, manifest.snapshot_len);
        let records = read_staged_lineage(&staging, &manifest).unwrap();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].record.epoch, 2);

        // The restart was requested: Notify holds one permit, so a
        // listener registered after the fact still completes.
        rt().block_on(async {
            tokio::time::timeout(
                Duration::from_millis(50),
                app_state.restart_signal.notified(),
            )
            .await
            .expect("restart requested");
        });
    }

    // Impact: a snapshot can be large and links die mid-download —
    // restarting from zero every attempt would strand a straggler on a
    // bad link forever.
    // Should: resume a partial download from the bytes already on disk.
    #[test]
    fn snapshot_download_resumes_from_a_partial() {
        let server_dir = tempfile::tempdir().unwrap();
        let server = transitioned(server_dir.path());
        let client_dir = tempfile::tempdir().unwrap();
        let (app_state, db_path) = straggler(client_dir.path());

        // Pre-seed a partial with the first 512 bytes of the real
        // artifact, exactly as an interrupted attempt would leave it.
        let staging = staging_path(&db_path);
        std::fs::create_dir_all(&staging).unwrap();
        let full = {
            match served(&server, RegenesisNetRequest::SnapshotInfo { epoch: 2 }) {
                RegenesisNetResponse::SnapshotInfo { .. } => {}
                other => panic!("unexpected: {other:?}"),
            }
            std::fs::read(
                server_dir
                    .path()
                    .join(crate::regenesis::seal::SEAL_ARTIFACT_FILENAME),
            )
            .unwrap()
        };
        std::fs::write(
            staged_partial_path(&staging, blake3::hash(&full).as_bytes()),
            &full[..512],
        )
        .unwrap();

        let mut transport = LocalTransport::new(vec![(2, server.clone())]);
        transport.chunk_cap = Some(256);
        rt().block_on(run_epoch_join_with(
            &app_state,
            &db_path,
            JoinAnchor::OwnDb,
            vec![peer(2)],
            &transport,
            TARGET,
            None,
        ))
        .expect("join stages");

        let staged = std::fs::read(staged_snapshot_path(&staging)).unwrap();
        assert_eq!(staged, full, "resumed download reassembles exactly");
        // 256-byte chunks over the REMAINDER only: the pre-seeded prefix
        // was never refetched.
        let expected_chunks = (full.len() - 512).div_ceil(256);
        assert_eq!(transport.chunk_calls(), expected_chunks);
    }

    // Impact: the certified hash is the only thing standing between a
    // lying peer and an imported forgery.
    // Should: discard a snapshot failing its certified hash and rotate
    // to another peer.
    // Should not: stage anything from the lying peer.
    #[test]
    fn corrupt_snapshot_is_discarded_and_the_peer_rotated() {
        let server_dir = tempfile::tempdir().unwrap();
        let server = transitioned(server_dir.path());
        let client_dir = tempfile::tempdir().unwrap();
        let (app_state, db_path) = straggler(client_dir.path());

        // Peer 2 lies, peer 3 serves the same honest database.
        let mut transport = LocalTransport::new(vec![(2, server.clone()), (3, server.clone())]);
        transport.liars = vec![2];
        rt().block_on(run_epoch_join_with(
            &app_state,
            &db_path,
            JoinAnchor::OwnDb,
            vec![peer(2), peer(3)],
            &transport,
            TARGET,
            None,
        ))
        .expect("the honest peer completes the join");

        let staging = staging_path(&db_path);
        let manifest = read_manifest(&staging).expect("staging completed");
        let snapshot = std::fs::read(staged_snapshot_path(&staging)).unwrap();
        assert_eq!(blake3::hash(&snapshot).as_bytes(), &manifest.snapshot_hash);
    }

    // Should: refuse when no peer can serve a verifying chain.
    // Should not: leave a manifest behind after a failed attempt.
    #[test]
    fn a_failed_join_stages_nothing() {
        let client_dir = tempfile::tempdir().unwrap();
        let (app_state, db_path) = straggler(client_dir.path());

        // The only "peer" is an epoch-1 node with no lineage at all.
        let peer_dir = tempfile::tempdir().unwrap();
        let flat = sealed_db(peer_dir.path());
        let transport = LocalTransport::new(vec![(2, flat)]);
        let err = rt()
            .block_on(run_epoch_join_with(
                &app_state,
                &db_path,
                JoinAnchor::OwnDb,
                vec![peer(2)],
                &transport,
                TARGET,
                None,
            ))
            .expect_err("no lineage to join");
        assert!(err.contains("lineage"), "{err}");
        assert!(read_manifest(&staging_path(&db_path)).is_none());
    }

    // Impact: a second trigger firing (probe pong plus sync
    // classification) must not restart a completed download.
    // Should: re-signal the restart and return without refetching when
    // staging is already complete.
    #[test]
    fn complete_staging_is_idempotent() {
        let server_dir = tempfile::tempdir().unwrap();
        let server = transitioned(server_dir.path());
        let client_dir = tempfile::tempdir().unwrap();
        let (app_state, db_path) = straggler(client_dir.path());

        let transport = LocalTransport::new(vec![(2, server.clone())]);
        rt().block_on(run_epoch_join_with(
            &app_state,
            &db_path,
            JoinAnchor::OwnDb,
            vec![peer(2)],
            &transport,
            TARGET,
            None,
        ))
        .unwrap();
        let first_calls = transport.calls.lock().unwrap().len();

        rt().block_on(run_epoch_join_with(
            &app_state,
            &db_path,
            JoinAnchor::OwnDb,
            vec![peer(2)],
            &transport,
            TARGET,
            None,
        ))
        .unwrap();
        assert_eq!(
            transport.calls.lock().unwrap().len(),
            first_calls,
            "a complete staging refetches nothing"
        );
    }

    // Impact: without this a brand-new node simply cannot join a mesh
    // that has ever crossed a boundary — the trusted height-0 genesis it
    // would ask for no longer exists to serve.
    // Should: verify the full lineage chain from a TOFU anchor, import
    // the boundary snapshot in process, and land on the mesh's exact
    // certified state with the epoch meta set.
    // Should not: need a restart — there is no database to swap.
    #[test]
    fn fresh_node_joins_an_epoch_two_mesh() {
        let server_dir = tempfile::tempdir().unwrap();
        let server = transitioned(server_dir.path());

        // A fresh joiner: schema initialized, this_node only — exactly
        // what initialize_joining_node leaves behind.
        let joiner_dir = tempfile::tempdir().unwrap();
        let joiner_db = joiner_dir
            .path()
            .join("database.db")
            .to_string_lossy()
            .into_owned();
        let signing = crate::db::PrivKey(ed25519_dalek::SigningKey::from_bytes(&[42u8; 32]));
        let verifying = crate::db::PubKey(signing.0.verifying_key());
        let app_state = crate::consensus::tests::create_test_app_state_file_backed(
            signing.clone(),
            verifying,
            &joiner_db,
        );
        {
            let conn = app_state.db_pool.get().unwrap();
            conn.execute(
                "INSERT INTO this_node (internal_id, node_id, privkey) VALUES (1, 7, ?)",
                rusqlite::params![signing],
            )
            .unwrap();
        }

        let transport = LocalTransport::new(vec![(2, server.clone())]);
        rt().block_on(epoch_join_bootstrap_with(
            &app_state,
            joiner_dir.path(),
            2,
            &[peer(2)],
            TARGET,
            &transport,
        ))
        .expect("fresh node joins epoch 2");

        let exported = |path: &str| -> Vec<u8> {
            let mut conn = rusqlite::Connection::open(path).unwrap();
            crate::db::shared::apply_connection_pragmas(&conn).unwrap();
            let tx = conn.transaction().unwrap();
            let h = crate::db::snapshot::compute_artifact_hash_tx(&tx).unwrap();
            tx.commit().unwrap();
            h.0.as_bytes().to_vec()
        };
        assert_eq!(
            exported(&joiner_db),
            exported(&server),
            "the joiner holds exactly the mesh's certified state"
        );

        let conn = app_state.db_pool.get().unwrap();
        assert_eq!(genesis::current_epoch(&conn), 2);
        assert_eq!(genesis::epoch_genesis_height(&conn), Some(7));
        assert_eq!(app_state.epoch.load(Ordering::Relaxed), 2);
        // Its own identity is untouched, and the chain it verified is
        // kept so it can serve the next joiner.
        let nid: i32 = conn
            .query_row("SELECT node_id FROM this_node", [], |r| r.get(0))
            .unwrap();
        assert_eq!(nid, 7);
        assert!(genesis::lineage_path(joiner_dir.path(), 2).exists());
        assert!(!staging_path(&joiner_db).exists(), "staging cleared");
    }

    // Impact: the install-time anchor check (RFC-025 S5) is the defense
    // against a coordinator that lied in JoinInfo — the FETCHED chain's
    // epoch-1 identity is compared against the OPERATOR's entered code,
    // and the same field later derives the boot magic, so agreement
    // holds by construction.
    // Should: abort the join with the typed AnchorMismatch when the
    // fetched back-pointer disagrees with the entered code, installing
    // nothing.
    // Should not: fire for a straggler that never entered a code.
    #[test]
    fn fresh_join_aborts_on_anchor_mismatch() {
        let server_dir = tempfile::tempdir().unwrap();
        let server = transitioned(server_dir.path());
        let joiner_dir = tempfile::tempdir().unwrap();
        let joiner_db = joiner_dir
            .path()
            .join("database.db")
            .to_string_lossy()
            .into_owned();
        let signing = crate::db::PrivKey(ed25519_dalek::SigningKey::from_bytes(&[44u8; 32]));
        let verifying = crate::db::PubKey(signing.0.verifying_key());
        let app_state = crate::consensus::tests::create_test_app_state_file_backed(
            signing, verifying, &joiner_db,
        );
        // The operator entered a code that does NOT match the mesh.
        app_state
            .entered_join_code
            .set([0xde, 0xad, 0xbe, 0xef])
            .unwrap();

        let transport = LocalTransport::new(vec![(2, server.clone())]);
        let err = rt()
            .block_on(epoch_join_bootstrap_with(
                &app_state,
                joiner_dir.path(),
                2,
                &[peer(2)],
                TARGET,
                &transport,
            ))
            .expect_err("anchor mismatch must abort");
        match err {
            crate::consensus::malachite::engine::JoinError::AnchorMismatch { entered, .. } => {
                assert_eq!(entered, [0xde, 0xad, 0xbe, 0xef])
            }
            other => panic!("expected AnchorMismatch, got {other:?}"),
        }
        // Nothing was imported.
        let conn = app_state.db_pool.get().unwrap();
        assert_eq!(genesis::current_epoch(&conn), 1);
    }

    /// A node registered but not joined, over a file-backed database.
    fn joiner(dir: &Path, seed: u8) -> AppState {
        let signing = crate::db::PrivKey(ed25519_dalek::SigningKey::from_bytes(&[seed; 32]));
        let verifying = crate::db::PubKey(signing.0.verifying_key());
        crate::consensus::tests::create_test_app_state_file_backed(
            signing,
            verifying,
            &dir.join("database.db").to_string_lossy(),
        )
    }

    // Impact: the first join of a node over a slow link used to end at its
    // first timeout, for good.
    // Should: fail when the link drops midway, keeping what arrived.
    // Should: finish on the next attempt, fetching only the rest.
    // Should: drop a partial of another snapshot instead of extending it.
    #[test]
    fn a_fresh_join_cut_short_finishes_on_the_next_attempt() {
        let server_dir = tempfile::tempdir().unwrap();
        let server = transitioned(server_dir.path());
        let dir = tempfile::tempdir().unwrap();
        let app_state = joiner(dir.path(), 45);
        let staging = dir.path().join(JOIN_STAGING_DIR);
        std::fs::create_dir_all(&staging).unwrap();
        let foreign = staged_partial_path(&staging, &[0xAB; 32]);
        std::fs::write(&foreign, b"another epoch's bytes").unwrap();

        let attempt = |transport: &LocalTransport| {
            rt().block_on(epoch_join_bootstrap_with(
                &app_state,
                dir.path(),
                2,
                &[peer(2)],
                TARGET,
                transport,
            ))
        };

        let mut dropping = LocalTransport::new(vec![(2, server.clone())]);
        dropping.chunk_cap = Some(256);
        dropping.drop_after_chunks = Some(2);
        let err = attempt(&dropping).expect_err("the link dropped");
        assert!(err.to_string().contains("snapshot fetch"), "{err}");
        assert!(!foreign.exists());

        let mut healthy = LocalTransport::new(vec![(2, server.clone())]);
        healthy.chunk_cap = Some(256);
        attempt(&healthy).expect("the second attempt joins");
        let total = std::fs::metadata(
            server_dir
                .path()
                .join(crate::regenesis::seal::SEAL_ARTIFACT_FILENAME),
        )
        .unwrap()
        .len() as usize;
        assert_eq!(healthy.chunk_calls(), (total - 512).div_ceil(256));
        assert_eq!(genesis::current_epoch(&app_state.db_pool.get().unwrap()), 2);
    }

    // Impact: this is all a person sees of a join that can take an hour,
    // and they can't log in to ask for more.
    // Should: go from connecting, through a percentage that only rises, to
    // importing.
    // Should: carry on from the percentage a cut download had reached.
    #[test]
    fn a_first_join_reports_its_stages() {
        let server_dir = tempfile::tempdir().unwrap();
        let server = transitioned(server_dir.path());
        let dir = tempfile::tempdir().unwrap();
        let app_state = joiner(dir.path(), 48);
        let first_join = &app_state.first_join;
        first_join.start();

        let attempt = |drop_after_chunks: Option<usize>| {
            let mut transport = LocalTransport::new(vec![(2, server.clone())]);
            transport.chunk_cap = Some(256);
            transport.drop_after_chunks = drop_after_chunks;
            transport.watched = Some(first_join.clone());
            let result = rt().block_on(epoch_join_bootstrap_with(
                &app_state,
                dir.path(),
                2,
                &[peer(2)],
                TARGET,
                &transport,
            ));
            let seen: Vec<JoinProgress> = transport
                .seen
                .into_inner()
                .unwrap()
                .into_iter()
                .flatten()
                .collect();
            (result, seen)
        };
        let percents =
            |seen: &[JoinProgress]| -> Vec<u8> { seen.iter().filter_map(|p| p.percent).collect() };

        let (result, seen) = attempt(Some(2));
        let error = result.expect_err("the link dropped");
        assert_eq!(seen[0].stage, JoinStage::Connecting);
        let first = percents(&seen);
        assert_eq!(first[0], 0);
        assert!(first.is_sorted(), "{first:?}");
        first_join.attempt_failed(&error);
        let cut = first_join.progress().unwrap();
        assert_eq!(cut.stage, JoinStage::Retrying);
        assert!(cut.percent.unwrap() > 0, "{cut:?}");

        let (result, seen) = attempt(None);
        result.expect("the second attempt joins");
        assert_eq!(seen[0], cut, "retrying until something arrives");
        let second = percents(&seen);
        assert!(second.is_sorted(), "{second:?}");
        assert_eq!(second[0], cut.percent.unwrap());
        assert_eq!(first_join.progress().unwrap().stage, JoinStage::Importing);
    }

    // Impact: people can log in to a member that fell behind, and the login
    // answers 503 for as long as a first join is reported.
    // Should not: report a straggler's rejoin as a first join.
    #[test]
    fn a_rejoin_is_not_a_first_join() {
        let server_dir = tempfile::tempdir().unwrap();
        let server = transitioned(server_dir.path());
        let client_dir = tempfile::tempdir().unwrap();
        let (app_state, db_path) = straggler(client_dir.path());
        let mut transport = LocalTransport::new(vec![(2, server)]);
        transport.watched = Some(app_state.first_join.clone());
        rt().block_on(run_epoch_join_with(
            &app_state,
            &db_path,
            JoinAnchor::OwnDb,
            vec![peer(2)],
            &transport,
            TARGET,
            None,
        ))
        .expect("join stages");
        let seen = transport.seen.into_inner().unwrap();
        assert!(!seen.is_empty() && seen.iter().all(Option::is_none));
        assert_eq!(app_state.first_join.progress(), None);
    }

    // Should: import a snapshot an earlier attempt finished downloading.
    // Should not: ask for any of it again.
    #[test]
    fn a_finished_download_is_not_repeated() {
        let server_dir = tempfile::tempdir().unwrap();
        let server = transitioned(server_dir.path());
        served(&server, RegenesisNetRequest::SnapshotInfo { epoch: 2 });
        let dir = tempfile::tempdir().unwrap();
        let app_state = joiner(dir.path(), 46);
        let staging = dir.path().join(JOIN_STAGING_DIR);
        std::fs::create_dir_all(&staging).unwrap();
        std::fs::copy(
            server_dir
                .path()
                .join(crate::regenesis::seal::SEAL_ARTIFACT_FILENAME),
            staged_snapshot_path(&staging),
        )
        .unwrap();

        let transport = LocalTransport::new(vec![(2, server.clone())]);
        rt().block_on(epoch_join_bootstrap_with(
            &app_state,
            dir.path(),
            2,
            &[peer(2)],
            TARGET,
            &transport,
        ))
        .expect("joins from the staged file");
        assert_eq!(transport.chunk_calls(), 0);
    }

    // Impact: a join can outlast the epoch it was offered, since every
    // release is a new one.
    // Should: join the newer epoch the mesh has moved on to.
    // Should: refuse peers still behind the epoch it was offered.
    #[test]
    fn a_fresh_join_follows_the_mesh_forward_only() {
        let server_dir = tempfile::tempdir().unwrap();
        let server = transitioned(server_dir.path());
        let transport = LocalTransport::new(vec![(2, server.clone())]);
        let attempt = |app_state: &AppState, dir: &Path, offered: u64| {
            rt().block_on(epoch_join_bootstrap_with(
                app_state,
                dir,
                offered,
                &[peer(2)],
                TARGET,
                &transport,
            ))
        };

        let dir = tempfile::tempdir().unwrap();
        let app_state = joiner(dir.path(), 47);
        let err = attempt(&app_state, dir.path(), 3).expect_err("peers are behind");
        assert!(err.to_string().contains("mesh offered epoch 2"), "{err}");

        attempt(&app_state, dir.path(), 1).expect("joins the newer epoch");
        assert_eq!(app_state.epoch.load(Ordering::Relaxed), 2);
    }

    // Should: refuse to join an epoch that requires another binary.
    #[test]
    fn fresh_join_refuses_a_version_it_cannot_run() {
        let server_dir = tempfile::tempdir().unwrap();
        let server = transitioned(server_dir.path());
        let joiner_dir = tempfile::tempdir().unwrap();
        let joiner_db = joiner_dir
            .path()
            .join("database.db")
            .to_string_lossy()
            .into_owned();
        let signing = crate::db::PrivKey(ed25519_dalek::SigningKey::from_bytes(&[43u8; 32]));
        let verifying = crate::db::PubKey(signing.0.verifying_key());
        let app_state = crate::consensus::tests::create_test_app_state_file_backed(
            signing, verifying, &joiner_db,
        );

        let transport = LocalTransport::new(vec![(2, server.clone())]);
        let err = rt()
            .block_on(epoch_join_bootstrap_with(
                &app_state,
                joiner_dir.path(),
                2,
                &[peer(2)],
                TARGET + 100,
                &transport,
            ))
            .expect_err("version mismatch must refuse");
        assert!(err.to_string().contains("requires version"), "{err}");
        assert!(matches!(
            err,
            crate::consensus::malachite::engine::JoinError::VersionMismatch { .. }
        ));
        // Nothing was imported.
        let conn = app_state.db_pool.get().unwrap();
        assert_eq!(genesis::current_epoch(&conn), 1);
    }

    // Impact: several triggers can observe the same epoch-ahead peer at
    // once, so the idempotent path runs often — and it must honour the
    // version gate the fetch path just honoured. Signalling regardless
    // restarts a node into a binary that can only park again, taking it
    // offline for nothing. Caught on real containers, where a parked
    // node staged correctly and was then restarted by a second trigger.
    // Should: re-signal only when this binary can actually build the
    // staged epoch.
    // Should not: request a restart when the staged epoch needs another
    // version — write the awaiting-upgrade marker instead.
    #[test]
    fn idempotent_restage_still_honours_the_version_gate() {
        let server_dir = tempfile::tempdir().unwrap();
        let server = transitioned(server_dir.path());
        let client_dir = tempfile::tempdir().unwrap();
        let (app_state, db_path) = straggler(client_dir.path());
        let transport = LocalTransport::new(vec![(2, server.clone())]);

        // First pass on the WRONG version: stages, marks, no restart.
        rt().block_on(run_epoch_join_with(
            &app_state,
            &db_path,
            JoinAnchor::OwnDb,
            vec![peer(2)],
            &transport,
            TARGET + 100,
            None,
        ))
        .unwrap();
        assert!(read_manifest(&staging_path(&db_path)).is_some());

        // Second trigger over the SAME complete staging, same wrong
        // version: still no restart.
        rt().block_on(run_epoch_join_with(
            &app_state,
            &db_path,
            JoinAnchor::OwnDb,
            vec![peer(2)],
            &transport,
            TARGET + 100,
            None,
        ))
        .unwrap();
        rt().block_on(async {
            assert!(
                tokio::time::timeout(
                    Duration::from_millis(50),
                    app_state.restart_signal.notified()
                )
                .await
                .is_err(),
                "a re-staged node on the wrong version must not restart"
            );
        });

        // On the right binary, the same staging DOES ask for a restart.
        rt().block_on(run_epoch_join_with(
            &app_state,
            &db_path,
            JoinAnchor::OwnDb,
            vec![peer(2)],
            &transport,
            TARGET,
            None,
        ))
        .unwrap();
        rt().block_on(async {
            tokio::time::timeout(
                Duration::from_millis(50),
                app_state.restart_signal.notified(),
            )
            .await
            .expect("the correct version restarts into the staged epoch");
        });
    }

    // Impact: an upgrade-epoch straggler must not be told to restart
    // into a binary that cannot build the epoch — but the download is
    // the slow part, so it is kept for the upgraded binary to boot into.
    // Should: stage the verified inputs and write the awaiting-upgrade
    // marker when the target epoch requires another version.
    // Should not: request a restart.
    #[test]
    fn version_mismatch_stages_and_parks() {
        let server_dir = tempfile::tempdir().unwrap();
        let server = transitioned(server_dir.path());
        let client_dir = tempfile::tempdir().unwrap();
        let (app_state, db_path) = straggler(client_dir.path());

        let transport = LocalTransport::new(vec![(2, server.clone())]);
        // Run as a binary that is NOT the epoch's required version.
        rt().block_on(run_epoch_join_with(
            &app_state,
            &db_path,
            JoinAnchor::OwnDb,
            vec![peer(2)],
            &transport,
            TARGET + 100,
            None,
        ))
        .unwrap();

        let staging = staging_path(&db_path);
        let manifest = read_manifest(&staging).expect("inputs still staged for the upgrade");
        let snapshot = std::fs::read(staged_snapshot_path(&staging)).unwrap();
        assert_eq!(blake3::hash(&snapshot).as_bytes(), &manifest.snapshot_hash);

        let marker = crate::regenesis::boot::awaiting_upgrade_path(&db_path);
        assert_eq!(
            std::fs::read_to_string(&marker).unwrap(),
            crate::version::format_code(TARGET),
            "the marker names the version the epoch requires"
        );

        // No restart was requested — restarting into this binary would
        // only park again at the boot path's version gate.
        rt().block_on(async {
            assert!(
                tokio::time::timeout(
                    Duration::from_millis(50),
                    app_state.restart_signal.notified()
                )
                .await
                .is_err(),
                "a version-mismatched node must not request a restart"
            );
        });
    }

    /// The release the epoch requires, staged beside the profile exactly
    /// as the upgrade tick leaves it.
    fn staged_release(dir: &Path) -> (crate::upgrade::ActivationEnv, PathBuf, PathBuf) {
        use crate::upgrade::nix_provider::tests::{plant_staged, test_env};
        let nix_dir = dir.join("nix");
        std::fs::create_dir_all(&nix_dir).unwrap();
        let env = test_env(&nix_dir);
        let store = plant_staged(&nix_dir, &env, &crate::version::format_code(TARGET), true);
        let profile = env.profile.clone();
        (crate::upgrade::ActivationEnv::Nix(env), profile, store)
    }

    fn restart_requested(app_state: &AppState) -> bool {
        rt().block_on(async {
            tokio::time::timeout(
                Duration::from_millis(50),
                app_state.restart_signal.notified(),
            )
            .await
            .is_ok()
        })
    }

    // Impact: a validator that missed the seal (production, the 2026.12.3
    // crossing) had the new release on disk and still ran the old one,
    // voted out, until someone restarted it by hand.
    // Should: switch to the staged release and request a restart when the
    // epoch it joined requires that release.
    // Should not: mark the node as awaiting an upgrade it already has.
    #[test]
    fn version_mismatch_activates_the_staged_release() {
        let server_dir = tempfile::tempdir().unwrap();
        let server = transitioned(server_dir.path());
        let client_dir = tempfile::tempdir().unwrap();
        let (app_state, db_path) = straggler(client_dir.path());
        let (activation, profile, store) = staged_release(client_dir.path());

        let transport = LocalTransport::new(vec![(2, server)]);
        rt().block_on(run_epoch_join_with(
            &app_state,
            &db_path,
            JoinAnchor::OwnDb,
            vec![peer(2)],
            &transport,
            TARGET + 100,
            Some(&activation),
        ))
        .unwrap();

        assert!(read_manifest(&staging_path(&db_path)).is_some());
        assert_eq!(std::fs::read_link(&profile).ok(), Some(store));
        assert!(restart_requested(&app_state));
        assert!(!crate::regenesis::boot::awaiting_upgrade_path(&db_path).exists());
    }

    // Impact: the release can finish downloading after the epoch does, and
    // the join is triggered again for as long as the node is behind.
    // Should: wait, marked, while the release is not staged.
    // Should: switch to it and request a restart on the first trigger after
    // it is.
    #[test]
    fn a_release_staged_after_the_join_is_picked_up() {
        let server_dir = tempfile::tempdir().unwrap();
        let server = transitioned(server_dir.path());
        let client_dir = tempfile::tempdir().unwrap();
        let (app_state, db_path) = straggler(client_dir.path());
        let transport = LocalTransport::new(vec![(2, server)]);
        let join = |activation: &crate::upgrade::ActivationEnv| {
            rt().block_on(run_epoch_join_with(
                &app_state,
                &db_path,
                JoinAnchor::OwnDb,
                vec![peer(2)],
                &transport,
                TARGET + 100,
                Some(activation),
            ))
            .unwrap();
        };
        let marker = crate::regenesis::boot::awaiting_upgrade_path(&db_path);

        let empty = client_dir.path().join("nothing-staged");
        std::fs::create_dir_all(&empty).unwrap();
        join(&crate::upgrade::ActivationEnv::Nix(
            crate::upgrade::nix_provider::tests::test_env(&empty),
        ));
        assert!(marker.exists());
        assert!(!restart_requested(&app_state));

        let (activation, profile, store) = staged_release(client_dir.path());
        join(&activation);
        assert_eq!(std::fs::read_link(&profile).ok(), Some(store));
        assert!(restart_requested(&app_state));
        assert!(!marker.exists());
    }
}

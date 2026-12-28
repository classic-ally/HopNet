---
name: orchestrator-reference
description: Reference documentation for the HopNet orchestrator. Covers command syntax, available tests, workflows, and diagnostics.
user-invocable: false
---

# HopNet Orchestrator Reference

The orchestrator is a Docker/Podman-based tool for testing and managing Byzantine fault-tolerant consensus networks.

## Location & Invocation

- **Source**: `orchestrator/main.rs`
- **Binary**: Defined in `Cargo.toml` as `[[bin]] name = "orchestrator"`

```bash
# Build the orchestrator (always do this first to get latest)
# Use --features skip-frontend for faster builds (skips frontend compilation)
cargo build --release --bin orchestrator --features skip-frontend

# Run commands
./target/release/orchestrator <command>
```

## Command Reference

### Mesh Management

| Command | Syntax | Description |
|---------|--------|-------------|
| **create** | `orchestrator create --nodes N [--no-cleanup]` | Create new mesh with N nodes. `--no-cleanup` keeps containers on failure for debugging. |
| **add** | `orchestrator add --mesh-id M --nodes N` | Add N nodes to existing mesh M |
| **list** | `orchestrator list` | List all active meshes with node counts |
| **delete** | `orchestrator delete --mesh-id M [-y]` | Delete mesh M and all resources. `-y` skips confirmation. |
| **cleanup** | `orchestrator cleanup [-y]` | Remove orphaned networks from deleted meshes |

### Diagnostics

| Command | Syntax | Description |
|---------|--------|-------------|
| **creds** | `orchestrator creds --mesh-id M` | Print mesh sign-in credentials (username/passphrase) and per-node browser URLs |
| **status** | `orchestrator status --mesh-id M` | View consensus state (view, phase, role) across all nodes |
| **divergence** | `orchestrator divergence --mesh-id M` | Detect state inconsistencies between nodes |
| **history** | `orchestrator history --mesh-id M --node N [--view V]` | Query consensus history for a specific node. Optional `--view` for detailed state at that view. |

### Testing

| Command | Syntax | Description |
|---------|--------|-------------|
| **test (auto-managed)** | `orchestrator test --test NAME [--auto-nodes N] [--keep-on-pass] [--flags ...]` | Auto-creates a fresh mesh, runs the test, runs a divergence check on pass, deletes the mesh on **both** test pass and clean divergence. Either failure leaves the mesh up; the mesh id and inspection/cleanup commands are printed. Default `--auto-nodes` is 3. `--keep-on-pass` retains the mesh even on full pass. |
| **test (caller-managed)** | `orchestrator test --mesh-id M --test NAME [--flags ...]` | Runs against an existing mesh; no auto-cleanup, no auto-divergence-check. Use when running multiple tests against the same mesh, or when reusing a previously-built mesh. |
| **test list** | `orchestrator test --list` | List all available tests |

**Auto-managed mode flow:**

```
create mesh (auto-id) → run test → if test fails: leave mesh, exit non-zero
                       └─ if test passes: run divergence check
                          ├─ if clean: delete mesh, exit 0 (or keep on --keep-on-pass)
                          └─ if divergent: leave mesh, exit non-zero
```

Pass means **test passed AND no divergence**. The mesh is only deleted when the entire pipeline is clean.

## Available Integration Tests

| Test Name | Description |
|-----------|-------------|
| `file-upload-consistency` | Files uploaded to one node are retrievable from all nodes |
| `fragment-distribution` | Fragments are properly distributed across mesh after upload |
| `fragment-health-check` | Fragment integrity check across the mesh |
| `multi-size-file-consistency` | Various file sizes (small, medium, large) work correctly |
| `chunked-streaming-performance` | Streaming performance with chunked RS encoding |
| `restart-persistence` | Data survives node restarts |
| `device-token-consistency` | Device token management across nodes |
| `key-rotation` | A passphrase changed on one node (RFC-028 §Re-Key): old passphrase, sessions and devices refused on every node; files, shares, photos and libraries still open while and after the old generation retires; sharing goes on; a second change works |
| `library-rotation` | A shared library's key is replaced when a member is removed or leaves, and when an invite is withdrawn or declined; remaining members read old and new photos, the others neither |
| `tls-pinned-https` | SPKI-pinned client reaches the API; a mis-pinned client cannot handshake |
| `documentprovider-write-consistency` | Document provider write APIs (upload, rename, move, delete) |
| `multi-user-isolation` | User data isolation in multi-user scenarios |
| `multi-user-sharing` | File sharing between users with share acceptance |
| `multi-user-sharing-live-link` | Live-link propagation for file shares |
| `metrics-collection` | System metrics collection and validation |
| `tier-membership` | Storage membership view (decay tiers, weights, watermark) derives identically on every node |
| `eviction-under-pressure` | Watermark eviction reclaims surplus copies; responsible/pinned/sole-holder protected |
| `re-encode-after-departure` | Killed node decays out of the storage view and its fragment classes are regenerated by the elected repairer |
| `fetch-beside-repairs` | Two of five nodes stop, leaving the files below the watermark, and an empty node joins: it must go on fetching its share after repairs come due, and finish both. Auto-managed only (needs the mesh-creation env) |
| `lifecycle-cutover-drain` | The RFC-STORAGE-003 flip rehearsed: a populated mesh born on the deployed release (`scripts/build-release-image.sh v<ENFORCEMENT_OLD_RELEASE>` first) crosses into this build; the catch-up drain must converge on every node, every inventory row disk-verified, every surviving file byte-identical. Flags `blobs=N` (default 60), `delete=M` (default 5); the deadline scales with N. Auto-managed only (needs the mesh-creation env) |
| `release-crossing` | **Release gate, required before every tag** (CLAUDE.md "Releases"). A mesh born on the previous release (`PREVIOUS_RELEASE` in orchestrator/tests/regenesis.rs; `scripts/build-release-image.sh v<PREVIOUS_RELEASE>` first) crosses into this build; a node stopped before the freeze comes back on this build and must join through the artifact the previous release sealed (staged join). Shares, a pending share, a photo library, a pending invite and photos seeded on the previous release must open for each user on every node and be usable on this build, where a user then changes their passphrase, a library member is removed, and once everyone else has changed theirs (one of them for the second time) the library, the mesh key and every grant move to post-quantum keys; the mesh converges coherently, crosses once more within this build, and a new node joins across both hops. Auto-managed only (needs the mesh-creation env) |
| `enforcement-crossing` | The same boundary as `release-crossing` (needs the `PREVIOUS_RELEASE` image too), with a LIVE straggler: it stays up on the previous release through the window, visible over the previous compat generation and refused on locked scopes, then activates and rejoins. Auto-managed only |
| `mixed-version-mesh` | One of three seats restarts as another version: locked scopes refuse it, compat scopes still answer, it is voted out, then re-seated once restored |
| `retired-dialer` | A raw endpoint offering a retired compat generation is accepted by TLS and closed with `COMPAT_RETIRED` naming the floor |
| `launcher-crossing` | RFC-029 container class end to end: every node stages the next release (`nix/next-version.nix`, a real version-bumped static build) from the scenario's feed container through the `linux-artifact` provider, the mesh seals for it, each node flips its profile and exits 75, the restart policy restarts it, and `hopnet launch` runs the new bytes into epoch 2 with no version override. Build the feed first: `scripts/build-orch-feed.sh`. Auto-managed only |
| `launcher-nas-join` | A fresh `releaseImage` container joins a 3-node mesh from an empty volume, as a NAS would, `hopnet health` answers inside it, then all four cross the `launcher-crossing` upgrade. Needs the feed and `hopnet:<this version>` loaded (see `launcher-seed-held`; `releaseImage-aarch64` loads under the same tag, so load the host architecture last). Auto-managed only |
| `launcher-broken-release` | Same boundary with a release that dies at boot: three aborts, the launcher writes `activation-refused` and runs `profile.prev`, which parks naming the refusal; `POST /consensus/regenesis/rollback` brings the mesh back to epoch 1. Needs the feed. Auto-managed only |
| `launcher-seed-held` | One node is recreated onto `releaseImage` (`hopnet:<this version>`), then onto the next release's (`hopnet:<next>`): seed-guard holds the newer seed and the node keeps deciding on the mesh's version. Load both first: `podman load -i $(nix build --print-out-paths .#releaseImage-x86_64)`, same for `.#releaseImage-x86_64-next` |
| `iroh-ping` | Verify iroh transport connectivity between all nodes in the mesh |
| `iroh-reject-unknown` | Verify unknown peers are rejected before path registration (no IP leak) |
| `consensus-leader-down` | Idle mesh's pending proposer is stopped, work submitted elsewhere still decides (wake rules + round rotation); proposer rejoins and catches up. **Requires `HOPNET_QUORUM_PROFILE=majority`** |
| `consensus-lagging-catch-up` | Node offline while the chain advances, decided-value-syncs back to the tip on rejoin. **Requires `HOPNET_QUORUM_PROFILE=majority`** |
| `consensus-bft-quorum-loss` | Negative control on the DEFAULT profile: BFT 3-node mesh must NOT decide with one node down; progress resumes at full quorum. Run WITHOUT profile env |
| `consensus-barrier-decide-window` | `before_decide` held on one node opens an observable divergence window while quorum decides; release converges. **Requires majority profile** |
| `consensus-barrier-proposal-hold` | `before_publish_proposal` held on the proposer stalls its transaction; release recovers it through a later round. **Requires majority profile** |
| `consensus-queue-burst` | 10 concurrent mixed ops at one node, validates batching efficiency and cross-node consistency |
| `consensus-queue-cross-node` | Two-phase ACK forwarding — operations sent to different nodes concurrently, verifies cross-node coordination |
| `consensus-queue-throughput` | 30s sustained mixed-operation load, measures ops-per-height throughput (≥80% success rate) |
| `takeout-happy-path` | Upload files, initiate takeout, wait for Ready, download archive, verify manifest contract and per-file byte+hash match |
| `import-create-active-conflict` | POST `/takeout/import` creates a Pending row visible on all nodes via consensus; concurrent POSTs (same node or cross-node, same user) are rejected 429 |
| `import-upload-happy-path` | Valid manifest-only tar.gz upload returns 201 and produces a Pending import row visible on every node |
| `import-upload-version-rejected` | Manifest with future schema version → 400, no import row created |
| `import-upload-missing-manifest` | tar.gz whose first entry is not `manifest.json` → 400, no import row created |
| `import-upload-quota-exceeded` | Manifest claiming `total_bytes` above network capacity → 507, no import row created |
| `import-extraction-happy-path` | Multi-entry archive (correct hashes): bg extraction flips status to Importing, seeds 5 Pending rows in `import_paths_{id}`, no row marked failed |
| `import-extraction-hash-mismatch` | Archive whose tar bytes diverge from manifest's `file_hash` for one file: that row marked Failed (`hash_mismatch`); peer rows stay Pending |
| `import-creation-happy-path` | End-to-end import: extraction + creation walk → status Completed; all path rows Imported; every file queryable on every node |
| `import-creation-mixed-failure` | One file fails extraction (hash mismatch); creation walk imports survivors; status Completed; corrupted row remains Failed; survivors queryable, corrupted not |
| `import-write-gate` | POST `/files` returns 409 mid-import for the same user (cross-node enforcement); succeeds after status Completed |
| `import-status-counts` | `GET /takeout/import/status` returns aggregate counts after mixed-failure import (`imported=4, failed=1, total=5`); non-owner returns 404 |
| `import-resume-after-restart` | Stop owner mid-import, restart, re-login: status stays Importing pre-login; login hook fires resume; creation walk completes; all files queryable cross-node |
| `photos-upload-consistency` | Seed photos via the manual ingest route on node 0 (`hopnet::dev_seed`, deterministic images); verify sidecar sync, gallery/page/histogram parity, and byte-identical content on every node (remote fragment discovery). Seed a kept mesh manually with `photo-seeder --base-url http://localhost:<port>` |
| `photos-ingress-publish` | Fabricate ingress-daemon state (state.db + blobs + sidecars, no PhotoKit) via the `ingress-publish-e2e` driver, publish into node 0 over the device-token thin-client routes (`/api/photos/client/*`), then verify consensus advance, per-node gallery presence, blake3 byte parity of served content on every node, and confirm-then-retry idempotency (drained queue republishes nothing; reset + republish resolves as already_published). Pre-build the driver: `cargo build --manifest-path crates/ingress-publisher/Cargo.toml --features e2e-bin` |
| `post-files-consensus-shape` | Upload N files in a single POST `/files` request; assert one consensus view advance and all N files visible on every node (tripwire for batching regressions in `post_files`) |
| `mixed-files-and-folders-one-request` | Upload N files into a deep nested path with no pre-existing parents; assert single view advance and all parents + files visible on every node |
| `mount-cross-node-consistency` | Run the hopnet-mount FUSE daemon inside node 0's container (containers have `/dev/fuse` + CAP_SYS_ADMIN; image carries `hopnet-mount`, `fusermount3`, busybox); kernel writes through the mount verify byte-identical via other nodes' APIs, remote API writes/deletes surface through the mount |
| `attestation-refresh` | A sweep attests only stamps about to expire: every node self-checks to settle its stamps, again at once (must attest nothing, every present fragment fresh), then past the 60 s wall-clock cap (must refresh, and the refresh pages decide). Each run asserts on its own `SweepReport` (the self-check route returns it). Auto-managed only (needs the mesh-creation env: `HOPNET_STORAGE_ATTEST_MAX_AGE_SECS=60`) |

## Common Workflows

### Development Workflow (one-shot test, recommended)

Most CI-style usage: auto-managed mode handles mesh creation, divergence check, and cleanup in one command.

```bash
# 1. Build the HopNet Docker image via nix flake (if source changed)
# Choose the target matching the Docker host architecture:
#
#   macOS (Apple Silicon): use aarch64-linux. macOS cannot build Linux
#   derivations natively, so this requires the remote builder configured
#   in /etc/nix/machines (ssh://builder@nixos.orb.local).
#
#   Linux x86_64: use x86_64-linux. Builds locally, no remote builder needed.
#
nix build .#packages.aarch64-linux.dockerImage   # macOS / Apple Silicon
# nix build .#packages.x86_64-linux.dockerImage  # Linux x86_64

# 2. Build orchestrator
cargo build --release --bin orchestrator --features skip-frontend

# 3. Load the image, retagged for THIS checkout (never `docker load < result`,
#    which would clobber the machine-wide hopnet:latest under other agents)
./target/release/orchestrator load-image

# 4. Run a test (auto-creates mesh, runs divergence check, deletes on full pass)
./target/release/orchestrator test --test file-upload-consistency
```

On failure (test or divergence), the mesh is left up. Inspection commands are printed; clean up with `delete --mesh-id <id> -y` when done.

### Testing Workflow (multiple tests against the same mesh)

Caller-managed mode when a mesh should survive across multiple test invocations.

```bash
# Build orchestrator first
cargo build --release --bin orchestrator --features skip-frontend

# Create mesh explicitly
./target/release/orchestrator create --nodes 3

# Run multiple tests against the same mesh
./target/release/orchestrator test --mesh-id 0 --test file-upload-consistency
./target/release/orchestrator test --mesh-id 0 --test fragment-distribution
./target/release/orchestrator test --mesh-id 0 --test multi-size-file-consistency

# Manual divergence check (auto-managed mode does this automatically)
./target/release/orchestrator divergence --mesh-id 0

# Cleanup when done
./target/release/orchestrator delete --mesh-id 0 -y
```

### Diagnostics Workflow

When debugging consensus or state issues:

```bash
# 1. Check current consensus state across nodes
./target/release/orchestrator status --mesh-id 0

# 2. Look for state divergence
./target/release/orchestrator divergence --mesh-id 0

# 3. Inspect specific node's history
./target/release/orchestrator history --mesh-id 0 --node 0

# 4. Check state at specific view
./target/release/orchestrator history --mesh-id 0 --node 0 --view 5
```

### Debugging Failed Tests

When `--no-cleanup` is used on create, containers remain for inspection:

```bash
# Create mesh that won't auto-cleanup on failure
./target/release/orchestrator create --nodes 3 --no-cleanup

# If test fails, containers remain running.
# Container names are hopnet-<hash>-{mesh_id}-{node_id}; get <hash> from
# `orchestrator prefix` (full names also appear in `orchestrator list`).

# Check container logs
docker logs hopnet-<hash>-0-0

# Inspect container state
docker exec -it hopnet-<hash>-0-0 /bin/sh

# Manual cleanup when done
./target/release/orchestrator delete --mesh-id 0 -y
```

### Cross-Node Request Tracing

HopNet uses two tracing span types for end-to-end request correlation:

- **`api_req{id, method, uri}`** — HTTP API requests from users. The `id` is a truncated UUID.
- **`rpc_req{id, to/from}`** — Iroh RPC calls between nodes. The `id` is a 16-hex-char request ID shared between sender (`to=<node_id>`) and receiver (`from=<node_id>`).

When an HTTP request triggers inter-node communication (e.g., file upload → transaction forward), `rpc_req` spans nest inside the `api_req` span on the sender. On the receiving node, the same `rpc_req` ID appears at the top level. This enables cross-node tracing:

```bash
# (<hash> is this checkout's namespace hash — see `orchestrator prefix`)
# 1. Find the HTTP request on the originating node
docker logs hopnet-<hash>-0-0 --timestamps 2>&1 | grep "api_req.*POST.*files"

# 2. Find rpc_req IDs spawned by that HTTP request (nested spans)
docker logs hopnet-<hash>-0-0 --timestamps 2>&1 | grep "rpc_req.*<id-from-step-1>"

# 3. Trace the same rpc_req ID on the receiving node
docker logs hopnet-<hash>-0-1 --timestamps 2>&1 | grep "rpc_req{id=<hex-id>}"
```

The `rpc_req` ID is also used for request-level deduplication — retried requests reuse the same ID, so the receiver can coalesce duplicates.

## Understanding Output

### Status Output (malachite engine)
- **LEADER**: The current/pending round's proposer (deterministic rotation)
- **View**: The engine HEIGHT (the `/consensus` shim reports `view := height`;
  with on-demand heights an idle mesh shows the PENDING height = decided + 1)
- **Phase**: Synthetic `"Propose"` (Tendermint rounds aren't surfaced yet)

### Divergence Output
- **Consensus**: All nodes at same height with same state hashes
- **Divergence**: Different table hashes at the same decided height (bug)
- **Catch-up**: Nodes at lower decided heights (normal during sync; an idle
  restarted node stays paused until work or a peer message arrives)
- Note: `decided_certificates` and `consensus_wal` are intentionally NOT
  compared — certificates are node-local quorum proofs and may legitimately
  contain different vote subsets

### Test Results
- **PASSED**: All checks succeeded
- **FAILED**: One or more checks failed
- Check details show exactly what passed/failed

## Per-Checkout Namespace

Every checkout (git worktree) of this repo gets an isolated namespace on the
shared container daemon, keyed by `{hash}` = first 8 hex chars of blake3 of
the canonicalized checkout root. Concurrent agents in different worktrees
cannot see or delete each other's images, meshes, or volumes; `list`,
`delete`, and `cleanup` only ever operate on the current checkout's
resources. Discover the hash with `./target/release/orchestrator prefix`
(it is also printed in the `list` header).

- **Image**: `hopnet:{hash}` (loaded by `orchestrator load-image`, which
  retags the nix-built archive on the fly — no shared `hopnet:latest`)
- **Networks**: `hopnet-{hash}-{mesh_id}-0`
- **Containers**: `hopnet-{hash}-{mesh_id}-{node_id}`
- **Relay**: `hopnet-{hash}-{mesh_id}-relay` (one per mesh — see below)
- **Volumes**: `hopnet-{hash}-{mesh_id}-{node_id}-data`

Overrides (rarely needed): `HOPNET_ORCH_HASH` replaces the derived hash;
`HOPNET_ORCH_IMAGE` replaces the image ref only.

### Migrating from the shared-namespace scheme

Resources named `hopnet-orchestrator-*` (pre-namespace) are invisible to the
current binary — list/delete/cleanup can never touch them. Clean them up
manually when convenient:

```bash
podman ps -a --format '{{.Names}}' | grep '^hopnet-orchestrator-' | xargs -r podman rm -f
podman network ls --format '{{.Name}}' | grep '^hopnet-orchestrator-' | xargs -r podman network rm
podman volume ls -q | grep '^hopnet-orchestrator-' | xargs -r podman volume rm
```

Do NOT remove the `hopnet:latest` image while any worktree still predates
the namespace change — its orchestrator still runs from that tag.

## Self-Hosted Iroh Relay

Every mesh gets its own `iroh-relay --dev` container (same hopnet image,
entrypoint override, plain HTTP on `:3340`). Node containers receive
`HOPNET_RELAY_URL=http://hopnet-{hash}-{mesh_id}-relay:3340`, which
switches their endpoints to that single relay with NO public discovery —
mesh tests have zero dependency on n0's public relay/DNS infrastructure
(which rate-limits under mesh churn and used to flake mesh creation).

## Restart Policy and the Launcher (RFC-029)

Node containers run like an operator's: the image's entrypoint is
`hopnet launch`, which runs the node from the profile in the volume
(`HOPNET_LAUNCH_ROOT=/root/.local/share/hopnet/.launch`), and every
container is created with `--restart unless-stopped`. An exit 75 (seal,
activation, rollback) or a crash restarts the container; a stop or kill
through the API sticks, so `stop_node` still means "down until started".

- Observe a restart with `tests::regenesis::event_mark()` taken BEFORE the
  trigger, then `wait_for_exit_code(docker, mesh, node, &since, timeout)`:
  it reads the runtime's `die` event, since a restarted container's
  inspect shows the new run (exit 0), not the exit that restarted it.
  Then `reauth_node` once it is back.
- `HOPNET_ORCH_RESTART=no` (mesh-creation env) opts out, for scenarios
  that replace each node with different env after its exit 75
  (`regenesis-nix-activation`, `regenesis-rollback`): a policy restart
  would boot the old env first.
- `HOPNET_ORCH_LAUNCH_ROOT` moves the launch root for one create
  (`launcher-seed-held` gives a node moved onto `releaseImage` a layout of
  its own: a profile seeded from `dockerImage` is dynamically linked and
  can't run there).
- The launcher scenarios' feed: `scripts/build-orch-feed.sh` writes
  `dist/orch-feed/{good,broken}` (Forgejo-shaped static files); the
  scenario serves it as `http://feed:8080/` from a busybox httpd container
  (`hopnet-{hash}-{mesh_id}-feed`, alias `feed` on the mesh network).
  `HOPNET_ORCH_FEED_DIR` points elsewhere.
- Podman needs its API socket for the orchestrator: `podman system service
  --time=0 unix://$XDG_RUNTIME_DIR/podman/podman.sock &` where no systemd
  user unit provides it.

## Mesh Environment Variables

Set on the orchestrator process at mesh CREATION time; forwarded into node
containers:

- `HOPNET_QUORUM_PROFILE=majority` — CFT majority quorum (default: `bft`).
  Required by the consensus tests that expect progress with a node down.
- `HOPNET_CONSENSUS_TIMEOUT_MS=<ms>` — round-0 propose timeout (votes and
  per-round deltas scale with it). Small values (e.g. 2000) make
  leader-down round advances fast in tests.
- `HOPNET_DB_*` — SQLite pragma tuning (see `src/db/shared.rs`).
- `HOPNET_STORAGE_*` — storage knobs, e.g. `HOPNET_STORAGE_ATTEST_MAX_AGE_SECS=<secs>` (the attestation refresh's wall-clock cap, default 86400; `attestation-refresh` sets 60).

Example:

```bash
HOPNET_QUORUM_PROFILE=majority HOPNET_CONSENSUS_TIMEOUT_MS=2000 \
  ./target/release/orchestrator test --test consensus-leader-down
```

## Port Mapping

- Internal port: `34632` (pinned HTTPS — self-signed cert, use insecure clients / `curl -k`)
- Host port (macOS/Podman): `40000 + (slot * 500) + node_id`, where
  `slot = (checkout_slot + mesh_id) % 51` — the starting slot rotates per
  checkout so concurrent worktrees' meshes prefer different port ranges. If
  the preferred port is taken, the orchestrator scans forward for a free
  one. Never derive a node's port from the formula — read it from the
  `hopnet.host_port` container label or `orchestrator creds`.

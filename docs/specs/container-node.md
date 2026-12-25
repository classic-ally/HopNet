# RFC-029: Container and Bare-Binary Nodes — Volume-Profile Staging and a Release Manifest

**Status**: Draft (2026-12-20)
**Depends on**: RFC-019 (the awaiting-upgrade park, staged attestation),
RFC-021 (provider contract rules 1–3, profile indirection, exit 75),
RFC-023 (CalVer identity), RFC-025 (newest-within-agreement seeding,
`hopnet seed-guard`), RFC-026 (fetch-certified-artifact staging)
**Amends**: RFC-021 (discharges the deferred "docker container" and
"hand-managed binary" deployment classes)
**Related**: RFC-028 (`Sig`, `SigSuite`: the manifest's signature slot is
shaped for them); a future release-signing RFC fills that slot for
every provider
**Tracking**: TBD

## Summary

A node that runs neither under Nix nor as the macOS app can't upgrade
itself today: it parks at every seal until a human swaps its binary.
This RFC gives it the macOS class's model without Apple's chain. A
static musl binary is the release artifact; a minimal launcher, frozen in
the image or installed binary, runs whatever a profile in the data
directory names, accounts for every exit, and turns a release that can't
boot into an ordinary park instead of a loop; the node stages and flips
that profile through a `linux-artifact` provider, under the unchanged
RFC-021 contract. Containers ship and are tested; hand-managed binaries
get the same contract. Alongside it, a core manifest per release and an
envelope per asset give every provider one place to verify what it
stages, starting with nix, which stops trusting a mutable tag. Their
signature slots stay empty until a release-signing RFC fills them.

## Motivation

- **A node without Nix or macOS can't upgrade itself**
  - `ActivationEnv` knows `nix` and `macos-app` only (`src/upgrade/mod.rs:43`);
    everything else is report-only
  - every release is an epoch crossing, so a report-only node parks at
    every seal until a human swaps the binary
  - the target case: a NAS (Synology, TrueNAS, Unraid) running the
    `dockerImage` (`flake.nix:432`), up for months with no one watching
- **Pulling images doesn't fix it**
  - Watchtower or a cron job running `docker pull` takes the image at tag
    time, before the mesh decides; the version-ahead gate parks the
    node until the crossing (`src/regenesis/boot.rs:548`)
  - having the node recreate its own container needs the Docker socket:
    root on the host, and awkward on DSM
- **The macOS class already did the hard part**
  - fetch a certified artifact, verify it, check honest bytes, flip the
    profile, exit 75 (`src/upgrade/macos_app.rs`)
  - a container is that, minus Apple: an image that only seeds, and a
    profile that lives in the volume
- **One contract covers containers and hand-managed binaries**
  - both are a static binary, a profile in the data directory, and a
    supervisor that restarts on exit 75; only the supervisor differs
    (a restart policy, or a systemd unit without Nix)
  - this RFC specifies the contract for both, and ships and tests the
    container packaging only
- **The orchestrator can finally test the crossing**
  - RFC-021 left the restart path to the NixOS VM test ("no container
    can exercise"); with restart policies, a container can
- **Release authenticity has no seam yet**
  - nix stages a mutable tag (`common/src/release_feed.rs:127`); macOS
    trusts a sidecar from the same release (`src/upgrade/macos_app.rs:259`)
  - a third provider shouldn't add a third trust story: this RFC defines
    a core manifest and per-asset envelopes that every provider checks
    first, and leaves their signatures to the release-signing RFC

## The Deployment Contract

The interface between three parties, the same for a container and a
hand-managed binary. Only the supervisor differs.

- **The parties**
  - **launcher**: `hopnet launch`, a subcommand of the seed binary; the
    process the supervisor starts; decides what to run, runs it as its
    child, and outlives it
  - **node**: `profile/bin/hopnet`, whatever the profile points at; stages
    and activates through the `linux-artifact` provider, exits 75 to cross
  - **supervisor**: a restart policy, or a systemd unit without Nix;
    restarts the launcher whenever it exits
- **The launcher is frozen at the seed's version**
  - it is the only code that runs whatever the profile holds, so it is
    where a staged binary that cannot boot is caught (RFC-021 rule 3)
  - consequence: everything below is a stable interface; a launcher from
    release N reads profiles written by any later release
  - and the other way: a newer launcher (a re-pulled image) runs older
    profiles, so updating the seed is always safe
  - changes are additive; an unknown `layout` version makes the launcher
    run the seed itself, which parks at boot gate 1
- **Data directory layout** (one persistent directory: a volume, or a path)
  - `profile` → `staged/v<version>`: a relative symlink, so the same
    volume works at any mount path
  - `profile.prev`: the generation the last flip replaced
  - `staged/v<version>/bin/hopnet`, and `staged/v<version>.json` (provenance)
  - `layout`: the contract version, written by the launcher
  - beside the database, unchanged: `agreed-version`, `awaiting-upgrade`
    (RFC-025)
  - new: `launch-state` (abort accounting), `activation-refused`
- **What the launcher does, in order**
  - **seed**: profile missing → copy the seed's bytes into
    `staged/v<seed version>/` and point the profile there (the seed lives
    in the image, outside the volume, and changes on every re-pull); seed
    newer than the profile → `seed-guard`'s decision, in process
    (RFC-025), the same copy when it allows; held means the profile stays
  - **account**: a run that ends within 60 s, by any exit but 75, is an
    abort; 3 aborts in a row after a flip mark that release as unbootable
  - **refuse**: for an unbootable release, write `activation-refused`
    naming the version, and run `profile.prev`
  - **run** `profile/bin/hopnet` as its child, with the environment
    unchanged (§Activation and the Launcher)
- **Failure lands in the park, through the old bytes**
  - the previous bytes boot into gate 1, see a target they may not run,
    and park: engine halted, sealed database intact, RPC answering
  - the provider honours `activation-refused` and never re-flips to that
    version; a human clears it, or a newer release supersedes it
  - a parked node still serves `POST /consensus/regenesis/rollback`
    (RFC-019 S8), so an operator facing a release that failed mesh-wide
    abandons the boundary exactly as on any other deployment
  - no rollback across a crossing: the old bytes only reach the park,
    never run past the seal (RFC-021 §Mixed outcomes)
- **The abort accounting is the reusable part**
  - today the crash-loop guard lives in the provider (re-flip refused,
    `src/upgrade/nix_provider.rs:291`): it holds only when the new binary
    boots far enough to run it
  - a binary that dies during startup loops forever under the nix module
    (`Restart = "on-failure"`, `RestartSec = 5`, no start limit,
    `nix/hopnet-module.nix:228`) and under launchd (`ThrottleInterval`
    only, RFC-026)
  - the launcher closes that gap for this class; the same accounting is
    what RFC-021 H5 needs in the nix wrapper, and what the macOS class
    can adopt
- **What the supervisor owes**
  - restart on every exit, 75 included, with no give-up limit: the
    launcher already prevents loops
  - persistent storage for the data directory, with exec allowed; the
    launcher checks for `noexec` and reports it through
    `HOPNET_LAUNCH_FAULT` (§Activation and the Launcher)
  - one instance per data directory; the launcher takes a lock
  - `HOPNET_UPGRADE_PROVIDER=linux-artifact` and `HOPNET_LAUNCH_ROOT`
    (the data directory) in the environment; the container image sets
    both

## The Release Manifest

A small core manifest that says what a release is, and one envelope per
asset that binds that asset to it. This RFC defines both, consumes them
for `linux-artifact`, and moves the nix class onto the core; the
release-signing RFC fills their signature slots.

- **The core manifest**
  - asset `hopnet-release-v<version>.json`, written once the tag is
    pushed; a function of the tag alone, so whoever writes it writes the
    same bytes
  - `format: 1`, `version` (CalVer), `version_code`, `rev` (the full
    commit the forge's tag points at), `narHash` (the tagged tree, as
    nix's git fetcher hashes it: the same over `git+file` and
    `git+https`)
  - names no artifacts: it is complete the moment the tag exists
  - its envelope: `hopnet-release-v<version>.json.sig`, `{ format,
    manifest_sha256, signatures: [Sig] }`
- **One envelope per asset**
  - `<asset>.sig` beside each artifact: `{ format, manifest_sha256,
    asset_sha256, size, signatures: [Sig] }`
  - digests are lowercase hex; each `Sig` is the base64 of RFC-028's
    canonical encoding (`suite u16 BE ‖ bytes`), so the signing RFC fills
    the slot without a format bump
  - each class's job attaches its own assets and envelopes when its build
    is done; no class waits for another
  - class and target come from the asset name, by the existing naming
    convention (`common/src/release_feed.rs:35`); a mislabelled asset
    fails staging (`--version` can't run), which an attacker holding the
    forge could cause anyway by deleting it
  - it takes over from the macOS `.sha256` sidecar: the same integrity
    today, with a slot for the signature
- **Readiness lives in consensus, not in the pipeline**
  - `regenesis_start` requires every seated validator to have the target
    staged (`docs/specs/regenesis.md:134`), so a class whose artifact is
    late holds the upgrade back; it never parks anyone
  - the pipeline therefore adds no coupling of its own
- **Signed messages: fixed-length, never JSON**
  - core: `"hopnet release manifest v1" ‖ manifest_sha256`
  - asset: `"hopnet release asset v1" ‖ manifest_sha256 ‖ asset_sha256 ‖
    size` (u64, big-endian)
  - nothing is canonicalized, so JSON quirks can't split verifiers; the
    download bound (`size`) is authenticated once signing is on
  - SHA-256 throughout: what `sha256sum` on a NAS, the existing sidecar,
    and nix's `narHash` already speak
  - each `Sig` is suite-tagged (RFC-028 I2)
- **What a signature adds over signed commits**
  - commits and tags are GPG-signed, but no node checks them: nix stages
    a tag by name, and the other classes run bytes CI built
  - the envelopes bind version → `rev` → asset digests: the link between
    signed source and the bytes a node actually runs
  - its key is its own axis: separate from the personal GPG key, held
    wherever the signing RFC decides (one key, or one per class), and
    hybrid post-quantum from the start (RFC-028 `Ed25519MlDsa65V1`)
- **Policy, compiled into each release** (RFC-028: the release is the policy)
  - `SigPolicy::Unsigned`: today; empty `signatures` lists are accepted,
    and each staging logs that it went unsigned
  - `SigPolicy::Require { suite, anchor: KeyId }`: from the signing
    RFC's release on; anything else is refused
  - the policy that judges release N+1 is release N's: turning signing on
    takes one release to bite, and the first signed release is accepted
    by nodes still on `Unsigned`
- **Verification order, every provider**
  - core manifest and its envelope: `manifest_sha256` over the exact
    downloaded bytes, then the policy
  - `version` must equal the version being staged, so an old manifest
    can't stand in for a newer one; activation still takes only the
    committed target (RFC-021 rule 2)
  - the asset's envelope: the policy, and its `manifest_sha256` must
    equal the core's
  - the asset: `size` bounds the read, then `asset_sha256`
  - only then the class's own steps: `--version` (linux-artifact),
    codesign and staple (macos-app); nix needs no asset, and builds
    pinned to `rev` and `narHash`
- **Adoption**
  - `linux-artifact` consumes both from its first slice
  - nix moves onto the core in this RFC: it stages
    `?ref=refs/tags/v<version>&rev=<rev>` (`release_feed::pinned_ref`)
    instead of the bare tag ref, closing the tag-move gap before any
    signature exists. The rev fixes the commit whatever the tag points
    at; the ref only keeps the tag's history fetchable. nix's git URLs
    take no `narHash` attribute, so the provider checks `nix flake
    metadata`'s `locked.narHash` against the core's before it builds
  - a release with no core manifest is nothing to stage yet: a transient
    wait, never a fallback to the tag (which would let anyone holding the
    forge reopen the gap by deleting the manifest). Since
    `regenesis_start` needs every validator staged, a forgotten publish
    step holds the upgrade back and parks no one
  - macOS keeps its `.sha256` sidecar until the signing RFC moves it to
    its envelope

## Staging: fetch-static-artifact

The macOS strategy (RFC-026) without Apple's chain: the CI-built static
binary is the unit of truth, and its envelope is its certificate.

- **What gets staged**
  - the same selection as every class: with `auto_stage`, the newest
    stable release strictly newer than running; a parked node's
    `awaiting-upgrade` target first
  - availability is asset-attached: a release with no core manifest, or
    no artifact and envelope for this node's target, reads as nothing to
    stage (the CI window between tag and assets is a wait, not an error)
  - the target is fixed at build time (`x86_64-unknown-linux-musl`,
    `aarch64-unknown-linux-musl`); the node never stages another arch
- **Steps, each one before the next**
  - core manifest and the asset's envelope, verified as in §The Release
    Manifest
  - download into `staged/.partial-v<version>/`, streaming; the
    envelope's `size` bounds the read, so a hostile server can't fill
    the disk
  - `asset_sha256` from the envelope
  - mark executable, run `--version` with a timeout and an empty
    environment (no `HOPNET_UPGRADE_VERSION_OVERRIDE` can leak in); it
    must print exactly `<version>` (rule 1: honest bytes)
  - rename to `staged/v<version>/`, then write `staged/v<version>.json`
    last: manifest sha256, artifact sha256, `rev`, source URL, and the
    policy it passed (`unsigned`, for now)
  - any failure removes the partial directory; nothing half-staged is
    ever visible
- **What `report()` claims**
  - `staged: X` only when the directory, its provenance, and the
    binary's own `--version` agree, re-checked on every report
  - never for the version `activation-refused` names: this node can't
    run it, so it doesn't claim it, and the mesh can't start another
    attempt at it here until a human clears the file or a newer release
    supersedes it
- **Retention**
  - kept: what `profile` and `profile.prev` point at, and every staged
    version newer than `profile` (a later boundary may require any of
    them, not only the newest); older generations are deleted after a
    successful flip; a `.partial-*` staging in progress is left alone
  - a static binary is tens of MB, so a few releases fit well under the
    upload floor's 10 GiB
- **Fetching from the forge**
  - the provider's HTTP client runs on rustls, not native-tls, with the
    bundled `webpki-roots` plus whatever the host trusts (system store,
    `SSL_CERT_FILE`, `SSL_CERT_DIR`): the image ships no CA bundle, so
    there the bundled roots are the whole store, while on a host a
    TLS-intercepting proxy's CA keeps working, as it did under native-tls
  - bundled root changes arrive with releases, which every node takes
    anyway
  - one client for the feed, the manifest, and the artifacts; all
    outbound HTTP stays in `git_release.rs` (`src/upgrade/git_release.rs:5`)

## Activation and the Launcher

- **Activation, node side** (the `linux-artifact` arm of `ActivationEnv`)
  - the two RFC-021 hook sites, unchanged: the seal-work restart
    derivation and boot gate 1 (`src/regenesis/boot.rs:93`)
  - refuses when `activation-refused` names the target, then the usual
    crash-loop guard: never re-flip to what the profile already names
  - flip: `profile.prev` ← the current target, then `profile` ← the staged
    generation, each by temp link and rename; relative targets only
  - exit 75; the node writes nothing else for the launcher
- **The launcher is a minimal parent** (the `tini` pattern, plus accounting)
  - spawns the node with `PR_SET_PDEATHSIG` = SIGTERM, so a launcher that
    dies takes its node with it and never leaves an unaccounted orphan
  - forwards SIGTERM, SIGINT, SIGHUP, SIGQUIT; as PID 1 it reaps every
    child that reaches it
  - waits, records the outcome in `launch-state`, then exits with the
    child's status (128 + n for a signal), so the supervisor sees 75
  - it never restarts anything itself: restarts stay the supervisor's
- **Abort accounting, from exact outcomes**
  - exit 75: a requested restart, never an abort
  - any other exit or signal within 60 s of spawn: an abort against the
    profile's target
  - 60 s up: the target's count resets
  - 3 aborts for the target of a flip: `activation-refused` (§The
    Deployment Contract)
  - SIGKILL within 60 s counts (an OOM kill at boot is a real failure);
    a stop the launcher forwarded does not; an outside `kill -9` at boot
    is indistinguishable from an OOM kill, and counts
- **Signals and the node**
  - the node is not PID 1, so default dispositions apply and it dies on
    SIGTERM as it does under systemd today (`src/paths.rs:145`); no
    change on the node side
- **The launcher's own failures**
  - lock held: another instance owns the data directory; exit with a
    named error, and the supervisor retries harmlessly
  - `noexec`, an unwritable directory, an unknown `layout`: run the seed
    with the reason in `HOPNET_LAUNCH_FAULT`, so the node parks and
    reports it over RPC instead of looping silently
  - `HOPNET_LAUNCH_FAULT` is the one obligation B2 puts on the node: read
    it at boot, park, and surface it in the upgrade status
- **Updating the launcher**
  - only by updating the seed: re-pull the image, or replace the
    installed binary; the node never replaces its own launcher
  - always safe: the seed's node bytes still pass `seed-guard`, so a newer
    image moves the launcher without moving the node past the mesh
  - so image auto-pull (Watchtower and the like) goes from parking the
    node at every release to merely keeping the launcher current

## Container Packaging

- **Two images, two jobs**
  - `releaseImage` (new): what operators run; built from the static musl
    artifact itself, so the seed's bytes are the ones its envelope names
  - `dockerImage` (`flake.nix:432`): stays the orchestrator's, with
    `hopnet-mount`, `fuse3`, `busybox`, and `iroh-relay` for tests; its
    entrypoint moves to `hopnet launch` too, so tests exercise the
    shipped path
- **`releaseImage` contents**
  - the static `hopnet` and a world-writable `/tmp` (jemalloc's heap
    profile dump); nothing else: no shell, no CA bundle, no libc
  - `Entrypoint = [ "/bin/hopnet", "launch" ]`
  - `Env`: `HOPNET_UPGRADE_PROVIDER=linux-artifact`, `HOPNET_LAUNCH_ROOT=/data`,
    `XDG_DATA_HOME=/data`, `XDG_CACHE_HOME=/data/.cache`
  - `ExposedPorts`: 34632/tcp; `Volume`: `/data`
  - `Healthcheck`: `hopnet health` (below)
- **The volume** (the contract's data directory)
  - `/data/profile`, `/data/profile.prev`, `/data/staged/`, `/data/layout`,
    `/data/launch-state` (§The Deployment Contract)
  - `/data/hopnet/`: the node's directory as on every class (database,
    fragments, markers), resolved through `XDG_DATA_HOME` like the NixOS
    module (`nix/hopnet-module.nix:191`)
  - `HOPNET_FRAGMENTS_DIR` may point at a second mount, for a NAS with
    a fast pool and a bulk one
- **The user inside the container**
  - default: root in the container, which works on any volume
  - `--user UID:GID` is supported: everything the launcher and node write
    lives under `/data`, and an unwritable volume surfaces as
    `HOPNET_LAUNCH_FAULT`, not a loop
  - no `PUID`/`PGID` convention: dropping privileges would put setuid
    code in the frozen launcher; a NAS that needs a UID passes `--user`
- **`hopnet health`**
  - connects to the node's own TLS port on loopback, pinning the SPKI
    stored in its `tls/` directory, and asks `GET /api/health`:
    unauthenticated (the JWT key is minted per boot, so no outside
    process could hold a token), so it says only the version,
    whether the node is parked, never why, and how far a first join has
    got (`joining`: a stage and a percentage); exit 0 when the node
    answers (a 503 from the load-shed gate counts), 1 otherwise
  - a parked node answers, so it is healthy: parking is a state for a
    human, and an auto-heal tool restarting it would only lose the park's
    reason from the logs
  - also usable by a bare-binary operator's own monitoring
- **Publishing**
  - per tag: one image per target (x86_64, aarch64), one multi-arch
    manifest, pushed to the Forgejo registry as `git.bentley.sh/hopnet/hopnet`,
    tagged `v<version>` and `latest`
  - pulls are anonymous: the registry issues pull tokens without
    sign-in for a public owner, and the `HopNet` organization is public
    (checked 2026-12-20); it must stay so
  - an operator pins nothing: `latest` is safe to pull at any time
    (§Activation and the Launcher, "Updating the launcher")
- **What an operator runs**
  ```sh
  docker run -d --name hopnet --restart unless-stopped \
    -p 34632:34632 -v /volume1/hopnet:/data \
    git.bentley.sh/hopnet/hopnet:latest
  ```
  - `--restart unless-stopped` (or `always`) is the supervisor obligation;
    on DSM, Container Manager's "Enable auto-restart"
  - no socket, no capabilities, no devices, no `--init`
- **Out of the image's hands**
  - armv7 and other 32-bit NAS models: no target, no image
  - FUSE mounts (`hopnet-mount`): not in `releaseImage`; a mount client
    runs on the machines that use it, not on the storage node

## Release Pipeline Obligations

- **Prerequisite: no OpenSSL anywhere**
  - `reqwest` drops its default features (`Cargo.toml:58`): native-tls
    pulls `openssl-sys` beside rustls, and with both enabled the default
    client is native-tls
  - `hopnet-mount`'s `reqwest` (`hopnet-mount/Cargo.toml:14`) follows,
    for one TLS stack per binary
  - verified (S1): without OpenSSL, `x86_64-unknown-linux-musl` builds,
    boots, serves TLS, runs a fresh node, and fetches the live release
    feed; ring, bundled SQLite, and jemalloc (profiling, background
    threads) all cross-compile
- **The forge client takes the shared provider** (RFC-028 §Transport)
  - not reqwest's own rustls default, which is ring with classical groups
    only: `use_preconfigured_tls` with a `ClientConfig` built from the
    one provider, over webpki roots plus the host's (§Staging)
  - today native-tls is a second TLS stack RFC-028's inventory doesn't
    list; removing it serves RFC-028's "one provider, assembled in one
    place"
  - if this RFC lands first, the config comes from one function,
    `release_tls_config()`, which RFC-028 points at
    `hopnet_comms::kx::tls_provider()`; if RFC-028 lands first, it uses
    that provider directly
  - both touch the workspace `Cargo.toml` and `Cargo.lock`: whichever
    lands second rebases
- **Static builds from the flake**
  - `packages.{x86_64,aarch64}-linux.hopnet-static-{x86_64,aarch64}`:
    both targets cross-compiled from either Linux host, so one machine
    builds both and no new runner is needed
  - stripped; each checked with `--version` against the workspace
    version (the foreign architecture under qemu user emulation): the
    honest-bytes rule starts at the tag, as in RFC-026 S1
  - `scripts/build-static.sh` is the one entry point, run on a laptop
    while CI capacity is short; the Linux publisher below calls it
- **Two independent publishers per tag**
  - Linux, on a laptop while CI capacity is short:
    `scripts/publish-release-linux.sh v<version> --upload`, from a
    throwaway worktree at the tag. It builds both static binaries,
    computes `narHash` (`builtins.fetchTree` over the tagged `rev`), and
    writes and verifies the core manifest and every envelope with the
    tag's own `hopnet-release`, the producer that shares the verifier's
    types. It then attaches them through `fj`, creating the release if
    the macOS job hasn't yet. A rerun keeps an attached asset only if
    its bytes match. `releaseImage` joins it in S7
  - macOS (macbook runner): `release-macos.yml` unchanged, with the zip
    and its `.sha256` sidecar; the zip's envelope arrives with the
    signing RFC, which moves macOS onto envelopes
  - neither waits for the other; the core manifest is a function of the
    tag, so the Linux step needs nothing from the macOS job
  - envelopes are uploaded after their asset: an envelope's presence
    means its asset is complete
  - when CI capacity returns, a `release.yml` job runs the same script;
    nothing else changes
- **The release gate is unchanged, and now covers this path**
  - the cross-release orchestrator test stays REQUIRED before a tag; its
    image now boots through `hopnet launch`, so the gate crosses the
    shipped entrypoint

## Non-Goals

- **Signing releases**
  - this RFC ships the slots and the policy switch, empty and `Unsigned`;
    key custody, the signing step, and the anchor are the release-signing
    RFC's
- **Automatic rollback across a crossing**
  - a broken release reaches the park through the old bytes, and a human
    rolls back (RFC-019 S8); certificate-driven abandonment is its own
    RFC, amending RFC-019 (§Follow-ups)
- **The Docker socket, or any container recreation**
  - the node never touches its container; the image is a seed, and the
    volume holds what runs
- **Registry-driven upgrades**
  - pulling `latest` updates the launcher and the seed, never what the
    mesh runs
- **Packaging beyond the container**
  - bare binaries are specified by the contract, not shipped: no
    systemd unit, no `.deb`, no Synology `.spk`
  - an operator who meets §The Deployment Contract's supervisor
    obligations is supported
- **32-bit targets**
  - no armv7 or i686 artifacts; older ARM NAS models stay on a node
    elsewhere
- **Moving macOS onto envelopes**
  - it keeps its `.sha256` sidecar; the release-signing RFC moves it
- **Same-code rollback** (RFC-021 H5)
  - the launcher's abort accounting is what H5 reuses, but falling back
    to `profile.prev` for a hotfix stays H5's

## Implementation Slices

- [x] S1 — no OpenSSL: `reqwest` without default features in the node
      and `hopnet-mount`; `release_tls_config()` over the shared provider
      with `webpki-roots`; a CI tripwire that fails if `openssl-sys`
      reappears in `cargo tree`. Independently shippable; ships first.
      *(As built, 2026-12-20: both `reqwest`s keep `charset`, `http2` and
      `system-proxy` explicitly and enable `rustls-tls-webpki-roots` and
      `rustls-tls-native-roots`; the lockfile drops `openssl-sys`,
      `native-tls`, `hyper-tls` and their family, and no other crate
      moves. `release_tls_config()` lives in `src/upgrade/git_release.rs`,
      not `src/tls.rs` (which RFC-028 rewrites): ring chosen explicitly,
      webpki roots plus the host's through `rustls-native-certs`. The host
      roots were not in the first draft: the forge fetch failed inside a
      dev VM whose forge traffic goes through a TLS-intercepting proxy, a
      case native-tls had always covered. The tripwire is
      `scripts/check-no-openssl.sh`, a grep of `Cargo.lock` for
      `openssl-sys` and `native-tls` (every target at once; `cargo tree`
      only on failure, to name the culprit), in `check-linux.yml`.
      Verified: a static `x86_64-unknown-linux-musl` build with no
      OpenSSL in its environment fetches the live release feed
      (23 releases); the mount stack tests pass against a real node.)*
- [x] S2 — static builds: `hopnet-static-{x86_64,aarch64}` in the flake,
      stripped, `--version` checked (the foreign architecture under
      qemu), built by `scripts/build-static.sh` on any Linux host.
      *(As built, 2026-12-20: CI capacity was short, so the script runs
      on a laptop instead of `check-linux.yml` on every push; the musl
      build can rot between runs until a CI job calls the script. The
      flake's `mkStatic` cross-compiles both targets from either Linux
      host (`pkgsCross.musl64`, `pkgsCross.aarch64-multiplatform-musl`,
      both in cache.nixos.org, so no gcc bootstrap), strips with the
      target's `strip`, and sets `JEMALLOC_SYS_WITH_LG_PAGE=16` for
      aarch64. The version checks are `checks.<system>.hopnet-static-
      <arch>-version`. The script writes `dist/static/hopnet-v<version>-
      <target>` plus a `sha256sum`-format `.sha256`, informational until
      S3. The flake's leftover `pkgs.openssl` build inputs went too.
      Verified from an x86_64 host: both build cold in about 7 minutes
      (x86_64 static-pie, 46 MiB; aarch64 static, 40 MiB), both checks
      pass, and the x86_64 binary boots and serves its TLS listener.)*
- [x] S3 — the manifest and envelopes: types and the shared verifier in
      `hopnet_common::release_feed` (core, envelope, both signed
      messages, `SigPolicy::Unsigned`); the Linux publisher. Ships at
      least one release before any consumer, so the first consuming
      release finds assets on its predecessor (RFC-026 S2's zero-asset
      lesson).
      *(As built, 2026-12-20: `release_feed::manifest` holds the types,
      deterministic serialization, the signed messages, `verify_core`,
      `verify_asset_envelope`, and `AssetCheck`, which refuses the first
      streamed byte past `size` and then checks the digest (S5's download
      uses it). The `hopnet-release` bin in `hopnet-common` (`assemble`,
      `verify`) is the producer, so it can't drift from the verifier.
      `scripts/publish-release-linux.sh` replaces the planned
      `release.yml`, since CI capacity is short. The macOS zip's
      envelope moved to the signing RFC. Verified: 12 unit tests;
      `narHash` from `builtins.fetchTree` over `git+file` equals nix's
      over `git+https` for v2026.10.15; a full dry run of the script
      against a throwaway origin whose tag points at this branch (both
      binaries, manifest, envelopes, verify: 17 minutes with a cold
      deps build); a one-byte tamper is refused. `--upload` is untested
      until the first release after this lands, which is also the one
      that discharges the before-any-consumer rule.)*
- [x] S4 — nix onto the core: stage `?rev=` with the core's `narHash`;
      the upgrade VM test crosses through it.
      *(As built, 2026-12-20: the node's nix provider fetches the
      release's core manifest and envelope (64 KiB cap each), verifies
      them under `RELEASE_POLICY` (`Unsigned`), and stages
      `?ref=refs/tags/v<version>&rev=<rev>`. nix 2.35's git URLs reject
      a `narHash` query attribute, so `stage_pinned` checks `nix flake
      metadata --json`'s `locked.narHash` against the manifest before it
      builds; a mismatch is a permanent refusal. A `rev` outside the
      tag's history still fetches, so the rev alone pins the bytes. A
      release without a manifest waits. Provenance gains `rev`,
      `nar_hash`, `manifest_sha256`, `policy`, optional so records from
      earlier releases still verify. The node only: hopnet-mount stays
      on tags (§Follow-ups). Verified: unit tests (the pinned ref reaches
      nix, a foreign narHash is refused before any build, legacy records
      verify); the upgrade VM test now serves a manifest and envelope
      from its feed, and its stub nix refuses any ref not pinned to the
      manifest's rev. It passes (three nodes stage, record the rev and
      the unsigned policy, cross into epoch 2). In this dev VM the nix
      daemon lacks the `kvm` feature, so the driver ran directly.)*
- [x] S5 — the `linux-artifact` provider: staging, `report()`, retention,
      the `ActivationEnv` arm, `activation-refused`; unit-tested against
      a stub feed and stub binaries (the fake-nix pattern).
      *(As built, 2026-12-22: `src/upgrade/linux_artifact.rs`, the third
      `ActivationEnv` arm, selected by `HOPNET_UPGRADE_PROVIDER=linux-artifact`
      plus `HOPNET_LAUNCH_ROOT`; without the root it warns and stays off.
      Inert until S6/S7 set that env. The download streams through
      `AssetCheck`, so a body longer than the envelope's `size` stops
      mid-stream; a short body is transient, anything else permanent.
      `activation-refused` is read only: such a version is refused at
      stage, at flip, and never reported staged. Retention changed from
      the draft ("the newest") to every version newer than `profile`.
      Exec retries briefly on ETXTBSY: a child forked elsewhere in the
      process can hold a just-written binary's write descriptor.
      Verified: unit tests against a stub forge (axum on loopback) with
      the real producer types: stages and reports, refuses a body one
      byte long and a tampered byte, waits on a missing envelope, and the
      activation, refusal, crash-loop, and retention cases; an ignored
      test staged the real 46 MiB x86_64 binary from `dist/static` with
      envelopes from `hopnet-release assemble`, and flipped to it.)*
- [x] S6 — `hopnet launch` and `hopnet health`: seeding through
      `seed-guard`, `layout`, the lock, the `noexec` check, accounting,
      signal forwarding, `PR_SET_PDEATHSIG`; the node reads
      `HOPNET_LAUNCH_FAULT`. The accounting is a pure state machine,
      unit-tested; the process side against fake node binaries that
      exit 0, exit 75, panic, and get SIGKILLed.
      *(As built, 2026-12-22: `src/launch/` — `plan()` decides what to
      run over the filesystem only (writable root, `layout`, seeding
      through an in-process `seed_guard::decide_now`, the refusal),
      `process` runs it, `accounting` is the state machine; the layout
      itself moved to `src/upgrade/launch_layout.rs`, shared with the
      provider. Refusal applies to any profile whose `profile.prev`
      names another version (a node's flip or a seed update alike), so
      no flip bookkeeping is kept; a run with nothing to fall back to is
      never refused. The `noexec` check is empirical: the seed's copy in
      the volume must answer `--version`, which catches any reason exec
      fails. A profile that fails to spawn falls back to the seed with
      the fault. Reaping is a blocking `wait(-1)` loop, with no
      `tokio::process` in the launcher, so nothing else competes for
      SIGCHLD. The node parks on `HOPNET_LAUNCH_FAULT` before any
      boundary step (`ParkReason::LaunchFault`, `launch:` boundary
      error); its database is validated as usual and only the engine
      stays down, with no restart scheduled. `hopnet health` uses the
      new `GET /api/health` (§`hopnet health`). Verified: unit tests
      (accounting, planning, the pinned verifier, the boot park);
      `tests/cli_launch.rs` drives the real binary against fake nodes
      (exit 0, 101, SIGKILL → refused and `profile.prev` runs; 75 passes
      through uncounted; SIGTERM forwarded, 143, uncounted; a second
      launcher exits 1); a smoke run seeded a scratch volume, booted the
      real node under the launcher, `hopnet health` answered over pinned
      TLS, and an unknown `layout` parked the node with health reporting
      it parked.)*
- [x] S7 — images: `releaseImage`; `dockerImage`'s entrypoint moves to
      `hopnet launch`; the orchestrator stops restarting containers on
      exit 75 itself and uses a restart policy.
      *(As built: `mkReleaseImage` in `flake.nix` gives
      `releaseImage-x86_64` and `releaseImage-aarch64`, tagged with the
      version, plus `releaseImage-x86_64-next` from
      `hopnet-static-x86_64-next`, the static build with
      `nix/next-version.nix` patched in, which the upgrade VM test's
      `hopnet-next` shares. The healthcheck is 30 s interval, 10 s
      timeout, 120 s start period, 3 retries.
      `scripts/publish-release-linux.sh` builds both images from the tag
      and checks each wraps the very bytes of its asset; `--upload` pushes
      `v<version>-amd64` and `-arm64` with `skopeo`, then `crane` writes
      the index as `v<version>` and tags it `latest`, last, so `latest`
      only ever names a complete release. The push itself has not run
      (it needs a tag and the forge's credentials); its steps were
      checked against a local registry. Every orchestrator container gets
      `unless-stopped` and a launch root in its volume
      (`/root/.local/share/hopnet/.launch`, with `XDG_DATA_HOME` set
      explicitly so `releaseImage` resolves the same node directory).
      Rootless podman 6.2 restarts on exit 75 with no backoff and keeps a
      stop or kill through the API, but a restarted container's inspect
      shows the new run, so scenarios read the exit from the runtime's
      `die` event instead. Two scenarios opt out
      (`HOPNET_ORCH_RESTART=no`): `regenesis-nix-activation` and
      `regenesis-rollback` replace each node with different env after its
      exit 75, which a policy restart would pre-empt. Rehearsed as on a
      NAS: `podman run -d --restart unless-stopped -p 34632:34632 -v
      vol:/data` on `releaseImage-x86_64` seeded `profile` →
      `staged/v<version>`, was healthy at the first check, and a stop
      (143, recorded, not an abort) and start kept the volume's
      layout. Verified under the policy: `regenesis-restart`,
      `straggler-rejoin`, `diverged-node-rebuild`,
      `regenesis-awaiting-upgrade`, `restart-persistence`, and the
      release gate `release-crossing` (a mesh born on v2026.10.13);
      with the opt-out: `regenesis-nix-activation`,
      `regenesis-rollback`. `releaseImage-aarch64` builds, and its
      binary boots and answers `hopnet health` under qemu-user; it
      has not run on aarch64 hardware.)*
- [x] S8 — orchestrator scenarios: a crossing through `linux-artifact`
      (stage from a local feed → decide → seal → flip + exit 75 →
      restart → cross); a broken release (the staged binary panics at
      boot → 3 aborts → `activation-refused` → parked on the old bytes →
      `POST /consensus/regenesis/rollback` clears it, as
      `rollback_clears_a_parked_node_in_place` already shows at the unit
      level, `src/regenesis/boot.rs:2293`); a re-pulled newer image whose
      seed `seed-guard` holds.
      *(As built: `orchestrator/tests/launcher.rs`. The feed is static
      files from `scripts/build-orch-feed.sh`: `good/` holds the real
      `hopnet-static-x86_64-next`, `broken/` a script that answers
      `--version` and exits 101 otherwise, each assembled and verified
      with the real `hopnet-release`, laid out as Forgejo answers
      (`releases/index.html` for the list, which carries the assets as
      the provider requires, `releases/tags/v<next>`, `assets/`). A
      busybox httpd container serves it as `feed:8080` on the mesh
      network. `launcher-crossing`: every node downloads and verifies
      the next release on a manual upgrade tick, the mesh seals for it,
      all exit 75, the policy restarts them, and each runs
      `2026.12.99` in epoch 2 with no override, deciding past the seal.
      `launcher-broken-release`: exactly three `exited 101` per node, then
      the refusal; every node parks on the old version with `boundary_error`
      naming `activation-refused`; the rollback (202, exit 75) returns all
      three to epoch 1, deciding. `launcher-seed-held`: a dynamically
      linked profile seeded from `dockerImage` can't run in
      `releaseImage`, so the moved node gets a launch root of its own
      (`HOPNET_ORCH_LAUNCH_ROOT`), as an operator's volume would be:
      on `releaseImage-x86_64` it seeds and runs this version, on
      `releaseImage-x86_64-next` the launcher logs the seed held by
      seed-guard (a line added for this, useful to any operator) and the
      node keeps deciding with the mesh. `launcher-nas-join`: a fresh
      `releaseImage` container joins a running mesh from an empty
      volume, `hopnet health` answers inside it, and it crosses the
      same upgrade with the other three: S9 without the hardware. All
      four pass with a clean divergence check.)*
- [ ] S9 — real hardware: a Synology joins a mesh from `releaseImage`
      through Container Manager, and crosses one real release unattended.

## Open Questions

- **Existing container deployments**: anything running today's
  `dockerImage` keeps its data under the image's default paths, not
  `/data`; migrate by hand once, or teach the launcher to adopt it?
- **A crossed node that rolls back** (RFC-019 S8) restores epoch N but
  still runs the new bytes; the version-ahead gate may park it, and it
  then needs `profile.prev`. Not specific to this class; to settle with
  the abandonment RFC (§Follow-ups)

## Follow-ups

- **Release-signing RFC**: key custody (CI, offline, or per class), the
  signing step, `SigPolicy::Require` with the hybrid anchor (RFC-028
  `Ed25519MlDsa65V1`), macOS onto envelopes, retiring the `.sha256`
  sidecar one release after
- **Certificate-driven boundary abandonment** (amends RFC-019): a mesh
  where a quorum failed to cross comes back on epoch N without a human;
  only never-crossed nodes abandon on their own, crossed ones on a
  certificate from N past the seal; the same validator set on both sides
  is assumed, to verify
- **RFC-028's client inventory** gains the forge client (§Release
  Pipeline Obligations)
- **Same-code rollback** (RFC-021 H5) builds on the launcher's accounting
- **hopnet-mount onto the core**: the RFC-024 wrapper still stages by
  tag. Its forward walk can step through releases published before any
  core manifest existed, so moving it needs a rule for those (the tag,
  for releases older than the first with a manifest)
- **Docs**: `system-overview.md` gets a container-node line

# RFC-028: Crypto Agility — Suites, Root Generations, and Hybrid Post-Quantum Key Exchange

**Status**: Draft (2026-12-03)
**Supersedes**: RFC-006 §Post-Quantum Cryptography (`docs/specs/security.md:310-320`)
**Depends on**: RFC-014 (storage substrate), RFC-016 (projection host API),
RFC-017 (hopnet-comms), RFC-019 (regenesis), RFC-021 (staged upgrades),
RFC-022 (pinned HTTPS), RFC-023 (client compat), RFC-025 (ALPN classes)
**Amends**: RFC-014 (wrap format, `blob_access` keying, mesh key),
RFC-016 (`SessionAccess` becomes capabilities),
RFC-022 (provider and key exchange),
RFC-027 (Phase 0 transaction format; Follow-ups "User X25519 rotation"
and "Layered keys")
**Tracking**: TBD

## Motivation

- **Everything recorded today is decryptable by a future quantum adversary**
  - every key exchange is classical: pinned HTTPS uses the ring provider
    (`src/tls.rs:182`); iroh is bound without a provider, so ring as well
    (`hopnet-comms/src/iroh_impl.rs:704-710`)
  - what crosses those links: passphrases at sign-in, the device secret on
    every request (`src/devices/auth.rs:93-150`), raw blob keys
    (`x-hopnet-blob-key`, `crates/ingress-publisher/src/dispatch.rs:320`),
    and plaintext content from every thin client
  - every key wrap is X25519 ECIES (`hopnet-storage/src/crypto.rs:207`):
    `blob_access`, `mesh_key_access`, `photo_metadata_access`,
    `shared_library_keys`, drive share display names
  - wraps are consensus-replicated: every node holds every wrap, and any
    known peer can fetch any fragment by hash (`hopnet-storage/src/rpc.rs:29-43`)
  - one break of the single mesh X25519 key (`src/db/mesh.rs:1-6`) opens
    all mesh-shared content
- **The estimates are moving**
  - 2026 resource estimates for 256-bit ECDLP dropped by about an order
    of magnitude
  - data stored in HopNet is meant to outlive any reasonable horizon
- **One key, many roles**
  - the user's Ed25519 key signs transactions and is the root of the X25519,
    SIV path, and fingerprint keys (`src/auth.rs:318-389`), under
    unversioned contexts
  - the node's Ed25519 key is its iroh identity, peer allow-list entry,
    transaction signer, validator key, and attestation signer
    (`src/main.rs:454-564`)
  - no derived key can rotate without rotating its root, and rotating the
    root orphans every wrap, path, and fingerprint built on it
- **No seams to change algorithms through**
  - algorithm types cross crate boundaries: `pub use x25519_dalek`
    (`hopnet-storage/src/lib.rs:63`), `RecipientKey::dh` (`crypto.rs:161`),
    a raw `StaticSecret` in `UserSession` (`hopnet-projection/src/host.rs:24-28`)
  - photos derives X25519 from the identity key itself, bypassing
    `SessionAccess` (`src/photos/routes.rs`, 5 sites)
  - fixed widths in frozen formats: `BlobAccess` `[u8; 32]`
    (`hopnet-storage/src/types.rs:92-101`), `WireSig([u8; 64])`
    (`hopnet-consensus/src/codec.rs:68`), `blob_access` keyed by raw pubkey
  - nothing carries a suite identifier; `mesh_key.key_version` exists
    but is never read
- **No way to re-key**
  - re-encode is ciphertext-only by design (`hopnet-storage/src/engine/reencode.rs`)
  - a library key rotation is designed but not built
  - revocation is row deletion; a removed member's remembered keys stay valid
- **Transaction signatures can be replayed**
  - they cover `RpcCall { function, payload }` only
    (`hopnet-consensus/src/types.rs:331-339`); the nonce sits outside
  - any reader of the ledger can resubmit a past transaction under a fresh
    nonce, in this mesh or another
- **Upstream has moved**
  - X25519MLKEM768 is standardised (RFC 10024)
  - iroh 1.7 prefers it by default, on ring or aws-lc-rs; endpoint
    identity stays Ed25519 with no timeline
  - rustls deprecates its ring default provider for lacking it
  - Apple clients from macOS and iOS 26 offer the hybrid group by default
  - HopNet, on a 0.98 iroh fork and rustls' ring defaults, cannot
    negotiate it on either surface today

## Threat Model

- **Adversary A: record now, break later**
  - passively records any link: LAN, WAN, iroh relays
  - holds everything a mesh member holds: replicated state, fragments,
    snapshots, backups, a decommissioned disk
    - includes an untrusted node in the RFC-027 sense
  - gains a cryptographically relevant quantum computer (CRQC) at some
    unknown later date
- **Once A has a CRQC, it must not be able to**
  - decrypt any transport session recorded after Phase 0
  - open any wrap written to a hybrid key (from the bridge release on)
  - open the content of a blob re-keyed after activation, from fragments
    or wraps obtained after that re-key
  - recover a root of a later generation from anything of an earlier one
- **Adversary B: a cryptanalytic break of one primitive**
  - a classical attack on ML-KEM, ML-DSA, or X25519 / Ed25519
  - hybrid constructions hold while either half holds (I4)
- **Adversary C: a live CRQC** (active MITM, signature forgery)
  - not defended against by this RFC
  - it only makes sure C's arrival finds an authenticated migration
    path: suite-tagged identities, PQ key commitments signed today
- **Accepted, explicitly**
  - data and wraps harvested before activation stay exposed; re-keying
    bounds future exposure, it does not repair the past
  - classical-only users stay exposed until they sign in with their
    passphrase over a hybrid channel; from the cut nothing new is sealed
    to them, and from the removal release they lose access to what was
    (§Suite Floor)
  - Ed25519 identities (iroh endpoints, validators, users) stay forgeable
    by C
  - the node serving a session sees everything it serves (RFC-027 owns that)
  - 256-bit symmetric keys and BLAKE3 are taken as quantum-safe
    (Grover only halves their security level)

## Non-Goals

- **Client custody**
  - the node keeps unwrapping, decrypting, and signing for sessions
  - RFC-027 owns moving that to clients; the custody trait here
    (§The hopnet-crypto Crate) is shaped so it can, without rework
- **Activating post-quantum signatures or identities**
  - transaction signatures, votes, certificates, attestations, and iroh
    endpoint ids stay Ed25519
  - this RFC designs their format and selection, and ships commitments
    only (§Node Identity, §Root Generations)
- **Post-quantum peer authentication**
  - no channel binding over iroh, no hybrid TLS certificates
  - the pinned HTTPS certificate stays ECDSA P-256; its pin stays the
    pairing identity
- **Hash agility**
  - BLAKE3 stays the content address, chain id, snapshot hash, and KDF
- **Changing the fragment cipher**
  - ChaCha20-Poly1305 STREAM and its golden vectors stay as they are
  - a future change rides a new blob format, not this RFC
- **Repairing harvested data**
  - no mass re-encryption at activation; re-key lanes run lazily or on
    demand (§Re-Key)
- **Bundling TLS stacks into clients**
  - Android, Apple, and webview clients get the hybrid group when their
    OS offers it
- **Block retention and certificate checkpointing**
  - belongs to regenesis work; it gates Phase 7 and a future signature
    activation (§Follow-ups)
- **Gaps found by the inventory but unrelated to agility**
  - release signing, Keychain accessibility, per-scope transport
    authorization, the 4-byte mesh code, session sweeping
  - listed in §Follow-ups, tracked separately

## Invariants

Every mechanism below preserves these; each section names the ones it
leans on.

- **I1: No algorithm type crosses a crate boundary**
  - outside `hopnet-crypto`, keys, wraps, and signatures are opaque,
    suite-tagged types (`PublicKeyBundle`, `Grant`, `Sig`, `KeyId`)
  - no `pub use` of a primitive crate; no `[u8; 32]` standing for a key
- **I2: Everything persisted or sent names its suite**
  - every key, wrap, signature, and commitment carries a `Suite`
  - no format infers its algorithm from a length, a column, or a context
- **I3: Secrets are reached only through custody**
  - host and projection code call operations on a custody handle:
    `open`, `rewrap`, `sign`, `path_cipher`, `fingerprint`
  - no root or derived private key leaves `hopnet-crypto` except into a
    custody implementation
  - under RFC-027 the same operations run on the client
- **I4: Hybrid is never weaker than classical**
  - a hybrid KEM binds both shared secrets, both ciphertexts, and both
    public keys into its output (X-Wing style); it holds while either
    half holds
  - a hybrid signature, once activated, verifies only if both halves do
- **I5: Roots are per generation and independent**
  - generation 0 is the existing Ed25519 key; every later generation is
    fresh randomness, never derived from an earlier one
  - a generation is only as fresh as the secrets that unwrap it
    - every generation ≥ 1 comes with a new passphrase, and its devices
      receive new secrets; none of them ever crosses a classical channel
    - no wrap of a newer root is reachable from an older generation's
      secrets; a device that missed a generation re-pairs
  - secrets that index data (path key, fingerprint keys) are carried
    forward by wrap on routine rotation, and re-minted on compromise
    rotation
- **I6: Recipients are addressed by `KeyId`, never by raw public key**
  - a subject can hold keys of several suites and generations side by side
- **I7: Suite policy changes only at an epoch crossing**
  - which suites may be written and which may be read is compiled into
    each release, and consensus locks the release (RFC-019, RFC-025);
    never one node's config
- **I8: A suite stops being written before it stops being read**
  - at least one release separates the two (§Suite Floor)
- **I9: A key is never granted under a weaker suite than it protects**
  - a group key (mesh, library) is minted under the weakest suite among
    those it is granted to; it turns hybrid with the last of them
  - a hybrid one is never granted to a classical-only recipient: a library
    that has gone hybrid invites them only once they have migrated

## The hopnet-crypto Crate

Leans on I1, I2, I3, I4.

- **Placement**
  - new workspace member; the only crate that depends on primitive crates
  - one workspace: the ingress crates (`crates/ingress-*`) rejoined the
    root in Phase 1a, so there is one lockfile and CI's `--workspace`
    clippy and tests cover them
  - TLS stays out of the crate (§Transport)
- **Suites**
  - one `u16` registry, so a code never means two things: `X25519V1 = 0`,
    `Ed25519V1 = 1`, `XWing768V1 = 2`, `Ed25519MlDsa65V1 = 3`
  - `KemSuite`: `X25519V1` (today's ECIES wrap, byte-identical),
    `XWing768V1` (X25519 + ML-KEM-768)
  - `SigSuite`: `Ed25519V1`; `Ed25519MlDsa65V1` reserved, not activated
  - registered but unsupported codes decode to `UnsupportedSuite`, unknown
    ones to `UnknownSuite`; `XWing768V1` is supported since Phase 4
  - encoded as a `u16` on every persisted or sent value (I2)
- **Canonical encodings** (golden-tested from Phase 1a, persisted from
  Phase 2)
  - `PublicKeyBundle`: `suite (u16 BE) ‖ bytes`
  - `Grant`: `suite ‖ KeyId ‖ encapsulation ‖ ciphertext` (114 bytes on
    suite 0)
  - `Sig`: `suite ‖ bytes`
  - decoders reject any length their suite does not define; legacy bridges
    (`Grant::from_x25519_v1`, `PublicKeyBundle::x25519_v1`,
    `Sig::ed25519_v1`, and back) convert today's fields at the edges
- **Types** (opaque outside the crate, I1)
  - `PublicKeyBundle { suite, bytes }`, with its `KeyId`
  - `KeyId`: 32 bytes, BLAKE3 `derive_key("hopnet-crypto key_id v1")`
    over suite and public key
  - `Grant`: a 32-byte key wrapped to one `KeyId` under a `WrapDomain`
    and a 16-byte id binding; suite, encapsulation, ciphertext
  - `Sig { suite, bytes }`; `SymKey` for DEKs and other symmetric keys
  - `WrapDomain` moves here; photos' duplicated constants collapse into it
  - secret types zeroize on drop
- **Operations without custody**
  - `seal(domain, id, key, &PublicKeyBundle) -> Grant`
  - `verify(&PublicKeyBundle, bytes, &Sig)`: strict Ed25519 verification,
    what transactions use today; consensus votes keep their own lax
    `verify` until Phase 2 (`ed25519-dalek` exemption, §Projection Seam)
- **The `Custody` trait** (I3)
  - `key_ids()`, `open(&Grant, domain, id) -> SymKey`,
    `rewrap(&Grant, domain, id, to) -> Grant`, `sign(bytes) -> Sig`,
    `path_cipher() -> PathCipher`, `fingerprint(scope) -> FingerprintKey`
  - `open_display_name_v0`: drive's display-name ECIES cannot be a
    `Grant` (no id binding, ciphertext of any length); frozen here byte
    for byte; nothing seals it since Phase 2, but it opens names sealed
    before, until Phase 7
  - implementations: `UserCustody` (today: the node's session; generation
    0, unlocked from the passphrase wrap, a device wrap, or the keychain),
    `GroupCustody` (the mesh key, and from Phase 3 a library's keypair),
    `KeyRing` (a user's custody plus the group keys granted to them);
    RFC-027 adds a client-side one
  - `PathCipher` and `FingerprintKey` are opaque handles: encrypt a
    segment, decrypt it, hash an id; never the key bytes
- **Suite 0 is today's data**
  - every existing row decodes as a `Grant { suite: X25519V1 }` or a
    `Sig { suite: Ed25519V1 }` without being rewritten
  - adopting the crate changes no byte on disk or on the wire
- **Backends**
  - suite 0 needs only `x25519-dalek`, `ed25519-dalek`,
    `chacha20poly1305`, `aes-siv`, `blake3` and `argon2`; libcrux joined
    the crate with `XWing768V1` in Phase 4
  - ML-KEM and ML-DSA: libcrux (formally verified, minimal dependencies)
  - X-Wing: composed from libcrux ML-KEM-768 and x25519-dalek per the CFRG
    draft (SHA3-256 combiner). `libcrux-kem`'s own is labelled draft 06 and
    brings P-256 along
  - RustCrypto `ml-kem` is already in the tree through iroh's default
    features (TLS key exchange); `hopnet-crypto` uses its `x-wing` for
    differential tests only
  - libcrux stays the backend for wraps: they protect long-lived data at
    rest, where formal verification matters most
- **Testing**
  - NIST ACVP vectors (ML-KEM, ML-DSA), X-Wing draft vectors, Wycheproof
    (X25519, Ed25519, ChaCha20-Poly1305, AES-SIV); strict Ed25519 rejects
    small-order keys and accepts Wycheproof's "acceptable" mixed-order
    cases, and the tests pin that
  - suite 0 cross tests: the old code's wraps open through `Custody` and
    the old unwraps open `seal`'s grants, in each owning crate, until
    Phase 1b deletes the old side
  - golden encodings for every persisted type; KATs with a seeded RNG for
    randomized wraps
  - property tests for I4: tampering with either half of a hybrid fails
  - fuzzing of every decoder (`Grant`, `PublicKeyBundle`, `Sig`)

## Root Generations

Leans on I3, I5, I6, I7.

- **State**
  - `user_roots(user_id, generation, passphrase_wrap, carried,
    previous_root, created_height)`, from generation 1 on: the root under
    its passphrase (Argon2id parameters travel with the wrap), and under the
    root the carried secrets and the root before it. A superseded
    generation's `passphrase_wrap` is NULL
  - `device_tokens.wrapped_user_key`: the root of `root_generation` under the
    device's secret
  - `user_keys(user_id, generation, purpose, key_id, public_key,
    revoked_height)`: `purpose` is `kem` or `sig`; a retired key keeps its
    row, with the height
- **Generation 0 is read in place**
  - `users.encrypted_privkey` and `key_salt` stay its passphrase wrap;
    `user_keys` holds its public keys, written by the migration
  - its keys keep today's derivations and contexts
- **Generation N ≥ 1**
  - root: 32 random bytes
  - derived, under `hopnet-crypto` contexts: an Ed25519 keypair and an X-Wing
    one. Generations made before Phase 4 have an X25519 one instead;
    `user_keys` says which
  - carried forward, not derived: the path key and the fingerprint keys,
    wrapped under the root (I5)
    - generation 1 carries generation 0's derived values
  - the previous root, wrapped under the new one, opens what is not
    re-wrapped yet; it is deleted when that generation retires
- **Channel requirement**
  - creating a generation happens only over a hybrid or loopback connection
  - the node checks the negotiated key exchange group of the session's
    connection; on a classical channel the operation is refused, with a
    message saying why
  - no fallback: a client that cannot negotiate the hybrid group needs
    a newer OS
- **Creation (routine rotation)**
  - on request, by a user who gives their current passphrase: a session does
    not record how it was opened. From Phase 4 also prompted at the first
    sign-in after the release that makes `XWing768V1` writable (§Suite Floor)
  - the node mints the root and a new passphrase, held in memory for ten
    minutes; the user re-enters it; only then is `create_root_generation`
    submitted, signed by generation N-1
  - the new root is wrapped under the new passphrase's KEK only;
    generation N-1's passphrase wrap is deleted with it
  - older sessions, tokens and device secrets are refused on every node from
    then on. The Mac app registers its own again; every other device is
    paired again, and the device list says which. A device secret is not
    re-issued over the old one: whoever holds a leaked secret would be
    handed the new root
  - device-only users do not migrate until they give their passphrase; until
    then they count as classical (§Suite Floor)
- **New users start hybrid**
  - generations 0 and 1 are created together, from one passphrase; nothing
    was ever sealed to generation 0, so its keys end in the same
    transaction. The same for the founder, at genesis
  - the passphrase is handed out over a hybrid or loopback connection only
- **After creation**
  - senders seal to the highest generation's `kem` key with a writable suite
  - the wrap lane re-wraps the user's existing grants to the new `KeyId`
    (§Re-Key); generation N-1 grants are deleted once re-wrapped
  - generation N-1 is retired once nothing references its keys. Until then
    its signing key stays valid, for transactions already on their way
- **No new passphrase for an old root**
  - a passphrase change is always a new generation: a second path would
    protect less, since a copied old wrap would still open the current root
- **Compromise rotation**
  - a new generation with every device revoked, the old signing key refused
    at once, and the path key re-minted
  - triggers the path rewrite, blob re-keys, and new keys for the user's
    libraries and the mesh (§Re-Key)
  - the fingerprint keys are carried even here: a photo's cloud id is not
    stored on the mesh, so nothing could be re-hashed. What they reveal is
    whether a known cloud id is in the library
- **Commitments** (Phase 4b)
  - `commit_pq_keys { subject, generation, commitment }`, where `subject` is
    `User` or `Node`; whose id is the verified signer's, never the payload's
  - `commitment`: signature suite ‖ KEM suite ‖ hash, the hash being BLAKE3
    `derive_key("hopnet-crypto key_commitment v1")` over the canonical bundles
    of the subject's `Ed25519MlDsa65V1` key (Ed25519, then ML-DSA-65) and its
    `XWing768V1` key
  - users: the ML-DSA key derives from the root, so no new passphrase. From
    generation 1 on, and only where the KEM key is hybrid: a generation 0
    commitment would be reachable through a harvested passphrase
  - nodes: the ML-DSA and X-Wing keys derive from the seed of the node key,
    which never leaves its machine. Breaking Ed25519 gives the scalar a key
    signs with, not the seed it was hashed from
  - signed with the key of the very generation it is for, which must be the
    newest: an older key signs other transactions until it retires, but its
    root may have leaked
  - one per subject and generation (`key_commitments`), with the height it was
    decided at, and never changed. Nobody can check what it stands for before
    the keys are shown; a wrong one costs its own subject only
  - brought without anyone asking: a user's by their re-key worker, a node's at
    boot and by its upgrade tick. `GET /api/debug/suites` lists who is missing
  - **how an activation may use them**: a commitment proves something only if
    Ed25519 could not be forged yet when it was decided, and the same goes for
    the generation it belongs to. An activation picks a height and trusts those
    up to it; a later one also needs a signature by the ML-DSA key the subject
    had committed to before

## Transport

Leans on I7. Defends against adversary A on every link.

- **Pinned HTTPS** (`src/tls.rs`, `server_config`)
  - provider: ring with X25519MLKEM768 first (`noq`'s group: ring's X25519
    with RustCrypto's ML-KEM-768), classical groups after; iroh 1.7's
    `iroh::tls::default_provider()`, served through
    `hopnet_comms::kx::tls_provider()`
  - the certificate stays ECDSA P-256; the SPKI pin does not change and
    no client re-pairs
- **iroh** (`hopnet-comms/src/iroh_impl.rs`, `bind_with_identity`)
  - the `auth-before-register` fork, rebased from 0.98 onto iroh 1.7
    (`auth-before-register-v1.7`: one commit, the `before_registration`
    hook, which upstream still lacks); 1.7 prefers X25519MLKEM768
  - the provider passed explicitly through
    `Endpoint::builder().crypto_provider`
  - relays forward end-to-end QUIC; the hybrid handshake runs through
    them unchanged (about 1 KB more per direction)
  - 0.98 and 1.7 interoperate, measured both directions, direct and
    through a 0.98 or a 1.7 relay; a 0.98 peer negotiates a classical
    group (secp384r1)
- **Node to node: required one release after the bump** (Phase 0b, done)
  - a straggler on the previous build dials in on the compat ALPN family
    (RFC-025) across the crossing, and the previous build has no hybrid
    group: a hybrid-only provider in the release that introduces hybrid
    would cut it off
  - from the next release, every peer that can complete a handshake runs
    a build with hybrid; the iroh provider's key exchange groups then
    contain only X25519MLKEM768, a configuration iroh documents on
    `Builder::crypto_provider`, and a classical handshake cannot complete
    (`hopnet_comms::kx::node_provider`)
  - a node from before the bump, 2026.12.2 or older, therefore looks
    unreachable, instead of being reported as out of date
  - that provider binds every TLS connection of the endpoint: relays and
    pkarr DNS-over-HTTPS too; self-hosted relays must run iroh 1.7 or
    later. iroh's public relays and `dns.iroh.link` accept hybrid-only
    handshakes (checked 2026-12-28)
- **Clients: preferred during the bridge, required at the cut**
  - release N serves classical client connections, and refuses the
    sensitive operations on them (§Root Generations)
  - from release N+1, classical client connections are refused outright;
    loopback is unaffected
  - Android depends on the platform's Conscrypt; Apple clients and
    webviews need macOS / iOS 26; no TLS stack is bundled (§Non-Goals)
- **Every TLS client we build**
  - the orchestrator's pinning test and any node-side rustls client use
    the same provider
  - `crates/ingress-publisher` talks to loopback only, with no key
    exchange to protect; it takes the provider when `crates/` rejoins
    the workspace (iroh 1.7 dropped the pin that split it off)
- **One provider, assembled in one place**
  - no node code calls the deprecated `ring::default_provider()` or relies
    on a process-default provider (the orchestrator's test clients do)
  - switching to aws-lc-rs (for ML-DSA pins, or if ring loses
    maintenance) is a change in that one place
- **Observability** (`GET /api/debug/tls`, owner only)
  - handshake counts per negotiated group: node↔node by direction, and
    pinned HTTPS
  - the last group each paired device connected with, classical first:
    the operator sees who would break at the cut
  - in memory, since boot
- **Build**
  - no new toolchain: ring's C compiler is already in every build;
    aws-lc-rs is not linked
- **Tests**
  - unit: the provider leads with X25519MLKEM768 and keeps X25519; two
    nodes negotiate X25519MLKEM768; pinned HTTPS serves a hybrid and a
    classical-only client and records each
  - orchestrator (`tls-pinned-https`): X25519MLKEM768 on node↔node and
    on pinned HTTPS, a classical-only device still served and listed;
    `release-crossing` crosses 0.98 nodes into 1.7
  - at the cut: a classical-only client is refused

## Wraps and Recipients

Leans on I1, I2, I4, I6.

- **Grant format**
  - `suite (u16) | recipient KeyId (32) | encapsulation | ciphertext (48)`
  - `X25519V1`: encapsulation is the 32-byte ephemeral key; nonce and KDF
    unchanged, byte-identical to today's wrap
  - `XWing768V1`: encapsulation is 1,120 bytes; the X-Wing shared secret
    feeds the same BLAKE3 `WrapDomain` KDF; the nonce binds id,
    recipient `KeyId`, and encapsulation
  - size: about 112 bytes today, about 1.2 KB hybrid
- **Every wrap table is keyed by `KeyId`**
  - `blob_access`, `group_key_access`, `photo_metadata_access`,
    `shared_library_keys`, `shared_library_invites`,
    `incoming_shares.file_access`
  - `photo_metadata_access` and `shared_library_keys` move from `user_id`
    to `KeyId`: a user can hold grants under several generations. An
    invite stays one row per invitee, its grant replaced in place
  - existing rows get their `KeyId` from `(X25519V1, recipient_pubkey)`
    at a snapshot import; each table's `format_version` bumps with a
    frozen predecessor spec and a `resolve_import_plan` arm
- **Mesh key generations**
  - the mesh key is a group key like a library's (`group_keys`,
    `group_key_access`, in storage); today's key is its generation 0
  - once every user is hybrid, a worker mints an X-Wing mesh keypair granted
    to all of them (`mesh_rotate_key`, the first one wins), and re-wraps mesh
    grants to it
- **Library group recipient** (takes over RFC-027's "Layered keys" follow-up)
  - each shared library has, per generation, a keypair whose private key is
    granted to each member's `KeyId`. Its suite is the weakest among theirs
    (I9), which validators check; a member's worker replaces a classical one
    once everybody is hybrid
  - photo metadata keys and blob keys are sealed to the library's `KeyId`:
    one grant each, whatever the member count
  - fan-out goes from `M·(P(1+B)+1)` to `P(1+B) + M`
  - a joining member costs one grant per generation, written with the
    invite, so that accepting stays instant; the trash comes with it
  - a library from before group keys gets generation 0 from the first
    member's worker; each member then gives up only their own grants, after
    checking that the library's opens to the same key
    (`library_access_grant`)
  - the library's symmetric secrets (name key, fingerprint key) are
    carried forward under each generation, never re-derived (I5); the
    current library key is their generation 0
  - personal libraries keep grants to the user's own `KeyId`
- **Removing a member rotates the library**
  - a removed member keeps the private key of every generation they held
  - so removal mints a new generation, granted to the remaining members and
    invitees; new grants go to it, existing ones are re-wrapped lazily
    (§Re-Key)
  - whoever removes someone brings the new key in the same transaction. One
    who leaves must not know it: the old key retires, and the next
    remaining member's worker mints (`library_rotate_key`, first wins). A
    declined or withdrawn invite is a removal too
  - until then new photos are sealed to the remaining members one by one;
    a publish that crossed the rotation is accepted under the old key and
    moved on
  - blobs the removed member could already open stay openable from
    their fragments unless re-keyed: same as today's accepted v1
- **Drive shares**
  - per-file grants to each recipient's `KeyId`; fan-out is the share
    count, kept as is
  - display names: a `SymKey` sealed under a drive `WrapDomain`, the name
    encrypted with it; the hand-rolled ECIES (`hopnet-drive/src/http/shares.rs:53`)
    goes away
- **Through the substrate only** [x]
  - no projection writes or deletes `blob_access` rows itself
- **Cost, measured on a live node**
  - 100,451 `blob_access` rows: 13 MB today, about 120 MB hybrid

## The Projection Seam

Leans on I1, I3. Amends RFC-016.

Status: every item below is done [x]: in Phase 1b, or in Phase 2 where
marked (the format boundary).

- **`SessionAccess` hands out custody, not keys**
  - `UserSession { custody: Arc<dyn Custody>, paths: PathCipher }`
    (`hopnet-projection/src/host.rs:25`) replaces `siv_key`, `siv_nonce`
    and `x25519_privkey`; `src/capabilities.rs:28` hands out the
    session's own custody, nothing re-derived per request
  - `BlobStreamer::stream` and `put_own_upload` (`host.rs:123,189`) take
    a `SymKey`, not a `chacha20poly1305::Key`
- **Photos**
  - `hopnet-photos-core/src/crypto.rs`: wrap, unwrap, and rewrap are
    thin domain-named wrappers over `seal` and `Custody`; since Phase 2
    rows store `Grant`s, keyed by `KeyId` (photos step 2)
  - metadata and library names use `SymKey::encrypt`/`decrypt`
    (byte-identical to the old `encrypt_metadata`)
  - `SidecarDb` holds an `Arc<dyn Custody>`; the convergence worker
    shares it (no copied secret)
  - thin-client DTOs (`dispatch.rs`): `LibraryMembership` carries the
    `PublicKeyBundle`s to seal to (a library's group key, or its members'
    while it has none) and `EncryptedPhotoState` a `Grant`, as
    hex of their canonical bytes; a JSON change, so the RFC-023 client
    floor rises with it
  - a handler checks that each metadata grant and library key is
    addressed to the key of the user it names, and that blob grants go
    only to the metadata's recipients
  - `src/photos/routes.rs` no longer derives X25519 from the identity
    key; fingerprints come from `Custody::fingerprint` or
    `FingerprintKey::for_library`
- **Drive**
  - the path functions (`paths.rs`, `db/files.rs`, `db/mount.rs`,
    `db/fileprovider.rs`, `db/documentprovider.rs`, `http/mount/mod.rs`)
    take `&PathCipher`
  - `RecipientUser.x25519_pubkey` (`db/users.rs`) is a `PublicKeyBundle`
  - share display names, Phase 2: a fresh `SymKey` seals the name and is
    granted to the recipient (`display_name.rs`); shares pending from
    before stay readable through `Custody::open_display_name_v0`
- **Host**
  - `src/auth.rs`'s `derive_*`, wrap and unwrap functions are gone:
    sessions hold a `UserCustody` built from the passphrase, a device
    wrap or the macOS keychain
  - user transaction signatures go through `Custody::sign`
    (`RpcCall::sign_as_user`, one chokepoint in
    `consensus/dispatch.rs::create_signed_user_transaction`)
  - mesh-key grants: genesis mints with `GroupCustody::generate`,
    new members get `Custody::rewrap` of the creator's grant
  - `XPubKey` is a `[u8; 32]` newtype (same bincode and JSON,
    golden-pinned)
  - `decrypt_wrapped_file_key` is gone
- **Storage substrate**
  - `pub use x25519_dalek`, `RecipientKey`, `StaticRecipient`, the
    storage `WrapDomain`, the chunk cipher and mesh wrap functions are
    gone; since Phase 2 `BlobAccess` and `GroupGrant` hold a `Grant`,
    their tables are keyed by `KeyId` (storage step 8), and a blob insert
    carrying another blob's rows is refused
  - the dead `wrap_file_key_legacy` is deleted
- **Envelopes**
  - photos (`metadata_access`, `LibraryKeyWrap`,
    `CreateSharedLibraryPayload`, the grant payloads) and drive
    (`ShareFilePayload`, `IncomingShareUpdate`) store `Grant`s
  - lands under the RFC-025 regime: at a regenesis boundary, golden
    tests updated against a frozen predecessor; done in Phase 2
- **Migrated on suite 0 first**
  - every call site moves while only `X25519V1` and `Ed25519V1` exist
  - in Phase 1 the new types lived in memory only: built from the old
    `(ephemeral, 48-byte wrap)` pairs and 32-byte keys at the edges, never
    persisted or sent; Phase 2 added their persisted forms (canonical
    bytes in SQL and bincode, hex in JSON)
  - nothing on disk or on the wire changed in Phase 1; the DTO and
    envelope items above are Phase 2's format boundary; the seam is
    proven before a second suite is introduced
- **Tripwire** (on since Phase 1b)
  - `deny.toml`: cargo-deny `bans` with `wrappers`, so `x25519-dalek`,
    `chacha20poly1305`, `aes-siv` and `argon2` may only be direct
    dependencies of `hopnet-crypto`; CI runs `cargo deny check bans`
    (`.forgejo/workflows/check-linux.yml`)
  - `blake3` stays a direct dependency where it hashes content; its keyed
    and key-derivation modes (`keyed_hash`, `Hasher::new_keyed`,
    `derive_key`, `Hasher::new_derive_key`) are banned outside the crate
    through clippy `disallowed-methods` (`clippy.toml`); `hopnet-crypto`
    allows them at crate level
  - one `#[expect]`: `hopnet-storage/src/sweep.rs::refresh_jitter`, a
    public jitter seed that uses `derive_key` only for domain separation
  - exemption: `ed25519-dalek` in `hopnet-consensus` and the root crate
    (node identity, votes, `WireSig`) until Phase 2, and in `iroh` and
    `iroh-base` (endpoint identity)
  - out of scope: TLS (rustls, §Transport) and `jsonwebtoken`

## Transaction Format v2

Leans on I2, I7. Takes over RFC-027 Phase 0's signature item.

Status: done [x] (`hopnet-consensus/src/transaction.rs`).

- **Before**
  - submitter and user both signed `bincode(RpcCall { function, payload })`
  - the nonce, the chain, and the signer's identity were outside the
    signed bytes: a transaction replayed under a fresh nonce, in any
    epoch, in any mesh
- **Authority bytes**, signed by the authority (the user today)
  - `"hopnet/tx/authority/v2\0" | chain_id | nonce | authority | KeyId |
    function | payload`
  - `authority`: RFC-027's rename of `user`; `Authority::User(user_id)`
    today, `Authority::Device` added by RFC-027
  - computable entirely by whoever holds the key (RFC-027 I2)
- **Submitter bytes**, signed by the node that relays it
  - `"hopnet/tx/submitter/v2\0" | chain_id | node_id | KeyId |
    blake3(authority bytes) | authority signature`
  - the submitter attests what it relayed; it cannot alter it
  - node-only transactions (attestations, membership) have no authority
    part; the submitter signs the authority layout with `authority: none`
- **Signatures** are `Sig { suite, bytes }` (I2); only `Ed25519V1` is
  accepted (§Node Identity)
- **Nonce**
  - UUIDv7, minted by whoever signs the authority bytes
  - `MAX_TRANSACTION_AGE` and `committed_tx_nonces` unchanged; a replay
    under a fresh nonce no longer verifies
- **Epoch binding**
  - `chain_id` rebinds at every regenesis, so a transaction signed in
    epoch E is invalid in E+1
  - a node's own pool does not cross the boundary: it is in memory, the
    boundary restarts the process, and the moratorium and sealed phases
    already answer with retryable errors
  - a node still on epoch E can forward to one already in E+1. The receiver
    checks both signatures before pooling and answers with a retry; the
    proposer runs the validators' signature check too, since one
    transaction they refuse voids its whole block
  - a process reads its chain id once: an epoch lasts at least as long
  - the epoch-1 genesis transaction signs with a zero chain id: its block
    defines the real one
- **Encoding**
  - one type holds both formats and re-encodes each to its own bytes; v2
    starts with `0x00` then a `u16` format, and v1 with the function
    name's length, which is never zero
- **Rollout**
  - a block format change: lands at a regenesis boundary, with frozen v1
    goldens
  - v1 is refused in live blocks and in forwards; it is still read, and
    verified when syncing or checking lineage
  - an epoch genesis block's synthetic transaction stays the unsigned v1
    shape, so every release derives the same chain id
- **Legacy HTTP RPC signature retired** in Phase 0a
  - `X-Node-Signature` had no sender left in the tree, but still
    authenticated as an alternative to JWT; the route keeps JWT only
- **Consensus sign bytes unchanged**
  - votes and proposals are already domain-tagged and chain-bound
    (`hopnet-consensus/src/signing.rs:23`)

## Node Identity

Leans on I1, I2, I6. Builds the seam; activates nothing.

Status: done [x]; commitments followed in Phase 4b [x].

- **Before**
  - one Ed25519 key: iroh endpoint, peer allow-list, transaction signer,
    validator, version attestation
  - `nodes.pubkey` held it as a bincode `PubKey`; inbound peers were
    matched by re-encoding the iroh `EndpointId` as one
  - about 15 sites built dial targets from `nodes.pubkey` directly
- **Node key bundle**
  - `node_keys(node_id, generation, purpose, key_id, public_key)`;
    `purpose` is `sig` or `transport`
  - no `suite` column: `public_key` is the canonical bundle, which starts
    with its suite
  - generation 0: the existing Ed25519 key, under both purposes.
    `nodes.pubkey` stays as the registration key, like `users.pubkey`
  - a database sealed by an earlier release has no `node_keys` while its
    boundary is crossed, or while a node is parked at it; lookups fall
    back to `nodes.pubkey` there
  - `Node`, `JoinInfo` and `POST /api/nodes` carry bundles; an operator
    sees a node key as 68 hex digits (`0001`, then the Ed25519 key)
- **The `seated` list of the epoch genesis record**
  - format 1 holds bare Ed25519 keys, format 2 bundles; both are read
  - format 1 is written while every seated key is Ed25519, format 2 as
    soon as one is not. The release that crosses a boundary writes its
    record, and a straggler of the release before reads it to learn what
    to install; the chain id hashes the record, so it cannot be
    re-encoded for that reader
- **One accessor for the transport identity**
  - `transport_endpoint_id(node)` (`src/db/nodes.rs`) resolves the iroh
    `EndpointId`; today it is the `sig` key itself
  - every dial target comes from it, or from `dial_targets` and
    `other_nodes` built on it; a joiner, which has no tables yet, gets
    transport keys in `JoinInfo`
  - inbound attribution (`node_by_endpoint`) looks up the `transport`
    key, never re-encodes it
  - if iroh ever accepts non-Ed25519 endpoints, or the two purposes
    split, only the accessor and `node_keys` change
- **Consensus signatures: tagged now, activated later**
  - `WireSig` (`hopnet-consensus/src/codec.rs`) is written as a canonical
    `Sig`; only `Ed25519V1` is accepted
  - untagged signatures are still read, for the previous epoch's lineage,
    until compaction drops them
  - activating a second `SigSuite` later adds a variant, not a format
  - precondition for that activation: certificate checkpointing
    (§Follow-ups), or certificates grow 12-23% of block storage
- **Compat generation 2**
  - lineage records embed blocks and certificates, so the new formats
    mint generation 2 and retire generation 0 (RFC-025)
  - over generation 1, a lineage chain with a record that release cannot
    decode is refused with the version to install. A node away for one
    crossing never meets this; one away for two does
- **Commitments**: Phase 4b (§Root Generations)

## Re-Key

Leans on I3, I5, I6, I8.

- **Every lane is a custody operation**
  - it runs where custody lives: the node's session today, the client
    under RFC-027
  - convergence-style: each pass diffs desired against actual state,
    submits idempotent batches (first wins), and resumes after a crash
    by diffing again; no persisted cursor
  - the blob lane is the exception: what a compromise must re-encrypt is
    not visible in the state afterwards, so its queue is persisted
  - one worker per signed-in user (`src/rekey/`), started and ended with
    their session; photos' access convergence is one of its lanes
- **Wrap lane: same key, new recipient**
  - `open` the old grant, `seal` to the new `KeyId`, submit
    `grant_rewrap`; the old row is deleted in the same transaction
  - every place that stores grants registers a `GrantHolder`
    (`hopnet-projection/src/rekey.rs`), which lists, replaces and counts
    its rows; the boot tripwire refuses to start without one, since a
    key retires once nothing is counted under it
  - each row names the grant it was made from, so a row whose content
    changed meanwhile is left alone
  - validators check who may move what where, not that the new grant
    holds the same key: no one but the holder can
  - triggered by a new user, mesh, or library generation, and by a
    suite becoming writable
  - metadata only; bounds what a future harvester finds in live state
- **Blob lane: new DEK**
  - reads and decrypts the blob (a full read, so the integrity hash
    is verified), puts it under a new DEK and a new `blob_id`, and seals
    grants to every current recipient
  - one transaction inserts the new blob and repoints every projection
    reference; the sweep reclaims the old one
  - repointing is projection-owned: RFC-016 gains a `rekey_repoint`
    hook (drive inodes, photo resources)
  - on demand only: compromise rotation, an explicit user request, or
    a library's opt-in policy after a removal (off by default); never
    at activation (§Non-Goals)
  - paced by the existing pull limits and free-space floors
- **Root lane**
  - routine rotation: the wrap lane over every grant to the user's
    previous `KeyId`, including their library and mesh grants
  - compromise rotation: the same, plus the path rewrite, the
    blob lane over the user's own blobs, and new library and mesh keys
- **Path rewrite** (compromise only, I5)
  - `inodes.path_next` filled in batches under the new path key; a final
    `commit_path_generation` swaps it in and bumps the user's path
    generation
  - the user's drive writes are refused, retryably, while it runs:
    listings rely on prefix matches and cannot mix generations
  - `inodes.id` is stable, so FileProvider identifiers do not change
    (`hopnet-drive/src/db/fileprovider.rs:52`)
  - `device_tokens.encrypted_device_name` is rewritten in the same pass
- **Library lane**
  - a removal mints a new library generation, granted to the remaining
    members, with the carried-forward secrets re-wrapped under it
  - the removed member's library grants are deleted; the wrap lane
    moves photo grants to the new generation lazily
- **Mesh lane**
  - same as the library lane, on activation and on a member's removal
- **Observability**
  - per lane: grants by suite and generation still to move, blobs
    pending re-key; the floor (§Suite Floor) reads these counts
  - `GET /api/rekey/status` tells a user whether their newest key is
    post-quantum, what is left to move, and whom their libraries wait for;
    `GET /api/debug/suites` tells the owner which users and groups are
    classical, and how many grants are, by holder
- **Pace**
  - after each batch the worker rests twice as long as it took to commit, a
    minute at most, so that other work and slower nodes keep up

## Suite Floor

Leans on I7, I8.

- **The release is the policy**
  - every release is an epoch crossing and peers are exact-version
    locked (RFC-025), so which suites are writable and readable is
    compiled into each release; no separate policy table
- **Three releases**
  - **Bridge (N)**
    - `XWing768V1` writable and readable; `X25519V1` still writable, for
      users without a hybrid generation, and for group keys they hold (I9)
    - node↔node transport hybrid-only; client transport hybrid-preferred
    - root generations created at passphrase sessions; the lanes migrate
  - **Cut (N+1)**
    - `X25519V1` no longer writable: sealing to a classical-only user
      fails with an explicit error (sharing, adding to a library)
    - `X25519V1` still readable: a dormant user signing in at N+1 can
      still open everything, and migrates
    - classical client connections refused (§Transport)
  - **Removal (N+2)**
    - `X25519V1` no longer readable; remaining generation 0 grants are
      dropped from the snapshot at the seal
    - blobs stay referenced by their projections; their owners can no
      longer open them
- **The crossing gate** (RFC-019's `regenesis_start`)
  - it runs in the release *before* the cut, so that one has to have it
  - each release states its floors as constants in `hopnet-crypto`
    (`SuiteFloors::CURRENT`); sealing and opening enforce the same
    constants, so a cut can't go undeclared
  - `hopnet --suites` prints them:
    `{"kem_write_floor":0,"kem_read_floor":0}`. FORMAT-FROZEN: the previous
    release parses it. Codes are suite codes; fields may be added
  - every provider asks a staged release that is newer than the running one,
    as it asks for `--version`; one that doesn't answer isn't staged
  - `node_staged_version` carries the answer into consensus state (`nodes`),
    and `/api/views/upgrade-readiness` shows it
  - the affected, computed from replicated tables against what the running
    release still does:
    - a raised write floor: each user, library or mesh key whose newest key
      is below it
    - a raised read floor: each with grants left under a key below it
    - validators that disagree about the target: the strictest counts; one
      that doesn't say: no start
  - none: the crossing proceeds silently
  - some: `regenesis_start` must name exactly them (`accepted`), signed by
    the user who owns the submitting node. The list is checked in the
    transaction that acts on it, so an acceptance can't go stale; and it
    can't grow afterwards, since the moratorium admits nothing and new users
    are born hybrid
  - `POST /api/consensus/regenesis/start` answers 409 with the list; sending
    it back as `accept` starts the upgrade
  - devices still on classical connections are in that answer but not in the
    list: each node only knows those it saw itself since it started, so
    validators couldn't agree on them, and a device that is refused loses no
    data
- **Visibility before the gate**
  - the lane counts (§Re-Key) and the per-device transport counts
    (§Transport) are shown to the operator from release N on

## Coexistence

How the bridge's mixed state behaves. Leans on I4, I6, I8, I9.

- **Opening**
  - custody opens whichever grant matches a `KeyId` it holds, newest
    generation first
- **Sealing**
  - to the recipient's newest `kem` key with a writable suite
  - during the bridge, a user without a generation 1 is sealed to under
    `X25519V1`; their own data stays as exposed as before, no more
- **Group keys** (mesh, library)
  - a library or mesh with a classical-only member stays classical: nobody
    loses access, nor has to wait for it, and everybody's shared content is
    as exposed as before until the last member migrates
  - the profile page names whom a library is waiting for
  - once hybrid it stays so: a classical-only user is refused as an invitee,
    with a message saying that they must change their passphrase first
- **Thin clients**
  - sealing needs the recipients' `PublicKeyBundle`s; a client that
    cannot seal `XWing768V1` is refused sealing operations from the
    bridge on, through RFC-023's compat floor
  - ingress-publisher ships its upgrade in the bridge release
- **Transactions and consensus**
  - no coexistence: v2 transactions and tagged `WireSig`s start at one
    boundary, under the epoch's exact-version lock
- **Drive paths**
  - unaffected by routine rotation: the path key is carried forward (I5)
- **Snapshot import**
  - legacy rows get their `KeyId` from `(X25519V1, public key)`
    (§Wraps and Recipients)

## Phasing

Each phase ships through the release-crossing gate. Phases 4 to 6 are
three consecutive releases.

- **Phase 0: transport, independent of the rest**, two releases
  - **0a** [x]: iroh 1.7 (fork rebase) and the ring provider with
    X25519MLKEM768 first, on iroh and pinned HTTPS; hybrid preferred
    everywhere, classical still served; negotiated-group observability
    (`/api/debug/tls`); `X-Node-Signature` retired
  - iroh 1.7 brings `ed25519-dalek` 3.0, whose serde re-encodes
    `Signature` (a byte string, not a 64-tuple); transaction signatures
    keep the old encoding through `hopnet_consensus::types::signature_tuple`
    until transaction v2 (Phase 2) tags them (I2)
  - **0b** [x]: the next release; node↔node hybrid-only (stragglers from
    0a's predecessor are gone); clients stay hybrid-preferred until the
    cut
  - closes adversary A on every link between hybrid-capable peers from
    0a, and on every node↔node link from 0b
- **Phase 1: `hopnet-crypto` on suite 0, in process**; the new types live
  in memory only, and nothing on disk or on the wire changes
  - **1a** [x]: the crate (suite registry, canonical encodings, `seal`,
    `verify`, `Custody`, `UserCustody` generation 0, `MeshCustody`, blob
    cipher, `PathCipher`, `FingerprintKey`), its KATs, Wycheproof,
    proptest, fuzz targets, and cross tests against the old code; the
    `crates/` workspace rejoins the root; no call site moves
  - **1b** [x]: host, storage, projections and the ingress daemon move
    onto it (§The Projection Seam, minus its Phase 2 items); the old code
    is deleted; the CI tripwire turns on (cargo-deny and clippy,
    §The Projection Seam)
- **Phase 2: the format boundary** [x] (one regenesis)
  - data formats [x]:
    - `Grant`s in every wrap table and envelope: `blob_access` and
      the mesh key's grants keyed by `KeyId`
      (storage step 8, drive step 2, photos step 2)
    - `PublicKeyBundle`s and `Grant`s in thin-client DTOs
    - display names sealed under a granted key
    - each section bump with its frozen predecessor
  - the client floor for `/api/photos/client`, raised with the release's
    version bump: 20261203 [x]
  - transaction v2, tagged `WireSig`, compat generation 2 [x]
  - `node_keys`, bundles in `seated` and `JoinInfo`,
    `transport_endpoint_id` [x]
  - node commitments moved to Phase 4b
- **Phase 3: rotation, still classical** [~]
  - root generations, the lanes (§Re-Key), the library group recipient
    and its removal rotation, mesh generations
  - proven with `X25519V1` keys before a second suite exists
  - `hopnet-crypto` [x]: generations in `UserCustody` (carried path and
    fingerprint keys, previous roots, self-describing passphrase wraps),
    `GroupCustody`, `KeyRing`
  - identity tables (`user_keys`, `user_roots`,
    `device_tokens.root_generation`), reads and signature checks under any
    live key, sessions, tokens and devices tied to a generation [x]
  - group keys in storage, the mesh key moved in as generation 0 [x]
  - `grant_rewrap` and its worker, over every stored grant; photos' tables
    keyed by `KeyId` [x]
  - rotating a passphrase (`POST /api/rekey/passphrase`, then `/confirm`),
    `create_root_generation`, `retire_root_generation`; the Mac app replaces
    its own device tokens, other devices are marked for pairing again [x]
  - library group recipient and removal rotation, sessions as `KeyRing`s [x]
  - meshes [x]: `key-rotation`, `library-rotation`, and both on a mesh born
    on the previous release (`release-crossing`)
  - compromise rotation: blob lane, path rewrite [ ]
- **Phase 4: bridge (release N)** [x]
  - `XWing768V1` in `hopnet-crypto`, checked against the draft's vectors,
    Wycheproof's ML-KEM ones and RustCrypto's `x-wing` [x]
  - new generations hybrid; users and the founder born so; the prompt to
    change a passphrase after sign-in [x]
  - group keys follow their members (I9); the mesh key's lane; paced
    re-wrapping [x]
  - the client floor for `/api/photos/client`: 20261204 [x]
  - meshes: a mesh born classical migrates after its crossing
    (`release-crossing`) [x]; at size: 20,000 grants re-wrapped in 2 minutes
    on three nodes with one held to 20% of a core, which fell at most 13
    blocks behind and caught up; uploads meanwhile took 0.3 to 4.5 s
    (2026-12-28) [x]
  - an isolated run of the Mac app: passphrase change, keychain, device
    tokens (2026-12-29) [x]
- **Phase 4b: commitments** [x]
  - user and node commitments to ML-DSA-65 and X-Wing keys; independent of
    phases 5 and 6
- **Phase 5: cut (release N+1)** [~]
  - the crossing gate, which has to ship in the release before the cut [x]
  - the cut itself: raise the write floor, refuse classical client
    connections [ ]
- **Phase 6: removal (release N+2)** [ ]
- **Phase 7: legacy removal**
  - gated on the regenesis compaction RFC: the v1 decoders, generation 0
    derivations once nothing references them, `X25519V1`, v0 display
    names
- **Ordering constraints**
  - Phase 0 before Phase 4: generations need hybrid channels
  - Phase 3 before Phase 4: activation relies on lanes already proven

## Open Questions

- **Android hybrid support by OS version**: decides how many devices the
  cut refuses; Phase 0's observability measures it before anyone has to
  guess
- **Automated sign-ins**: jobs that sign in with a stored passphrase
  (a takeout export, scripted tests) break at their user's first
  generation; a service-account flow, or rotation that hands the new
  passphrase to the operator's secret store?
- **Who sets a library's blob re-key policy**: the owner only, or any
  member?
- **Re-pairing UX** for a device that missed a generation: a prompt on the
  device, or only on the user's other sessions?
- **What triggers signature activation**: a dated plan, or a signal
  (revised CRQC estimates, standards, iroh moving its identity)?

## Follow-ups

- **Regenesis compaction RFC**: block retention, certificate
  checkpointing (precondition for signature activation, 12-23% of block
  storage otherwise), joiner anchoring, a wider mesh code than 4 bytes;
  gates Phase 7
- **Hybrid signature activation**: user and node transactions, votes and
  certificates, then iroh endpoints once upstream allows it
- **A post-quantum pin**: an ML-DSA node certificate, defending against
  adversary C
  - needs rustls' aws-lc-rs provider on the node (ring has no ML-DSA),
    clients whose TLS stacks verify ML-DSA certificates, and a pin
    rotation mechanism (QR payload v1 carries a single pin)
- **Found by this RFC's inventory, unrelated to agility**
  - release signing: Nix upgrades verify no signature and pin no hash;
    macOS `codesign` has no team requirement (`src/upgrade/macos_app.rs:157`)
  - the owner's raw key in the Keychain with default accessibility
    (`src/fileprovider/keychain.rs:304`); `this_node.privkey` in plaintext
  - sessions are never swept, and GUI owner sessions last ~100 years
  - per-scope transport authorization: departed nodes pass `is_known`;
    any known peer fetches any fragment and any decided block
  - RFC-022 is used twice (`pinned-https.md`, `hop-drive-android.md`)
- **Docs**: `security.md` §Post-Quantum points here;
  `system-overview.md` gets a crypto-agility line

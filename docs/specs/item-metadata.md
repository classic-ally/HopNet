# RFC-030: Item Metadata — Persisted Mode and Times, and Symlinks, for Drive Items

**Status**: Draft (2027-01-01; begun 2026-11-08)
**Depends on**: RFC-015 (hopnet-drive — the inodes table, the
consensus envelopes and the drive snapshot section this extends),
RFC-019 (regenesis — the epoch boundary the envelope and schema
change activate at), RFC-020 (schema evolution — the drive chain's
next step and its frozen predecessor), RFC-025 (locked-class
envelope evolution — appending fields in place), RFC-023 (the
per-surface minimum client version)
**Amends**: RFC-018 (the mount's "synthesized POSIX metadata" scope
line; setattr stops discarding mode and times), RFC-015 (the inode
record gains its metadata; the drive snapshot section moves to
format_version 3), RFC-028 (`hopnet-crypto` gains the item metadata
cipher; the compromise path rewrite re-seals its columns), RFC-010
(takeout archives gain mode, times, symlinks and empty files)
**Related**: RFC-011 (photos — prior art for metadata kept out of
nodes' view), RFC-006 (security — Layer 4 names only paths), RFC-009
(File Provider — acknowledges metadata changes it drops), RFC-027
(untrusted sessions — the same operations on the client), issue #75
(the pjdfstest baseline as the progress metric), issues #116–#119
(client-side encryption — the record must be producible by a client)
**Unblocks**: multi-user mounts (permission checks need a stored mode)

## Motivation

- **Item times are the node's upload record, not the file's**
  - an inode stores no times: `(id, owner_id, path, type, data_id)`
    (`hopnet-drive/migrations/drive/0001_init.sql:6`)
  - `created` = the inode id's UUIDv7 timestamp; `modified` = the
    current blob id's (`hopnet-drive/src/db/mount.rs:33`)
  - both minted by the ingress node at upload; the client's own mtime
    is never sent
  - so each time-changing event lands wrong:
    - preserving copies (`cp -p`, `rsync -t`, Finder) should keep the
      source's mtime → get the upload time
    - `touch` / `utimensat` should set mtime → ignored
    - a write should set mtime to when it happened → gets when the
      upload landed (minutes to days later for an offline client)
    - truncating to empty should move mtime forward → moves it back
      to `created`
    - chmod and rename should move ctime (and a rename, both parent
      directories' mtimes) → no ctime exists; directories never move
  - a client comparing these with its local copy (rsync's quick
    check, a sync tool, `make`) sees a different mtime every time
- **Clients report success for metadata changes but don't persist it**
  - mount: setattr keeps size only; mode and times are "accepted and
    ignored" (`hopnet-mount/src/fuse.rs:394`), so anything relying on
    Unix permissions or mtimes breaks without an error
  - File Provider: `modifyItem` sends name and parent only, then
    reports nothing left to apply
    (`apple/HopNetFileProvider/Sources/HopNetFileProviderExtension/HopNetExtension.swift:474`)
- **Storing metadata in plaintext would leak more than nodes see today**
  - nodes see upload times today (UUIDv7s); mtimes and modes would
    add the file's own history and habits
  - RFC-006's metadata layer covers paths only
  - #116–#119 move encryption to the client: whatever is stored must
    stay producible and readable there
  - prior art: photos keeps its metadata out of nodes' view
    (`docs/specs/photos.md:177`)
- **Conformance measures the gap**
  - synthesized metadata is a major cause left in the pjdfstest
    baseline (issue #75): 695 `metadata` and 149 `test-check`
    assertions, 2 `flaky` time checks, and part of the 2,449
    cascades (`nix/pjdfstest/expectations.txt`)

## The Metadata Record

- **Two kinds of time, never mixed**
  - file times: the file's own birth, mtime and ctime — user data,
    set through clients, stored in the record
  - HopNet event times: UUIDv7 ids and consensus heights — system
    facts about when the mesh received or decided something
  - clients show file times as the file's times; event times serve
    only as defaults for items with no record, and for queries
    spanning more than one listing (Recents, change feeds, folder
    aggregates in File Provider)
- **One record per item, one column per field**
  - fields: `mode`, `atime`, `mtime`, `ctime`, `birthtime`
    (and a symlink's `target`, see Symlinks)
  - atime changes only when set explicitly, never on read (noatime
    semantics, see Time)
  - files and folders alike
  - each field its own encrypted column on `inodes` (a shared file's mtime
    sits beside its blob, see Encryption); NULL = absent →
    synthesized from event times and type defaults, as today
  - a transaction replaces only the fields it carries; consensus
    merges field by field without reading any value
  - new fields arrive as new columns, at an epoch boundary with the
    envelope change that carries them
- **Read where listed, never materialized**
  - the serving node decrypts a row's fields with the rest of the row,
    as it does names; no per-node derived state, so any node serves
    any user (no sidecar, unlike photos)
  - sorting and filtering by file times stay within one listing,
    done client-side (the web UI already sorts whole folders in the
    browser)
  - a server-side query over file times across listings would need a
    sidecar; none exists today, and adding one is out of scope
- **Not in the record**
  - owner: already `inodes.owner_id`, a HopNet user id, plaintext and
    consensus-checked; changing it is a transfer, not a metadata edit
  - local uid/gid: a client-side mapping from HopNet users (today
    every item maps to the mounting user); mapping other users, e.g.
    for shared items, comes with multi-user mounts
  - size: stays a storage fact on the blob (`data_blocks.file_size`),
    already visible to nodes
  - xattrs and BSD flags (`chflags`): not stored

## Mode

- **Per user, never shared**
  - mode lives on the user's own inode, with the name and path
  - a shared file has one mode per sharer; a chmod changes only the
    chmoder's, and never propagates
  - access between users is the share itself (consensus authorization),
    not mode bits; mode is each user's local intent (exec bit,
    read-only)
- **All twelve bits, stored as given**
  - `0o7777`: permissions plus setuid, setgid and sticky
  - setuid and setgid stay inert: FUSE mounts are `nosuid` for a
    non-root mounter
  - create and mkdir store the mode the kernel passes (umask already
    applied); today it is dropped
  - absent (existing items, non-POSIX clients): synthesized 0644 /
    0755, as today
- **Enforced by the kernel, on the mount**
  - the mount adds `default_permissions`: the kernel checks access
    against the mode and uid/gid getattr reports, as for a local disk
  - every item maps to the mounting user, so the owner bits are the
    ones that apply; root bypasses them, as anywhere
  - a user can lock themselves out (a 0600 directory is not
    traversable) and undo it with chmod, as on a local disk
  - other clients apply mode as their platform does (see Clients)

## Time

- **ctime advances on every change, whoever makes it**
  - every inode-changing transaction carries a ctime; consensus
    rejects one without it (presence only — values are encrypted)
  - the client sets it; for the web UI, which sends none, the ingress
    route fills in its own clock, encrypted with the session key
  - a sharer's content change can't write my inode; reads show
    `max(ctime, content mtime)`, so it still advances
  - limit: rewritten on every change, not guaranteed increasing — a
    node clock behind the last writer's can step it back by the skew
  - the ingress fallback ends with client-side encryption
    (#116–#119), where every client seals for itself
- **mtime is the content's, set by whoever changes it**
  - a write sets it to when the writer changed the content (the mount:
    at release); the ingress fills in its clock for edits from the web
  - explicit times (`utimensat`, `touch -d`, `cp -p`) are stored as
    given
  - the client's clock is trusted, as a local disk trusts its machine's
  - nanosecond precision (POSIX `timespec`); clients with less pad
    with zeros
  - content-bound: one mtime per content, shared by every sharer
    (placement: see Encryption)
  - concurrent changes: the last decided transaction wins, as content
    does
- **The other times**
  - atime: stored only when set explicitly (`utimensat`, `touch -a`,
    preserving copies); reads never write it, so no read reaches
    consensus or tells nodes a file was opened
  - birthtime: set at create (the client's, or the ingress clock);
    copied from the sender when a share is accepted, then the
    recipient's own; settable where the platform allows (macOS)
  - parent directories: a create, unlink or rename moves the parent's
    mtime and ctime (both parents for a move), in the same transaction
    — on the user's own folders, so per user like any inode field

## Encryption

- **All of it lives in `hopnet-crypto`** (RFC-028 I3)
  - an `ItemMetadataCipher` beside `PathCipher`, reached through
    `Custody`; the drive seals and opens fields, and never sees a key
  - the same calls can run on the client under RFC-027
  - separate from `PathCipher`: names are deterministic so segments can
    be looked up; nothing looks an item up by its mode or times, so these
    are randomized
  - every context string is frozen once shipped: changing one orphans
    everything derived from it
- **Inode fields: a key derived from the path key**
  - mode, atime, ctime, birthtime, parent directory times, and mtime
    while the file is unshared
  - the path key is carried across routine rotations (RFC-028 I5), so
    this key is too, with no change to the carry format
  - compromise rotation re-mints the path key, so its path rewrite
    re-seals these columns in the same pass
  - cost: the two can never rotate independently
- **mtime: on the inode until the file is shared**
  - unshared: an inode field like the others
  - shared: a drive-owned row per blob, `content_metadata(data_block_id,
    mtime)`, under a subkey of the blob's key, so every sharer can read
    it and no one else
    - the blob key derives it inside `hopnet-crypto`, as it does the
      integrity subkey, with its own context
    - not on `data_blocks`, which belongs to the substrate
  - a row, if present, wins over the inode field
  - why split: listings open no blob keys today; keying every mtime by
    blob would cost a key open per file listed, where this costs one per
    shared file
  - an empty file has no blob, and can't be shared: its mtime stays on
    its inode
- **Each field sealed on its own, randomized, bound to its place**
  - XChaCha20-Poly1305 with a random nonce per write, so equal modes or
    times don't produce equal ciphertexts nodes could group by
  - not `SymKey::encrypt`: it binds no associated data, and its 12-byte
    random nonces fit a long-lived key rewritten on every change poorly
  - associated data: `inode_id ‖ field` for inode fields,
    `data_block_id ‖ "mtime"` for a shared mtime; a node can't move a
    value to another item or field
  - limit: a node can still serve an older value of the same field
  - an item that changes id (copy, takeout import) is re-encrypted, as
    its path already is
- **Shares: inode fields start fresh, mtime comes along**
  - mtime: the share transaction adds the content row, re-sealed by the
    sender; setting it afterwards (`touch`) changes it for every sharer,
    since it describes the content they share
  - birthtime: sealed by the sender under the share's existing
    display-name key; the recipient re-seals it under their own at accept
  - mode: never sent; the recipient starts at the default (0644), so an
    exec bit is always the recipient's own decision
  - a mode the recipient sets later is kept across the sender's content
    changes, as on a local disk

## Schema and Envelopes

- **Drive chain step 0003, drive snapshot section v3**
  - `inodes` gains six nullable BLOB columns: `mode`, `atime`, `mtime`,
    `ctime`, `birthtime`, and `target` for symlinks
  - its `CHECK(type IN (0, 1))` widens to admit symlinks; SQLite can only
    change that by rebuilding the table, so one step does both
  - new table `content_metadata(data_block_id, mtime)`
  - no backfill: existing items stay NULL and are synthesized as today
  - drive@2 is frozen as a predecessor spec, the way drive@1 was
    (`hopnet-drive/src/db/mod.rs:35`)
- **Payloads**, appended in place at the epoch boundary (RFC-025)
  - `Inode`: its initial fields
  - `ModifyItemPayload`: a metadata patch, each field absent or a new
    value
    - a metadata-only change is valid: no path, no content
    - `parent_times`: new mtime and ctime for the affected folders
  - `DeleteFilesPayload`: `parent_times`
  - `ShareFilePayload`: the shared mtime and the sealed birthtime
  - `AcceptSharePayload`: the recipient's sealed fields
- **What consensus checks without reading values**
  - ctime is present on every inode change
  - each sealed field has exactly the expected length; a target, at most
    its maximum
  - mtime is in the right place: the content row if one exists, otherwise
    the inode
    - new content follows the sharing: a row with the new blob while the
      file is shared or offered, the inode once it no longer is
    - a mismatch is a retryable conflict, so a `touch` racing a share is
      not lost
- **Parent folder times**
  - every create, delete and rename rewrites its parents' mtime and ctime
    in the same transaction, at the cost of a slightly larger one
  - two clients working in one folder don't conflict: the last decided
    wins
- **Content row lifecycle**
  - created by the share transaction, which also clears the sender's
    inode mtime
  - new content on a shared file brings a new row with the new blob
  - deleted with the blob's last reference, so it never holds the blob
    against garbage collection
- **Emptying a shared file** (accepted limit)
  - it ends the sharing today, since an empty file has no blob
  - whoever emptied it can't seal an mtime for the other copies, so those
    fall back to their creation time until their owner next writes them
- **Change tracking**
  - a metadata-only change is logged in `modification_log`, so other
    clients see it
  - a shared `touch` is logged for every sharer, as content changes are

## Symlinks

- **A third item type, with one more sealed field**
  - the target is stored as given, in its own column, sealed by
    `ItemMetadataCipher` like any inode field
  - no blob, so no upload and no staging; a link's own mode is always 0777
  - the target never changes: programs replace a link by rename or by
    remove and create
  - creating one is a namespace operation: it returns once decided
  - at most 4095 bytes (PATH_MAX); nodes can see its length
- **Only the device's own OS follows a link**
  - nodes store the target and never resolve it
  - absolute and dangling links are kept as given, even if they don't
    resolve on another machine
  - a link can't be shared: sharing is per blob
- **Per client**
  - mount: `symlink` and `readlink`
  - File Provider: its built-in symlink item
  - web: shown with its own icon; no preview or download
  - Android: no equivalent, so its surface leaves links out
  - takeout: exported and imported as links, never followed
- **Import never writes through a link**
  - an archive can hold a link and then an entry beneath it, to write
    outside its folder; such an entry is refused
- **Built after metadata, shipped with it**: one release, so clients
  update once; the schema step covers both

## Clients

- **Mount**
  - getattr reports stored mode and times; `default_permissions` turns on
  - setattr stops discarding them; see Durability for when it returns
  - a change to a file that is open, or whose upload is still pending,
    joins that upload's transaction, so `cp -p` and `rsync` stay at one
    per file
  - create and mkdir send the mode the kernel passes
  - mtime moves when content is written, and is sent at release
  - chown to the mounting user succeeds; to anyone else, EPERM
- **File Provider (macOS, iOS)**
  - reads and writes `contentModificationDate` and `creationDate`
  - `fileSystemFlags` carries only the owner's read, write and execute
    bits; a change keeps the other stored bits
  - `lastUsedDate` and Finder tags aren't stored; unsupported fields are
    reported as not applied, not silently dropped
  - a metadata change bumps the metadata version only, so content isn't
    downloaded again
- **Android**
  - shows the stored mtime; its document API can't set times or mode
- **Web**
  - shows stored times, still sorted in the browser; no mode editing
  - an upload keeps the file's own modified date, as `cp -p` and Finder do
  - Recents keeps ordering by when HopNet received a change, so an old
    file uploaded today still shows as recent
- **Takeout**
  - mode and times go in each entry's `metadata` (exists, empty today) and
    on the archived files, so a plain `tar -x` restores them
  - import writes them back as given; archives without them import as today
  - empty files are included; today the exporter silently drops any file
    with no blob (`hopnet-drive/src/exporter.rs:105`), so leaving a mesh
    loses them
    - an entry states its kind (file, folder, symlink); today it is
      inferred from the blob, which would turn an empty file into a
      folder (`hopnet-takeout/src/export.rs:157`)
    - import accepts a file with no blob id or hash only if its size is
      zero, and creates it empty
  - the archive format version moves once, for metadata, empty files and
    links together (v3); import accepts v2 too, where today it accepts
    exactly one version (`hopnet-takeout/src/archive.rs:218`)
- **Older clients are refused, not accommodated**
  - the release raises `min_client` on the mount, File Provider and
    document provider surfaces to itself (RFC-023); an older client gets
    426 and its upgrade-required message
  - so no surface needs a path for clients that send no metadata or know
    no links; the web UI is served by its node and never lags it

## Durability (mount)

- **When each operation returns**
  - write, close, chmod, utimens: once the change is in local staging and
    visible on this mount
  - `fsync`: once every pending change to the file, content and metadata,
    is decided by consensus; it returns the error if one is refused
  - create, mkdir, rename, delete: once decided, as today
    - names can conflict with other devices (exists, not empty), and the
      caller needs that answer; for mode and times the last write wins
    - a directory fsync after a rename therefore has nothing to wait for
- **Why not wait for consensus on every chmod**
  - blocks batch whatever is pending, but `chmod -R` is one thread making
    one call at a time: waiting leaves one transaction to batch, so a
    round per file
  - returning once staged lets workers submit many changes at once and
    share rounds; repeated changes to one file merge into one transaction
  - it also works while the node is unreachable
  - cost: a refusal shows in the log, not as the caller's error, and other
    devices see the change slightly later; POSIX allows both
- **Pending state is per file, not per handle**
  - today `fsync` checks only its own handle: after write, close and
    reopen, it returns while the upload is still pending
    (`hopnet-mount/src/vfs.rs`, `fsync`)
- **Retries**
  - a staged change is retried, with growing delays, until it is decided
    or refused; until then the mount shows the new version
    - today three attempts over about 7 seconds, then nothing until the
      next start, while the mount shows the old version again
  - file deleted meanwhile: the change is dropped
  - refused for another reason: logged, and getattr returns to the stored
    value
- **Power cuts**
  - staging is on disk and survives a daemon crash, but nothing forces it
    there: the record can outlive its content, and recovery would upload
    damaged content over a good version
  - at close the mount starts syncing the content, without making the
    caller wait; once synced, the pair is marked complete, with its length
  - chmod and utimens records are synced the same way, in groups
  - recovery uploads only complete pairs; the rest are parked under
    `orphaned/`, including a file still being written when the daemon
    crashed: better than replacing a good version with half a file
  - what remains: a power cut within moments of close can lose that last
    change, as on a local disk; `fsync` closes the gap
  - RFC-018 calls staging "durable"; its wording is corrected to this
- **Ships first**: fsync, retries and power cuts are faults today, with no
  metadata involved

## Invariants

- **I1: In client mode, nodes never read a mode, a time or a link target**
  - they store ciphertext; consensus checks presence, length and
    placement only
  - on server-side paths, the serving node decrypts them for its user, as
    it does names
- **I2: A change touches only what it names**
  - an absent field means "keep", never "reset": a client that only saves
    content can't erase an exec bit
- **I3: Reading never writes**
  - no read, listing or open creates a transaction
- **I4: Success is never reported for something dropped**
  - each client stores a change, refuses it, or says it wasn't applied
  - a takeout holds every item, or says which it could not export
- **I5: mtime belongs to the content; the rest to the owner's copy**
  - a sharer can change a shared file's mtime, never another's mode
- **I6: Recovery never replaces good content with unverified content**
  - only complete staged pairs are uploaded
- **I7: A missing value is always readable**
  - items with no stored metadata get today's defaults, on every client

## Non-Goals

- **Hard links**
  - an item has exactly one path, in the schema, sync and sharing alike;
    changing that is its own RFC, if it is ever needed
- **FIFOs, sockets and device files**: meaningless across machines
- **Ownership and multi-user mounts**: no stored uid or gid, no ACLs;
  every item maps to the mounting user
- **Extended attributes, BSD flags, Finder tags**
- **Automatic access times**: atime changes only when set explicitly
- **Searching or sorting by time across folders**
- **Hiding activity**: nodes still see that an item changed, when, and
  which fields
- **Recovering old times**: existing files keep their upload time, since
  the originals were never sent
- **Mode as security between users**: sharing decides access; mode is
  each user's own preference

## Coexistence

- **Existing items**
  - nothing is rewritten; they show today's defaults until changed
- **Updating**
  - Android and Apple apps stop syncing with an updated node until they
    are updated too; the mount upgrades itself (RFC-024)
  - a 426 is not a refusal: pending edits stay in staging and are sent
    after the upgrade
  - pairs staged by an older mount have no "complete" mark; the first
    start uploads them under the old rules, never parking them for it
    - the record gains a version, which tells them from unfinished new
      pairs
- **Compromise rotation** (RFC-028, not built yet)
  - its path rewrite also re-seals metadata and link targets, or they
    become unreadable
  - whichever of the two lands second carries that work
- **Crossing releases**
  - the release-crossing test gains items with a mode, times, a shared
    mtime and a link

## Implementation Slices

- [ ] S0 — staging hardening: `fsync` per file, retries until decided,
      complete marks and recovery. Done when tests reproduce each fault,
      then pass
- [ ] S1 — `hopnet-crypto`: `ItemMetadataCipher` and the shared-mtime
      subkey. Done when golden tests pin both formats
- [ ] S2 — drive: step 0003 (link type and `target` included), envelopes,
      consensus rules, shares, takeout, web upload times, `min_client`.
      Done when the release-crossing test passes, and a takeout brings
      back empty files, modes and times on another mesh
- [ ] S3 — mount: stored mode and times. Done when the pjdfstest baseline
      is regenerated and `chmod -R` over a large folder is timed
- [ ] S4 — File Provider, Android and web. Done when each shows, and where
      it can sets, the same times
- [ ] S5 — symlinks in the drive and mount. Done when pjdfstest's
      `symlink` chapter passes, but for causes the baseline accepts
- [ ] S6 — symlinks in File Provider, web and takeout. Done when import
      refuses an entry beneath a link and a takeout brings links back
- **S1 to S6 ship in one release**
  - S2 locks out older clients, so this asks everyone to update once
  - S2 to S6 are built on a branch, so master can keep releasing
- **S0 may ship in any earlier release**: it changes neither the API nor
  consensus, and fixes faults that exist today

## Open Questions

- **Link target length**: nodes can see how long a target is, as they
  already can for names. Leaning accept, for consistency
- **File Provider and links**: does macOS handle absolute and dangling
  links in a synced folder as expected? Needs a test on a Mac before S6
- **How many metadata changes to submit at once**: set from S3's
  `chmod -R` timing, without crowding out file uploads
- **Restrictive modes**: a folder saved as 0600 locks its owner out on the
  mount, as on a local disk. Is a clear message needed anywhere?

## Follow-ups

- **Multi-user mounts**: mapping HopNet users to local ones
- **Extended attributes and Finder tags**: could reuse the sealed storage
- **The pjdfstest gate in CI**: on a runner with KVM
- **Hard links**: only if a real need shows up

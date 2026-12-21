//! HopNet's keys, wraps and signatures (RFC-028).
//!
//! Every key, wrap and signature outside this crate is one of the opaque,
//! suite-tagged types here ([`PublicKeyBundle`], [`KeyId`], [`Grant`],
//! [`Sig`], [`SymKey`]), and every secret is reached through a [`Custody`]
//! implementation (RFC-028 I1, I3). No primitive crate is re-exported.
//!
//! Phase 1 runs on suite 0 only (`X25519V1`, `Ed25519V1`): every operation
//! here is byte-identical to the code it replaces, and nothing persists the
//! canonical encodings yet. Those become the on-disk and wire formats at the
//! Phase 2 format boundary.

#![forbid(unsafe_code)]
// The one crate keyed BLAKE3 belongs in (clippy.toml, RFC-028 tripwire).
#![allow(clippy::disallowed_methods)]

mod blob;
mod custody;
mod error;
mod fingerprint;
mod grant;
mod keys;
mod mesh;
mod path;
mod persist;
mod rng;
mod sig;
mod suite;
mod sym;
mod user;

#[cfg(test)]
mod proptests;
#[cfg(test)]
mod wycheproof;

pub use blob::{
    CHUNK_SEGMENT, IntegrityHasher, decrypt_chunk, encrypt_chunk, encrypted_chunk_len,
    integrity_hash, integrity_hasher,
};
pub use custody::{Custody, FingerprintScope};
pub use error::CryptoError;
pub use fingerprint::FingerprintKey;
pub use grant::{Grant, seal, seal_display_name_v0};
pub use keys::{KeyId, PublicKeyBundle};
pub use mesh::{MeshCustody, mesh_grant_id};
pub use path::PathCipher;
pub use sig::{Sig, verify};
pub use suite::{KemSuite, SigSuite, Suite};
pub use sym::{SymKey, WrapDomain};
pub use user::{PassphraseWrap, UserCustody};

//! HopNet's keys, wraps and signatures (RFC-028).
//!
//! Every key, wrap and signature outside this crate is one of the opaque,
//! suite-tagged types here ([`PublicKeyBundle`], [`KeyId`], [`Grant`],
//! [`Sig`], [`SymKey`]), and every secret is reached through a [`Custody`]
//! implementation (RFC-028 I1, I3). No primitive crate is re-exported.
//!
//! Wraps are X25519 (suite 0) or X-Wing; signatures are Ed25519. Generation 0
//! of a user's keys is suite 0, byte-identical to the code this crate replaced.

#![forbid(unsafe_code)]
// The one crate keyed BLAKE3 belongs in (clippy.toml, RFC-028 tripwire).
#![allow(clippy::disallowed_methods)]

mod blob;
mod commitment;
mod custody;
mod error;
mod fingerprint;
mod grant;
mod group;
mod kem;
mod keys;
mod path;
mod persist;
mod ring;
mod rng;
mod root;
mod sig;
mod suite;
mod sym;
mod user;
mod xwing;

#[cfg(test)]
mod proptests;
#[cfg(test)]
mod wycheproof;

pub use blob::{
    CHUNK_SEGMENT, IntegrityHasher, decrypt_chunk, encrypt_chunk, encrypted_chunk_len,
    integrity_hash, integrity_hasher,
};
pub use commitment::{KeyCommitment, node_key_commitment};
pub use custody::{Custody, FingerprintScope};
pub use error::CryptoError;
pub use fingerprint::FingerprintKey;
pub use grant::{Grant, seal, seal_display_name_v0};
pub use group::{GroupCustody, GroupKind};
pub use keys::{KeyId, PublicKeyBundle};
pub use path::PathCipher;
pub use ring::KeyRing;
pub use root::{PassphraseWrap, Root, RootRecord};
pub use sig::{Sig, verify};
pub use suite::{KemSuite, SigSuite, Suite, SuiteFloors};
pub use sym::{SymKey, WrapDomain};
pub use user::{NewGeneration, UserCustody};

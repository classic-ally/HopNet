//! HopNet distribution substrate (RFC-014).
//!
//! Durable, location-transparent, content-verified, ENCRYPTED blobs on top of
//! the consensus state machine (RFC-013). Projections (filesystem, photos)
//! reference blobs by id and express access as recipient-pubkey sets; this
//! crate owns the ciphers, the Reed-Solomon fragment format, deterministic
//! placement, and (from Stage E) the distribution engine.
//!
//! Two temperatures: everything here is pure/sync and testable without tokio;
//! the `engine` feature (Stage E) adds the tokio distribution engine, whose
//! decisions delegate back to the pure modules.

pub mod admission;
#[cfg(feature = "engine")]
pub mod api;
pub mod crypto;
#[cfg(feature = "engine")]
pub mod engine;
pub mod error;
pub mod eviction;
pub mod fragstore;
pub mod groups;
pub mod lifecycle;
pub mod membership;
pub mod observe;
pub mod pins;
pub mod placement;
pub mod planner;
pub mod protection;
pub mod reconcile;
pub mod rpc;
pub mod rs;
pub mod serve;
pub mod store;
pub mod sweep;
#[cfg(test)]
mod sweep_sim;
pub mod tick;
pub mod traits;
pub mod types;

pub use error::StorageError;
pub use hopnet_common::Blake3Hash;
pub use hopnet_common::CustomUUID;
pub use types::{
    BlobAccess, BlobId, DeleteOrphanedDataBlocksPayload, FragmentAttestation, GroupGrant,
    PlacementUpdate, SelfCheckFragments,
};
// RFC-STORAGE-003 lifecycle tx payloads (storage-owned; the host registers
// the handlers, projections never see them).
pub use lifecycle::{
    ConfirmPlacement, DeclarePlacementTarget, PlacementConfirmation, PlacementTarget,
};

// Blob key grants: `blob_access` rows over hopnet-crypto (RFC-028).
pub use crypto::{unwrap_blob_key, wrap_blob_key};

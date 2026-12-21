//! HopNet photos core (RFC-011 Track B).
//!
//! Pure, sync, fully testable photos primitives: metadata-key + blob-key
//! crypto, the encrypted PhotoMetadata JSON shape, payload builders over
//! the photos projection's frozen envelope wire types, the PhotoDispatch
//! trait, the source-independent asset model, and the local sidecar SQLite
//! for decrypted gallery queries.

pub mod asset;
pub mod crypto;
pub mod dispatch;
pub mod error;
pub mod metadata;
pub mod payloads;
pub mod publisher;
#[cfg(feature = "sidecar")]
pub mod sidecar;

// The metadata-key and library-key wrap domains are hopnet-crypto's
// `WrapDomain::PHOTO_METADATA` and `WrapDomain::PHOTO_LIBRARY` (RFC-028).

pub use asset::{
    AssetValidationError, PhotoAsset, PhotoResource, ResourceContent, ResourceKind, SourceIdentity,
};
pub use error::{PhotosCoreError, PublishValidationError};
pub use metadata::PhotoMetadata;
pub use publisher::{ByteSource, IngestOutcome, PublishRequest, publish_photo_add};
#[cfg(feature = "sidecar")]
pub use sidecar::install_schema;

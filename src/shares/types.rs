// --- Consensus payload structs ---

/// Drive-owned (RFC-015, Stage D3): the share consensus payloads are drive
/// wire types and live in hopnet-drive's envelopes (with their handlers);
/// re-exported here so call sites don't churn.
pub use hopnet_drive::envelopes::{
    AcceptSharePayload, DeclineSharePayload, ShareFilePayload, UnsharePayload,
};

/// Drive-owned (RFC-015): IncomingShareUpdate is a drive wire type and
/// lives in hopnet-drive's envelopes; re-exported here so call sites
/// don't churn.
pub use hopnet_drive::envelopes::IncomingShareUpdate;

// --- API request/response types (re-exported from common) ---

pub use hopnet_common::shares::{
    AcceptShareRequest, IncomingShareResponse, ShareCountResponse, ShareDetailResponse,
    ShareParticipant, ShareRequest,
};

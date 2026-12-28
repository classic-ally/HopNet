use hopnet_common::OnboardingFlags;
use hopnet_crypto::{CryptoError, UserCustody};
use serde::{Deserialize, Serialize};

use crate::rekey::handlers::CreateRootGenerationPayload;

/// Consensus payload for updating a user's profile fields.
/// For each field: None = no change, Some(None) = clear, Some(Some(v)) = set.
#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct UpdateUserProfilePayload {
    pub user_id: i32,
    pub first_name: Option<Option<String>>,
    pub last_name: Option<Option<String>>,
    pub avatar: Option<Option<Vec<u8>>>,
}

/// Consensus payload for bitfield update of `users.onboarding_flags`.
/// Applied as `flags = (flags | set_flags) & ~clear_flags`. Idempotent.
#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct UpdateUserOnboardingPayload {
    pub user_id: i32,
    pub set_flags: OnboardingFlags,
    pub clear_flags: OnboardingFlags,
}

/// Someone new, as `insert_user` and the genesis store them: their identity,
/// and the root generation they start on. Generation 0 is classical, and only
/// there because the path and fingerprint keys derive from it; nothing is ever
/// sealed to it.
#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct NewUser {
    /// Without a passphrase wrap: the passphrase opens `root`.
    pub user: crate::types::User,
    pub root: CreateRootGenerationPayload,
}

impl NewUser {
    /// Turn a fresh `identity` into a user who signs in with `passphrase`,
    /// and the custody it opens. Slow by design (Argon2id): run it on a
    /// blocking thread.
    pub fn mint(
        username: String,
        identity: &UserCustody,
        passphrase: &str,
    ) -> Result<(Self, UserCustody), CryptoError> {
        let (pubkey, x25519_pubkey) = crate::auth::user_public_keys(identity)?;
        let minted = identity.rotate(passphrase)?;
        let new = NewUser {
            // The database picks the id.
            user: crate::types::User::new(
                0,
                username,
                pubkey,
                x25519_pubkey,
                Vec::new(),
                Vec::new(),
            ),
            root: CreateRootGenerationPayload::of(&minted)
                .ok_or(CryptoError::Malformed("root record"))?,
        };
        Ok((new, minted.custody))
    }
}

/// insert_user wire payload: the new user plus their mesh-key grant
/// (RFC-014 — the grant rides the same tx so membership and all-users
/// access install atomically; induction from the genesis grant).
#[derive(serde::Serialize, serde::Deserialize, Debug, Clone)]
pub struct InsertUserPayload {
    pub new: NewUser,
    pub mesh_grant: hopnet_storage::GroupGrant,
}

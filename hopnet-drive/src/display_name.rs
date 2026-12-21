//! Share display names (RFC-028 Phase 2).
//!
//! A share's file name, readable only by its recipient until accepted: a
//! fresh name key encrypts the name ([`SymKey::encrypt`], stored as
//! `nonce ‖ ciphertext`) and is granted to the recipient under
//! [`WrapDomain::DRIVE_DISPLAY_NAME`], bound to the share id. Shares sealed
//! before the boundary keep the v0 ECIES form, readable through
//! `Custody::open_display_name_v0` until Phase 7.

use hopnet_common::CustomUUID;
use hopnet_crypto::{CryptoError, Custody, Grant, PublicKeyBundle, SymKey, WrapDomain};

const NONCE_LEN: usize = 12;

/// A pending share's sealed display name, in whichever form it was written.
#[derive(Debug, Clone, PartialEq)]
pub enum SealedDisplayName {
    /// From the RFC-028 boundary on: a name key granted to the recipient.
    Granted { grant: Grant, sealed: Vec<u8> },
    /// Before it: v0 ECIES to the recipient's X25519 key.
    V0 {
        ephemeral: Vec<u8>,
        ciphertext: Vec<u8>,
    },
}

/// Seal `name` for `recipient`, bound to the share it names. Returns the
/// name key's grant and `nonce ‖ ciphertext`.
pub fn seal(
    name: &str,
    share_id: &CustomUUID,
    recipient: &PublicKeyBundle,
) -> Result<(Grant, Vec<u8>), CryptoError> {
    let key = SymKey::generate();
    let grant = hopnet_crypto::seal(
        &WrapDomain::DRIVE_DISPLAY_NAME,
        share_id.as_bytes(),
        &key,
        recipient,
    )?;
    let (nonce, ciphertext) = key.encrypt(name.as_bytes())?;
    let mut sealed = Vec::with_capacity(NONCE_LEN + ciphertext.len());
    sealed.extend_from_slice(&nonce);
    sealed.extend_from_slice(&ciphertext);
    Ok((grant, sealed))
}

/// Open a share's display name through the reader's custody.
pub fn open(
    name: &SealedDisplayName,
    share_id: &CustomUUID,
    reader: &dyn Custody,
) -> Result<String, CryptoError> {
    match name {
        SealedDisplayName::Granted { grant, sealed } => {
            let key = reader.open(grant, &WrapDomain::DRIVE_DISPLAY_NAME, share_id.as_bytes())?;
            if sealed.len() < NONCE_LEN {
                return Err(CryptoError::Malformed("display name"));
            }
            let (nonce, ciphertext) = sealed.split_at(NONCE_LEN);
            let nonce: &[u8; NONCE_LEN] = nonce
                .try_into()
                .map_err(|_| CryptoError::Malformed("display name"))?;
            let plain = key.decrypt(nonce, ciphertext)?;
            String::from_utf8(plain).map_err(|_| CryptoError::Malformed("display name"))
        }
        SealedDisplayName::V0 {
            ephemeral,
            ciphertext,
        } => reader.open_display_name_v0(ephemeral, ciphertext),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use hopnet_crypto::UserCustody;

    fn share(n: u8) -> CustomUUID {
        format!("00000000-0000-7000-8000-0000000000{n:02x}")
            .parse()
            .unwrap()
    }

    // Impact: the recipient sees nothing of a pending share but this name;
    // only they may read it, and only for the share it was sealed to.
    // Should: open for the recipient of the share it was sealed for.
    // Should not: open for another reader, or under another share id.
    #[test]
    fn granted_name_opens_only_for_its_recipient_and_share() {
        let bob = UserCustody::from_keychain(&[2; 32]);
        let eve = UserCustody::from_keychain(&[3; 32]);
        let (grant, sealed) = seal("report.pdf", &share(1), &bob.kem_key()).unwrap();
        let name = SealedDisplayName::Granted { grant, sealed };

        assert_eq!(open(&name, &share(1), &bob).unwrap(), "report.pdf");
        assert!(open(&name, &share(1), &eve).is_err());
        assert!(open(&name, &share(2), &bob).is_err());
    }

    // Impact: shares pending across the boundary were sealed v0 and can
    // only be re-sealed by their recipient; they must stay readable.
    // Should: open a v0 name through the legacy path.
    #[test]
    fn v0_name_stays_readable() {
        let bob = UserCustody::from_keychain(&[2; 32]);
        let (ephemeral, ciphertext) =
            hopnet_crypto::seal_display_name_v0("old.txt", &bob.kem_key()).unwrap();
        let name = SealedDisplayName::V0 {
            ephemeral,
            ciphertext,
        };
        assert_eq!(open(&name, &share(1), &bob).unwrap(), "old.txt");
    }
}

//! The mesh key (RFC-014): an X25519 keypair whose private key is granted to
//! every member under [`WrapDomain::BLOB`], bound to an id derived from the
//! mesh public key (FORMAT-FROZEN: every `mesh_key_access` row).

use x25519_dalek::{PublicKey as X25519Public, StaticSecret};

use crate::custody::{Custody, FingerprintScope};
use crate::grant::open_x25519;
use crate::{
    CryptoError, FingerprintKey, Grant, PathCipher, PublicKeyBundle, Sig, SymKey, WrapDomain,
};

const MESH_KEY_ID_CONTEXT: &str = "hopnet-storage mesh_key id v1";

/// The wrap id of mesh-key grants: BLAKE3 over the mesh public key.
pub fn mesh_grant_id(mesh_key: &PublicKeyBundle) -> [u8; 16] {
    let mut id = [0u8; 16];
    let mut hasher = blake3::Hasher::new_derive_key(MESH_KEY_ID_CONTEXT);
    hasher.update(mesh_key.bytes());
    hasher.finalize_xof().fill(&mut id);
    id
}

/// The mesh's private key, held.
pub struct MeshCustody {
    secret: StaticSecret,
}

impl MeshCustody {
    /// Mint the mesh key at genesis and grant it to the first member.
    /// Returns the custody, the mesh public key, and the member's grant.
    pub fn generate_with_grant(
        to: &PublicKeyBundle,
    ) -> Result<(Self, PublicKeyBundle, Grant), CryptoError> {
        let mesh = MeshCustody {
            secret: StaticSecret::from(crate::rng::random_bytes()),
        };
        let public = mesh.public_key();
        let grant = crate::seal(
            &WrapDomain::BLOB,
            &mesh_grant_id(&public),
            &SymKey::from_bytes(mesh.secret.to_bytes()),
            to,
        )?;
        Ok((mesh, public, grant))
    }

    /// Open a member's grant of the mesh key through that member's custody.
    pub fn open(
        member: &dyn Custody,
        grant: &Grant,
        mesh_key: &PublicKeyBundle,
    ) -> Result<Self, CryptoError> {
        let secret = member.open(grant, &WrapDomain::BLOB, &mesh_grant_id(mesh_key))?;
        let mesh = MeshCustody {
            secret: StaticSecret::from(*secret.expose_bytes()),
        };
        if mesh.public_key() != *mesh_key {
            return Err(CryptoError::WrongRecipient);
        }
        Ok(mesh)
    }

    /// The mesh public key (`mesh_key.pubkey`).
    pub fn public_key(&self) -> PublicKeyBundle {
        PublicKeyBundle::x25519_v1(*X25519Public::from(&self.secret).as_bytes())
    }
}

impl Custody for MeshCustody {
    fn kem_key(&self) -> PublicKeyBundle {
        self.public_key()
    }

    fn open(
        &self,
        grant: &Grant,
        domain: &WrapDomain,
        id: &[u8; 16],
    ) -> Result<SymKey, CryptoError> {
        open_x25519(&self.secret, grant, domain, id)
    }

    fn sign(&self, _msg: &[u8]) -> Result<Sig, CryptoError> {
        Err(CryptoError::NotAvailable("signing"))
    }

    fn sig_key(&self) -> Result<PublicKeyBundle, CryptoError> {
        Err(CryptoError::NotAvailable("signing"))
    }

    fn path_cipher(&self) -> Result<PathCipher, CryptoError> {
        Err(CryptoError::NotAvailable("a path cipher"))
    }

    fn fingerprint(&self, _scope: FingerprintScope) -> Result<FingerprintKey, CryptoError> {
        Err(CryptoError::NotAvailable("a fingerprint key"))
    }

    fn open_display_name_v0(&self, _ephemeral: &[u8], _ct: &[u8]) -> Result<String, CryptoError> {
        Err(CryptoError::NotAvailable("display names"))
    }
}

impl std::fmt::Debug for MeshCustody {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "MeshCustody({:?})", self.public_key().key_id())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::UserCustody;

    // Should: hand the first member a grant that opens to the same mesh key,
    // and let that member onboard another by rewrap.
    #[test]
    fn genesis_grant_and_onboarding() {
        let (alice, bob) = (UserCustody::generate(), UserCustody::generate());
        let (mesh, public, grant) = MeshCustody::generate_with_grant(&alice.kem_key()).unwrap();
        assert_eq!(
            MeshCustody::open(&alice, &grant, &public)
                .unwrap()
                .public_key(),
            public
        );

        let to_bob = alice
            .rewrap(
                &grant,
                &WrapDomain::BLOB,
                &mesh_grant_id(&public),
                &bob.kem_key(),
            )
            .unwrap();
        assert_eq!(
            MeshCustody::open(&bob, &to_bob, &public)
                .unwrap()
                .public_key(),
            public
        );

        // The mesh key opens what is sealed to it.
        let key = SymKey::generate();
        let blob = crate::seal(&WrapDomain::BLOB, &[3; 16], &key, &public).unwrap();
        assert_eq!(mesh.open(&blob, &WrapDomain::BLOB, &[3; 16]).unwrap(), key);
    }

    // Should not: accept a grant claimed for a different mesh key.
    #[test]
    fn grant_for_another_mesh_is_refused() {
        let alice = UserCustody::generate();
        let (_, public, grant) = MeshCustody::generate_with_grant(&alice.kem_key()).unwrap();
        let (_, other, _) = MeshCustody::generate_with_grant(&alice.kem_key()).unwrap();
        assert!(MeshCustody::open(&alice, &grant, &other).is_err());
        assert!(MeshCustody::open(&alice, &grant, &public).is_ok());
    }
}

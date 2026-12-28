//! Group keys (RFC-028 §Wraps and Recipients): a key pair whose private half
//! is granted to each member, so that one grant to the group reaches all of
//! them. The mesh key (RFC-014) and each generation of a shared library's
//! key are group keys.

use zeroize::Zeroizing;

use crate::custody::{Custody, FingerprintScope};
use crate::kem::KemSecret;
use crate::{
    CryptoError, FingerprintKey, Grant, KemSuite, KeyId, PathCipher, PublicKeyBundle, Sig, SymKey,
    WrapDomain,
};

const MESH_KEY_ID_CONTEXT: &str = "hopnet-storage mesh_key id v1";
const GROUP_KEY_ID_CONTEXT: &str = "hopnet-crypto group_key id v1";

/// What a group key is for. It fixes how member grants are bound.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum GroupKind {
    /// Every user of the mesh. Its grants keep the binding they had before
    /// group keys (FORMAT-FROZEN: every mesh key grant).
    Mesh,
    /// The members of one shared photo library.
    PhotoLibrary,
}

impl GroupKind {
    /// The domain member grants are sealed under.
    pub fn domain(self) -> WrapDomain {
        match self {
            GroupKind::Mesh => WrapDomain::BLOB,
            GroupKind::PhotoLibrary => WrapDomain::GROUP_KEY,
        }
    }

    /// The id member grants of `group_key` are bound to: BLAKE3 over the
    /// group's public key, so a grant cannot be claimed for another group or
    /// another generation.
    pub fn grant_id(self, group_key: &PublicKeyBundle) -> [u8; 16] {
        let mut id = [0u8; 16];
        let hasher = match self {
            GroupKind::Mesh => {
                let mut h = blake3::Hasher::new_derive_key(MESH_KEY_ID_CONTEXT);
                h.update(group_key.bytes());
                h
            }
            GroupKind::PhotoLibrary => {
                let mut h = blake3::Hasher::new_derive_key(GROUP_KEY_ID_CONTEXT);
                h.update(&group_key.to_bytes());
                h
            }
        };
        hasher.finalize_xof().fill(&mut id);
        id
    }
}

/// A group's private key, held.
#[derive(Clone)]
pub struct GroupCustody {
    kind: GroupKind,
    secret: KemSecret,
    key_id: KeyId,
}

impl GroupCustody {
    /// Mint a group key. Grant it with [`GroupCustody::grant_to`]. `suite` is
    /// the weakest among those it will be granted to ([`KemSuite::weakest`]).
    pub fn generate(kind: GroupKind, suite: KemSuite) -> Self {
        let seed = Zeroizing::new(crate::rng::random_bytes());
        Self::from_seed(kind, suite, &seed)
    }

    fn from_seed(kind: GroupKind, suite: KemSuite, seed: &[u8; 32]) -> Self {
        let secret = KemSecret::from_seed(suite, seed);
        GroupCustody {
            kind,
            key_id: secret.public_key().key_id(),
            secret,
        }
    }

    /// Grant the private key to a member. Refused if their key is of a weaker
    /// suite than the group's: whoever broke it would hold everything sealed
    /// to the group (RFC-028 I9).
    pub fn grant_to(&self, member: &PublicKeyBundle) -> Result<Grant, CryptoError> {
        let public_key = self.public_key();
        if member.suite().kem() < public_key.suite().kem() {
            return Err(CryptoError::WeakerRecipient);
        }
        crate::seal(
            &self.kind.domain(),
            &self.kind.grant_id(&public_key),
            &SymKey::from_bytes(*self.secret.seed()),
            member,
        )
    }

    /// Open a member's grant of `group_key` through that member's custody.
    pub fn open(
        kind: GroupKind,
        member: &dyn Custody,
        grant: &Grant,
        group_key: &PublicKeyBundle,
    ) -> Result<Self, CryptoError> {
        let suite = group_key.suite();
        let suite = suite
            .kem()
            .ok_or(CryptoError::WrongSuiteKind(suite.code()))?;
        let secret = member.open(grant, &kind.domain(), &kind.grant_id(group_key))?;
        let group = Self::from_seed(kind, suite, secret.expose_bytes());
        if group.public_key() != *group_key {
            return Err(CryptoError::WrongRecipient);
        }
        Ok(group)
    }

    /// The group's public key.
    pub fn public_key(&self) -> PublicKeyBundle {
        self.secret.public_key()
    }
}

impl Custody for GroupCustody {
    fn kem_key(&self) -> PublicKeyBundle {
        self.public_key()
    }

    fn open(
        &self,
        grant: &Grant,
        domain: &WrapDomain,
        id: &[u8; 16],
    ) -> Result<SymKey, CryptoError> {
        crate::grant::open(&self.secret, &self.key_id, grant, domain, id)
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

impl std::fmt::Debug for GroupCustody {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "GroupCustody({:?}, {:?})",
            self.kind,
            self.public_key().key_id()
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::UserCustody;

    // Should: hand every member a grant that opens to the same group key,
    // whether granted at the start or rewrapped by a member later.
    #[test]
    fn members_open_the_same_key() {
        for suite in [KemSuite::X25519V1, KemSuite::XWing768V1] {
            for kind in [GroupKind::Mesh, GroupKind::PhotoLibrary] {
                members_of(kind, suite);
            }
        }
    }

    /// A user whose newest key is of `suite`.
    fn member(suite: KemSuite) -> UserCustody {
        let user = UserCustody::generate();
        match suite {
            KemSuite::X25519V1 => user,
            KemSuite::XWing768V1 => user.rotate_for_tests().custody,
        }
    }

    fn members_of(kind: GroupKind, suite: KemSuite) {
        {
            let (alice, bob) = (member(suite), member(suite));
            let group = GroupCustody::generate(kind, suite);
            let public = group.public_key();
            let to_alice = group.grant_to(&alice.kem_key()).unwrap();
            let to_bob = alice
                .rewrap(
                    &to_alice,
                    &kind.domain(),
                    &kind.grant_id(&public),
                    &bob.kem_key(),
                )
                .unwrap();
            let key = SymKey::generate();
            let sealed = crate::seal(&WrapDomain::BLOB, &[3; 16], &key, &public).unwrap();
            for (member, grant) in [(&alice, &to_alice), (&bob, &to_bob)] {
                let held = GroupCustody::open(kind, member, grant, &public).unwrap();
                assert_eq!(held.public_key(), public);
                assert_eq!(
                    held.open(&sealed, &WrapDomain::BLOB, &[3; 16]).unwrap(),
                    key
                );
            }
        }
    }

    // Should not: accept a grant claimed for another group key, or for
    // another kind of group.
    #[test]
    fn grant_for_another_group_is_refused() {
        let alice = UserCustody::generate();
        let library = GroupKind::PhotoLibrary;
        let group = GroupCustody::generate(library, KemSuite::X25519V1);
        let other = GroupCustody::generate(library, KemSuite::X25519V1);
        let grant = group.grant_to(&alice.kem_key()).unwrap();
        let open =
            |kind, key: &GroupCustody| GroupCustody::open(kind, &alice, &grant, &key.public_key());
        assert!(open(library, &group).is_ok());
        assert!(open(library, &other).is_err());
        assert!(open(GroupKind::Mesh, &group).is_err());
    }

    // Impact: every mesh key grant already stored was bound this way.
    // Should: keep the mesh's frozen grant id.
    #[test]
    fn grant_ids_golden() {
        let key = PublicKeyBundle::x25519_v1([9; 32]);
        assert_eq!(
            [
                hex::encode(GroupKind::Mesh.grant_id(&key)),
                hex::encode(GroupKind::PhotoLibrary.grant_id(&key)),
            ],
            [
                "9723a998c707731c0547a61323b183c9",
                "5476f019579c18c29fc42cb467f16201"
            ]
        );
    }

    // Impact: I9. One classical grant of a hybrid group key hands a quantum
    // computer everything sealed to the group.
    // Should: grant a classical group key to anyone.
    // Should not: grant a hybrid one to a classical key.
    #[test]
    fn a_group_key_is_never_granted_under_a_weaker_suite() {
        let (classical, hybrid) = (member(KemSuite::X25519V1), member(KemSuite::XWing768V1));
        for (group, to, expected) in [
            (KemSuite::X25519V1, &classical, true),
            (KemSuite::X25519V1, &hybrid, true),
            (KemSuite::XWing768V1, &hybrid, true),
            (KemSuite::XWing768V1, &classical, false),
        ] {
            let group = GroupCustody::generate(GroupKind::PhotoLibrary, group);
            let grant = group.grant_to(&to.kem_key());
            assert_eq!(grant.is_ok(), expected, "{grant:?}");
        }
    }
}

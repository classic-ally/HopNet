//! A key ring: a user's custody and the group keys granted to them, behind
//! one [`Custody`]. Readers hand it any grant; it finds the key.

use std::collections::HashMap;
use std::sync::{Arc, RwLock, RwLockReadGuard};

use crate::custody::{Custody, FingerprintScope};
use crate::{
    CryptoError, FingerprintKey, Grant, GroupCustody, KeyId, PathCipher, PublicKeyBundle, Sig,
    SymKey, UserCustody, WrapDomain,
};

/// A user's keys and group keys. Signs, and is granted to, as the user.
pub struct KeyRing {
    user: Arc<UserCustody>,
    groups: RwLock<HashMap<KeyId, Arc<GroupCustody>>>,
}

impl KeyRing {
    /// A ring with no group keys yet.
    pub fn new(user: Arc<UserCustody>) -> Self {
        KeyRing {
            user,
            groups: RwLock::new(HashMap::new()),
        }
    }

    /// The user's own custody.
    pub fn user(&self) -> &Arc<UserCustody> {
        &self.user
    }

    /// The group key `id` names, if the ring holds it.
    pub fn group(&self, id: &KeyId) -> Option<Arc<GroupCustody>> {
        self.groups().get(id).cloned()
    }

    /// Hold exactly `groups` from now on.
    pub fn set_groups(&self, groups: impl IntoIterator<Item = GroupCustody>) {
        let groups = groups
            .into_iter()
            .map(|g| (g.public_key().key_id(), Arc::new(g)))
            .collect();
        *self.groups.write().unwrap_or_else(|e| e.into_inner()) = groups;
    }

    fn groups(&self) -> RwLockReadGuard<'_, HashMap<KeyId, Arc<GroupCustody>>> {
        self.groups.read().unwrap_or_else(|e| e.into_inner())
    }
}

impl Custody for KeyRing {
    fn kem_key(&self) -> PublicKeyBundle {
        self.user.kem_key()
    }

    /// The user's keys, newest first, then the group keys.
    fn key_ids(&self) -> Vec<KeyId> {
        let mut ids = self.user.key_ids();
        ids.extend(self.groups().keys());
        ids
    }

    fn open(
        &self,
        grant: &Grant,
        domain: &WrapDomain,
        id: &[u8; 16],
    ) -> Result<SymKey, CryptoError> {
        match self.group(&grant.recipient()) {
            Some(group) => Custody::open(&*group, grant, domain, id),
            None => self.user.open(grant, domain, id),
        }
    }

    fn sign(&self, msg: &[u8]) -> Result<Sig, CryptoError> {
        self.user.sign(msg)
    }

    fn sig_key(&self) -> Result<PublicKeyBundle, CryptoError> {
        Ok(self.user.sig_key())
    }

    fn path_cipher(&self) -> Result<PathCipher, CryptoError> {
        self.user.path_cipher()
    }

    fn fingerprint(&self, scope: FingerprintScope) -> Result<FingerprintKey, CryptoError> {
        self.user.fingerprint(scope)
    }

    fn open_display_name_v0(&self, ephemeral: &[u8], ct: &[u8]) -> Result<String, CryptoError> {
        self.user.open_display_name_v0(ephemeral, ct)
    }
}

impl std::fmt::Debug for KeyRing {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "KeyRing({:?}, {} groups)",
            self.user,
            self.groups().len()
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{GroupKind, KemSuite};

    // Should: open grants to the user and to each group it holds, and stay
    // the user for sealing and signing.
    // Should not: open a grant to a group it no longer holds.
    #[test]
    fn opens_through_whichever_key_fits() {
        let user = Arc::new(UserCustody::generate());
        let ring = KeyRing::new(user.clone());
        let group = GroupCustody::generate(GroupKind::PhotoLibrary, KemSuite::XWing768V1);
        let key = SymKey::generate();
        let seal = |to| crate::seal(&WrapDomain::BLOB, &[1; 16], &key, to).unwrap();
        let (own, shared) = (seal(&user.kem_key()), seal(&group.public_key()));
        let open = |grant| Custody::open(&ring, grant, &WrapDomain::BLOB, &[1; 16]);

        assert_eq!(open(&own).unwrap(), key);
        assert_eq!(open(&shared), Err(CryptoError::WrongRecipient));
        ring.set_groups([group.clone()]);
        assert_eq!(open(&shared).unwrap(), key);
        assert_eq!(
            ring.key_ids(),
            [user.kem_key().key_id(), group.public_key().key_id()]
        );
        assert_eq!(ring.kem_key(), user.kem_key());
        assert_eq!(Custody::sig_key(&ring).unwrap(), user.sig_key());
        ring.set_groups([]);
        assert_eq!(open(&shared), Err(CryptoError::WrongRecipient));
    }
}

//! A user's custody (RFC-028 §Root Generations): the newest root's keys, the
//! older roots grants may still be addressed to, and the path and
//! fingerprint keys that index the user's data.

use zeroize::Zeroizing;

use crate::custody::{Custody, FingerprintScope};
use crate::grant::{open, open_display_name};
use crate::kem::KemSecret;
use crate::root::{Carried, Root, RootKeys, passphrase_kib};
use crate::{
    CryptoError, FingerprintKey, Grant, KemSuite, KeyCommitment, KeyId, PassphraseWrap, PathCipher,
    PublicKeyBundle, RootRecord, Sig, SymKey, WrapDomain,
};

/// A user's keys: one generation or several.
pub struct UserCustody {
    root: Root,
    /// Newest first; never empty. Each with the id of its KEM key.
    keys: Vec<(KeyId, RootKeys)>,
    carried: Carried,
}

/// A generation minted by [`UserCustody::rotate`]: what its transaction
/// stores, and the custody it unlocks to.
pub struct NewGeneration {
    /// The user's custody from this generation on. Still opens what was
    /// sealed to the older ones.
    pub custody: UserCustody,
    /// The new root under the new passphrase.
    pub passphrase_wrap: Vec<u8>,
    /// The new generation's record.
    pub record: RootRecord,
}

impl UserCustody {
    /// A new user: a fresh identity key.
    pub fn generate() -> Self {
        Self::from_identity(Root::identity())
    }

    fn from_identity(root: Root) -> Self {
        let keys = root.identity_keys();
        UserCustody {
            keys: vec![(keys.kem_key().key_id(), keys)],
            carried: root.identity_carried(),
            root,
        }
    }

    /// Turn an unlocked root into the user's custody. `records` holds the
    /// record of every generation from 1 to the root's own, in any order;
    /// generation 0 needs none. Roots that retired stay out of reach.
    pub fn unlock(root: Root, records: &[RootRecord]) -> Result<Self, CryptoError> {
        if root.generation == 0 {
            return Ok(Self::from_identity(root));
        }
        let record = |generation: u32| {
            records
                .iter()
                .find(|r| r.generation == generation)
                .ok_or(CryptoError::Malformed("root record"))
        };
        let own = record(root.generation)?;
        let carried = root.open_carried(&own.carried)?;
        let newest = root.keys(own.kem);
        let mut keys = vec![(newest.kem_key().key_id(), newest)];
        let mut sealed = own.previous_root.as_deref();
        let mut previous: Option<Root> = None;
        while let Some(bytes) = sealed {
            let older = previous.as_ref().unwrap_or(&root).open_previous(bytes)?;
            let (pair, next) = match older.generation {
                0 => (older.identity_keys(), None),
                g => {
                    let record = record(g)?;
                    (older.keys(record.kem), record.previous_root.as_deref())
                }
            };
            keys.push((pair.kem_key().key_id(), pair));
            sealed = next;
            previous = Some(older);
        }
        Ok(UserCustody {
            root,
            keys,
            carried,
        })
    }

    /// Unlock generation 0 with the user's passphrase
    /// (`users.encrypted_privkey`, `users.key_salt`).
    pub fn from_passphrase(
        encrypted: &[u8],
        salt: &[u8],
        passphrase: &str,
    ) -> Result<Self, CryptoError> {
        Root::from_identity_passphrase(encrypted, salt, passphrase).map(Self::from_identity)
    }

    /// Wrap the identity key under a passphrase, with a fresh salt. A new
    /// user only: a later generation is wrapped as it is minted
    /// ([`UserCustody::rotate`]).
    pub fn wrap_for_passphrase(&self, passphrase: &str) -> Result<PassphraseWrap, CryptoError> {
        if self.root.generation != 0 {
            return Err(CryptoError::NotAvailable("an identity key wrap"));
        }
        self.root
            .wrap_identity_for_passphrase(passphrase, passphrase_kib())
    }

    /// Mint the next generation under `passphrase` (RFC-028 I5). Nothing
    /// about this custody changes; the caller switches to the new one once
    /// its transaction has committed. Its KEM key is hybrid, whatever the
    /// older ones are.
    pub fn rotate(&self, passphrase: &str) -> Result<NewGeneration, CryptoError> {
        self.rotate_with(passphrase, passphrase_kib(), KemSuite::XWing768V1)
    }

    fn rotate_with(
        &self,
        passphrase: &str,
        kib: u32,
        kem: KemSuite,
    ) -> Result<NewGeneration, CryptoError> {
        let generation = self
            .root
            .generation
            .checked_add(1)
            .ok_or(CryptoError::Malformed("root generation"))?;
        let root = Root::fresh(generation);
        let record = RootRecord {
            generation,
            kem,
            carried: root.seal_carried(&self.carried)?,
            previous_root: Some(root.seal_previous(&self.root)?),
        };
        let newest = root.keys(kem);
        let mut keys = vec![(newest.kem_key().key_id(), newest)];
        keys.extend(self.keys.iter().cloned());
        Ok(NewGeneration {
            passphrase_wrap: root.wrap_for_passphrase(passphrase, kib)?,
            record,
            custody: UserCustody {
                root,
                keys,
                carried: self.carried.clone(),
            },
        })
    }

    /// The next generation, with cheap Argon2.
    #[cfg(test)]
    pub(crate) fn rotate_for_tests(&self) -> NewGeneration {
        self.rotate_with("words", 64, KemSuite::XWing768V1).unwrap()
    }

    /// The newest generation this custody holds.
    pub fn generation(&self) -> u32 {
        self.root.generation
    }

    /// Wrap the newest root for a device: `nonce (12) ‖ ciphertext (48)`,
    /// stored with [`UserCustody::generation`].
    pub fn wrap_for_device(&self, device_secret: &[u8]) -> Result<Vec<u8>, CryptoError> {
        self.root.wrap_for_device(device_secret)
    }

    /// Generation 0 from its identity key.
    pub fn from_keychain(secret: &[u8; 32]) -> Self {
        Self::from_identity(Root::from_keychain(0, secret))
    }

    /// The newest root, for the macOS keychain, stored with
    /// [`UserCustody::generation`]: the one sanctioned exit (RFC-028 I3).
    pub fn keychain_secret(&self) -> Zeroizing<[u8; 32]> {
        self.root.secret.clone()
    }

    /// The key signatures verify under.
    pub fn sig_key(&self) -> PublicKeyBundle {
        self.newest().sig_key()
    }

    /// The commitment to what the newest generation will sign with (RFC-028
    /// Phase 4b). None = it has no post-quantum keys worth committing to.
    /// Generates an ML-DSA key pair each time.
    pub fn key_commitment(&self) -> Option<KeyCommitment> {
        self.root.key_commitment(self.newest())
    }

    fn newest(&self) -> &RootKeys {
        &self.keys[0].1
    }
}

impl Custody for UserCustody {
    /// The newest generation's: new grants go to it.
    fn kem_key(&self) -> PublicKeyBundle {
        self.newest().kem_key()
    }

    fn key_ids(&self) -> Vec<KeyId> {
        self.keys.iter().map(|(id, _)| *id).collect()
    }

    fn open(
        &self,
        grant: &Grant,
        domain: &WrapDomain,
        id: &[u8; 16],
    ) -> Result<SymKey, CryptoError> {
        let (own, pair) = self
            .keys
            .iter()
            .find(|(key_id, _)| *key_id == grant.recipient())
            .ok_or(CryptoError::WrongRecipient)?;
        open(&pair.kem, own, grant, domain, id)
    }

    fn sign(&self, msg: &[u8]) -> Result<Sig, CryptoError> {
        Ok(crate::sig::sign_ed25519(&self.newest().signing, msg))
    }

    fn sig_key(&self) -> Result<PublicKeyBundle, CryptoError> {
        Ok(UserCustody::sig_key(self))
    }

    fn path_cipher(&self) -> Result<PathCipher, CryptoError> {
        Ok(self.carried.path_cipher())
    }

    fn fingerprint(&self, scope: FingerprintScope) -> Result<FingerprintKey, CryptoError> {
        match scope {
            FingerprintScope::PhotosPersonal => Ok(self.carried.photos_fingerprint()),
        }
    }

    /// v0 names do not say which key they were sealed to, so every held one
    /// is tried.
    fn open_display_name_v0(&self, ephemeral: &[u8], ct: &[u8]) -> Result<String, CryptoError> {
        let mut last = CryptoError::WrongRecipient;
        for (_, pair) in &self.keys {
            let KemSecret::X25519(secret) = &pair.kem else {
                continue; // names have not been sealed this way since Phase 2
            };
            match open_display_name(secret, ephemeral, ct) {
                Err(CryptoError::Decrypt) => last = CryptoError::Decrypt,
                other => return other,
            }
        }
        Err(last)
    }
}

impl std::fmt::Debug for UserCustody {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "UserCustody(generation {}, {:?})",
            self.root.generation, self.keys[0].0
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{WrapDomain, seal, verify};

    fn user() -> UserCustody {
        UserCustody::from_keychain(&[42; 32])
    }

    // Impact: every user's X25519 key, path cipher and photo fingerprints
    // derive from the identity key under these contexts; a drift locks a
    // user out of every grant, path and dedupe row they have.
    // Should: derive the frozen public keys from a fixed identity key.
    #[test]
    fn generation_0_derivations_golden() {
        let u = user();
        let derived = [
            hex::encode(u.kem_key().as_legacy_bytes().unwrap()),
            hex::encode(u.sig_key().as_legacy_bytes().unwrap()),
            u.path_cipher()
                .unwrap()
                .encrypt_segment("Documents")
                .unwrap(),
            hex::encode(
                u.fingerprint(FingerprintScope::PhotosPersonal)
                    .unwrap()
                    .hash(b"cloud-id"),
            ),
        ];
        assert_eq!(
            derived,
            [
                "b7dbc1351e13de45e038891c783a65358417a0de43b18703b2a81b5c2ab75f35",
                "197f6b23e16c8532c6abc838facd5ea789be0c76b2920334039bfa8b3d368d61",
                "222f958f1c917adc7f536c99d73e4926c8f3611f111c5c2fe4",
                "bd045f30d2d0b897a1b15d88683fca9ff17baa04b98ece948c230fce90da10a6",
            ]
        );
    }

    // Should: unlock with the passphrase it was wrapped under, to the same
    // keys.
    // Should not: unlock with another passphrase.
    #[test]
    fn passphrase_wrap_round_trip() {
        let u = user();
        let wrap = u
            .root
            .wrap_identity_for_passphrase("correct horse", 64)
            .unwrap();
        assert_eq!(wrap.encrypted.len(), 60);
        assert_eq!(wrap.salt.len(), 16);
        let back =
            Root::from_identity_passphrase_with(&wrap.encrypted, &wrap.salt, "correct horse", 64)
                .map(UserCustody::from_identity)
                .unwrap();
        assert_eq!(back.sig_key(), u.sig_key());
        assert_eq!(
            Root::from_identity_passphrase_with(&wrap.encrypted, &wrap.salt, "wrong", 64)
                .unwrap_err(),
            CryptoError::Decrypt
        );
    }

    // Should: unlock with the device secret it was wrapped for, to 60 bytes.
    // Should not: unlock with another device's secret or a truncated wrap.
    #[test]
    fn device_wrap_round_trip() {
        let u = user();
        let wrapped = u.wrap_for_device(&[7; 32]).unwrap();
        assert_eq!(wrapped.len(), 60);
        assert_eq!(
            Root::from_device_wrap(0, &[7; 32], &wrapped)
                .map(UserCustody::from_identity)
                .unwrap()
                .sig_key(),
            u.sig_key()
        );
        assert_eq!(
            Root::from_device_wrap(0, &[8; 32], &wrapped).unwrap_err(),
            CryptoError::Decrypt
        );
        assert_eq!(
            Root::from_device_wrap(0, &[7; 32], &wrapped[..11]).unwrap_err(),
            CryptoError::Malformed("wrapped identity key")
        );
    }

    // Should: open grants sealed to its KEM key, and rewrap them to another
    // user.
    #[test]
    fn open_and_rewrap() {
        let (alice, bob) = (user(), UserCustody::generate());
        let key = SymKey::generate();
        let grant = seal(
            &WrapDomain::PHOTO_METADATA,
            &[1; 16],
            &key,
            &alice.kem_key(),
        )
        .unwrap();
        assert_eq!(alice.key_ids(), vec![alice.kem_key().key_id()]);
        assert_eq!(
            alice
                .open(&grant, &WrapDomain::PHOTO_METADATA, &[1; 16])
                .unwrap(),
            key
        );
        let to_bob = alice
            .rewrap(
                &grant,
                &WrapDomain::PHOTO_METADATA,
                &[1; 16],
                &bob.kem_key(),
            )
            .unwrap();
        assert_eq!(
            bob.open(&to_bob, &WrapDomain::PHOTO_METADATA, &[1; 16])
                .unwrap(),
            key
        );
        assert_eq!(
            alice.open(&to_bob, &WrapDomain::PHOTO_METADATA, &[1; 16]),
            Err(CryptoError::WrongRecipient)
        );
    }

    // Should: sign so that its own signing key verifies, strictly.
    #[test]
    fn signs_verifiably() {
        let u = user();
        let sig = u.sign(b"tx").unwrap();
        assert_eq!(verify(&u.sig_key(), b"tx", &sig), Ok(()));
    }

    // Should: open a display name sealed to its KEM key.
    #[test]
    fn opens_display_names() {
        let u = user();
        let (ephemeral, ct) = crate::seal_display_name_v0("notes.txt", &u.kem_key()).unwrap();
        assert_eq!(
            u.open_display_name_v0(&ephemeral, &ct).unwrap(),
            "notes.txt"
        );
    }

    /// `custody` rotated to `passphrase`, with cheap Argon2.
    fn rotated(custody: &UserCustody, passphrase: &str) -> NewGeneration {
        custody
            .rotate_with(passphrase, 64, KemSuite::XWing768V1)
            .unwrap()
    }

    fn sealed_to(custody: &UserCustody, key: &SymKey) -> Grant {
        seal(&WrapDomain::BLOB, &[1; 16], key, &custody.kem_key()).unwrap()
    }

    // Impact: a rotation that lost an older key would lose everything still
    // sealed to it.
    // Should: open, from the new passphrase and the stored records alone,
    // what was sealed to every generation, and seal and sign with the newest.
    // Should: keep the paths and fingerprints of generation 0.
    #[test]
    fn a_new_generation_opens_everything_older() {
        let zero = user();
        // As 2026.12.3 made them: still classical.
        let one = zero.rotate_with("one", 64, KemSuite::X25519V1).unwrap();
        let two = rotated(&one.custody, "two");
        let records = [one.record.clone(), two.record.clone()];
        let back = UserCustody::unlock(
            Root::from_passphrase(2, &two.passphrase_wrap, "two").unwrap(),
            &records,
        )
        .unwrap();

        assert_eq!(back.generation(), 2);
        assert_eq!(
            KemSuite::weakest([&back.kem_key()]),
            Some(KemSuite::XWing768V1)
        );
        assert_eq!(
            KemSuite::weakest([&one.custody.kem_key()]),
            Some(KemSuite::X25519V1)
        );
        assert_eq!(back.kem_key(), two.custody.kem_key());
        assert_eq!(back.sig_key(), two.custody.sig_key());
        assert_eq!(
            back.key_ids(),
            [&two.custody, &one.custody, &zero].map(|c| c.kem_key().key_id())
        );
        for custody in [&zero, &one.custody, &two.custody] {
            let key = SymKey::generate();
            let grant = sealed_to(custody, &key);
            assert_eq!(back.open(&grant, &WrapDomain::BLOB, &[1; 16]).unwrap(), key);
        }
        let segment = |c: &UserCustody| c.path_cipher().unwrap().encrypt_segment("a").unwrap();
        assert_eq!(segment(&back), segment(&zero));
        let print = |c: &UserCustody| {
            c.fingerprint(FingerprintScope::PhotosPersonal)
                .unwrap()
                .hash(b"id")
        };
        assert_eq!(print(&back), print(&zero));
        let (ephemeral, ct) = crate::seal_display_name_v0("notes.txt", &zero.kem_key()).unwrap();
        assert_eq!(
            back.open_display_name_v0(&ephemeral, &ct).unwrap(),
            "notes.txt"
        );
    }

    // Impact: I5. Whoever holds an old passphrase or device secret must gain
    // nothing from the rows a rotation adds.
    // Should not: open the new generation with an older root, passphrase or
    // device wrap, or derive its keys from an older root.
    #[test]
    fn an_older_secret_opens_nothing_newer() {
        let zero = user();
        let one = rotated(&zero, "one");
        let device = zero.wrap_for_device(&[7; 32]).unwrap();
        for old in [
            Root::from_keychain(0, &zero.keychain_secret()),
            Root::from_device_wrap(0, &[7; 32], &device).unwrap(),
        ] {
            let mut claimed = old;
            claimed.generation = 1;
            assert_eq!(
                UserCustody::unlock(claimed, std::slice::from_ref(&one.record)).unwrap_err(),
                CryptoError::Decrypt
            );
        }
        assert_eq!(
            Root::from_passphrase(1, &one.passphrase_wrap, "correct horse").unwrap_err(),
            CryptoError::Decrypt
        );
        let grant = sealed_to(&one.custody, &SymKey::generate());
        assert_eq!(
            zero.open(&grant, &WrapDomain::BLOB, &[1; 16]),
            Err(CryptoError::WrongRecipient)
        );
    }

    // Should: leave a retired root out of the custody and still unlock.
    #[test]
    fn a_retired_root_is_out_of_reach() {
        let zero = user();
        let one = rotated(&zero, "one");
        let mut record = one.record;
        record.previous_root = None;
        let back = UserCustody::unlock(
            Root::from_passphrase(1, &one.passphrase_wrap, "one").unwrap(),
            &[record],
        )
        .unwrap();
        assert_eq!(back.key_ids(), [one.custody.kem_key().key_id()]);
        assert!(
            back.open(
                &sealed_to(&zero, &SymKey::generate()),
                &WrapDomain::BLOB,
                &[1; 16]
            )
            .is_err()
        );
    }

    // Should not: accept a record of another generation, its two sealed
    // values swapped, a missing record, or a wrap claimed for another
    // generation.
    #[test]
    fn records_are_bound_to_their_generation_and_role() {
        let zero = user();
        let one = rotated(&zero, "one");
        let two = rotated(&one.custody, "two");
        let root = |generation| Root::from_passphrase(generation, &two.passphrase_wrap, "two");
        assert_eq!(root(1).unwrap_err(), CryptoError::Decrypt);

        let unlock = |records: &[RootRecord]| UserCustody::unlock(root(2).unwrap(), records);
        assert!(unlock(&[one.record.clone(), two.record.clone()]).is_ok());
        assert!(unlock(std::slice::from_ref(&two.record)).is_err());
        let mut swapped = two.record.clone();
        swapped.previous_root = Some(std::mem::take(&mut swapped.carried));
        swapped.carried = two.record.previous_root.clone().unwrap();
        assert!(unlock(&[one.record.clone(), swapped]).is_err());
        let mut foreign = one.record.clone();
        foreign.generation = 2;
        assert!(unlock(&[one.record, foreign]).is_err());
    }

    // Impact: the row picks the cost of its own derivation; a node must not
    // be made to allocate whatever a row asks for.
    // Should not: accept a wrap with an unknown format, a wrong length, or
    // parameters past the bounds.
    #[test]
    fn passphrase_wrap_header_is_checked() {
        let wrap = rotated(&user(), "one").passphrase_wrap;
        assert_eq!(wrap.len(), 89);
        assert_eq!(wrap[0], 1);
        let refused = |wrap: &[u8]| Root::from_passphrase(1, wrap, "one").unwrap_err();
        let malformed = CryptoError::Malformed("passphrase wrap");
        assert_eq!(refused(&wrap[..88]), malformed);
        let with = |at: usize, value: u8| {
            let mut w = wrap.clone();
            w[at] = value;
            w
        };
        assert_eq!(refused(&with(0, 2)), malformed);
        assert_eq!(refused(&with(1, 0xFF)), malformed);
        assert_eq!(refused(&with(5, 0xFF)), malformed);
        assert_eq!(refused(&with(9, 0xFF)), malformed);
        // Within bounds but not what it was sealed with.
        assert_eq!(refused(&with(4, 65)), CryptoError::Decrypt);
    }

    // Impact: every key a rotated user holds derives under these contexts.
    // Should: derive the frozen public keys from a fixed later root.
    #[test]
    fn later_generation_derivations_golden() {
        let root = Root::from_keychain(1, &[42; 32]);
        let keys = root.keys(KemSuite::X25519V1);
        let hybrid = root.keys(KemSuite::XWing768V1);
        assert_eq!(hybrid.sig_key(), keys.sig_key());
        assert_eq!(
            [
                hex::encode(keys.kem_key().as_legacy_bytes().unwrap()),
                hex::encode(keys.sig_key().as_legacy_bytes().unwrap()),
                hybrid.kem_key().key_id().to_string(),
            ],
            [
                "62da229df8f7d8b8026469d34a167cb5b5dacb10c682d114de64f126cbf43975",
                "fa05778c975f707d81a3df1335db0e6e3a156984092b77f98eb03f0990923a34",
                "a5722a3ff3124c4b237fe0b00605896262dd8d18ac9a837243e13d6c643ed9bc"
            ]
        );
    }
}

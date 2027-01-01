//! Commitments to the post-quantum keys a user or a node will sign with
//! (RFC-028 §Root Generations, Phase 4b).
//!
//! Once Ed25519 can be forged, a key announced under an Ed25519 signature
//! proves nothing. So everybody publishes the hash of their hybrid public keys
//! while it still does, and can show the keys themselves later. Nothing signs
//! with them yet.
//!
//! The derivations and the hash are FORMAT-FROZEN once released: a changed
//! byte leaves every recorded commitment without a key that matches it.

use libcrux_ml_dsa::ml_dsa_65;
use zeroize::Zeroizing;

use crate::kem::KemSecret;
use crate::suite::split_suite;
use crate::{CryptoError, KemSuite, PublicKeyBundle, SigSuite, Suite};

const COMMITMENT_CONTEXT: &str = "hopnet-crypto key_commitment v1";
const NODE_MLDSA_CONTEXT: &str = "hopnet-crypto node mldsa65 v1";
const NODE_XWING_CONTEXT: &str = "hopnet-crypto node xwing768 v1";

const ML_DSA_PK: usize = 1952;
const ED25519_PK: usize = 32;
/// Length of an Ed25519 + ML-DSA-65 public key.
pub(crate) const HYBRID_SIG_KEY_LEN: usize = ED25519_PK + ML_DSA_PK;

const HASH_LEN: usize = 32;

/// The hash of a hybrid signing key and a hybrid KEM key, with the suites of
/// both.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct KeyCommitment {
    sig: SigSuite,
    kem: KemSuite,
    hash: [u8; HASH_LEN],
}

impl KeyCommitment {
    /// Commit to two public keys. None = one is not of its kind.
    fn to(sig: &PublicKeyBundle, kem: &PublicKeyBundle) -> Option<Self> {
        let suites = (sig.suite().sig()?, kem.suite().kem()?);
        let mut hasher = blake3::Hasher::new_derive_key(COMMITMENT_CONTEXT);
        // Each starts with its suite, which fixes its length.
        hasher.update(&sig.to_bytes());
        hasher.update(&kem.to_bytes());
        Some(KeyCommitment {
            sig: suites.0,
            kem: suites.1,
            hash: *hasher.finalize().as_bytes(),
        })
    }

    /// Whether both keys it names are hybrid.
    pub fn is_post_quantum(&self) -> bool {
        self.sig == SigSuite::Ed25519MlDsa65V1 && self.kem == KemSuite::XWing768V1
    }

    /// Canonical encoding: `signature suite (u16 BE) ‖ KEM suite (u16 BE) ‖
    /// hash`.
    pub fn to_bytes(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(4 + HASH_LEN);
        out.extend_from_slice(&Suite::from(self.sig).code().to_be_bytes());
        out.extend_from_slice(&Suite::from(self.kem).code().to_be_bytes());
        out.extend_from_slice(&self.hash);
        out
    }

    /// Decode the canonical encoding.
    pub fn from_bytes(bytes: &[u8]) -> Result<Self, CryptoError> {
        const WHAT: &str = "key commitment";
        let (sig, rest) = split_suite(bytes, WHAT)?;
        let (kem, hash) = split_suite(rest, WHAT)?;
        match (sig.sig(), kem.kem(), hash.try_into()) {
            (Some(sig), Some(kem), Ok(hash)) => Ok(KeyCommitment { sig, kem, hash }),
            _ => Err(CryptoError::Malformed(WHAT)),
        }
    }
}

impl std::fmt::Debug for KeyCommitment {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let hash = &hex::encode(self.hash)[..16];
        write!(f, "KeyCommitment({:?}, {:?}, {hash})", self.sig, self.kem)
    }
}

/// The public half of the ML-DSA-65 key pair `seed` expands to.
fn ml_dsa_public(seed: &[u8; 32]) -> [u8; ML_DSA_PK] {
    let pair = ml_dsa_65::generate_key_pair(*seed);
    *pair.verification_key.as_ref()
}

/// Commit to the signing key made of `ed25519` and the ML-DSA-65 key of
/// `ml_dsa_seed`, and to `kem`.
pub(crate) fn commit(
    ed25519: &[u8; ED25519_PK],
    ml_dsa_seed: &[u8; 32],
    kem: &PublicKeyBundle,
) -> Option<KeyCommitment> {
    let mut key = [0; HYBRID_SIG_KEY_LEN];
    key[..ED25519_PK].copy_from_slice(ed25519);
    key[ED25519_PK..].copy_from_slice(&ml_dsa_public(ml_dsa_seed));
    KeyCommitment::to(&PublicKeyBundle::ed25519_mldsa65_v1(&key), kem)
}

/// A node's commitment, from the 32-byte seed of its Ed25519 key. Whoever
/// breaks that key learns the scalar it signs with, not the seed the scalar
/// was hashed from, so the keys derived here stay out of reach.
pub fn node_key_commitment(seed: &[u8; 32]) -> KeyCommitment {
    let derive = |context: &str| {
        let mut hasher = blake3::Hasher::new_derive_key(context);
        hasher.update(seed);
        Zeroizing::new(*hasher.finalize().as_bytes())
    };
    let ed25519 = ed25519_dalek::SigningKey::from_bytes(seed).verifying_key();
    let kem = KemSecret::from_seed(KemSuite::XWing768V1, &derive(NODE_XWING_CONTEXT));
    commit(
        &ed25519.to_bytes(),
        &derive(NODE_MLDSA_CONTEXT),
        &kem.public_key(),
    )
    .expect("a signing key and a KEM key")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Custody, UserCustody};

    #[derive(serde::Deserialize)]
    struct KeyGenCase {
        seed: String,
        pk: String,
    }

    fn rustcrypto_public(seed: &[u8; 32]) -> Vec<u8> {
        use ml_dsa::Keypair;
        ml_dsa::SigningKey::<ml_dsa::MlDsa65>::from_seed(&(*seed).into())
            .verifying_key()
            .encode()
            .to_vec()
    }

    // Impact: the keys are shown years after they were committed to, maybe by
    // another library; a key generation that is not FIPS 204's could not be
    // repeated then.
    // Should: generate NIST's ML-DSA-65 public keys from their seeds.
    #[test]
    fn ml_dsa_key_generation_matches_nist() {
        let cases: Vec<KeyGenCase> =
            serde_json::from_str(include_str!("../tests/mldsa/keygen-65.json")).unwrap();
        assert_eq!(cases.len(), 5);
        for case in cases {
            let seed: [u8; 32] = hex::decode(case.seed).unwrap().try_into().unwrap();
            assert_eq!(hex::encode(ml_dsa_public(&seed)), case.pk);
        }
    }

    // Should: generate the public keys an independent implementation does.
    #[test]
    fn ml_dsa_key_generation_matches_rustcrypto() {
        for _ in 0..20 {
            let seed: [u8; 32] = crate::rng::random_bytes();
            assert_eq!(ml_dsa_public(&seed).to_vec(), rustcrypto_public(&seed));
        }
    }

    // Impact: a commitment is recorded once and for good; a drift in any
    // derivation leaves its owner without the keys it names.
    // Should: commit to the keys frozen here, for a node key and for a root.
    #[test]
    fn commitments_golden() {
        let root = crate::Root::from_keychain(1, &[42; 32]);
        let keys = root.keys(KemSuite::XWing768V1);
        assert_eq!(
            hex::encode(node_key_commitment(&[42; 32]).to_bytes()),
            "0003000211089ba8653a7f67dd055c7a0180489af5b296954482a549b0c6b86ea71be410"
        );
        assert_eq!(
            hex::encode(root.key_commitment(&keys).unwrap().to_bytes()),
            "00030002b5fbe2d54ca1ab1753a6be3e7af029055fa99d858c2067f4b3d063062d210d9d"
        );
    }

    // Should: commit to the very keys the user signs and is sealed to with.
    #[test]
    fn a_user_commits_to_their_own_keys() {
        let user = UserCustody::from_keychain(&[42; 32])
            .rotate_for_tests()
            .custody;
        let commitment = user.key_commitment().unwrap();
        let ml_dsa = crate::Root::from_keychain(1, &user.keychain_secret()).ml_dsa_seed();
        let sig_key = user.sig_key();
        assert_eq!(
            commit(sig_key.as_legacy_bytes().unwrap(), &ml_dsa, &user.kem_key()),
            Some(commitment)
        );
        assert!(commitment.is_post_quantum());
    }

    // Should: commit to other keys after each passphrase change, and to the
    // same ones each time it is asked.
    #[test]
    fn each_generation_has_its_own_commitment() {
        let first = UserCustody::from_keychain(&[42; 32])
            .rotate_for_tests()
            .custody;
        let second = first.rotate_for_tests().custody;
        assert_eq!(first.key_commitment(), first.key_commitment());
        assert_ne!(first.key_commitment(), second.key_commitment());
    }

    // Impact: generation 0's root may be open to whoever copied its passphrase
    // wrap, so keys derived from it would prove nothing.
    // Should not: commit for generation 0, or for a later one whose KEM key is
    // not hybrid.
    #[test]
    fn classical_generations_do_not_commit() {
        assert_eq!(UserCustody::from_keychain(&[42; 32]).key_commitment(), None);
        let root = crate::Root::from_keychain(1, &[42; 32]);
        assert_eq!(root.key_commitment(&root.keys(KemSuite::X25519V1)), None);
    }

    // Should: read back what it wrote.
    // Should not: accept another length, suites of the wrong kind or order, or
    // a suite nobody registered.
    #[test]
    fn encoding() {
        let commitment = node_key_commitment(&[1; 32]);
        let bytes = commitment.to_bytes();
        assert_eq!(bytes.len(), 36);
        assert_eq!(bytes[..4], [0, 3, 0, 2]);
        assert_eq!(KeyCommitment::from_bytes(&bytes), Ok(commitment));

        let with = |suites: [u8; 4]| {
            let mut bytes = bytes.clone();
            bytes[..4].copy_from_slice(&suites);
            KeyCommitment::from_bytes(&bytes)
        };
        assert!(with([0, 2, 0, 3]).is_err());
        assert!(with([0, 3, 0, 3]).is_err());
        assert_eq!(with([0, 3, 0, 9]), Err(CryptoError::UnknownSuite(9)));
        assert!(KeyCommitment::from_bytes(&bytes[..35]).is_err());
        assert!(KeyCommitment::from_bytes(&[&bytes[..], &[0]].concat()).is_err());
        assert!(KeyCommitment::from_bytes(&[]).is_err());
        // Classical suites decode, and do not pass for hybrid ones.
        assert!(!with([0, 1, 0, 0]).unwrap().is_post_quantum());
        assert!(!with([0, 3, 0, 0]).unwrap().is_post_quantum());
    }
}

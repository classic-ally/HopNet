//! X-Wing (draft-connolly-cfrg-xwing-kem-11): X25519 and ML-KEM-768 combined
//! so that a secret stays safe while either of the two does.
//!
//! - A decapsulation key is a 32-byte seed; both key pairs expand from it.
//! - Public key: `ML-KEM-768 key (1184) ‖ X25519 key (32)`.
//! - Ciphertext: `ML-KEM-768 ciphertext (1088) ‖ X25519 ephemeral (32)`.
//! - Shared secret: SHA3-256 over both secrets, the X25519 ciphertext and
//!   key, and a label.
//!
//! Composed here from libcrux's verified ML-KEM and SHA-3 and the X25519 the
//! rest of the crate uses.

use libcrux_ml_kem::mlkem768::{self, MlKem768Ciphertext, MlKem768PrivateKey, MlKem768PublicKey};
use x25519_dalek::{PublicKey as X25519Public, StaticSecret};
use zeroize::Zeroizing;

use crate::CryptoError;

const ML_KEM_PK: usize = 1184;
const ML_KEM_CT: usize = 1088;
const X25519: usize = 32;
/// Length of a public key.
pub(crate) const PUBLIC_KEY_LEN: usize = ML_KEM_PK + X25519;
/// Length of a ciphertext.
pub(crate) const CIPHERTEXT_LEN: usize = ML_KEM_CT + X25519;
/// Length of the randomness one encapsulation takes.
pub(crate) const ENCAPSULATION_SEED_LEN: usize = 64;

/// `\.//^\`
const LABEL: [u8; 6] = [0x5c, 0x2e, 0x2f, 0x2f, 0x5e, 0x5c];

type SharedSecret = Zeroizing<[u8; 32]>;

/// A decapsulation key, expanded once: opening thousands of grants must not
/// repeat ML-KEM key generation for each.
pub(crate) struct DecapsulationKey {
    seed: Zeroizing<[u8; 32]>,
    ml_kem: MlKem768PrivateKey,
    x25519: StaticSecret,
    public: [u8; PUBLIC_KEY_LEN],
}

impl DecapsulationKey {
    pub(crate) fn from_seed(seed: &[u8; 32]) -> Self {
        let expanded = Zeroizing::new(libcrux_sha3::shake256::<96>(seed));
        let (d_z, x) = expanded.split_at(64);
        let pair = mlkem768::generate_key_pair(d_z.try_into().expect("64 of 96 bytes"));
        let (ml_kem, ml_kem_public) = pair.into_parts();
        let x: Zeroizing<[u8; 32]> = Zeroizing::new(x.try_into().expect("32 of 96 bytes"));
        let x25519 = StaticSecret::from(*x);
        let mut public = [0; PUBLIC_KEY_LEN];
        public[..ML_KEM_PK].copy_from_slice(ml_kem_public.as_slice());
        public[ML_KEM_PK..].copy_from_slice(X25519Public::from(&x25519).as_bytes());
        DecapsulationKey {
            seed: Zeroizing::new(*seed),
            ml_kem,
            x25519,
            public,
        }
    }

    pub(crate) fn seed(&self) -> &[u8; 32] {
        &self.seed
    }

    pub(crate) fn public_key(&self) -> &[u8; PUBLIC_KEY_LEN] {
        &self.public
    }

    /// Never fails: a ciphertext made for another key, or tampered with,
    /// gives an unrelated secret (ML-KEM's implicit rejection), and what was
    /// sealed under the real one does not open.
    pub(crate) fn decapsulate(&self, ciphertext: &[u8; CIPHERTEXT_LEN]) -> SharedSecret {
        let (ct_m, ct_x) = ciphertext.split_at(ML_KEM_CT);
        let ct_m = MlKem768Ciphertext::try_from(ct_m).expect("1088 of 1120 bytes");
        let ct_x: [u8; 32] = ct_x.try_into().expect("32 of 1120 bytes");
        let ss_m = Zeroizing::new(mlkem768::decapsulate(&self.ml_kem, &ct_m));
        let ss_x = self.x25519.diffie_hellman(&X25519Public::from(ct_x));
        combine(&ss_m, ss_x.as_bytes(), &ct_x, &self.public[ML_KEM_PK..])
    }
}

/// Whether `key` is a public key ML-KEM accepts: FIPS 203's modulus check.
/// Any 32 bytes are an X25519 key.
pub(crate) fn is_public_key(key: &[u8]) -> bool {
    key.len() == PUBLIC_KEY_LEN
        && MlKem768PublicKey::try_from(&key[..ML_KEM_PK])
            .is_ok_and(|key| mlkem768::validate_public_key(&key))
}

/// Encapsulate to `public_key`, with the randomness supplied.
pub(crate) fn encapsulate(
    public_key: &[u8],
    seed: &[u8; ENCAPSULATION_SEED_LEN],
) -> Result<([u8; CIPHERTEXT_LEN], SharedSecret), CryptoError> {
    if !is_public_key(public_key) {
        return Err(CryptoError::Malformed("public key"));
    }
    let (pk_m, pk_x) = public_key.split_at(ML_KEM_PK);
    let pk_m = MlKem768PublicKey::try_from(pk_m).expect("length checked");
    let pk_x: [u8; 32] = pk_x.try_into().expect("length checked");
    let (m, ephemeral) = seed.split_at(32);

    let (ct_m, ss_m) = mlkem768::encapsulate(&pk_m, m.try_into().expect("32 of 64 bytes"));
    let ss_m = Zeroizing::new(ss_m);
    let ephemeral: Zeroizing<[u8; 32]> =
        Zeroizing::new(ephemeral.try_into().expect("32 of 64 bytes"));
    let ephemeral = StaticSecret::from(*ephemeral);
    let ct_x = *X25519Public::from(&ephemeral).as_bytes();
    let ss_x = ephemeral.diffie_hellman(&X25519Public::from(pk_x));

    let mut ciphertext = [0; CIPHERTEXT_LEN];
    ciphertext[..ML_KEM_CT].copy_from_slice(ct_m.as_slice());
    ciphertext[ML_KEM_CT..].copy_from_slice(&ct_x);
    Ok((ciphertext, combine(&ss_m, ss_x.as_bytes(), &ct_x, &pk_x)))
}

fn combine(ss_m: &[u8; 32], ss_x: &[u8; 32], ct_x: &[u8], pk_x: &[u8]) -> SharedSecret {
    let mut input = Zeroizing::new([0u8; 4 * 32 + LABEL.len()]);
    for (at, part) in [&ss_m[..], ss_x, ct_x, pk_x, &LABEL]
        .into_iter()
        .enumerate()
    {
        input[at * 32..at * 32 + part.len()].copy_from_slice(part);
    }
    Zeroizing::new(libcrux_sha3::sha256(input.as_slice()))
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;
    use serde::Deserialize;

    use super::*;

    #[derive(Deserialize)]
    struct Vector {
        seed: String,
        eseed: String,
        ss: String,
        pk: String,
        ct: String,
    }

    fn array<const N: usize>(hex: &str) -> [u8; N] {
        hex::decode(hex).unwrap().try_into().unwrap()
    }

    // Impact: a construction of our own that only agrees with itself would
    // carry neither the draft's analysis nor a way out to another library.
    // Should: reproduce the draft's vectors (Appendix C) in both directions.
    #[test]
    fn draft_vectors() {
        let vectors: Vec<Vector> =
            serde_json::from_str(include_str!("../tests/xwing/test-vectors.json")).unwrap();
        assert_eq!(vectors.len(), 3);
        for v in vectors {
            let key = DecapsulationKey::from_seed(&array(&v.seed));
            assert_eq!(hex::encode(key.public_key()), v.pk);
            let (ct, ss) = encapsulate(key.public_key(), &array(&v.eseed)).unwrap();
            assert_eq!(hex::encode(ct), v.ct);
            assert_eq!(hex::encode(*ss), v.ss);
            assert_eq!(hex::encode(*key.decapsulate(&ct)), v.ss);
        }
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(64))]

        // Should: agree with RustCrypto's X-Wing on keys, ciphertexts and
        // secrets, each opening what the other sealed.
        #[test]
        fn matches_an_independent_implementation(
            seed in any::<[u8; 32]>(),
            m in any::<[u8; 32]>(),
            e in any::<[u8; 32]>(),
        ) {
            use x_wing::{Decapsulate, KeyExport};
            let ours = DecapsulationKey::from_seed(&seed);
            let theirs = x_wing::DecapsulationKey::from(seed);
            let their_public = x_wing::Decapsulator::encapsulation_key(&theirs);
            prop_assert_eq!(&their_public.to_bytes()[..], &ours.public_key()[..]);

            let mut eseed = [0; 64];
            eseed[..32].copy_from_slice(&m);
            eseed[32..].copy_from_slice(&e);
            let (ct, ss) = encapsulate(ours.public_key(), &eseed).unwrap();
            let (their_ct, their_ss) =
                their_public.encapsulate_deterministic(&eseed.into());
            prop_assert_eq!(&their_ct[..], &ct[..]);
            prop_assert_eq!(&their_ss[..], &ss[..]);
            prop_assert_eq!(&theirs.decapsulate(&their_ct)[..], &ours.decapsulate(&ct)[..]);
        }

        // Impact: RFC-028 I4. If either half could be swapped without
        // changing the secret, breaking the other would be enough.
        // Should not: give the same secret after any single bit of either
        // half of the ciphertext flips.
        #[test]
        fn both_halves_are_bound(bit in 0usize..CIPHERTEXT_LEN * 8) {
            let key = DecapsulationKey::from_seed(&[7; 32]);
            let (mut ct, ss) = encapsulate(key.public_key(), &[9; 64]).unwrap();
            ct[bit / 8] ^= 1 << (bit % 8);
            // X25519 ignores the top bit of a public key; the combiner does
            // not.
            prop_assert_ne!(&*key.decapsulate(&ct), &*ss);
        }
    }

    // Should: refuse a key with an ML-KEM coefficient past the modulus, or
    // of another length.
    #[test]
    fn malformed_keys_are_refused() {
        let good = *DecapsulationKey::from_seed(&[7; 32]).public_key();
        assert!(is_public_key(&good));
        let mut past = good;
        past[..2].copy_from_slice(&[0xff, 0xff]);
        for bad in [&past[..], &good[..PUBLIC_KEY_LEN - 1]] {
            assert!(!is_public_key(bad));
            assert_eq!(
                encapsulate(bad, &[9; 64]).unwrap_err(),
                CryptoError::Malformed("public key")
            );
        }
    }
}

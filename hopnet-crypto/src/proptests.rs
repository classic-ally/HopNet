//! Property tests over the decoders and grants of both suites. The fuzz targets in
//! `fuzz/` drive the same decoders without a time budget.

use proptest::prelude::*;

use crate::{
    Custody, Grant, KeyCommitment, PublicKeyBundle, Sig, SymKey, UserCustody, WrapDomain, seal,
};

proptest! {
    // Should: never panic on arbitrary input, and re-encode whatever decodes
    // to the exact same bytes.
    #[test]
    fn decoders_are_total_and_canonical(bytes in proptest::collection::vec(any::<u8>(), 0..300)) {
        if let Ok(grant) = Grant::from_bytes(&bytes) {
            prop_assert_eq!(grant.to_bytes(), bytes.clone());
        }
        if let Ok(key) = PublicKeyBundle::from_bytes(&bytes) {
            prop_assert_eq!(key.to_bytes(), bytes.clone());
        }
        if let Ok(sig) = Sig::from_bytes(&bytes) {
            prop_assert_eq!(sig.to_bytes(), bytes.clone());
        }
        if let Ok(commitment) = KeyCommitment::from_bytes(&bytes) {
            prop_assert_eq!(commitment.to_bytes(), bytes);
        }
    }

    // Should: decode any well-formed grant layout.
    #[test]
    fn grant_layouts_decode(hybrid in any::<bool>(), body in proptest::collection::vec(any::<u8>(), 1200)) {
        let (code, len) = if hybrid { (2, 1200) } else { (0, 112) };
        let mut bytes = vec![0, code];
        bytes.extend(&body[..len]);
        let grant = Grant::from_bytes(&bytes).unwrap();
        prop_assert_eq!(grant.to_bytes(), bytes);
    }

    // Should not: open a sealed grant after any single bit of its encoding
    // flips.
    #[test]
    fn tampered_grants_never_open(key in any::<[u8; 32]>(), id in any::<[u8; 16]>(), hybrid in any::<bool>(), bit in any::<proptest::sample::Index>()) {
        let user = UserCustody::from_keychain(&[9; 32]);
        let user = if hybrid { user.rotate_for_tests().custody } else { user };
        let grant = seal(&WrapDomain::BLOB, &id, &SymKey::from_bytes(key), &user.kem_key()).unwrap();
        let mut bytes = grant.to_bytes();
        let bit = bit.index(bytes.len() * 8);
        bytes[bit / 8] ^= 1 << (bit % 8);
        if let Ok(tampered) = Grant::from_bytes(&bytes) {
            prop_assert!(user.open(&tampered, &WrapDomain::BLOB, &id).is_err());
        }
    }
}

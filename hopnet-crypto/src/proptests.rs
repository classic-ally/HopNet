//! Property tests over the decoders and suite-0 grants. The fuzz targets in
//! `fuzz/` drive the same decoders without a time budget.

use proptest::prelude::*;

use crate::{Custody, Grant, PublicKeyBundle, Sig, SymKey, UserCustody, WrapDomain, seal};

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
            prop_assert_eq!(sig.to_bytes(), bytes);
        }
    }

    // Should: decode any well-formed suite-0 grant layout.
    #[test]
    fn suite_0_grant_layouts_decode(body in proptest::collection::vec(any::<u8>(), 112)) {
        let mut bytes = vec![0, 0];
        bytes.extend(body);
        let grant = Grant::from_bytes(&bytes).unwrap();
        prop_assert_eq!(grant.to_bytes(), bytes);
    }

    // Should not: open a sealed grant after any single bit of its encoding
    // flips.
    #[test]
    fn tampered_grants_never_open(key in any::<[u8; 32]>(), id in any::<[u8; 16]>(), bit in 0usize..(114 * 8)) {
        let user = UserCustody::from_keychain(&[9; 32]);
        let grant = seal(&WrapDomain::BLOB, &id, &SymKey::from_bytes(key), &user.kem_key()).unwrap();
        let mut bytes = grant.to_bytes();
        bytes[bit / 8] ^= 1 << (bit % 8);
        if let Ok(tampered) = Grant::from_bytes(&bytes) {
            prop_assert!(user.open(&tampered, &WrapDomain::BLOB, &id).is_err());
        }
    }
}

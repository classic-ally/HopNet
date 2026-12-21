#![no_main]

// Should: never panic on any input, and re-encode whatever decodes to the
// same bytes.
libfuzzer_sys::fuzz_target!(|data: &[u8]| {
    if let Ok(value) = hopnet_crypto::PublicKeyBundle::from_bytes(data) {
        assert_eq!(value.to_bytes(), data);
    }
});

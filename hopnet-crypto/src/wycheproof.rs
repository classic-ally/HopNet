//! Wycheproof vectors (C2SP/wycheproof, Apache-2.0) against the primitives
//! exactly as this crate drives them. Trimmed copies live in
//! `tests/wycheproof/` (see its README for the source commit).

use serde::Deserialize;

#[derive(Deserialize)]
struct File<T> {
    #[serde(rename = "testGroups")]
    groups: Vec<Group<T>>,
}

#[derive(Deserialize)]
struct Group<T> {
    pk: Option<String>,
    tests: Vec<T>,
}

fn load<T: for<'de> Deserialize<'de>>(json: &str) -> Vec<(Option<String>, T)> {
    let file: File<T> = serde_json::from_str(json).expect("vector file parses");
    file.groups
        .into_iter()
        .flat_map(|g| {
            let pk = g.pk;
            g.tests.into_iter().map(move |t| (pk.clone(), t))
        })
        .collect()
}

fn unhex(s: &str) -> Vec<u8> {
    hex::decode(s).expect("vector hex")
}

#[derive(Deserialize)]
struct X25519Case {
    #[serde(rename = "tcId")]
    id: u32,
    public: String,
    private: String,
    shared: String,
    result: String,
}

// Should: compute every valid and acceptable X25519 shared secret as
// Wycheproof expects, including low-order and non-canonical public keys.
#[test]
fn x25519() {
    use x25519_dalek::{PublicKey, StaticSecret};
    let cases = load::<X25519Case>(include_str!("../tests/wycheproof/x25519_test.json"));
    assert!(cases.len() > 500);
    for (_, case) in cases {
        let (Ok(public), Ok(private)) = (
            <[u8; 32]>::try_from(unhex(&case.public)),
            <[u8; 32]>::try_from(unhex(&case.private)),
        ) else {
            assert_eq!(case.result, "invalid", "case {}", case.id);
            continue;
        };
        let shared = StaticSecret::from(private).diffie_hellman(&PublicKey::from(public));
        if case.result != "invalid" {
            assert_eq!(
                hex::encode(shared.as_bytes()),
                case.shared,
                "case {}",
                case.id
            );
        }
    }
}

#[derive(Deserialize)]
struct EddsaCase {
    #[serde(rename = "tcId")]
    id: u32,
    msg: String,
    sig: String,
    result: String,
    flags: Vec<String>,
}

// Impact: transactions are checked with this verify, and every node must
// agree on which ones verify; the "acceptable" cases (either answer is
// allowed) are pinned so a dependency bump cannot flip them unnoticed.
// Should: accept every valid Ed25519 signature, and a mixed-order key's
// (verify_strict checks small order, not torsion).
// Should not: accept any invalid one, or any under a small-order key.
#[test]
fn ed25519_strict() {
    let cases = load::<EddsaCase>(include_str!("../tests/wycheproof/ed25519_test.json"));
    assert!(cases.len() > 100);
    for (pk, case) in cases {
        let pk: [u8; 32] = unhex(&pk.expect("group key"))
            .try_into()
            .expect("32-byte key");
        let key = crate::PublicKeyBundle::ed25519_v1(pk);
        let accepted = <[u8; 64]>::try_from(unhex(&case.sig))
            .map(|sig| crate::verify(&key, &unhex(&case.msg), &crate::Sig::ed25519_v1(sig)).is_ok())
            .unwrap_or(false);
        let expected = match case.result.as_str() {
            "valid" => true,
            "invalid" => false,
            _ if case.flags.iter().any(|f| f == "SmallOrderPublicKey") => false,
            _ if case.flags.iter().any(|f| f == "MixedOrderPublicKey") => true,
            other => panic!("case {}: unpinned {other} case {:?}", case.id, case.flags),
        };
        assert_eq!(accepted, expected, "case {} {:?}", case.id, case.flags);
    }
}

#[derive(Deserialize)]
struct AeadCase {
    #[serde(rename = "tcId")]
    id: u32,
    key: String,
    iv: String,
    aad: String,
    msg: String,
    ct: String,
    tag: String,
    result: String,
}

// Should: encrypt every valid ChaCha20-Poly1305 case to its ciphertext and
// tag.
// Should not: decrypt any invalid case.
#[test]
fn chacha20_poly1305() {
    use chacha20poly1305::ChaCha20Poly1305;
    use chacha20poly1305::aead::{Aead, KeyInit, Payload};
    let cases = load::<AeadCase>(include_str!(
        "../tests/wycheproof/chacha20_poly1305_test.json"
    ));
    assert!(cases.len() > 100);
    for (_, case) in cases {
        let (key, iv) = (unhex(&case.key), unhex(&case.iv));
        if key.len() != 32 || iv.len() != 12 {
            assert_eq!(case.result, "invalid", "case {}", case.id);
            continue;
        }
        let cipher = ChaCha20Poly1305::new_from_slice(&key).expect("32-byte key");
        let (aad, msg) = (unhex(&case.aad), unhex(&case.msg));
        let mut sealed = unhex(&case.ct);
        sealed.extend(unhex(&case.tag));
        let opened = cipher.decrypt(
            iv.as_slice().into(),
            Payload {
                msg: &sealed,
                aad: &aad,
            },
        );
        if case.result == "valid" {
            let ct = cipher
                .encrypt(
                    iv.as_slice().into(),
                    Payload {
                        msg: &msg,
                        aad: &aad,
                    },
                )
                .expect("encrypts");
            assert_eq!(ct, sealed, "case {}", case.id);
            assert_eq!(opened.as_deref(), Ok(msg.as_slice()), "case {}", case.id);
        } else {
            assert!(opened.is_err(), "case {}", case.id);
        }
    }
}

// Should: encrypt every valid 512-bit AES-SIV AEAD case to its ciphertext.
// Should not: decrypt any invalid case.
#[test]
fn aes_siv_aead() {
    use aes_siv::Aes256SivAead;
    use aes_siv::aead::{Aead, KeyInit, Payload};
    let cases = load::<AeadCase>(include_str!(
        "../tests/wycheproof/aead_aes_siv_cmac_test.json"
    ));
    assert!(cases.len() > 50);
    for (_, case) in cases {
        let (key, iv) = (unhex(&case.key), unhex(&case.iv));
        if iv.len() != 16 {
            // The aes-siv AEAD form takes a 16-byte nonce, the only size
            // the path cipher uses.
            continue;
        }
        let cipher = Aes256SivAead::new_from_slice(&key).expect("64-byte key");
        let (aad, msg) = (unhex(&case.aad), unhex(&case.msg));
        // SIV puts the tag first.
        let mut sealed = unhex(&case.tag);
        sealed.extend(unhex(&case.ct));
        let opened = cipher.decrypt(
            iv.as_slice().into(),
            Payload {
                msg: &sealed,
                aad: &aad,
            },
        );
        if case.result == "valid" {
            let ct = cipher
                .encrypt(
                    iv.as_slice().into(),
                    Payload {
                        msg: &msg,
                        aad: &aad,
                    },
                )
                .expect("encrypts");
            assert_eq!(ct, sealed, "case {}", case.id);
            assert_eq!(opened.as_deref(), Ok(msg.as_slice()), "case {}", case.id);
        } else {
            assert!(opened.is_err(), "case {}", case.id);
        }
    }
}

#[derive(Deserialize)]
struct MlKemCase {
    #[serde(rename = "tcId")]
    id: u32,
    /// Key generation randomness, for decapsulation cases.
    seed: Option<String>,
    /// Encapsulation randomness, for encapsulation cases.
    m: Option<String>,
    ek: Option<String>,
    c: Option<String>,
    #[serde(rename = "K")]
    shared: Option<String>,
    result: String,
}

// Impact: X-Wing's draft has three vectors, all of them well formed; these
// are where ML-KEM implementations have gone wrong.
// Should: generate the expected key from each seed and decapsulate as
// expected, implicit rejection of tampered ciphertexts included.
// Should not: accept a ciphertext or seed of another length.
#[test]
fn ml_kem_768_decapsulation() {
    use libcrux_ml_kem::mlkem768::{MlKem768Ciphertext, decapsulate, generate_key_pair};
    let cases = load::<MlKemCase>(include_str!("../tests/wycheproof/mlkem_768_test.json"));
    assert!(cases.len() > 20);
    for (_, case) in cases {
        let seed = unhex(case.seed.as_deref().unwrap());
        let ciphertext = MlKem768Ciphertext::try_from(unhex(case.c.as_deref().unwrap()).as_slice());
        let (Ok(seed), Ok(ciphertext)) = (seed.try_into(), ciphertext) else {
            assert_eq!(case.result, "invalid", "case {}", case.id);
            continue;
        };
        assert_eq!(case.result, "valid", "case {}", case.id);
        let pair = generate_key_pair(seed);
        if let Some(ek) = &case.ek {
            assert_eq!(&hex::encode(pair.public_key().as_slice()), ek);
        }
        let shared = decapsulate(pair.private_key(), &ciphertext);
        assert_eq!(Some(hex::encode(shared)), case.shared, "case {}", case.id);
    }
}

// Should: encapsulate to every valid key exactly as expected.
// Should not: accept a key with a coefficient past the modulus, or of
// another length.
#[test]
fn ml_kem_768_encapsulation() {
    use libcrux_ml_kem::mlkem768::{MlKem768PublicKey, encapsulate, validate_public_key};
    let cases = load::<MlKemCase>(include_str!(
        "../tests/wycheproof/mlkem_768_encaps_test.json"
    ));
    assert!(cases.len() > 20);
    for (_, case) in cases {
        let key = MlKem768PublicKey::try_from(unhex(case.ek.as_deref().unwrap()).as_slice());
        let key = key.ok().filter(validate_public_key);
        let m = unhex(case.m.as_deref().unwrap()).try_into();
        let (Some(key), Ok(m)) = (key, m) else {
            assert_eq!(case.result, "invalid", "case {}", case.id);
            continue;
        };
        assert_eq!(case.result, "valid", "case {}", case.id);
        let (ciphertext, shared) = encapsulate(&key, m);
        assert_eq!(Some(hex::encode(ciphertext.as_slice())), case.c);
        assert_eq!(Some(hex::encode(shared)), case.shared, "case {}", case.id);
    }
}

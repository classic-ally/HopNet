# Wycheproof vectors

From [C2SP/wycheproof](https://github.com/C2SP/wycheproof) at commit
`cb2308fa39a7451e03405ef4796d62dc9924d82d`, `testvectors_v1/`, under the
Apache License 2.0. Trimmed to the fields `src/wycheproof.rs` reads (and,
for AES-SIV, to 512-bit keys, the size `Aes256Siv` takes), one test per line.

| File | Source | Exercises |
|---|---|---|
| `x25519_test.json` | `x25519_test.json` | DH behind every suite-0 grant |
| `ed25519_test.json` | `ed25519_test.json` | `verify` (strict) |
| `chacha20_poly1305_test.json` | `chacha20_poly1305_test.json` | grant, identity-key and chunk AEAD |
| `aead_aes_siv_cmac_test.json` | `aead_aes_siv_cmac_test.json` | the drive path cipher |
| `mlkem_768_test.json` | `mlkem_768_test.json` | the ML-KEM half of an X-Wing key and of opening |
| `mlkem_768_encaps_test.json` | `mlkem_768_encaps_test.json` | the ML-KEM half of sealing, and the key check |

The two ML-KEM files keep three tests of each kind from the `FIPS 203` groups
(a kind is a `comment` without its number) and all of the others.

To refresh, fetch the same files at a newer commit and trim them the same
way (groups, then the listed test fields), then update the commit above.

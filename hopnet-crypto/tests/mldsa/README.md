# ML-DSA-65 key generation vectors

`keygen-65.json` holds the first five ML-DSA-65 cases of NIST's
[ACVP key generation vectors](https://github.com/usnistgov/ACVP-Server/tree/master/gen-val/json-files/ML-DSA-keyGen-FIPS204)
for FIPS 204 (public domain), without their private keys and in lowercase.
`src/commitment.rs` checks them.

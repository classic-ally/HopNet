//! The release manifest and its envelopes (RFC-029 §The Release Manifest):
//! one core manifest that says what a release is, and one envelope per
//! asset that binds the asset to it. Both sides live here: the producer
//! (`hopnet-release`, run at release time) serializes these types, and every
//! provider verifies with the functions below, so the format can't drift
//! between the two.
//!
//! Pure: no I/O. Signatures are an empty slot under [`SigPolicy::Unsigned`];
//! the release-signing RFC adds the policy that checks them.

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

/// The one format this release understands; anything else is refused.
pub const FORMAT: u32 = 1;

/// The static targets the release ships (RFC-029 S2); a node stages only
/// the one it was built for.
pub const STATIC_TARGETS: [&str; 2] = ["x86_64-unknown-linux-musl", "aarch64-unknown-linux-musl"];

/// Domain strings of the two signed messages.
const CORE_DOMAIN: &[u8] = b"hopnet release manifest v1";
const ASSET_DOMAIN: &[u8] = b"hopnet release asset v1";

/// The core manifest's asset name.
pub fn core_manifest_name(version: &str) -> String {
    format!("hopnet-release-v{version}.json")
}

/// A static binary's asset name (what `scripts/build-static.sh` writes).
pub fn static_asset_name(version: &str, target: &str) -> String {
    format!("hopnet-v{version}-{target}")
}

/// The envelope beside an asset (the core manifest's included).
pub fn envelope_name(asset: &str) -> String {
    format!("{asset}.sig")
}

/// The static target an asset name carries, if it is one of this
/// version's static binaries.
pub fn static_asset_target(name: &str, version: &str) -> Option<&'static str> {
    STATIC_TARGETS
        .into_iter()
        .find(|target| name == static_asset_name(version, target))
}

/// What a release is. Names no artifacts, so it is complete the moment
/// the tag exists.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CoreManifest {
    pub format: u32,
    /// CalVer, without the tag's `v`.
    pub version: String,
    pub version_code: u32,
    /// The full commit the tag pointed at when the release was assembled.
    pub rev: String,
    /// The tagged tree's NAR hash, as nix's git fetcher computes it (SRI).
    #[serde(rename = "narHash")]
    pub nar_hash: String,
}

/// The core manifest's envelope.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CoreEnvelope {
    pub format: u32,
    /// Lowercase hex SHA-256 of the manifest's exact bytes.
    pub manifest_sha256: String,
    /// Base64 of RFC-028's canonical `Sig` encoding (`suite u16 BE ‖
    /// bytes`), one per signature. Opaque under [`SigPolicy::Unsigned`].
    pub signatures: Vec<String>,
}

/// One asset's envelope.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AssetEnvelope {
    pub format: u32,
    pub manifest_sha256: String,
    pub asset_sha256: String,
    /// The asset's exact length: it bounds the download.
    pub size: u64,
    pub signatures: Vec<String>,
}

/// Why a manifest, an envelope, or an asset was refused (or couldn't be
/// produced).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ManifestError {
    Malformed { what: &'static str, detail: String },
    UnknownFormat { what: &'static str, format: u32 },
    InvalidField { what: &'static str, value: String },
    ManifestDigestMismatch,
    WrongVersion { staging: String, manifest: String },
    EnvelopeForAnotherManifest,
    AssetTooLarge { size: u64 },
    AssetSizeMismatch { size: u64, got: u64 },
    AssetDigestMismatch,
}

impl std::fmt::Display for ManifestError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Malformed { what, detail } => write!(f, "malformed {what}: {detail}"),
            Self::UnknownFormat { what, format } => {
                write!(f, "{what} has format {format}, this release reads {FORMAT}")
            }
            Self::InvalidField { what, value } => write!(f, "invalid {what}: {value:?}"),
            Self::ManifestDigestMismatch => {
                write!(f, "core manifest bytes don't match its envelope's digest")
            }
            Self::WrongVersion { staging, manifest } => {
                write!(f, "manifest is for {manifest}, staging {staging}")
            }
            Self::EnvelopeForAnotherManifest => {
                write!(f, "asset envelope binds a different core manifest")
            }
            Self::AssetTooLarge { size } => write!(f, "asset exceeds its {size} bytes"),
            Self::AssetSizeMismatch { size, got } => {
                write!(f, "asset is {got} bytes, its envelope says {size}")
            }
            Self::AssetDigestMismatch => write!(f, "asset bytes don't match its envelope's digest"),
        }
    }
}

impl std::error::Error for ManifestError {}

/// Which signatures a release accepts: compiled into each release, and
/// release N's policy judges release N+1.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SigPolicy {
    /// Any `signatures` list, empty included: today's policy. The first
    /// signed release is accepted under it.
    Unsigned,
}

/// What a passing check established, for the staging provenance record.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Provenance {
    Unsigned,
}

impl std::fmt::Display for Provenance {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Unsigned => write!(f, "unsigned"),
        }
    }
}

impl SigPolicy {
    /// Judge `signatures` over `message`.
    fn judge(self, _message: &[u8], _signatures: &[String]) -> Result<Provenance, ManifestError> {
        match self {
            Self::Unsigned => Ok(Provenance::Unsigned),
        }
    }
}

/// The core manifest's signed message: `"hopnet release manifest v1" ‖
/// manifest_sha256`. Fixed length; nothing is canonicalized.
pub fn core_signed_message(manifest_sha256: &[u8; 32]) -> Vec<u8> {
    [CORE_DOMAIN, manifest_sha256].concat()
}

/// An asset's signed message: `"hopnet release asset v1" ‖ manifest_sha256
/// ‖ asset_sha256 ‖ size` (u64, big-endian).
pub fn asset_signed_message(
    manifest_sha256: &[u8; 32],
    asset_sha256: &[u8; 32],
    size: u64,
) -> Vec<u8> {
    [
        ASSET_DOMAIN,
        manifest_sha256,
        asset_sha256,
        &size.to_be_bytes(),
    ]
    .concat()
}

/// SHA-256 of `bytes`.
pub fn sha256(bytes: &[u8]) -> [u8; 32] {
    Sha256::digest(bytes).into()
}

fn parse_digest(what: &'static str, hex_digest: &str) -> Result<[u8; 32], ManifestError> {
    let invalid = || ManifestError::InvalidField {
        what,
        value: hex_digest.to_string(),
    };
    if hex_digest.len() != 64 || hex_digest.bytes().any(|b| b.is_ascii_uppercase()) {
        return Err(invalid());
    }
    let mut out = [0u8; 32];
    hex::decode_to_slice(hex_digest, &mut out).map_err(|_| invalid())?;
    Ok(out)
}

fn parse_json<'a, T: Deserialize<'a>>(
    what: &'static str,
    bytes: &'a [u8],
) -> Result<T, ManifestError> {
    serde_json::from_slice(bytes).map_err(|e| ManifestError::Malformed {
        what,
        detail: e.to_string(),
    })
}

fn check_format(what: &'static str, format: u32) -> Result<(), ManifestError> {
    if format == FORMAT {
        Ok(())
    } else {
        Err(ManifestError::UnknownFormat { what, format })
    }
}

/// Deterministic serialization: pretty JSON and a trailing newline.
fn to_json_bytes<T: Serialize>(value: &T) -> Vec<u8> {
    let mut bytes = serde_json::to_vec_pretty(value).expect("manifest types serialize");
    bytes.push(b'\n');
    bytes
}

impl CoreManifest {
    /// The manifest for a tag, validated as a verifier will read it.
    pub fn new(version: &str, rev: &str, nar_hash: &str) -> Result<Self, ManifestError> {
        let version_code =
            crate::version::parse_code(version).ok_or_else(|| ManifestError::InvalidField {
                what: "version",
                value: version.to_string(),
            })?;
        if version.starts_with('v') {
            return Err(ManifestError::InvalidField {
                what: "version",
                value: version.to_string(),
            });
        }
        if rev.len() != 40 || !rev.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')) {
            return Err(ManifestError::InvalidField {
                what: "rev",
                value: rev.to_string(),
            });
        }
        if !nar_hash.starts_with("sha256-") {
            return Err(ManifestError::InvalidField {
                what: "narHash",
                value: nar_hash.to_string(),
            });
        }
        Ok(CoreManifest {
            format: FORMAT,
            version: version.to_string(),
            version_code,
            rev: rev.to_string(),
            nar_hash: nar_hash.to_string(),
        })
    }

    pub fn to_bytes(&self) -> Vec<u8> {
        to_json_bytes(self)
    }
}

impl CoreEnvelope {
    /// The envelope over a manifest's exact bytes, with no signatures.
    pub fn unsigned(manifest_bytes: &[u8]) -> Self {
        CoreEnvelope {
            format: FORMAT,
            manifest_sha256: hex::encode(sha256(manifest_bytes)),
            signatures: Vec::new(),
        }
    }

    pub fn to_bytes(&self) -> Vec<u8> {
        to_json_bytes(self)
    }
}

impl AssetEnvelope {
    /// An asset's envelope with no signatures.
    pub fn unsigned(manifest_sha256: &[u8; 32], asset_sha256: &[u8; 32], size: u64) -> Self {
        AssetEnvelope {
            format: FORMAT,
            manifest_sha256: hex::encode(manifest_sha256),
            asset_sha256: hex::encode(asset_sha256),
            size,
            signatures: Vec::new(),
        }
    }

    pub fn to_bytes(&self) -> Vec<u8> {
        to_json_bytes(self)
    }
}

/// A core manifest that passed [`verify_core`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerifiedCore {
    pub manifest: CoreManifest,
    pub manifest_sha256: [u8; 32],
    pub provenance: Provenance,
}

/// An asset envelope that passed [`verify_asset_envelope`]: what the
/// download must match.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerifiedAsset {
    pub asset_sha256: [u8; 32],
    pub size: u64,
    pub provenance: Provenance,
}

/// Verify a downloaded core manifest and its envelope, in the RFC's
/// order: the digest over the exact bytes, then the policy, then the
/// manifest must be for `staging_version` (an old manifest can't stand in
/// for a newer one).
pub fn verify_core(
    manifest_bytes: &[u8],
    envelope_bytes: &[u8],
    staging_version: &str,
    policy: SigPolicy,
) -> Result<VerifiedCore, ManifestError> {
    let envelope: CoreEnvelope = parse_json("core envelope", envelope_bytes)?;
    check_format("core envelope", envelope.format)?;
    let manifest_sha256 = sha256(manifest_bytes);
    if parse_digest("manifest_sha256", &envelope.manifest_sha256)? != manifest_sha256 {
        return Err(ManifestError::ManifestDigestMismatch);
    }
    let provenance = policy.judge(&core_signed_message(&manifest_sha256), &envelope.signatures)?;

    let manifest: CoreManifest = parse_json("core manifest", manifest_bytes)?;
    check_format("core manifest", manifest.format)?;
    if manifest.version != staging_version {
        return Err(ManifestError::WrongVersion {
            staging: staging_version.to_string(),
            manifest: manifest.version,
        });
    }
    if crate::version::parse_code(&manifest.version) != Some(manifest.version_code) {
        return Err(ManifestError::InvalidField {
            what: "version_code",
            value: manifest.version_code.to_string(),
        });
    }
    Ok(VerifiedCore {
        manifest,
        manifest_sha256,
        provenance,
    })
}

/// Verify an asset's envelope against a verified core: the policy, then
/// it must bind this very manifest.
pub fn verify_asset_envelope(
    core: &VerifiedCore,
    envelope_bytes: &[u8],
    policy: SigPolicy,
) -> Result<VerifiedAsset, ManifestError> {
    let envelope: AssetEnvelope = parse_json("asset envelope", envelope_bytes)?;
    check_format("asset envelope", envelope.format)?;
    let manifest_sha256 = parse_digest("manifest_sha256", &envelope.manifest_sha256)?;
    let asset_sha256 = parse_digest("asset_sha256", &envelope.asset_sha256)?;
    let provenance = policy.judge(
        &asset_signed_message(&manifest_sha256, &asset_sha256, envelope.size),
        &envelope.signatures,
    )?;
    if manifest_sha256 != core.manifest_sha256 {
        return Err(ManifestError::EnvelopeForAnotherManifest);
    }
    Ok(VerifiedAsset {
        asset_sha256,
        size: envelope.size,
        provenance,
    })
}

/// Checks an asset as it streams in: refuses the first byte past the
/// envelope's `size`, then requires the exact size and digest.
pub struct AssetCheck {
    expected: VerifiedAsset,
    hasher: Sha256,
    read: u64,
}

impl AssetCheck {
    pub fn new(expected: &VerifiedAsset) -> Self {
        AssetCheck {
            expected: expected.clone(),
            hasher: Sha256::new(),
            read: 0,
        }
    }

    pub fn update(&mut self, chunk: &[u8]) -> Result<(), ManifestError> {
        let read = self.read.saturating_add(chunk.len() as u64);
        if read > self.expected.size {
            return Err(ManifestError::AssetTooLarge {
                size: self.expected.size,
            });
        }
        self.read = read;
        self.hasher.update(chunk);
        Ok(())
    }

    pub fn finish(self) -> Result<(), ManifestError> {
        if self.read != self.expected.size {
            return Err(ManifestError::AssetSizeMismatch {
                size: self.expected.size,
                got: self.read,
            });
        }
        let digest: [u8; 32] = self.hasher.finalize().into();
        if digest != self.expected.asset_sha256 {
            return Err(ManifestError::AssetDigestMismatch);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const VERSION: &str = "2026.12.1";
    const REV: &str = "0123456789abcdef0123456789abcdef01234567";
    const NAR: &str = "sha256-AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=";
    const ASSET: &[u8] = b"pretend this is a static hopnet binary";

    /// A release as the producer writes it: manifest, its envelope, and
    /// one asset's envelope.
    fn release() -> (Vec<u8>, Vec<u8>, Vec<u8>) {
        let manifest = CoreManifest::new(VERSION, REV, NAR).unwrap().to_bytes();
        let core_env = CoreEnvelope::unsigned(&manifest).to_bytes();
        let asset_env =
            AssetEnvelope::unsigned(&sha256(&manifest), &sha256(ASSET), ASSET.len() as u64)
                .to_bytes();
        (manifest, core_env, asset_env)
    }

    fn stream(asset: &VerifiedAsset, chunks: &[&[u8]]) -> Result<(), ManifestError> {
        let mut check = AssetCheck::new(asset);
        for chunk in chunks {
            check.update(chunk)?;
        }
        check.finish()
    }

    // Impact: producer and verifier share these types so the format can't
    // drift; this is the round trip every release goes through.
    // Should: verify what the producer writes, manifest through asset bytes.
    // Should: report the release as unsigned.
    #[test]
    fn producer_output_verifies_end_to_end() {
        let (manifest, core_env, asset_env) = release();
        let core = verify_core(&manifest, &core_env, VERSION, SigPolicy::Unsigned).unwrap();
        assert_eq!(core.manifest.rev, REV);
        assert_eq!(core.manifest.nar_hash, NAR);
        assert_eq!(core.manifest.version_code, 20261201);
        assert_eq!(core.provenance, Provenance::Unsigned);

        let asset = verify_asset_envelope(&core, &asset_env, SigPolicy::Unsigned).unwrap();
        assert_eq!(asset.size, ASSET.len() as u64);
        stream(&asset, &[&ASSET[..10], &ASSET[10..]]).unwrap();
    }

    // Should: write the manifest's wire field names, narHash included.
    #[test]
    fn manifest_wire_names_match_the_rfc() {
        let json: serde_json::Value = serde_json::from_slice(&release().0).unwrap();
        let mut keys: Vec<&str> = json
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect();
        keys.sort_unstable();
        assert_eq!(
            keys,
            ["format", "narHash", "rev", "version", "version_code"]
        );
    }

    // Should: refuse a manifest whose bytes differ from what its envelope
    // hashed, even by whitespace.
    #[test]
    fn tampered_manifest_is_refused() {
        let (mut manifest, core_env, _) = release();
        manifest.insert(1, b' ');
        assert_eq!(
            verify_core(&manifest, &core_env, VERSION, SigPolicy::Unsigned),
            Err(ManifestError::ManifestDigestMismatch)
        );
    }

    // Impact: without the version check a forge could serve an older
    // release's genuine manifest for a newer tag.
    // Should: refuse a genuine manifest for a version other than the one
    // being staged.
    #[test]
    fn stale_manifest_is_refused() {
        let (manifest, core_env, _) = release();
        assert_eq!(
            verify_core(&manifest, &core_env, "2026.12.2", SigPolicy::Unsigned),
            Err(ManifestError::WrongVersion {
                staging: "2026.12.2".into(),
                manifest: VERSION.into(),
            })
        );
    }

    // Should: refuse an asset envelope that binds another core manifest.
    #[test]
    fn asset_envelope_for_another_manifest_is_refused() {
        let (manifest, core_env, _) = release();
        let core = verify_core(&manifest, &core_env, VERSION, SigPolicy::Unsigned).unwrap();
        let other = AssetEnvelope::unsigned(&sha256(b"other"), &sha256(ASSET), ASSET.len() as u64)
            .to_bytes();
        assert_eq!(
            verify_asset_envelope(&core, &other, SigPolicy::Unsigned),
            Err(ManifestError::EnvelopeForAnotherManifest)
        );
    }

    // Should: refuse asset bytes whose digest differs from the envelope's.
    #[test]
    fn tampered_asset_is_refused() {
        let (manifest, core_env, asset_env) = release();
        let core = verify_core(&manifest, &core_env, VERSION, SigPolicy::Unsigned).unwrap();
        let asset = verify_asset_envelope(&core, &asset_env, SigPolicy::Unsigned).unwrap();
        let mut tampered = ASSET.to_vec();
        tampered[0] ^= 1;
        assert_eq!(
            stream(&asset, &[&tampered]),
            Err(ManifestError::AssetDigestMismatch)
        );
    }

    // Impact: the size bound is what stops a hostile server filling the
    // disk, so it must bite during the stream, not at the end.
    // Should: refuse the chunk that crosses the envelope's size.
    // Should: refuse a stream that ends short.
    #[test]
    fn asset_size_bounds_the_stream() {
        let (manifest, core_env, asset_env) = release();
        let core = verify_core(&manifest, &core_env, VERSION, SigPolicy::Unsigned).unwrap();
        let asset = verify_asset_envelope(&core, &asset_env, SigPolicy::Unsigned).unwrap();

        let mut check = AssetCheck::new(&asset);
        check.update(ASSET).unwrap();
        assert_eq!(
            check.update(b"x"),
            Err(ManifestError::AssetTooLarge {
                size: ASSET.len() as u64
            })
        );

        assert_eq!(
            stream(&asset, &[&ASSET[..5]]),
            Err(ManifestError::AssetSizeMismatch {
                size: ASSET.len() as u64,
                got: 5,
            })
        );
    }

    // Should: refuse a manifest or envelope of a format this release
    // doesn't read.
    #[test]
    fn unknown_format_is_refused() {
        let (manifest, _, _) = release();
        let mut env = CoreEnvelope::unsigned(&manifest);
        env.format = 2;
        assert_eq!(
            verify_core(&manifest, &env.to_bytes(), VERSION, SigPolicy::Unsigned),
            Err(ManifestError::UnknownFormat {
                what: "core envelope",
                format: 2,
            })
        );

        let mut core = CoreManifest::new(VERSION, REV, NAR).unwrap();
        core.format = 2;
        let manifest = core.to_bytes();
        let env = CoreEnvelope::unsigned(&manifest).to_bytes();
        assert_eq!(
            verify_core(&manifest, &env, VERSION, SigPolicy::Unsigned),
            Err(ManifestError::UnknownFormat {
                what: "core manifest",
                format: 2,
            })
        );
    }

    // Impact: release N's policy judges release N+1, so the first signed
    // release must pass nodes still on Unsigned.
    // Should: accept envelopes that carry signatures under Unsigned.
    #[test]
    fn unsigned_policy_accepts_signed_envelopes() {
        let (manifest, _, _) = release();
        let mut env = CoreEnvelope::unsigned(&manifest);
        env.signatures = vec!["AAMAAA==".into()];
        let core = verify_core(&manifest, &env.to_bytes(), VERSION, SigPolicy::Unsigned).unwrap();
        assert_eq!(core.provenance, Provenance::Unsigned);
    }

    // Should: lay the signed messages out byte for byte as the RFC fixes
    // them: domain string, digests, big-endian size.
    #[test]
    fn signed_messages_are_fixed_layout() {
        let m = [1u8; 32];
        let a = [2u8; 32];
        let core = core_signed_message(&m);
        assert_eq!(&core[..26], b"hopnet release manifest v1");
        assert_eq!(&core[26..], &m);

        let asset = asset_signed_message(&m, &a, 0x0102_0304_0506_0708);
        assert_eq!(asset.len(), 23 + 32 + 32 + 8);
        assert_eq!(&asset[..23], b"hopnet release asset v1");
        assert_eq!(&asset[23..55], &m);
        assert_eq!(&asset[55..87], &a);
        assert_eq!(&asset[87..], &[1, 2, 3, 4, 5, 6, 7, 8]);
    }

    // Should: refuse to produce a manifest from a v-prefixed or
    // non-CalVer version, a short or uppercase rev, or a non-SHA-256
    // narHash.
    #[test]
    fn producer_rejects_malformed_fields() {
        assert!(CoreManifest::new("v2026.12.1", REV, NAR).is_err());
        assert!(CoreManifest::new("2026.13.1", REV, NAR).is_err());
        assert!(CoreManifest::new(VERSION, &REV[..39], NAR).is_err());
        assert!(CoreManifest::new(VERSION, &REV.to_uppercase(), NAR).is_err());
        assert!(CoreManifest::new(VERSION, REV, "sha512-AAAA").is_err());
    }

    // Should: name assets as the release workflow uploads them and read
    // the target back from a static binary's name.
    // Should not: read a target from another version's binary.
    #[test]
    fn asset_names_round_trip() {
        assert_eq!(
            core_manifest_name(VERSION),
            "hopnet-release-v2026.12.1.json"
        );
        assert_eq!(
            envelope_name(&core_manifest_name(VERSION)),
            "hopnet-release-v2026.12.1.json.sig"
        );
        let name = static_asset_name(VERSION, "aarch64-unknown-linux-musl");
        assert_eq!(name, "hopnet-v2026.12.1-aarch64-unknown-linux-musl");
        assert_eq!(
            static_asset_target(&name, VERSION),
            Some("aarch64-unknown-linux-musl")
        );
        assert_eq!(static_asset_target(&name, "2026.12.2"), None);
    }
}

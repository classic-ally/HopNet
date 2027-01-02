//! Upgrade readiness (RFC-019 S3): the node's version attestation and,
//! behind the provider seam, discovery of what a deployment could
//! upgrade to. SAFETY lives in the epoch boot gates (S6); everything
//! here is upstream of the boundary — a wrong or missing advisory can
//! waste operator time, never diverge a mesh. The one committed output
//! (the attested version columns on `nodes`) becomes the deterministic
//! precondition input for `regenesis_start` in S5.

pub mod git_release;
pub mod handlers;
pub mod jobs;
pub mod launch_layout;
pub mod linux_artifact;
pub mod macos_app;
pub mod nix_provider;
pub mod routes;

use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::time::Duration;

use hopnet_crypto::SuiteFloors;
use serde::{Deserialize, Serialize};

/// The signature policy this release judges the next one by (RFC-029:
/// release N's policy judges release N+1). Unsigned until the
/// release-signing RFC; a release that turns signing on takes one more
/// release to bite.
pub const RELEASE_POLICY: hopnet_common::release_feed::manifest::SigPolicy =
    hopnet_common::release_feed::manifest::SigPolicy::Unsigned;

/// A version staged on a node.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Staged {
    pub code: u32,
    /// The weakest suites it works with, as the staged binary says. None for
    /// one no newer than what runs, which is not asked.
    pub suites: Option<SuiteFloors>,
}

/// The `node_staged_version` tx payload: a node's objective claim about
/// its own deployment — the running version and at most one version its
/// upgrade provider has staged (downloaded/installed, pending
/// activation). Running counts as trivially staged, so `staged`
/// never repeats it. `attested_height` is read before submission and
/// rides in the signed bytes (metrics precedent) — deterministic with no
/// in-apply height read.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeStagedVersion {
    pub node_id: i32,
    pub running_code: u32,
    pub staged: Option<Staged>,
    pub attested_height: u64,
}

/// The deployment's activation contract, resolved from env per use site
/// (the provider itself is never stored — mod.rs invariant). One enum
/// rather than a trait: activation must stay synchronously callable from
/// the seal-work thread and the pre-pool boot path, and there are exactly
/// as many arms as deployment classes with a wrapper (RFC-021 nix,
/// RFC-026 macos-app, RFC-029 linux-artifact). Report-only deployments resolve to None and keep
/// the git-release baseline.
#[derive(Debug, Clone)]
pub enum ActivationEnv {
    Nix(nix_provider::NixEnv),
    MacApp(macos_app::MacEnv),
    LinuxArtifact(linux_artifact::ArtifactEnv),
}

impl ActivationEnv {
    pub fn from_env() -> Option<Self> {
        match std::env::var("HOPNET_UPGRADE_PROVIDER").ok().as_deref() {
            Some("nix") => nix_provider::NixEnv::from_env().map(Self::Nix),
            Some("macos-app") => macos_app::MacEnv::from_env().map(Self::MacApp),
            Some(linux_artifact::PROVIDER) => {
                linux_artifact::ArtifactEnv::from_env().map(Self::LinuxArtifact)
            }
            _ => None,
        }
    }

    pub fn provider_name(&self) -> &'static str {
        match self {
            Self::Nix(_) => "nix",
            Self::MacApp(_) => "macos-app",
            Self::LinuxArtifact(_) => linux_artifact::PROVIDER,
        }
    }

    pub fn auto_stage(&self) -> bool {
        match self {
            Self::Nix(env) => env.auto_stage,
            Self::MacApp(env) => env.auto_stage,
            Self::LinuxArtifact(env) => env.auto_stage,
        }
    }

    pub fn auto_activate(&self) -> bool {
        match self {
            Self::Nix(env) => env.auto_activate,
            Self::MacApp(env) => env.auto_activate,
            Self::LinuxArtifact(env) => env.auto_activate,
        }
    }

    /// One activation attempt for the quorum-decided target. Sync on
    /// purpose; the contract (verify staged bytes, crash-loop guard,
    /// atomic flip, park-on-Err by the caller) is identical per arm.
    pub fn try_activate(&self, required_code: u32) -> Result<(), String> {
        match self {
            Self::Nix(env) => nix_provider::try_activate_with(env, required_code),
            Self::MacApp(env) => macos_app::try_activate_with(env, required_code),
            Self::LinuxArtifact(env) => linux_artifact::try_activate_with(env, required_code),
        }
    }
}

/// The upgrade-provider seam (RFC-019): "readiness is deployment-
/// specific" — a package manager, a nix profile, a container image, and
/// a bare git checkout all have different notions of "staged and
/// applicable". Per-platform status is the provider's problem, not the
/// mesh's; deployment orchestration (how a binary actually gets swapped)
/// is explicitly out of scope behind this boundary.
///
/// Boxed futures for dyn-compatibility (the tick drives
/// `&dyn UpgradeProvider`); errors classify retry semantics only — the
/// calling cron retries, providers never loop.
pub trait UpgradeProvider: Send + Sync {
    fn name(&self) -> &'static str;

    /// Available version(s) this deployment can reach, and whether each
    /// is staged (downloaded/installed, pending activation).
    fn report(
        &self,
    ) -> Pin<Box<dyn Future<Output = Result<ProviderReport, ProviderError>> + Send + '_>>;

    /// Pre-fetch hook for deployments that can stage. Default:
    /// unsupported — the v1 git-release provider only reports.
    fn stage<'a>(
        &'a self,
        _version: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<(), ProviderError>> + Send + 'a>> {
        Box::pin(async { Err(ProviderError::Unsupported) })
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct ProviderReport {
    /// Newest first.
    pub available: Vec<AvailableVersion>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AvailableVersion {
    pub version: String,
    pub staged: bool,
    pub prerelease: bool,
    /// See [`Staged::suites`].
    pub suites: Option<SuiteFloors>,
}

/// How long a staged binary may take to answer.
const ANSWER_TIMEOUT: Duration = Duration::from_secs(10);

/// Mark `release` staged if its bytes verified (`binary`) and, when it is newer
/// than what runs, it says which suites it still works with. Without that
/// nobody could tell who the upgrade cuts off.
pub(crate) fn mark_verified(release: &mut AvailableVersion, binary: Result<PathBuf, String>) {
    (release.staged, release.suites) = (false, None);
    let Ok(binary) = binary else { return };
    match suites_of(&binary, &release.version) {
        Ok(suites) => (release.staged, release.suites) = (true, suites),
        Err(e) => tracing::warn!(version = %release.version, "not claiming it staged: {e}"),
    }
}

/// What `binary` answers to `--suites`. An older release is not asked: one from
/// before the flag would start a node.
fn suites_of(binary: &Path, version: &str) -> Result<Option<SuiteFloors>, String> {
    let running = crate::version::effective_running_code();
    if crate::version::parse_code(version).is_none_or(|code| code <= running) {
        return Ok(None);
    }
    let answer = linux_artifact::answer_sync(binary, "--suites", ANSWER_TIMEOUT)?;
    serde_json::from_str(&answer)
        .map(Some)
        .map_err(|e| format!("{} --suites answers {answer:?}: {e}", binary.display()))
}

#[derive(Debug)]
pub enum ProviderError {
    /// Worth retrying next tick (network, 5xx, decode).
    Transient(String),
    /// Retrying won't help (4xx, bad config).
    Permanent(String),
    /// This provider cannot stage.
    Unsupported,
}

impl std::fmt::Display for ProviderError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Transient(msg) => write!(f, "transient: {msg}"),
            Self::Permanent(msg) => write!(f, "permanent: {msg}"),
            Self::Unsupported => write!(f, "provider cannot stage"),
        }
    }
}

/// Node-local upgrade runtime state on AppState. The provider itself is
/// NOT stored: the tick constructs the concrete provider from
/// committed-at-tick config, so config changes go live with no
/// invalidation machinery — the dyn seam is still the interface.
#[derive(Default)]
pub struct UpgradeState {
    pub last: tokio::sync::RwLock<Option<ProviderStatus>>,
}

/// Outcome of the most recent provider poll, feeding the advisory route.
#[derive(Debug, Clone)]
pub struct ProviderStatus {
    pub provider: &'static str,
    pub fetched_at: chrono::DateTime<chrono::Utc>,
    /// Err = stringified ProviderError.
    pub result: Result<ProviderReport, String>,
}

#[cfg(test)]
mod tests {
    use std::os::unix::fs::PermissionsExt;

    use super::*;

    fn marked(dir: &Path, version: &str, suites: &str) -> AvailableVersion {
        let binary = dir.join("hopnet");
        let script = format!(
            "#!/bin/sh\n: > {}\n[ \"$1\" = --suites ] && {suites}\n",
            dir.join("asked").display()
        );
        std::fs::write(&binary, script).unwrap();
        std::fs::set_permissions(&binary, std::fs::Permissions::from_mode(0o755)).unwrap();
        let mut release = AvailableVersion {
            version: version.into(),
            staged: false,
            prerelease: false,
            suites: None,
        };
        mark_verified(&mut release, Ok(binary));
        release
    }

    // Impact: a start needs every validator's answer, and an older release
    // would take the unknown flag as an order to start a node.
    // Should: claim a newer release with the floors it answers.
    // Should: claim an older one without running it.
    // Should not: claim a newer one that answers nothing usable, or one whose
    // bytes did not verify.
    #[test]
    fn a_newer_release_is_staged_once_it_says_what_it_retires() {
        // The running version can be overridden by other tests.
        let env = crate::test_env::lock_env();
        crate::test_env::remove(&env, "HOPNET_UPGRADE_VERSION_OVERRIDE");
        let dir = tempfile::tempdir().unwrap();
        let (dir, asked) = (dir.path(), dir.path().join("asked"));
        let cut = SuiteFloors {
            kem_write_floor: 2,
            kem_read_floor: 0,
        };
        let answer = r#"echo '{"kem_write_floor":2,"kem_read_floor":0}'"#;

        let old = marked(dir, "2026.1.1", answer);
        assert_eq!((old.staged, old.suites), (true, None));
        assert!(!asked.exists());

        let newer = marked(dir, "2031.1.1", answer);
        assert_eq!((newer.staged, newer.suites), (true, Some(cut)));
        assert!(asked.exists());

        for bad in ["echo 2031.1.1", "exit 1"] {
            let release = marked(dir, "2031.1.1", bad);
            assert_eq!((release.staged, release.suites), (false, None));
        }
        let mut unverified = newer;
        mark_verified(&mut unverified, Err("no provenance".into()));
        assert_eq!((unverified.staged, unverified.suites), (false, None));
    }
}

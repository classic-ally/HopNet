//! The linux-artifact upgrade provider (RFC-029 S5): fetch-static-artifact
//! staging for container and bare-binary nodes. Like the macOS class it
//! fetches rather than builds: the release's static musl binary is the
//! unit of truth, and its envelope is its certificate. Availability is
//! asset-attached: a release without its core manifest, or without this
//! target's binary and envelope, reads as nothing to stage.
//!
//! Everything lives under one data directory, `HOPNET_LAUNCH_ROOT`, the
//! layout the launcher (`hopnet launch`, S6) shares with this provider:
//! `profile` and `profile.prev` (relative symlinks into `staged/`),
//! `staged/v<version>/bin/hopnet` with `staged/v<version>.json` beside it,
//! and `activation-refused`, which the launcher writes for a release that
//! couldn't boot and this provider only reads.
//!
//! Activation keeps the RFC-021 contract and stays synchronous, so the
//! seal-work thread and the pre-pool boot path can call it.

use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use tracing::{info, warn};

use hopnet_common::release_feed::{
    self,
    manifest::{VerifiedAsset, VerifiedCore},
};

use super::git_release::GitReleaseProvider;
use super::{AvailableVersion, ProviderError, ProviderReport, UpgradeProvider};

/// `HOPNET_UPGRADE_PROVIDER` value selecting this provider.
pub const PROVIDER: &str = "linux-artifact";
/// The data directory the layout lives in (the volume, or a path).
pub const ENV_LAUNCH_ROOT: &str = "HOPNET_LAUNCH_ROOT";
/// Written by the launcher, naming the one release it refused to keep
/// running (RFC-029 §Abort accounting).
pub const REFUSED_FILE: &str = "activation-refused";

/// How long a staged binary gets to answer `--version`.
const VERSION_TIMEOUT: Duration = Duration::from_secs(10);

/// ETXTBSY: a child forked elsewhere in the process (another provider
/// call, a test thread) can briefly hold a just-written binary's write
/// descriptor, and exec refuses until that child execs or exits.
const BUSY_RETRIES: u32 = 20;
const BUSY_BACKOFF: Duration = Duration::from_millis(25);

fn is_busy(e: &std::io::Error) -> bool {
    e.kind() == std::io::ErrorKind::ExecutableFileBusy
}

/// The static target this build stages: its own, fixed at build time; a
/// node never stages another architecture.
pub fn build_target() -> Option<&'static str> {
    if cfg!(all(target_os = "linux", target_arch = "x86_64")) {
        Some("x86_64-unknown-linux-musl")
    } else if cfg!(all(target_os = "linux", target_arch = "aarch64")) {
        Some("aarch64-unknown-linux-musl")
    } else {
        None
    }
}

/// The deployment contract.
#[derive(Debug, Clone)]
pub struct ArtifactEnv {
    pub root: PathBuf,
    pub target: &'static str,
    pub auto_stage: bool,
    pub auto_activate: bool,
    pub version_timeout: Duration,
}

impl ArtifactEnv {
    pub fn from_env() -> Option<Self> {
        Self::from_lookup(|k| std::env::var(k).ok())
    }

    /// Injectable for tests (no process-global env mutation). `None`
    /// unless this provider is selected AND the root is declared AND the
    /// build has a static target; a partial contract warns and disables.
    pub fn from_lookup(get: impl Fn(&str) -> Option<String>) -> Option<Self> {
        if get("HOPNET_UPGRADE_PROVIDER").as_deref() != Some(PROVIDER) {
            return None;
        }
        let Some(root) = get(ENV_LAUNCH_ROOT) else {
            warn!(
                "HOPNET_UPGRADE_PROVIDER={PROVIDER} but {ENV_LAUNCH_ROOT} unset — provider disabled"
            );
            return None;
        };
        let Some(target) = build_target() else {
            warn!(
                "HOPNET_UPGRADE_PROVIDER={PROVIDER} on a build with no static target — provider disabled"
            );
            return None;
        };
        let knob = |key: &str| get(key).map(|v| v != "0").unwrap_or(true);
        Some(Self {
            root: PathBuf::from(root),
            target,
            auto_stage: knob("HOPNET_UPGRADE_AUTO_STAGE"),
            auto_activate: knob("HOPNET_UPGRADE_AUTO_ACTIVATE"),
            version_timeout: VERSION_TIMEOUT,
        })
    }

    fn stage_dir(&self) -> PathBuf {
        self.root.join("staged")
    }

    fn staged_dir(&self, version: &str) -> PathBuf {
        self.stage_dir().join(format!("v{version}"))
    }

    fn partial_dir(&self, version: &str) -> PathBuf {
        self.stage_dir().join(format!(".partial-v{version}"))
    }

    fn provenance_path(&self, version: &str) -> PathBuf {
        self.stage_dir().join(format!("v{version}.json"))
    }

    fn profile(&self) -> PathBuf {
        self.root.join("profile")
    }

    fn profile_prev(&self) -> PathBuf {
        self.root.join("profile.prev")
    }

    /// What `profile` points at for `version`: relative, so the same
    /// volume works at any mount path.
    fn link_target(version: &str) -> PathBuf {
        PathBuf::from(format!("staged/v{version}"))
    }

    /// The version the launcher refused, if any.
    fn refused(&self) -> Option<String> {
        let raw = std::fs::read_to_string(self.root.join(REFUSED_FILE)).ok()?;
        let version = raw.trim();
        (!version.is_empty()).then(|| version.to_string())
    }
}

/// Stage-time record binding a staged binary to the release it came from.
/// Written last, only after every check passed: its presence is part of
/// the staged claim.
#[derive(Debug, PartialEq, Serialize, Deserialize)]
pub struct Provenance {
    pub version: String,
    pub target: String,
    pub rev: String,
    pub manifest_sha256: String,
    pub asset_sha256: String,
    pub source_url: String,
    /// The signature policy the release passed (`unsigned` for now).
    pub policy: String,
}

pub struct ArtifactProvider {
    env: ArtifactEnv,
    releases: GitReleaseProvider,
}

impl ArtifactProvider {
    pub fn new(env: ArtifactEnv, releases_url: String) -> Self {
        Self {
            env,
            releases: GitReleaseProvider::new(releases_url),
        }
    }
}

impl UpgradeProvider for ArtifactProvider {
    fn name(&self) -> &'static str {
        PROVIDER
    }

    fn report(
        &self,
    ) -> Pin<Box<dyn Future<Output = Result<ProviderReport, ProviderError>> + Send + '_>> {
        Box::pin(async move {
            let raw = self.releases.fetch_releases().await?;
            let target = self.env.target;
            let with_assets: Vec<_> = raw
                .into_iter()
                .filter(|r| {
                    let version = r.tag_name.strip_prefix('v').unwrap_or(&r.tag_name);
                    release_feed::core_asset_urls(r, version).is_some()
                        && release_feed::static_asset_urls(r, version, target).is_some()
                })
                .collect();
            let mut available: Vec<AvailableVersion> = release_feed::parse_releases(with_assets)
                .into_iter()
                .map(|r| AvailableVersion {
                    version: r.version,
                    staged: false,
                    prerelease: r.prerelease,
                })
                .collect();
            mark_staged(&self.env, &mut available);
            Ok(ProviderReport { available })
        })
    }

    /// Fetch and verify the core manifest and this target's envelope,
    /// stream the binary into a partial directory under the envelope's
    /// size bound and digest, then [`finish_stage`]. Any failure removes
    /// the partial directory: nothing half-staged is ever visible.
    fn stage<'a>(
        &'a self,
        version: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<(), ProviderError>> + Send + 'a>> {
        Box::pin(async move {
            let env = &self.env;
            if crate::version::parse_code(version).is_none() {
                return Err(ProviderError::Permanent(format!(
                    "refusing to stage non-CalVer version {version:?}"
                )));
            }
            if env.refused().as_deref() == Some(version) {
                return Err(ProviderError::Permanent(format!(
                    "v{version} is named in {REFUSED_FILE}: the launcher found it can't boot"
                )));
            }
            let Some(release) = self
                .releases
                .fetch_release_by_tag(&format!("v{version}"))
                .await?
            else {
                return Err(ProviderError::Transient(format!(
                    "release v{version} not published yet"
                )));
            };
            let Some(core) = self.releases.core_of(&release, version).await? else {
                return Err(ProviderError::Transient(format!(
                    "v{version} has no core manifest attached yet"
                )));
            };
            let Some((asset_url, envelope_url)) =
                release_feed::static_asset_urls(&release, version, env.target)
            else {
                return Err(ProviderError::Transient(format!(
                    "v{version} has no {} binary attached yet",
                    env.target
                )));
            };
            let asset = self
                .releases
                .fetch_asset_envelope(&core, &envelope_url)
                .await?;

            let partial = env.partial_dir(version);
            clear_dir(&partial)?;
            std::fs::create_dir_all(partial.join("bin")).map_err(|e| {
                ProviderError::Permanent(format!("create {}: {e}", partial.display()))
            })?;
            let downloaded = self
                .releases
                .download_checked(&asset_url, &partial.join("bin/hopnet"), &asset)
                .await;
            if let Err(e) = downloaded {
                let _ = std::fs::remove_dir_all(&partial);
                return Err(e);
            }
            finish_stage(env, version, &core, &asset, &asset_url).await
        })
    }
}

fn clear_dir(dir: &Path) -> Result<(), ProviderError> {
    match std::fs::remove_dir_all(dir) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(ProviderError::Permanent(format!(
            "clear {}: {e}",
            dir.display()
        ))),
    }
}

/// The steps after the bytes are in `staged/.partial-v<version>/bin/hopnet`
/// and matched their envelope: make it executable, check its own
/// `--version` answers exactly `version`, move it into place, then write
/// provenance last. Removes the partial directory on any failure.
pub(crate) async fn finish_stage(
    env: &ArtifactEnv,
    version: &str,
    core: &VerifiedCore,
    asset: &VerifiedAsset,
    source_url: &str,
) -> Result<(), ProviderError> {
    let partial = env.partial_dir(version);
    let result = finish_stage_inner(env, version, core, asset, source_url, &partial).await;
    if result.is_err() {
        let _ = std::fs::remove_dir_all(&partial);
    }
    result
}

async fn finish_stage_inner(
    env: &ArtifactEnv,
    version: &str,
    core: &VerifiedCore,
    asset: &VerifiedAsset,
    source_url: &str,
    partial: &Path,
) -> Result<(), ProviderError> {
    use std::os::unix::fs::PermissionsExt;
    let binary = partial.join("bin/hopnet");
    std::fs::set_permissions(&binary, std::fs::Permissions::from_mode(0o755))
        .map_err(|e| ProviderError::Permanent(format!("chmod {}: {e}", binary.display())))?;

    // Honest bytes (RFC-021 rule 1), asked with an empty environment so
    // no test-mode version override can leak into the answer.
    let answered = answered_version_async(&binary, env.version_timeout).await?;
    if answered != version {
        return Err(ProviderError::Permanent(format!(
            "staged binary answers --version {answered:?}, expected {version:?}: \
             the release's bytes disagree with its name"
        )));
    }

    // A stale copy of the same version (a staging that lost its record)
    // goes first, record before directory, so no record ever names bytes
    // that aren't the ones it describes.
    let staged = env.staged_dir(version);
    let _ = std::fs::remove_file(env.provenance_path(version));
    clear_dir(&staged)?;
    std::fs::rename(partial, &staged)
        .map_err(|e| ProviderError::Permanent(format!("move into {}: {e}", staged.display())))?;

    let provenance = Provenance {
        version: version.to_string(),
        target: env.target.to_string(),
        rev: core.manifest.rev.clone(),
        manifest_sha256: hex::encode(core.manifest_sha256),
        asset_sha256: hex::encode(asset.asset_sha256),
        source_url: source_url.to_string(),
        policy: asset.provenance.to_string(),
    };
    let json = serde_json::to_vec_pretty(&provenance)
        .map_err(|e| ProviderError::Permanent(format!("provenance encode: {e}")))?;
    std::fs::write(env.provenance_path(version), json)
        .map_err(|e| ProviderError::Permanent(format!("provenance write: {e}")))?;
    info!(version, target = env.target, rev = %core.manifest.rev, policy = %asset.provenance, "staged and verified static artifact");
    Ok(())
}

/// A binary's `--version` answer at stage time: empty environment, a
/// timeout, killed if it hangs.
async fn answered_version_async(binary: &Path, timeout: Duration) -> Result<String, ProviderError> {
    let run = async {
        let mut attempts = 0;
        loop {
            let mut command = tokio::process::Command::new(binary);
            command.arg("--version").env_clear().kill_on_drop(true);
            match command.output().await {
                Err(e) if is_busy(&e) && attempts < BUSY_RETRIES => {
                    attempts += 1;
                    tokio::time::sleep(BUSY_BACKOFF).await;
                }
                other => break other,
            }
        }
    };
    let output = tokio::time::timeout(timeout, run)
        .await
        .map_err(|_| ProviderError::Permanent(format!("{} --version timed out", binary.display())))?
        .map_err(|e| ProviderError::Permanent(format!("run {}: {e}", binary.display())))?;
    if !output.status.success() {
        return Err(ProviderError::Permanent(format!(
            "{} --version exited {}",
            binary.display(),
            output.status
        )));
    }
    Ok(String::from_utf8_lossy(&output.stdout).trim().to_string())
}

/// The same answer from synchronous callers (`report`'s marking and
/// activation): the timeout by polling, since std has none.
fn answered_version_sync(binary: &Path, timeout: Duration) -> Result<String, String> {
    use std::io::Read;
    let mut attempts = 0;
    let mut child = loop {
        let spawned = std::process::Command::new(binary)
            .arg("--version")
            .env_clear()
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::null())
            .spawn();
        match spawned {
            Err(e) if is_busy(&e) && attempts < BUSY_RETRIES => {
                attempts += 1;
                std::thread::sleep(BUSY_BACKOFF);
            }
            other => break other.map_err(|e| format!("run {}: {e}", binary.display()))?,
        }
    };
    let deadline = Instant::now() + timeout;
    let status = loop {
        match child.try_wait() {
            Ok(Some(status)) => break status,
            Ok(None) if Instant::now() < deadline => std::thread::sleep(Duration::from_millis(20)),
            Ok(None) => {
                let _ = child.kill();
                let _ = child.wait();
                return Err(format!("{} --version timed out", binary.display()));
            }
            Err(e) => return Err(format!("wait {}: {e}", binary.display())),
        }
    };
    let mut stdout = String::new();
    if let Some(mut out) = child.stdout.take() {
        let _ = out.read_to_string(&mut stdout);
    }
    if !status.success() {
        return Err(format!("{} --version exited {status}", binary.display()));
    }
    Ok(stdout.trim().to_string())
}

/// Re-verify every staged claim before reporting it; a version the
/// launcher refused is never claimed, since this node can't run it.
pub(crate) fn mark_staged(env: &ArtifactEnv, available: &mut [AvailableVersion]) {
    let refused = env.refused();
    for v in available.iter_mut() {
        v.staged = refused.as_deref() != Some(v.version.as_str())
            && verify_staged(env, &v.version).is_ok();
    }
}

/// The staged-bytes check behind `report()` and activation: the binary
/// is in place, its provenance agrees, and it answers the version itself.
/// Returns the relative link target activation flips to.
pub(crate) fn verify_staged(env: &ArtifactEnv, version: &str) -> Result<PathBuf, String> {
    let binary = env.staged_dir(version).join("bin/hopnet");
    if !binary.is_file() {
        return Err(format!("no staged binary at {}", binary.display()));
    }
    let raw = std::fs::read(env.provenance_path(version))
        .map_err(|e| format!("no provenance for {version}: {e}"))?;
    let prov: Provenance =
        serde_json::from_slice(&raw).map_err(|e| format!("provenance for {version}: {e}"))?;
    if prov.version != version || prov.target != env.target {
        return Err(format!(
            "provenance names {} for {}, expected {version} for {}",
            prov.version, prov.target, env.target
        ));
    }
    let answered = answered_version_sync(&binary, env.version_timeout)?;
    if answered != version {
        return Err(format!(
            "staged binary answers {answered:?}, expected {version:?}"
        ));
    }
    Ok(ArtifactEnv::link_target(version))
}

/// Replace the symlink at `path` with one to `target`, atomically.
fn relink(path: &Path, target: &Path) -> Result<(), String> {
    let name = path
        .file_name()
        .and_then(|n| n.to_str())
        .ok_or_else(|| format!("bad link path {}", path.display()))?;
    let tmp = path.with_file_name(format!(".{name}.next.{}", std::process::id()));
    let _ = std::fs::remove_file(&tmp);
    std::os::unix::fs::symlink(target, &tmp).map_err(|e| format!("symlink: {e}"))?;
    std::fs::rename(&tmp, path).map_err(|e| {
        let _ = std::fs::remove_file(&tmp);
        format!("flip {}: {e}", path.display())
    })
}

/// Boundary activation (RFC-021 rule 2) for `required_code`: refused by
/// the launcher → no; staged bytes must verify; the crash-loop guard; then
/// `profile.prev` ← the current generation and `profile` ← the staged one.
/// The caller exits 75 and the launcher runs the new profile; on any
/// error the caller parks (rule 3).
pub(crate) fn try_activate_with(env: &ArtifactEnv, required_code: u32) -> Result<(), String> {
    if !env.auto_activate {
        return Err("auto-activation disabled by deployment".into());
    }
    let version = crate::version::format_code(required_code);
    if env.refused().as_deref() == Some(version.as_str()) {
        return Err(format!(
            "{version} is named in {REFUSED_FILE}: the launcher found it can't boot — \
             refusing to flip to it again"
        ));
    }
    let target = verify_staged(env, &version)?;

    let current = std::fs::read_link(env.profile()).ok();
    if current.as_deref() == Some(target.as_path()) {
        return Err(format!(
            "profile already points at staged {version} yet the running version is still \
             wrong — refusing to re-flip (crash-loop guard)"
        ));
    }
    if let Some(current) = &current {
        relink(&env.profile_prev(), current)?;
    }
    relink(&env.profile(), &target)?;
    info!(%version, target = %target.display(), "profile flipped to staged static artifact");
    if let Err(e) = retain(env) {
        warn!("staged retention after the flip: {e}");
    }
    Ok(())
}

/// Delete staged generations nothing can need again: kept are what
/// `profile` and `profile.prev` point at, and every version newer than
/// `profile` (a later boundary may still require any of them, not only
/// the newest). A partial directory belongs to a staging in progress and
/// is left alone.
fn retain(env: &ArtifactEnv) -> std::io::Result<()> {
    let version_of = |link: PathBuf| -> Option<String> {
        let name = std::fs::read_link(link).ok()?;
        let name = name.file_name()?.to_str()?;
        name.strip_prefix('v').map(str::to_string)
    };
    let Some(current) = version_of(env.profile()) else {
        return Ok(());
    };
    let current_code = crate::version::parse_code(&current);
    let prev = version_of(env.profile_prev());

    let staged: Vec<String> = std::fs::read_dir(env.stage_dir())?
        .filter_map(Result::ok)
        .filter(|e| e.path().is_dir())
        .filter_map(|e| {
            let name = e.file_name().into_string().ok()?;
            name.strip_prefix('v').map(str::to_string)
        })
        .collect();
    let needed = |v: &String| {
        *v == current
            || prev.as_ref() == Some(v)
            || crate::version::parse_code(v).is_none_or(|c| Some(c) > current_code)
    };
    for version in staged.iter().filter(|v| !needed(v)) {
        let _ = std::fs::remove_file(env.provenance_path(version));
        std::fs::remove_dir_all(env.staged_dir(version))?;
        info!(version, "retention: removed staged generation");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use hopnet_common::release_feed::manifest::{
        AssetEnvelope, CoreEnvelope, CoreManifest, sha256, verify_asset_envelope, verify_core,
    };

    const TARGET: &str = "x86_64-unknown-linux-musl";
    const REV: &str = "0123456789abcdef0123456789abcdef01234567";
    const NAR: &str = "sha256-AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=";

    fn tmpdir(tag: &str) -> tempfile::TempDir {
        tempfile::Builder::new().prefix(tag).tempdir().unwrap()
    }

    fn test_env(dir: &Path) -> ArtifactEnv {
        ArtifactEnv {
            root: dir.to_path_buf(),
            target: TARGET,
            auto_stage: true,
            auto_activate: true,
            version_timeout: Duration::from_secs(5),
        }
    }

    /// A stub "static binary": a script that answers `--version` with
    /// `answers`, but only in an empty environment. With HOME set (as it
    /// is for the test process) it answers `leaked-env`, so every test
    /// also checks the env is cleared. Not PATH: shells default that.
    fn stub_binary(answers: &str) -> Vec<u8> {
        format!("#!/bin/sh\nif [ -n \"$HOME\" ]; then echo leaked-env; else echo {answers}; fi\n")
            .into_bytes()
    }

    /// A release as the publisher writes it, for `version`: core manifest,
    /// its envelope, the binary, and the binary's envelope.
    struct Release {
        manifest: Vec<u8>,
        core_envelope: Vec<u8>,
        binary: Vec<u8>,
        asset_envelope: Vec<u8>,
    }

    fn release(version: &str, binary: Vec<u8>) -> Release {
        let manifest = CoreManifest::new(version, REV, NAR).unwrap().to_bytes();
        let core_envelope = CoreEnvelope::unsigned(&manifest).to_bytes();
        let asset_envelope =
            AssetEnvelope::unsigned(&sha256(&manifest), &sha256(&binary), binary.len() as u64)
                .to_bytes();
        Release {
            manifest,
            core_envelope,
            binary,
            asset_envelope,
        }
    }

    fn verified(release: &Release, version: &str) -> (VerifiedCore, VerifiedAsset) {
        let policy = crate::upgrade::RELEASE_POLICY;
        let core = verify_core(&release.manifest, &release.core_envelope, version, policy).unwrap();
        let asset = verify_asset_envelope(&core, &release.asset_envelope, policy).unwrap();
        (core, asset)
    }

    /// Put `binary` where `stage()` leaves a download.
    fn plant_partial(env: &ArtifactEnv, version: &str, binary: &[u8]) {
        let bin = env.partial_dir(version).join("bin");
        std::fs::create_dir_all(&bin).unwrap();
        std::fs::write(bin.join("hopnet"), binary).unwrap();
    }

    /// A finished staging of `version`, through the real `finish_stage`.
    fn plant_staged(env: &ArtifactEnv, version: &str) {
        let release = release(version, stub_binary(version));
        let (core, asset) = verified(&release, version);
        plant_partial(env, version, &release.binary);
        block_on(finish_stage(env, version, &core, &asset, "https://x/b")).unwrap();
    }

    fn block_on<F: Future>(f: F) -> F::Output {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(f)
    }

    fn code(version: &str) -> u32 {
        crate::version::parse_code(version).unwrap()
    }

    // Should: move a verified download into staged/v<version> and record
    // its provenance (rev, digests, source, policy) last.
    // Should: ask the binary its version with an empty environment.
    // Should not: leave the partial directory behind.
    #[test]
    fn finish_stage_moves_verified_bytes_into_place_and_records_them() {
        let dir = tmpdir("la-finish");
        let env = test_env(dir.path());
        let release = release("2026.12.1", stub_binary("2026.12.1"));
        let (core, asset) = verified(&release, "2026.12.1");
        plant_partial(&env, "2026.12.1", &release.binary);

        block_on(finish_stage(
            &env,
            "2026.12.1",
            &core,
            &asset,
            "https://x/b",
        ))
        .unwrap();

        assert!(env.staged_dir("2026.12.1").join("bin/hopnet").is_file());
        assert!(!env.partial_dir("2026.12.1").exists());
        let prov: Provenance =
            serde_json::from_slice(&std::fs::read(env.provenance_path("2026.12.1")).unwrap())
                .unwrap();
        assert_eq!(
            prov,
            Provenance {
                version: "2026.12.1".into(),
                target: TARGET.into(),
                rev: REV.into(),
                manifest_sha256: hex::encode(core.manifest_sha256),
                asset_sha256: hex::encode(sha256(&release.binary)),
                source_url: "https://x/b".into(),
                policy: "unsigned".into(),
            }
        );
    }

    // Should: refuse (permanently) bytes whose --version answers another
    // version than the release's.
    // Should not: stage them, record them, or leave the partial behind.
    #[test]
    fn finish_stage_refuses_bytes_that_disagree_with_the_release() {
        let dir = tmpdir("la-mismatch");
        let env = test_env(dir.path());
        let release = release("2026.12.1", stub_binary("2026.11.9"));
        let (core, asset) = verified(&release, "2026.12.1");
        plant_partial(&env, "2026.12.1", &release.binary);

        let err = block_on(finish_stage(&env, "2026.12.1", &core, &asset, "u")).unwrap_err();

        assert!(matches!(err, ProviderError::Permanent(_)), "{err}");
        assert!(!env.staged_dir("2026.12.1").exists());
        assert!(!env.provenance_path("2026.12.1").exists());
        assert!(!env.partial_dir("2026.12.1").exists());
    }

    // Should: give up on a binary that never answers --version.
    #[test]
    fn finish_stage_times_out_a_hanging_binary() {
        let dir = tmpdir("la-hang");
        let mut env = test_env(dir.path());
        env.version_timeout = Duration::from_millis(300);
        let release = release("2026.12.1", b"#!/bin/sh\nwhile :; do :; done\n".to_vec());
        let (core, asset) = verified(&release, "2026.12.1");
        plant_partial(&env, "2026.12.1", &release.binary);

        let err = block_on(finish_stage(&env, "2026.12.1", &core, &asset, "u")).unwrap_err();

        assert!(err.to_string().contains("timed out"), "{err}");
        assert!(!env.staged_dir("2026.12.1").exists());
    }

    /// A stub forge on 127.0.0.1: the releases list, one release by tag
    /// listing `assets`, and the asset bytes. Returns the releases URL.
    async fn serve_feed(version: &str, assets: Vec<(String, Vec<u8>)>) -> String {
        use axum::extract::{Path as UrlPath, State};
        use axum::routing::get;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let release = serde_json::json!({
            "tag_name": format!("v{version}"),
            "assets": assets.iter().map(|(name, _)| serde_json::json!({
                "name": name,
                "browser_download_url": format!("{base}/assets/{name}"),
            })).collect::<Vec<_>>(),
        });
        let list = serde_json::json!([release.clone()]);
        let files: std::sync::Arc<std::collections::HashMap<String, Vec<u8>>> =
            std::sync::Arc::new(assets.into_iter().collect());
        let app = axum::Router::new()
            .route("/releases", get(move || async move { axum::Json(list) }))
            .route(
                &format!("/releases/tags/v{version}"),
                get(move || async move { axum::Json(release) }),
            )
            .route(
                "/assets/{name}",
                get(
                    |State(files): State<
                        std::sync::Arc<std::collections::HashMap<String, Vec<u8>>>,
                    >,
                     UrlPath(name): UrlPath<String>| async move {
                        match files.get(&name) {
                            Some(bytes) => Ok(bytes.clone()),
                            None => Err(axum::http::StatusCode::NOT_FOUND),
                        }
                    },
                ),
            )
            .with_state(files);
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        format!("{base}/releases")
    }

    /// The four assets of `release` under their real names, with the
    /// binary's bytes replaced by `served` (to simulate a lying server).
    fn assets(version: &str, release: &Release, served: Vec<u8>) -> Vec<(String, Vec<u8>)> {
        use hopnet_common::release_feed::manifest::{
            core_manifest_name, envelope_name, static_asset_name,
        };
        let core = core_manifest_name(version);
        let binary = static_asset_name(version, TARGET);
        vec![
            (envelope_name(&core), release.core_envelope.clone()),
            (core, release.manifest.clone()),
            (envelope_name(&binary), release.asset_envelope.clone()),
            (binary, served),
        ]
    }

    // Impact: this is the whole fetch-static-artifact path a container
    // node runs, from the feed through the size-bounded stream to the
    // staged claim.
    // Should: stage a release from the feed and then report it staged.
    #[tokio::test(flavor = "multi_thread")]
    async fn stage_fetches_verifies_and_reports_from_a_feed() {
        let dir = tmpdir("la-e2e");
        let env = test_env(dir.path());
        let release = release("2026.12.1", stub_binary("2026.12.1"));
        let url = serve_feed(
            "2026.12.1",
            assets("2026.12.1", &release, release.binary.clone()),
        )
        .await;
        let provider = ArtifactProvider::new(env.clone(), url);

        provider.stage("2026.12.1").await.unwrap();

        let report = provider.report().await.unwrap();
        assert_eq!(
            report.available,
            [AvailableVersion {
                version: "2026.12.1".into(),
                staged: true,
                prerelease: false,
            }]
        );
    }

    // Impact: the envelope's size is what stops a hostile server from
    // filling the disk; it must stop the stream, not judge it afterwards.
    // Should: refuse (permanently) a binary longer than its envelope says.
    // Should: refuse (permanently) a binary of the right size but other
    // bytes.
    // Should not: leave anything staged or partial behind either way.
    #[tokio::test(flavor = "multi_thread")]
    async fn stage_refuses_bytes_the_envelope_does_not_describe() {
        let release = release("2026.12.1", stub_binary("2026.12.1"));
        let mut longer = release.binary.clone();
        longer.push(b'\n');
        let mut tampered = release.binary.clone();
        tampered[2] ^= 1;

        for served in [longer, tampered] {
            let dir = tmpdir("la-lying");
            let env = test_env(dir.path());
            let url = serve_feed("2026.12.1", assets("2026.12.1", &release, served)).await;
            let provider = ArtifactProvider::new(env.clone(), url);

            let err = provider.stage("2026.12.1").await.unwrap_err();

            assert!(matches!(err, ProviderError::Permanent(_)), "{err}");
            assert!(!env.staged_dir("2026.12.1").exists());
            assert!(!env.partial_dir("2026.12.1").exists());
        }
    }

    // Should: treat a release whose binary has no envelope yet as nothing
    // to stage (a transient wait).
    // Should not: report it available.
    #[tokio::test(flavor = "multi_thread")]
    async fn stage_waits_for_the_binary_envelope() {
        let dir = tmpdir("la-wait");
        let env = test_env(dir.path());
        let release = release("2026.12.1", stub_binary("2026.12.1"));
        let mut served = assets("2026.12.1", &release, release.binary.clone());
        served.retain(|(name, _)| !name.ends_with("-musl.sig"));
        let url = serve_feed("2026.12.1", served).await;
        let provider = ArtifactProvider::new(env.clone(), url);

        let err = provider.stage("2026.12.1").await.unwrap_err();

        assert!(matches!(err, ProviderError::Transient(_)), "{err}");
        assert!(provider.report().await.unwrap().available.is_empty());
    }

    // Should: mark staged only when binary, provenance and its own answer
    // agree.
    // Should not: claim a version the launcher refused, even when its
    // bytes verify.
    #[test]
    fn report_marking_requires_agreement_and_skips_the_refused() {
        let dir = tmpdir("la-mark");
        let env = test_env(dir.path());
        plant_staged(&env, "2026.12.1");
        plant_staged(&env, "2026.12.2");
        std::fs::remove_file(env.provenance_path("2026.12.2")).unwrap();
        plant_staged(&env, "2026.12.3");
        std::fs::write(dir.path().join(REFUSED_FILE), "2026.12.3\n").unwrap();

        let mut available: Vec<AvailableVersion> = ["2026.12.1", "2026.12.2", "2026.12.3"]
            .into_iter()
            .map(|v| AvailableVersion {
                version: v.into(),
                staged: false,
                prerelease: false,
            })
            .collect();
        mark_staged(&env, &mut available);

        let staged: Vec<bool> = available.iter().map(|v| v.staged).collect();
        assert_eq!(staged, [true, false, false]);
    }

    // Should: flip profile to the staged generation with a relative link,
    // and keep the generation it replaced as profile.prev.
    #[test]
    fn activation_flips_relative_links_and_keeps_the_previous() {
        let dir = tmpdir("la-flip");
        let env = test_env(dir.path());
        plant_staged(&env, "2026.12.1");
        plant_staged(&env, "2026.12.2");

        try_activate_with(&env, code("2026.12.1")).unwrap();
        assert_eq!(
            std::fs::read_link(env.profile()).unwrap(),
            Path::new("staged/v2026.12.1")
        );
        assert!(std::fs::symlink_metadata(env.profile_prev()).is_err());

        try_activate_with(&env, code("2026.12.2")).unwrap();
        assert_eq!(
            std::fs::read_link(env.profile()).unwrap(),
            Path::new("staged/v2026.12.2")
        );
        assert_eq!(
            std::fs::read_link(env.profile_prev()).unwrap(),
            Path::new("staged/v2026.12.1")
        );
        assert!(env.profile().join("bin/hopnet").is_file());
    }

    // Should not: re-flip to the generation the profile already names
    // (the crash-loop guard).
    #[test]
    fn activation_refuses_a_reflip() {
        let dir = tmpdir("la-reflip");
        let env = test_env(dir.path());
        plant_staged(&env, "2026.12.1");
        try_activate_with(&env, code("2026.12.1")).unwrap();

        let err = try_activate_with(&env, code("2026.12.1")).unwrap_err();

        assert!(err.contains("crash-loop guard"), "{err}");
    }

    // Impact: the launcher's verdict that a release can't boot must stick;
    // flipping back to it would loop the node through the same aborts.
    // Should not: flip to a version named in activation-refused.
    // Should not: flip at all when the deployment opted out.
    #[test]
    fn activation_honours_the_refusal_and_the_opt_out() {
        let dir = tmpdir("la-refused");
        let mut env = test_env(dir.path());
        plant_staged(&env, "2026.12.1");
        std::fs::write(dir.path().join(REFUSED_FILE), "2026.12.1\n").unwrap();

        let err = try_activate_with(&env, code("2026.12.1")).unwrap_err();
        assert!(err.contains(REFUSED_FILE), "{err}");

        std::fs::remove_file(dir.path().join(REFUSED_FILE)).unwrap();
        env.auto_activate = false;
        assert!(try_activate_with(&env, code("2026.12.1")).is_err());
        assert!(std::fs::symlink_metadata(env.profile()).is_err());
    }

    // Impact: the mesh may require any staged version newer than the
    // running one, not only the newest, so those must survive a flip.
    // Should: keep what profile and profile.prev point at and every staged
    // version newer than profile after a flip.
    // Should: delete older generations with their records.
    // Should not: touch a staging still in progress.
    #[test]
    fn retention_keeps_profile_prev_and_everything_newer() {
        let dir = tmpdir("la-retain");
        let env = test_env(dir.path());
        for v in ["2026.12.1", "2026.12.2", "2026.12.3", "2026.12.4"] {
            plant_staged(&env, v);
        }
        plant_partial(&env, "2026.12.5", b"downloading");

        try_activate_with(&env, code("2026.12.1")).unwrap();
        try_activate_with(&env, code("2026.12.2")).unwrap();
        try_activate_with(&env, code("2026.12.3")).unwrap();

        for (v, kept) in [
            ("2026.12.1", false), // older than profile.prev
            ("2026.12.2", true),  // profile.prev
            ("2026.12.3", true),  // profile
            ("2026.12.4", true),  // a later boundary may require it
        ] {
            assert_eq!(env.staged_dir(v).exists(), kept, "{v}");
            assert_eq!(env.provenance_path(v).exists(), kept, "{v} record");
        }
        assert!(env.partial_dir("2026.12.5").exists());
    }

    // Should: resolve the contract only when selected with a root.
    // Should not: resolve a partial contract.
    #[test]
    fn from_lookup_requires_the_root() {
        let full = |k: &str| match k {
            "HOPNET_UPGRADE_PROVIDER" => Some(PROVIDER.to_string()),
            ENV_LAUNCH_ROOT => Some("/data".to_string()),
            _ => None,
        };
        let env = ArtifactEnv::from_lookup(full).expect("full contract");
        assert_eq!(env.root, Path::new("/data"));
        assert_eq!(Some(env.target), build_target());
        assert!(env.auto_stage && env.auto_activate);

        let no_root = |k: &str| (k == "HOPNET_UPGRADE_PROVIDER").then(|| PROVIDER.to_string());
        assert!(ArtifactEnv::from_lookup(no_root).is_none());
        assert!(ArtifactEnv::from_lookup(|_| None).is_none());
    }

    // A one-off against real release output (RFC-029 S5 verification):
    // HOPNET_TEST_RELEASE_DIR holds what `hopnet-release assemble` wrote
    // for HOPNET_TEST_RELEASE_VERSION, including the real static binary.
    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "needs a real release directory; see the comment"]
    async fn stage_a_real_static_release() {
        let dir = std::env::var("HOPNET_TEST_RELEASE_DIR").unwrap();
        let version = std::env::var("HOPNET_TEST_RELEASE_VERSION").unwrap();
        let assets: Vec<(String, Vec<u8>)> = std::fs::read_dir(&dir)
            .unwrap()
            .map(|e| e.unwrap())
            .map(|e| {
                (
                    e.file_name().into_string().unwrap(),
                    std::fs::read(e.path()).unwrap(),
                )
            })
            .collect();
        let root = tmpdir("la-real");
        let env = test_env(root.path());
        let url = serve_feed(&version, assets).await;
        let provider = ArtifactProvider::new(env.clone(), url);

        provider.stage(&version).await.unwrap();
        try_activate_with(&env, code(&version)).unwrap();

        assert_eq!(
            answered_version_sync(&env.profile().join("bin/hopnet"), env.version_timeout).unwrap(),
            version
        );
    }
}

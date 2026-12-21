//! `hopnet launch` and `hopnet health` (RFC-029 §Activation and the
//! Launcher).
//!
//! The launcher is the seed binary's minimal parent mode: it seeds the
//! profile in the data directory, runs `profile/bin/hopnet` as its child,
//! accounts for every exit, and turns a release that can't boot into a
//! park on the old bytes. It is frozen at the seed's version, so what it
//! reads ([`crate::upgrade::launch_layout`]) is a stable interface.
//!
//! [`plan`] decides what to run, over the filesystem only, and is tested
//! here; [`process`] runs it (Linux: pdeathsig, signals, reaping).

pub mod accounting;
pub mod health;
#[cfg(target_os = "linux")]
pub mod process;

use std::path::{Path, PathBuf};
use std::time::Duration;

use crate::seed_guard::Decision;
use crate::upgrade::launch_layout::{LAYOUT_VERSION, Layout, REFUSED_FILE};

/// Set on the child when the launcher ran the seed because of a fault in
/// the data directory: the node parks at boot and reports it.
pub const ENV_FAULT: &str = "HOPNET_LAUNCH_FAULT";
/// How long a copied seed gets to answer `--version`.
pub const PROBE_TIMEOUT: Duration = Duration::from_secs(10);

/// The binary the launcher itself is: its bytes and the version they are.
#[derive(Debug, Clone, Copy)]
pub struct Seed<'a> {
    pub exe: &'a Path,
    pub version: &'a str,
}

/// What to run, and how to account for it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LaunchPlan {
    pub exe: PathBuf,
    pub version: String,
    /// The reason the seed runs in place of the profile, passed as
    /// [`ENV_FAULT`].
    pub fault: Option<String>,
    /// The profile's target, with a different `profile.prev` to fall
    /// back to: three aborts refuse it.
    pub refusable: bool,
}

impl LaunchPlan {
    /// Run the seed from where it is, with the fault named.
    pub fn fault(seed: &Seed, reason: String) -> Self {
        Self {
            exe: seed.exe.to_path_buf(),
            version: seed.version.to_string(),
            fault: Some(reason),
            refusable: false,
        }
    }
}

/// Decide what to run, in order: the data directory is writable, its
/// `layout` is one this launcher knows, the profile is seeded (or moved
/// to a newer seed the mesh allows, via `guard`), and the launcher's
/// refusal is honoured by running `profile.prev`. Any fault runs the seed
/// with the reason.
pub fn plan(
    layout: Layout,
    seed: &Seed,
    guard: impl Fn(u32) -> Decision,
    probe_timeout: Duration,
) -> LaunchPlan {
    if let Err(e) = std::fs::create_dir_all(layout.stage_dir()) {
        return LaunchPlan::fault(
            seed,
            format!(
                "data directory {} is not writable: {e}",
                layout.root().display()
            ),
        );
    }
    if let Err(reason) = check_layout(layout) {
        return LaunchPlan::fault(seed, reason);
    }

    if wants_seed(layout, seed, guard)
        && let Err(reason) = install_seed(layout, seed, probe_timeout)
    {
        return LaunchPlan::fault(seed, reason);
    }

    let Some(target) = layout.profile_version() else {
        return LaunchPlan::fault(seed, "no profile after seeding".into());
    };
    let prev = layout
        .prev_version()
        .filter(|p| *p != target && has_binary(&layout.staged_dir(p)));
    if layout.refused().as_deref() == Some(target.as_str()) {
        return match prev {
            Some(prev) => LaunchPlan {
                exe: layout.profile_prev().join("bin/hopnet"),
                version: prev,
                fault: None,
                refusable: false,
            },
            None => LaunchPlan::fault(
                seed,
                format!("v{target} is named in {REFUSED_FILE} and there is no previous generation"),
            ),
        };
    }
    LaunchPlan {
        exe: layout.profile().join("bin/hopnet"),
        version: target,
        fault: None,
        refusable: prev.is_some(),
    }
}

fn has_binary(generation: &Path) -> bool {
    generation.join("bin/hopnet").is_file()
}

/// `layout` absent: write this launcher's version. Present: it must be
/// one this launcher knows.
fn check_layout(layout: Layout) -> Result<(), String> {
    let path = layout.layout_file();
    match std::fs::read_to_string(&path) {
        Ok(raw) if raw.trim() == LAYOUT_VERSION => Ok(()),
        Ok(raw) => Err(format!(
            "{} names layout {:?}, which this launcher (layout {LAYOUT_VERSION}) doesn't know: \
             update the image",
            path.display(),
            raw.trim()
        )),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            std::fs::write(&path, format!("{LAYOUT_VERSION}\n"))
                .map_err(|e| format!("write {}: {e}", path.display()))
        }
        Err(e) => Err(format!("read {}: {e}", path.display())),
    }
}

/// Whether the seed's bytes go into the profile: when there is no usable
/// profile, or the seed is newer and seed-guard allows it (RFC-025).
fn wants_seed(layout: Layout, seed: &Seed, guard: impl Fn(u32) -> Decision) -> bool {
    let current = layout
        .profile_version()
        .filter(|v| has_binary(&layout.staged_dir(v)))
        .and_then(|v| crate::version::parse_code(&v));
    let Some(current) = current else {
        return true;
    };
    match crate::version::parse_code(seed.version) {
        Some(seed_code) if seed_code > current => {
            let allowed = guard(seed_code) == Decision::Allow;
            if !allowed {
                eprintln!(
                    "hopnet launch: seed v{} held by seed-guard (beyond the mesh's \
                     agreed version); the profile stays on v{}",
                    seed.version,
                    crate::version::format_code(current)
                );
            }
            allowed
        }
        _ => false,
    }
}

/// Copy the seed into `staged/v<seed>` through a partial directory, check
/// the copy runs and answers its version (this is where a `noexec` volume
/// shows), then flip the profile to it.
fn install_seed(layout: Layout, seed: &Seed, probe_timeout: Duration) -> Result<(), String> {
    use std::os::unix::fs::PermissionsExt;
    let partial = layout.partial_dir(seed.version);
    let result = (|| {
        remove_if_present(&partial)?;
        let binary = partial.join("bin/hopnet");
        std::fs::create_dir_all(partial.join("bin"))
            .map_err(|e| format!("create {}: {e}", partial.display()))?;
        std::fs::copy(seed.exe, &binary).map_err(|e| {
            format!(
                "copy the seed {} into {}: {e}",
                seed.exe.display(),
                binary.display()
            )
        })?;
        std::fs::set_permissions(&binary, std::fs::Permissions::from_mode(0o755))
            .map_err(|e| format!("chmod {}: {e}", binary.display()))?;
        let answered =
            crate::upgrade::linux_artifact::answered_version_sync(&binary, probe_timeout).map_err(
                |e| {
                    format!(
                        "the seed copied into {} can't run ({e}): is the volume mounted noexec?",
                        layout.root().display()
                    )
                },
            )?;
        if answered != seed.version {
            return Err(format!(
                "the seed copy answers --version {answered:?}, expected {:?}",
                seed.version
            ));
        }
        let staged = layout.staged_dir(seed.version);
        remove_if_present(&staged)?;
        std::fs::rename(&partial, &staged)
            .map_err(|e| format!("move into {}: {e}", staged.display()))?;
        layout.flip_to(seed.version)
    })();
    if result.is_err() {
        let _ = std::fs::remove_dir_all(&partial);
    }
    result
}

fn remove_if_present(dir: &Path) -> Result<(), String> {
    match std::fs::remove_dir_all(dir) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(format!("clear {}: {e}", dir.display())),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    const SEED: &str = "2026.12.2";

    /// A stub binary answering `--version` with `version`.
    fn stub(path: &Path, version: &str) {
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, format!("#!/bin/sh\necho {version}\n")).unwrap();
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o755)).unwrap();
    }

    struct Fixture {
        _dir: tempfile::TempDir,
        root: PathBuf,
        seed_exe: PathBuf,
    }

    impl Fixture {
        fn new() -> Self {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("data");
            let seed_exe = dir.path().join("image/bin/hopnet");
            stub(&seed_exe, SEED);
            Self {
                _dir: dir,
                root,
                seed_exe,
            }
        }

        fn layout(&self) -> Layout<'_> {
            Layout::new(&self.root)
        }

        fn seed(&self) -> Seed<'_> {
            Seed {
                exe: &self.seed_exe,
                version: SEED,
            }
        }

        /// A staged generation, and the profile flipped to it.
        fn staged(&self, version: &str) {
            stub(
                &self.layout().staged_dir(version).join("bin/hopnet"),
                version,
            );
            self.layout().flip_to(version).unwrap();
        }

        fn plan(&self, guard: Decision) -> LaunchPlan {
            plan(self.layout(), &self.seed(), |_| guard, PROBE_TIMEOUT)
        }
    }

    // Should: seed a fresh data directory with a copy of its own bytes,
    // point the profile at it, write the layout version, and run it.
    #[test]
    fn a_fresh_root_is_seeded() {
        let f = Fixture::new();

        let plan = f.plan(Decision::Hold);

        assert_eq!(plan.exe, f.root.join("profile/bin/hopnet"));
        assert_eq!(plan.version, SEED);
        assert_eq!(plan.fault, None);
        assert!(!plan.refusable);
        assert_eq!(
            std::fs::read_link(f.layout().profile()).unwrap(),
            Path::new("staged/v2026.12.2")
        );
        assert!(f.layout().staged_dir(SEED).join("bin/hopnet").is_file());
        assert_eq!(
            std::fs::read_to_string(f.layout().layout_file()).unwrap(),
            "1\n"
        );
    }

    // Should: move the profile to a newer seed the mesh allows, keeping
    // the old generation as profile.prev (so it is refusable).
    // Should not: move it when seed-guard holds.
    #[test]
    fn a_newer_seed_moves_the_profile_only_when_allowed() {
        let f = Fixture::new();
        f.staged("2026.12.1");

        let held = f.plan(Decision::Hold);
        assert_eq!(held.version, "2026.12.1");

        let allowed = f.plan(Decision::Allow);
        assert_eq!(allowed.version, SEED);
        assert!(allowed.refusable);
        assert_eq!(f.layout().prev_version().as_deref(), Some("2026.12.1"));
    }

    // Should not: replace a profile that is newer than the seed.
    #[test]
    fn an_older_seed_leaves_the_profile_alone() {
        let f = Fixture::new();
        f.staged("2026.12.1");
        f.staged("2026.12.9");

        let plan = f.plan(Decision::Allow);

        assert_eq!(plan.version, "2026.12.9");
        assert!(plan.refusable);
    }

    // Impact: the launcher's own verdict is what stops a release that
    // can't boot from looping; the old bytes then park at gate 1.
    // Should: run profile.prev when the profile's target is refused.
    // Should: run the seed with a fault when there is nothing to fall back
    // to.
    #[test]
    fn a_refused_target_runs_the_previous_generation() {
        let f = Fixture::new();
        f.staged("2026.12.3");
        f.staged("2026.12.4");
        std::fs::write(f.layout().refused_path(), "2026.12.4\n").unwrap();

        let plan = f.plan(Decision::Hold);
        assert_eq!(plan.exe, f.root.join("profile.prev/bin/hopnet"));
        assert_eq!(plan.version, "2026.12.3");
        assert!(!plan.refusable);

        std::fs::remove_file(f.layout().profile_prev()).unwrap();
        let plan = f.plan(Decision::Hold);
        assert_eq!(plan.exe, f.seed_exe);
        assert!(plan.fault.unwrap().contains(REFUSED_FILE));
    }

    // Should: run the seed with a fault for a layout it doesn't know,
    // leaving the profile untouched.
    #[test]
    fn an_unknown_layout_is_a_fault() {
        let f = Fixture::new();
        f.staged("2026.12.1");
        std::fs::write(f.layout().layout_file(), "2\n").unwrap();

        let plan = f.plan(Decision::Allow);

        assert_eq!(plan.exe, f.seed_exe);
        assert!(plan.fault.unwrap().contains("layout"));
        assert_eq!(f.layout().profile_version().as_deref(), Some("2026.12.1"));
    }

    // Should: run the seed with a fault when its copy in the volume can't
    // run (what a noexec mount looks like), leaving no partial copy.
    #[test]
    fn a_seed_copy_that_cannot_run_is_a_fault() {
        let f = Fixture::new();
        // A seed whose bytes don't answer as a binary: the copy is made,
        // and the probe is what fails, as on a noexec volume.
        std::fs::write(&f.seed_exe, b"\x7fELF-not-really").unwrap();

        let plan = f.plan(Decision::Allow);

        assert_eq!(plan.exe, f.seed_exe);
        assert!(plan.fault.unwrap().contains("noexec"));
        assert!(!f.layout().partial_dir(SEED).exists());
        assert!(f.layout().profile_version().is_none());
    }

    // Should: run the seed with a fault when the data directory can't be
    // written.
    #[test]
    fn an_unwritable_root_is_a_fault() {
        let f = Fixture::new();
        std::fs::create_dir_all(&f.root).unwrap();
        std::fs::set_permissions(&f.root, std::fs::Permissions::from_mode(0o555)).unwrap();

        let plan = f.plan(Decision::Allow);

        std::fs::set_permissions(&f.root, std::fs::Permissions::from_mode(0o755)).unwrap();
        // Root ignores permissions; the case only means something as a user.
        if running_as_root() {
            return;
        }
        assert_eq!(plan.exe, f.seed_exe);
        assert!(plan.fault.unwrap().contains("not writable"));
    }

    fn running_as_root() -> bool {
        std::fs::metadata("/proc/self")
            .map(|m| std::os::unix::fs::MetadataExt::uid(&m) == 0)
            .unwrap_or(false)
    }
}

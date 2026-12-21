//! The data-directory layout shared by the `linux-artifact` provider and
//! the launcher (RFC-029 §The Deployment Contract). One definition, so the
//! node that writes a profile and the launcher that runs it can't drift.
//!
//! This is a stable interface: a launcher frozen at release N reads
//! profiles written by any later release, so changes are additive only,
//! and a new incompatible shape needs a new [`LAYOUT_VERSION`].
//!
//! - `profile` → `staged/v<version>` (relative), `profile.prev`
//! - `staged/v<version>/bin/hopnet`, `staged/v<version>.json`
//! - `layout`: the contract version, written by the launcher
//! - `launch-state`: the launcher's abort accounting
//! - `activation-refused`: a version the launcher found can't boot

use std::path::{Path, PathBuf};

/// The layout contract version the launcher writes into `layout`.
pub const LAYOUT_VERSION: &str = "1";
/// Written by the launcher, naming the one release it refused to keep
/// running (RFC-029 §Abort accounting).
pub const REFUSED_FILE: &str = "activation-refused";

/// A view of the layout under one data directory.
#[derive(Debug, Clone, Copy)]
pub struct Layout<'a> {
    root: &'a Path,
}

impl<'a> Layout<'a> {
    pub fn new(root: &'a Path) -> Self {
        Self { root }
    }

    pub fn root(&self) -> &Path {
        self.root
    }

    pub fn stage_dir(&self) -> PathBuf {
        self.root.join("staged")
    }

    pub fn staged_dir(&self, version: &str) -> PathBuf {
        self.stage_dir().join(format!("v{version}"))
    }

    pub fn partial_dir(&self, version: &str) -> PathBuf {
        self.stage_dir().join(format!(".partial-v{version}"))
    }

    pub fn provenance_path(&self, version: &str) -> PathBuf {
        self.stage_dir().join(format!("v{version}.json"))
    }

    pub fn profile(&self) -> PathBuf {
        self.root.join("profile")
    }

    pub fn profile_prev(&self) -> PathBuf {
        self.root.join("profile.prev")
    }

    pub fn layout_file(&self) -> PathBuf {
        self.root.join("layout")
    }

    pub fn launch_state(&self) -> PathBuf {
        self.root.join("launch-state")
    }

    pub fn refused_path(&self) -> PathBuf {
        self.root.join(REFUSED_FILE)
    }

    pub fn lock_path(&self) -> PathBuf {
        self.root.join(".launch-lock")
    }

    /// What a profile link names for `version`: relative, so the same
    /// volume works at any mount path.
    pub fn link_target(version: &str) -> PathBuf {
        PathBuf::from(format!("staged/v{version}"))
    }

    /// The version `profile` names, if it is a link of the layout's shape.
    pub fn profile_version(&self) -> Option<String> {
        link_version(&self.profile())
    }

    /// The version `profile.prev` names.
    pub fn prev_version(&self) -> Option<String> {
        link_version(&self.profile_prev())
    }

    /// The version the launcher refused, if any.
    pub fn refused(&self) -> Option<String> {
        let raw = std::fs::read_to_string(self.refused_path()).ok()?;
        let version = raw.trim();
        (!version.is_empty()).then(|| version.to_string())
    }

    /// Point `profile.prev` at what `profile` names (if anything), then
    /// `profile` at `version`'s staged generation.
    pub fn flip_to(&self, version: &str) -> Result<(), String> {
        if let Ok(current) = std::fs::read_link(self.profile()) {
            relink(&self.profile_prev(), &current)?;
        }
        relink(&self.profile(), &Self::link_target(version))
    }
}

/// The version a `staged/v<version>` link names.
fn link_version(link: &Path) -> Option<String> {
    let target = std::fs::read_link(link).ok()?;
    let name = target.file_name()?.to_str()?;
    name.strip_prefix('v').map(str::to_string)
}

/// Replace the symlink at `path` with one to `target`, atomically: a temp
/// link, then a rename over the old one.
pub fn relink(path: &Path, target: &Path) -> Result<(), String> {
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

#[cfg(test)]
mod tests {
    use super::*;

    // Should: flip profile to a relative staged link and keep what it
    // named as profile.prev.
    // Should: read back both versions from the links.
    #[test]
    fn flip_keeps_the_previous_generation() {
        let dir = tempfile::tempdir().unwrap();
        let layout = Layout::new(dir.path());

        layout.flip_to("2026.12.1").unwrap();
        assert_eq!(layout.profile_version().as_deref(), Some("2026.12.1"));
        assert_eq!(layout.prev_version(), None);

        layout.flip_to("2026.12.2").unwrap();
        assert_eq!(
            std::fs::read_link(layout.profile()).unwrap(),
            Path::new("staged/v2026.12.2")
        );
        assert_eq!(layout.profile_version().as_deref(), Some("2026.12.2"));
        assert_eq!(layout.prev_version().as_deref(), Some("2026.12.1"));
    }
}

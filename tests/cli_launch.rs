//! CLI contract for the RFC-029 launcher: `hopnet launch` runs the
//! profile as its child, passes its exit status through, forwards stops,
//! and refuses a release that keeps dying at boot, falling back to
//! `profile.prev`.
//!
//! The node is a fake: a shell script planted as the profile's
//! generation, doing what `<root>/mode` says. The profile is pre-seeded
//! at this build's own version, so the launcher never copies itself.
//!
//! Run explicitly (not part of `--lib --bins`):
//! `cargo test -p hopnet --test cli_launch --features skip-frontend`

use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::process::{Child, Command, ExitStatus};
use std::time::{Duration, Instant};

const CURRENT: &str = env!("CARGO_PKG_VERSION");
const PREV: &str = "2026.1.1";

/// A data directory with two fake generations: `CURRENT` (the profile)
/// and `PREV` (`profile.prev`), each logging its name to `<root>/ran`.
struct Root {
    dir: tempfile::TempDir,
}

impl Root {
    fn new() -> Self {
        let root = Self {
            dir: tempfile::tempdir().unwrap(),
        };
        root.plant(PREV, "prev");
        root.plant(CURRENT, "current");
        root.link("profile.prev", PREV);
        root.link("profile", CURRENT);
        root
    }

    fn path(&self) -> &Path {
        self.dir.path()
    }

    fn plant(&self, version: &str, name: &str) {
        let bin = self.path().join(format!("staged/v{version}/bin"));
        std::fs::create_dir_all(&bin).unwrap();
        let script = format!(
            r#"#!/bin/sh
echo {name} >> "$HOPNET_LAUNCH_ROOT/ran"
case "$(cat "$HOPNET_LAUNCH_ROOT/mode")" in
  exit0) exit 0 ;;
  panic) exit 101 ;;
  restart) exit 75 ;;
  sigkill) kill -9 $$ ;;
  wait) exec sleep 30 ;;
esac
exit 9
"#
        );
        let path = bin.join("hopnet");
        std::fs::write(&path, script).unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
    }

    fn link(&self, name: &str, version: &str) {
        std::os::unix::fs::symlink(format!("staged/v{version}"), self.path().join(name)).unwrap();
    }

    fn mode(&self, mode: &str) {
        std::fs::write(self.path().join("mode"), mode).unwrap();
    }

    fn ran(&self) -> Vec<String> {
        std::fs::read_to_string(self.path().join("ran"))
            .unwrap_or_default()
            .lines()
            .map(str::to_string)
            .collect()
    }

    fn refused(&self) -> Option<String> {
        std::fs::read_to_string(self.path().join("activation-refused"))
            .ok()
            .map(|s| s.trim().to_string())
    }

    fn command(&self) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_hopnet"));
        command
            .arg("launch")
            .env("HOPNET_LAUNCH_ROOT", self.path())
            .env("XDG_DATA_HOME", self.path().join("xdg"))
            .env_remove("HOPNET_DATA_DIR")
            .env_remove("HOPNET_LAUNCH_FAULT");
        command
    }

    fn launch(&self) -> ExitStatus {
        self.command().status().expect("spawn hopnet launch")
    }

    fn spawn(&self) -> Child {
        self.command().spawn().expect("spawn hopnet launch")
    }
}

fn wait_for(what: &str, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while !done() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        std::thread::sleep(Duration::from_millis(20));
    }
}

// Impact: a release that dies during startup would otherwise loop under
// the supervisor forever; this is RFC-021 rule 3 for containers.
// Should: count a clean exit, a panic's 101 and a SIGKILL at boot alike,
// and refuse the profile's release on the third.
// Should: run profile.prev on the next start, which is what parks.
#[test]
fn three_boot_deaths_refuse_the_release_and_fall_back() {
    let root = Root::new();

    for (mode, code) in [("exit0", Some(0)), ("panic", Some(101)), ("sigkill", None)] {
        assert_eq!(root.refused(), None, "refused before {mode}");
        root.mode(mode);
        let status = root.launch();
        match code {
            Some(code) => assert_eq!(status.code(), Some(code), "{mode}"),
            // 128 + SIGKILL, the launcher's own exit for a signal.
            None => assert_eq!(status.code(), Some(137), "{mode}"),
        }
    }
    assert_eq!(root.refused().as_deref(), Some(CURRENT));

    root.mode("exit0");
    root.launch();
    assert_eq!(root.ran(), ["current", "current", "current", "prev"]);
}

// Impact: exit 75 is how a node crosses a boundary; counting it would
// refuse a release for upgrading.
// Should: pass 75 through to the supervisor.
// Should not: count it toward a refusal.
#[test]
fn a_requested_restart_passes_through_uncounted() {
    let root = Root::new();
    root.mode("restart");

    for _ in 0..4 {
        assert_eq!(root.launch().code(), Some(75));
    }

    assert_eq!(root.refused(), None);
}

// Should: forward SIGTERM to the node and exit with its status (143).
// Should not: count a stop it forwarded as an abort.
#[test]
fn a_stop_is_forwarded_and_not_counted() {
    let root = Root::new();
    root.mode("wait");

    for _ in 0..3 {
        let before = root.ran().len();
        let mut launcher = root.spawn();
        wait_for("the node to start", || root.ran().len() > before);
        let pid = launcher.id().to_string();
        assert!(
            Command::new("kill")
                .args(["-TERM", &pid])
                .status()
                .unwrap()
                .success()
        );
        assert_eq!(launcher.wait().unwrap().code(), Some(143));
    }

    assert_eq!(root.refused(), None);
}

// Should: refuse to run a second launcher on a data directory another
// one owns, with a non-zero exit and without starting a node.
#[test]
fn a_second_launcher_is_turned_away() {
    let root = Root::new();
    root.mode("wait");
    let mut first = root.spawn();
    wait_for("the first node to start", || !root.ran().is_empty());

    let second = root.launch();

    assert_eq!(second.code(), Some(1));
    assert_eq!(root.ran().len(), 1);
    let _ = first.kill();
    let _ = first.wait();
}

// Should: exit 2 without a data directory.
#[test]
fn launch_needs_its_root() {
    let status = Command::new(env!("CARGO_BIN_EXE_hopnet"))
        .arg("launch")
        .env_remove("HOPNET_LAUNCH_ROOT")
        .status()
        .unwrap();
    assert_eq!(status.code(), Some(2));
}

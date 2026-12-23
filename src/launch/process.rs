//! The launcher's process side (Linux): take the data directory's lock,
//! run the planned binary as a child that dies with the launcher, forward
//! stop signals, reap every child that reaches it (it may be PID 1), then
//! account for the run and exit with the child's status.

use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use rustix::process::{Pid, Signal, WaitOptions};
use tokio::signal::unix::{SignalKind, signal};

use super::accounting::{self, LaunchState, Outcome, Run, Verdict};
use super::{ENV_FAULT, LaunchPlan, PROBE_TIMEOUT, Seed};
use crate::upgrade::launch_layout::Layout;
use crate::upgrade::linux_artifact::ENV_LAUNCH_ROOT;

/// Exit status when another launcher owns the data directory.
const EXIT_LOCKED: i32 = 1;
const EXIT_USAGE: i32 = 2;

/// ETXTBSY: a binary written moments ago may still be open for writing in
/// some other process's forked child; exec refuses until it closes.
const BUSY_RETRIES: u32 = 20;
const BUSY_BACKOFF: Duration = Duration::from_millis(25);

/// `hopnet launch`: returns the process exit status.
pub async fn main_launch() -> i32 {
    let Some(root) = std::env::var_os(ENV_LAUNCH_ROOT).map(PathBuf::from) else {
        eprintln!("usage: {ENV_LAUNCH_ROOT}=<data directory> hopnet launch");
        return EXIT_USAGE;
    };
    let layout = Layout::new(&root);
    // An unwritable directory can't hold the lock either: go on without
    // it, and the plan runs the seed with that fault.
    let _lock = match take_lock(layout) {
        Ok(Some(lock)) => Some(lock),
        Ok(None) => {
            eprintln!(
                "hopnet launch: another launcher owns {}; exiting",
                root.display()
            );
            return EXIT_LOCKED;
        }
        Err(_) => None,
    };
    let exe = match std::env::current_exe() {
        Ok(exe) => exe,
        Err(e) => {
            eprintln!("hopnet launch: can't find its own binary: {e}");
            return 1;
        }
    };
    let seed = Seed {
        exe: &exe,
        version: crate::version::running_version_str(),
    };
    let plan = super::plan(layout, &seed, crate::seed_guard::decide_now, PROBE_TIMEOUT);
    run(layout, &seed, plan).await
}

/// flock `<root>/.launch-lock`, held for the launcher's life. `Ok(None)`:
/// another launcher holds it. Separate from the node's `.instance-lock`,
/// which the child takes.
fn take_lock(layout: Layout) -> std::io::Result<Option<std::fs::File>> {
    use fs4::fs_std::FileExt;
    std::fs::create_dir_all(layout.root())?;
    let file = std::fs::File::create(layout.lock_path())?;
    Ok(file.try_lock_exclusive()?.then_some(file))
}

/// Run `plan`, falling back to the seed with a fault if its binary won't
/// even start; account for the run; return the exit status.
async fn run(layout: Layout<'_>, seed: &Seed<'_>, plan: LaunchPlan) -> i32 {
    // Registered before the child exists, so no stop is ever lost to the
    // default disposition between spawn and the forwarders starting.
    let mut streams = Vec::new();
    for (kind, sig) in [
        (SignalKind::terminate(), Signal::TERM),
        (SignalKind::interrupt(), Signal::INT),
        (SignalKind::hangup(), Signal::HUP),
        (SignalKind::quit(), Signal::QUIT),
    ] {
        match signal(kind) {
            Ok(stream) => streams.push((stream, sig)),
            Err(e) => eprintln!("hopnet launch: can't watch {sig:?}: {e}"),
        }
    }

    let (plan, pid) = match spawn(&plan) {
        Ok(pid) => (plan, pid),
        Err(e) if plan.fault.is_none() => {
            let reason = format!("can't run {}: {e}", plan.exe.display());
            eprintln!("hopnet launch: {reason}; running the seed instead");
            let fallback = LaunchPlan::fault(seed, reason);
            match spawn(&fallback) {
                Ok(pid) => (fallback, pid),
                Err(e) => {
                    eprintln!("hopnet launch: can't run the seed either: {e}");
                    return 1;
                }
            }
        }
        Err(e) => {
            eprintln!("hopnet launch: can't run {}: {e}", plan.exe.display());
            return 1;
        }
    };
    let started = Instant::now();
    if let Some(fault) = &plan.fault {
        eprintln!(
            "hopnet launch: running the seed v{} ({fault})",
            plan.version
        );
    } else {
        eprintln!(
            "hopnet launch: running v{} ({})",
            plan.version,
            plan.exe.display()
        );
    }

    let forwarded = Arc::new(AtomicBool::new(false));
    for (mut stream, sig) in streams {
        let forwarded = forwarded.clone();
        tokio::spawn(async move {
            while stream.recv().await.is_some() {
                forwarded.store(true, Ordering::SeqCst);
                let _ = rustix::process::kill_process(pid, sig);
            }
        });
    }

    let outcome = match tokio::task::spawn_blocking(move || reap_until(pid)).await {
        Ok(Ok(outcome)) => outcome,
        Ok(Err(e)) => {
            eprintln!("hopnet launch: waiting for the node: {e}");
            return 1;
        }
        Err(e) => {
            eprintln!("hopnet launch: waiter failed: {e}");
            return 1;
        }
    };

    let finished = Run {
        version: &plan.version,
        outcome,
        elapsed: started.elapsed(),
        stop_forwarded: forwarded.load(Ordering::SeqCst),
        refusable: plan.refusable,
    };
    account(layout, &finished);
    outcome.exit_code()
}

/// Spawn `plan`'s binary with the environment unchanged (plus the fault,
/// when there is one), set to receive SIGTERM if the launcher dies.
fn spawn(plan: &LaunchPlan) -> std::io::Result<Pid> {
    let launcher = rustix::process::getpid();
    let mut attempts = 0;
    loop {
        let mut command = std::process::Command::new(&plan.exe);
        match &plan.fault {
            Some(fault) => command.env(ENV_FAULT, fault),
            None => command.env_remove(ENV_FAULT),
        };
        // SAFETY: the closure runs between fork and exec in a threaded
        // process, so it must not allocate: two syscalls (prctl, getppid)
        // and errors as bare errnos.
        unsafe {
            command.pre_exec(move || {
                rustix::process::set_parent_process_death_signal(Some(Signal::TERM))?;
                // The launcher may have died before prctl took effect.
                if rustix::process::getppid() != Some(launcher) {
                    return Err(rustix::io::Errno::SRCH.into());
                }
                Ok(())
            });
        }
        match command.spawn() {
            Ok(child) => {
                let raw = i32::try_from(child.id()).map_err(std::io::Error::other)?;
                // The std handle is dropped unwaited on purpose: the reaper
                // below collects this child along with any orphan.
                return Pid::from_raw(raw).ok_or_else(|| std::io::Error::other("pid 0"));
            }
            Err(e) if is_busy(&e) && attempts < BUSY_RETRIES => {
                attempts += 1;
                std::thread::sleep(BUSY_BACKOFF);
            }
            Err(e) => return Err(e),
        }
    }
}

fn is_busy(e: &std::io::Error) -> bool {
    e.kind() == std::io::ErrorKind::ExecutableFileBusy
}

/// Wait for any child until `pid` ends, reaping everything else that
/// reaches this process on the way (orphans, when it is PID 1).
fn reap_until(pid: Pid) -> std::io::Result<Outcome> {
    loop {
        match rustix::process::wait(WaitOptions::empty()) {
            Ok(Some((reaped, status))) if reaped == pid => {
                return Ok(match (status.exit_status(), status.terminating_signal()) {
                    (Some(code), _) => Outcome::Exited(code),
                    (None, Some(signal)) => Outcome::Signaled(signal),
                    (None, None) => Outcome::Exited(1),
                });
            }
            Ok(_) => {}
            Err(rustix::io::Errno::INTR) => {}
            Err(e) => return Err(e.into()),
        }
    }
}

/// Record the run in `launch-state`, and write `activation-refused` when
/// the accounting says so. Failures are reported, never fatal: the exit
/// status still reaches the supervisor.
fn account(layout: Layout, run: &Run) {
    let state = LaunchState::parse(&std::fs::read(layout.launch_state()).unwrap_or_default());
    let (next, verdict) = accounting::record(&state, run);
    match serde_json::to_vec(&next) {
        Ok(json) => {
            if let Err(e) = write_atomic(&layout.launch_state(), &json) {
                eprintln!("hopnet launch: write launch-state: {e}");
            }
        }
        Err(e) => eprintln!("hopnet launch: encode launch-state: {e}"),
    }
    let ended = match run.outcome {
        Outcome::Exited(code) => format!("exited {code}"),
        Outcome::Signaled(signal) => format!("killed by signal {signal}"),
    };
    eprintln!(
        "hopnet launch: v{} {ended} after {:.1} s",
        run.version,
        run.elapsed.as_secs_f64()
    );
    if let Verdict::Refuse(version) = verdict {
        match write_atomic(&layout.refused_path(), format!("{version}\n").as_bytes()) {
            Ok(()) => eprintln!(
                "hopnet launch: v{version} died {} times within {} s of starting: refused; \
                 the next start runs the previous generation, which parks",
                accounting::ABORT_LIMIT,
                accounting::ABORT_WINDOW.as_secs()
            ),
            Err(e) => eprintln!("hopnet launch: write the refusal of v{version}: {e}"),
        }
    }
}

fn write_atomic(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    let tmp = path.with_extension("tmp");
    std::fs::write(&tmp, bytes)?;
    std::fs::rename(&tmp, path)
}

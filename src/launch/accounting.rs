//! Abort accounting (RFC-029 §Abort accounting, from exact outcomes): a
//! pure state machine over one run's outcome, so the launcher's process
//! side only observes and the rules are tested here.

use std::time::Duration;

use serde::{Deserialize, Serialize};

/// A run shorter than this, ending by anything but the restart code, is
/// an abort.
pub const ABORT_WINDOW: Duration = Duration::from_secs(60);
/// Aborts in a row that mark a release as unable to boot.
pub const ABORT_LIMIT: u32 = 3;
/// The node's "restart me through the profile" code (RFC-021).
pub const EXIT_RESTART: i32 = 75;

/// `launch-state`: the consecutive aborts of one version.
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LaunchState {
    pub format: u32,
    pub version: Option<String>,
    pub aborts: u32,
}

impl LaunchState {
    pub const FORMAT: u32 = 1;

    /// Read leniently: a missing or unreadable state is a fresh count,
    /// never a reason not to run.
    pub fn parse(raw: &[u8]) -> Self {
        serde_json::from_slice::<Self>(raw)
            .ok()
            .filter(|s| s.format == Self::FORMAT)
            .unwrap_or_default()
    }

    fn of(version: &str, aborts: u32) -> Self {
        Self {
            format: Self::FORMAT,
            version: Some(version.to_string()),
            aborts,
        }
    }
}

/// How the child ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    Exited(i32),
    Signaled(i32),
}

impl Outcome {
    /// The launcher's own exit status: the child's, so the supervisor sees
    /// 75; a signal as 128 + n, the shell convention.
    pub fn exit_code(self) -> i32 {
        match self {
            Self::Exited(code) => code,
            Self::Signaled(signal) => 128 + signal,
        }
    }
}

/// One finished run, as the launcher observed it.
#[derive(Debug, Clone)]
pub struct Run<'a> {
    pub version: &'a str,
    pub outcome: Outcome,
    pub elapsed: Duration,
    /// The launcher forwarded a stop signal: the run ended on request.
    pub stop_forwarded: bool,
    /// The run was the profile's target with a different `profile.prev`
    /// to fall back to: the target of a flip, which may be refused.
    pub refusable: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Verdict {
    Continue,
    /// Write `activation-refused` naming this version.
    Refuse(String),
}

/// The state after `run`, and what to do about it.
pub fn record(state: &LaunchState, run: &Run) -> (LaunchState, Verdict) {
    let requested = run.outcome == Outcome::Exited(EXIT_RESTART);
    if requested || run.stop_forwarded || run.elapsed >= ABORT_WINDOW {
        return (LaunchState::of(run.version, 0), Verdict::Continue);
    }
    let aborts = match state.version.as_deref() {
        Some(v) if v == run.version => state.aborts + 1,
        _ => 1,
    };
    if aborts >= ABORT_LIMIT && run.refusable {
        return (
            LaunchState::of(run.version, 0),
            Verdict::Refuse(run.version.to_string()),
        );
    }
    (LaunchState::of(run.version, aborts), Verdict::Continue)
}

#[cfg(test)]
mod tests {
    use super::*;

    const SIGKILL: i32 = 9;

    fn quick(version: &str, outcome: Outcome) -> Run<'_> {
        Run {
            version,
            outcome,
            elapsed: Duration::from_secs(2),
            stop_forwarded: false,
            refusable: true,
        }
    }

    /// Feed `runs` through `record` from a fresh state.
    fn replay(runs: &[Run]) -> (LaunchState, Vec<Verdict>) {
        let mut state = LaunchState::default();
        let mut verdicts = Vec::new();
        for run in runs {
            let (next, verdict) = record(&state, run);
            state = next;
            verdicts.push(verdict);
        }
        (state, verdicts)
    }

    // Should: refuse a flip target after three quick deaths in a row,
    // whatever ended them (an exit, a panic's 101, a SIGKILL at boot).
    #[test]
    fn three_quick_deaths_refuse_the_target() {
        let (_, verdicts) = replay(&[
            quick("2026.12.2", Outcome::Exited(1)),
            quick("2026.12.2", Outcome::Exited(101)),
            quick("2026.12.2", Outcome::Signaled(SIGKILL)),
        ]);
        assert_eq!(
            verdicts,
            [
                Verdict::Continue,
                Verdict::Continue,
                Verdict::Refuse("2026.12.2".into())
            ]
        );
    }

    // Impact: exit 75 is how the node crosses a boundary; counting it
    // would refuse a release for upgrading.
    // Should not: count a requested restart, and it resets the count.
    #[test]
    fn a_requested_restart_is_never_an_abort() {
        let (state, verdicts) = replay(&[
            quick("2026.12.2", Outcome::Exited(1)),
            quick("2026.12.2", Outcome::Exited(1)),
            quick("2026.12.2", Outcome::Exited(EXIT_RESTART)),
            quick("2026.12.2", Outcome::Exited(1)),
        ]);
        assert!(verdicts.iter().all(|v| *v == Verdict::Continue));
        assert_eq!(state.aborts, 1);
    }

    // Should: reset the count once a run outlives the window.
    // Should not: count a stop the launcher forwarded.
    #[test]
    fn long_runs_and_forwarded_stops_reset() {
        let mut long = quick("2026.12.2", Outcome::Exited(1));
        long.elapsed = ABORT_WINDOW;
        let mut stopped = quick("2026.12.2", Outcome::Signaled(15));
        stopped.stop_forwarded = true;

        let (state, verdicts) = replay(&[
            quick("2026.12.2", Outcome::Exited(1)),
            quick("2026.12.2", Outcome::Exited(1)),
            long,
            quick("2026.12.2", Outcome::Exited(1)),
            stopped,
        ]);
        assert!(verdicts.iter().all(|v| *v == Verdict::Continue));
        assert_eq!(state.aborts, 0);
    }

    // Should: start the count over for a different version.
    #[test]
    fn a_new_version_starts_its_own_count() {
        let (state, verdicts) = replay(&[
            quick("2026.12.1", Outcome::Exited(1)),
            quick("2026.12.1", Outcome::Exited(1)),
            quick("2026.12.2", Outcome::Exited(1)),
            quick("2026.12.2", Outcome::Exited(1)),
        ]);
        assert!(verdicts.iter().all(|v| *v == Verdict::Continue));
        assert_eq!(state, LaunchState::of("2026.12.2", 2));
    }

    // Impact: with nothing to fall back to, refusing would leave the node
    // with no bytes at all; the supervisor keeps retrying instead.
    // Should not: refuse a run that has no previous generation.
    #[test]
    fn nothing_to_fall_back_to_is_never_refused() {
        let mut seed = quick("2026.12.1", Outcome::Exited(1));
        seed.refusable = false;
        let (state, verdicts) = replay(&[seed.clone(), seed.clone(), seed.clone(), seed]);
        assert!(verdicts.iter().all(|v| *v == Verdict::Continue));
        assert_eq!(state.aborts, 4);
    }

    // Should: report a signal as 128 + n and an exit as itself.
    #[test]
    fn exit_codes_follow_the_shell_convention() {
        assert_eq!(Outcome::Exited(75).exit_code(), 75);
        assert_eq!(Outcome::Signaled(15).exit_code(), 143);
    }

    // Should: read a missing, corrupt, or foreign-format state as fresh.
    #[test]
    fn unreadable_state_is_a_fresh_count() {
        assert_eq!(LaunchState::parse(b""), LaunchState::default());
        assert_eq!(LaunchState::parse(b"{nope"), LaunchState::default());
        assert_eq!(
            LaunchState::parse(br#"{"format":2,"version":"2026.12.1","aborts":2}"#),
            LaunchState::default()
        );
        let state = LaunchState::of("2026.12.1", 2);
        assert_eq!(
            LaunchState::parse(&serde_json::to_vec(&state).unwrap()),
            state
        );
    }
}

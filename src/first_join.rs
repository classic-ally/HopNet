//! Progress of a node's first join, for its page before anyone can log in:
//! the accounts arrive with the mesh's state (regenesis.md S7).
//!
//! `GET /api/health` shows it to anyone who can reach the node, so it holds
//! a stage and a percentage and nothing else: no peer, size, height, version
//! or error text. Those stay in the logs and behind login
//! (`regenesis::join::join_state`).

use std::sync::Mutex;

use serde::{Deserialize, Serialize};

use crate::consensus::malachite::engine::JoinError;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum JoinStage {
    Connecting,
    Downloading,
    /// Import, fragment check and the final sync.
    Importing,
    /// The last attempt failed; the next one hasn't got anywhere yet.
    Retrying,
    /// The mesh runs another version. Still retried: the node carries on
    /// once it is updated.
    NeedsUpdate,
    /// Over, and only a restart starts again: the mesh is not the one whose
    /// code was entered.
    Failed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct JoinProgress {
    pub stage: JoinStage,
    /// Of the download: while it runs, and while a cut one is retried.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub percent: Option<u8>,
}

/// Empty unless a first join is running or has failed for good. Every method
/// but [`FirstJoin::start`] leaves an empty one empty.
#[derive(Debug, Default)]
pub struct FirstJoin(Mutex<Option<JoinProgress>>);

impl FirstJoin {
    pub fn progress(&self) -> Option<JoinProgress> {
        *self.lock()
    }

    pub fn start(&self) {
        *self.lock() = Some(JoinProgress {
            stage: JoinStage::Connecting,
            percent: None,
        });
    }

    pub fn downloading(&self, have: u64, total: u64) {
        // Both come from a peer's answer.
        let percent = match total {
            0 => 100,
            _ => (u128::from(have.min(total)) * 100 / u128::from(total)) as u8,
        };
        self.update(|p| {
            p.stage = JoinStage::Downloading;
            p.percent = Some(percent);
        });
    }

    pub fn importing(&self) {
        self.update(|p| {
            p.stage = JoinStage::Importing;
            p.percent = None;
        });
    }

    pub fn attempt_failed(&self, error: &JoinError) {
        self.update(|p| {
            p.stage = match error {
                JoinError::AnchorMismatch { .. } => JoinStage::Failed,
                JoinError::VersionMismatch { .. } => JoinStage::NeedsUpdate,
                JoinError::Other(_) => JoinStage::Retrying,
            }
        });
    }

    pub fn finish(&self) {
        *self.lock() = None;
    }

    fn update(&self, change: impl FnOnce(&mut JoinProgress)) {
        if let Some(progress) = self.lock().as_mut() {
            change(progress);
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Option<JoinProgress>> {
        self.0.lock().unwrap_or_else(|e| e.into_inner())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(stage: JoinStage, percent: Option<u8>) -> Option<JoinProgress> {
        Some(JoinProgress { stage, percent })
    }

    // Should: report nothing until a first join starts, whatever a
    // straggler's rejoin goes through.
    // Should: report nothing again once it is over.
    #[test]
    fn only_a_first_join_has_progress() {
        let join = FirstJoin::default();
        join.downloading(1, 2);
        join.importing();
        join.attempt_failed(&"timeout".into());
        assert_eq!(join.progress(), None);

        join.start();
        assert_eq!(join.progress(), at(JoinStage::Connecting, None));
        join.finish();
        assert_eq!(join.progress(), None);
    }

    // Should: keep how far the download got while a cut one is retried.
    // Should: tell a mesh on another version, and the wrong mesh, from an
    // ordinary failure.
    #[test]
    fn a_failure_shows_what_the_operator_can_do_about_it() {
        let join = FirstJoin::default();
        join.start();
        join.downloading(620, 1000);
        join.attempt_failed(&"timeout".into());
        assert_eq!(join.progress(), at(JoinStage::Retrying, Some(62)));

        join.start();
        join.attempt_failed(&JoinError::VersionMismatch {
            epoch: 2,
            required: 20261202,
            running: 20261201,
        });
        assert_eq!(join.progress(), at(JoinStage::NeedsUpdate, None));

        join.attempt_failed(&JoinError::AnchorMismatch {
            installed: [1; 32],
            entered: [2; 4],
        });
        assert_eq!(join.progress(), at(JoinStage::Failed, None));
    }

    // Should: stay between 0 and 100 whatever sizes a peer claims.
    #[test]
    fn the_percentage_is_bounded() {
        let join = FirstJoin::default();
        join.start();
        for (have, total, percent) in [
            (0, 10, 0),
            (0, 0, 100),
            (20, 10, 100),
            (u64::MAX - 1, u64::MAX, 99),
        ] {
            join.downloading(have, total);
            assert_eq!(join.progress(), at(JoinStage::Downloading, Some(percent)));
        }
    }
}

//! Periodic retention sweep of `<worktree_base>/.retired/` while `serve` runs.
//!
//! Every worker teardown retires its worktree into `.retired/` (see
//! `worktree::retire_dir`) after the work is pinned in recover refs, and each
//! retired tree keeps its build output. Without a sweep the directory grows
//! until the disk is full. [`RetiredSweeper`] runs
//! [`crate::clone_retention::sweep_retired_entries`] (no git, no symlink followed,
//! nothing outside `.retired/` touched) every [`SWEEP_INTERVAL`] with:
//!
//! * linked mode: [`LINKED_RETENTION_SECS`], or zero once the resource monitor
//!   reports the worktree filesystem CRITICAL;
//! * clone mode: the clone-mode retention
//!   ([`crate::clone_retention::DEFAULT_RETENTION_SECS`]), which the startup
//!   sweep already applies; a CRITICAL disk does not shorten it.
//!
//! A sweep runs on a detached thread, at most one at a time, and the serve
//! loop only polls for its result: removing a multi-gigabyte tree never stalls
//! a tick, and shutdown never waits for one (an interrupted removal is
//! finished by the next sweep).

use crate::clone_retention::{sweep_retired_entries, SweepReport};
use quorum_core::error::Result;
use quorum_core::stats::{HostResourcesView, ResourceSeverity};
use std::path::{Path, PathBuf};
use std::sync::mpsc::{Receiver, TryRecvError};
use std::time::{Duration, Instant};

/// How often the serve loop sweeps `.retired/`.
const SWEEP_INTERVAL: Duration = Duration::from_secs(5 * 60);

/// Linked-mode retention of a retired worktree: one hour. The commits are
/// already in recover refs; the window only keeps uncommitted files and
/// build output around for a short post-mortem.
pub(crate) const LINKED_RETENTION_SECS: u64 = 60 * 60;

/// The resource monitor's label for the worktree filesystem.
pub(crate) const WORKTREES_DISK_LABEL: &str = "worktrees";

/// Test-only override: sweep every `QUORUM_TEST_RETIRED_SWEEP_SECS` seconds
/// with that linked-mode retention. Bounded by the production values, so a
/// fixture can shorten but never disable or extend the sweep.
#[cfg(debug_assertions)]
fn test_override_secs() -> Option<u64> {
    std::env::var("QUORUM_TEST_RETIRED_SWEEP_SECS")
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .map(|secs| secs.clamp(1, SWEEP_INTERVAL.as_secs()))
}

#[cfg(not(debug_assertions))]
fn test_override_secs() -> Option<u64> {
    None
}

/// What a finished sweep reports to the serve loop.
pub(crate) struct SweepOutcome {
    pub retention_secs: u64,
    pub result: Result<SweepReport>,
}

/// Single-flight, non-blocking scheduler for the `.retired/` sweep.
pub(crate) struct RetiredSweeper {
    worktree_base: PathBuf,
    clone_mode: bool,
    interval: Duration,
    linked_retention_secs: u64,
    last_started: Option<Instant>,
    /// Set by a CRITICAL worktree-disk sample; cleared when a sweep starts.
    urgent: bool,
    in_flight: Option<(u64, Receiver<Result<SweepReport>>)>,
}

impl RetiredSweeper {
    pub(crate) fn new(worktree_base: &Path, clone_mode: bool) -> Self {
        let test_secs = test_override_secs();
        Self {
            worktree_base: worktree_base.to_path_buf(),
            clone_mode,
            interval: test_secs.map_or(SWEEP_INTERVAL, Duration::from_secs),
            linked_retention_secs: test_secs.unwrap_or(LINKED_RETENTION_SECS),
            last_started: None,
            urgent: false,
            in_flight: None,
        }
    }

    /// Record a resource sample. A CRITICAL worktree filesystem requests an
    /// immediate linked-mode sweep that ignores retention.
    pub(crate) fn observe_resources(&mut self, resources: &HostResourcesView) {
        if !self.clone_mode && worktree_disk_critical(resources) {
            self.urgent = true;
        }
    }

    /// Collect a finished sweep, or start one when due. Never blocks and
    /// never starts a second sweep while one is in flight.
    pub(crate) fn poll(&mut self, now: Instant, now_unix: u64) -> Option<SweepOutcome> {
        if let Some((retention_secs, receiver)) = self.in_flight.as_ref() {
            let retention_secs = *retention_secs;
            let result = match receiver.try_recv() {
                Ok(result) => result,
                Err(TryRecvError::Empty) => return None,
                Err(TryRecvError::Disconnected) => Err(quorum_core::error::QuorumError::Io(
                    "retired sweep thread stopped without a result".into(),
                )),
            };
            self.in_flight = None;
            return Some(SweepOutcome {
                retention_secs,
                result,
            });
        }
        let due = self.urgent
            || self
                .last_started
                .is_none_or(|last| now.saturating_duration_since(last) >= self.interval);
        if !due {
            return None;
        }
        let retention_secs = self.retention_secs();
        self.last_started = Some(now);
        self.urgent = false;
        let (sender, receiver) = std::sync::mpsc::channel();
        let base = self.worktree_base.clone();
        let spawned = std::thread::Builder::new()
            .name("quorum-retired-sweep".to_string())
            .spawn(move || {
                let _ = sender.send(sweep_retired_entries(&base, now_unix, retention_secs));
            });
        match spawned {
            Ok(_) => {
                self.in_flight = Some((retention_secs, receiver));
                None
            }
            Err(error) => Some(SweepOutcome {
                retention_secs,
                result: Err(quorum_core::error::QuorumError::Io(format!(
                    "spawn retired sweep thread: {error}"
                ))),
            }),
        }
    }

    fn retention_secs(&self) -> u64 {
        if self.clone_mode {
            crate::clone_retention::DEFAULT_RETENTION_SECS
        } else if self.urgent {
            0
        } else {
            self.linked_retention_secs
        }
    }
}

fn worktree_disk_critical(resources: &HostResourcesView) -> bool {
    resources.disks.iter().any(|disk| {
        disk.severity == ResourceSeverity::Critical
            && disk.targets.iter().any(|t| t == WORKTREES_DISK_LABEL)
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use quorum_core::stats::DiskResourceView;

    fn view(severity: ResourceSeverity, target: &str) -> HostResourcesView {
        HostResourcesView {
            sampled_at: 0,
            complete: true,
            severity,
            memory: None,
            disks: vec![DiskResourceView {
                targets: vec![target.to_string()],
                path: "/".into(),
                total_bytes: 100,
                available_bytes: 1,
                available_percent: 1.0,
                severity,
            }],
            errors: vec![],
        }
    }

    fn retired_entry(base: &Path, name: &str) -> PathBuf {
        let path = base.join(crate::serve::worktree::RETIRED_DIR).join(name);
        std::fs::create_dir_all(path.join("target")).unwrap();
        std::fs::write(path.join("target/big"), b"build").unwrap();
        path
    }

    fn finish(sweeper: &mut RetiredSweeper, now: Instant, now_unix: u64) -> SweepOutcome {
        assert!(
            sweeper.poll(now, now_unix).is_none(),
            "sweep must run detached"
        );
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            if let Some(outcome) = sweeper.poll(now, now_unix) {
                return outcome;
            }
            assert!(Instant::now() < deadline, "retired sweep did not finish");
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    const NOW: u64 = 1_765_000_000;

    #[test]
    fn linked_sweep_is_periodic_and_keeps_young_entries() {
        let base = tempfile::tempdir().unwrap();
        let old = retired_entry(
            base.path(),
            &format!("Agent0-t1-{}", (NOW - LINKED_RETENTION_SECS) * 1000),
        );
        let young = retired_entry(base.path(), &format!("Agent1-t2-{}", NOW * 1000 - 1));
        let live = base.path().join("Agent2-t3");
        std::fs::create_dir(&live).unwrap();
        let mut sweeper = RetiredSweeper::new(base.path(), false);
        sweeper.interval = SWEEP_INTERVAL;
        sweeper.linked_retention_secs = LINKED_RETENTION_SECS;
        let start = Instant::now();

        let outcome = finish(&mut sweeper, start, NOW);
        assert_eq!(outcome.retention_secs, LINKED_RETENTION_SECS);
        assert_eq!(outcome.result.unwrap().removed, vec![old.clone()]);
        assert!(!old.exists());
        assert!(young.join("target/big").is_file());
        assert!(live.is_dir());

        // Not due again before the interval, even though the young entry aged.
        let later = NOW + 2 * LINKED_RETENTION_SECS;
        assert!(sweeper.poll(start + SWEEP_INTERVAL / 2, later).is_none());
        assert!(sweeper.in_flight.is_none());
        assert!(young.exists());

        // Due at the interval, without any restart.
        let outcome = finish(&mut sweeper, start + SWEEP_INTERVAL, later);
        assert_eq!(outcome.result.unwrap().removed, vec![young.clone()]);
        assert!(!young.exists());
        assert!(live.is_dir());
    }

    #[test]
    fn critical_worktree_disk_sweeps_linked_mode_immediately_ignoring_retention() {
        let base = tempfile::tempdir().unwrap();
        let mut sweeper = RetiredSweeper::new(base.path(), false);
        sweeper.interval = SWEEP_INTERVAL;
        sweeper.linked_retention_secs = LINKED_RETENTION_SECS;
        let start = Instant::now();
        let _ = finish(&mut sweeper, start, NOW);
        let fresh = retired_entry(base.path(), &format!("Agent0-t1-{}", NOW * 1000));

        // A WARNING disk, or a CRITICAL disk that is not the worktree one, waits.
        sweeper.observe_resources(&view(ResourceSeverity::Warning, WORKTREES_DISK_LABEL));
        sweeper.observe_resources(&view(ResourceSeverity::Critical, "database"));
        assert!(sweeper.poll(start, NOW).is_none());
        assert!(sweeper.in_flight.is_none());

        sweeper.observe_resources(&view(ResourceSeverity::Critical, WORKTREES_DISK_LABEL));
        let outcome = finish(&mut sweeper, start, NOW);
        assert_eq!(outcome.retention_secs, 0);
        assert_eq!(outcome.result.unwrap().removed, vec![fresh.clone()]);
        assert!(!fresh.exists());

        // The urgency is consumed: the next sweep uses the normal retention.
        let fresh = retired_entry(base.path(), &format!("Agent1-t2-{}", NOW * 1000));
        let outcome = finish(&mut sweeper, start + SWEEP_INTERVAL, NOW);
        assert_eq!(outcome.retention_secs, LINKED_RETENTION_SECS);
        assert!(outcome.result.unwrap().removed.is_empty());
        assert!(fresh.exists());
    }

    #[test]
    fn clone_mode_keeps_its_retention_even_when_the_disk_is_critical() {
        let base = tempfile::tempdir().unwrap();
        let entry = retired_entry(
            base.path(),
            &format!("task-1-{}", NOW - LINKED_RETENTION_SECS),
        );
        let mut sweeper = RetiredSweeper::new(base.path(), true);
        sweeper.observe_resources(&view(ResourceSeverity::Critical, WORKTREES_DISK_LABEL));
        let outcome = finish(&mut sweeper, Instant::now(), NOW);
        assert_eq!(
            outcome.retention_secs,
            crate::clone_retention::DEFAULT_RETENTION_SECS
        );
        assert_eq!(outcome.result.unwrap().kept, 1);
        assert!(entry.exists());
    }

    #[test]
    fn a_malformed_entry_is_reported_without_stopping_the_sweep() {
        let base = tempfile::tempdir().unwrap();
        let stray = retired_entry(base.path(), "stray");
        let old = retired_entry(base.path(), &format!("Agent0-t1-{}", (NOW - 7200) * 1000));
        let mut sweeper = RetiredSweeper::new(base.path(), false);
        sweeper.linked_retention_secs = LINKED_RETENTION_SECS;
        let report = finish(&mut sweeper, Instant::now(), NOW).result.unwrap();
        assert_eq!(report.removed, vec![old.clone()]);
        assert_eq!(report.failures.len(), 1, "{:?}", report.failures);
        assert!(
            report.failures[0].contains("stray"),
            "{:?}",
            report.failures
        );
        assert!(stray.is_dir());
        assert!(!old.exists(), "the malformed entry must not stop the rest");
    }
}

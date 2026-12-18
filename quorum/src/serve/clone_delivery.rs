//! Import a clone-mode run's collected delivery and map the result to a
//! disposition (sandboxed-workspace technical spec, "Failure modes").
//!
//! [`ingest`] collects `<state dir>/runs/<run_id>/outbox/delivery.bundle`
//! through [`super::clone_collect`] (or reuses the staged copy an earlier
//! infrastructure failure kept), imports it with
//! [`PrivateRepo::import_bundle`] on a blocking thread, and records the
//! result in the task's workspace state:
//!
//! - an import sets `imported_head_sha` and clears the rejection streak;
//! - a run-charged refusal (`unsafe-file`, `oversized-bundle`, or
//!   `bundle-rejected:<rule>`) extends the streak when its code equals
//!   `last_rule_code` and restarts it at 1 otherwise; at
//!   [`REJECTION_STREAK_CAP`] the outcome is a park naming the code;
//! - `no-delivery` and infrastructure failures leave the streak untouched.
//!
//! Each DB write is its own short transaction on its own connection, opened
//! after the git work finished. Nothing here transitions the lifecycle: the
//! caller applies the [`Disposition`] from [`disposition`].

use super::clone_collect::{self, CollectOutcome, IMPORTS_DIR_NAME};
use quorum_core::bundle::{RuleCode, MAX_DETAIL_BYTES};
use quorum_core::db;
use quorum_core::error::{QuorumError, Result};
use quorum_core::private_repo::{Expectation, ImportOutcome, PrivateRepo};
use quorum_core::routing_attempts::FailureDisposition;
use quorum_core::workspace_state;
use std::path::{Path, PathBuf};
use std::sync::Arc;

/// The `AgentFailed` reason of a run that left no bundle.
pub(crate) const NO_DELIVERY: &str = "no-delivery";
/// Prefix of the code of a bundle the import rules rejected.
pub(crate) const BUNDLE_REJECTED_PREFIX: &str = "bundle-rejected:";
/// Consecutive same-code rejections that park the task: the spec's "existing
/// rework or retry cap", taken as the worker retry budget run-charged
/// failures already spend.
pub(crate) const REJECTION_STREAK_CAP: i64 = quorum_core::tasks::MAX_RECOVERY_ATTEMPTS;
/// Infrastructure retries before a park (spec: "at most 3 times; then park").
pub(crate) const INFRA_RETRY_CAP: u32 = 3;
/// Park-reason prefix once infrastructure retries are exhausted.
pub(crate) const IMPORT_INFRASTRUCTURE: &str = "import-infrastructure";

/// The durable code a run-charged refusal is recorded and reported under:
/// the collect-side refusals keep their bare rule code, every other rule is
/// `bundle-rejected:<rule>`.
pub(crate) fn charged_code(rule: RuleCode) -> String {
    match rule {
        RuleCode::UnsafeFile | RuleCode::OversizedBundle => rule.as_str().to_string(),
        rule => format!("{BUNDLE_REJECTED_PREFIX}{rule}"),
    }
}

/// How one [`ingest`] ended.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum DeliveryOutcome {
    /// `refs/quorum/tasks/<id>/head` names `tip`; recorded as
    /// `imported_head_sha` and the streak cleared.
    Imported { tip: String },
    /// The run left no bundle.
    NoDelivery,
    /// A run-charged refusal below the streak cap.
    Rejected {
        rule: RuleCode,
        detail: String,
        streak: i64,
    },
    /// A run-charged refusal that reached [`REJECTION_STREAK_CAP`].
    StreakCap {
        rule: RuleCode,
        detail: String,
        streak: i64,
    },
    /// Not the run's fault; any staged copy is kept for the retry.
    Infrastructure { detail: String },
}

/// What the caller does with a [`DeliveryOutcome`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Disposition {
    /// Continue to publication with this head.
    Deliver { tip: String },
    /// `AgentFailed { reason }`, charged to the worker retry budget.
    AgentFailed {
        reason: String,
        routing: FailureDisposition,
    },
    /// Park the task with this reason.
    Park { reason: String },
    /// Retry the ingest on a later tick, not charged to the run.
    Retry { detail: String },
}

/// Map `outcome` to a disposition. `infra_retries` is how many
/// infrastructure retries this delivery has already had; at
/// [`INFRA_RETRY_CAP`] an infrastructure outcome parks instead.
pub(crate) fn disposition(outcome: &DeliveryOutcome, infra_retries: u32) -> Disposition {
    match outcome {
        DeliveryOutcome::Imported { tip } => Disposition::Deliver { tip: tip.clone() },
        DeliveryOutcome::NoDelivery => Disposition::AgentFailed {
            reason: NO_DELIVERY.to_string(),
            routing: FailureDisposition::NonFailover,
        },
        DeliveryOutcome::Rejected { rule, .. } => Disposition::AgentFailed {
            reason: charged_code(*rule),
            routing: FailureDisposition::NonFailover,
        },
        DeliveryOutcome::StreakCap { rule, streak, .. } => Disposition::Park {
            reason: format!(
                "{}: rejected on {streak} consecutive runs",
                charged_code(*rule)
            ),
        },
        DeliveryOutcome::Infrastructure { detail } if infra_retries >= INFRA_RETRY_CAP => {
            Disposition::Park {
                reason: format!("{IMPORT_INFRASTRUCTURE}: {detail}"),
            }
        }
        DeliveryOutcome::Infrastructure { detail } => Disposition::Retry {
            detail: detail.clone(),
        },
    }
}

/// The git-side result, before any DB write.
enum Step {
    Imported(String),
    Missing,
    Charged(RuleCode, String),
    Infrastructure(String),
}

/// Collect and import one run's delivery for `expectation`, then record it
/// in `task_branches`. `Err` only for a DB failure (or a task without an
/// allocation row); every git or filesystem result is a [`DeliveryOutcome`].
/// `repo` is the private repository or a shared owner of it (the daemon's
/// clone-mode source), so the import runs on the one handle whose manager
/// mutex every other private-repository operation holds.
pub(crate) async fn ingest<R>(
    repo: &Arc<R>,
    db_path: &Path,
    state_dir: &Path,
    expectation: Expectation,
) -> Result<DeliveryOutcome>
where
    R: std::borrow::Borrow<PrivateRepo> + Send + Sync + 'static,
{
    let task_id = expectation.task_id;
    let repo = Arc::clone(repo);
    let state_dir = state_dir.to_path_buf();
    // Not abortable: a dropped caller lets the import finish, which is safe
    // because import is idempotent and an infrastructure result keeps the
    // staged copy.
    let step = tokio::task::spawn_blocking(move || {
        import_step((*repo).borrow(), &state_dir, &expectation)
    })
    .await
    .unwrap_or_else(|error| Step::Infrastructure(format!("import task: {error}")));
    let db_path = db_path.to_path_buf();
    Ok(match step {
        Step::Imported(tip) => {
            let recorded = tip.clone();
            blocking_db(move || record_import(&db_path, task_id, &recorded)).await?;
            DeliveryOutcome::Imported { tip }
        }
        Step::Missing => DeliveryOutcome::NoDelivery,
        Step::Charged(rule, detail) => {
            let code = charged_code(rule);
            let streak = blocking_db(move || record_streak(&db_path, task_id, &code)).await?;
            let detail = bounded(detail);
            if streak >= REJECTION_STREAK_CAP {
                DeliveryOutcome::StreakCap {
                    rule,
                    detail,
                    streak,
                }
            } else {
                DeliveryOutcome::Rejected {
                    rule,
                    detail,
                    streak,
                }
            }
        }
        Step::Infrastructure(detail) => DeliveryOutcome::Infrastructure {
            detail: bounded(detail),
        },
    })
}

fn import_step(repo: &PrivateRepo, state_dir: &Path, expectation: &Expectation) -> Step {
    let staged = match kept_staged_copy(state_dir, &expectation.run_id) {
        Some(staged) => staged,
        None => match clone_collect::collect_delivery(
            state_dir,
            &expectation.run_id,
            expectation.limits.max_bundle_bytes,
        ) {
            CollectOutcome::Staged(staged) => staged,
            CollectOutcome::Missing => return Step::Missing,
            CollectOutcome::UnsafeFile(detail) => {
                return Step::Charged(RuleCode::UnsafeFile, detail)
            }
            CollectOutcome::Oversized(detail) => {
                return Step::Charged(RuleCode::OversizedBundle, detail)
            }
            CollectOutcome::Infrastructure(detail) => {
                return Step::Infrastructure(format!("collect: {detail}"))
            }
        },
    };
    match repo.import_bundle(&staged, expectation) {
        Ok(ImportOutcome::Imported { tip }) => Step::Imported(tip),
        Ok(ImportOutcome::Rejected(rejection)) => Step::Charged(rejection.code, rejection.detail),
        Ok(ImportOutcome::Infrastructure { detail }) => Step::Infrastructure(detail),
        // An expectation the daemon could not have recorded: not the run's
        // fault, and bounded by the infrastructure retry cap.
        Err(error) => Step::Infrastructure(format!("import refused the expectation: {error}")),
    }
}

/// The staged copy an earlier infrastructure failure kept for `run_id`, if
/// it is still a regular file. Import and rejection delete it, so its
/// presence means a retry.
fn kept_staged_copy(state_dir: &Path, run_id: &str) -> Option<PathBuf> {
    if run_id.is_empty() || run_id == "." || run_id == ".." || run_id.contains('/') {
        return None;
    }
    let path = state_dir
        .join(IMPORTS_DIR_NAME)
        .join(format!("{run_id}.bundle"));
    std::fs::symlink_metadata(&path)
        .ok()
        .filter(|meta| meta.file_type().is_file())
        .map(|_| path)
}

async fn blocking_db<T: Send + 'static>(
    work: impl FnOnce() -> Result<T> + Send + 'static,
) -> Result<T> {
    tokio::task::spawn_blocking(work)
        .await
        .map_err(|error| QuorumError::Io(format!("workspace state write task: {error}")))?
}

fn missing_row(task_id: i64) -> QuorumError {
    QuorumError::Io(format!("task {task_id} has no task_branches row"))
}

/// Record the imported head and clear the streak in one short transaction.
fn record_import(db_path: &Path, task_id: i64, tip: &str) -> Result<()> {
    let mut conn = db::open(db_path)?;
    let tx = db::begin_immediate(&mut conn)?;
    if !workspace_state::set_imported_head_sha(&tx, task_id, tip)?
        || !workspace_state::clear_rejections(&tx, task_id)?
    {
        return Err(missing_row(task_id));
    }
    tx.commit()?;
    Ok(())
}

/// Extend or restart the rejection streak for `code` in one short
/// transaction; returns the new count.
fn record_streak(db_path: &Path, task_id: i64, code: &str) -> Result<i64> {
    let mut conn = db::open(db_path)?;
    let tx = db::begin_immediate(&mut conn)?;
    let state = workspace_state::get(&tx, task_id)?.ok_or_else(|| missing_row(task_id))?;
    let streak = if state.last_rule_code.as_deref() == Some(code) {
        state.consecutive_rejections.saturating_add(1)
    } else {
        1
    };
    workspace_state::record_rejection(&tx, task_id, streak, code)?;
    tx.commit()?;
    Ok(streak)
}

/// Truncate `detail` to [`MAX_DETAIL_BYTES`] on a char boundary.
fn bounded(mut detail: String) -> String {
    if detail.len() > MAX_DETAIL_BYTES {
        let mut end = MAX_DETAIL_BYTES;
        while !detail.is_char_boundary(end) {
            end -= 1;
        }
        detail.truncate(end);
    }
    detail
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::serve::export::{BUNDLE_FILE_NAME, RUNS_DIR_NAME};
    use crate::serve::hostile_git::{bundle_scene, git, real_git, write_executable, BundleScene};
    use quorum_core::git::{HardenedGit, ObjectFormat, WorkspaceMode};
    use quorum_core::private_repo::{task_head_ref, ImportLimits};
    use quorum_core::workspace_state::WorkspaceState;
    use rusqlite::params;
    use std::cell::Cell;
    use std::ffi::OsString;
    use tempfile::TempDir;

    const TASK: i64 = 624;
    const BRANCH: &str = "quorum/task-624";

    struct Fixture {
        root: TempDir,
        repo: Arc<PrivateRepo>,
        scene: BundleScene,
        runs: Cell<u32>,
    }

    impl Fixture {
        /// A private repository holding the scene's `start` as this task's
        /// base, a DB with this task's allocation row, and a git wrapper
        /// that fails `index-pack` with `ENOSPC` while `mode` says so.
        fn new() -> Self {
            let root = tempfile::tempdir().unwrap();
            let state = root.path().join("state");
            let home = root.path().join("home");
            for dir in [&state, &home, &state.join(RUNS_DIR_NAME)] {
                std::fs::create_dir_all(dir).unwrap();
            }
            let scene = bundle_scene(root.path(), ObjectFormat::Sha1, BRANCH);
            let wrapper = root.path().join("bin/git");
            write_executable(
                &wrapper,
                format!(
                    "#!/bin/sh\n\
                     if [ \"$(/bin/cat '{ctrl}' 2>/dev/null)\" = enospc ]; then\n\
                     \x20 for arg in \"$@\"; do\n\
                     \x20   if [ \"$arg\" = index-pack ]; then\n\
                     \x20     echo 'fatal: unable to write file: No space left on device' >&2; exit 128\n\
                     \x20   fi\n\
                     \x20 done\n\
                     fi\n\
                     exec '{real}' \"$@\"\n",
                    ctrl = root.path().join("mode").display(),
                    real = real_git().display(),
                ),
            );
            let path = std::env::join_paths([
                real_git().parent().unwrap().to_path_buf(),
                PathBuf::from("/usr/bin"),
                PathBuf::from("/bin"),
            ])
            .unwrap();
            let env: Vec<(OsString, OsString)> =
                vec![("PATH".into(), path), ("HOME".into(), home.into())];
            let hardened =
                HardenedGit::startup_with_env(&wrapper, &state, WorkspaceMode::Clone, env).unwrap();
            let repo =
                PrivateRepo::create(&hardened, state.join("repository.git"), ObjectFormat::Sha1)
                    .unwrap();
            let fx = Fixture {
                root,
                repo: Arc::new(repo),
                scene,
                runs: Cell::new(0),
            };
            git(
                &fx.scene.dir,
                &["update-ref", "refs/seed/tmp", &fx.scene.start],
            );
            fx.repo_git(&[
                "fetch",
                "-q",
                fx.scene.dir.to_str().unwrap(),
                &format!("+refs/seed/tmp:refs/quorum/tasks/{TASK}/base"),
            ]);
            let conn = db::open(&fx.db()).unwrap();
            conn.execute(
                "INSERT INTO task_branches (task_id, branch, worktree, allocated_by, allocated_at)
                 VALUES (?1, ?2, 'wt', 'tester', 0)",
                params![TASK, BRANCH],
            )
            .unwrap();
            fx
        }

        fn state(&self) -> PathBuf {
            self.root.path().join("state")
        }

        fn db(&self) -> PathBuf {
            self.root.path().join("quorum.db")
        }

        fn set_mode(&self, mode: &str) {
            std::fs::write(self.root.path().join("mode"), mode).unwrap();
        }

        fn repo_git(&self, args: &[&str]) -> String {
            let mut full = vec!["--git-dir", self.repo.path().to_str().unwrap()];
            full.extend_from_slice(args);
            git(self.root.path(), &full)
        }

        fn task_refs(&self) -> String {
            self.repo_git(&["for-each-ref", "refs/quorum/tasks/"])
        }

        fn head(&self) -> Option<String> {
            let out = self.repo_git(&[
                "for-each-ref",
                "--format=%(objectname)",
                &task_head_ref(TASK),
            ]);
            (!out.is_empty()).then_some(out)
        }

        fn workspace_state(&self) -> WorkspaceState {
            let conn = db::open(&self.db()).unwrap();
            workspace_state::get(&conn, TASK).unwrap().unwrap()
        }

        /// A fresh run id with an outbox holding `bundle` (when given).
        fn run(&self, bundle: Option<&Path>) -> Expectation {
            let run = self.runs.get() + 1;
            self.runs.set(run);
            let run_id = format!("run-{run}");
            let outbox = self
                .state()
                .join(RUNS_DIR_NAME)
                .join(&run_id)
                .join("outbox");
            std::fs::create_dir_all(&outbox).unwrap();
            if let Some(bundle) = bundle {
                std::fs::copy(bundle, outbox.join(BUNDLE_FILE_NAME)).unwrap();
            }
            Expectation {
                task_id: TASK,
                run_id,
                branch: BRANCH.to_string(),
                starts: vec![self.scene.start.clone()],
                exclude: vec![self.scene.start.clone()],
                limits: ImportLimits::default(),
            }
        }

        fn staged(&self, expectation: &Expectation) -> PathBuf {
            self.state()
                .join(IMPORTS_DIR_NAME)
                .join(format!("{}.bundle", expectation.run_id))
        }

        async fn ingest(&self, expectation: Expectation) -> DeliveryOutcome {
            ingest(&self.repo, &self.db(), &self.state(), expectation)
                .await
                .unwrap()
        }

        /// A one-commit child of `start` on the task branch, bundled as the
        /// export command writes it: `(tip, bundle)`.
        fn delivery(&self, name: &str) -> (String, PathBuf) {
            let blob = self.scene.blob(format!("{name}\n").as_bytes());
            let tree = self.scene.tree(&[
                ("README.md", &self.scene.start_blob),
                ("feature.txt", &blob),
            ]);
            let tip = self.scene.commit(&tree, &[&self.scene.start], name);
            let file = self.bundle(name, &format!("refs/heads/{BRANCH}"), &tip);
            (tip, file)
        }

        /// A bundle of `refname` at `tip`, excluding `start`.
        fn bundle(&self, name: &str, refname: &str, tip: &str) -> PathBuf {
            git(&self.scene.dir, &["update-ref", refname, tip]);
            let file = self.scene.out.join(format!("{name}.bundle"));
            git(
                &self.scene.dir,
                &[
                    "bundle",
                    "create",
                    "-q",
                    "--version=3",
                    file.to_str().unwrap(),
                    refname,
                    "--not",
                    &self.scene.start,
                ],
            );
            file
        }

        /// A bundle of a branch other than the task branch.
        fn unexpected_refs(&self) -> PathBuf {
            let (tip, _) = self.delivery("other-branch");
            self.bundle("unexpected", "refs/heads/other", &tip)
        }
    }

    fn assert_rejected(outcome: &DeliveryOutcome, expected: RuleCode, expected_streak: i64) {
        match outcome {
            DeliveryOutcome::Rejected { rule, streak, .. } => {
                assert_eq!((*rule, *streak), (expected, expected_streak), "{outcome:?}");
            }
            other => panic!("expected Rejected({expected}), got {other:?}"),
        }
    }

    #[tokio::test]
    async fn valid_bundle_imports_records_head_and_clears_the_streak() {
        let fx = Fixture::new();
        let conn = db::open(&fx.db()).unwrap();
        workspace_state::record_rejection(&conn, TASK, 2, "bundle-rejected:unexpected-refs")
            .unwrap();
        let (tip, bundle) = fx.delivery("feature");
        let expectation = fx.run(Some(&bundle));
        let staged = fx.staged(&expectation);

        let outcome = fx.ingest(expectation).await;

        assert_eq!(outcome, DeliveryOutcome::Imported { tip: tip.clone() });
        assert_eq!(fx.head().as_deref(), Some(tip.as_str()));
        let state = fx.workspace_state();
        assert_eq!(state.imported_head_sha.as_deref(), Some(tip.as_str()));
        assert_eq!(state.consecutive_rejections, 0);
        assert_eq!(state.last_rule_code, None);
        assert!(!staged.exists());
    }

    #[tokio::test]
    async fn rejection_records_the_rule_moves_no_ref_and_parks_at_the_cap() {
        let fx = Fixture::new();
        let bundle = fx.unexpected_refs();
        let refs_before = fx.task_refs();

        let first = fx.ingest(fx.run(Some(&bundle))).await;

        assert_rejected(&first, RuleCode::UnexpectedRefs, 1);
        assert_eq!(fx.task_refs(), refs_before, "a task ref moved");
        assert_eq!(fx.head(), None);
        let state = fx.workspace_state();
        assert_eq!(state.consecutive_rejections, 1);
        assert_eq!(
            state.last_rule_code.as_deref(),
            Some("bundle-rejected:unexpected-refs")
        );
        assert_eq!(state.imported_head_sha, None);
        assert_eq!(
            disposition(&first, 0),
            Disposition::AgentFailed {
                reason: "bundle-rejected:unexpected-refs".into(),
                routing: FailureDisposition::NonFailover,
            }
        );

        for streak in 2..REJECTION_STREAK_CAP {
            assert_rejected(
                &fx.ingest(fx.run(Some(&bundle))).await,
                RuleCode::UnexpectedRefs,
                streak,
            );
        }
        let capped = fx.ingest(fx.run(Some(&bundle))).await;
        assert!(
            matches!(
                capped,
                DeliveryOutcome::StreakCap { rule: RuleCode::UnexpectedRefs, streak, .. }
                    if streak == REJECTION_STREAK_CAP
            ),
            "{capped:?}"
        );
        let Disposition::Park { reason } = disposition(&capped, 0) else {
            panic!("expected a park, got {:?}", disposition(&capped, 0));
        };
        assert!(
            reason.contains("bundle-rejected:unexpected-refs"),
            "{reason}"
        );
        assert_eq!(
            fx.workspace_state().consecutive_rejections,
            REJECTION_STREAK_CAP
        );
        assert_eq!(fx.task_refs(), refs_before);
    }

    #[tokio::test]
    async fn a_different_rule_restarts_the_streak_at_one() {
        let fx = Fixture::new();
        let bundle = fx.unexpected_refs();
        fx.ingest(fx.run(Some(&bundle))).await;
        assert_rejected(
            &fx.ingest(fx.run(Some(&bundle))).await,
            RuleCode::UnexpectedRefs,
            2,
        );

        let no_prerequisite = fx.scene.no_prerequisite().path;
        let outcome = fx.ingest(fx.run(Some(&no_prerequisite))).await;

        assert_rejected(&outcome, RuleCode::NoPrerequisite, 1);
        let state = fx.workspace_state();
        assert_eq!(state.consecutive_rejections, 1);
        assert_eq!(
            state.last_rule_code.as_deref(),
            Some("bundle-rejected:no-prerequisite")
        );
    }

    #[tokio::test]
    async fn unsafe_bundle_is_charged_under_its_bare_code() {
        let fx = Fixture::new();
        let expectation = fx.run(None);
        let outbox = fx
            .state()
            .join(RUNS_DIR_NAME)
            .join(&expectation.run_id)
            .join("outbox");
        std::os::unix::fs::symlink(fx.db(), outbox.join(BUNDLE_FILE_NAME)).unwrap();

        let outcome = fx.ingest(expectation).await;

        assert_rejected(&outcome, RuleCode::UnsafeFile, 1);
        assert_eq!(
            fx.workspace_state().last_rule_code.as_deref(),
            Some("unsafe-file")
        );
    }

    #[tokio::test]
    async fn missing_bundle_is_no_delivery_and_leaves_the_streak() {
        let fx = Fixture::new();
        let bundle = fx.unexpected_refs();
        fx.ingest(fx.run(Some(&bundle))).await;
        let before = fx.workspace_state();

        let outcome = fx.ingest(fx.run(None)).await;

        assert_eq!(outcome, DeliveryOutcome::NoDelivery);
        assert_eq!(fx.workspace_state(), before);
    }

    #[tokio::test]
    async fn infrastructure_failure_retries_keeps_the_staged_copy_and_reuses_it() {
        let fx = Fixture::new();
        let bundle = fx.unexpected_refs();
        fx.ingest(fx.run(Some(&bundle))).await;
        let before = fx.workspace_state();
        let (tip, good) = fx.delivery("feature");
        let expectation = fx.run(Some(&good));
        let staged = fx.staged(&expectation);
        fx.set_mode("enospc");

        let outcome = fx.ingest(expectation.clone()).await;

        let DeliveryOutcome::Infrastructure { detail } = &outcome else {
            panic!("expected Infrastructure, got {outcome:?}");
        };
        assert!(detail.contains("No space left"), "{detail}");
        assert_eq!(
            disposition(&outcome, 0),
            Disposition::Retry {
                detail: detail.clone()
            }
        );
        assert!(staged.is_file(), "the staged copy must be kept");
        assert_eq!(
            fx.workspace_state(),
            before,
            "infrastructure is not charged"
        );
        assert_eq!(fx.head(), None);

        // The retry imports the kept staged copy, not the outbox.
        std::fs::remove_file(
            fx.state()
                .join(RUNS_DIR_NAME)
                .join(&expectation.run_id)
                .join("outbox")
                .join(BUNDLE_FILE_NAME),
        )
        .unwrap();
        fx.set_mode("");
        let retried = fx.ingest(expectation).await;
        assert_eq!(retried, DeliveryOutcome::Imported { tip: tip.clone() });
        assert_eq!(fx.head().as_deref(), Some(tip.as_str()));
        assert!(!staged.exists());
        assert_eq!(fx.workspace_state().consecutive_rejections, 0);
    }

    #[tokio::test]
    async fn collect_infrastructure_failure_is_not_charged() {
        let fx = Fixture::new();
        let runs = fx.state().join(RUNS_DIR_NAME);
        std::fs::remove_dir(&runs).unwrap();
        std::os::unix::fs::symlink(fx.root.path(), &runs).unwrap();

        let mut expectation = fx.run(None);
        expectation.run_id = "never-ran".into();
        let outcome = fx.ingest(expectation).await;

        assert!(
            matches!(outcome, DeliveryOutcome::Infrastructure { .. }),
            "{outcome:?}"
        );
        assert_eq!(fx.workspace_state(), WorkspaceState::default());
    }

    #[test]
    fn disposition_maps_every_outcome() {
        let non_failover = |reason: &str| Disposition::AgentFailed {
            reason: reason.into(),
            routing: FailureDisposition::NonFailover,
        };
        let rejected = |rule| DeliveryOutcome::Rejected {
            rule,
            detail: "d".into(),
            streak: 1,
        };
        assert_eq!(
            disposition(&DeliveryOutcome::Imported { tip: "t".into() }, 0),
            Disposition::Deliver { tip: "t".into() }
        );
        assert_eq!(
            disposition(&DeliveryOutcome::NoDelivery, 0),
            non_failover("no-delivery")
        );
        assert_eq!(
            disposition(&rejected(RuleCode::UnsafeFile), 0),
            non_failover("unsafe-file")
        );
        assert_eq!(
            disposition(&rejected(RuleCode::OversizedBundle), 0),
            non_failover("oversized-bundle")
        );
        for rule in RuleCode::ALL {
            if matches!(rule, RuleCode::UnsafeFile | RuleCode::OversizedBundle) {
                continue;
            }
            assert_eq!(
                disposition(&rejected(rule), 0),
                non_failover(&format!("bundle-rejected:{rule}"))
            );
        }
        assert_eq!(
            disposition(
                &DeliveryOutcome::StreakCap {
                    rule: RuleCode::ForeignObject,
                    detail: "d".into(),
                    streak: REJECTION_STREAK_CAP,
                },
                0
            ),
            Disposition::Park {
                reason: format!(
                    "bundle-rejected:foreign-object: rejected on {REJECTION_STREAK_CAP} consecutive runs"
                ),
            }
        );
        let infra = DeliveryOutcome::Infrastructure {
            detail: "ENOSPC".into(),
        };
        for retries in 0..INFRA_RETRY_CAP {
            assert_eq!(
                disposition(&infra, retries),
                Disposition::Retry {
                    detail: "ENOSPC".into()
                }
            );
        }
        assert_eq!(
            disposition(&infra, INFRA_RETRY_CAP),
            Disposition::Park {
                reason: "import-infrastructure: ENOSPC".into()
            }
        );
    }

    #[test]
    fn bounded_truncates_on_a_char_boundary() {
        assert_eq!(bounded("short".into()), "short");
        let long = "é".repeat(MAX_DETAIL_BYTES);
        let cut = bounded(long);
        assert!(cut.len() <= MAX_DETAIL_BYTES && cut.len() >= MAX_DETAIL_BYTES - 1);
        assert!(cut.chars().all(|c| c == 'é'));
    }
}

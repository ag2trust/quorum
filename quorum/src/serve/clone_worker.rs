//! Clone-mode worker lifecycle (sandboxed-workspace implementation plan §12):
//! seed → run → export → collect → import, ahead of the daemon's ordinary
//! publication and review transition. Reached only when
//! `ServeConfig::clone_read_only` is set, that is, only under the hidden
//! `--incomplete-clone-mode` flag; linked-worktree mode never calls in here.
//!
//! - **Seed** ([`provision_worker`]): the task's allocated workspace is
//!   reused, untouched, when it exists and the task has an imported head (a
//!   rework or retry after a delivery: [`Workspace::reused`]). Otherwise the
//!   base branch is fetched through the private repository's transport
//!   ([`PrivateRepo::fetch_branch`]), any unusable leftover at the workspace
//!   path is retired, and [`Workspace::seed`] builds the workspace in staging
//!   and hands it over with a no-replace rename: `FirstRun` for a task with
//!   no imported head, `ReworkMissing` for one whose workspace is gone. The
//!   seeded SHAs are recorded afterwards in one short transaction.
//! - **Run** ([`start_run`]): the run outbox and export step are created
//!   before launch, and the worker launches with
//!   [`RunWorkspace::clone_writer`]. The pending run is kept in an in-memory
//!   registry keyed by the run's capability id until its delivery is
//!   collected (or its slot is torn down).
//! - **Export, collect, import** ([`collect_delivery`]): when the worker's
//!   done signal is processed and its turn has ended, the daemon ends the
//!   process ([`RunnerProc::finish`]: kill and reap, then the export), and
//!   [`clone_delivery::ingest`] collects and imports the bundle with the
//!   seed-variant start and exclude sets. The result is mapped by
//!   [`clone_delivery::disposition`]; the caller applies it through the
//!   existing worker-failure, park, and publication paths.
//!
//! No DB transaction is held across git, network, or model work: every DB
//! read or write here opens its own short connection after the git work it
//! depends on has finished. Nothing here transitions the lifecycle.

use super::clone_collect::IMPORTS_DIR_NAME;
use super::clone_delivery::{self, Disposition};
use super::export::{RunExport, RunOutbox, RUNS_DIR_NAME};
use super::reviewer::CloneReadOnly;
use super::runner::{self, CloneRunIdentity, RunWorkspace};
use super::{log, ServeConfig, SlotProcess, SlotState};
use quorum_core::git::{HardenedGit, WorkspaceMode};
use quorum_core::private_repo::workspace::{Identity, SeedTarget, SeedVariant, Workspace};
use quorum_core::private_repo::{Expectation, PrivateRepo};
use quorum_core::workspace_state::{self, WorkspaceState};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock, Mutex};

/// The import runs on the daemon's one private-repository handle (and its
/// manager mutex), which the clone-mode source owns.
impl std::borrow::Borrow<PrivateRepo> for CloneReadOnly {
    fn borrow(&self) -> &PrivateRepo {
        &self.repo
    }
}

/// One writing run between launch and the collection of its delivery.
#[derive(Debug)]
pub(crate) struct CloneWorkerRun {
    export: RunExport,
    branch: String,
    start: Vec<String>,
    exclude: Vec<String>,
    /// The export ran; a retried ingest reuses its result.
    exported: bool,
    /// Infrastructure retries this delivery has had.
    infra_retries: u32,
}

impl CloneWorkerRun {
    /// The launcher's run spec: read-write, with this run's export
    /// declaration and the clone-mode repository identity.
    pub(crate) fn run_workspace<'a>(
        &'a self,
        config: &'a ServeConfig,
    ) -> std::result::Result<RunWorkspace<'a>, runner::RunnerFailure> {
        let empty = quorum_core::git::process_empty_dir().map_err(|error| {
            runner::RunnerFailure::classified(
                runner::FailureDisposition::NonFailover,
                format!("clone-mode worker launch refused: empty directory unavailable: {error}"),
                std::io::ErrorKind::Other,
            )
        })?;
        Ok(RunWorkspace::clone_writer(
            CloneRunIdentity {
                repo: &config.repo,
                empty,
            },
            &self.export,
        ))
    }
}

/// Pending clone-mode worker runs, keyed by run capability id (a fresh
/// UUID per run). Entries leave at collection or slot teardown, so the map
/// is bounded by the live worker slots. A daemon restart loses it; a run
/// without an entry is parked, never collected blind (recovery is a later
/// slice).
static RUNS: LazyLock<Mutex<HashMap<String, CloneWorkerRun>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

fn runs() -> std::sync::MutexGuard<'static, HashMap<String, CloneWorkerRun>> {
    RUNS.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Keep `run` until its delivery is collected.
pub(crate) fn register(run_id: &str, run: CloneWorkerRun) {
    runs().insert(run_id.to_string(), run);
}

/// Forget the pending run of a torn-down slot (or a run that never
/// launched) and remove its run directory and any staged copy an
/// infrastructure retry kept. A no-op outside clone mode.
pub(crate) fn discard(config: &ServeConfig, run_id: Option<&str>) {
    let (Some(source), Some(run_id)) = (config.clone_read_only.as_ref(), run_id) else {
        return;
    };
    runs().remove(run_id);
    remove_run_dir(source, run_id);
    if valid_run_id(run_id) {
        let staged = source
            .state_dir
            .join(IMPORTS_DIR_NAME)
            .join(format!("{run_id}.bundle"));
        // Only a regular file the daemon staged; never follow a symlink.
        if std::fs::symlink_metadata(&staged).is_ok_and(|meta| meta.file_type().is_file()) {
            if let Err(error) = std::fs::remove_file(&staged) {
                log(&format!(
                    "clone worker staged bundle {} not removed: {error}",
                    staged.display()
                ));
            }
        }
    }
}

/// A run id that names exactly one entry below `runs/` or `imports/`.
fn valid_run_id(run_id: &str) -> bool {
    !run_id.is_empty() && !run_id.contains('/') && !run_id.starts_with('.')
}

fn take(run_id: &str) -> Option<CloneWorkerRun> {
    runs().remove(run_id)
}

/// Remove `<state dir>/runs/<run_id>` without following any symlink a run
/// left in it. Failures are logged: the bundle was already collected or
/// refused, so a leftover only costs space.
fn remove_run_dir(source: &CloneReadOnly, run_id: &str) {
    if !valid_run_id(run_id) {
        return;
    }
    let run_dir = source.state_dir.join(RUNS_DIR_NAME).join(run_id);
    match std::fs::symlink_metadata(&run_dir) {
        Ok(_) => {
            if let Err(error) = crate::untrusted_fs::remove_tree(&run_dir) {
                log(&format!(
                    "clone worker run directory {} not removed: {error}",
                    run_dir.display()
                ));
            }
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => log(&format!(
            "clone worker run directory {} not inspected: {error}",
            run_dir.display()
        )),
    }
}

/// Create the run outbox and export step for one writing run in
/// `workspace`. `run_id` is the run's capability id.
pub(crate) fn start_run(
    config: &ServeConfig,
    workspace: &Workspace,
    run_id: &str,
) -> std::result::Result<CloneWorkerRun, String> {
    let source = config
        .clone_read_only
        .as_ref()
        .ok_or("clone-mode run outside clone mode")?;
    let outbox = RunOutbox::create(&source.state_dir, run_id).map_err(|error| error.to_string())?;
    let export = RunExport::new(workspace, outbox).map_err(|error| error.to_string())?;
    Ok(CloneWorkerRun {
        export,
        branch: workspace.branch.clone(),
        start: workspace.start.clone(),
        exclude: workspace.exclude.clone(),
        exported: false,
        infra_retries: 0,
    })
}

/// Reuse or seed the workspace of worker task `task_id` at `wt_path` (a
/// direct child of `worktree_base`) on `branch`, recording the branch
/// allocation first for a new workspace. `agent` is the allocator of a new
/// allocation. Every failure is a provisioning failure the caller settles.
pub(crate) async fn provision_worker(
    config: &ServeConfig,
    task_id: i64,
    agent: &str,
    branch: &str,
    wt_path: &Path,
    base_branch: &str,
) -> std::result::Result<Workspace, String> {
    let source = Arc::clone(
        config
            .clone_read_only
            .as_ref()
            .ok_or("clone-mode provisioning outside clone mode")?,
    );
    let request = ProvisionRequest {
        db_path: config.db_path.clone(),
        worktree_base: config.worktree_base.clone(),
        wt_path: wt_path.to_path_buf(),
        task_id,
        agent: agent.to_string(),
        branch: branch.to_string(),
        base_branch: base_branch.to_string(),
        identity: Identity {
            name: config.commit_identity.name.clone(),
            email: config.commit_identity.email.clone(),
        },
    };
    tokio::task::spawn_blocking(move || provision_blocking(&source, &request))
        .await
        .map_err(|error| format!("clone workspace provisioning join: {error}"))?
}

struct ProvisionRequest {
    db_path: PathBuf,
    worktree_base: PathBuf,
    wt_path: PathBuf,
    task_id: i64,
    agent: String,
    branch: String,
    base_branch: String,
    identity: Identity,
}

/// The allocation row and workspace state of a task, read on a short
/// connection.
fn read_allocation(
    db_path: &Path,
    task_id: i64,
) -> quorum_core::error::Result<Option<(String, Option<String>, WorkspaceState)>> {
    use rusqlite::OptionalExtension;
    let conn = quorum_core::db::open(db_path)?;
    let allocation: Option<(String, Option<String>)> = conn
        .query_row(
            "SELECT allocated_by, provenance_sha FROM task_branches WHERE task_id = ?1",
            [task_id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    let Some((allocated_by, provenance)) = allocation else {
        return Ok(None);
    };
    let state = workspace_state::get(&conn, task_id)?.unwrap_or_default();
    Ok(Some((allocated_by, provenance, state)))
}

fn provision_blocking(
    source: &CloneReadOnly,
    request: &ProvisionRequest,
) -> std::result::Result<Workspace, String> {
    let ProvisionRequest {
        db_path,
        worktree_base,
        wt_path,
        task_id,
        agent,
        branch,
        base_branch,
        identity,
    } = request;
    let task_id = *task_id;
    let name = wt_path
        .file_name()
        .and_then(|name| name.to_str())
        .filter(|_| wt_path.parent() == Some(worktree_base.as_path()))
        .ok_or_else(|| {
            format!(
                "clone workspace {} is not a direct child of {}",
                wt_path.display(),
                worktree_base.display()
            )
        })?;
    let allocation = read_allocation(db_path, task_id).map_err(|error| error.to_string())?;
    let state = allocation
        .as_ref()
        .map(|(_, _, state)| state.clone())
        .unwrap_or_default();
    let existing = match std::fs::symlink_metadata(wt_path) {
        Ok(meta) => Some(meta.file_type().is_dir()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
        Err(error) => return Err(format!("inspect {}: {error}", wt_path.display())),
    };

    // Rework or retry after a delivery: the daemon does not touch the
    // workspace, and the export excludes what it actually holds.
    if let (Some(true), Some(head), Some(upstream)) = (
        existing,
        state.imported_head_sha.as_deref(),
        state.seeded_upstream_sha.as_deref(),
    ) {
        return Workspace::reused(wt_path, branch, head, upstream)
            .map_err(|error| format!("reuse workspace {}: {error}", wt_path.display()));
    }

    // Network fetch first, with no transaction open.
    let base_tip = source
        .repo
        .fetch_branch(&source.fetch, base_branch)
        .map_err(|error| format!("fetch base branch {base_branch}: {error}"))?;
    record_allocation(
        db_path,
        task_id,
        branch,
        wt_path,
        agent,
        allocation.as_ref(),
        &base_tip,
    )?;
    if existing.is_some() {
        // Unix millis, like the linked-mode retire: a retry that retires the
        // same workspace name twice within one second must not collide.
        let retired_at = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|elapsed| elapsed.as_millis() as u64)
            .unwrap_or(0);
        let retired = Workspace::retire(worktree_base, name, retired_at)
            .map_err(|error| format!("retire unusable workspace {}: {error}", wt_path.display()))?;
        log(&format!(
            "task #{task_id}: retired unusable clone workspace to {}",
            retired.display()
        ));
    }
    let variant = if state.imported_head_sha.is_some() {
        SeedVariant::ReworkMissing { task_id }
    } else {
        SeedVariant::FirstRun {
            task_id,
            base_sha: state.seeded_base_sha.clone().unwrap_or(base_tip),
        }
    };
    let hardened = HardenedGit::startup("git", &source.state_dir, WorkspaceMode::Clone)
        .map_err(|error| format!("hardened git: {error}"))?;
    let workspace = Workspace::seed(
        &hardened,
        &source.repo,
        &SeedTarget {
            worktree_base,
            name,
            branch,
            base: base_branch,
            identity,
        },
        &variant,
    )
    .map_err(|error| format!("seed workspace {}: {error}", wt_path.display()))?;
    record_seed(db_path, task_id, &workspace)?;
    Ok(workspace)
}

/// Record the task's branch allocation (`branches::record_exact_allocation`)
/// before anything is seeded. A replayed allocation keeps its allocator and
/// provenance.
fn record_allocation(
    db_path: &Path,
    task_id: i64,
    branch: &str,
    wt_path: &Path,
    agent: &str,
    existing: Option<&(String, Option<String>, WorkspaceState)>,
    base_tip: &str,
) -> std::result::Result<(), String> {
    let (allocator, provenance) = match existing {
        Some((allocator, Some(provenance), _)) => (allocator.as_str(), provenance.as_str()),
        Some((allocator, None, _)) => (allocator.as_str(), base_tip),
        None => (agent, base_tip),
    };
    let mut conn = quorum_core::db::open(db_path).map_err(|error| error.to_string())?;
    let recorded = quorum_core::branches::record_exact_allocation(
        &mut conn,
        task_id,
        branch,
        &wt_path.to_string_lossy(),
        allocator,
        provenance,
        super::now_unix(),
    )
    .map_err(|error| error.to_string())?;
    if recorded {
        Ok(())
    } else {
        Err("branch allocation provenance conflict".into())
    }
}

/// Record the seeded SHAs in one short transaction.
fn record_seed(
    db_path: &Path,
    task_id: i64,
    workspace: &Workspace,
) -> std::result::Result<(), String> {
    let write = || -> quorum_core::error::Result<bool> {
        let mut conn = quorum_core::db::open(db_path)?;
        let tx = quorum_core::db::begin_immediate(&mut conn)?;
        let mut recorded =
            workspace_state::set_seeded_upstream_sha(&tx, task_id, &workspace.seeded_upstream_sha)?;
        if let Some(base) = workspace.seeded_base_sha.as_deref() {
            recorded &= workspace_state::set_seeded_base_sha(&tx, task_id, base)?;
        }
        tx.commit()?;
        Ok(recorded)
    };
    match write() {
        Ok(true) => Ok(()),
        Ok(false) => Err(format!("task {task_id} has no task_branches row")),
        Err(error) => Err(format!("record seeded workspace state: {error}")),
    }
}

/// What the done-signal handler does with a clone-mode worker delivery.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum CloneDelivery {
    /// The run's turn is still in progress: keep the done signal for a later
    /// tick, so the export never runs while the agent can still write.
    Pending,
    /// Publish this imported head.
    Deliver { tip: String },
    /// `AgentFailed { reason }`, charged to the worker retry budget.
    AgentFailed { reason: String },
    /// Park the task with this reason.
    Park { reason: String },
    /// Keep the done signal and retry the ingest on a later tick.
    Retry { detail: String },
}

/// End `slot`'s run, export it, and collect and import its delivery. The
/// slot's process is consumed (the slot keeps a placeholder with no live
/// process); its bounded terminal output is recorded on the slot.
pub(crate) async fn collect_delivery(config: &ServeConfig, slot: &mut SlotState) -> CloneDelivery {
    let Some(source) = config.clone_read_only.as_ref() else {
        return CloneDelivery::Park {
            reason: "clone-mode delivery outside clone mode".into(),
        };
    };
    if slot.draining
        && matches!(slot.proc, SlotProcess::Running(_))
        && matches!(slot.try_wait(), Ok(None))
    {
        return CloneDelivery::Pending;
    }
    let Some(run_id) = slot.cap_run_id.clone() else {
        return CloneDelivery::Park {
            reason: "clone-mode worker delivery has no run identity".into(),
        };
    };
    let Some(mut run) = take(&run_id) else {
        return CloneDelivery::Park {
            reason: format!(
                "clone-mode worker run {run_id} has no export record (the daemon restarted \
                 or the run was not launched by it); its delivery cannot be collected"
            ),
        };
    };
    if !run.exported {
        let kind = slot.process_kind();
        let proc = match std::mem::replace(&mut slot.proc, SlotProcess::Failed { kind }) {
            SlotProcess::Running(proc) => Some(*proc),
            other => {
                slot.proc = other;
                None
            }
        };
        let (evidence, report) = match (proc, run.run_workspace(config)) {
            (Some(proc), Ok(workspace)) => proc.finish(&workspace).await,
            (Some(proc), Err(error)) => {
                log(&format!(
                    "clone worker {} task #{}: no export ({error})",
                    slot.agent_name, slot.task_id
                ));
                (proc.kill_and_reap().await, None)
            }
            // The process already ended (or never started): export now.
            (None, _) => (Vec::new(), Some(run.export.run().await)),
        };
        if !evidence.is_empty() {
            super::capture_terminal_usage(kind, &evidence, &mut slot.token_usage);
            super::persist_terminal_output(&mut slot.session_log, evidence);
        }
        match report {
            Some(report) if report.succeeded() => {}
            Some(report) => log(&format!(
                "clone worker {} task #{}: export produced no bundle ({:?}): {}",
                slot.agent_name, slot.task_id, report.status, report.stderr
            )),
            None => {}
        }
        run.exported = true;
    }
    let expectation = Expectation {
        task_id: slot.task_id,
        run_id: run_id.clone(),
        branch: run.branch.clone(),
        starts: run.start.clone(),
        exclude: run.exclude.clone(),
        limits: source.import_limits,
    };
    let outcome =
        clone_delivery::ingest(source, &config.db_path, &source.state_dir, expectation).await;
    let disposition = match outcome {
        Ok(outcome) => {
            log(&format!(
                "clone worker {} task #{} delivery: {outcome:?}",
                slot.agent_name, slot.task_id
            ));
            clone_delivery::disposition(&outcome, run.infra_retries)
        }
        // A DB failure recording the result: the import is idempotent, so
        // it is retried like any other infrastructure failure.
        Err(error) => clone_delivery::disposition(
            &clone_delivery::DeliveryOutcome::Infrastructure {
                detail: format!("record delivery: {error}"),
            },
            run.infra_retries,
        ),
    };
    match disposition {
        Disposition::Retry { detail } => {
            run.infra_retries = run.infra_retries.saturating_add(1);
            register(&run_id, run);
            CloneDelivery::Retry { detail }
        }
        terminal => {
            remove_run_dir(source, &run_id);
            match terminal {
                Disposition::Deliver { tip } => CloneDelivery::Deliver { tip },
                Disposition::AgentFailed { reason, .. } => CloneDelivery::AgentFailed { reason },
                Disposition::Park { reason } => CloneDelivery::Park { reason },
                Disposition::Retry { .. } => unreachable!("handled above"),
            }
        }
    }
}

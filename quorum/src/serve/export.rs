//! Clone mode's run outbox and the local launcher's export step
//! (sandboxed-workspace technical spec, "Workspace lifecycle" §3 "Hand off to
//! the run" and §4 "Export (run-side)"; implementation plan §11).
//!
//! Plumbing only: nothing consumes the bundle yet, and no lifecycle path
//! creates an outbox or runs an export. The launcher boundary is
//! [`crate::serve::runner::RunnerProc::finish`], which runs the export only
//! for a run spec that declares one: a read-only run never spawns it.
//!
//! # Outbox
//!
//! [`RunOutbox::create`] makes `<state dir>/runs/<run_id>/outbox/`, empty and
//! mode `0700`. The run directory is created exclusively, so a reused run id
//! fails loudly instead of inheriting another run's files.
//!
//! # Export
//!
//! After the agent's process tree has been killed and reaped, for any reason
//! (a natural exit, a timeout, or a kill), [`RunExport::run`] runs the fixed
//! command
//!
//! ```text
//! git <shared -c overrides> -c gc.auto=0 -C <workspace> \
//!     bundle create --version=3 <outbox>/delivery.bundle \
//!     refs/heads/<branch> --not <exclude…>
//! ```
//!
//! The shared overrides are [`quorum_core::git::GIT_COMMAND_CONFIG`], which
//! include the spec's `core.hooksPath=/dev/null` and `core.fsmonitor=false`.
//! The export is run-side: it works on the run's own files and has no
//! authority the agent did not already have. Its hardening is defense in
//! depth for the run, not a daemon guarantee.
//!
//! - **Environment.** Cleared, then [`export_env`]: `PATH`, `HOME`, `LANG`,
//!   `LC_*`, and `TMPDIR` copied from the daemon, plus
//!   `GIT_CONFIG_NOSYSTEM=1`, `GIT_CONFIG_GLOBAL=/dev/null`, and
//!   `GIT_CEILING_DIRECTORIES=<workspace parent>`. No `GH_TOKEN`,
//!   `GITHUB_TOKEN`, `SSH_AUTH_SOCK`, `QUORUM_*` (so neither the orchestrator
//!   token nor the process-tree marker), or inherited `GIT_*`.
//! - **Process group.** The export leads a new process group. When the leader
//!   exits, or at [`EXPORT_TIMEOUT`], the whole group gets `SIGKILL` while the
//!   unreaped leader still pins the group id, so the kill cannot reach a
//!   recycled group. The leader is then reaped and the group is polled
//!   (bounded) until no member remains. A process the export spawns therefore
//!   cannot outlive it unless it leaves the group (`setsid`), which the
//!   isolated runtime profile, not this local launcher, contains.
//! - **Report.** The exit status and up to [`EXPORT_STDERR_LIMIT`] bytes of
//!   stderr; stdout is discarded.

// The clone-mode lifecycle (plan slice 12) consumes this boundary; until then
// only tests construct it.
#![allow(dead_code)]

use quorum_core::error::{QuorumError, Result};
use quorum_core::git::{validate_ref_name, validate_sha};
use quorum_core::private_repo::workspace::Workspace;
use std::ffi::{OsStr, OsString};
use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
use std::os::unix::process::CommandExt;
use std::os::unix::process::ExitStatusExt;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;
use tokio::io::AsyncReadExt;

/// The fixed group-kill timeout of the export step.
pub(crate) const EXPORT_TIMEOUT: Duration = Duration::from_secs(60);
/// Stderr bytes kept in an [`ExportReport`].
pub(crate) const EXPORT_STDERR_LIMIT: usize = 2048;
/// The bundle's file name inside the outbox.
pub(crate) const BUNDLE_FILE_NAME: &str = "delivery.bundle";
/// Directory under the state dir that holds per-run directories.
pub(crate) const RUNS_DIR_NAME: &str = "runs";
/// The bundle import accepts at most this many prerequisites; a longer
/// exclude set could only produce a rejected bundle.
const MAX_EXCLUDE: usize = quorum_core::bundle::MAX_PREREQUISITES;
/// Bound on the wait for the killed group to empty after the leader is reaped.
const GROUP_REAP_TIMEOUT: Duration = Duration::from_secs(5);
/// Bound on joining the stderr reader once the group is gone.
const STDERR_JOIN_TIMEOUT: Duration = Duration::from_secs(1);
const POLL_INTERVAL: Duration = Duration::from_millis(20);
/// Variables copied verbatim from the daemon when present.
const ENV_ALLOWLIST: &[&str] = &["PATH", "HOME", "LANG", "TMPDIR"];
/// Longest accepted run id (one path component).
const MAX_RUN_ID_LEN: usize = 128;

/// A run's outbox: `<state dir>/runs/<run_id>/outbox/`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct RunOutbox {
    path: PathBuf,
}

impl RunOutbox {
    /// Create the outbox empty with mode `0700`. `state_dir` must be an
    /// absolute, existing directory; `runs/` is created if absent and must be
    /// a real directory. An existing run directory is an error (exit 3); an
    /// invalid run id is exit 2.
    pub(crate) fn create(state_dir: &Path, run_id: &str) -> Result<Self> {
        validate_run_id(run_id)?;
        if !state_dir.is_absolute() {
            return Err(QuorumError::BadInput(format!(
                "state directory {} must be absolute",
                state_dir.display()
            )));
        }
        let runs = state_dir.join(RUNS_DIR_NAME);
        match create_private_dir(&runs) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {}
            Err(error) => return Err(io_error("create", &runs, error)),
        }
        let metadata =
            std::fs::symlink_metadata(&runs).map_err(|e| io_error("inspect", &runs, e))?;
        if !metadata.file_type().is_dir() {
            return Err(QuorumError::Io(format!(
                "{} is not a directory; refusing to create a run outbox under it",
                runs.display()
            )));
        }
        let run_dir = runs.join(run_id);
        create_private_dir(&run_dir).map_err(|e| io_error("create run directory", &run_dir, e))?;
        let path = run_dir.join("outbox");
        create_private_dir(&path).map_err(|e| io_error("create", &path, e))?;
        Ok(RunOutbox { path })
    }

    pub(crate) fn path(&self) -> &Path {
        &self.path
    }

    /// `<outbox>/delivery.bundle`.
    pub(crate) fn bundle_path(&self) -> PathBuf {
        self.path.join(BUNDLE_FILE_NAME)
    }
}

/// Exclusive create, then an explicit chmod so the umask cannot change it.
fn create_private_dir(path: &Path) -> std::io::Result<()> {
    std::fs::DirBuilder::new().mode(0o700).create(path)?;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700))
}

fn io_error(what: &str, path: &Path, error: std::io::Error) -> QuorumError {
    QuorumError::Io(format!("{what} {}: {error}", path.display()))
}

fn validate_run_id(run_id: &str) -> Result<()> {
    let valid = !run_id.is_empty()
        && run_id.len() <= MAX_RUN_ID_LEN
        && !run_id.starts_with('.')
        && run_id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'));
    if valid {
        Ok(())
    } else {
        Err(QuorumError::BadInput(format!("invalid run id {run_id:?}")))
    }
}

/// What the export bundles: `refs/heads/<branch> --not <exclude…>`, with
/// `exclude` from the seed-variant table (spec §3).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ExportDeclaration {
    branch: String,
    exclude: Vec<String>,
}

impl ExportDeclaration {
    /// Validate `branch` as a ref component and every exclude SHA. The
    /// exclude set must name between 1 and 64 commits: an empty one would
    /// bundle the whole history.
    pub(crate) fn new(branch: &str, exclude: Vec<String>) -> Result<Self> {
        validate_ref_name(&format!("refs/heads/{branch}"))?;
        if exclude.is_empty() || exclude.len() > MAX_EXCLUDE {
            return Err(QuorumError::Usage(format!(
                "an export declaration names 1 to {MAX_EXCLUDE} exclude commits, not {}",
                exclude.len()
            )));
        }
        for sha in &exclude {
            validate_sha(sha)?;
        }
        Ok(ExportDeclaration {
            branch: branch.to_string(),
            exclude,
        })
    }

    /// The declaration recorded for a seeded or reused workspace.
    pub(crate) fn for_workspace(workspace: &Workspace) -> Result<Self> {
        Self::new(&workspace.branch, workspace.exclude.clone())
    }

    pub(crate) fn branch(&self) -> &str {
        &self.branch
    }

    pub(crate) fn exclude(&self) -> &[String] {
        &self.exclude
    }
}

/// The export step for one writing run.
#[derive(Clone, Debug)]
pub(crate) struct RunExport {
    pub(crate) workspace: PathBuf,
    pub(crate) outbox: RunOutbox,
    pub(crate) declaration: ExportDeclaration,
    /// The git program, resolved on the export's allowlisted `PATH`.
    pub(crate) git: OsString,
    /// The daemon environment [`export_env`] filters.
    pub(crate) parent_env: Vec<(OsString, OsString)>,
    pub(crate) timeout: Duration,
}

impl RunExport {
    /// An export of `workspace` into `outbox` with the daemon's current
    /// environment and the fixed [`EXPORT_TIMEOUT`].
    pub(crate) fn new(workspace: &Workspace, outbox: RunOutbox) -> Result<Self> {
        Ok(RunExport {
            workspace: workspace.path.clone(),
            outbox,
            declaration: ExportDeclaration::for_workspace(workspace)?,
            git: OsString::from("git"),
            parent_env: std::env::vars_os().collect(),
            timeout: EXPORT_TIMEOUT,
        })
    }

    /// Run the fixed export command (see the module documentation). Never
    /// fails: every outcome, including a spawn failure, is reported.
    pub(crate) async fn run(&self) -> ExportReport {
        let mut command = quorum_core::git::git_command(&self.git);
        command
            .arg("-c")
            .arg("gc.auto=0")
            .arg("-C")
            .arg(&self.workspace)
            .args(["bundle", "create", "--version=3"])
            .arg(self.outbox.bundle_path())
            .arg(format!("refs/heads/{}", self.declaration.branch))
            .arg("--not")
            .args(&self.declaration.exclude)
            .env_clear()
            .envs(export_env(&self.workspace, self.parent_env.iter().cloned()))
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .process_group(0);
        let mut command = tokio::process::Command::from(command);
        command.kill_on_drop(true);
        #[cfg(test)]
        test_hook::record_export_spawn();
        let mut child = match command.spawn() {
            Ok(child) => child,
            Err(error) => {
                return ExportReport {
                    status: ExportStatus::SpawnFailed(error.to_string()),
                    stderr: String::new(),
                    group_reaped: true,
                }
            }
        };
        let pgid = child
            .id()
            .and_then(|id| i32::try_from(id).ok())
            .unwrap_or(0);
        let stderr = child
            .stderr
            .take()
            .map(|pipe| tokio::spawn(read_bounded(pipe)));

        // Wait for the leader to exit without reaping it, so its zombie keeps
        // the group id from being recycled until the group kill below.
        let deadline = tokio::time::Instant::now() + self.timeout;
        let timed_out = loop {
            match exited_unreaped(pgid) {
                Ok(true) => break false,
                Ok(false) => {}
                // Not waitable: fall through to the kill and the reaping wait.
                Err(_) => break false,
            }
            let now = tokio::time::Instant::now();
            if now >= deadline {
                break true;
            }
            tokio::time::sleep(POLL_INTERVAL.min(deadline - now)).await;
        };
        kill_group(pgid);
        let waited = child.wait().await;
        let group_reaped = wait_group_empty(pgid).await;
        let stderr = match stderr {
            Some(task) => match tokio::time::timeout(STDERR_JOIN_TIMEOUT, task).await {
                Ok(Ok(bytes)) => String::from_utf8_lossy(&bytes).into_owned(),
                _ => String::new(),
            },
            None => String::new(),
        };
        let status = if timed_out {
            ExportStatus::TimedOut
        } else {
            match waited {
                Ok(status) => match (status.code(), status.signal()) {
                    (Some(code), _) => ExportStatus::Exited(code),
                    (None, Some(signal)) => ExportStatus::Signaled(signal),
                    (None, None) => ExportStatus::Exited(-1),
                },
                Err(error) => ExportStatus::SpawnFailed(format!("wait: {error}")),
            }
        };
        ExportReport {
            status,
            stderr,
            group_reaped,
        }
    }
}

/// How the export ended.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum ExportStatus {
    Exited(i32),
    Signaled(i32),
    /// Killed as a group at the timeout.
    TimedOut,
    SpawnFailed(String),
}

/// The exporter's status and bounded stderr, for the "no delivery" diagnosis.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ExportReport {
    pub(crate) status: ExportStatus,
    /// At most [`EXPORT_STDERR_LIMIT`] bytes, lossily decoded.
    pub(crate) stderr: String,
    /// No member of the export's process group remained after the kill.
    pub(crate) group_reaped: bool,
}

impl ExportReport {
    pub(crate) fn succeeded(&self) -> bool {
        self.status == ExportStatus::Exited(0)
    }
}

/// The local launcher's test hook: how many export commands this thread has
/// spawned. Tokio tests run on one thread, so a test reads only its own
/// launches.
#[cfg(test)]
pub(crate) mod test_hook {
    use std::cell::Cell;

    thread_local! {
        static EXPORT_SPAWNS: Cell<usize> = const { Cell::new(0) };
    }

    pub(super) fn record_export_spawn() {
        EXPORT_SPAWNS.with(|spawns| spawns.set(spawns.get() + 1));
    }

    pub(crate) fn export_spawns() -> usize {
        EXPORT_SPAWNS.with(Cell::get)
    }
}

/// The export's environment: the allowlisted daemon variables plus the fixed
/// git variables. `workspace`'s parent bounds repository discovery.
pub(crate) fn export_env(
    workspace: &Path,
    parent: impl IntoIterator<Item = (OsString, OsString)>,
) -> Vec<(OsString, OsString)> {
    let mut env: Vec<(OsString, OsString)> = parent
        .into_iter()
        .filter(|(key, _)| allowed_key(key))
        .collect();
    env.push(("GIT_CONFIG_NOSYSTEM".into(), "1".into()));
    env.push(("GIT_CONFIG_GLOBAL".into(), "/dev/null".into()));
    if let Some(parent) = workspace.parent() {
        env.push(("GIT_CEILING_DIRECTORIES".into(), parent.into()));
    }
    env
}

fn allowed_key(key: &OsStr) -> bool {
    let Some(key) = key.to_str() else {
        return false;
    };
    ENV_ALLOWLIST.contains(&key) || (key.starts_with("LC_") && key.len() > 3)
}

/// The first [`EXPORT_STDERR_LIMIT`] bytes of `pipe`; the rest is drained
/// and dropped so the writer never blocks on a full pipe.
async fn read_bounded(mut pipe: tokio::process::ChildStderr) -> Vec<u8> {
    let mut kept = Vec::new();
    let mut buffer = [0u8; 4096];
    loop {
        match pipe.read(&mut buffer).await {
            Ok(0) | Err(_) => return kept,
            Ok(read) => {
                let room = EXPORT_STDERR_LIMIT.saturating_sub(kept.len());
                kept.extend_from_slice(&buffer[..read.min(room)]);
            }
        }
    }
}

/// Whether `pid`, a child of this process, has exited, without reaping it.
fn exited_unreaped(pid: i32) -> std::io::Result<bool> {
    if pid <= 1 {
        return Err(std::io::Error::from(std::io::ErrorKind::InvalidInput));
    }
    // SAFETY: a zeroed siginfo_t is a valid out-parameter for waitid.
    let mut info: libc::siginfo_t = unsafe { std::mem::zeroed() };
    let rc = unsafe {
        libc::waitid(
            libc::P_PID,
            pid as libc::id_t,
            &mut info,
            libc::WEXITED | libc::WNOHANG | libc::WNOWAIT,
        )
    };
    if rc == -1 {
        return Err(std::io::Error::last_os_error());
    }
    // With WNOHANG and nothing waitable, the kernel reports signo 0.
    Ok(info.si_signo == libc::SIGCHLD)
}

fn group_signal_allowed(pgid: i32) -> bool {
    pgid > 1 && pgid != unsafe { libc::getpgrp() } && pgid != unsafe { libc::getpid() }
}

fn kill_group(pgid: i32) {
    if group_signal_allowed(pgid) {
        unsafe {
            libc::killpg(pgid, libc::SIGKILL);
        }
    }
}

/// After the leader is reaped, poll until the group has no member (killed
/// descendants are reaped by their new parent). Bounded and logged.
async fn wait_group_empty(pgid: i32) -> bool {
    if !group_signal_allowed(pgid) {
        return true;
    }
    let deadline = tokio::time::Instant::now() + GROUP_REAP_TIMEOUT;
    loop {
        let alive = unsafe { libc::killpg(pgid, 0) } == 0;
        if !alive {
            return true;
        }
        if tokio::time::Instant::now() >= deadline {
            eprintln!(
                "quorum serve: WARNING — export process group {pgid} still has members \
                 after SIGKILL; giving up the wait"
            );
            return false;
        }
        tokio::time::sleep(POLL_INTERVAL).await;
    }
}

#[cfg(test)]
mod tests {
    //! Plan §11 acceptance tests. Every test runs real git against a real
    //! private repository and a workspace seeded by `Workspace::seed`.

    use super::*;
    use crate::serve::hostile_git::{
        fixture_git, git, plant_hooks, plant_parent_env, real_git, write_executable, Tripwire,
    };
    use crate::serve::runner::{
        AdapterConfig, AgentKind, CloneRunIdentity, LaunchMode, LaunchRequest, MountMode,
        RunWorkspace, RunnerProc,
    };
    use quorum_core::bundle::{parse_header, BundleHeader, BundleVersion};
    use quorum_core::git::{HardenedGit, ObjectFormat, WorkspaceMode};
    use quorum_core::private_repo::workspace::{Identity, SeedTarget, SeedVariant};
    use quorum_core::private_repo::PrivateRepo;
    use std::collections::BTreeMap;
    use tempfile::TempDir;

    const BRANCH: &str = "quorum/task-7";
    const TASK: i64 = 7;
    const ORCHESTRATOR_SECRET: &str = "orchestrator-secret-t554";

    struct Scene {
        root: TempDir,
        state: PathBuf,
        src: PathBuf,
        repo: PrivateRepo,
        workspace: Workspace,
        /// The seeded base commit (`A`).
        base: String,
    }

    impl Scene {
        /// A private repository whose `refs/remotes/origin/main` is `A`, or a
        /// child `B` of `A` when `upstream_moved`, and a first-run workspace
        /// seeded at `A`.
        fn new(upstream_moved: bool) -> Self {
            let root = tempfile::tempdir().unwrap();
            let state = root.path().join("state");
            let src = root.path().join("src");
            let worktree_base = root.path().join("worktrees");
            for dir in [&state, &src, &worktree_base] {
                std::fs::create_dir_all(dir).unwrap();
            }
            git(&src, &["init", "-q", "-b", "main"]);
            std::fs::write(src.join("notes.txt"), "base\n").unwrap();
            let base = commit_all(&src, "base");
            if upstream_moved {
                std::fs::write(src.join("upstream.txt"), "upstream\n").unwrap();
                commit_all(&src, "upstream");
            }
            let env: Vec<(OsString, OsString)> = vec![
                ("PATH".into(), test_path(None)),
                ("HOME".into(), root.path().into()),
            ];
            let hardened =
                HardenedGit::startup_with_env(real_git(), &state, WorkspaceMode::Clone, env)
                    .unwrap();
            let repo_path = state.join("repository.git");
            let repo = PrivateRepo::create(&hardened, &repo_path, ObjectFormat::Sha1).unwrap();
            push(&src, &repo_path, "main:refs/remotes/origin/main");
            let workspace = Workspace::seed(
                &hardened,
                &repo,
                &SeedTarget {
                    worktree_base: &worktree_base,
                    name: "task-7",
                    branch: BRANCH,
                    base: "main",
                    identity: &Identity {
                        name: "Quorum Operator".into(),
                        email: "operator@example.invalid".into(),
                    },
                },
                &SeedVariant::FirstRun {
                    task_id: TASK,
                    base_sha: base.clone(),
                },
            )
            .unwrap();
            Scene {
                root,
                state,
                src,
                repo,
                workspace,
                base,
            }
        }

        fn ws(&self) -> &Path {
            &self.workspace.path
        }

        fn export(&self, run_id: &str, workspace: &Workspace) -> RunExport {
            let outbox = RunOutbox::create(&self.state, run_id).unwrap();
            let mut export = RunExport::new(workspace, outbox).unwrap();
            export.git = real_git().into();
            export
        }

        fn branch_tip(&self) -> String {
            git(self.ws(), &["rev-parse", &format!("refs/heads/{BRANCH}")])
        }
    }

    fn commit_all(dir: &Path, message: &str) -> String {
        git(dir, &["add", "-A"]);
        git(dir, &["commit", "-q", "-m", message]);
        git(dir, &["rev-parse", "HEAD"])
    }

    fn push(src: &Path, repo: &Path, refspec: &str) {
        git(src, &["push", "-q", repo.to_str().unwrap(), refspec]);
    }

    /// `first` (when given), then the real git's directory, then the system
    /// directories.
    fn test_path(first: Option<&Path>) -> OsString {
        let mut dirs: Vec<PathBuf> = first.into_iter().map(Path::to_path_buf).collect();
        dirs.push(real_git().parent().unwrap().to_path_buf());
        dirs.push("/usr/bin".into());
        dirs.push("/bin".into());
        std::env::join_paths(dirs).unwrap()
    }

    fn read_header(report: &ExportReport, export: &RunExport) -> BundleHeader {
        assert!(report.succeeded(), "export failed: {report:?}");
        let file = std::fs::File::open(export.outbox.bundle_path()).unwrap();
        parse_header(
            &mut std::io::BufReader::new(file),
            ObjectFormat::Sha1,
            BRANCH,
        )
        .unwrap_or_else(|error| panic!("bundle header rejected: {error:?}"))
    }

    /// The ref lines of the bundle header, verbatim.
    fn header_refs(export: &RunExport) -> Vec<String> {
        let bytes = std::fs::read(export.outbox.bundle_path()).unwrap();
        let end = bytes.windows(2).position(|w| w == b"\n\n").unwrap();
        String::from_utf8(bytes[..end].to_vec())
            .unwrap()
            .lines()
            .skip(1)
            .filter(|line| !line.starts_with('@') && !line.starts_with('-'))
            .map(str::to_string)
            .collect()
    }

    async fn launch_fake_agent(ws: &Path, environment: &[(String, String)]) -> RunnerProc {
        let fake = crate::serve::collector::package_bin("fake-agent");
        let fake = fake.to_str().unwrap().to_string();
        RunnerProc::launch(
            &LaunchRequest {
                workspace: crate::serve::runner::RunWorkspace::LINKED_WORKTREE,
                runner: AgentKind::Claude,
                model: "claude-sonnet-5",
                effort: "high",
                worktree: ws,
                prompt: "commit your work",
                environment,
                mode: LaunchMode::Restricted,
                continuation_id: None,
                managed: None,
            },
            &AdapterConfig {
                executable: Some(&fake),
                claude_bare: true,
                claude_allowed_tools: "Bash,Read",
                codex_sandbox: "danger-full-access",
                grok: Default::default(),
                external: None,
            },
        )
        .await
        .unwrap()
    }

    /// One `fake_agent` commit-and-exit run in `export`'s workspace, finished
    /// through the launcher boundary.
    async fn fake_agent_run(export: &RunExport) -> ExportReport {
        let environment = vec![("FAKE_AGENT_COMMIT_AND_EXIT".to_string(), "1".to_string())];
        let mut proc = launch_fake_agent(&export.workspace, &environment).await;
        let status = tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                if let Some(status) = proc.try_wait().unwrap() {
                    return status;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("fake_agent did not exit after committing");
        assert!(status.success(), "fake_agent commit failed: {status}");
        finish_writer(proc, export).await
    }

    /// Finish a writing clone-mode run through the launcher boundary.
    async fn finish_writer(proc: RunnerProc, export: &RunExport) -> ExportReport {
        let state = tempfile::tempdir().unwrap();
        let empty = quorum_core::git::EmptyDir::ensure(state.path()).unwrap();
        let identity = CloneRunIdentity {
            repo: "owner/repo",
            empty: &empty,
        };
        let workspace = RunWorkspace::clone_writer(identity, export);
        assert_eq!(workspace.mount(), MountMode::ReadWrite);
        let spawns = test_hook::export_spawns();
        let (_evidence, report) = proc.finish(&workspace).await;
        assert_eq!(test_hook::export_spawns(), spawns + 1, "one export per run");
        report.expect("a writing run declares an export")
    }

    #[tokio::test]
    async fn fake_agent_commit_exports_a_v3_bundle_of_exactly_the_task_ref() {
        let scene = Scene::new(false);
        assert_eq!(scene.workspace.exclude, vec![scene.base.clone()]);
        let export = scene.export("run-1", &scene.workspace);
        assert_eq!(
            std::fs::metadata(export.outbox.path())
                .unwrap()
                .permissions()
                .mode()
                & 0o7777,
            0o700
        );

        let report = fake_agent_run(&export).await;
        let header = read_header(&report, &export);
        let tip = scene.branch_tip();
        assert_ne!(tip, scene.base, "fake_agent made no commit");
        assert_eq!(
            git(scene.ws(), &["rev-parse", &format!("{tip}^")]),
            scene.base
        );
        assert_eq!(header.version, BundleVersion::V3);
        assert_eq!(header.tip, tip);
        assert_eq!(header.prerequisites, export.declaration.exclude().to_vec());
        assert_eq!(
            header_refs(&export),
            vec![format!("{tip} refs/heads/{BRANCH}")]
        );
        assert!(report.group_reaped);
        // The export writes nothing else into the outbox.
        let entries: Vec<_> = std::fs::read_dir(export.outbox.path())
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();
        assert_eq!(entries, vec![OsString::from(BUNDLE_FILE_NAME)]);
        // The private repository accepts it as a bundle over the seeded base.
        git(
            scene.repo.path(),
            &[
                "bundle",
                "verify",
                "-q",
                export.outbox.bundle_path().to_str().unwrap(),
            ],
        );
    }

    #[tokio::test]
    async fn export_runs_after_a_live_agent_is_killed() {
        let scene = Scene::new(false);
        std::fs::write(scene.ws().join("work.txt"), "work\n").unwrap();
        let tip = commit_all(scene.ws(), "work");
        let export = scene.export("run-kill", &scene.workspace);
        // Without the commit-and-exit mode the fake agent stays alive.
        let mut proc = launch_fake_agent(scene.ws(), &[]).await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(
            proc.try_wait().unwrap().is_none(),
            "agent exited on its own"
        );

        let report = finish_writer(proc, &export).await;
        let header = read_header(&report, &export);
        assert_eq!(header.tip, tip);
        assert_eq!(header.prerequisites, vec![scene.base.clone()]);
    }

    #[tokio::test]
    async fn export_without_new_commits_reports_the_failure() {
        let scene = Scene::new(false);
        let export = scene.export("run-empty", &scene.workspace);
        let report = export.run().await;
        assert!(
            matches!(report.status, ExportStatus::Exited(code) if code != 0),
            "{report:?}"
        );
        assert!(!report.stderr.is_empty());
        assert!(report.stderr.len() <= EXPORT_STDERR_LIMIT);
        assert!(!export.outbox.bundle_path().exists());
    }

    #[test]
    fn export_env_is_the_allowlist_plus_fixed_git_variables() {
        let parent: Vec<(OsString, OsString)> = [
            ("PATH", "/usr/bin"),
            ("HOME", "/home/op"),
            ("LANG", "C.UTF-8"),
            ("LC_ALL", "C"),
            ("LC_MESSAGES", "C"),
            ("LC_", "bare-prefix"),
            ("TMPDIR", "/tmp/op"),
            ("USER", "op"),
            ("GH_TOKEN", "gh"),
            ("GITHUB_TOKEN", "github"),
            ("SSH_AUTH_SOCK", "/run/agent.sock"),
            ("QUORUM_ORCHESTRATOR_TOKEN", ORCHESTRATOR_SECRET),
            ("QUORUM_RUN_ID", "run"),
            ("QUORUM_PROC_TREE", "0123"),
            ("GIT_DIR", "/elsewhere"),
            ("GIT_CONFIG_GLOBAL", "/home/op/.gitconfig"),
            ("GIT_CEILING_DIRECTORIES", "/"),
        ]
        .into_iter()
        .map(|(k, v)| (k.into(), v.into()))
        .collect();
        let env: BTreeMap<String, String> = export_env(Path::new("/w/base/task-7"), parent)
            .into_iter()
            .map(|(k, v)| (k.into_string().unwrap(), v.into_string().unwrap()))
            .collect();
        let expected: BTreeMap<String, String> = [
            ("PATH", "/usr/bin"),
            ("HOME", "/home/op"),
            ("LANG", "C.UTF-8"),
            ("LC_ALL", "C"),
            ("LC_MESSAGES", "C"),
            ("TMPDIR", "/tmp/op"),
            ("GIT_CONFIG_NOSYSTEM", "1"),
            ("GIT_CONFIG_GLOBAL", "/dev/null"),
            ("GIT_CEILING_DIRECTORIES", "/w/base"),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();
        assert_eq!(env, expected);
    }

    /// The export's real environment, dumped by a `git` shim first on its
    /// `PATH`, carries no credential, `QUORUM_*`, or inherited `GIT_*`.
    #[tokio::test]
    async fn export_process_environment_has_no_credentials_or_quorum_variables() {
        let scene = Scene::new(false);
        std::fs::write(scene.ws().join("work.txt"), "work\n").unwrap();
        commit_all(scene.ws(), "work");
        let root = scene.root.path();
        let tripwire = Tripwire::new(root);
        let shim = root.join("shim");
        let dump = root.join("export-env");
        write_executable(
            &shim.join("git"),
            &format!(
                "#!/bin/sh\nenv > '{}'\nexec '{}' \"$@\"\n",
                dump.display(),
                real_git().display()
            ),
        );
        let mut parent: Vec<(OsString, OsString)> = plant_parent_env(root, &tripwire)
            .into_iter()
            .map(|(key, value)| (key.into(), value))
            .collect();
        for (key, value) in [
            ("GH_TOKEN", "gh-token-t554"),
            ("GITHUB_TOKEN", "github-token-t554"),
            ("SSH_AUTH_SOCK", "/tmp/agent-t554.sock"),
            ("QUORUM_ORCHESTRATOR_TOKEN", ORCHESTRATOR_SECRET),
            ("QUORUM_RUN_ID", "run-capability-t554"),
            ("QUORUM_REPO", "/srv/repo"),
            ("QUORUM_PROC_TREE", "0123456789abcdef0123456789abcdef"),
            ("LANG", "C.UTF-8"),
            ("LC_ALL", "C"),
            ("TMPDIR", "/tmp"),
        ] {
            parent.push((key.into(), value.into()));
        }
        parent.push(("HOME".into(), root.into()));
        parent.push(("PATH".into(), test_path(Some(&shim))));
        let mut export = scene.export("run-env", &scene.workspace);
        export.git = "git".into();
        export.parent_env = parent;

        let report = export.run().await;
        assert!(report.succeeded(), "{report:?}");
        let dumped = std::fs::read_to_string(&dump).expect("the git shim did not run");
        let env: BTreeMap<&str, &str> = dumped
            .lines()
            .filter_map(|line| line.split_once('='))
            .collect();
        for banned in ["GH_TOKEN", "GITHUB_TOKEN", "SSH_AUTH_SOCK"] {
            assert!(!env.contains_key(banned), "{banned} reached the export");
        }
        let quorum: Vec<_> = env.keys().filter(|k| k.starts_with("QUORUM_")).collect();
        assert!(quorum.is_empty(), "QUORUM_* reached the export: {quorum:?}");
        let git_vars: Vec<_> = env
            .keys()
            .filter(|k| k.starts_with("GIT_"))
            .copied()
            .collect();
        assert_eq!(
            git_vars,
            [
                "GIT_CEILING_DIRECTORIES",
                "GIT_CONFIG_GLOBAL",
                "GIT_CONFIG_NOSYSTEM"
            ]
        );
        assert!(!dumped.contains(ORCHESTRATOR_SECRET));
        assert!(!dumped.contains("gh-token-t554"));
        assert_eq!(env.get("GIT_CONFIG_GLOBAL"), Some(&"/dev/null"));
        assert_eq!(env.get("LANG"), Some(&"C.UTF-8"));
        assert_eq!(env.get("LC_ALL"), Some(&"C"));
        assert_eq!(env.get("TMPDIR"), Some(&"/tmp"));
        tripwire.assert_empty();
    }

    /// Records the pids a planted command left behind and kills any survivor
    /// when the test ends, pass or fail.
    struct Leftovers(PathBuf);

    impl Leftovers {
        fn pids(&self) -> Vec<i32> {
            std::fs::read_to_string(&self.0)
                .unwrap_or_default()
                .lines()
                .map(|line| line.trim().parse().unwrap())
                .collect()
        }
    }

    impl Drop for Leftovers {
        fn drop(&mut self) {
            for pid in self.pids() {
                unsafe {
                    libc::kill(pid, libc::SIGKILL);
                }
            }
        }
    }

    /// Alive and not a zombie awaiting its new parent's reap.
    fn alive(pid: i32) -> bool {
        if unsafe { libc::kill(pid, 0) } != 0 {
            return false;
        }
        match std::fs::read_to_string(format!("/proc/{pid}/stat")) {
            Ok(stat) => !stat
                .rsplit_once(')')
                .is_some_and(|(_, rest)| rest.trim_start().starts_with('Z')),
            Err(_) => !cfg!(target_os = "linux"),
        }
    }

    /// A run-side planted `core.fsmonitor` (plus every hook) in the
    /// workspace: the hook records itself and starts a long-running child
    /// that keeps none of git's descriptors.
    fn plant_fsmonitor(scene: &Scene, tripwire: &Tripwire) -> Leftovers {
        let root = scene.root.path();
        let pids = root.join("leftover-pids");
        let hook = root.join("planted-fsmonitor");
        write_executable(
            &hook,
            &format!(
                "#!/bin/sh\nprintf '%s\\n' \"$*\" >> '{}/run-fsmonitor'\n\
                 sleep 600 </dev/null >/dev/null 2>&1 &\necho $! >> '{}'\nexit 0\n",
                tripwire.dir.display(),
                pids.display()
            ),
        );
        let git_dir = scene.ws().join(".git");
        git(
            scene.ws(),
            &["config", "core.fsmonitor", hook.to_str().unwrap()],
        );
        plant_hooks(&git_dir.join("hooks"), tripwire, "run");
        Leftovers(pids)
    }

    /// A `git` shim standing in for an export whose git honors the planted
    /// `core.fsmonitor`: it refreshes the index with the workspace's own
    /// configuration, which runs the hook, then runs `tail`.
    fn fsmonitor_shim(scene: &Scene, tail: &str) -> PathBuf {
        let shim = scene.root.path().join("shim");
        write_executable(
            &shim.join("git"),
            &format!(
                "#!/bin/sh\n'{git}' -c core.hooksPath=/dev/null -C '{ws}' status --porcelain \
                 >/dev/null 2>&1\n{tail}\n",
                git = real_git().display(),
                ws = scene.ws().display(),
            ),
        );
        shim
    }

    #[tokio::test]
    async fn the_real_export_runs_no_planted_fsmonitor_or_hook() {
        let scene = Scene::new(false);
        std::fs::write(scene.ws().join("work.txt"), "work\n").unwrap();
        let tip = commit_all(scene.ws(), "work");
        let tripwire = Tripwire::new(scene.root.path());
        let leftovers = plant_fsmonitor(&scene, &tripwire);

        let export = scene.export("run-planted", &scene.workspace);
        let report = export.run().await;
        assert_eq!(read_header(&report, &export).tip, tip);
        tripwire.assert_empty();
        assert!(leftovers.pids().is_empty());
    }

    #[tokio::test]
    async fn a_planted_fsmonitor_child_does_not_outlive_a_finished_export() {
        let scene = Scene::new(false);
        std::fs::write(scene.ws().join("work.txt"), "work\n").unwrap();
        let tip = commit_all(scene.ws(), "work");
        let tripwire = Tripwire::new(scene.root.path());
        let leftovers = plant_fsmonitor(&scene, &tripwire);
        let shim = fsmonitor_shim(&scene, &format!("exec '{}' \"$@\"", real_git().display()));
        let mut export = scene.export("run-leftover", &scene.workspace);
        export.git = shim.join("git").into();

        let report = export.run().await;
        assert_eq!(read_header(&report, &export).tip, tip);
        assert_eq!(tripwire.fired(), vec!["run-fsmonitor"]);
        let pids = leftovers.pids();
        assert!(!pids.is_empty(), "the planted fsmonitor started no child");
        assert!(report.group_reaped, "{report:?}");
        for pid in pids {
            assert!(!alive(pid), "planted child {pid} outlived the export");
        }
    }

    #[tokio::test]
    async fn a_hung_export_and_its_planted_child_are_killed_as_a_group_at_the_timeout() {
        let scene = Scene::new(false);
        std::fs::write(scene.ws().join("work.txt"), "work\n").unwrap();
        commit_all(scene.ws(), "work");
        let tripwire = Tripwire::new(scene.root.path());
        let leftovers = plant_fsmonitor(&scene, &tripwire);
        let shim = fsmonitor_shim(&scene, "exec sleep 600");
        let mut export = scene.export("run-hung", &scene.workspace);
        export.git = shim.join("git").into();
        export.timeout = Duration::from_secs(2);

        let started = std::time::Instant::now();
        let report = export.run().await;
        assert_eq!(report.status, ExportStatus::TimedOut, "{report:?}");
        assert!(started.elapsed() < Duration::from_secs(20));
        assert!(report.group_reaped, "{report:?}");
        assert_eq!(tripwire.fired(), vec!["run-fsmonitor"]);
        let pids = leftovers.pids();
        assert!(!pids.is_empty(), "the planted fsmonitor started no child");
        for pid in pids {
            assert!(!alive(pid), "planted child {pid} outlived the group kill");
        }
    }

    /// A rework run reuses its workspace, which the daemon never refreshes,
    /// so the export names the upstream tip the workspace was seeded with.
    #[tokio::test]
    async fn reused_rework_workspace_exports_from_seeded_upstream_after_the_base_moved() {
        let scene = Scene::new(true);
        let seeded_upstream = scene.workspace.seeded_upstream_sha.clone();
        assert_ne!(seeded_upstream, scene.base);
        assert_eq!(
            scene.workspace.exclude,
            vec![scene.base.clone(), seeded_upstream.clone()]
        );

        // First run, then the daemon's import of its head (simulated with a
        // fetch: the import is not this slice's subject).
        let first = scene.export("run-first", &scene.workspace);
        let first_report = fake_agent_run(&first).await;
        let imported = read_header(&first_report, &first).tip;
        assert_eq!(first_report.status, ExportStatus::Exited(0));
        let head_ref = format!("refs/quorum/tasks/{TASK}/head");
        git(
            scene.repo.path(),
            &[
                "fetch",
                "-q",
                first.outbox.bundle_path().to_str().unwrap(),
                &format!("refs/heads/{BRANCH}:{head_ref}"),
            ],
        );

        // The base moves upstream; the reused workspace does not hold it.
        std::fs::write(scene.src.join("moved.txt"), "moved\n").unwrap();
        let moved = commit_all(&scene.src, "upstream moved");
        push(
            &scene.src,
            scene.repo.path(),
            "main:refs/remotes/origin/main",
        );
        let missing = fixture_git(scene.ws())
            .args(["cat-file", "-e", &format!("{moved}^{{commit}}")])
            .output()
            .unwrap();
        assert!(
            !missing.status.success(),
            "the reused workspace holds the moved base"
        );

        let reused = Workspace::reused(scene.ws(), BRANCH, &imported, &seeded_upstream).unwrap();
        let rework = scene.export("run-rework", &reused);
        let report = fake_agent_run(&rework).await;
        let header = read_header(&report, &rework);
        let tip = scene.branch_tip();
        assert_eq!(header.tip, tip);
        assert_eq!(
            git(scene.ws(), &["rev-parse", &format!("{tip}^")]),
            imported
        );
        assert_eq!(header.prerequisites, vec![imported.clone()]);
        git(
            scene.repo.path(),
            &[
                "bundle",
                "verify",
                "-q",
                rework.outbox.bundle_path().to_str().unwrap(),
            ],
        );

        // Naming the current upstream tip instead cannot work: the workspace
        // never received it.
        let wrong = Workspace::reused(scene.ws(), BRANCH, &imported, &moved).unwrap();
        let wrong_export = scene.export("run-wrong", &wrong);
        let wrong_report = wrong_export.run().await;
        assert!(!wrong_report.succeeded(), "{wrong_report:?}");
        assert!(!wrong_export.outbox.bundle_path().exists());
    }

    #[test]
    fn outbox_is_created_empty_private_and_exclusive() {
        let root = tempfile::tempdir().unwrap();
        let state = root.path();
        let outbox = RunOutbox::create(state, "run-42").unwrap();
        assert_eq!(outbox.path(), state.join("runs/run-42/outbox"));
        for dir in [
            state.join("runs"),
            state.join("runs/run-42"),
            outbox.path().into(),
        ] {
            let mode = std::fs::symlink_metadata(&dir)
                .unwrap()
                .permissions()
                .mode()
                & 0o7777;
            assert_eq!(mode, 0o700, "{}", dir.display());
        }
        assert_eq!(std::fs::read_dir(outbox.path()).unwrap().count(), 0);
        assert_eq!(outbox.bundle_path(), outbox.path().join("delivery.bundle"));

        // A reused run id fails loudly instead of sharing another run's files.
        let reused = RunOutbox::create(state, "run-42").unwrap_err();
        assert_eq!(reused.exit_code(), 3, "{reused}");
        for bad in ["", ".", "..", "a/b", ".hidden", "run id", &"x".repeat(129)] {
            let error = RunOutbox::create(state, bad).unwrap_err();
            assert_eq!(error.exit_code(), 2, "{bad:?}: {error}");
        }
        assert_eq!(
            RunOutbox::create(Path::new("relative"), "run-1")
                .unwrap_err()
                .exit_code(),
            2
        );

        // A symlinked `runs/` is never followed.
        let other = tempfile::tempdir().unwrap();
        let linked = tempfile::tempdir().unwrap();
        std::os::unix::fs::symlink(other.path(), linked.path().join("runs")).unwrap();
        let error = RunOutbox::create(linked.path(), "run-1").unwrap_err();
        assert_eq!(error.exit_code(), 3, "{error}");
        assert_eq!(std::fs::read_dir(other.path()).unwrap().count(), 0);
    }

    #[test]
    fn export_declaration_validates_branch_and_exclude_set() {
        let sha = "a".repeat(40);
        assert!(ExportDeclaration::new(BRANCH, vec![sha.clone()]).is_ok());
        assert!(ExportDeclaration::new(BRANCH, Vec::new()).is_err());
        assert!(ExportDeclaration::new(BRANCH, vec![sha.clone(); 65]).is_err());
        assert!(ExportDeclaration::new(BRANCH, vec!["--all".into()]).is_err());
        assert!(ExportDeclaration::new(BRANCH, vec!["A".repeat(40)]).is_err());
        assert!(ExportDeclaration::new("bad..branch", vec![sha.clone()]).is_err());
        assert!(ExportDeclaration::new("-branch two", vec![sha]).is_err());
    }
}

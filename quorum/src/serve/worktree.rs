//! Serialized git worktree operations for agent isolation.

use crate::github_credentials::{GithubOperation, TransportCredentials};
#[cfg(test)]
use quorum_core::git::PUSH_REJECTION_MAX_BYTES;
use quorum_core::git::{
    git_command, git_diagnostic, push_rejection, set_empty_attr_source, ObjectFormat,
};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncReadExt};
use tokio::process::Command;
use tokio::sync::Mutex;

const DEFAULT_FETCH_TIMEOUT: Duration = Duration::from_secs(60);
const DEFAULT_LOCAL_TIMEOUT: Duration = Duration::from_secs(30);
const GIT_PIPE_LIMIT: usize = 1024 * 1024;
/// Directory, beside the worktrees it holds, that teardown and startup GC
/// move retired worktree directories into. Never a GC candidate itself.
pub(crate) const RETIRED_DIR: &str = ".retired";

/// `git rev-parse --show-object-format`, in `dir` or else the current
/// directory. This probe reads no attributes and is the one non-checkout
/// command that runs without `GIT_ATTR_SOURCE`: the empty tree to set depends
/// on its answer.
pub(crate) fn object_format_probe(git_bin: &Path, dir: Option<&Path>) -> std::process::Command {
    let mut probe = git_command(git_bin);
    if let Some(dir) = dir {
        probe.arg("-C").arg(dir);
    }
    probe
        .args(["rev-parse", "--show-object-format"])
        .stdin(Stdio::null());
    probe
}

/// Object format from an [`object_format_probe`] result. Anything but a
/// successful `sha256` answer is SHA-1. That fallback is fail-safe: outside a
/// repository there are no repository attributes, and a SHA-1 empty tree in a
/// SHA-256 repository makes git refuse (`bad --attr-source`) the moment it
/// would read attributes, never read the repository's own.
fn probed_object_format(output: Option<&std::process::Output>) -> ObjectFormat {
    match output {
        Some(output) if output.status.success() && output.stdout == b"sha256\n" => {
            ObjectFormat::Sha256
        }
        _ => ObjectFormat::Sha1,
    }
}

/// Object format of the repository at `dir` (the current directory when
/// `None`), for `GIT_ATTR_SOURCE` on synchronous non-checkout call sites.
pub(crate) fn repository_object_format(dir: Option<&Path>) -> ObjectFormat {
    let output = object_format_probe(Path::new("git"), dir)
        .stderr(Stdio::null())
        .output()
        .ok();
    probed_object_format(output.as_ref())
}

/// The shared hardened `git_command` plus `GIT_ATTR_SOURCE` = the empty tree
/// of `format`, for a command that does not check out files: repository
/// `.gitattributes` cannot attach filters, drivers, or textconv to it.
pub(crate) fn git_non_checkout_command(
    git_bin: impl AsRef<std::ffi::OsStr>,
    format: ObjectFormat,
) -> std::process::Command {
    let mut command = git_command(git_bin);
    set_empty_attr_source(&mut command, format);
    command
}

mod recover;
pub(crate) use recover::{daemon_attribution, recover_ref_task_id, RECOVER_REFS_PER_TASK};
pub use recover::{RecoverIdentity, RecoverRef, RecoverResume, ReleaseError};

pub struct WorktreeManager {
    lock: Mutex<()>,
    git_bin: PathBuf,
    fetch_timeout: Duration,
    local_timeout: Duration,
    commit_identity: Option<CommitIdentity>,
    /// Object format of the managed repository (and so of its worktrees),
    /// which selects the empty tree non-checkout commands use as
    /// `GIT_ATTR_SOURCE`.
    object_format: ObjectFormat,
    /// Daemon push URL, resolved once at startup (`remote_url`, or derived
    /// from `repo_dir`). Every daemon push and its PR-head fetch and
    /// `ls-remote` verification name it; a worktree's `remote.origin.url` is
    /// never read. `None` refuses every daemon push.
    push_url: Option<String>,
    /// Credentials for every transport child (fetch, ls-remote, push).
    /// `None` leaves those children on ambient credentials.
    transport_credentials: Option<TransportCredentials>,
}

/// Author/committer identity the daemon applies to the commits its own git
/// merges create, so they never depend on the host's ambient git config.
#[allow(dead_code)] // constructed once serve config resolves the identity
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommitIdentity {
    pub name: String,
    pub email: String,
}

#[derive(Debug)]
struct WorktreeRegistration {
    path: PathBuf,
    locked_reason: Option<String>,
    /// Full ref (`refs/heads/...`) checked out, if any.
    branch: Option<String>,
}

/// Outcome of one startup worktree GC pass.
#[derive(Debug, Default)]
pub struct WorktreeGc {
    pub removed: Vec<String>,
    pub preserved: Vec<RecoverRef>,
    /// `(path, error)`: work preservation failed, so the worktree was kept.
    pub preserve_failures: Vec<(String, String)>,
}

/// A GC candidate must be a direct child of the configured base. Resolve the
/// parent rather than the candidate so a missing stale registration can still
/// be checked without following a path outside that base.
fn is_direct_child_of(worktree_base: &Path, path: &Path) -> bool {
    let Some(parent) = path.parent() else {
        return false;
    };
    match (
        std::fs::canonicalize(worktree_base),
        std::fs::canonicalize(parent),
    ) {
        (Ok(base), Ok(parent)) => base == parent && path.file_name().is_some(),
        _ => false,
    }
}

/// Move `dir` (named `name`, under `parent`) to a fresh name in
/// `parent/.retired/`. The retired root must be a real directory, never a
/// symlink, and the target must not exist. Nothing is followed or deleted.
fn retire_dir(parent: &Path, name: &std::ffi::OsStr, dir: &Path) -> Result<PathBuf, String> {
    let root = parent.join(RETIRED_DIR);
    match std::fs::create_dir(&root) {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {}
        Err(error) => return Err(format!("cannot create {}: {error}", root.display())),
    }
    match std::fs::symlink_metadata(&root) {
        Ok(meta) if meta.file_type().is_dir() => {}
        Ok(_) => {
            return Err(format!(
                "refusing to retire into {}: not a real directory",
                root.display()
            ))
        }
        Err(error) => return Err(format!("cannot inspect {}: {error}", root.display())),
    }
    let millis = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis())
        .unwrap_or(0);
    let stem = format!("{}-{millis}", name.to_string_lossy());
    for attempt in 0..100u32 {
        let target = if attempt == 0 {
            root.join(&stem)
        } else {
            root.join(format!("{stem}-{attempt}"))
        };
        match std::fs::symlink_metadata(&target) {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Ok(_) => continue,
            Err(error) => return Err(format!("cannot inspect {}: {error}", target.display())),
        }
        return std::fs::rename(dir, &target)
            .map(|()| target)
            .map_err(|error| {
                format!(
                    "cannot retire {} to {}: {error}",
                    dir.display(),
                    root.display()
                )
            });
    }
    Err(format!(
        "cannot retire {}: no free name under {}",
        dir.display(),
        root.display()
    ))
}

/// `path` with only its parent canonicalized, so a removed directory can
/// still be compared with a worktree registration of the same location.
fn path_via_canonical_parent(path: &Path) -> Option<PathBuf> {
    Some(
        std::fs::canonicalize(path.parent()?)
            .ok()?
            .join(path.file_name()?),
    )
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ContinuationBaseMerge {
    Clean,
    Conflicted,
}

/// The one clean-path merge outcome a branch synchronization persists. A
/// conflict intentionally leaves the worktree and Git's merge state intact
/// for the later judgment-required path.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SyncMerge {
    Clean { merge_sha: String },
    Conflicted,
}

/// Result of fetching the target branch immediately before allocating a
/// dependent task. A missing commit is an expected short-lived GitHub ref
/// propagation outcome; transport and Git failures remain errors.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DependencyBaseVerification {
    Verified { base_sha: String },
    Missing { merge_commit_sha: String },
}

/// Result of verifying that an existing dependent branch already contains
/// every done dependency's merge commit. Used at resume/replay to test
/// dependency inclusion by ancestry instead of tip-equality with the
/// (moving) base. `NotFound` means the branch has no local or remote head;
/// the caller may then treat provisioning as a fresh cut from the verified
/// base.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BranchAncestryVerification {
    Verified,
    NotFound,
    Missing { merge_commit_sha: String },
}

#[derive(Debug, Default, PartialEq, Eq)]
pub struct PublicationRefReconcileResult {
    pub kept: usize,
    pub restored: usize,
    pub retired: usize,
}

struct GitPipeOutput {
    bytes: Vec<u8>,
    exceeded_limit: bool,
}

async fn drain_git_pipe<R>(
    mut pipe: R,
    limit: usize,
    pipe_name: &'static str,
    overflow_tx: tokio::sync::mpsc::Sender<&'static str>,
) -> std::io::Result<GitPipeOutput>
where
    R: AsyncRead + Unpin,
{
    let mut bytes = Vec::with_capacity(limit.min(8192));
    let mut buffer = [0_u8; 8192];
    let mut exceeded_limit = false;
    loop {
        let count = pipe.read(&mut buffer).await?;
        if count == 0 {
            break;
        }
        let retained = count.min(limit.saturating_sub(bytes.len()));
        bytes.extend_from_slice(&buffer[..retained]);
        if retained < count && !exceeded_limit {
            exceeded_limit = true;
            let _ = overflow_tx.try_send(pipe_name);
        }
    }
    Ok(GitPipeOutput {
        bytes,
        exceeded_limit,
    })
}

/// Run a git subprocess with fixed output bounds and cancellation-safe process
/// ownership. A timeout or output overflow explicitly kills and reaps the
/// child; kill-on-drop covers daemon shutdown while the command is live.
async fn run_git(
    cmd: Command,
    timeout: Duration,
    label: &str,
) -> Result<std::process::Output, String> {
    run_git_with_limit(cmd, timeout, GIT_PIPE_LIMIT, label).await
}

pub(super) async fn run_git_with_limit(
    mut cmd: Command,
    timeout: Duration,
    pipe_limit: usize,
    label: &str,
) -> Result<std::process::Output, String> {
    cmd.env("GIT_TERMINAL_PROMPT", "0")
        .env("GIT_OPTIONAL_LOCKS", "0")
        .kill_on_drop(true)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let mut child = cmd.spawn().map_err(|error| format!("{label}: {error}"))?;
    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| format!("{label}: stdout pipe unavailable"))?;
    let stderr = child
        .stderr
        .take()
        .ok_or_else(|| format!("{label}: stderr pipe unavailable"))?;
    let (overflow_tx, mut overflow_rx) = tokio::sync::mpsc::channel(2);
    let mut stdout_reader = tokio::spawn(drain_git_pipe(
        stdout,
        pipe_limit,
        "stdout",
        overflow_tx.clone(),
    ));
    let mut stderr_reader = tokio::spawn(drain_git_pipe(stderr, pipe_limit, "stderr", overflow_tx));

    let deadline = tokio::time::Instant::now() + timeout;
    let status = tokio::select! {
        result = child.wait() => match result {
            Ok(status) => status,
            Err(error) => {
                let _ = child.kill().await;
                stdout_reader.abort();
                stderr_reader.abort();
                return Err(format!("{label}: {error}"));
            }
        },
        Some(pipe_name) = overflow_rx.recv() => {
            let kill_error = child.kill().await.err();
            stdout_reader.abort();
            stderr_reader.abort();
            return Err(match kill_error {
                Some(error) => format!(
                    "{label}: {pipe_name} exceeded {pipe_limit}-byte limit and kill/reap failed: {error}"
                ),
                None => format!("{label}: {pipe_name} exceeded {pipe_limit}-byte limit"),
            });
        },
        _ = tokio::time::sleep_until(deadline) => {
            let kill_error = child.kill().await.err();
            stdout_reader.abort();
            stderr_reader.abort();
            return Err(match kill_error {
                Some(error) => format!(
                    "{label}: timed out after {}s and kill/reap failed: {error}",
                    timeout.as_secs()
                ),
                None => format!("{label}: timed out after {}s", timeout.as_secs()),
            });
        }
    };

    let readers = async {
        let stdout = (&mut stdout_reader)
            .await
            .map_err(|error| format!("{label}: stdout join: {error}"))?
            .map_err(|error| format!("{label}: stdout read: {error}"))?;
        let stderr = (&mut stderr_reader)
            .await
            .map_err(|error| format!("{label}: stderr join: {error}"))?
            .map_err(|error| format!("{label}: stderr read: {error}"))?;
        Ok::<_, String>((stdout, stderr))
    };
    let (stdout, stderr) = match tokio::time::timeout_at(deadline, readers).await {
        Ok(result) => result?,
        Err(_) => {
            stdout_reader.abort();
            stderr_reader.abort();
            return Err(format!(
                "{label}: output collection timed out after {}s",
                timeout.as_secs()
            ));
        }
    };
    if stdout.exceeded_limit {
        return Err(format!("{label}: stdout exceeded {pipe_limit}-byte limit"));
    }
    if stderr.exceeded_limit {
        return Err(format!("{label}: stderr exceeded {pipe_limit}-byte limit"));
    }
    Ok(std::process::Output {
        status,
        stdout: stdout.bytes,
        stderr: stderr.bytes,
    })
}

/// Stdin-capable boundary. The owning task is detached on caller cancellation,
/// so it still reaches bounded kill/reap instead of dropping a live child.
async fn run_git_with_input(
    mut cmd: Command,
    input: Vec<u8>,
    timeout: Duration,
    label: &'static str,
) -> Result<std::process::Output, String> {
    tokio::spawn(async move {
        use tokio::io::AsyncWriteExt;
        cmd.env("GIT_TERMINAL_PROMPT", "0")
            .env("GIT_OPTIONAL_LOCKS", "0")
            .kill_on_drop(true)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        let mut child = cmd.spawn().map_err(|e| format!("{label}: {e}"))?;
        let stdout = child.stdout.take().ok_or_else(|| format!("{label}: stdout unavailable"))?;
        let stderr = child.stderr.take().ok_or_else(|| format!("{label}: stderr unavailable"))?;
        let (overflow_tx, mut overflow_rx) = tokio::sync::mpsc::channel(2);
        let mut stdout_reader = tokio::spawn(drain_git_pipe(stdout, GIT_PIPE_LIMIT, "stdout", overflow_tx.clone()));
        let mut stderr_reader = tokio::spawn(drain_git_pipe(stderr, GIT_PIPE_LIMIT, "stderr", overflow_tx));
        if let Some(mut stdin) = child.stdin.take() {
            stdin.write_all(&input).await.map_err(|e| format!("{label}: stdin: {e}"))?;
            stdin.shutdown().await.map_err(|e| format!("{label}: stdin shutdown: {e}"))?;
        }
        let deadline = tokio::time::Instant::now() + timeout;
        let status = tokio::select! {
            result = child.wait() => result.map_err(|e| format!("{label}: wait: {e}"))?,
            Some(pipe) = overflow_rx.recv() => {
                let kill = child.kill().await.err();
                stdout_reader.abort(); stderr_reader.abort();
                return Err(match kill { Some(e) => format!("{label}: {pipe} overflow; kill/reap: {e}"), None => format!("{label}: {pipe} exceeded {GIT_PIPE_LIMIT}-byte limit") });
            }
            _ = tokio::time::sleep_until(deadline) => {
                let kill = child.kill().await.err();
                stdout_reader.abort(); stderr_reader.abort();
                return Err(match kill { Some(e) => format!("{label}: timeout; kill/reap: {e}"), None => format!("{label}: timed out after {}s", timeout.as_secs()) });
            }
        };
        let readers = async {
            let stdout = (&mut stdout_reader).await.map_err(|e| format!("{label}: stdout join: {e}"))?.map_err(|e| format!("{label}: stdout: {e}"))?;
            let stderr = (&mut stderr_reader).await.map_err(|e| format!("{label}: stderr join: {e}"))?.map_err(|e| format!("{label}: stderr: {e}"))?;
            Ok::<_, String>((stdout, stderr))
        };
        let (stdout, stderr) = match tokio::time::timeout_at(deadline, readers).await {
            Ok(result) => result?,
            Err(_) => { stdout_reader.abort(); stderr_reader.abort(); return Err(format!("{label}: output collection timed out")); }
        };
        if stdout.exceeded_limit || stderr.exceeded_limit { return Err(format!("{label}: output exceeded {GIT_PIPE_LIMIT}-byte limit")); }
        Ok(std::process::Output { status, stdout: stdout.bytes, stderr: stderr.bytes })
    }).await.map_err(|e| format!("{label}: owner join: {e}"))?
}

/// Read-only ancestry probe for GitHub head-propagation lag: `Ok(true)` only
/// when `ancestor` is a strict ancestor of `descendant` in `repo_dir`. Exit 1
/// (not an ancestor) is `Ok(false)`; a missing object or any other git failure
/// is a loud `Err`, so callers never classify an unknown head as lag.
pub(crate) async fn is_strict_ancestor(
    repo_dir: &Path,
    ancestor: &str,
    descendant: &str,
) -> Result<bool, String> {
    if ancestor == descendant {
        return Ok(false);
    }
    let probe = run_git(
        Command::from(object_format_probe(Path::new("git"), Some(repo_dir))),
        DEFAULT_LOCAL_TIMEOUT,
        "git rev-parse --show-object-format",
    )
    .await
    .ok();
    let format = probed_object_format(probe.as_ref());
    let mut cmd = Command::from(git_non_checkout_command("git", format));
    cmd.arg("-C")
        .arg(repo_dir)
        .args(["merge-base", "--is-ancestor", ancestor, descendant]);
    let out = run_git(
        cmd,
        DEFAULT_LOCAL_TIMEOUT,
        "git merge-base head propagation",
    )
    .await?;
    if out.status.success() {
        Ok(true)
    } else if out.status.code() == Some(1) {
        Ok(false)
    } else {
        Err(format!(
            "git merge-base --is-ancestor {ancestor} {descendant} failed: {}",
            git_diagnostic(&out.stderr)
        ))
    }
}

impl WorktreeManager {
    pub fn new() -> Self {
        Self {
            lock: Mutex::new(()),
            git_bin: PathBuf::from("git"),
            fetch_timeout: DEFAULT_FETCH_TIMEOUT,
            local_timeout: DEFAULT_LOCAL_TIMEOUT,
            commit_identity: None,
            object_format: ObjectFormat::Sha1,
            push_url: None,
            transport_credentials: None,
        }
    }

    /// Attach the identity used for every daemon git command that can create
    /// a commit. Without one, those commands keep using ambient git config.
    #[allow(dead_code)] // wired once serve config resolves the identity
    pub fn with_commit_identity(mut self, identity: CommitIdentity) -> Self {
        self.commit_identity = Some(identity);
        self
    }

    /// Set the managed repository's object format. Without it the manager
    /// assumes SHA-1.
    pub fn with_object_format(mut self, format: ObjectFormat) -> Self {
        self.object_format = format;
        self
    }

    pub(crate) fn object_format(&self) -> ObjectFormat {
        self.object_format
    }

    /// Set the daemon push URL resolved at startup. Without one, every daemon
    /// push fails before any transport command runs.
    pub fn with_push_url(mut self, url: impl Into<String>) -> Self {
        self.push_url = Some(url.into());
        self
    }

    /// Authenticate every transport child (fetch, ls-remote, push) with a
    /// token from `credentials`, fetched right before that child spawns.
    /// Without it, those children use ambient credentials.
    #[allow(dead_code)] // wired once serve constructs the transport credentials
    pub fn with_transport_credentials(mut self, credentials: TransportCredentials) -> Self {
        self.transport_credentials = Some(credentials);
        self
    }

    #[cfg(test)]
    pub(crate) fn with_config(
        git_bin: PathBuf,
        fetch_timeout: Duration,
        local_timeout: Duration,
    ) -> Self {
        Self {
            lock: Mutex::new(()),
            git_bin,
            fetch_timeout,
            local_timeout,
            commit_identity: None,
            object_format: ObjectFormat::Sha1,
            push_url: None,
            transport_credentials: None,
        }
    }

    /// Base git command for every daemon invocation that does not check out
    /// files: the shared hardened constructor with `GIT_ATTR_SOURCE` set to
    /// the repository's empty tree.
    fn git_base(&self) -> Command {
        Command::from(git_non_checkout_command(&self.git_bin, self.object_format))
    }

    /// Run one transport child (fetch or ls-remote with `Read`, push with
    /// `Push`) under the fetch timeout. With transport credentials, the
    /// source is asked for a token right before the spawn and the token
    /// reaches this child only as `GIT_CONFIG_*` environment; a source
    /// failure fails the operation without spawning git.
    async fn run_transport(
        &self,
        mut cmd: Command,
        op: GithubOperation,
        label: &str,
    ) -> Result<std::process::Output, String> {
        if let Some(credentials) = self.transport_credentials.clone() {
            // A source may run a bounded external command: keep it off the
            // async workers.
            let env = tokio::task::spawn_blocking(move || credentials.git_env(op))
                .await
                .map_err(|error| format!("{label}: credential join: {error}"))?
                .map_err(|error| format!("{label}: {error}"))?;
            cmd.envs(env);
        }
        run_git(cmd, self.fetch_timeout, label).await
    }

    /// Non-checkout git command in `repo_dir`.
    fn git_cmd(&self, repo_dir: &Path) -> Command {
        let mut cmd = self.git_base();
        cmd.arg("-C").arg(repo_dir);
        cmd
    }

    /// Git command that checks out files (`worktree add`, a merge that
    /// updates a worktree). No `GIT_ATTR_SOURCE`: the checkout must honor the
    /// tree's own attributes (`eol`, `text`).
    fn git_checkout_cmd(&self, repo_dir: &Path) -> Command {
        let mut cmd = Command::from(git_command(&self.git_bin));
        cmd.arg("-C").arg(repo_dir);
        cmd
    }

    /// Git command for a merge that updates a worktree and may create a
    /// commit, so a checkout command. The configured identity is passed
    /// through the author/committer environment, which takes precedence over
    /// both ambient config and inherited daemon env.
    fn git_commit_cmd(&self, repo_dir: &Path) -> Command {
        let mut cmd = self.git_checkout_cmd(repo_dir);
        if let Some(identity) = &self.commit_identity {
            cmd.env("GIT_AUTHOR_NAME", &identity.name)
                .env("GIT_AUTHOR_EMAIL", &identity.email)
                .env("GIT_COMMITTER_NAME", &identity.name)
                .env("GIT_COMMITTER_EMAIL", &identity.email);
        }
        cmd
    }

    fn publication_ref(task_id: i64) -> String {
        format!("refs/quorum-publication/task-{task_id}")
    }

    /// Pin the immutable source commit named by a durable publication intent.
    ///
    /// Publication failures tear down run-local worktrees and branches. This
    /// daemon-owned ref keeps the exact object reachable across that cleanup,
    /// including when a remediation retry receives a different local branch.
    pub async fn pin_publication_source(
        &self,
        repo_dir: &Path,
        task_id: i64,
        source_sha: &str,
    ) -> Result<(), String> {
        let _guard = self.lock.lock().await;
        let publication_ref = Self::publication_ref(task_id);

        let mut resolve = self.git_cmd(repo_dir);
        resolve.args(["rev-parse", "--verify", &format!("{source_sha}^{{commit}}")]);
        let resolved = run_git(
            resolve,
            self.local_timeout,
            "git rev-parse publication source",
        )
        .await?;
        let resolved_sha = String::from_utf8_lossy(&resolved.stdout).trim().to_string();
        if !resolved.status.success() || resolved_sha != source_sha {
            return Err(format!(
                "publication source {source_sha} is not an exact local commit"
            ));
        }

        let mut update = self.git_cmd(repo_dir);
        update.args(["update-ref", &publication_ref, source_sha]);
        let updated = run_git(
            update,
            self.local_timeout,
            "git update-ref publication source",
        )
        .await?;
        if !updated.status.success() {
            return Err(format!(
                "cannot pin publication source {source_sha}: {}",
                String::from_utf8_lossy(&updated.stderr)
            ));
        }
        Ok(())
    }

    /// Retire a publication pin only when it still names the completed source.
    /// A mismatched ref is left intact and logged by the best-effort caller.
    pub async fn retire_publication_source(
        &self,
        repo_dir: &Path,
        task_id: i64,
        source_sha: &str,
    ) -> Result<(), String> {
        let _guard = self.lock.lock().await;
        let publication_ref = Self::publication_ref(task_id);
        let mut delete = self.git_cmd(repo_dir);
        delete.args(["update-ref", "-d", &publication_ref, source_sha]);
        let deleted = run_git(
            delete,
            self.local_timeout,
            "git update-ref retire publication source",
        )
        .await?;
        if !deleted.status.success() {
            return Err(format!(
                "cannot retire publication source {source_sha}: {}",
                String::from_utf8_lossy(&deleted.stderr)
            ));
        }
        Ok(())
    }

    /// Make one bounded batch of task-scoped reachability pins match durable
    /// publication intents.
    ///
    /// The caller supplies a cursor-bounded database batch. Missing/mismatched
    /// pins are restored to the intent SHA, while pins without a retained
    /// intent are deleted with an exact-old-SHA guard. Passing exact ref
    /// patterns keeps Git output bounded by the batch size.
    pub async fn reconcile_publication_sources(
        &self,
        repo_dir: &Path,
        expected: &HashMap<i64, Option<String>>,
    ) -> Result<PublicationRefReconcileResult, String> {
        if expected.is_empty() {
            return Ok(PublicationRefReconcileResult::default());
        }
        let _guard = self.lock.lock().await;
        let mut list = self.git_cmd(repo_dir);
        list.args(["for-each-ref", "--format=%(refname) %(objectname)"]);
        for &task_id in expected.keys() {
            list.arg(Self::publication_ref(task_id));
        }
        let listed = run_git(list, self.local_timeout, "git list publication sources").await?;
        if !listed.status.success() {
            return Err(format!(
                "cannot list publication sources: {}",
                String::from_utf8_lossy(&listed.stderr)
            ));
        }

        let mut actual = HashMap::new();
        for line in String::from_utf8_lossy(&listed.stdout).lines() {
            let Some((refname, sha)) = line.split_once(' ') else {
                return Err(format!("malformed publication ref listing: {line}"));
            };
            let task_id = refname
                .strip_prefix("refs/quorum-publication/task-")
                .and_then(|id| id.parse::<i64>().ok())
                .filter(|id| *id > 0)
                .ok_or_else(|| format!("unexpected publication ref in bounded listing: {line}"))?;
            actual.insert(task_id, sha.to_string());
        }

        let mut result = PublicationRefReconcileResult::default();
        for (&task_id, expected_sha) in expected {
            let refname = Self::publication_ref(task_id);
            let current = actual.remove(&task_id);
            let Some(expected_sha) = expected_sha else {
                if let Some(actual_sha) = current {
                    let mut delete = self.git_cmd(repo_dir);
                    delete.args(["update-ref", "-d", &refname, &actual_sha]);
                    let deleted = run_git(
                        delete,
                        self.local_timeout,
                        "git retire orphan publication source",
                    )
                    .await?;
                    if !deleted.status.success() {
                        return Err(format!(
                            "cannot retire orphan publication source {refname}: {}",
                            String::from_utf8_lossy(&deleted.stderr)
                        ));
                    }
                    result.retired += 1;
                }
                continue;
            };
            match current {
                Some(actual_sha) if actual_sha == *expected_sha => {
                    result.kept += 1;
                }
                current => {
                    let mut resolve = self.git_cmd(repo_dir);
                    resolve.args([
                        "rev-parse",
                        "--verify",
                        &format!("{expected_sha}^{{commit}}"),
                    ]);
                    let resolved = run_git(
                        resolve,
                        self.local_timeout,
                        "git resolve publication intent source",
                    )
                    .await?;
                    if !resolved.status.success()
                        || String::from_utf8_lossy(&resolved.stdout).trim() != expected_sha
                    {
                        return Err(format!(
                            "publication intent for task #{task_id} names unavailable commit {expected_sha}"
                        ));
                    }

                    let old_sha = current
                        .as_deref()
                        .unwrap_or("0000000000000000000000000000000000000000");
                    let mut update = self.git_cmd(repo_dir);
                    update.args(["update-ref", &refname, expected_sha, old_sha]);
                    let updated =
                        run_git(update, self.local_timeout, "git restore publication source")
                            .await?;
                    if !updated.status.success() {
                        return Err(format!(
                            "cannot restore publication source for task #{task_id}: {}",
                            String::from_utf8_lossy(&updated.stderr)
                        ));
                    }
                    result.restored += 1;
                }
            }
        }
        Ok(result)
    }

    /// The startup push URL, re-checked against the configuration a command
    /// in `worktree_dir` reads: `ls-remote --get-url` must print it unchanged
    /// and no `url.*.insteadOf`/`pushInsteadOf` prefix or `remote.<url>.*`
    /// section may apply ([`quorum_core::git::TransportGit::verify_remote_url`]).
    /// Run before the first transport command of a push path and again right
    /// before the push. A missing URL or a rewrite is an error, which parks
    /// the publication.
    async fn verified_push_url(&self, worktree_dir: &Path) -> Result<String, String> {
        let url = self
            .push_url
            .clone()
            .ok_or("daemon push URL is not configured; refusing to push")?;
        let git_bin = self.git_bin.clone();
        let git_dir = worktree_dir.join(".git");
        let format = self.object_format;
        let checked = url.clone();
        tokio::task::spawn_blocking(move || -> quorum_core::error::Result<()> {
            let empty = quorum_core::git::process_empty_dir()?;
            quorum_core::git::HardenedGit::startup(
                git_bin,
                empty.state_dir(),
                quorum_core::git::WorkspaceMode::LinkedWorktree,
            )?
            .transport(
                git_dir,
                format,
                &checked,
                quorum_core::git::TransportConfig::Inherit,
            )?;
            Ok(())
        })
        .await
        .map_err(|error| format!("daemon push URL check join failed: {error}"))?
        .map_err(|error| format!("daemon push URL refused: {error}"))?;
        Ok(url)
    }

    /// Build a daemon-only push command to the startup push URL (never the
    /// worktree's `origin`), re-verifying that URL first. Managed agents'
    /// ordinary pushes hit the worktree's poisoned `pushurl`; this explicit
    /// protocol push does not. This is not credential isolation: D4 must
    /// enforce that separately. Caller MUST hold `self.lock`.
    async fn daemon_push_cmd(
        &self,
        worktree_dir: &Path,
        refspec: &str,
        lease: &str,
    ) -> Result<Command, String> {
        let push_url = self.verified_push_url(worktree_dir).await?;
        // `git_command` already points `core.hooksPath` at nothing;
        // `--no-verify` states the contract on the push itself: a daemon push
        // never runs a repository `pre-push` hook.
        let mut push = self.git_base();
        push.arg("-C")
            .arg(worktree_dir)
            .args(["push", "--no-verify", &push_url, lease, refspec]);
        Ok(push)
    }

    /// Check if a local branch exists. Caller MUST hold `self.lock`.
    ///
    /// `Ok(false)` means git positively reported the ref missing (`show-ref --verify` exit 1).
    /// Spawn failures, timeouts, and any other git failure are errors: reporting them as
    /// "missing" sent callers down a wrong path with a misleading downstream error.
    async fn branch_exists_unlocked(&self, repo_dir: &Path, branch: &str) -> Result<bool, String> {
        let mut cmd = self.git_cmd(repo_dir);
        cmd.args([
            "show-ref",
            "--verify",
            "--quiet",
            &format!("refs/heads/{branch}"),
        ]);
        let out = run_git(cmd, self.local_timeout, "git show-ref --verify").await?;
        match out.status.code() {
            Some(0) => Ok(true),
            Some(1) => Ok(false),
            _ => Err(format!(
                "git show-ref --verify refs/heads/{branch} failed ({}): {}",
                out.status,
                git_diagnostic(&out.stderr)
            )),
        }
    }

    /// Find the worktree path that has `branch` checked out, if any.
    /// Returns `Ok(None)` only when the branch is positively free; any git error is
    /// propagated. Caller MUST hold `self.lock`.
    async fn find_worktree_for_branch_unlocked(
        &self,
        repo_dir: &Path,
        branch: &str,
    ) -> Result<Option<String>, String> {
        let mut cmd = self.git_cmd(repo_dir);
        cmd.args(["worktree", "list", "--porcelain"]);
        let out = run_git(cmd, self.local_timeout, "git worktree list").await?;
        if !out.status.success() {
            return Err(format!(
                "git worktree list failed ({}): {}",
                out.status,
                git_diagnostic(&out.stderr)
            ));
        }
        let stdout = String::from_utf8_lossy(&out.stdout);
        let target_ref = format!("branch refs/heads/{branch}");
        let mut current_wt: Option<String> = None;
        for line in stdout.lines() {
            if let Some(path) = line.strip_prefix("worktree ") {
                current_wt = Some(path.to_string());
            } else if line == target_ref {
                return Ok(current_wt);
            } else if line.is_empty() {
                current_wt = None;
            }
        }
        Ok(None)
    }

    pub async fn provision(
        &self,
        repo_dir: &Path,
        branch: &str,
        worktree_dir: &Path,
        base_ref: &str,
    ) -> Result<PathBuf, String> {
        let _guard = self.lock.lock().await;

        let wt_path = worktree_dir.to_path_buf();

        if self.branch_exists_unlocked(repo_dir, branch).await? {
            if let Some(existing_wt) = self
                .find_worktree_for_branch_unlocked(repo_dir, branch)
                .await?
            {
                return Err(format!(
                    "branch collision: '{branch}' already checked out in worktree '{existing_wt}'"
                ));
            }
            // Reuse existing branch — preserves commits from a prior incarnation
            let mut cmd = self.git_checkout_cmd(repo_dir);
            cmd.args(["worktree", "add"]);
            cmd.arg(&wt_path).arg(branch);
            let add = run_git(cmd, self.local_timeout, "git worktree add (reuse branch)").await?;
            if !add.status.success() {
                return Err(format!(
                    "git worktree add (reuse branch) failed: {}",
                    git_diagnostic(&add.stderr)
                ));
            }
        } else {
            let mut cmd = self.git_checkout_cmd(repo_dir);
            cmd.args(["worktree", "add", "-b", branch]);
            cmd.arg(&wt_path).arg(base_ref);
            let add = run_git(cmd, self.local_timeout, "git worktree add").await?;
            if !add.status.success() {
                return Err(format!(
                    "git worktree add failed: {}",
                    git_diagnostic(&add.stderr)
                ));
            }
        }

        Ok(wt_path)
    }

    pub async fn fetch_and_provision(
        &self,
        repo_dir: &Path,
        branch: &str,
        worktree_dir: &Path,
        remote_branch: &str,
    ) -> Result<PathBuf, String> {
        let _guard = self.lock.lock().await;

        let mut fetch_cmd = self.git_cmd(repo_dir);
        fetch_cmd.args(["fetch", "origin", remote_branch]);
        let fetch = self
            .run_transport(fetch_cmd, GithubOperation::Read, "git fetch")
            .await?;

        if !fetch.status.success() {
            return Err(format!(
                "git fetch origin {remote_branch} failed: {}",
                git_diagnostic(&fetch.stderr)
            ));
        }

        let base_ref = format!("origin/{remote_branch}");
        let wt_path = worktree_dir.to_path_buf();

        if self.branch_exists_unlocked(repo_dir, branch).await? {
            if let Some(existing_wt) = self
                .find_worktree_for_branch_unlocked(repo_dir, branch)
                .await?
            {
                return Err(format!(
                    "branch collision: '{branch}' already checked out in worktree '{existing_wt}'"
                ));
            }
            // Delete stale review branch so it can be recreated at the remote head
            let mut del_cmd = self.git_cmd(repo_dir);
            del_cmd.args(["branch", "-D", branch]);
            let _ = run_git(del_cmd, self.local_timeout, "git branch -D (stale)").await;
        }

        let mut add_cmd = self.git_checkout_cmd(repo_dir);
        add_cmd.args(["worktree", "add", "-b", branch]);
        add_cmd.arg(&wt_path).arg(&base_ref);
        let add = run_git(add_cmd, self.local_timeout, "git worktree add").await?;

        if !add.status.success() {
            return Err(format!(
                "git worktree add failed: {}",
                git_diagnostic(&add.stderr)
            ));
        }

        Ok(wt_path)
    }

    /// Refresh `origin/<base_branch>` and prove every dependency merge commit
    /// is reachable from the fetched tip. This deliberately runs before a
    /// caller allocates a branch or worktree; a stale remote ref is a normal
    /// deferral, never a permissible base for dependent work.
    pub async fn fetch_base_and_verify_dependency_commits(
        &self,
        repo_dir: &Path,
        base_branch: &str,
        merge_commits: &[String],
    ) -> Result<DependencyBaseVerification, String> {
        let _guard = self.lock.lock().await;
        let remote_ref = format!("refs/heads/{base_branch}");
        let tracking_ref = format!("refs/remotes/origin/{base_branch}");
        let refspec = format!("+{remote_ref}:{tracking_ref}");

        let mut fetch = self.git_cmd(repo_dir);
        fetch.args(["fetch", "origin", &refspec]);
        let fetched = self
            .run_transport(fetch, GithubOperation::Read, "git fetch dependency base")
            .await?;
        if !fetched.status.success() {
            return Err(format!(
                "git fetch origin {remote_ref} failed: {}",
                git_diagnostic(&fetched.stderr)
            ));
        }

        let base_ref = format!("origin/{base_branch}");
        let mut resolve = self.git_cmd(repo_dir);
        resolve.args(["rev-parse", "--verify", &base_ref]);
        let resolved = run_git(
            resolve,
            self.local_timeout,
            "git resolve dependency base provenance",
        )
        .await?;
        if !resolved.status.success() {
            return Err(format!("cannot resolve dependency base {base_ref}"));
        }
        let base_sha = git_diagnostic(&resolved.stdout).to_ascii_lowercase();
        if base_sha.is_empty() {
            return Err(format!(
                "dependency base {base_ref} resolved to an empty SHA"
            ));
        }

        for merge_commit_sha in merge_commits {
            let mut ancestry = self.git_cmd(repo_dir);
            ancestry.args(["merge-base", "--is-ancestor", merge_commit_sha, &base_sha]);
            let ancestry = run_git(
                ancestry,
                self.local_timeout,
                "git verify dependency merge ancestry",
            )
            .await?;
            if ancestry.status.success() {
                continue;
            }
            // A fetch of only the stale base ref normally does not transfer
            // the just-merged dependency object at all. `merge-base` reports
            // that ordinary propagation state as exit 128 (rather than 1),
            // so both outcomes must use the bounded defer path. A durable
            // SHA which never arrives is parked loudly by that path.
            if matches!(ancestry.status.code(), Some(1) | Some(128)) {
                return Ok(DependencyBaseVerification::Missing {
                    merge_commit_sha: merge_commit_sha.clone(),
                });
            }
            return Err(format!(
                "cannot verify dependency merge commit {merge_commit_sha} against {base_sha}: {}",
                git_diagnostic(&ancestry.stderr)
            ));
        }

        Ok(DependencyBaseVerification::Verified { base_sha })
    }

    /// Recover a GitHub-style merge commit from the fetched target branch when
    /// GitHub reports a PR as merged before its `mergeCommit` metadata has
    /// propagated. This is deliberately a bounded, read-only lookup from the
    /// caller's perspective: it refreshes only the tracking ref and never
    /// allocates a branch or worktree.
    pub async fn find_merged_pr_commit(
        &self,
        repo_dir: &Path,
        base_branch: &str,
        pr_number: i64,
    ) -> Result<Option<String>, String> {
        if pr_number <= 0 {
            return Err("PR number must be positive".into());
        }
        let _guard = self.lock.lock().await;
        let remote_ref = format!("refs/heads/{base_branch}");
        let tracking_ref = format!("refs/remotes/origin/{base_branch}");
        let refspec = format!("+{remote_ref}:{tracking_ref}");
        let mut fetch = self.git_cmd(repo_dir);
        fetch.args(["fetch", "origin", &refspec]);
        let fetched = self
            .run_transport(
                fetch,
                GithubOperation::Read,
                "git fetch dependency merge lookup",
            )
            .await?;
        if !fetched.status.success() {
            return Err(format!(
                "git fetch origin {remote_ref} failed: {}",
                git_diagnostic(&fetched.stderr)
            ));
        }

        let base_ref = format!("origin/{base_branch}");
        // The GitHub-created merge subject carries the PR number as a complete
        // token. Do not use a substring such as `#79`: it could select #799
        // and incorrectly attest an unrelated dependency merge.
        let marker = format!("^Merge pull request #{pr_number} from ");
        let mut log = self.git_cmd(repo_dir);
        log.args([
            "log",
            "--merges",
            "--format=%H",
            "--max-count=1",
            "--extended-regexp",
            "--grep",
            &marker,
            &base_ref,
        ]);
        let output = run_git(log, self.local_timeout, "git find dependency PR merge").await?;
        if !output.status.success() {
            return Err(format!(
                "git log merge lookup failed: {}",
                git_diagnostic(&output.stderr)
            ));
        }
        let sha = git_diagnostic(&output.stdout);
        Ok((!sha.is_empty()).then_some(sha))
    }

    /// Resolve `branch` (preferring the local ref, then `origin/<branch>`)
    /// and verify every `merge_commits` entry is an ancestor of that head.
    /// Base staleness is a merge-time concern, so at resume the correct test
    /// is whether the branch itself already contains the dependency merges,
    /// not whether its recorded provenance equals the current base tip.
    pub async fn verify_branch_contains_commits(
        &self,
        repo_dir: &Path,
        branch: &str,
        merge_commits: &[String],
    ) -> Result<BranchAncestryVerification, String> {
        let _guard = self.lock.lock().await;
        let head_sha = match self
            .resolve_ref_unlocked(repo_dir, &format!("refs/heads/{branch}"))
            .await?
        {
            Some(sha) => sha,
            None => match self
                .resolve_ref_unlocked(repo_dir, &format!("refs/remotes/origin/{branch}"))
                .await?
            {
                Some(sha) => sha,
                None => return Ok(BranchAncestryVerification::NotFound),
            },
        };
        for merge_commit_sha in merge_commits {
            let mut cmd = self.git_cmd(repo_dir);
            cmd.args(["merge-base", "--is-ancestor", merge_commit_sha, &head_sha]);
            let out = run_git(
                cmd,
                self.local_timeout,
                "git verify branch dependency ancestry",
            )
            .await?;
            if out.status.success() {
                continue;
            }
            // Exit 1 = not an ancestor; 128 = object not in this repo (the
            // dependency merge SHA was never fetched into the daemon clone).
            // Either way the branch does not durably contain the dependency;
            // the caller parks with the named commit rather than reusing it.
            if matches!(out.status.code(), Some(1) | Some(128)) {
                return Ok(BranchAncestryVerification::Missing {
                    merge_commit_sha: merge_commit_sha.clone(),
                });
            }
            return Err(format!(
                "cannot verify dependency merge commit {merge_commit_sha} against {branch}@{head_sha}: {}",
                git_diagnostic(&out.stderr)
            ));
        }
        Ok(BranchAncestryVerification::Verified)
    }

    async fn resolve_ref_unlocked(
        &self,
        repo_dir: &Path,
        reference: &str,
    ) -> Result<Option<String>, String> {
        let mut cmd = self.git_cmd(repo_dir);
        cmd.args(["rev-parse", "--verify", reference]);
        let out = run_git(cmd, self.local_timeout, "git rev-parse branch resolve").await?;
        if !out.status.success() {
            return Ok(None);
        }
        let sha = String::from_utf8_lossy(&out.stdout)
            .trim()
            .to_ascii_lowercase();
        if sha.is_empty() {
            Ok(None)
        } else {
            Ok(Some(sha))
        }
    }

    /// Refresh and merge the configured base into an exact continuation PR
    /// checkout. A content conflict is a prepared worker state, not a setup
    /// failure: Git leaves `MERGE_HEAD` plus the index/worktree conflicts for
    /// the worker to resolve. Every other non-zero merge result fails loud.
    pub async fn integrate_continuation_base(
        &self,
        worktree_dir: &Path,
        base_branch: &str,
    ) -> Result<ContinuationBaseMerge, String> {
        let _guard = self.lock.lock().await;
        let remote_ref = format!("refs/heads/{base_branch}");
        let tracking_ref = format!("refs/remotes/origin/{base_branch}");
        let refspec = format!("+{remote_ref}:{tracking_ref}");

        let mut fetch = self.git_cmd(worktree_dir);
        fetch.args(["fetch", "origin", &refspec]);
        let fetched = self
            .run_transport(fetch, GithubOperation::Read, "git fetch continuation base")
            .await?;
        if !fetched.status.success() {
            return Err(format!(
                "git fetch origin {remote_ref} failed: {}",
                git_diagnostic(&fetched.stderr)
            ));
        }

        let base_ref = format!("origin/{base_branch}");
        let mut merge = self.git_commit_cmd(worktree_dir);
        // Repository policy may set merge.ff=only. Explicit --ff restores
        // normal merge behavior for this daemon-owned integration: Git may
        // fast-forward when possible, but divergent clean histories still
        // produce the ancestry-preserving merge commit required here.
        merge.args(["merge", "--ff", "--no-edit", &base_ref]);
        let merged = run_git(merge, self.local_timeout, "git merge continuation base").await?;
        if merged.status.success() {
            return Ok(ContinuationBaseMerge::Clean);
        }

        if self.is_merge_conflict_unlocked(worktree_dir).await? {
            Ok(ContinuationBaseMerge::Conflicted)
        } else {
            Err(format!(
                "git merge {base_ref} failed without leaving a resolvable merge: {}",
                git_diagnostic(&merged.stderr)
            ))
        }
    }

    /// Fetch both configured sync branches and return their exact remote
    /// commit IDs. This is the sole pinning read; callers persist the result
    /// only after this method releases the worktree lock.
    pub async fn fetch_sync_tips(
        &self,
        repo_dir: &Path,
        source_branch: &str,
        target_branch: &str,
    ) -> Result<(String, String), String> {
        let _guard = self.lock.lock().await;
        let source_ref = format!("+refs/heads/{source_branch}:refs/remotes/origin/{source_branch}");
        let target_ref = format!("+refs/heads/{target_branch}:refs/remotes/origin/{target_branch}");
        let mut fetch = self.git_cmd(repo_dir);
        fetch.args(["fetch", "origin", &source_ref, &target_ref]);
        let fetched = self
            .run_transport(fetch, GithubOperation::Read, "git fetch branch sync refs")
            .await?;
        if !fetched.status.success() {
            return Err(format!(
                "git fetch origin {source_branch} {target_branch} failed: {}",
                git_diagnostic(&fetched.stderr)
            ));
        }

        let source_sha = self
            .resolve_sync_tip_unlocked(repo_dir, source_branch, source_branch, target_branch)
            .await?;
        let target_sha = self
            .resolve_sync_tip_unlocked(repo_dir, target_branch, source_branch, target_branch)
            .await?;
        Ok((source_sha, target_sha))
    }

    async fn resolve_sync_tip_unlocked(
        &self,
        repo_dir: &Path,
        branch: &str,
        source_branch: &str,
        target_branch: &str,
    ) -> Result<String, String> {
        let mut resolve = self.git_cmd(repo_dir);
        let reference = format!("refs/remotes/origin/{branch}^{{commit}}");
        resolve.args(["rev-parse", "--verify", &reference]);
        let out = run_git(resolve, self.local_timeout, "git rev-parse branch sync tip").await?;
        let sha = git_diagnostic(&out.stdout);
        if !out.status.success() || sha.is_empty() {
            return Err(format!(
                "git fetch origin {source_branch} {target_branch} did not resolve origin/{branch}: {}",
                git_diagnostic(&out.stderr)
            ));
        }
        Ok(sha)
    }

    /// Check the pinned no-op condition without updating remote refs or
    /// allocating a branch. Exit 1 from merge-base is the expected divergent
    /// outcome; every other non-zero result is a loud Git failure.
    pub async fn source_is_ancestor_of_target(
        &self,
        repo_dir: &Path,
        source_sha: &str,
        target_sha: &str,
    ) -> Result<bool, String> {
        let _guard = self.lock.lock().await;
        let mut ancestry = self.git_cmd(repo_dir);
        ancestry.args(["merge-base", "--is-ancestor", source_sha, target_sha]);
        let out = run_git(
            ancestry,
            self.local_timeout,
            "git merge-base branch sync no-op",
        )
        .await?;
        if out.status.success() {
            Ok(true)
        } else if out.status.code() == Some(1) {
            Ok(false)
        } else {
            Err(format!(
                "git merge-base --is-ancestor {source_sha} {target_sha} failed: {}",
                git_diagnostic(&out.stderr)
            ))
        }
    }

    /// Refresh the post-merge target branch before branch-sync completion
    /// reads GitHub's merge-commit identity.
    pub async fn fetch_branch_sync_target(
        &self,
        repo_dir: &Path,
        target_branch: &str,
    ) -> Result<(), String> {
        let _guard = self.lock.lock().await;
        let mut fetch = self.git_cmd(repo_dir);
        fetch.args(["fetch", "origin", target_branch]);
        let fetched = self
            .run_transport(fetch, GithubOperation::Read, "git fetch branch sync target")
            .await?;
        if !fetched.status.success() {
            return Err(format!(
                "git fetch origin {target_branch} failed: {}",
                git_diagnostic(&fetched.stderr)
            ));
        }
        Ok(())
    }

    /// Prove that an immutable GitHub merge commit contains both tips pinned
    /// by a branch synchronization. Callers fetch the target immediately
    /// before resolving the merge commit, so this check has the remote object
    /// graph needed for a loud verification failure rather than a guess.
    pub async fn verify_branch_sync_merge_ancestry(
        &self,
        repo_dir: &Path,
        merge_commit_sha: &str,
        source_sha: &str,
        target_sha: &str,
    ) -> Result<(), String> {
        let _guard = self.lock.lock().await;
        for (tip_name, tip_sha) in [("source", source_sha), ("target", target_sha)] {
            let mut ancestry = self.git_cmd(repo_dir);
            ancestry.args(["merge-base", "--is-ancestor", tip_sha, merge_commit_sha]);
            let result = run_git(
                ancestry,
                self.local_timeout,
                "git verify branch sync merge ancestry",
            )
            .await?;
            if result.status.success() {
                continue;
            }
            if matches!(result.status.code(), Some(1) | Some(128)) {
                return Err(format!(
                    "branch sync merge commit {merge_commit_sha} does not contain pinned {tip_name} tip {tip_sha}"
                ));
            }
            return Err(format!(
                "cannot verify pinned {tip_name} tip {tip_sha} against branch sync merge commit {merge_commit_sha}: {}",
                git_diagnostic(&result.stderr)
            ));
        }
        Ok(())
    }

    /// Reconstruct (or reopen) the daemon-owned sync worktree at a pinned
    /// target and merge the pinned source. The manager lock serializes branch
    /// creation, worktree attachment, and the merge so another daemon action
    /// cannot observe a half-created branch.
    pub async fn prepare_sync_merge(
        &self,
        repo_dir: &Path,
        worktree_dir: &Path,
        branch: &str,
        source_sha: &str,
        target_sha: &str,
    ) -> Result<SyncMerge, String> {
        let _guard = self.lock.lock().await;
        self.ensure_sync_worktree_unlocked(repo_dir, worktree_dir, branch, Some(target_sha))
            .await?;

        let mut merge = self.git_commit_cmd(worktree_dir);
        merge.args(["merge", "--no-ff", "--no-edit", source_sha]);
        let merged = run_git(merge, self.local_timeout, "git merge branch sync source").await?;
        if merged.status.success() {
            let mut head = self.git_cmd(worktree_dir);
            head.args(["rev-parse", "HEAD"]);
            let head = run_git(head, self.local_timeout, "git rev-parse branch sync merge").await?;
            let merge_sha = git_diagnostic(&head.stdout);
            if !head.status.success() || merge_sha.is_empty() {
                return Err(format!(
                    "git rev-parse HEAD after branch sync merge failed: {}",
                    git_diagnostic(&head.stderr)
                ));
            }
            return Ok(SyncMerge::Clean { merge_sha });
        }

        if self.is_merge_conflict_unlocked(worktree_dir).await? {
            Ok(SyncMerge::Conflicted)
        } else {
            Err(format!(
                "git merge {source_sha} failed without leaving a resolvable merge: {}",
                git_diagnostic(&merged.stderr)
            ))
        }
    }

    /// Reopen a previously prepared local branch without ever recreating it.
    /// A missing branch is stale durable state and must be failed by the
    /// caller instead of being silently cut from another ref.
    pub async fn open_existing_sync_worktree(
        &self,
        repo_dir: &Path,
        worktree_dir: &Path,
        branch: &str,
    ) -> Result<(), String> {
        let _guard = self.lock.lock().await;
        self.ensure_sync_worktree_unlocked(repo_dir, worktree_dir, branch, None)
            .await
    }

    /// Provision a branch-sync conflict judgment worker onto the kept sync
    /// worktree. Unlike [`Self::provision`], this never cuts the branch from
    /// a base ref and never re-attaches a missing worktree: a fresh checkout
    /// of the branch would silently drop `MERGE_HEAD` and the unmerged index
    /// the worker must resolve, so anything but the exact kept registration
    /// fails loud.
    pub async fn adopt_sync_worktree(
        &self,
        repo_dir: &Path,
        worktree_dir: &Path,
        branch: &str,
    ) -> Result<PathBuf, String> {
        let _guard = self.lock.lock().await;
        if !self.branch_exists_unlocked(repo_dir, branch).await? {
            return Err(format!("branch sync local branch {branch} is missing"));
        }
        let Some(existing) = self
            .find_worktree_for_branch_unlocked(repo_dir, branch)
            .await?
        else {
            return Err(format!(
                "branch sync worktree {} for {branch} is missing; refusing to recreate it without MERGE_HEAD",
                worktree_dir.display()
            ));
        };
        let expected = std::fs::canonicalize(worktree_dir).ok();
        let actual = std::fs::canonicalize(&existing).ok();
        if expected.is_none() || expected != actual {
            return Err(format!(
                "branch collision: '{branch}' already checked out in worktree '{existing}'"
            ));
        }
        Ok(worktree_dir.to_path_buf())
    }

    async fn ensure_sync_worktree_unlocked(
        &self,
        repo_dir: &Path,
        worktree_dir: &Path,
        branch: &str,
        create_at: Option<&str>,
    ) -> Result<(), String> {
        let branch_exists = self.branch_exists_unlocked(repo_dir, branch).await?;
        if !branch_exists && create_at.is_none() {
            return Err(format!("branch sync local branch {branch} is missing"));
        }
        if branch_exists {
            if let Some(existing) = self
                .find_worktree_for_branch_unlocked(repo_dir, branch)
                .await?
            {
                let expected = std::fs::canonicalize(worktree_dir).ok();
                let actual = std::fs::canonicalize(&existing).ok();
                if expected.is_some() && expected == actual {
                    return Ok(());
                }
                return Err(format!(
                    "branch collision: '{branch}' already checked out in worktree '{existing}'"
                ));
            }
            let mut add = self.git_checkout_cmd(repo_dir);
            add.args(["worktree", "add"]);
            add.arg(worktree_dir).arg(branch);
            let added = run_git(
                add,
                self.local_timeout,
                "git worktree add branch sync existing",
            )
            .await?;
            if !added.status.success() {
                return Err(format!(
                    "git worktree add branch sync existing failed: {}",
                    git_diagnostic(&added.stderr)
                ));
            }
            return Ok(());
        }

        let base = create_at.expect("create_at checked above");
        let mut add = self.git_checkout_cmd(repo_dir);
        add.args(["worktree", "add", "-b", branch]);
        add.arg(worktree_dir).arg(base);
        let added = run_git(add, self.local_timeout, "git worktree add branch sync").await?;
        if !added.status.success() {
            return Err(format!(
                "git worktree add branch sync failed: {}",
                git_diagnostic(&added.stderr)
            ));
        }
        Ok(())
    }

    /// Exact conflict witness shared with continuation-base integration and
    /// branch synchronization. Git must retain both MERGE_HEAD and at least
    /// one unmerged path; a generic merge error never masquerades as a human
    /// resolvable conflict.
    async fn is_merge_conflict_unlocked(&self, worktree_dir: &Path) -> Result<bool, String> {
        let mut merge_head = self.git_cmd(worktree_dir);
        merge_head.args(["rev-parse", "--verify", "MERGE_HEAD"]);
        let merge_head =
            run_git(merge_head, self.local_timeout, "git verify merge conflict").await?;
        let mut conflicts = self.git_cmd(worktree_dir);
        conflicts.args(["diff", "--name-only", "--diff-filter=U"]);
        let conflicts = run_git(conflicts, self.local_timeout, "git list merge conflicts").await?;
        Ok(merge_head.status.success()
            && conflicts.status.success()
            && !conflicts.stdout.is_empty())
    }

    /// Enumerate the still-unmerged paths inside a preserved sync-conflict
    /// worktree. Runs under the ordinary local git timeout so a hung or
    /// oversize git call fails fast rather than stalling a daemon tick, and
    /// treats a missing worktree as a caller-visible failure. Used by the
    /// branch-sync conflict judgment-task intake to build the task body.
    pub async fn sync_conflicted_files(&self, worktree_dir: &Path) -> Result<Vec<String>, String> {
        let _guard = self.lock.lock().await;
        if !worktree_dir.exists() {
            return Err(format!(
                "branch sync conflict worktree {} is missing",
                worktree_dir.display()
            ));
        }
        let mut cmd = self.git_cmd(worktree_dir);
        cmd.args(["diff", "--name-only", "--diff-filter=U"]);
        let output = run_git(cmd, self.local_timeout, "git list sync conflict files").await?;
        if !output.status.success() {
            return Err(format!(
                "git diff --diff-filter=U failed: {}",
                git_diagnostic(&output.stderr)
            ));
        }
        let text = String::from_utf8(output.stdout).map_err(|error| {
            format!("git diff --diff-filter=U produced non-UTF-8 output: {error}")
        })?;
        Ok(text
            .lines()
            .map(str::trim)
            .filter(|line| !line.is_empty())
            .map(str::to_string)
            .collect())
    }

    /// Fetch a PR head via `refs/pull/<pr>/head` and provision a worktree.
    /// Works for both same-repo and fork PRs (GitHub exposes this ref
    /// regardless of head repository).
    pub async fn fetch_pr_and_provision(
        &self,
        repo_dir: &Path,
        branch: &str,
        worktree_dir: &Path,
        pr: i64,
    ) -> Result<PathBuf, String> {
        let _guard = self.lock.lock().await;

        let refspec = format!("+refs/pull/{pr}/head:refs/quorum-pr/{pr}");
        let mut fetch_cmd = self.git_cmd(repo_dir);
        fetch_cmd.args(["fetch", "origin", &refspec]);
        let fetch = self
            .run_transport(fetch_cmd, GithubOperation::Read, "git fetch pr ref")
            .await?;
        if !fetch.status.success() {
            return Err(format!(
                "git fetch origin {refspec} failed: {}",
                git_diagnostic(&fetch.stderr)
            ));
        }

        let base_ref = format!("refs/quorum-pr/{pr}");
        let wt_path = worktree_dir.to_path_buf();

        if self.branch_exists_unlocked(repo_dir, branch).await? {
            if let Some(existing_wt) = self
                .find_worktree_for_branch_unlocked(repo_dir, branch)
                .await?
            {
                return Err(format!(
                    "branch collision: '{branch}' already checked out in worktree '{existing_wt}'"
                ));
            }
            let mut del_cmd = self.git_cmd(repo_dir);
            del_cmd.args(["branch", "-D", branch]);
            let _ = run_git(del_cmd, self.local_timeout, "git branch -D (stale)").await;
        }

        let mut add_cmd = self.git_checkout_cmd(repo_dir);
        add_cmd.args(["worktree", "add", "-b", branch]);
        add_cmd.arg(&wt_path).arg(&base_ref);
        let add = run_git(add_cmd, self.local_timeout, "git worktree add").await?;
        if !add.status.success() {
            return Err(format!(
                "git worktree add failed: {}",
                git_diagnostic(&add.stderr)
            ));
        }

        Ok(wt_path)
    }

    /// Write one git config setting inside `dir`. Caller MUST hold `self.lock`.
    async fn set_config(&self, dir: &Path, args: &[&str]) -> Result<(), String> {
        let mut cmd = self.git_base();
        cmd.arg("-C").arg(dir).arg("config").args(args);
        let out = run_git(cmd, self.local_timeout, "git config").await?;
        if !out.status.success() {
            return Err(format!(
                "git config {} failed: {}",
                args.join(" "),
                git_diagnostic(&out.stderr)
            ));
        }
        Ok(())
    }

    /// Enable per-worktree config, which is a prerequisite for every
    /// `git config --worktree` write below.
    ///
    /// NOTE: this mutates the SHARED repository config permanently
    /// (`extensions.worktreeConfig` lives in the common config, not a worktree
    /// one). Git then reads `core.bare` / `core.worktree` from the common
    /// config for every worktree, so refuse when `core.worktree` is present or
    /// `core.bare` is true rather than changing how the user's checkout
    /// resolves its work tree.
    /// Caller MUST hold `self.lock`.
    async fn enable_worktree_config(&self, worktree_dir: &Path) -> Result<(), String> {
        let mut worktree_cmd = self.git_base();
        worktree_cmd
            .arg("-C")
            .arg(worktree_dir)
            .args(["config", "--get", "core.worktree"]);
        let worktree = run_git(
            worktree_cmd,
            self.local_timeout,
            "git config --get core.worktree",
        )
        .await?;
        match worktree.status.code() {
            Some(0) => {
                let value = String::from_utf8_lossy(&worktree.stdout).trim().to_string();
                return Err(format!(
                    "refusing to enable extensions.worktreeConfig: core.worktree={value} is set \
                     in the shared repo config"
                ));
            }
            Some(1) => {}
            _ => {
                return Err(format!(
                    "git config --get core.worktree failed: {}",
                    git_diagnostic(&worktree.stderr)
                ));
            }
        }

        let mut bare_cmd = self.git_base();
        bare_cmd
            .arg("-C")
            .arg(worktree_dir)
            .args(["config", "--bool", "--get", "core.bare"]);
        let bare = run_git(
            bare_cmd,
            self.local_timeout,
            "git config --bool --get core.bare",
        )
        .await?;
        match bare.status.code() {
            Some(0) if String::from_utf8_lossy(&bare.stdout).trim() == "false" => {}
            Some(0) => {
                return Err(
                    "refusing to enable extensions.worktreeConfig: core.bare=true is set \
                     in the shared repo config"
                        .to_string(),
                );
            }
            Some(1) => {}
            _ => {
                return Err(format!(
                    "git config --bool --get core.bare failed: {}",
                    git_diagnostic(&bare.stderr)
                ));
            }
        }
        self.set_config(worktree_dir, &["extensions.worktreeConfig", "true"])
            .await
    }

    /// Make an unqualified push from `worktree_dir` fail. Reviewers read code
    /// and post GitHub comments; they never push. Worktree-scoped so the shared
    /// checkout and every other worktree keep their real push URL.
    ///
    /// Defense in depth, not an authority boundary: an agent that types a full
    /// remote URL, or uses `gh`, can still write. Also mutates the shared repo
    /// config via [`Self::enable_worktree_config`].
    pub async fn disable_push(&self, worktree_dir: &Path) -> Result<(), String> {
        let _guard = self.lock.lock().await;
        self.enable_worktree_config(worktree_dir).await?;
        self.set_config(
            worktree_dir,
            &[
                "--worktree",
                "remote.origin.pushurl",
                "push-disabled://daemon-owns-push",
            ],
        )
        .await?;
        Ok(())
    }

    /// Verify that a worktree HEAD matches an expected SHA. Does not take the
    /// serialization lock — this is a read-only check on the worktree dir.
    pub async fn verify_head_sha(
        &self,
        worktree_dir: &Path,
        expected_sha: &str,
    ) -> Result<(), String> {
        let mut cmd = self.git_base();
        cmd.arg("-C").arg(worktree_dir).args(["rev-parse", "HEAD"]);
        let out = run_git(cmd, self.local_timeout, "git rev-parse HEAD").await?;
        if !out.status.success() {
            return Err(format!(
                "git rev-parse HEAD failed in {}: {}",
                worktree_dir.display(),
                git_diagnostic(&out.stderr)
            ));
        }
        let actual = String::from_utf8_lossy(&out.stdout).trim().to_string();
        if actual != expected_sha {
            return Err(format!(
                "worktree HEAD SHA mismatch: expected {expected_sha}, got {actual}"
            ));
        }
        Ok(())
    }

    pub async fn head_sha(&self, worktree_dir: &Path) -> Result<String, String> {
        let mut cmd = self.git_cmd(worktree_dir);
        cmd.args(["rev-parse", "HEAD"]);
        let out = run_git(cmd, self.local_timeout, "git rev-parse HEAD").await?;
        if !out.status.success() {
            return Err(format!(
                "git rev-parse HEAD failed in {}: {}",
                worktree_dir.display(),
                git_diagnostic(&out.stderr)
            ));
        }
        let sha = String::from_utf8_lossy(&out.stdout).trim().to_string();
        if sha.is_empty() {
            return Err("git rev-parse HEAD returned an empty SHA".into());
        }
        Ok(sha)
    }

    /// Publish the worktree's exact current commit to an already-authoritative
    /// same-repository PR head, then prove the remote accepted that commit.
    ///
    /// The expected SHA comes from a live PR lookup. We fetch and compare it
    /// immediately before the push so a stale or retargeted PR head is never
    /// overwritten. A rejected push is followed by a best-effort refetch for
    /// diagnostics; callers must park rather than transition lifecycle.
    pub async fn push_to_pr_head(
        &self,
        worktree_dir: &Path,
        remote_branch: &str,
        expected_remote_sha: &str,
        source_sha: &str,
        // Formerly exported to the repository `pre-push` hook. Daemon pushes
        // run no hook, so it is unused; kept so call sites stay unchanged.
        _base_branch: &str,
    ) -> Result<String, String> {
        let _guard = self.lock.lock().await;
        let remote_ref = format!("refs/heads/{remote_branch}");
        let push_url = self.verified_push_url(worktree_dir).await?;

        let mut fetch = self.git_cmd(worktree_dir);
        fetch.args(["fetch", &push_url, &remote_ref]);
        let fetched = self
            .run_transport(fetch, GithubOperation::Read, "git fetch PR head")
            .await?;
        if !fetched.status.success() {
            return Err(format!(
                "git fetch {push_url} {remote_ref} failed: {}",
                String::from_utf8_lossy(&fetched.stderr)
            ));
        }

        let mut remote_sha = self.git_cmd(worktree_dir);
        remote_sha.args(["rev-parse", "FETCH_HEAD"]);
        let remote = run_git(remote_sha, self.local_timeout, "git rev-parse FETCH_HEAD").await?;
        if !remote.status.success() {
            return Err(format!(
                "git rev-parse FETCH_HEAD failed: {}",
                String::from_utf8_lossy(&remote.stderr)
            ));
        }
        let actual_remote_sha = String::from_utf8_lossy(&remote.stdout).trim().to_string();
        if actual_remote_sha != expected_remote_sha {
            return Err(format!(
                "PR head changed before daemon push: expected {expected_remote_sha}, got {actual_remote_sha}"
            ));
        }

        let mut resolve_source = self.git_cmd(worktree_dir);
        resolve_source.args(["rev-parse", "--verify", &format!("{source_sha}^{{commit}}")]);
        let source = run_git(
            resolve_source,
            self.local_timeout,
            "git rev-parse publication source",
        )
        .await?;
        if !source.status.success() {
            return Err(format!(
                "publication source {source_sha} is not a local commit: {}",
                String::from_utf8_lossy(&source.stderr)
            ));
        }
        let resolved_source = String::from_utf8_lossy(&source.stdout).trim().to_string();
        if resolved_source != source_sha {
            return Err(format!(
                "publication source did not resolve exactly: expected {source_sha}, got {resolved_source}"
            ));
        }

        // Existing PR publication is intentionally fast-forward-only.  The
        // lease above protects against a concurrently moved remote, but it
        // does not prove that a worker preserved the published lineage.  A
        // rebase can leave the remote unchanged while replacing its tip with
        // an unrelated commit, so reject that shape before invoking push.
        let mut ancestry = self.git_cmd(worktree_dir);
        ancestry.args([
            "merge-base",
            "--is-ancestor",
            expected_remote_sha,
            source_sha,
        ]);
        let ancestry = run_git(
            ancestry,
            self.local_timeout,
            "git validate PR publication ancestry",
        )
        .await?;
        if !ancestry.status.success() {
            return Err(format!(
                "publication source {source_sha} rewrites published PR head {expected_remote_sha}; preserve the PR head and merge the base branch instead of rebasing"
            ));
        }

        let refspec = format!("{source_sha}:{remote_ref}");
        let lease = format!("--force-with-lease={remote_ref}:{expected_remote_sha}");
        let push = self.daemon_push_cmd(worktree_dir, &refspec, &lease).await?;
        let pushed = self
            .run_transport(push, GithubOperation::Push, "git push PR head")
            .await?;
        if !pushed.status.success() {
            let mut refresh = self.git_cmd(worktree_dir);
            refresh.args(["fetch", &push_url, &remote_ref]);
            let _ = self
                .run_transport(
                    refresh,
                    GithubOperation::Read,
                    "git refetch rejected PR push",
                )
                .await;
            return Err(push_rejection(&remote_ref, false, &pushed.stderr));
        }

        let mut verify = self.git_cmd(worktree_dir);
        verify.args(["ls-remote", "--exit-code", &push_url, &remote_ref]);
        let verified = self
            .run_transport(verify, GithubOperation::Read, "git ls-remote PR head")
            .await?;
        if !verified.status.success() {
            return Err(format!(
                "cannot verify daemon push to {remote_ref}: {}",
                String::from_utf8_lossy(&verified.stderr)
            ));
        }
        let verified_stdout = String::from_utf8_lossy(&verified.stdout);
        let verified_sha = verified_stdout
            .split_whitespace()
            .next()
            .unwrap_or_default();
        if verified_sha != source_sha {
            return Err(format!(
                "daemon push verification mismatch for {remote_ref}: expected {source_sha}, got {verified_sha}"
            ));
        }
        Ok(source_sha.to_string())
    }

    /// Publish a new daemon-owned branch and verify its remote SHA. This is
    /// only for the first delivery, before a PR exists and therefore before a
    /// PR head can become authoritative. Existing remote branches are
    /// ambiguous and are rejected rather than overwritten.
    pub async fn push_new_branch(
        &self,
        worktree_dir: &Path,
        branch: &str,
        source_sha: &str,
    ) -> Result<String, String> {
        let _guard = self.lock.lock().await;
        let remote_ref = format!("refs/heads/{branch}");
        let mut resolve_source = self.git_cmd(worktree_dir);
        resolve_source.args(["rev-parse", "--verify", &format!("{source_sha}^{{commit}}")]);
        let source = run_git(
            resolve_source,
            self.local_timeout,
            "git rev-parse publication source",
        )
        .await?;
        if !source.status.success() {
            return Err(format!(
                "publication source {source_sha} is not a local commit: {}",
                String::from_utf8_lossy(&source.stderr)
            ));
        }
        let resolved_source = String::from_utf8_lossy(&source.stdout).trim().to_string();
        if resolved_source != source_sha {
            return Err(format!(
                "publication source did not resolve exactly: expected {source_sha}, got {resolved_source}"
            ));
        }

        let push_url = self.verified_push_url(worktree_dir).await?;
        let mut existing = self.git_cmd(worktree_dir);
        existing.args(["ls-remote", &push_url, &remote_ref]);
        let existing = self
            .run_transport(existing, GithubOperation::Read, "git ls-remote new branch")
            .await?;
        if !existing.status.success() {
            return Err(format!(
                "cannot inspect new branch {remote_ref}: {}",
                String::from_utf8_lossy(&existing.stderr)
            ));
        }
        if !existing.stdout.is_empty() {
            let existing_sha = String::from_utf8_lossy(&existing.stdout)
                .split_whitespace()
                .next()
                .unwrap_or_default()
                .to_string();
            if existing_sha == source_sha {
                return Ok(source_sha.to_string());
            }
            return Err(format!(
                "remote branch {remote_ref} already exists at {existing_sha}; refusing ambiguous push"
            ));
        }

        let refspec = format!("{source_sha}:{remote_ref}");
        let lease = format!("--force-with-lease={remote_ref}:");
        let push = self.daemon_push_cmd(worktree_dir, &refspec, &lease).await?;
        let pushed = self
            .run_transport(push, GithubOperation::Push, "git push new branch")
            .await?;
        if !pushed.status.success() {
            return Err(push_rejection(&remote_ref, true, &pushed.stderr));
        }
        let mut verify = self.git_cmd(worktree_dir);
        verify.args(["ls-remote", "--exit-code", &push_url, &remote_ref]);
        let verified = self
            .run_transport(verify, GithubOperation::Read, "git ls-remote new branch")
            .await?;
        let verified_stdout = String::from_utf8_lossy(&verified.stdout);
        let verified_sha = verified_stdout
            .split_whitespace()
            .next()
            .unwrap_or_default();
        if !verified.status.success() || verified_sha != source_sha {
            return Err(format!(
                "daemon push verification mismatch for new branch {remote_ref}: expected {source_sha}, got {verified_sha}"
            ));
        }
        Ok(source_sha.to_string())
    }

    #[cfg(test)]
    pub async fn gc_orphaned(
        &self,
        repo_dir: &Path,
        worktree_base: &Path,
        active_worktrees: &[&str],
    ) -> Vec<String> {
        self.gc_orphaned_detailed(
            repo_dir,
            worktree_base,
            active_worktrees,
            &[],
            |_, _| async { Ok(()) },
        )
        .await
        .removed
    }

    /// Startup GC of registered, inactive direct children of `worktree_base`.
    /// Each candidate's unpushed commits are pinned to a recover ref, then the
    /// directory is retired (moved under [`RETIRED_DIR`], never deleted and
    /// never `git add`ed) and `git worktree prune` drops its registration. A
    /// candidate whose preservation fails is kept and reported.
    /// `allocations` are the daemon's `(task_id, branch, worktree)` records,
    /// used to attribute a recover ref to a task; see [`daemon_attribution`].
    ///
    /// `record` durably records each candidate's created refs before it is
    /// retired; a recording failure keeps the worktree.
    pub async fn gc_orphaned_detailed<F, Fut>(
        &self,
        repo_dir: &Path,
        worktree_base: &Path,
        active_worktrees: &[&str],
        allocations: &[(i64, String, String)],
        mut record: F,
    ) -> WorktreeGc
    where
        F: FnMut(RecoverIdentity, Vec<RecoverRef>) -> Fut,
        Fut: std::future::Future<Output = Result<(), String>>,
    {
        let _guard = self.lock.lock().await;
        let mut gc = WorktreeGc::default();

        self.prune_stale_initializing_unlocked(repo_dir, worktree_base)
            .await;

        let registrations = match self.list_worktrees_unlocked(repo_dir).await {
            Ok(registrations) => registrations,
            Err(error) => {
                eprintln!("warn: {error}");
                return gc;
            }
        };

        let entries = match std::fs::read_dir(worktree_base) {
            Ok(e) => e,
            Err(_) => return gc,
        };

        for entry in entries.flatten() {
            let path = entry.path();
            let metadata = match std::fs::symlink_metadata(&path) {
                Ok(metadata) => metadata,
                Err(error) => {
                    eprintln!(
                        "warn: worktree GC cannot inspect {}: {error}",
                        path.display()
                    );
                    continue;
                }
            };
            if !metadata.file_type().is_dir() || entry.file_name() == RETIRED_DIR {
                continue;
            }
            let path_str = path.to_string_lossy().to_string();
            let canonical_path = match std::fs::canonicalize(&path) {
                Ok(path) => path,
                Err(error) => {
                    eprintln!(
                        "warn: worktree GC cannot canonicalize {}: {error}",
                        path.display()
                    );
                    continue;
                }
            };
            let Some(registration) = registrations.iter().find(|registration| {
                std::fs::canonicalize(&registration.path).ok().as_ref() == Some(&canonical_path)
            }) else {
                eprintln!(
                    "warn: worktree GC leaving unregistered directory {}",
                    path.display()
                );
                continue;
            };
            if active_worktrees.iter().any(|active| {
                *active == path_str
                    || std::fs::canonicalize(active).ok().as_ref() == Some(&canonical_path)
            }) {
                continue;
            }

            let dir_name = path
                .file_name()
                .map(|name| name.to_string_lossy().into_owned())
                .unwrap_or_default();
            let identity = RecoverIdentity {
                task_id: daemon_attribution(&path, registration.branch.as_deref(), allocations),
                agent: dir_name,
                reason: "startup_gc".into(),
                trusted: Vec::new(),
            };
            let preserved = match self
                .preserve_unlocked(repo_dir, Some(&path), None, &identity)
                .await
            {
                Ok(created) if created.is_empty() => Ok(created),
                Ok(created) => record(identity.clone(), created.clone())
                    .await
                    .map(|()| created)
                    .map_err(|error| format!("recording recover refs: {error}")),
                Err(error) => Err(error),
            };
            match preserved {
                Ok(created) => gc.preserved.extend(created),
                Err(error) => {
                    eprintln!(
                        "warn: worktree GC keeping {}: work preservation failed: {error}",
                        path.display()
                    );
                    gc.preserve_failures.push((path_str, error));
                    continue;
                }
            }

            match self.retire_worktree_unlocked(repo_dir, &path).await {
                Ok(_) => gc.removed.push(path_str),
                Err(error) => eprintln!("warn: worktree GC {error}"),
            }
        }
        gc
    }

    /// Unlock stale daemon registrations left by an interrupted worktree add,
    /// then prune their Git metadata. Caller must arrange any cadence.
    pub async fn prune_stale_initializing(&self, repo_dir: &Path, worktree_base: &Path) {
        let _guard = self.lock.lock().await;
        self.prune_stale_initializing_unlocked(repo_dir, worktree_base)
            .await;
    }

    /// Caller MUST hold `self.lock`.
    async fn list_worktrees_unlocked(
        &self,
        repo_dir: &Path,
    ) -> Result<Vec<WorktreeRegistration>, String> {
        let mut list = self.git_cmd(repo_dir);
        list.args(["worktree", "list", "--porcelain"]);
        let out = run_git(list, self.local_timeout, "git worktree list").await?;
        if !out.status.success() {
            return Err(format!(
                "git worktree list failed: {}",
                git_diagnostic(&out.stderr)
            ));
        }

        let stdout = std::str::from_utf8(&out.stdout)
            .map_err(|error| format!("git worktree list returned invalid UTF-8: {error}"))?;
        let mut registrations = Vec::new();
        let mut path = None;
        let mut locked_reason = None;
        let mut branch = None;
        for line in stdout.lines().chain(std::iter::once("")) {
            if let Some(value) = line.strip_prefix("worktree ") {
                path = Some(PathBuf::from(value));
                locked_reason = None;
                branch = None;
            } else if let Some(value) = line.strip_prefix("branch ") {
                branch = Some(value.to_string());
            } else if let Some(reason) = line.strip_prefix("locked ") {
                locked_reason = Some(reason.to_string());
            } else if line == "locked" {
                locked_reason = Some(String::new());
            } else if line.is_empty() {
                if let Some(path) = path.take() {
                    registrations.push(WorktreeRegistration {
                        path,
                        locked_reason: locked_reason.take(),
                        branch: branch.take(),
                    });
                }
            }
        }
        Ok(registrations)
    }

    /// Caller MUST hold `self.lock`.
    async fn prune_stale_initializing_unlocked(&self, repo_dir: &Path, worktree_base: &Path) {
        match self.list_worktrees_unlocked(repo_dir).await {
            Ok(registrations) => {
                for registration in registrations {
                    if registration.locked_reason.as_deref() != Some("initializing")
                        || !is_direct_child_of(worktree_base, &registration.path)
                    {
                        continue;
                    }
                    match std::fs::symlink_metadata(&registration.path) {
                        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                            let mut unlock = self.git_cmd(repo_dir);
                            unlock.args(["worktree", "unlock"]);
                            unlock.arg(&registration.path);
                            match run_git(
                                unlock,
                                self.local_timeout,
                                "git worktree unlock stale initialization",
                            )
                            .await
                            {
                                Ok(out) if out.status.success() => {}
                                Ok(out) => eprintln!(
                                    "warn: git worktree unlock {} failed: {}",
                                    registration.path.display(),
                                    git_diagnostic(&out.stderr)
                                ),
                                Err(error) => eprintln!("warn: {error}"),
                            }
                        }
                        Ok(_) => {}
                        Err(error) => eprintln!(
                            "warn: cannot inspect locked worktree {}: {error}",
                            registration.path.display()
                        ),
                    }
                }
            }
            Err(error) => eprintln!("warn: {error}"),
        }

        let mut prune = self.git_cmd(repo_dir);
        prune.args(["worktree", "prune"]);
        match run_git(prune, self.local_timeout, "git worktree prune").await {
            Ok(out) if out.status.success() => {}
            Ok(out) => eprintln!(
                "warn: git worktree prune failed: {}",
                git_diagnostic(&out.stderr)
            ),
            Err(error) => eprintln!("warn: {error}"),
        }
    }

    /// Remove a stale directory occupying a worktree path that git does not
    /// register (e.g. a teardown whose `git worktree remove` failed midway),
    /// so provisioning can reuse the deterministic path. Returns `Ok(false)`
    /// when nothing is at the path.
    ///
    /// Refuses (destroying nothing) unless the path is a real directory that
    /// is a direct child of `worktree_base`, is not a registered worktree,
    /// is not named by `active_worktrees`, and holds no `.git` directory or
    /// `.git` file whose gitdir still exists. A stale directory holds no git
    /// state, so there is nothing left to snapshot; committed work lives in
    /// the branch and `refs/quorum-recover/*`, which this never touches.
    pub async fn remove_stale_unregistered_dir(
        &self,
        repo_dir: &Path,
        worktree_base: &Path,
        path: &Path,
        active_worktrees: &[String],
    ) -> Result<bool, String> {
        let _guard = self.lock.lock().await;
        if !self
            .stale_unregistered_dir_removable_unlocked(
                repo_dir,
                worktree_base,
                path,
                active_worktrees,
            )
            .await?
        {
            return Ok(false);
        }
        std::fs::remove_dir_all(path).map_err(|error| {
            format!(
                "cannot remove stale unregistered directory {}: {error}",
                path.display()
            )
        })?;
        Ok(true)
    }

    /// The refusal checks of [`Self::remove_stale_unregistered_dir`], run
    /// under the caller's held lock. `Ok(false)` when nothing is at `path`,
    /// `Ok(true)` when it may be removed, and `Err` on a refusal.
    async fn stale_unregistered_dir_removable_unlocked(
        &self,
        repo_dir: &Path,
        worktree_base: &Path,
        path: &Path,
        active_worktrees: &[String],
    ) -> Result<bool, String> {
        let metadata = match std::fs::symlink_metadata(path) {
            Ok(metadata) => metadata,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(false),
            Err(error) => return Err(format!("cannot inspect {}: {error}", path.display())),
        };
        if !metadata.file_type().is_dir() {
            return Err(format!(
                "refusing to remove {}: not a directory",
                path.display()
            ));
        }
        if !is_direct_child_of(worktree_base, path) {
            return Err(format!(
                "refusing to remove {}: outside worktree root {}",
                path.display(),
                worktree_base.display()
            ));
        }
        let canonical = std::fs::canonicalize(path)
            .map_err(|error| format!("cannot canonicalize {}: {error}", path.display()))?;
        if active_worktrees.iter().any(|active| {
            Path::new(active) == path
                || std::fs::canonicalize(active).ok().as_ref() == Some(&canonical)
        }) {
            return Err(format!(
                "refusing to remove {}: worktree of an active agent",
                path.display()
            ));
        }
        if self
            .list_worktrees_unlocked(repo_dir)
            .await?
            .iter()
            .any(|registration| {
                std::fs::canonicalize(&registration.path).ok().as_ref() == Some(&canonical)
            })
        {
            return Err(format!(
                "refusing to remove {}: registered worktree",
                path.display()
            ));
        }
        let dot_git = path.join(".git");
        match std::fs::symlink_metadata(&dot_git) {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(format!("cannot inspect {}: {error}", dot_git.display())),
            Ok(meta) if meta.file_type().is_file() => {
                let contents = std::fs::read_to_string(&dot_git)
                    .map_err(|error| format!("cannot read {}: {error}", dot_git.display()))?;
                let gitdir = contents
                    .lines()
                    .find_map(|line| line.strip_prefix("gitdir:"))
                    .map(|value| path.join(value.trim()));
                if gitdir.is_none_or(|gitdir| gitdir.exists()) {
                    return Err(format!(
                        "refusing to remove {}: .git file names a live git directory",
                        path.display()
                    ));
                }
            }
            Ok(_) => {
                return Err(format!(
                    "refusing to remove {}: contains a .git directory",
                    path.display()
                ))
            }
        }
        Ok(true)
    }

    pub async fn remove(&self, repo_dir: &Path, worktree_dir: &Path) -> Result<(), String> {
        let _guard = self.lock.lock().await;

        let mut cmd = self.git_cmd(repo_dir);
        cmd.args(["worktree", "remove"]);
        cmd.arg(worktree_dir).arg("--force");
        let rm = run_git(cmd, self.local_timeout, "git worktree remove").await?;

        if !rm.status.success() {
            return Err(format!(
                "git worktree remove failed: {}",
                String::from_utf8_lossy(&rm.stderr)
            ));
        }

        Ok(())
    }

    /// Verify that `repo_dir` still registers the exact canonical worktree
    /// path and local branch. The Git boundary is bounded by the manager's
    /// normal local timeout/output limit and explicitly kills/reaps failures.
    pub(crate) async fn verify_exact_registration(
        &self,
        repo_dir: &Path,
        worktree_dir: &Path,
        branch: &str,
    ) -> Result<(), String> {
        let _guard = self.lock.lock().await;
        let expected_path = std::fs::canonicalize(worktree_dir)
            .map_err(|error| format!("cannot canonicalize worktree path: {error}"))?;
        let expected_ref = format!("refs/heads/{branch}");
        let mut list = self.git_cmd(repo_dir);
        list.args(["worktree", "list", "--porcelain"]);
        let out = run_git(list, self.local_timeout, "git worktree list for recovery").await?;
        if !out.status.success() {
            return Err(format!(
                "git worktree list failed: {}",
                git_diagnostic(&out.stderr)
            ));
        }

        let mut matching_branches = Vec::new();
        let mut listed_path = None;
        let mut listed_branch = None;
        for line in std::str::from_utf8(&out.stdout)
            .map_err(|error| format!("git worktree list returned invalid UTF-8: {error}"))?
            .lines()
            .chain(std::iter::once(""))
        {
            if let Some(value) = line.strip_prefix("worktree ") {
                listed_path = Some(value.to_string());
            } else if let Some(value) = line.strip_prefix("branch ") {
                listed_branch = Some(value.to_string());
            } else if line.is_empty() {
                if listed_path.as_deref().is_some_and(|path| {
                    std::fs::canonicalize(path).ok().as_ref() == Some(&expected_path)
                }) {
                    matching_branches.push(listed_branch.clone());
                }
                listed_path = None;
                listed_branch = None;
            }
        }

        match matching_branches.as_slice() {
            [] => Err("worktree path exists without exact git registration".into()),
            [actual] if actual.as_deref() == Some(expected_ref.as_str()) => Ok(()),
            [actual] => Err(format!(
                "worktree identity mismatch: expected {expected_ref}, found {actual:?}"
            )),
            _ => Err("worktree path has multiple git registrations".into()),
        }
    }

    /// Remove only when git still reports the exact path/branch binding captured
    /// by a durable cleanup intent. A missing worktree is idempotent success.
    pub async fn remove_exact<F, Fut>(
        &self,
        repo_dir: &Path,
        worktree_dir: &Path,
        branch: &str,
        identity: &RecoverIdentity,
        record: F,
    ) -> Result<Vec<RecoverRef>, String>
    where
        F: FnOnce(Vec<RecoverRef>) -> Fut,
        Fut: std::future::Future<Output = Result<(), String>>,
    {
        let _guard = self.lock.lock().await;
        let mut list = self.git_cmd(repo_dir);
        list.args(["worktree", "list", "--porcelain"]);
        let out = run_git(list, self.local_timeout, "git worktree list").await?;
        if !out.status.success() {
            return Err(format!(
                "git worktree list failed: {}",
                String::from_utf8_lossy(&out.stderr)
            ));
        }
        let expected_ref = format!("refs/heads/{branch}");
        let expected_path = std::fs::canonicalize(worktree_dir).ok();
        let mut found = None;
        let mut path = None;
        let mut bound_branch = None;
        for line in String::from_utf8_lossy(&out.stdout)
            .lines()
            .chain(std::iter::once(""))
        {
            if let Some(value) = line.strip_prefix("worktree ") {
                path = Some(value.to_string());
            } else if let Some(value) = line.strip_prefix("branch ") {
                bound_branch = Some(value.to_string());
            } else if line.is_empty() {
                if path.as_deref().is_some_and(|listed| {
                    let listed = std::fs::canonicalize(listed).ok();
                    listed.is_some() && listed == expected_path
                }) {
                    found = Some(bound_branch.clone());
                }
                path = None;
                bound_branch = None;
            }
        }
        let Some(actual) = found else {
            return match std::fs::symlink_metadata(worktree_dir) {
                Ok(_) => Err("worktree path exists without exact git registration".into()),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(Vec::new()),
                Err(error) => Err(format!("cannot prove worktree path absence: {error}")),
            };
        };
        if actual.as_deref() != Some(expected_ref.as_str()) {
            return Err(format!(
                "worktree identity mismatch: expected {expected_ref}, found {actual:?}"
            ));
        }
        // Preserve the checkout's uncommitted state first (the identity comes
        // from the durable cleanup intent) and destroy nothing if that fails.
        let created = self
            .preserve_unlocked(repo_dir, Some(worktree_dir), None, identity)
            .await
            .map_err(|error| format!("work preservation failed (worktree kept): {error}"))?;
        if !created.is_empty() {
            record(created.clone()).await.map_err(|error| {
                format!("work preservation failed (worktree kept): recording recover refs: {error}")
            })?;
        }
        self.retire_worktree_unlocked(repo_dir, worktree_dir)
            .await?;
        Ok(created)
    }

    /// Retire a worktree: move `worktree_dir` aside to
    /// `<parent>/.retired/<name>-<unix millis>` (no-replace, never deleting
    /// it and never running git inside it), then `git worktree prune` in
    /// `repo_dir` and prove the registration is gone. Returns the retired
    /// path, or `None` when nothing was at `worktree_dir` (the prune still
    /// runs). A registration that survives the prune (e.g. a locked
    /// worktree) is an error; the directory stays retired. Caller MUST hold
    /// `self.lock`.
    async fn retire_worktree_unlocked(
        &self,
        repo_dir: &Path,
        worktree_dir: &Path,
    ) -> Result<Option<PathBuf>, String> {
        let (Some(parent), Some(name)) = (worktree_dir.parent(), worktree_dir.file_name()) else {
            return Err(format!(
                "cannot retire {}: no parent directory or name",
                worktree_dir.display()
            ));
        };
        let expected = std::fs::canonicalize(parent)
            .map(|parent| parent.join(name))
            .unwrap_or_else(|_| worktree_dir.to_path_buf());
        let retired = match std::fs::symlink_metadata(worktree_dir) {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
            Err(error) => {
                return Err(format!(
                    "cannot inspect {}: {error}",
                    worktree_dir.display()
                ))
            }
            Ok(_) => Some(retire_dir(parent, name, worktree_dir)?),
        };

        let mut prune = self.git_cmd(repo_dir);
        prune.args(["worktree", "prune"]);
        let out = run_git(prune, self.local_timeout, "git worktree prune").await?;
        if !out.status.success() {
            return Err(format!(
                "git worktree prune failed: {}",
                git_diagnostic(&out.stderr)
            ));
        }
        if self
            .list_worktrees_unlocked(repo_dir)
            .await?
            .iter()
            .any(|registration| registration.path == worktree_dir || registration.path == expected)
        {
            return Err(format!(
                "registration of {} survived git worktree prune",
                worktree_dir.display()
            ));
        }
        Ok(retired)
    }

    /// Delete an exact local branch object. Missing is success; moved refs fail.
    #[cfg(test)]
    pub async fn delete_branch_exact(
        &self,
        repo_dir: &Path,
        branch: &str,
        expected_sha: &str,
    ) -> Result<(), String> {
        let _guard = self.lock.lock().await;
        let mut resolve = self.git_cmd(repo_dir);
        resolve.args(["rev-parse", "--verify", &format!("refs/heads/{branch}")]);
        let out = run_git(resolve, self.local_timeout, "git rev-parse cleanup branch").await?;
        if !out.status.success() {
            return Ok(());
        }
        let actual = String::from_utf8_lossy(&out.stdout).trim().to_string();
        if actual != expected_sha {
            return Err(format!(
                "branch SHA mismatch: expected {expected_sha}, found {actual}"
            ));
        }
        let mut del = self.git_cmd(repo_dir);
        del.args([
            "update-ref",
            "-d",
            &format!("refs/heads/{branch}"),
            expected_sha,
        ]);
        let out = run_git(
            del,
            self.local_timeout,
            "git update-ref delete cleanup branch",
        )
        .await?;
        if out.status.success() {
            Ok(())
        } else {
            Err(format!(
                "git update-ref delete {branch} failed: {}",
                String::from_utf8_lossy(&out.stderr)
            ))
        }
    }

    /// Resolve a daemon branch only when its current head descends from the
    /// immutable allocation provenance. Missing branches are idempotent.
    pub async fn discover_branch_head(
        &self,
        repo_dir: &Path,
        branch: &str,
        provenance_sha: &str,
    ) -> Result<Option<String>, String> {
        let _guard = self.lock.lock().await;
        let mut resolve = self.git_cmd(repo_dir);
        resolve.args(["rev-parse", "--verify", &format!("refs/heads/{branch}")]);
        let out = run_git(resolve, self.local_timeout, "git resolve cleanup branch").await?;
        if !out.status.success() {
            return Ok(None);
        }
        let current = String::from_utf8_lossy(&out.stdout).trim().to_string();
        let mut ancestry = self.git_cmd(repo_dir);
        ancestry.args(["merge-base", "--is-ancestor", provenance_sha, &current]);
        let out = run_git(
            ancestry,
            self.local_timeout,
            "git validate cleanup ancestry",
        )
        .await?;
        if !out.status.success() {
            return Err(format!(
                "branch {branch} is not a descendant of allocation provenance {provenance_sha}"
            ));
        }
        Ok(Some(current))
    }

    pub async fn resolve_ref_sha(
        &self,
        repo_dir: &Path,
        reference: &str,
    ) -> Result<String, String> {
        let _guard = self.lock.lock().await;
        let mut resolve = self.git_cmd(repo_dir);
        resolve.args(["rev-parse", "--verify", reference]);
        let out = run_git(
            resolve,
            self.local_timeout,
            "git resolve provisioning provenance",
        )
        .await?;
        if !out.status.success() {
            return Err(format!(
                "cannot resolve provisioning provenance {reference}"
            ));
        }
        Ok(String::from_utf8_lossy(&out.stdout)
            .trim()
            .to_ascii_lowercase())
    }

    /// Atomically tombstone the exact old object and delete its branch. A
    /// replay consumes the tombstone without touching a recreated branch.
    pub async fn delete_branch_with_tombstone(
        &self,
        repo_dir: &Path,
        remote_url: &str,
        branch: &str,
        expected_sha: &str,
        tombstone_ref: &str,
    ) -> Result<(), String> {
        let _guard = self.lock.lock().await;
        let remote_ref = format!("refs/heads/{branch}");
        let remote_tombstone_ref = format!(
            "refs/heads/quorum-cleanup/{}",
            tombstone_ref
                .strip_prefix("refs/quorum/cleanup/")
                .ok_or_else(|| "invalid cleanup tombstone namespace".to_string())?
        );
        let mut remote_refs = self.git_cmd(repo_dir);
        remote_refs.args(["ls-remote", remote_url, &remote_ref, &remote_tombstone_ref]);
        let remote_out = self
            .run_transport(
                remote_refs,
                GithubOperation::Read,
                "git resolve remote cleanup refs",
            )
            .await?;
        if !remote_out.status.success() {
            return Err(format!(
                "cannot resolve remote cleanup refs: {}",
                String::from_utf8_lossy(&remote_out.stderr)
            ));
        }
        let mut remote_branch_sha = None;
        let mut remote_tombstone_sha = None;
        for line in String::from_utf8_lossy(&remote_out.stdout).lines() {
            let mut fields = line.split_whitespace();
            let sha = fields.next().unwrap_or_default();
            match fields.next().unwrap_or_default() {
                name if name == remote_ref => remote_branch_sha = Some(sha.to_string()),
                name if name == remote_tombstone_ref => {
                    remote_tombstone_sha = Some(sha.to_string())
                }
                _ => return Err("unexpected remote cleanup ref response".into()),
            }
        }
        if let Some(actual) = remote_tombstone_sha {
            if actual != expected_sha {
                return Err("remote cleanup tombstone identity mismatch".into());
            }
        } else {
            if let Some(actual) = remote_branch_sha.as_deref() {
                if actual != expected_sha {
                    return Err(format!(
                        "remote branch SHA mismatch: expected {expected_sha}, found {actual}"
                    ));
                }
            }
            let tombstone_refspec = format!("{expected_sha}:{remote_tombstone_ref}");
            let tombstone_lease = format!("--force-with-lease={remote_tombstone_ref}:");
            let branch_lease = remote_branch_sha
                .as_ref()
                .map(|_| format!("--force-with-lease={remote_ref}:{expected_sha}"));
            let mut remote_delete = self.git_cmd(repo_dir);
            remote_delete.arg("push").arg("--atomic").arg(remote_url);
            remote_delete.arg(&tombstone_lease);
            if let Some(lease) = &branch_lease {
                remote_delete.arg(lease);
            }
            remote_delete.arg(&tombstone_refspec);
            if remote_branch_sha.is_some() {
                remote_delete.arg(format!(":{remote_ref}"));
            }
            let deleted = self
                .run_transport(
                    remote_delete,
                    GithubOperation::Push,
                    "git tombstone and delete remote cleanup branch",
                )
                .await?;
            if !deleted.status.success() {
                return Err(format!(
                    "remote cleanup branch CAS deletion failed: {}",
                    String::from_utf8_lossy(&deleted.stderr)
                ));
            }
        }
        let mut tombstone = self.git_cmd(repo_dir);
        tombstone.args(["rev-parse", "--verify", tombstone_ref]);
        let tombstone_out = run_git(
            tombstone,
            self.local_timeout,
            "git resolve cleanup tombstone",
        )
        .await?;
        if tombstone_out.status.success() {
            let actual = String::from_utf8_lossy(&tombstone_out.stdout)
                .trim()
                .to_string();
            if actual != expected_sha {
                return Err("cleanup tombstone identity mismatch".into());
            }
            // The atomic transaction already deleted the leased branch. Keep
            // the tombstone through durable DB settlement so a same-name
            // recreation can never be mistaken for the original lease.
            return Ok(());
        }
        let mut branch_ref = self.git_cmd(repo_dir);
        branch_ref.args(["rev-parse", "--verify", &format!("refs/heads/{branch}")]);
        let branch_out = run_git(
            branch_ref,
            self.local_timeout,
            "git resolve cleanup branch delete",
        )
        .await?;
        let branch_present = branch_out.status.success();
        if branch_present {
            let actual = String::from_utf8_lossy(&branch_out.stdout)
                .trim()
                .to_string();
            if actual != expected_sha {
                return Err(format!(
                    "branch SHA mismatch: expected {expected_sha}, found {actual}"
                ));
            }
        }
        let mut command = self.git_cmd(repo_dir);
        command.args(["update-ref", "--stdin"]);
        let null_oid = "0".repeat(expected_sha.len());
        let branch_op = if branch_present {
            format!("delete refs/heads/{branch} {expected_sha}\n")
        } else {
            format!("verify refs/heads/{branch} {null_oid}\n")
        };
        let input =
            format!("start\ncreate {tombstone_ref} {expected_sha}\n{branch_op}prepare\ncommit\n")
                .into_bytes();
        let out = run_git_with_input(
            command,
            input,
            self.local_timeout,
            "git update-ref cleanup transaction",
        )
        .await?;
        if out.status.success() {
            Ok(())
        } else {
            Err(format!(
                "git update-ref transaction failed: {}",
                String::from_utf8_lossy(&out.stderr)
            ))
        }
    }

    /// Retire a settled cleanup tombstone only at its exact leased object.
    pub async fn retire_cleanup_tombstone(
        &self,
        repo_dir: &Path,
        remote_url: &str,
        tombstone_ref: &str,
        expected_sha: &str,
    ) -> Result<(), String> {
        let _guard = self.lock.lock().await;
        let remote_tombstone_ref = format!(
            "refs/heads/quorum-cleanup/{}",
            tombstone_ref
                .strip_prefix("refs/quorum/cleanup/")
                .ok_or_else(|| "invalid cleanup tombstone namespace".to_string())?
        );
        let mut remote_resolve = self.git_cmd(repo_dir);
        remote_resolve.args(["ls-remote", remote_url, &remote_tombstone_ref]);
        let resolved = self
            .run_transport(
                remote_resolve,
                GithubOperation::Read,
                "git resolve settled remote cleanup tombstone",
            )
            .await?;
        if !resolved.status.success() {
            return Err(format!(
                "cannot resolve settled remote cleanup tombstone: {}",
                String::from_utf8_lossy(&resolved.stderr)
            ));
        }
        let actual = String::from_utf8_lossy(&resolved.stdout)
            .split_whitespace()
            .next()
            .map(str::to_string);
        if let Some(actual) = actual.as_deref() {
            if actual != expected_sha {
                return Err(format!(
                    "settled remote cleanup tombstone mismatch: expected {expected_sha}, found {actual}"
                ));
            }
        } else {
            return self
                .retire_local_cleanup_tombstone(repo_dir, tombstone_ref, expected_sha)
                .await;
        }
        let mut remote_delete = self.git_cmd(repo_dir);
        remote_delete
            .arg("push")
            .arg(remote_url)
            .arg(format!(
                "--force-with-lease={remote_tombstone_ref}:{expected_sha}"
            ))
            .arg(format!(":{remote_tombstone_ref}"));
        let remote_out = self
            .run_transport(
                remote_delete,
                GithubOperation::Push,
                "git retire remote cleanup tombstone",
            )
            .await?;
        if !remote_out.status.success() {
            return Err(format!(
                "remote cleanup tombstone CAS deletion failed: {}",
                String::from_utf8_lossy(&remote_out.stderr)
            ));
        }
        self.retire_local_cleanup_tombstone(repo_dir, tombstone_ref, expected_sha)
            .await
    }

    async fn retire_local_cleanup_tombstone(
        &self,
        repo_dir: &Path,
        tombstone_ref: &str,
        expected_sha: &str,
    ) -> Result<(), String> {
        let mut resolve = self.git_cmd(repo_dir);
        resolve.args(["rev-parse", "--verify", tombstone_ref]);
        let out = run_git(
            resolve,
            self.local_timeout,
            "git resolve settled cleanup tombstone",
        )
        .await?;
        if !out.status.success() {
            return Ok(());
        }
        let actual = String::from_utf8_lossy(&out.stdout).trim().to_string();
        if actual != expected_sha {
            return Err(format!(
                "settled cleanup tombstone mismatch: expected {expected_sha}, found {actual}"
            ));
        }
        let mut delete = self.git_cmd(repo_dir);
        delete.args(["update-ref", "-d", tombstone_ref, expected_sha]);
        let out = run_git(
            delete,
            self.local_timeout,
            "git retire settled cleanup tombstone",
        )
        .await?;
        if out.status.success() {
            Ok(())
        } else {
            Err("settled cleanup tombstone CAS deletion failed".into())
        }
    }

    /// Short names of local branches under `refs/heads/<prefix>`.
    pub async fn list_local_branches(
        &self,
        repo_dir: &Path,
        prefix: &str,
    ) -> Result<Vec<String>, String> {
        let _guard = self.lock.lock().await;
        let mut cmd = self.git_cmd(repo_dir);
        cmd.args([
            "for-each-ref",
            "--format=%(refname)",
            &format!("refs/heads/{prefix}"),
        ]);
        let out = run_git(cmd, self.local_timeout, "git for-each-ref").await?;
        if !out.status.success() {
            return Err(format!(
                "git for-each-ref refs/heads/{prefix} failed: {}",
                git_diagnostic(&out.stderr)
            ));
        }
        Ok(String::from_utf8_lossy(&out.stdout)
            .lines()
            .filter_map(|line| line.strip_prefix("refs/heads/"))
            .map(str::to_string)
            .collect())
    }

    /// `git worktree prune`, failing loudly. Caller MUST hold `self.lock`.
    async fn prune_worktrees_unlocked(&self, repo_dir: &Path) -> Result<(), String> {
        let mut prune = self.git_cmd(repo_dir);
        prune.args(["worktree", "prune"]);
        let out = run_git(prune, self.local_timeout, "git worktree prune").await?;
        if !out.status.success() {
            return Err(format!(
                "git worktree prune failed: {}",
                git_diagnostic(&out.stderr)
            ));
        }
        Ok(())
    }

    /// Remove a finished branch sync's kept checkout at `worktree_dir` (a
    /// direct child of `sync_root`) and its local `branch`. Idempotent across
    /// any mix of missing directory, missing branch, and stale registration:
    /// `git worktree prune` first drops registrations whose directory is gone.
    /// A registered checkout must be a real directory directly under
    /// `sync_root`; an unregistered leftover must pass
    /// [`Self::remove_stale_unregistered_dir`]'s refusal checks. The tree is
    /// then deleted with [`crate::untrusted_fs::remove_tree`] off the runtime, so
    /// read-only directories inside it cannot block removal and no symbolic
    /// link is followed, and a second prune drops the now-dangling
    /// registration. Refuses, destroying nothing, while `branch` is checked
    /// out in any other worktree. Ok means checkout, registration, and branch
    /// are all gone.
    pub async fn remove_sync_checkout(
        &self,
        repo_dir: &Path,
        sync_root: &Path,
        worktree_dir: &Path,
        branch: &str,
    ) -> Result<(), String> {
        let _guard = self.lock.lock().await;
        self.prune_worktrees_unlocked(repo_dir).await?;
        let canonical = std::fs::canonicalize(worktree_dir).ok();
        let branch_ref = format!("refs/heads/{branch}");
        let mut registered = false;
        for registration in self.list_worktrees_unlocked(repo_dir).await? {
            let same_path = registration.path == worktree_dir
                || (canonical.is_some()
                    && std::fs::canonicalize(&registration.path).ok() == canonical);
            if same_path {
                registered = true;
            } else if registration.branch.as_deref() == Some(branch_ref.as_str()) {
                return Err(format!(
                    "refusing to remove {branch}: checked out in worktree {}",
                    registration.path.display()
                ));
            }
        }
        let removable = if registered {
            match std::fs::symlink_metadata(worktree_dir) {
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => false,
                Err(error) => {
                    return Err(format!(
                        "cannot inspect {}: {error}",
                        worktree_dir.display()
                    ))
                }
                Ok(metadata) if !metadata.file_type().is_dir() => {
                    return Err(format!(
                        "refusing to remove {}: not a directory",
                        worktree_dir.display()
                    ))
                }
                Ok(_) if !is_direct_child_of(sync_root, worktree_dir) => {
                    return Err(format!(
                        "refusing to remove {}: outside sync root {}",
                        worktree_dir.display(),
                        sync_root.display()
                    ))
                }
                Ok(_) => true,
            }
        } else {
            self.stale_unregistered_dir_removable_unlocked(repo_dir, sync_root, worktree_dir, &[])
                .await?
        };
        if removable {
            let path = worktree_dir.to_path_buf();
            tokio::task::spawn_blocking(move || crate::untrusted_fs::remove_tree(&path))
                .await
                .map_err(|error| format!("sync checkout removal task failed: {error}"))?
                .map_err(|error| {
                    format!(
                        "cannot remove sync checkout {}: {error}",
                        worktree_dir.display()
                    )
                })?;
        }
        if registered {
            self.prune_worktrees_unlocked(repo_dir).await?;
            let expected = path_via_canonical_parent(worktree_dir);
            if let Some(registration) = self
                .list_worktrees_unlocked(repo_dir)
                .await?
                .into_iter()
                .find(|registration| {
                    registration.path == worktree_dir
                        || (expected.is_some()
                            && path_via_canonical_parent(&registration.path) == expected)
                })
            {
                return Err(format!(
                    "sync checkout {} is still registered after prune",
                    registration.path.display()
                ));
            }
        }

        if self.branch_exists_unlocked(repo_dir, branch).await? {
            let mut cmd = self.git_cmd(repo_dir);
            cmd.args(["branch", "-D", branch]);
            let out = run_git(cmd, self.local_timeout, "git branch -D").await?;
            if !out.status.success() {
                return Err(format!(
                    "git branch -D {branch} failed: {}",
                    git_diagnostic(&out.stderr)
                ));
            }
        }
        if self.branch_exists_unlocked(repo_dir, branch).await? {
            return Err(format!("local branch {branch} still exists after removal"));
        }
        Ok(())
    }

    /// Delete a local branch. Best-effort: logs but does not propagate errors
    /// (the branch may not exist if the worktree was never fully provisioned).
    pub async fn delete_branch(&self, repo_dir: &Path, branch: &str) {
        let _guard = self.lock.lock().await;

        let mut cmd = self.git_cmd(repo_dir);
        cmd.args(["branch", "-D", branch]);
        match run_git(cmd, self.local_timeout, "git branch -D").await {
            Ok(o) if o.status.success() => {}
            Ok(o) => {
                let stderr = String::from_utf8_lossy(&o.stderr);
                if !stderr.contains("not found") {
                    eprintln!("warn: git branch -D {branch} failed: {stderr}");
                }
            }
            Err(e) => {
                eprintln!("warn: {e}");
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::process::Command as StdCommand;
    use std::sync::Arc;

    fn init_git_repo(dir: &Path) {
        let d = dir.to_string_lossy();
        let init = StdCommand::new("git")
            .args(["-C", &d, "init", "-b", "main"])
            .output()
            .unwrap();
        assert!(init.status.success(), "git init failed");
        StdCommand::new("git")
            .args(["-C", &d, "config", "user.email", "test@test.com"])
            .output()
            .unwrap();
        StdCommand::new("git")
            .args(["-C", &d, "config", "user.name", "Test"])
            .output()
            .unwrap();
        let commit = StdCommand::new("git")
            .args(["-C", &d, "commit", "--allow-empty", "-m", "init"])
            .output()
            .unwrap();
        assert!(
            commit.status.success(),
            "git commit failed: {}",
            String::from_utf8_lossy(&commit.stderr)
        );
    }

    fn attr_source(cmd: &Command) -> Option<std::ffi::OsString> {
        cmd.as_std()
            .get_envs()
            .find(|(key, _)| *key == "GIT_ATTR_SOURCE")
            .and_then(|(_, value)| value.map(|value| value.to_os_string()))
    }

    #[test]
    fn non_checkout_commands_carry_the_empty_attr_source_and_checkouts_do_not() {
        let dir = Path::new("/repo");
        for (format, empty_tree) in [
            (ObjectFormat::Sha1, quorum_core::git::EMPTY_TREE_SHA1),
            (ObjectFormat::Sha256, quorum_core::git::EMPTY_TREE_SHA256),
        ] {
            let mgr = WorktreeManager::new().with_object_format(format);
            assert_eq!(mgr.object_format(), format);
            for (label, cmd) in [("git_base", mgr.git_base()), ("git_cmd", mgr.git_cmd(dir))] {
                assert_eq!(
                    attr_source(&cmd).as_deref(),
                    Some(std::ffi::OsStr::new(empty_tree)),
                    "{label} {format:?}"
                );
            }
            for (label, cmd) in [
                ("git_checkout_cmd", mgr.git_checkout_cmd(dir)),
                ("git_commit_cmd", mgr.git_commit_cmd(dir)),
            ] {
                assert_eq!(attr_source(&cmd), None, "{label} {format:?}");
            }
            let free = Command::from(git_non_checkout_command("git", format));
            assert_eq!(
                attr_source(&free).as_deref(),
                Some(std::ffi::OsStr::new(empty_tree))
            );
        }
        assert_eq!(
            WorktreeManager::new().object_format(),
            ObjectFormat::Sha1,
            "an unconfigured manager assumes SHA-1"
        );
    }

    #[test]
    fn repository_object_format_probes_the_repository() {
        let sha1 = tempfile::tempdir().unwrap();
        init_git_repo(sha1.path());
        assert_eq!(
            repository_object_format(Some(sha1.path())),
            ObjectFormat::Sha1
        );

        let sha256 = tempfile::tempdir().unwrap();
        let init = StdCommand::new("git")
            .args(["init", "-q", "--object-format=sha256"])
            .arg(sha256.path())
            .output()
            .unwrap();
        assert!(init.status.success(), "{init:?}");
        assert_eq!(
            repository_object_format(Some(sha256.path())),
            ObjectFormat::Sha256
        );

        // Not a repository: SHA-1, the fail-safe fallback.
        let plain = tempfile::tempdir().unwrap();
        let missing = plain.path().join("missing");
        assert_eq!(repository_object_format(Some(&missing)), ObjectFormat::Sha1);
    }

    /// A repository `.gitattributes` filter whose clean program creates a
    /// tripwire file fires for a checkout-classified command (the control)
    /// and never for the daemon's non-checkout `status`/`diff` probes.
    #[cfg(unix)]
    #[tokio::test]
    async fn planted_gitattributes_filter_never_fires_for_non_checkout_commands() {
        let repo = tempfile::tempdir().unwrap();
        init_git_repo(repo.path());
        let trip_dir = tempfile::tempdir().unwrap();
        let tripwire = trip_dir.path().join("fired");
        let git = |args: &[&str]| {
            let out = StdCommand::new("git")
                .arg("-C")
                .arg(repo.path())
                .args(args)
                .output()
                .unwrap();
            assert!(out.status.success(), "{args:?}: {out:?}");
        };
        std::fs::write(repo.path().join("file.txt"), "one\n").unwrap();
        git(&["add", "file.txt"]);
        git(&["commit", "-q", "-m", "file"]);
        std::fs::write(repo.path().join(".gitattributes"), "* filter=trip\n").unwrap();
        git(&["add", ".gitattributes"]);
        git(&["commit", "-q", "-m", "attributes"]);
        let clean = format!("touch '{}'; cat", tripwire.display());
        git(&["config", "filter.trip.clean", &clean]);
        // Content changes, so status and diff must hash the file.
        std::fs::write(repo.path().join("file.txt"), "two!\n").unwrap();

        let mgr =
            WorktreeManager::new().with_object_format(repository_object_format(Some(repo.path())));
        for args in [&["status", "--porcelain"][..], &["diff", "--name-only"][..]] {
            let mut cmd = mgr.git_cmd(repo.path());
            cmd.args(args);
            let out = run_git(cmd, DEFAULT_LOCAL_TIMEOUT, "probe").await.unwrap();
            assert!(out.status.success(), "{args:?}: {out:?}");
            assert!(
                String::from_utf8_lossy(&out.stdout).contains("file.txt"),
                "{args:?}: {out:?}"
            );
            assert!(!tripwire.exists(), "{args:?} fired the planted filter");
        }

        // Control: without GIT_ATTR_SOURCE the same probe runs the filter.
        let mut control = mgr.git_checkout_cmd(repo.path());
        control.args(["status", "--porcelain"]);
        let out = run_git(control, DEFAULT_LOCAL_TIMEOUT, "control")
            .await
            .unwrap();
        assert!(out.status.success(), "{out:?}");
        assert!(tripwire.exists(), "control must fire the planted filter");
    }

    #[cfg(unix)]
    fn create_hanging_shim(dir: &Path) -> PathBuf {
        let shim = dir.join("git-hang");
        crate::test_exec::write_executable(&shim, "#!/bin/sh\nexec sleep 3600\n");
        shim
    }

    #[cfg(unix)]
    fn short_timeouts() -> (Duration, Duration) {
        (Duration::from_millis(300), Duration::from_millis(300))
    }

    #[tokio::test]
    async fn provision_and_remove() {
        let repo_dir = tempfile::tempdir().unwrap();
        init_git_repo(repo_dir.path());

        let wt_dir = tempfile::tempdir().unwrap();
        let wt_path = wt_dir.path().join("test-wt");

        let mgr = WorktreeManager::new();
        let result = mgr
            .provision(repo_dir.path(), "test-branch", &wt_path, "main")
            .await;
        assert!(result.is_ok(), "provision failed: {:?}", result.err());
        assert!(wt_path.exists());

        let rm_result = mgr.remove(repo_dir.path(), &wt_path).await;
        assert!(rm_result.is_ok(), "remove failed: {:?}", rm_result.err());
        assert!(!wt_path.exists());
    }

    fn git_rev_parse(dir: &Path, rev: &str) -> String {
        let out = StdCommand::new("git")
            .args(["-C", &dir.to_string_lossy(), "rev-parse", rev])
            .output()
            .unwrap();
        assert!(out.status.success(), "rev-parse {rev} failed");
        String::from_utf8_lossy(&out.stdout).trim().to_string()
    }

    fn git_worktree_list(dir: &Path) -> String {
        let output = git_output(dir, &["worktree", "list", "--porcelain"]);
        assert!(
            output.status.success(),
            "git worktree list failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8(output.stdout).unwrap()
    }

    #[tokio::test]
    async fn branch_sync_noop_uses_pinned_ancestry_without_a_worktree() {
        let tmp = tempfile::tempdir().unwrap();
        let (repo, _bare) = init_repo_with_bare_remote(tmp.path());
        let develop = push_branch(&repo, "develop");
        let main = git_rev_parse(&repo, "main");
        let mgr = WorktreeManager::new();
        let (source, target) = mgr.fetch_sync_tips(&repo, "main", "develop").await.unwrap();
        assert_eq!(source, main);
        assert_eq!(target, develop);
        assert!(mgr
            .source_is_ancestor_of_target(&repo, &source, &target)
            .await
            .unwrap());
        assert!(!tmp.path().join("sync-worktree").exists());
    }

    #[tokio::test]
    async fn branch_sync_fetch_pins_current_tips_in_a_fresh_clone() {
        let tmp = tempfile::tempdir().unwrap();
        let (source, bare) = init_repo_with_bare_remote(tmp.path());
        let worker = tmp.path().join("fresh-clone");
        assert!(StdCommand::new("git")
            .args(["clone", &bare.to_string_lossy(), &worker.to_string_lossy()])
            .status()
            .unwrap()
            .success());
        let source_tip = push_branch(&source, "develop");
        assert!(
            !git_output(
                &worker,
                &["show-ref", "--verify", "refs/remotes/origin/develop"]
            )
            .status
            .success(),
            "the fresh clone must prove fetch creates the tracking ref"
        );

        let mgr = WorktreeManager::new();
        let (pinned_source, pinned_target) = mgr
            .fetch_sync_tips(&worker, "develop", "main")
            .await
            .unwrap();
        assert_eq!(pinned_source, source_tip);
        assert_eq!(pinned_target, git_rev_parse(&source, "main"));
        assert_eq!(
            git_rev_parse(&worker, "refs/remotes/origin/develop"),
            source_tip,
            "the persisted pin must come from the ref refreshed by this fetch"
        );
    }

    #[tokio::test]
    async fn branch_sync_clean_merge_records_an_ancestry_preserving_merge_sha() {
        let tmp = tempfile::tempdir().unwrap();
        let (repo, _bare) = init_repo_with_bare_remote(tmp.path());
        let source_tip = push_branch(&repo, "develop");
        let target_tip = git_rev_parse(&repo, "main");
        let worktree = tmp.path().join("sync-worktree");
        let mgr = WorktreeManager::new();
        let (source, target) = mgr.fetch_sync_tips(&repo, "develop", "main").await.unwrap();
        assert_eq!(source, source_tip);
        assert_eq!(target, target_tip);
        let SyncMerge::Clean { merge_sha } = mgr
            .prepare_sync_merge(
                &repo,
                &worktree,
                "sync/develop-into-main-1",
                &source,
                &target,
            )
            .await
            .unwrap()
        else {
            panic!("divergent fixture must merge cleanly");
        };
        assert_ne!(merge_sha, source, "--no-ff must retain a merge commit");
        for ancestor in [&source, &target] {
            assert!(
                git_output(
                    &worktree,
                    &["merge-base", "--is-ancestor", ancestor, &merge_sha]
                )
                .status
                .success(),
                "{ancestor} must be an ancestor of the recorded merge"
            );
        }
    }

    #[tokio::test]
    async fn branch_sync_conflict_keeps_merge_head_and_unmerged_paths() {
        let tmp = tempfile::tempdir().unwrap();
        let (repo, _bare) = init_repo_with_bare_remote(tmp.path());
        let repo_text = repo.to_string_lossy().to_string();
        std::fs::write(repo.join("shared.txt"), "base\n").unwrap();
        assert!(git_output(&repo, &["add", "shared.txt"]).status.success());
        assert!(git_output(&repo, &["commit", "-m", "base shared file"])
            .status
            .success());
        assert!(git_output(&repo, &["push", "origin", "main"])
            .status
            .success());

        assert!(StdCommand::new("git")
            .args(["-C", &repo_text, "checkout", "-b", "develop"])
            .status()
            .unwrap()
            .success());
        std::fs::write(repo.join("shared.txt"), "source\n").unwrap();
        assert!(git_output(&repo, &["commit", "-am", "source change"])
            .status
            .success());
        assert!(git_output(&repo, &["push", "origin", "develop"])
            .status
            .success());
        assert!(StdCommand::new("git")
            .args(["-C", &repo_text, "checkout", "main"])
            .status()
            .unwrap()
            .success());
        std::fs::write(repo.join("shared.txt"), "target\n").unwrap();
        assert!(git_output(&repo, &["commit", "-am", "target change"])
            .status
            .success());
        assert!(git_output(&repo, &["push", "origin", "main"])
            .status
            .success());

        let mgr = WorktreeManager::new();
        let (source, target) = mgr.fetch_sync_tips(&repo, "develop", "main").await.unwrap();
        let worktree = tmp.path().join("sync-conflict-worktree");
        assert_eq!(
            mgr.prepare_sync_merge(
                &repo,
                &worktree,
                "sync/develop-into-main-2",
                &source,
                &target,
            )
            .await
            .unwrap(),
            SyncMerge::Conflicted
        );
        assert!(
            git_output(&worktree, &["rev-parse", "--verify", "MERGE_HEAD"])
                .status
                .success()
        );
        assert!(
            !git_output(&worktree, &["diff", "--name-only", "--diff-filter=U"])
                .stdout
                .is_empty()
        );
    }

    #[tokio::test]
    async fn fetch_and_provision_uses_branch_head_not_main() {
        let repo_dir = tempfile::tempdir().unwrap();
        init_git_repo(repo_dir.path());

        let d = repo_dir.path().to_string_lossy().to_string();

        // Add origin pointing to self (mirrors integration test setup)
        StdCommand::new("git")
            .args(["-C", &d, "remote", "add", "origin", &d])
            .status()
            .unwrap();

        // Create a feature branch with an extra commit ahead of main
        StdCommand::new("git")
            .args(["-C", &d, "checkout", "-b", "feature/test-pr"])
            .status()
            .unwrap();
        StdCommand::new("git")
            .args(["-C", &d, "commit", "--allow-empty", "-m", "pr commit"])
            .status()
            .unwrap();

        let feature_head = git_rev_parse(repo_dir.path(), "feature/test-pr");
        let main_head = git_rev_parse(repo_dir.path(), "main");
        assert_ne!(feature_head, main_head, "feature must be ahead of main");

        // Switch back to main so the worktree can check out the feature branch
        StdCommand::new("git")
            .args(["-C", &d, "checkout", "main"])
            .status()
            .unwrap();

        let wt_dir = tempfile::tempdir().unwrap();
        let wt_path = wt_dir.path().join("reviewer-wt");

        let mgr = WorktreeManager::new();
        let result = mgr
            .fetch_and_provision(
                repo_dir.path(),
                "review/pr-1-TestReviewer",
                &wt_path,
                "feature/test-pr",
            )
            .await;
        assert!(
            result.is_ok(),
            "fetch_and_provision failed: {:?}",
            result.err()
        );

        let wt_head = git_rev_parse(&wt_path, "HEAD");
        assert_eq!(
            wt_head, feature_head,
            "reviewer worktree HEAD should be at the PR branch head, not main"
        );

        mgr.remove(repo_dir.path(), &wt_path).await.ok();
    }

    #[tokio::test]
    async fn dependency_base_verification_defers_until_remote_contains_merge_commit() {
        let tmp = tempfile::tempdir().unwrap();
        let (source, bare) = init_repo_with_bare_remote(tmp.path());
        let worker = tmp.path().join("worker");
        assert!(StdCommand::new("git")
            .args(["clone", &bare.to_string_lossy(), &worker.to_string_lossy()])
            .status()
            .unwrap()
            .success());
        let d = source.to_string_lossy().to_string();

        assert!(StdCommand::new("git")
            .args(["-C", &d, "checkout", "-b", "dependency"])
            .status()
            .unwrap()
            .success());
        assert!(StdCommand::new("git")
            .args(["-C", &d, "commit", "--allow-empty", "-m", "dependency"])
            .status()
            .unwrap()
            .success());
        let dependency_commit = git_rev_parse(&source, "HEAD");
        assert!(StdCommand::new("git")
            .args(["-C", &d, "checkout", "main"])
            .status()
            .unwrap()
            .success());

        let missing_object = git_output(
            &worker,
            &[
                "merge-base",
                "--is-ancestor",
                &dependency_commit,
                "origin/main",
            ],
        );
        assert_eq!(
            missing_object.status.code(),
            Some(128),
            "the stale clone must not have the dependency merge object"
        );

        let mgr = WorktreeManager::new();
        let first = mgr
            .fetch_base_and_verify_dependency_commits(
                &worker,
                "main",
                std::slice::from_ref(&dependency_commit),
            )
            .await
            .unwrap();
        assert_eq!(
            first,
            DependencyBaseVerification::Missing {
                merge_commit_sha: dependency_commit.clone(),
            }
        );
        assert!(
            !git_output(
                &worker,
                &["show-ref", "--verify", "refs/heads/daemon/dependent"]
            )
            .status
            .success(),
            "verification must not allocate a branch"
        );

        assert!(StdCommand::new("git")
            .args([
                "-C",
                &d,
                "merge",
                "--no-ff",
                "dependency",
                "-m",
                "Merge pull request #701 from dependency"
            ])
            .status()
            .unwrap()
            .success());
        assert!(StdCommand::new("git")
            .args(["-C", &d, "push", "origin", "main"])
            .status()
            .unwrap()
            .success());

        let second = mgr
            .fetch_base_and_verify_dependency_commits(
                &worker,
                "main",
                std::slice::from_ref(&dependency_commit),
            )
            .await
            .unwrap();
        let DependencyBaseVerification::Verified { base_sha } = second else {
            panic!("advanced base must contain dependency commit");
        };
        assert!(git_output(
            &worker,
            &["merge-base", "--is-ancestor", &dependency_commit, &base_sha]
        )
        .status
        .success());
        assert_eq!(
            mgr.find_merged_pr_commit(&worker, "main", 701)
                .await
                .unwrap(),
            Some(base_sha.clone()),
            "the GitHub metadata fallback must find the PR's merge commit on the fetched base"
        );
        assert_eq!(
            mgr.find_merged_pr_commit(&worker, "main", 702)
                .await
                .unwrap(),
            None
        );

        // A substring match for #701 would incorrectly select this newer
        // #7019 merge. The fallback must preserve the exact dependency PR.
        assert!(StdCommand::new("git")
            .args(["-C", &d, "checkout", "-b", "dependency-prefix"])
            .status()
            .unwrap()
            .success());
        assert!(StdCommand::new("git")
            .args([
                "-C",
                &d,
                "commit",
                "--allow-empty",
                "-m",
                "dependency-prefix"
            ])
            .status()
            .unwrap()
            .success());
        assert!(StdCommand::new("git")
            .args(["-C", &d, "checkout", "main"])
            .status()
            .unwrap()
            .success());
        assert!(StdCommand::new("git")
            .args([
                "-C",
                &d,
                "merge",
                "--no-ff",
                "dependency-prefix",
                "-m",
                "Merge pull request #7019 from dependency-prefix",
            ])
            .status()
            .unwrap()
            .success());
        let prefix_merge = git_rev_parse(&source, "HEAD");
        assert!(StdCommand::new("git")
            .args(["-C", &d, "push", "origin", "main"])
            .status()
            .unwrap()
            .success());
        assert_eq!(
            mgr.find_merged_pr_commit(&worker, "main", 701)
                .await
                .unwrap(),
            Some(base_sha),
            "#701 must not match the newer #7019 merge"
        );
        assert_eq!(
            mgr.find_merged_pr_commit(&worker, "main", 7019)
                .await
                .unwrap(),
            Some(prefix_merge)
        );
    }

    #[tokio::test]
    async fn verify_branch_contains_commits_prefers_local_head() {
        // A resumed dependent branch is authoritative in the daemon clone
        // (that is what `provision()` reuses). Local head must be checked
        // before falling back to `origin/<branch>` — otherwise the ancestry
        // test would read a stale remote view of the same branch.
        let tmp = tempfile::tempdir().unwrap();
        let (source, bare) = init_repo_with_bare_remote(tmp.path());
        let worker = tmp.path().join("worker");
        assert!(StdCommand::new("git")
            .args(["clone", &bare.to_string_lossy(), &worker.to_string_lossy()])
            .status()
            .unwrap()
            .success());
        let dep_commit = {
            let d = source.to_string_lossy().to_string();
            assert!(StdCommand::new("git")
                .args(["-C", &d, "commit", "--allow-empty", "-m", "dep"])
                .status()
                .unwrap()
                .success());
            let sha = git_rev_parse(&source, "HEAD");
            assert!(StdCommand::new("git")
                .args(["-C", &d, "push", "origin", "main"])
                .status()
                .unwrap()
                .success());
            sha
        };
        // Advance origin/main with an unrelated commit AFTER cutting the
        // child branch, so the branch's provenance no longer equals the
        // current base tip but ancestry to the dep is preserved.
        let w = worker.to_string_lossy().to_string();
        assert!(StdCommand::new("git")
            .args(["-C", &w, "fetch", "-q", "origin"])
            .status()
            .unwrap()
            .success());
        let branch = "daemon/child-t7";
        assert!(StdCommand::new("git")
            .args(["-C", &w, "checkout", "-q", "-b", branch, "origin/main"])
            .status()
            .unwrap()
            .success());
        assert!(StdCommand::new("git")
            .args(["-C", &w, "checkout", "-q", "main"])
            .status()
            .unwrap()
            .success());
        {
            let d = source.to_string_lossy().to_string();
            assert!(StdCommand::new("git")
                .args(["-C", &d, "commit", "--allow-empty", "-m", "unrelated"])
                .status()
                .unwrap()
                .success());
            assert!(StdCommand::new("git")
                .args(["-C", &d, "push", "origin", "main"])
                .status()
                .unwrap()
                .success());
        }

        let mgr = WorktreeManager::new();
        let outcome = mgr
            .verify_branch_contains_commits(&worker, branch, std::slice::from_ref(&dep_commit))
            .await
            .unwrap();
        assert_eq!(outcome, BranchAncestryVerification::Verified);
    }

    #[tokio::test]
    async fn verify_branch_contains_commits_reports_missing() {
        // A branch cut BEFORE the dependency merge cannot contain it. The
        // helper must name the missing merge commit so the caller can park
        // with a diagnostic that points to the exact dependency.
        let tmp = tempfile::tempdir().unwrap();
        let (source, bare) = init_repo_with_bare_remote(tmp.path());
        let worker = tmp.path().join("worker");
        assert!(StdCommand::new("git")
            .args(["clone", &bare.to_string_lossy(), &worker.to_string_lossy()])
            .status()
            .unwrap()
            .success());
        let w = worker.to_string_lossy().to_string();
        let branch = "daemon/stale-child-t8";
        assert!(StdCommand::new("git")
            .args(["-C", &w, "checkout", "-q", "-b", branch])
            .status()
            .unwrap()
            .success());
        assert!(StdCommand::new("git")
            .args(["-C", &w, "checkout", "-q", "main"])
            .status()
            .unwrap()
            .success());
        // Introduce and push the dep merge only AFTER the stale branch is
        // cut. The child never fetched or descended from it.
        let d = source.to_string_lossy().to_string();
        assert!(StdCommand::new("git")
            .args(["-C", &d, "commit", "--allow-empty", "-m", "dep"])
            .status()
            .unwrap()
            .success());
        let dep_commit = git_rev_parse(&source, "HEAD");
        assert!(StdCommand::new("git")
            .args(["-C", &d, "push", "origin", "main"])
            .status()
            .unwrap()
            .success());

        let mgr = WorktreeManager::new();
        let outcome = mgr
            .verify_branch_contains_commits(&worker, branch, std::slice::from_ref(&dep_commit))
            .await
            .unwrap();
        assert_eq!(
            outcome,
            BranchAncestryVerification::Missing {
                merge_commit_sha: dep_commit,
            }
        );
    }

    #[tokio::test]
    async fn verify_branch_contains_commits_reports_not_found() {
        let tmp = tempfile::tempdir().unwrap();
        let (_source, bare) = init_repo_with_bare_remote(tmp.path());
        let worker = tmp.path().join("worker");
        assert!(StdCommand::new("git")
            .args(["clone", &bare.to_string_lossy(), &worker.to_string_lossy()])
            .status()
            .unwrap()
            .success());
        let mgr = WorktreeManager::new();
        let outcome = mgr
            .verify_branch_contains_commits(&worker, "daemon/gone-t9", &["0".repeat(40)])
            .await
            .unwrap();
        assert_eq!(outcome, BranchAncestryVerification::NotFound);
    }

    #[tokio::test]
    async fn initial_provision_uses_each_requested_remote_target() {
        let repo_dir = tempfile::tempdir().unwrap();
        init_git_repo(repo_dir.path());
        let d = repo_dir.path().to_string_lossy().to_string();
        StdCommand::new("git")
            .args(["-C", &d, "remote", "add", "origin", &d])
            .status()
            .unwrap();

        StdCommand::new("git")
            .args(["-C", &d, "checkout", "-b", "develop"])
            .status()
            .unwrap();
        StdCommand::new("git")
            .args(["-C", &d, "commit", "--allow-empty", "-m", "develop target"])
            .status()
            .unwrap();
        let develop_head = git_rev_parse(repo_dir.path(), "develop");
        let main_head = git_rev_parse(repo_dir.path(), "main");
        assert_ne!(develop_head, main_head);
        StdCommand::new("git")
            .args(["-C", &d, "checkout", "main"])
            .status()
            .unwrap();
        let fetched = StdCommand::new("git")
            .args(["-C", &d, "fetch", "origin", "main", "develop"])
            .output()
            .unwrap();
        assert!(fetched.status.success());

        let workspace = tempfile::tempdir().unwrap();
        let mgr = WorktreeManager::new();
        for (target, expected) in [("main", main_head), ("develop", develop_head)] {
            let path = workspace.path().join(format!("{target}-worktree"));
            mgr.provision(
                repo_dir.path(),
                &format!("daemon/{target}-t1"),
                &path,
                &format!("origin/{target}"),
            )
            .await
            .unwrap();
            assert_eq!(git_rev_parse(&path, "HEAD"), expected);
            mgr.remove(repo_dir.path(), &path).await.unwrap();
        }

        let missing = mgr
            .provision(
                repo_dir.path(),
                "daemon/missing-t1",
                &workspace.path().join("missing-worktree"),
                "origin/missing-target",
            )
            .await
            .expect_err("a missing remote target must reject initial provisioning");
        assert!(missing.contains("git worktree add failed"));
    }

    #[tokio::test]
    async fn provision_remove_delete_branch_then_reprovision() {
        let repo_dir = tempfile::tempdir().unwrap();
        init_git_repo(repo_dir.path());

        let wt_dir = tempfile::tempdir().unwrap();
        let wt_path = wt_dir.path().join("worker-wt");
        let branch = "daemon/bellows-t42";

        let mgr = WorktreeManager::new();

        // First cycle: provision, remove worktree, delete branch
        mgr.provision(repo_dir.path(), branch, &wt_path, "main")
            .await
            .expect("first provision should succeed");
        assert!(wt_path.exists());

        mgr.remove(repo_dir.path(), &wt_path)
            .await
            .expect("remove should succeed");
        mgr.delete_branch(repo_dir.path(), branch).await;
        assert!(!wt_path.exists());

        // Second cycle: same branch name must succeed
        let result = mgr
            .provision(repo_dir.path(), branch, &wt_path, "main")
            .await;
        assert!(
            result.is_ok(),
            "re-provision with same branch should succeed after delete_branch: {:?}",
            result.err()
        );
        assert!(wt_path.exists());

        mgr.remove(repo_dir.path(), &wt_path).await.ok();
        mgr.delete_branch(repo_dir.path(), branch).await;
    }

    /// Recovery scenario: worktree removed but branch survives. provision()
    /// must reuse the existing branch and preserve its commits.
    #[tokio::test]
    async fn provision_reuses_existing_branch_preserving_commits() {
        let repo_dir = tempfile::tempdir().unwrap();
        init_git_repo(repo_dir.path());

        let wt_dir = tempfile::tempdir().unwrap();
        let wt_path = wt_dir.path().join("worker-wt");
        let branch = "daemon/alloy-t9";

        let mgr = WorktreeManager::new();

        // First cycle: provision, make a commit in the worktree, then remove
        // worktree WITHOUT deleting branch (simulates recovery GC).
        mgr.provision(repo_dir.path(), branch, &wt_path, "main")
            .await
            .expect("first provision");
        let d = wt_path.to_string_lossy().to_string();
        StdCommand::new("git")
            .args(["-C", &d, "commit", "--allow-empty", "-m", "worker commit"])
            .status()
            .unwrap();
        let worker_head = git_rev_parse(&wt_path, "HEAD");

        mgr.remove(repo_dir.path(), &wt_path).await.unwrap();
        // Branch still exists (recovery doesn't delete branches)
        let branch_check = StdCommand::new("git")
            .args([
                "-C",
                &repo_dir.path().to_string_lossy(),
                "rev-parse",
                "--verify",
                &format!("refs/heads/{branch}"),
            ])
            .output()
            .unwrap();
        assert!(branch_check.status.success(), "branch must survive removal");

        // Second cycle: provision should reuse the existing branch
        let wt_path2 = wt_dir.path().join("worker-wt-2");
        let result = mgr
            .provision(repo_dir.path(), branch, &wt_path2, "main")
            .await;
        assert!(
            result.is_ok(),
            "provision with existing branch should succeed: {:?}",
            result.err()
        );

        // Worker commit must be preserved
        let head_after = git_rev_parse(&wt_path2, "HEAD");
        assert_eq!(
            head_after, worker_head,
            "reused branch must preserve the worker's commits"
        );

        mgr.remove(repo_dir.path(), &wt_path2).await.ok();
        mgr.delete_branch(repo_dir.path(), branch).await;
    }

    /// Collision: provision must fail when the branch is checked out in
    /// another worktree.
    #[tokio::test]
    async fn provision_detects_worktree_collision() {
        let repo_dir = tempfile::tempdir().unwrap();
        init_git_repo(repo_dir.path());

        let wt_dir = tempfile::tempdir().unwrap();
        let wt1 = wt_dir.path().join("wt-1");
        let wt2 = wt_dir.path().join("wt-2");
        let branch = "daemon/collide-t1";

        let mgr = WorktreeManager::new();
        mgr.provision(repo_dir.path(), branch, &wt1, "main")
            .await
            .unwrap();

        let result = mgr.provision(repo_dir.path(), branch, &wt2, "main").await;
        assert!(result.is_err(), "should detect collision");
        let err = result.unwrap_err();
        assert!(
            err.contains("branch collision"),
            "error should mention collision, got: {err}"
        );

        mgr.remove(repo_dir.path(), &wt1).await.ok();
        mgr.delete_branch(repo_dir.path(), branch).await;
    }

    /// fetch_and_provision must handle a stale local branch left from a
    /// prior reviewer incarnation (delete + recreate at remote head).
    #[tokio::test]
    async fn fetch_and_provision_cleans_stale_branch() {
        let repo_dir = tempfile::tempdir().unwrap();
        init_git_repo(repo_dir.path());
        let d = repo_dir.path().to_string_lossy().to_string();

        StdCommand::new("git")
            .args(["-C", &d, "remote", "add", "origin", &d])
            .status()
            .unwrap();

        // Create a feature branch
        StdCommand::new("git")
            .args(["-C", &d, "checkout", "-b", "feature/pr-branch"])
            .status()
            .unwrap();
        StdCommand::new("git")
            .args(["-C", &d, "commit", "--allow-empty", "-m", "pr work"])
            .status()
            .unwrap();
        let feature_head = git_rev_parse(repo_dir.path(), "feature/pr-branch");

        StdCommand::new("git")
            .args(["-C", &d, "checkout", "main"])
            .status()
            .unwrap();

        // Create a stale local review branch (simulates surviving branch)
        StdCommand::new("git")
            .args(["-C", &d, "branch", "review/pr-1-Rev0", "main"])
            .status()
            .unwrap();
        let stale_head = git_rev_parse(repo_dir.path(), "review/pr-1-Rev0");
        assert_ne!(stale_head, feature_head, "stale branch should differ");

        let wt_dir = tempfile::tempdir().unwrap();
        let wt_path = wt_dir.path().join("reviewer-wt");

        let mgr = WorktreeManager::new();
        let result = mgr
            .fetch_and_provision(
                repo_dir.path(),
                "review/pr-1-Rev0",
                &wt_path,
                "feature/pr-branch",
            )
            .await;
        assert!(
            result.is_ok(),
            "fetch_and_provision with stale branch should succeed: {:?}",
            result.err()
        );

        // Must point at the remote head, not the stale branch
        let wt_head = git_rev_parse(&wt_path, "HEAD");
        assert_eq!(
            wt_head, feature_head,
            "reviewer worktree must be at remote head, not stale branch"
        );

        mgr.remove(repo_dir.path(), &wt_path).await.ok();
    }

    #[tokio::test]
    async fn delete_branch_nonexistent_does_not_error() {
        let repo_dir = tempfile::tempdir().unwrap();
        init_git_repo(repo_dir.path());

        let mgr = WorktreeManager::new();
        // Should not panic or error — best-effort
        mgr.delete_branch(repo_dir.path(), "no-such-branch").await;
    }

    #[tokio::test]
    async fn gc_removes_orphaned_worktrees() {
        let repo_dir = tempfile::tempdir().unwrap();
        init_git_repo(repo_dir.path());

        let wt_base = tempfile::tempdir().unwrap();
        let mgr = WorktreeManager::new();

        // Create two worktrees
        let wt1 = wt_base.path().join("active-wt");
        let wt2 = wt_base.path().join("orphan-wt");
        mgr.provision(repo_dir.path(), "branch-active", &wt1, "main")
            .await
            .unwrap();
        mgr.provision(repo_dir.path(), "branch-orphan", &wt2, "main")
            .await
            .unwrap();
        assert!(wt1.exists());
        assert!(wt2.exists());

        // GC with only wt1 as active — wt2 should be removed
        let active = [wt1.to_string_lossy().to_string()];
        let active_refs: Vec<&str> = active.iter().map(|s| s.as_str()).collect();
        let removed = mgr
            .gc_orphaned(repo_dir.path(), wt_base.path(), &active_refs)
            .await;

        assert_eq!(removed.len(), 1);
        assert!(wt1.exists(), "active worktree should NOT be removed");
        assert!(!wt2.exists(), "orphaned worktree should be removed");
        let listed = git_worktree_list(repo_dir.path());
        assert!(listed.contains(wt1.to_string_lossy().as_ref()));
        assert!(!listed.contains(wt2.to_string_lossy().as_ref()));

        // Clean up
        mgr.remove(repo_dir.path(), &wt1).await.ok();
    }

    #[tokio::test]
    async fn gc_leaves_unregistered_directory_under_worktree_base() {
        let repo_dir = tempfile::tempdir().unwrap();
        init_git_repo(repo_dir.path());
        let wt_base = tempfile::tempdir().unwrap();
        let foreign = wt_base.path().join("foreign-worktree");
        std::fs::create_dir(&foreign).unwrap();
        init_git_repo(&foreign);

        assert!(
            !git_worktree_list(repo_dir.path()).contains(foreign.to_string_lossy().as_ref()),
            "fixture directory must not be registered to this repository"
        );

        let removed = WorktreeManager::new()
            .gc_orphaned(repo_dir.path(), wt_base.path(), &[])
            .await;

        assert!(removed.is_empty());
        assert!(foreign.exists(), "GC must leave unregistered paths alone");
        assert!(
            git_output(&foreign, &["rev-parse", "--is-inside-work-tree"])
                .status
                .success(),
            "the foreign checkout must remain usable"
        );
        assert!(
            !git_worktree_list(repo_dir.path()).contains(foreign.to_string_lossy().as_ref()),
            "foreign path must remain absent from this repository's registration"
        );
    }

    /// Reproduce a teardown whose `git worktree remove` failed midway: the
    /// `.git` file is gone and git pruned the registration, but the directory
    /// and some contents remain at the deterministic path.
    async fn half_deleted_worktree(mgr: &WorktreeManager, repo: &Path, wt: &Path, branch: &str) {
        mgr.provision(repo, branch, wt, "main").await.unwrap();
        std::fs::write(wt.join("kept.rs"), "pub fn kept() {}\n").unwrap();
        assert!(git_output(wt, &["add", "kept.rs"]).status.success());
        assert!(git_output(wt, &["commit", "-qm", "kept"]).status.success());
        std::fs::create_dir_all(wt.join("target/debug")).unwrap();
        std::fs::write(wt.join("target/debug/leftover"), "x").unwrap();
        std::fs::remove_file(wt.join(".git")).unwrap();
        assert!(git_output(repo, &["worktree", "prune"]).status.success());
        assert!(!git_worktree_list(repo).contains(wt.to_string_lossy().as_ref()));
        assert!(wt.exists());
    }

    #[tokio::test]
    async fn stale_unregistered_directory_is_removed_and_provision_reuses_branch() {
        let repo_dir = tempfile::tempdir().unwrap();
        init_git_repo(repo_dir.path());
        let wt_base = tempfile::tempdir().unwrap();
        let wt = wt_base.path().join("Ingot-4a78-t447");
        let branch = "daemon/ingot-4a78-t447";
        let mgr = WorktreeManager::new();
        half_deleted_worktree(&mgr, repo_dir.path(), &wt, branch).await;
        let tip =
            String::from_utf8(git_output(repo_dir.path(), &["rev-parse", branch]).stdout).unwrap();

        let blocked = mgr.provision(repo_dir.path(), branch, &wt, "main").await;
        assert!(
            blocked
                .as_ref()
                .is_err_and(|e| e.contains("already exists")),
            "fixture must reproduce the observed failure: {blocked:?}"
        );

        assert_eq!(
            mgr.remove_stale_unregistered_dir(repo_dir.path(), wt_base.path(), &wt, &[])
                .await,
            Ok(true)
        );
        assert!(!wt.exists());
        mgr.provision(repo_dir.path(), branch, &wt, "main")
            .await
            .unwrap();
        assert_eq!(
            String::from_utf8(git_output(&wt, &["rev-parse", "HEAD"]).stdout).unwrap(),
            tip,
            "the reused branch keeps its commits"
        );
        assert!(wt.join("kept.rs").exists());
        assert!(!wt.join("target").exists());
        assert_eq!(
            mgr.remove_stale_unregistered_dir(
                repo_dir.path(),
                wt_base.path(),
                &wt_base.path().join("absent"),
                &[]
            )
            .await,
            Ok(false)
        );
        mgr.remove(repo_dir.path(), &wt).await.unwrap();
    }

    #[tokio::test]
    async fn stale_directory_removal_never_removes_registered_worktree() {
        let repo_dir = tempfile::tempdir().unwrap();
        init_git_repo(repo_dir.path());
        let wt_base = tempfile::tempdir().unwrap();
        let wt = wt_base.path().join("registered");
        let mgr = WorktreeManager::new();
        mgr.provision(repo_dir.path(), "registered", &wt, "main")
            .await
            .unwrap();

        let result = mgr
            .remove_stale_unregistered_dir(repo_dir.path(), wt_base.path(), &wt, &[])
            .await;

        assert!(
            result
                .as_ref()
                .is_err_and(|e| e.contains("registered worktree")),
            "{result:?}"
        );
        assert!(wt.join(".git").exists());
        assert!(git_worktree_list(repo_dir.path()).contains(wt.to_string_lossy().as_ref()));
        mgr.remove(repo_dir.path(), &wt).await.unwrap();
    }

    #[tokio::test]
    async fn stale_directory_removal_never_removes_active_agent_worktree() {
        let repo_dir = tempfile::tempdir().unwrap();
        init_git_repo(repo_dir.path());
        let wt_base = tempfile::tempdir().unwrap();
        let wt = wt_base.path().join("Active-t1");
        let mgr = WorktreeManager::new();
        half_deleted_worktree(&mgr, repo_dir.path(), &wt, "daemon/active-t1").await;

        let result = mgr
            .remove_stale_unregistered_dir(
                repo_dir.path(),
                wt_base.path(),
                &wt,
                &[wt.to_string_lossy().into_owned()],
            )
            .await;

        assert!(
            result.as_ref().is_err_and(|e| e.contains("active agent")),
            "{result:?}"
        );
        assert!(wt.join("target/debug/leftover").exists());
    }

    #[tokio::test]
    async fn stale_directory_removal_never_removes_path_outside_worktree_root() {
        let repo_dir = tempfile::tempdir().unwrap();
        init_git_repo(repo_dir.path());
        let wt_base = tempfile::tempdir().unwrap();
        let elsewhere = tempfile::tempdir().unwrap();
        let mgr = WorktreeManager::new();
        let outside = elsewhere.path().join("Stray-t2");
        half_deleted_worktree(&mgr, repo_dir.path(), &outside, "daemon/stray-t2").await;
        // A nested path under the root is not a direct child either.
        let nested = wt_base.path().join("a/Nested-t3");
        std::fs::create_dir_all(nested.join("junk")).unwrap();

        for path in [&outside, &nested] {
            let result = mgr
                .remove_stale_unregistered_dir(repo_dir.path(), wt_base.path(), path, &[])
                .await;
            assert!(
                result
                    .as_ref()
                    .is_err_and(|e| e.contains("outside worktree root")),
                "{result:?}"
            );
            assert!(path.exists());
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn stale_directory_removal_keeps_directories_holding_git_state() {
        let repo_dir = tempfile::tempdir().unwrap();
        init_git_repo(repo_dir.path());
        let wt_base = tempfile::tempdir().unwrap();
        let mgr = WorktreeManager::new();

        // A foreign repository (a `.git` directory) is never stale.
        let foreign = wt_base.path().join("foreign");
        std::fs::create_dir(&foreign).unwrap();
        init_git_repo(&foreign);
        // A `.git` file naming a live gitdir is never stale either.
        let linked = wt_base.path().join("linked");
        std::fs::create_dir(&linked).unwrap();
        std::fs::write(
            linked.join(".git"),
            format!("gitdir: {}\n", foreign.join(".git").display()),
        )
        .unwrap();
        // A symlink at the path is refused without following it.
        let link = wt_base.path().join("link");
        std::os::unix::fs::symlink(&foreign, &link).unwrap();

        for path in [&foreign, &linked, &link] {
            let result = mgr
                .remove_stale_unregistered_dir(repo_dir.path(), wt_base.path(), path, &[])
                .await;
            assert!(result.is_err(), "{}: {result:?}", path.display());
            assert!(path.exists());
        }
        assert!(foreign.join(".git").is_dir());

        // A `.git` file whose gitdir is gone is a half-deleted checkout.
        let dangling = wt_base.path().join("dangling");
        std::fs::create_dir(&dangling).unwrap();
        std::fs::write(
            dangling.join(".git"),
            format!("gitdir: {}\n", wt_base.path().join("missing").display()),
        )
        .unwrap();
        assert_eq!(
            mgr.remove_stale_unregistered_dir(repo_dir.path(), wt_base.path(), &dangling, &[])
                .await,
            Ok(true)
        );
        assert!(!dangling.exists());
    }

    #[tokio::test]
    async fn gc_unlocks_and_prunes_missing_initializing_registration() {
        let repo_dir = tempfile::tempdir().unwrap();
        init_git_repo(repo_dir.path());
        let wt_base = tempfile::tempdir().unwrap();
        let stale = wt_base.path().join("initializing-worktree");
        let mgr = WorktreeManager::new();
        mgr.provision(repo_dir.path(), "branch-initializing", &stale, "main")
            .await
            .unwrap();
        assert!(git_output(
            repo_dir.path(),
            &[
                "worktree",
                "lock",
                "--reason",
                "initializing",
                stale.to_string_lossy().as_ref(),
            ],
        )
        .status
        .success());
        std::fs::remove_dir_all(&stale).unwrap();

        let before = git_worktree_list(repo_dir.path());
        assert!(before.contains(stale.to_string_lossy().as_ref()));
        assert!(before.contains("locked initializing"));

        mgr.gc_orphaned(repo_dir.path(), wt_base.path(), &[]).await;

        assert!(!stale.exists());
        assert!(
            !git_worktree_list(repo_dir.path()).contains(stale.to_string_lossy().as_ref()),
            "unlocked stale registration must be pruned"
        );
    }

    // --- Timeout / reap tests (require Unix shims) ---

    #[cfg(unix)]
    #[tokio::test]
    async fn timeout_kills_hanging_subprocess() {
        let shim_dir = tempfile::tempdir().unwrap();
        let shim = create_hanging_shim(shim_dir.path());
        let (ft, lt) = short_timeouts();
        let mgr = WorktreeManager::with_config(shim, ft, lt);
        let tmp = tempfile::tempdir().unwrap();
        let wt = tmp.path().join("wt");

        let start = std::time::Instant::now();
        let result = mgr.provision(tmp.path(), "branch", &wt, "main").await;
        let elapsed = start.elapsed();

        assert!(result.is_err());
        let err = result.unwrap_err();
        assert!(
            err.contains("timed out"),
            "expected timeout error, got: {err}"
        );
        assert!(
            elapsed < Duration::from_secs(5),
            "should have timed out quickly, took {elapsed:?}"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn run_git_timeout_kills_reaps_and_returns() {
        let tmp = tempfile::tempdir().unwrap();
        let pid_file = tmp.path().join("child.pid");
        let mut cmd = Command::new("sh");
        cmd.args(["-c", "echo $$ > \"$PID_FILE\"; exec sleep 3600"])
            .env("PID_FILE", &pid_file);

        let start = std::time::Instant::now();
        let result = run_git(cmd, Duration::from_millis(300), "sleep").await;
        let elapsed = start.elapsed();

        assert!(result.unwrap_err().contains("timed out"));
        assert!(
            elapsed < Duration::from_secs(5),
            "run_git should return on timeout, took {elapsed:?}"
        );
        let pid = std::fs::read_to_string(&pid_file).unwrap();
        let alive = StdCommand::new("kill")
            .args(["-0", pid.trim()])
            .status()
            .unwrap()
            .success();
        assert!(!alive, "timed-out git subprocess {pid:?} was not reaped");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn run_git_sets_noninteractive_git_environment() {
        let mut cmd = Command::new("/bin/sh");
        cmd.args([
            "-c",
            "printf '%s,%s' \"$GIT_TERMINAL_PROMPT\" \"$GIT_OPTIONAL_LOCKS\"",
        ]);

        let output = run_git(cmd, Duration::from_secs(1), "git environment")
            .await
            .expect("command should run");

        assert!(output.status.success());
        assert_eq!(output.stdout, b"0,0");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn fetch_without_credentials_fails_fast_with_noninteractive_git() {
        let shim_dir = tempfile::tempdir().unwrap();
        let shim = shim_dir.path().join("git-credential-prompt");
        crate::test_exec::write_executable(
            &shim,
            "#!/bin/sh\nif [ \"$GIT_TERMINAL_PROMPT\" != 0 ] || [ \"$GIT_OPTIONAL_LOCKS\" != 0 ]; then exec sleep 3600; fi\nprintf 'authentication required\\n' >&2\nexit 1\n",
        );

        // This fixture still requires a prompt failure in under two seconds,
        // but the parallel timing suite can take longer than 300ms to start
        // the shell shim on a loaded CI runner.
        let (_, local_timeout) = short_timeouts();
        let fetch_timeout = Duration::from_secs(1);
        let mgr = WorktreeManager::with_config(shim, fetch_timeout, local_timeout);
        let repo = tempfile::tempdir().unwrap();
        let worktree = repo.path().join("worktree");

        let started = std::time::Instant::now();
        let error = mgr
            .fetch_and_provision(repo.path(), "daemon/test", &worktree, "private")
            .await
            .expect_err("credential-less fetch must fail");

        assert!(started.elapsed() < Duration::from_secs(2));
        assert!(error.contains("authentication required"), "{error}");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn stdin_git_boundary_timeout_kills_and_reaps() {
        let tmp = tempfile::tempdir().unwrap();
        let pid_file = tmp.path().join("stdin-child.pid");
        let mut cmd = Command::new("sh");
        cmd.args(["-c", "echo $$ > \"$PID_FILE\"; exec sleep 3600"])
            .env("PID_FILE", &pid_file);
        let error = run_git_with_input(
            cmd,
            b"transaction\n".to_vec(),
            Duration::from_millis(300),
            "stdin fake git",
        )
        .await
        .unwrap_err();
        assert!(error.contains("timed out"));
        let pid = std::fs::read_to_string(&pid_file).unwrap();
        let alive = StdCommand::new("kill")
            .args(["-0", pid.trim()])
            .status()
            .unwrap()
            .success();
        assert!(!alive, "stdin-boundary subprocess was not reaped");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn stdin_git_boundary_cancellation_retains_process_ownership() {
        let tmp = tempfile::tempdir().unwrap();
        let pid_file = tmp.path().join("cancel-child.pid");
        let mut cmd = Command::new("sh");
        cmd.args(["-c", "echo $$ > \"$PID_FILE\"; exec sleep 3600"])
            .env("PID_FILE", &pid_file);
        let owner = tokio::spawn(run_git_with_input(
            cmd,
            Vec::new(),
            Duration::from_millis(300),
            "cancel fake git",
        ));
        while !pid_file.exists() {
            tokio::task::yield_now().await;
        }
        owner.abort();
        tokio::time::sleep(Duration::from_millis(500)).await;
        let pid = std::fs::read_to_string(&pid_file).unwrap();
        let alive = StdCommand::new("kill")
            .args(["-0", pid.trim()])
            .status()
            .unwrap()
            .success();
        assert!(
            !alive,
            "cancelled caller orphaned stdin-boundary subprocess"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn stdin_git_boundary_continuous_output_is_bounded_and_reaped() {
        let tmp = tempfile::tempdir().unwrap();
        let pid_file = tmp.path().join("noisy-stdin-child.pid");
        let mut cmd = Command::new("sh");
        cmd.args([
            "-c",
            "echo $$ > \"$PID_FILE\"; while :; do printf 0123456789; printf abcdefghij >&2; done",
        ])
        .env("PID_FILE", &pid_file);
        let error = run_git_with_input(
            cmd,
            b"transaction\n".to_vec(),
            Duration::from_secs(5),
            "noisy stdin fake git",
        )
        .await
        .unwrap_err();
        assert!(
            error.contains("exceeded") || error.contains("overflow"),
            "unexpected error: {error}"
        );
        let pid = std::fs::read_to_string(&pid_file).unwrap();
        let alive = StdCommand::new("kill")
            .args(["-0", pid.trim()])
            .status()
            .unwrap()
            .success();
        assert!(
            !alive,
            "overflowing stdin-boundary subprocess was not reaped"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn run_git_bounds_continuous_stdout_and_stderr_and_reaps() {
        let tmp = tempfile::tempdir().unwrap();
        let pid_file = tmp.path().join("child.pid");
        let mut cmd = Command::new("sh");
        cmd.args([
            "-c",
            "echo $$ > \"$PID_FILE\"; while :; do printf 0123456789; printf abcdefghij >&2; done",
        ])
        .env("PID_FILE", &pid_file);

        let start = std::time::Instant::now();
        let error = run_git_with_limit(cmd, Duration::from_secs(5), 4096, "noisy git")
            .await
            .unwrap_err();
        let elapsed = start.elapsed();

        assert!(
            error.contains("exceeded 4096-byte limit"),
            "unexpected output-limit error: {error}"
        );
        assert!(
            elapsed < Duration::from_secs(5),
            "output limit should stop the child promptly, took {elapsed:?}"
        );
        let pid = std::fs::read_to_string(&pid_file).unwrap();
        let alive = StdCommand::new("kill")
            .args(["-0", pid.trim()])
            .status()
            .unwrap()
            .success();
        assert!(
            !alive,
            "overproducing git subprocess {pid:?} was not reaped"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn timeout_releases_mutex_for_subsequent_operations() {
        let shim_dir = tempfile::tempdir().unwrap();
        let shim = create_hanging_shim(shim_dir.path());
        let (ft, lt) = short_timeouts();
        let mgr = WorktreeManager::with_config(shim, ft, lt);
        let tmp = tempfile::tempdir().unwrap();

        // First call times out
        let r1 = mgr
            .provision(tmp.path(), "b1", &tmp.path().join("wt1"), "main")
            .await;
        let e1 = r1.unwrap_err();
        assert!(e1.contains("timed out"), "first provision: {e1}");

        // Second call also times out — proves mutex was released after first timeout
        let r2 = mgr
            .provision(tmp.path(), "b2", &tmp.path().join("wt2"), "main")
            .await;
        let e2 = r2.unwrap_err();
        assert!(e2.contains("timed out"), "second provision: {e2}");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn timeout_concurrent_callers_progress() {
        let shim_dir = tempfile::tempdir().unwrap();
        let shim = create_hanging_shim(shim_dir.path());
        let (ft, lt) = short_timeouts();
        let mgr = Arc::new(WorktreeManager::with_config(shim, ft, lt));
        let tmp = tempfile::tempdir().unwrap();
        let base = tmp.path().to_path_buf();

        let m1 = mgr.clone();
        let p1 = base.clone();
        let t1 =
            tokio::spawn(async move { m1.provision(&p1, "b1", &p1.join("wt1"), "main").await });

        let m2 = mgr.clone();
        let p2 = base.clone();
        let t2 =
            tokio::spawn(async move { m2.provision(&p2, "b2", &p2.join("wt2"), "main").await });

        let (r1, r2) = tokio::join!(t1, t2);
        assert!(r1.unwrap().unwrap_err().contains("timed out"));
        assert!(r2.unwrap().unwrap_err().contains("timed out"));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn timeout_no_orphan_worktree_corruption() {
        let repo_dir = tempfile::tempdir().unwrap();
        init_git_repo(repo_dir.path());

        let wt_dir = tempfile::tempdir().unwrap();
        let wt_path = wt_dir.path().join("test-wt");

        // Provision with real git
        let real_mgr = WorktreeManager::new();
        real_mgr
            .provision(repo_dir.path(), "test-branch", &wt_path, "main")
            .await
            .unwrap();
        assert!(wt_path.exists());

        // Try to remove with hanging shim — will timeout
        let shim_dir = tempfile::tempdir().unwrap();
        let shim = create_hanging_shim(shim_dir.path());
        let (ft, lt) = short_timeouts();
        let hang_mgr = WorktreeManager::with_config(shim, ft, lt);
        let result = hang_mgr.remove(repo_dir.path(), &wt_path).await;
        assert!(result.unwrap_err().contains("timed out"));

        // Worktree still intact — no corruption from killed subprocess
        assert!(wt_path.exists());

        // Real git can still clean up successfully
        real_mgr.remove(repo_dir.path(), &wt_path).await.unwrap();
        assert!(!wt_path.exists());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn gc_orphaned_timeout_leaves_unregistered_directory() {
        let repo_dir = tempfile::tempdir().unwrap();
        init_git_repo(repo_dir.path());

        let wt_base = tempfile::tempdir().unwrap();
        let orphan = wt_base.path().join("orphan-wt");
        std::fs::create_dir(&orphan).unwrap();

        // Hanging shim — GC cannot prove registration, so it must leave the
        // directory alone rather than falling back to filesystem deletion.
        let shim_dir = tempfile::tempdir().unwrap();
        let shim = create_hanging_shim(shim_dir.path());
        let (ft, lt) = short_timeouts();
        let mgr = WorktreeManager::with_config(shim, ft, lt);

        let removed = mgr.gc_orphaned(repo_dir.path(), wt_base.path(), &[]).await;
        assert!(removed.is_empty());
        assert!(orphan.exists());
    }

    /// Shim that logs argv, fails the git subcommand named by `fail_on` with a recognisable
    /// diagnostic, and delegates everything else to the real git.
    #[cfg(unix)]
    fn create_failing_probe_shim(dir: &Path, fail_on: &str) -> (PathBuf, PathBuf) {
        let shim = dir.join("git-probe-fail");
        let log = dir.join("argv.log");
        let script = format!(
            "#!/bin/sh\necho \"$@\" >> '{}'\ncase \"$*\" in *'{fail_on}'*) echo 'probe-boom' >&2; exit 128;; esac\nexec git \"$@\"\n",
            log.display()
        );
        crate::test_exec::write_executable(&shim, script);
        (shim, log)
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn provision_fails_loudly_when_worktree_list_probe_fails() {
        let repo_dir = tempfile::tempdir().unwrap();
        init_git_repo(repo_dir.path());
        // A prior incarnation left the branch behind, not checked out anywhere.
        assert!(git_output(repo_dir.path(), &["branch", "leftover", "main"])
            .status
            .success());
        let shim_dir = tempfile::tempdir().unwrap();
        let (shim, _log) = create_failing_probe_shim(shim_dir.path(), "worktree list");
        let (ft, lt) = (Duration::from_secs(10), Duration::from_secs(10));
        let mgr = WorktreeManager::with_config(shim, ft, lt);
        let wt = tempfile::tempdir().unwrap().path().join("wt");

        let err = mgr
            .provision(repo_dir.path(), "leftover", &wt, "main")
            .await
            .unwrap_err();
        assert!(
            err.contains("git worktree list failed") && err.contains("probe-boom"),
            "probe failure must surface its real cause, got: {err}"
        );
        assert!(!wt.exists(), "must not proceed past a failed probe");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn provision_fails_loudly_when_branch_probe_errors() {
        let repo_dir = tempfile::tempdir().unwrap();
        init_git_repo(repo_dir.path());
        let shim_dir = tempfile::tempdir().unwrap();
        let (shim, _log) = create_failing_probe_shim(shim_dir.path(), "show-ref");
        let (ft, lt) = (Duration::from_secs(10), Duration::from_secs(10));
        let mgr = WorktreeManager::with_config(shim, ft, lt);
        let wt = tempfile::tempdir().unwrap().path().join("wt");

        let err = mgr
            .provision(repo_dir.path(), "fresh", &wt, "main")
            .await
            .unwrap_err();
        assert!(
            err.contains("git show-ref --verify") && err.contains("probe-boom"),
            "got: {err}"
        );
        assert!(!wt.exists());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn probe_timeout_is_an_error_not_a_missing_branch() {
        let repo_dir = tempfile::tempdir().unwrap();
        init_git_repo(repo_dir.path());
        let shim_dir = tempfile::tempdir().unwrap();
        let shim = create_hanging_shim(shim_dir.path());
        let (ft, lt) = short_timeouts();
        let mgr = WorktreeManager::with_config(shim, ft, lt);
        let err = mgr
            .branch_exists_unlocked(repo_dir.path(), "main")
            .await
            .unwrap_err();
        assert!(err.contains("timed out"), "{err}");
        let err = mgr
            .find_worktree_for_branch_unlocked(repo_dir.path(), "main")
            .await
            .unwrap_err();
        assert!(err.contains("timed out"), "{err}");
    }

    #[tokio::test]
    async fn probes_distinguish_missing_from_present_with_real_git() {
        let repo_dir = tempfile::tempdir().unwrap();
        init_git_repo(repo_dir.path());
        let mgr = WorktreeManager::new();
        assert!(mgr
            .branch_exists_unlocked(repo_dir.path(), "main")
            .await
            .unwrap());
        assert!(!mgr
            .branch_exists_unlocked(repo_dir.path(), "no-such-branch")
            .await
            .unwrap());
        assert!(mgr
            .find_worktree_for_branch_unlocked(repo_dir.path(), "no-such-branch")
            .await
            .unwrap()
            .is_none());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn daemon_git_invocations_disable_fsmonitor() {
        let repo_dir = tempfile::tempdir().unwrap();
        init_git_repo(repo_dir.path());
        let shim_dir = tempfile::tempdir().unwrap();
        let (shim, log) = create_failing_probe_shim(shim_dir.path(), "never-matches-anything");
        let (ft, lt) = (Duration::from_secs(10), Duration::from_secs(10));
        let mgr = WorktreeManager::with_config(shim, ft, lt);
        let wt = tempfile::tempdir().unwrap().path().join("wt");
        mgr.provision(repo_dir.path(), "fsm-branch", &wt, "main")
            .await
            .unwrap();
        let logged = std::fs::read_to_string(&log).unwrap();
        let lines: Vec<&str> = logged.lines().collect();
        assert!(!lines.is_empty());
        for line in lines {
            assert!(
                line.starts_with("-c core.fsmonitor=false "),
                "every daemon git call must disable fsmonitor: {line}"
            );
        }
    }

    #[tokio::test]
    async fn verify_head_sha_matches() {
        let repo_dir = tempfile::tempdir().unwrap();
        init_git_repo(repo_dir.path());

        let wt_dir = tempfile::tempdir().unwrap();
        let wt_path = wt_dir.path().join("verify-wt");

        let mgr = WorktreeManager::new();
        mgr.provision(repo_dir.path(), "verify-branch", &wt_path, "main")
            .await
            .unwrap();

        let expected_sha = git_rev_parse(&wt_path, "HEAD");
        assert!(mgr.verify_head_sha(&wt_path, &expected_sha).await.is_ok());

        mgr.remove(repo_dir.path(), &wt_path).await.ok();
    }

    #[tokio::test]
    async fn verify_head_sha_mismatch_fails() {
        let repo_dir = tempfile::tempdir().unwrap();
        init_git_repo(repo_dir.path());

        let wt_dir = tempfile::tempdir().unwrap();
        let wt_path = wt_dir.path().join("mismatch-wt");

        let mgr = WorktreeManager::new();
        mgr.provision(repo_dir.path(), "mismatch-branch", &wt_path, "main")
            .await
            .unwrap();

        let result = mgr
            .verify_head_sha(&wt_path, "0000000000000000000000000000000000000000")
            .await;
        assert!(result.is_err(), "must fail on SHA mismatch");
        let err = result.unwrap_err();
        assert!(
            err.contains("mismatch"),
            "error should mention mismatch: {err}"
        );

        mgr.remove(repo_dir.path(), &wt_path).await.ok();
    }

    #[test]
    fn captured_git_output_rejects_invalid_utf8_and_nul() {
        assert_eq!(
            git_diagnostic(b"fatal: cannot lock ref\0detail"),
            "git output rejected: contains embedded NUL"
        );
        assert_eq!(
            git_diagnostic(&[b'f', b'a', 0x80]),
            "git output rejected: invalid UTF-8"
        );
        assert_eq!(
            git_diagnostic(b" fatal: missing ref\n"),
            "fatal: missing ref"
        );
    }

    #[test]
    fn push_rejection_rejects_unsafe_captured_output() {
        let invalid = push_rejection("refs/heads/daemon/test", true, &[b'f', b'a', 0x80]);
        assert_eq!(
            invalid,
            "daemon push to new branch refs/heads/daemon/test rejected:\nstderr:\n\
             git output rejected: invalid UTF-8"
        );
        let nul = push_rejection("refs/heads/daemon/test", false, b"remote\0output");
        assert_eq!(
            nul,
            "daemon push to refs/heads/daemon/test rejected:\nstderr:\n\
             git output rejected: contains embedded NUL"
        );
        let plain = push_rejection("refs/heads/daemon/test", false, b"error: rejected\n");
        assert!(plain.ends_with("stderr:\nerror: rejected"), "{plain}");
        for error in [&invalid, &nul, &plain] {
            assert!(!error.contains("hook-stdout"), "{error}");
        }
        let oversized = push_rejection(
            "refs/heads/daemon/test",
            false,
            format!("head\n{}\ntail", "x".repeat(4 * PUSH_REJECTION_MAX_BYTES)).as_bytes(),
        );
        assert!(oversized.len() <= PUSH_REJECTION_MAX_BYTES);
        assert!(oversized.contains("stderr:\nhead"), "{oversized}");
        assert!(oversized.ends_with("tail"), "{oversized}");
    }

    /// Repo with a real bare `origin` remote and `main` pushed. Returns
    /// (repo dir, bare remote dir) inside `base`.
    /// The daemon push URL naming a test bare remote, as startup resolves it.
    fn file_url(bare: &Path) -> String {
        format!("file://{}", bare.display())
    }

    fn init_repo_with_bare_remote(base: &Path) -> (PathBuf, PathBuf) {
        let bare = base.join("origin.git");
        let repo = base.join("repo");
        std::fs::create_dir_all(&repo).unwrap();
        assert!(
            StdCommand::new("git")
                .args(["init", "--bare", "-b", "main", &bare.to_string_lossy()])
                .output()
                .unwrap()
                .status
                .success(),
            "git init --bare failed"
        );
        init_git_repo(&repo);
        let d = repo.to_string_lossy().to_string();
        StdCommand::new("git")
            .args(["-C", &d, "remote", "add", "origin", &bare.to_string_lossy()])
            .status()
            .unwrap();
        assert!(
            StdCommand::new("git")
                .args(["-C", &d, "push", "origin", "main"])
                .output()
                .unwrap()
                .status
                .success(),
            "push main failed"
        );
        (repo, bare)
    }

    /// Create `branch` in the repo with one commit and push it to origin,
    /// leaving the repo back on `main`. Returns the pushed tip SHA.
    fn push_branch(repo: &Path, branch: &str) -> String {
        let d = repo.to_string_lossy().to_string();
        StdCommand::new("git")
            .args(["-C", &d, "checkout", "-b", branch])
            .output()
            .unwrap();
        StdCommand::new("git")
            .args(["-C", &d, "commit", "--allow-empty", "-m", "pr work"])
            .output()
            .unwrap();
        assert!(
            StdCommand::new("git")
                .args(["-C", &d, "push", "origin", branch])
                .output()
                .unwrap()
                .status
                .success(),
            "push {branch} failed"
        );
        let tip = git_rev_parse(repo, branch);
        StdCommand::new("git")
            .args(["-C", &d, "checkout", "main"])
            .output()
            .unwrap();
        tip
    }

    fn git_output(dir: &Path, args: &[&str]) -> std::process::Output {
        let mut cmd = StdCommand::new("git");
        cmd.arg("-C").arg(dir).args(args);
        cmd.output().unwrap()
    }

    /// Plant a `pre-push` hook that records itself in `tripwire` and rejects,
    /// both in `repo`'s default hooks directory and through a configured
    /// `core.hooksPath` (which shared-config worktrees inherit).
    #[cfg(unix)]
    fn plant_pre_push_tripwire(repo: &Path, base: &Path, tripwire: &Path) {
        let script = format!(
            "#!/bin/sh\necho pre-push >> '{}'\necho 'PREFLIGHT: FAIL planted hook'\nexit 1\n",
            tripwire.display()
        );
        let hooks = base.join("planted-hooks");
        std::fs::create_dir(&hooks).unwrap();
        crate::serve::hostile_git::write_executable(hooks.join("pre-push"), &script);
        crate::serve::hostile_git::write_executable(repo.join(".git/hooks/pre-push"), &script);
        assert!(git_output(
            repo,
            &["config", "core.hooksPath", &hooks.to_string_lossy()]
        )
        .status
        .success());
    }

    /// Make the bare remote reject every push with `script` as `pre-receive`.
    /// Remote-side hooks are the remote's own policy and still run.
    #[cfg(unix)]
    fn install_rejecting_pre_receive(bare: &Path, script: &str) {
        crate::serve::hostile_git::write_executable(bare.join("hooks/pre-receive"), script);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn daemon_push_skips_planted_pre_push_hook_and_records_remote_stderr() {
        let tmp = tempfile::tempdir().unwrap();
        let (repo, bare) = init_repo_with_bare_remote(tmp.path());
        let mgr = WorktreeManager::new().with_push_url(file_url(&bare));
        let tripwire = tmp.path().join("tripwire");

        let pr_head = "fix/rejected-pr";
        let remote_tip = push_branch(&repo, pr_head);
        let existing_wt = tmp.path().join("existing-wt");
        mgr.fetch_and_provision(&repo, "remediation/Rejected-t92", &existing_wt, pr_head)
            .await
            .unwrap();
        assert!(
            git_output(&existing_wt, &["commit", "--allow-empty", "-m", "work"])
                .status
                .success()
        );
        let existing_sha = git_rev_parse(&existing_wt, "HEAD");

        let new_branch = "daemon/rejected-t92";
        let new_wt = tmp.path().join("new-wt");
        mgr.provision(&repo, new_branch, &new_wt, "origin/main")
            .await
            .unwrap();
        assert!(
            git_output(&new_wt, &["commit", "--allow-empty", "-m", "work"])
                .status
                .success()
        );
        let new_sha = git_rev_parse(&new_wt, "HEAD");

        plant_pre_push_tripwire(&repo, tmp.path(), &tripwire);
        // The plant is live: git itself runs it for an ordinary push.
        assert!(!git_output(&new_wt, &["hook", "run", "pre-push"])
            .status
            .success());
        assert_eq!(std::fs::read_to_string(&tripwire).unwrap(), "pre-push\n");
        std::fs::remove_file(&tripwire).unwrap();

        // Daemon pushes succeed without running the planted hook.
        mgr.push_new_branch(&new_wt, new_branch, &new_sha)
            .await
            .expect("new branch push must not run the planted pre-push hook");
        mgr.push_to_pr_head(&existing_wt, pr_head, &remote_tip, &existing_sha, "main")
            .await
            .expect("PR head push must not run the planted pre-push hook");
        assert_eq!(git_rev_parse(&bare, new_branch), new_sha);
        assert_eq!(git_rev_parse(&bare, pr_head), existing_sha);
        assert!(!tripwire.exists(), "daemon push ran the planted hook");

        // A remote rejection still records git's and the remote's stderr.
        assert!(
            git_output(&existing_wt, &["commit", "--allow-empty", "-m", "more"])
                .status
                .success()
        );
        let next_sha = git_rev_parse(&existing_wt, "HEAD");
        install_rejecting_pre_receive(
            &bare,
            "#!/bin/sh\necho 'REMOTE: FAIL known remote marker' >&2\nexit 1\n",
        );
        let new_error = mgr
            .push_new_branch(&new_wt, "daemon/rejected-again-t92", &new_sha)
            .await
            .expect_err("new branch push must be rejected by the remote");
        let existing_error = mgr
            .push_to_pr_head(&existing_wt, pr_head, &existing_sha, &next_sha, "main")
            .await
            .expect_err("existing branch push must be rejected by the remote");

        for error in [&new_error, &existing_error] {
            assert!(!error.contains("hook-stdout"), "{error}");
            assert!(!error.contains("PREFLIGHT"), "{error}");
            assert!(error.contains("stderr:\n"), "{error}");
            assert!(
                error.contains("REMOTE: FAIL known remote marker"),
                "{error}"
            );
            assert!(error.contains("failed to push some refs"), "{error}");
        }
        assert!(!tripwire.exists(), "daemon push ran the planted hook");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn rejected_daemon_push_middle_truncates_oversized_remote_output() {
        let tmp = tempfile::tempdir().unwrap();
        let (repo, bare) = init_repo_with_bare_remote(tmp.path());
        let mgr = WorktreeManager::new().with_push_url(file_url(&bare));
        let branch = "daemon/oversized-remote-t92";
        let worktree = tmp.path().join("worktree");
        mgr.provision(&repo, branch, &worktree, "origin/main")
            .await
            .unwrap();
        assert!(
            git_output(&worktree, &["commit", "--allow-empty", "-m", "work"])
                .status
                .success()
        );
        let source_sha = git_rev_parse(&worktree, "HEAD");
        install_rejecting_pre_receive(
            &bare,
            "#!/bin/sh\necho 'REMOTE: FAIL remote headline' >&2\ni=0\nwhile [ \"$i\" -lt 4096 ]; do printf x >&2; i=$((i + 1)); done\necho >&2\necho 'REMOTE: FAIL remote tail' >&2\nexit 1\n",
        );

        let error = mgr
            .push_new_branch(&worktree, branch, &source_sha)
            .await
            .expect_err("push must be rejected by the remote");
        assert!(error.len() <= PUSH_REJECTION_MAX_BYTES, "{}", error.len());
        assert!(error.contains("REMOTE: FAIL remote headline"), "{error}");
        assert!(error.contains("failed to push some refs"), "{error}");
        assert!(error.contains("<middle truncated>"), "{error}");
        assert!(!error.contains("hook-stdout"), "{error}");
    }

    #[cfg(unix)]
    fn add_continuation_fixture_files(repo: &Path) {
        std::fs::write(repo.join("shared.txt"), "base\n").unwrap();
        assert!(git_output(repo, &["add", "."]).status.success());
        assert!(git_output(repo, &["commit", "-m", "continuation fixture"])
            .status
            .success());
        assert!(git_output(repo, &["push", "origin", "main"])
            .status
            .success());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn continuation_clean_non_main_base_publishes_fast_forward() {
        let tmp = tempfile::tempdir().unwrap();
        let (repo, bare) = init_repo_with_bare_remote(tmp.path());
        add_continuation_fixture_files(&repo);
        assert!(git_output(&repo, &["config", "merge.ff", "only"])
            .status
            .success());
        let pr_head = "fix/clean-continuation";

        assert!(git_output(&repo, &["checkout", "-b", "develop"])
            .status
            .success());
        assert!(git_output(&repo, &["push", "origin", "develop"])
            .status
            .success());
        assert!(git_output(&repo, &["checkout", "-b", pr_head])
            .status
            .success());
        std::fs::write(repo.join("feature.txt"), "feature\n").unwrap();
        assert!(git_output(&repo, &["add", "feature.txt"]).status.success());
        assert!(git_output(&repo, &["commit", "-m", "PR work"])
            .status
            .success());
        assert!(git_output(&repo, &["push", "origin", pr_head])
            .status
            .success());
        let remote_pr_head = git_rev_parse(&repo, "HEAD");

        assert!(git_output(&repo, &["checkout", "develop"]).status.success());
        std::fs::write(repo.join("base-only-a.txt"), "advanced base A\n").unwrap();
        assert!(git_output(&repo, &["add", "base-only-a.txt"])
            .status
            .success());
        assert!(git_output(
            &repo,
            &[
                "commit",
                "-m",
                "advance base cleanly A",
                "-m",
                "Co-Authored-By: Base-A <base-a@example.invalid>",
            ]
        )
        .status
        .success());
        std::fs::write(repo.join("base-only-b.txt"), "advanced base B\n").unwrap();
        assert!(git_output(&repo, &["add", "base-only-b.txt"])
            .status
            .success());
        assert!(git_output(
            &repo,
            &[
                "commit",
                "-m",
                "advance base cleanly B",
                "-m",
                "Co-Authored-By: Base-B <base-b@example.invalid>",
            ]
        )
        .status
        .success());
        assert!(git_output(&repo, &["push", "origin", "develop"])
            .status
            .success());
        let base_head = git_rev_parse(&repo, "HEAD");

        let mgr = WorktreeManager::new().with_push_url(file_url(&bare));
        let worktree = tmp.path().join("clean-continuation-wt");
        mgr.fetch_and_provision(&repo, "remediation/Clean-t353", &worktree, pr_head)
            .await
            .expect("provision exact PR head");
        mgr.verify_head_sha(&worktree, &remote_pr_head)
            .await
            .expect("verify exact PR head before integration");
        assert_eq!(
            mgr.integrate_continuation_base(&worktree, "develop")
                .await
                .expect("clean base integration"),
            ContinuationBaseMerge::Clean
        );
        let merge_head = git_rev_parse(&worktree, "HEAD");
        let merge_parents = git_output(&worktree, &["rev-list", "--parents", "-n", "1", "HEAD"]);
        assert!(merge_parents.status.success());
        assert_eq!(
            String::from_utf8_lossy(&merge_parents.stdout)
                .split_whitespace()
                .count(),
            3,
            "a divergent clean continuation must retain both parents even with merge.ff=only"
        );
        assert_ne!(merge_head, remote_pr_head);
        assert_ne!(merge_head, base_head);
        std::fs::write(worktree.join("worker.txt"), "worker continuation\n").unwrap();
        assert!(git_output(&worktree, &["add", "worker.txt"])
            .status
            .success());
        assert!(git_output(
            &worktree,
            &[
                "commit",
                "-m",
                "finish clean continuation",
                "-m",
                "Co-Authored-By: Continue-Worker <continue-worker@example.invalid>",
            ]
        )
        .status
        .success());
        let integrated_head = git_rev_parse(&worktree, "HEAD");
        for ancestor in [&remote_pr_head, &base_head] {
            assert!(
                git_output(
                    &worktree,
                    &["merge-base", "--is-ancestor", ancestor, &integrated_head]
                )
                .status
                .success(),
                "integrated continuation must contain {ancestor}"
            );
        }

        mgr.disable_push(&worktree)
            .await
            .expect("worker push lockout");
        mgr.push_to_pr_head(
            &worktree,
            pr_head,
            &remote_pr_head,
            &integrated_head,
            "develop",
        )
        .await
        .expect("daemon publication must fast-forward the PR head");
        assert_eq!(git_rev_parse(&bare, pr_head), integrated_head);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn continuation_conflict_remains_mergeable_and_publishes() {
        let tmp = tempfile::tempdir().unwrap();
        let (repo, bare) = init_repo_with_bare_remote(tmp.path());
        add_continuation_fixture_files(&repo);
        let pr_head = "fix/conflicting-continuation";

        assert!(git_output(&repo, &["checkout", "-b", pr_head])
            .status
            .success());
        std::fs::write(repo.join("shared.txt"), "PR version\n").unwrap();
        assert!(git_output(&repo, &["add", "shared.txt"]).status.success());
        assert!(git_output(&repo, &["commit", "-m", "PR conflicting work"])
            .status
            .success());
        assert!(git_output(&repo, &["push", "origin", pr_head])
            .status
            .success());
        let remote_pr_head = git_rev_parse(&repo, "HEAD");

        assert!(git_output(&repo, &["checkout", "main"]).status.success());
        std::fs::write(repo.join("base-only.txt"), "base session A\n").unwrap();
        assert!(git_output(&repo, &["add", "base-only.txt"])
            .status
            .success());
        assert!(git_output(
            &repo,
            &[
                "commit",
                "-m",
                "advance base session A",
                "-m",
                "Co-Authored-By: Base-A <base-a@example.invalid>",
            ]
        )
        .status
        .success());
        std::fs::write(repo.join("shared.txt"), "base version\n").unwrap();
        assert!(git_output(&repo, &["add", "shared.txt"]).status.success());
        assert!(git_output(
            &repo,
            &[
                "commit",
                "-m",
                "advance base conflict",
                "-m",
                "Co-Authored-By: Base-B <base-b@example.invalid>",
            ]
        )
        .status
        .success());
        assert!(git_output(&repo, &["push", "origin", "main"])
            .status
            .success());
        let base_head = git_rev_parse(&repo, "HEAD");

        let mgr = WorktreeManager::new().with_push_url(file_url(&bare));
        let worktree = tmp.path().join("conflicting-continuation-wt");
        mgr.fetch_and_provision(&repo, "remediation/Conflict-t353", &worktree, pr_head)
            .await
            .expect("provision exact PR head");
        mgr.verify_head_sha(&worktree, &remote_pr_head)
            .await
            .expect("verify exact PR head before integration");
        assert_eq!(
            mgr.integrate_continuation_base(&worktree, "main")
                .await
                .expect("conflict is a prepared continuation state"),
            ContinuationBaseMerge::Conflicted
        );
        assert_eq!(git_rev_parse(&worktree, "HEAD"), remote_pr_head);
        assert_eq!(git_rev_parse(&worktree, "MERGE_HEAD"), base_head);
        assert!(
            !git_output(&worktree, &["diff", "--quiet", "--diff-filter=U"])
                .status
                .success(),
            "prepared worktree must retain unresolved conflict state"
        );

        std::fs::write(worktree.join("shared.txt"), "resolved continuation\n").unwrap();
        assert!(git_output(&worktree, &["add", "shared.txt"])
            .status
            .success());
        assert!(git_output(
            &worktree,
            &[
                "commit",
                "-m",
                "Merge origin/main into continuation",
                "-m",
                "Co-Authored-By: Continue-Worker <continue-worker@example.invalid>",
            ]
        )
        .status
        .success());
        let resolved_head = git_rev_parse(&worktree, "HEAD");
        for ancestor in [&remote_pr_head, &base_head] {
            assert!(
                git_output(
                    &worktree,
                    &["merge-base", "--is-ancestor", ancestor, &resolved_head]
                )
                .status
                .success(),
                "resolved merge must contain {ancestor}"
            );
        }

        mgr.disable_push(&worktree)
            .await
            .expect("worker push lockout");
        mgr.push_to_pr_head(&worktree, pr_head, &remote_pr_head, &resolved_head, "main")
            .await
            .expect("resolved conflict must publish without parking");
        assert_eq!(git_rev_parse(&bare, pr_head), resolved_head);
    }

    /// Regression (2026-07-29 mass rework burn): a PR head branch held in
    /// someone else's worktree must not block remediation provisioning. The
    /// daemon checks out a run-unique local name and only fetches the PR head.
    #[tokio::test]
    async fn remediation_provisions_while_pr_head_held_by_other_worktree() {
        let tmp = tempfile::tempdir().unwrap();
        let (repo, _bare) = init_repo_with_bare_remote(tmp.path());
        let pr_head = "fix/some-pr-branch";
        let remote_tip = push_branch(&repo, pr_head);

        // An external worktree (a human's checkout) holds the PR head branch.
        let external_wt = tmp.path().join("human-wt");
        assert!(
            git_output(
                &repo,
                &["worktree", "add", &external_wt.to_string_lossy(), pr_head],
            )
            .status
            .success(),
            "external worktree add failed"
        );

        let mgr = WorktreeManager::new();
        let local_branch = "remediation/Alloy-t235";
        let wt_path = tmp.path().join("remediation-wt");
        let result = mgr
            .fetch_and_provision(&repo, local_branch, &wt_path, pr_head)
            .await;
        assert!(
            result.is_ok(),
            "remediation provisioning must not collide with an externally \
             held PR head: {:?}",
            result.err()
        );
        assert_eq!(
            git_rev_parse(&wt_path, "HEAD"),
            remote_tip,
            "remediation worktree must sit at the PR head tip"
        );
        let current = String::from_utf8_lossy(
            &git_output(&wt_path, &["rev-parse", "--abbrev-ref", "HEAD"]).stdout,
        )
        .trim()
        .to_string();
        assert_eq!(
            current, local_branch,
            "remediation worktree must check out the namespaced local branch"
        );

        mgr.remove(&repo, &wt_path).await.ok();
        mgr.delete_branch(&repo, local_branch).await;
    }

    #[tokio::test]
    async fn daemon_push_to_pr_head_rejects_stale_authoritative_sha() {
        let tmp = tempfile::tempdir().unwrap();
        let (repo, bare) = init_repo_with_bare_remote(tmp.path());
        let pr_head = "fix/stale-pr";
        let remote_tip = push_branch(&repo, pr_head);
        let mgr = WorktreeManager::new().with_push_url(file_url(&bare));
        let wt_path = tmp.path().join("remediation-wt");
        mgr.fetch_and_provision(&repo, "remediation/Brass-t10", &wt_path, pr_head)
            .await
            .expect("provision");
        assert!(
            git_output(&wt_path, &["commit", "--allow-empty", "-m", "fix"])
                .status
                .success()
        );
        let source_sha = git_rev_parse(&wt_path, "HEAD");

        let result = mgr
            .push_to_pr_head(
                &wt_path,
                pr_head,
                "not-the-authoritative-sha",
                &source_sha,
                "main",
            )
            .await;
        assert!(
            result
                .as_ref()
                .is_err_and(|error| error.contains("PR head changed before daemon push")),
            "stale PR head must fail closed: {result:?}"
        );
        assert_eq!(
            git_rev_parse(&bare, pr_head),
            remote_tip,
            "a rejected daemon push must leave the remote PR head unchanged"
        );

        mgr.remove(&repo, &wt_path).await.ok();
        mgr.delete_branch(&repo, "remediation/Brass-t10").await;
    }

    #[tokio::test]
    async fn daemon_push_to_pr_head_rejects_rewritten_published_lineage_before_push() {
        let tmp = tempfile::tempdir().unwrap();
        let (repo, bare) = init_repo_with_bare_remote(tmp.path());
        let pr_head = "fix/rewritten-pr";
        let published_tip = push_branch(&repo, pr_head);

        assert!(git_output(&repo, &["checkout", "main"]).status.success());
        assert!(git_output(
            &repo,
            &[
                "commit",
                "--allow-empty",
                "-m",
                "replacement based on newer main"
            ]
        )
        .status
        .success());
        let rewritten_source = git_rev_parse(&repo, "HEAD");
        assert!(
            !git_output(
                &repo,
                &[
                    "merge-base",
                    "--is-ancestor",
                    &published_tip,
                    &rewritten_source,
                ]
            )
            .status
            .success(),
            "fixture must model a rebased/squash-rebuilt PR lineage"
        );

        let error = WorktreeManager::new()
            .with_push_url(file_url(&bare))
            .push_to_pr_head(&repo, pr_head, &published_tip, &rewritten_source, "main")
            .await
            .expect_err("rewritten published ancestry must fail before push");
        assert!(error.contains("rewrites published PR head"), "{error}");
        assert!(
            error.contains("merge the base branch instead of rebasing"),
            "{error}"
        );
        assert_eq!(
            git_rev_parse(&bare, pr_head),
            published_tip,
            "ancestry rejection must leave the remote PR branch unchanged"
        );
    }

    #[tokio::test]
    async fn daemon_push_uses_durable_source_when_head_mutates_after_intent() {
        let tmp = tempfile::tempdir().unwrap();
        let (repo, bare) = init_repo_with_bare_remote(tmp.path());
        let pr_head = "fix/source-sha";
        let remote_tip = push_branch(&repo, pr_head);
        let mgr = WorktreeManager::new().with_push_url(file_url(&bare));
        let wt_path = tmp.path().join("remediation-wt");
        mgr.fetch_and_provision(&repo, "remediation/Source-t14", &wt_path, pr_head)
            .await
            .expect("provision");
        assert!(
            git_output(&wt_path, &["commit", "--allow-empty", "-m", "intent A"])
                .status
                .success()
        );
        let intent_sha = git_rev_parse(&wt_path, "HEAD");
        assert!(
            git_output(&wt_path, &["commit", "--allow-empty", "-m", "later B"])
                .status
                .success()
        );
        let mutable_head = git_rev_parse(&wt_path, "HEAD");
        assert_ne!(intent_sha, mutable_head);

        mgr.push_to_pr_head(&wt_path, pr_head, &remote_tip, &intent_sha, "main")
            .await
            .expect("exact durable source must publish");
        assert_eq!(git_rev_parse(&bare, pr_head), intent_sha);
        assert_ne!(git_rev_parse(&bare, pr_head), mutable_head);
    }

    /// A crash-window replay with no accepted replacement delivery must keep
    /// publishing the exact pinned intent even if another worktree HEAD moves.
    /// The serve layer explicitly supersedes this pin only when a parked
    /// rework retry completes a new delivery round.
    #[tokio::test]
    async fn publication_pin_replays_exact_source_after_branch_cleanup() {
        let tmp = tempfile::tempdir().unwrap();
        let (repo, bare) = init_repo_with_bare_remote(tmp.path());
        let pr_head = "fix/publication-retry";
        let remote_tip = push_branch(&repo, pr_head);
        let mgr = WorktreeManager::new().with_push_url(file_url(&bare));

        let first_wt = tmp.path().join("first-remediation");
        let first_branch = "remediation/First-t263";
        mgr.fetch_and_provision(&repo, first_branch, &first_wt, pr_head)
            .await
            .expect("first remediation provision");
        assert!(
            git_output(&first_wt, &["commit", "--allow-empty", "-m", "intent A"])
                .status
                .success()
        );
        let intent_sha = git_rev_parse(&first_wt, "HEAD");
        mgr.pin_publication_source(&first_wt, 263, &intent_sha)
            .await
            .expect("pin exact publication source before remote operations");

        // Publication parks and normal slot cleanup removes all run-local
        // reachability. Only the daemon-owned pin is allowed to retain A.
        mgr.remove(&repo, &first_wt)
            .await
            .expect("remove first worktree");
        mgr.delete_branch(&repo, first_branch).await;
        assert!(!git_output(
            &repo,
            &[
                "show-ref",
                "--verify",
                &format!("refs/heads/{first_branch}")
            ]
        )
        .status
        .success());

        let retry_wt = tmp.path().join("retry-remediation");
        let retry_branch = "remediation/Retry-t263";
        mgr.fetch_and_provision(&repo, retry_branch, &retry_wt, pr_head)
            .await
            .expect("replacement remediation provision");
        assert!(git_output(
            &retry_wt,
            &["commit", "--allow-empty", "-m", "replacement HEAD B"]
        )
        .status
        .success());
        let unrelated_head = git_rev_parse(&retry_wt, "HEAD");
        assert_ne!(unrelated_head, intent_sha);

        mgr.push_to_pr_head(&retry_wt, pr_head, &remote_tip, &intent_sha, "main")
            .await
            .expect("crash replay must retain the durable intent source");
        assert_eq!(git_rev_parse(&bare, pr_head), intent_sha);
        assert_ne!(git_rev_parse(&bare, pr_head), unrelated_head);

        mgr.retire_publication_source(&repo, 263, &intent_sha)
            .await
            .expect("successful lifecycle handoff retires the pin");
        assert!(
            !git_output(
                &repo,
                &[
                    "show-ref",
                    "--verify",
                    &WorktreeManager::publication_ref(263),
                ],
            )
            .status
            .success(),
            "retired publication source must not leak a permanent Git ref"
        );
    }

    #[tokio::test]
    async fn publication_ref_reconciliation_restores_intents_and_retires_orphans() {
        let tmp = tempfile::tempdir().unwrap();
        let (repo, _) = init_repo_with_bare_remote(tmp.path());
        let mgr = WorktreeManager::new();
        let expected_sha = git_rev_parse(&repo, "HEAD");
        assert!(
            git_output(&repo, &["commit", "--allow-empty", "-m", "other source"])
                .status
                .success()
        );
        let other_sha = git_rev_parse(&repo, "HEAD");

        mgr.pin_publication_source(&repo, 1, &expected_sha)
            .await
            .unwrap();
        mgr.pin_publication_source(&repo, 2, &other_sha)
            .await
            .unwrap();
        mgr.pin_publication_source(&repo, 3, &other_sha)
            .await
            .unwrap();

        let expected = HashMap::from([
            (1, Some(expected_sha.clone())),
            (2, Some(expected_sha.clone())),
            (3, None),
            (4, Some(expected_sha.clone())),
        ]);
        let outcome = mgr
            .reconcile_publication_sources(&repo, &expected)
            .await
            .unwrap();
        assert_eq!(
            outcome,
            PublicationRefReconcileResult {
                kept: 1,
                restored: 2,
                retired: 1,
            }
        );
        assert_eq!(
            git_rev_parse(&repo, &WorktreeManager::publication_ref(1)),
            expected_sha
        );
        assert_eq!(
            git_rev_parse(&repo, &WorktreeManager::publication_ref(2)),
            expected_sha
        );
        assert_eq!(
            git_rev_parse(&repo, &WorktreeManager::publication_ref(4)),
            expected_sha
        );
        assert!(
            !git_output(
                &repo,
                &["show-ref", "--verify", &WorktreeManager::publication_ref(3),],
            )
            .status
            .success(),
            "a post-lifecycle or cancelled-task orphan must be retired"
        );
    }

    #[tokio::test]
    async fn force_with_lease_rejects_writer_racing_between_fetch_and_push() {
        let tmp = tempfile::tempdir().unwrap();
        let (repo, bare) = init_repo_with_bare_remote(tmp.path());
        let pr_head = "fix/raced-pr";
        let remote_tip = push_branch(&repo, pr_head);
        let wt_path = tmp.path().join("remediation-wt");
        WorktreeManager::new()
            .fetch_and_provision(&repo, "remediation/Rivet-t11", &wt_path, pr_head)
            .await
            .expect("provision");
        assert!(
            git_output(&wt_path, &["commit", "--allow-empty", "-m", "daemon fix"])
                .status
                .success()
        );

        let rival = tmp.path().join("rival");
        assert!(StdCommand::new("git")
            .args(["clone", &bare.to_string_lossy(), &rival.to_string_lossy()])
            .output()
            .unwrap()
            .status
            .success());
        git_output(&rival, &["config", "user.email", "rival@example.com"]);
        git_output(&rival, &["config", "user.name", "Rival"]);
        git_output(&rival, &["checkout", pr_head]);
        assert!(
            git_output(&rival, &["commit", "--allow-empty", "-m", "racing writer"])
                .status
                .success()
        );
        let rival_sha = git_rev_parse(&rival, "HEAD");

        let real_git = String::from_utf8_lossy(
            &StdCommand::new("sh")
                .args(["-c", "command -v git"])
                .output()
                .unwrap()
                .stdout,
        )
        .trim()
        .to_string();
        let shim = tmp.path().join("git-race");
        crate::test_exec::write_executable(
            &shim,
            format!(
                "#!/bin/sh\ncase \" $* \" in *\" push \"*) \"{real_git}\" -C \"{}\" push origin HEAD:refs/heads/{pr_head} >/dev/null 2>&1 ;; esac\nexec \"{real_git}\" \"$@\"\n",
                rival.display()
            ),
        );

        let mgr =
            WorktreeManager::with_config(shim, Duration::from_secs(10), Duration::from_secs(10))
                .with_push_url(file_url(&bare));
        let source_sha = git_rev_parse(&wt_path, "HEAD");
        let result = mgr
            .push_to_pr_head(&wt_path, pr_head, &remote_tip, &source_sha, "main")
            .await;
        assert!(result.is_err(), "racing writer must defeat the lease");
        assert_eq!(
            git_rev_parse(&bare, pr_head),
            rival_sha,
            "failed daemon push must preserve the racing writer's commit"
        );
    }

    #[tokio::test]
    async fn zero_lease_rejects_writer_racing_to_create_initial_branch() {
        let tmp = tempfile::tempdir().unwrap();
        let (repo, bare) = init_repo_with_bare_remote(tmp.path());
        let branch = "daemon/new-t12";
        let wt_path = tmp.path().join("worker-wt");
        WorktreeManager::new()
            .provision(&repo, branch, &wt_path, "origin/main")
            .await
            .expect("provision");
        assert!(
            git_output(&wt_path, &["commit", "--allow-empty", "-m", "daemon work"])
                .status
                .success()
        );

        let rival = tmp.path().join("rival");
        assert!(StdCommand::new("git")
            .args(["clone", &bare.to_string_lossy(), &rival.to_string_lossy()])
            .output()
            .unwrap()
            .status
            .success());
        git_output(&rival, &["config", "user.email", "rival@example.com"]);
        git_output(&rival, &["config", "user.name", "Rival"]);
        assert!(
            git_output(&rival, &["commit", "--allow-empty", "-m", "claim branch"])
                .status
                .success()
        );
        let rival_sha = git_rev_parse(&rival, "HEAD");
        let real_git = String::from_utf8_lossy(
            &StdCommand::new("sh")
                .args(["-c", "command -v git"])
                .output()
                .unwrap()
                .stdout,
        )
        .trim()
        .to_string();
        let shim = tmp.path().join("git-zero-race");
        crate::test_exec::write_executable(
            &shim,
            format!(
                "#!/bin/sh\ncase \" $* \" in *\" push \"*) \"{real_git}\" -C \"{}\" push origin HEAD:refs/heads/{branch} >/dev/null 2>&1 ;; esac\nexec \"{real_git}\" \"$@\"\n",
                rival.display()
            ),
        );
        let mgr =
            WorktreeManager::with_config(shim, Duration::from_secs(10), Duration::from_secs(10))
                .with_push_url(file_url(&bare));
        let source_sha = git_rev_parse(&wt_path, "HEAD");
        let result = mgr.push_new_branch(&wt_path, branch, &source_sha).await;
        assert!(
            result.is_err(),
            "racing branch creation must defeat zero lease"
        );
        assert_eq!(git_rev_parse(&bare, branch), rival_sha);
    }

    #[tokio::test]
    async fn initial_push_reconciles_crash_after_remote_update() {
        let tmp = tempfile::tempdir().unwrap();
        let (repo, bare) = init_repo_with_bare_remote(tmp.path());
        let branch = "daemon/crash-window-t13";
        let wt_path = tmp.path().join("worker-wt");
        let mgr = WorktreeManager::new().with_push_url(file_url(&bare));
        mgr.provision(&repo, branch, &wt_path, "origin/main")
            .await
            .expect("provision");
        assert!(
            git_output(&wt_path, &["commit", "--allow-empty", "-m", "work"])
                .status
                .success()
        );
        let local_sha = git_rev_parse(&wt_path, "HEAD");
        assert_eq!(
            mgr.push_new_branch(&wt_path, branch, &local_sha)
                .await
                .unwrap(),
            local_sha
        );
        // Simulate restart after the remote accepted the push but before the
        // daemon persisted the "pushed" stage.
        assert_eq!(
            mgr.push_new_branch(&wt_path, branch, &local_sha)
                .await
                .unwrap(),
            local_sha
        );
        assert_eq!(git_rev_parse(&bare, branch), local_sha);
    }

    /// Provision a worker worktree on `branch` from `repo` and commit once.
    async fn worktree_with_commit(
        mgr: &WorktreeManager,
        repo: &Path,
        wt_path: &Path,
        branch: &str,
    ) -> String {
        mgr.provision(repo, branch, wt_path, "origin/main")
            .await
            .expect("provision");
        assert!(
            git_output(wt_path, &["commit", "--allow-empty", "-m", "work"])
                .status
                .success()
        );
        git_rev_parse(wt_path, "HEAD")
    }

    fn remote_has_branch(bare: &Path, branch: &str) -> bool {
        git_output(
            bare,
            &[
                "show-ref",
                "--verify",
                "--quiet",
                &format!("refs/heads/{branch}"),
            ],
        )
        .status
        .success()
    }

    /// The daemon pushes to its startup URL, never the worktree's `origin`:
    /// with `origin` repointed at a decoy remote, the push and its `ls-remote`
    /// verification reach the configured remote, and the decoy URL is
    /// neither used nor rewritten.
    #[tokio::test]
    async fn daemon_push_uses_startup_url_not_worktree_origin() {
        let tmp = tempfile::tempdir().unwrap();
        let (repo, bare) = init_repo_with_bare_remote(tmp.path());
        let branch = "daemon/startup-url-t588";
        let wt_path = tmp.path().join("worker-wt");
        let mgr = WorktreeManager::new().with_push_url(file_url(&bare));
        let local_sha = worktree_with_commit(&mgr, &repo, &wt_path, branch).await;

        let decoy = tmp.path().join("decoy.git");
        assert!(git_output(
            tmp.path(),
            &["init", "--bare", "-q", &decoy.to_string_lossy()]
        )
        .status
        .success());
        let decoy_url = decoy.to_string_lossy().to_string();
        assert!(
            git_output(&wt_path, &["remote", "set-url", "origin", &decoy_url])
                .status
                .success()
        );

        assert_eq!(
            mgr.push_new_branch(&wt_path, branch, &local_sha)
                .await
                .unwrap(),
            local_sha
        );
        assert_eq!(git_rev_parse(&bare, branch), local_sha);
        assert!(!remote_has_branch(&decoy, branch));
        let origin = git_output(&wt_path, &["config", "--get-all", "remote.origin.url"]);
        assert_eq!(String::from_utf8_lossy(&origin.stdout).trim(), decoy_url);

        // The PR-head path fetches, leases, and verifies against the same URL.
        assert!(
            git_output(&wt_path, &["commit", "--allow-empty", "-m", "more"])
                .status
                .success()
        );
        let next_sha = git_rev_parse(&wt_path, "HEAD");
        assert_eq!(
            mgr.push_to_pr_head(&wt_path, branch, &local_sha, &next_sha, "main")
                .await
                .unwrap(),
            next_sha
        );
        assert_eq!(git_rev_parse(&bare, branch), next_sha);
        assert!(!remote_has_branch(&decoy, branch));
    }

    /// A manager without a startup push URL refuses to push.
    #[tokio::test]
    async fn daemon_push_without_startup_url_is_refused() {
        let tmp = tempfile::tempdir().unwrap();
        let (repo, bare) = init_repo_with_bare_remote(tmp.path());
        let branch = "daemon/no-url-t588";
        let wt_path = tmp.path().join("worker-wt");
        let mgr = WorktreeManager::new();
        let local_sha = worktree_with_commit(&mgr, &repo, &wt_path, branch).await;
        let error = mgr
            .push_new_branch(&wt_path, branch, &local_sha)
            .await
            .unwrap_err();
        assert!(error.contains("push URL is not configured"), "{error}");
        assert!(!remote_has_branch(&bare, branch));
    }

    /// A startup URL that repository configuration rewrites at push time
    /// (`insteadOf` or `pushInsteadOf`) is refused before any transport
    /// command; nothing reaches either remote.
    #[tokio::test]
    async fn daemon_push_refuses_a_url_rewritten_after_startup() {
        for rewrite in ["insteadOf", "pushInsteadOf"] {
            let tmp = tempfile::tempdir().unwrap();
            let (repo, bare) = init_repo_with_bare_remote(tmp.path());
            let branch = "daemon/rewritten-t588";
            let wt_path = tmp.path().join("worker-wt");
            let url = file_url(&bare);
            let mgr = WorktreeManager::new().with_push_url(url.clone());
            let local_sha = worktree_with_commit(&mgr, &repo, &wt_path, branch).await;

            let decoy = tmp.path().join("decoy.git");
            assert!(git_output(
                tmp.path(),
                &["init", "--bare", "-q", &decoy.to_string_lossy()]
            )
            .status
            .success());
            let key = format!("url.{}.{rewrite}", file_url(&decoy));
            assert!(git_output(&wt_path, &["config", &key, &url])
                .status
                .success());

            let error = mgr
                .push_new_branch(&wt_path, branch, &local_sha)
                .await
                .unwrap_err();
            assert!(error.contains("push URL refused"), "{rewrite}: {error}");
            assert!(error.contains("rewritten"), "{rewrite}: {error}");
            let error = mgr
                .push_to_pr_head(&wt_path, branch, &local_sha, &local_sha, "main")
                .await
                .unwrap_err();
            assert!(error.contains("push URL refused"), "{rewrite}: {error}");
            assert!(!remote_has_branch(&bare, branch), "{rewrite}");
            assert!(!remote_has_branch(&decoy, branch), "{rewrite}");
        }
    }

    /// The protocol reserves publication for the daemon and best-effort blocks
    /// ordinary agent pushes; credential enforcement is the separate D4 boundary.
    #[tokio::test]
    async fn daemon_push_to_pr_head_updates_only_authoritative_branch() {
        let tmp = tempfile::tempdir().unwrap();
        let (repo, bare) = init_repo_with_bare_remote(tmp.path());
        let pr_head = "fix/upstream-pr";
        let remote_tip = push_branch(&repo, pr_head);

        let mgr = WorktreeManager::new().with_push_url(file_url(&bare));
        let local_branch = "remediation/Bolt-t9";
        let wt_path = tmp.path().join("remediation-wt");
        mgr.fetch_and_provision(&repo, local_branch, &wt_path, pr_head)
            .await
            .expect("provision");
        mgr.disable_push(&wt_path)
            .await
            .expect("disable agent push");

        assert!(
            git_output(
                &wt_path,
                &["commit", "--allow-empty", "-m", "remediation fix"]
            )
            .status
            .success(),
            "commit in remediation worktree failed"
        );
        let new_tip = git_rev_parse(&wt_path, "HEAD");
        assert_ne!(new_tip, remote_tip);
        let push = git_output(&wt_path, &["push"]);
        assert!(
            !push.status.success(),
            "agent plain git push must fail: {}",
            String::from_utf8_lossy(&push.stderr)
        );

        let pushed = mgr
            .push_to_pr_head(&wt_path, pr_head, &remote_tip, &new_tip, "main")
            .await
            .expect("daemon push must succeed");
        assert_eq!(pushed, new_tip);

        assert_eq!(
            git_rev_parse(&bare, pr_head),
            new_tip,
            "daemon push must advance the PR head branch"
        );

        assert!(
            !git_output(
                &bare,
                &[
                    "rev-parse",
                    "--verify",
                    &format!("refs/heads/{local_branch}")
                ]
            )
            .status
            .success(),
            "push must NOT create a remote branch for the local namespaced name"
        );

        mgr.remove(&repo, &wt_path).await.ok();
        mgr.delete_branch(&repo, local_branch).await;
    }

    /// The shared repo config must not be reconfigured when `core.bare` or
    /// `core.worktree` is already set — enabling per-worktree config changes
    /// how git resolves those keys for every worktree.
    #[tokio::test]
    async fn worktree_config_refuses_when_core_worktree_is_set() {
        let tmp = tempfile::tempdir().unwrap();
        let (repo, _bare) = init_repo_with_bare_remote(tmp.path());
        let pr_head = "fix/core-worktree";
        push_branch(&repo, pr_head);

        let mgr = WorktreeManager::new();
        let local_branch = "remediation/quill-t3";
        let wt_path = tmp.path().join("remediation-wt");
        mgr.fetch_and_provision(&repo, local_branch, &wt_path, pr_head)
            .await
            .expect("provision");
        git_output(&repo, &["config", "core.worktree", &repo.to_string_lossy()]);

        let result = mgr.disable_push(&wt_path).await;
        assert!(result.is_err(), "must refuse, got {result:?}");
        assert!(
            !git_output(&repo, &["config", "--get", "extensions.worktreeConfig"])
                .status
                .success(),
            "refusal must not have enabled the extension"
        );

        StdCommand::new("git")
            .args([
                "config",
                "--file",
                &repo.join(".git/config").to_string_lossy(),
                "--unset",
                "core.worktree",
            ])
            .output()
            .unwrap();
        mgr.remove(&repo, &wt_path).await.ok();
        mgr.delete_branch(&repo, local_branch).await;
    }

    #[tokio::test]
    async fn worktree_config_refuses_when_core_worktree_is_false() {
        let tmp = tempfile::tempdir().unwrap();
        let (repo, _bare) = init_repo_with_bare_remote(tmp.path());
        let pr_head = "fix/core-worktree-false";
        push_branch(&repo, pr_head);

        let mgr = WorktreeManager::new();
        let local_branch = "remediation/quill-t4";
        let wt_path = tmp.path().join("remediation-wt");
        mgr.fetch_and_provision(&repo, local_branch, &wt_path, pr_head)
            .await
            .expect("provision");
        git_output(&repo, &["config", "core.worktree", "false"]);

        let result = mgr.disable_push(&wt_path).await;
        assert!(result.is_err(), "must refuse, got {result:?}");
        assert!(
            !git_output(&repo, &["config", "--get", "extensions.worktreeConfig"])
                .status
                .success(),
            "refusal must not have enabled the extension"
        );

        StdCommand::new("git")
            .args([
                "config",
                "--file",
                &repo.join(".git/config").to_string_lossy(),
                "--unset",
                "core.worktree",
            ])
            .output()
            .unwrap();
        mgr.remove(&repo, &wt_path).await.ok();
        mgr.delete_branch(&repo, local_branch).await;
    }

    #[tokio::test]
    async fn worktree_config_accepts_falseish_core_bare() {
        for falseish in ["false", "0", "no", "off"] {
            let tmp = tempfile::tempdir().unwrap();
            let (repo, _bare) = init_repo_with_bare_remote(tmp.path());
            let pr_head = "fix/core-bare-false";
            push_branch(&repo, pr_head);

            let mgr = WorktreeManager::new();
            let local_branch = "remediation/quill-t5";
            let wt_path = tmp.path().join("remediation-wt");
            mgr.fetch_and_provision(&repo, local_branch, &wt_path, pr_head)
                .await
                .expect("provision");
            git_output(&repo, &["config", "core.bare", falseish]);

            mgr.disable_push(&wt_path)
                .await
                .unwrap_or_else(|e| panic!("core.bare={falseish} must be accepted: {e}"));

            mgr.remove(&repo, &wt_path).await.ok();
            mgr.delete_branch(&repo, local_branch).await;
        }
    }

    /// Reviewers read and comment; they never push. The lockout must block
    /// pushes while leaving fetch working.
    #[tokio::test]
    async fn disable_push_blocks_reviewer_pushes_but_not_fetch() {
        let tmp = tempfile::tempdir().unwrap();
        let (repo, _bare) = init_repo_with_bare_remote(tmp.path());
        let pr_head = "fix/reviewed-pr";
        push_branch(&repo, pr_head);

        let mgr = WorktreeManager::new();
        let review_branch = "review/pr-7-Lever";
        let wt_path = tmp.path().join("reviewer-wt");
        mgr.fetch_and_provision(&repo, review_branch, &wt_path, pr_head)
            .await
            .expect("provision");
        mgr.disable_push(&wt_path).await.expect("disable push");

        assert!(git_output(
            &wt_path,
            &["commit", "--allow-empty", "-m", "reviewer edit"]
        )
        .status
        .success());
        let push = git_output(&wt_path, &["push", "origin", "HEAD:refs/heads/whatever"]);
        assert!(
            !push.status.success(),
            "reviewer push must fail, got success: {}",
            String::from_utf8_lossy(&push.stdout)
        );

        let fetch = git_output(&wt_path, &["fetch", "origin", pr_head]);
        assert!(
            fetch.status.success(),
            "reviewer fetch must still work: {}",
            String::from_utf8_lossy(&fetch.stderr)
        );

        // The lockout is worktree-scoped: the shared checkout can still push.
        assert!(
            git_output(&repo, &["config", "--get", "remote.origin.pushurl"])
                .stdout
                .is_empty(),
            "pushurl must not be set repo-wide"
        );

        mgr.remove(&repo, &wt_path).await.ok();
        mgr.delete_branch(&repo, review_branch).await;
    }

    #[tokio::test]
    async fn fetch_pr_and_provision_same_repo() {
        let repo_dir = tempfile::tempdir().unwrap();
        init_git_repo(repo_dir.path());
        let d = repo_dir.path().to_string_lossy().to_string();

        StdCommand::new("git")
            .args(["-C", &d, "remote", "add", "origin", &d])
            .status()
            .unwrap();

        StdCommand::new("git")
            .args(["-C", &d, "checkout", "-b", "feature/pr-42"])
            .status()
            .unwrap();
        StdCommand::new("git")
            .args(["-C", &d, "commit", "--allow-empty", "-m", "pr commit"])
            .status()
            .unwrap();
        let feature_head = git_rev_parse(repo_dir.path(), "feature/pr-42");

        // Simulate GitHub's refs/pull/<pr>/head by creating the ref manually
        StdCommand::new("git")
            .args(["-C", &d, "update-ref", "refs/pull/42/head", &feature_head])
            .status()
            .unwrap();

        StdCommand::new("git")
            .args(["-C", &d, "checkout", "main"])
            .status()
            .unwrap();

        let wt_dir = tempfile::tempdir().unwrap();
        let wt_path = wt_dir.path().join("pr-review-wt");

        let mgr = WorktreeManager::new();
        let result = mgr
            .fetch_pr_and_provision(repo_dir.path(), "review/pr-42-test", &wt_path, 42)
            .await;
        assert!(
            result.is_ok(),
            "fetch_pr_and_provision failed: {:?}",
            result.err()
        );

        let wt_head = git_rev_parse(&wt_path, "HEAD");
        assert_eq!(wt_head, feature_head, "worktree must be at PR head");

        mgr.remove(repo_dir.path(), &wt_path).await.ok();
    }

    #[tokio::test]
    async fn remove_exact_rejects_branch_mismatch_then_replays_absent() {
        let repo = tempfile::tempdir().unwrap();
        init_git_repo(repo.path());
        let base = tempfile::tempdir().unwrap();
        let path = base.path().join("owned");
        let mgr = WorktreeManager::new();
        let id = RecoverIdentity::new(1, "cleanup", "decomposition_cleanup");
        mgr.provision(repo.path(), "daemon/owned", &path, "main")
            .await
            .unwrap();
        let error = mgr
            .remove_exact(repo.path(), &path, "daemon/other", &id, |_| async {
                Ok(())
            })
            .await
            .unwrap_err();
        assert!(error.contains("identity mismatch"));
        assert!(path.exists(), "mismatched binding must survive");
        mgr.remove_exact(repo.path(), &path, "daemon/owned", &id, |_| async {
            Ok(())
        })
        .await
        .unwrap();
        std::fs::create_dir(&path).unwrap();
        assert!(mgr
            .remove_exact(repo.path(), &path, "daemon/owned", &id, |_| async {
                Ok(())
            })
            .await
            .unwrap_err()
            .contains("without exact git registration"));
        std::fs::remove_dir(&path).unwrap();
        mgr.remove_exact(repo.path(), &path, "daemon/owned", &id, |_| async {
            Ok(())
        })
        .await
        .unwrap();
        assert!(!path.exists());
        mgr.remove_exact(repo.path(), &path, "daemon/owned", &id, |_| async {
            Ok(())
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn delete_branch_exact_requires_unchanged_sha_and_missing_replays() {
        let repo = tempfile::tempdir().unwrap();
        init_git_repo(repo.path());
        let d = repo.path().to_string_lossy().to_string();
        StdCommand::new("git")
            .args(["-C", &d, "branch", "daemon/owned"])
            .status()
            .unwrap();
        let expected = git_rev_parse(repo.path(), "daemon/owned");
        let mgr = WorktreeManager::new();
        let error = mgr
            .delete_branch_exact(
                repo.path(),
                "daemon/owned",
                "0000000000000000000000000000000000000000",
            )
            .await
            .unwrap_err();
        assert!(error.contains("SHA mismatch"));
        assert_eq!(git_rev_parse(repo.path(), "daemon/owned"), expected);
        mgr.delete_branch_exact(repo.path(), "daemon/owned", &expected)
            .await
            .unwrap();
        mgr.delete_branch_exact(repo.path(), "daemon/owned", &expected)
            .await
            .unwrap();
        assert_eq!(
            git_rev_parse(repo.path(), "main"),
            expected,
            "base must survive feature cleanup"
        );
    }

    #[tokio::test]
    async fn discovery_and_tombstone_delete_are_cas_safe_and_replay_safe() {
        let repo = tempfile::tempdir().unwrap();
        init_git_repo(repo.path());
        let d = repo.path().to_string_lossy().to_string();
        let provenance = git_rev_parse(repo.path(), "main");
        StdCommand::new("git")
            .args(["-C", &d, "checkout", "-b", "daemon/discovery"])
            .status()
            .unwrap();
        StdCommand::new("git")
            .args(["-C", &d, "commit", "--allow-empty", "-m", "worker commit"])
            .status()
            .unwrap();
        let worker_sha = git_rev_parse(repo.path(), "daemon/discovery");
        StdCommand::new("git")
            .args(["-C", &d, "checkout", "main"])
            .status()
            .unwrap();
        let mgr = WorktreeManager::new();
        assert_eq!(
            mgr.discover_branch_head(repo.path(), "daemon/discovery", &provenance)
                .await
                .unwrap(),
            Some(worker_sha.clone())
        );
        let tombstone = "refs/quorum/cleanup/1/2/3";
        mgr.delete_branch_with_tombstone(
            repo.path(),
            &d,
            "daemon/discovery",
            &worker_sha,
            tombstone,
        )
        .await
        .unwrap();
        // Simulate crash before DB settlement followed by same-name recreation.
        StdCommand::new("git")
            .args(["-C", &d, "branch", "daemon/discovery", "main"])
            .status()
            .unwrap();
        mgr.delete_branch_with_tombstone(
            repo.path(),
            &d,
            "daemon/discovery",
            &worker_sha,
            tombstone,
        )
        .await
        .unwrap();
        assert_eq!(
            git_rev_parse(repo.path(), "daemon/discovery"),
            provenance,
            "tombstone replay must not touch recreated branch"
        );
        // Simulate restart after DB completion but before best-effort retire.
        mgr.retire_cleanup_tombstone(repo.path(), &d, tombstone, &worker_sha)
            .await
            .unwrap();
        assert_eq!(git_rev_parse(repo.path(), "daemon/discovery"), provenance);
        let moved = mgr
            .delete_branch_with_tombstone(
                repo.path(),
                &d,
                "daemon/discovery",
                &worker_sha,
                "refs/quorum/cleanup/1/2/4",
            )
            .await
            .unwrap_err();
        assert!(moved.contains("SHA mismatch"));
    }

    #[tokio::test]
    async fn remote_tombstone_delete_is_cas_safe_and_replay_safe() {
        let dir = tempfile::tempdir().unwrap();
        let repo = dir.path().join("repo");
        let remote = dir.path().join("remote.git");
        std::fs::create_dir(&repo).unwrap();
        init_git_repo(&repo);
        let d = repo.to_string_lossy().to_string();
        let remote_url = remote.to_string_lossy().to_string();
        StdCommand::new("git")
            .args(["init", "--bare", &remote_url])
            .status()
            .unwrap();
        StdCommand::new("git")
            .args(["-C", &d, "checkout", "-b", "daemon/remote"])
            .status()
            .unwrap();
        StdCommand::new("git")
            .args(["-C", &d, "commit", "--allow-empty", "-m", "remote worker"])
            .status()
            .unwrap();
        let expected = git_rev_parse(&repo, "daemon/remote");
        StdCommand::new("git")
            .args([
                "-C",
                &d,
                "push",
                &remote_url,
                "daemon/remote:refs/heads/daemon/remote",
            ])
            .status()
            .unwrap();
        StdCommand::new("git")
            .args(["-C", &d, "checkout", "main"])
            .status()
            .unwrap();

        let manager = WorktreeManager::new();
        let tombstone = "refs/quorum/cleanup/4/5/6";
        manager
            .delete_branch_with_tombstone(&repo, &remote_url, "daemon/remote", &expected, tombstone)
            .await
            .unwrap();
        assert!(!git_output(
            &remote,
            &["show-ref", "--verify", "refs/heads/daemon/remote"]
        )
        .status
        .success());
        assert_eq!(
            String::from_utf8_lossy(
                &git_output(&remote, &["rev-parse", "refs/heads/quorum-cleanup/4/5/6"]).stdout
            )
            .trim(),
            expected
        );

        // A crash before DB settlement may be followed by same-name recreation,
        // even at the same object. The durable remote tombstone makes replay inert.
        StdCommand::new("git")
            .args([
                "-C",
                &d,
                "push",
                &remote_url,
                &format!("{expected}:refs/heads/daemon/remote"),
            ])
            .status()
            .unwrap();
        manager
            .delete_branch_with_tombstone(&repo, &remote_url, "daemon/remote", &expected, tombstone)
            .await
            .unwrap();
        assert_eq!(
            String::from_utf8_lossy(
                &git_output(&remote, &["rev-parse", "refs/heads/daemon/remote"]).stdout
            )
            .trim(),
            expected
        );
        manager
            .retire_cleanup_tombstone(&repo, &remote_url, tombstone, &expected)
            .await
            .unwrap();
        assert!(!git_output(
            &remote,
            &["show-ref", "--verify", "refs/heads/quorum-cleanup/4/5/6"]
        )
        .status
        .success());

        let replacement = git_rev_parse(&repo, "main");
        StdCommand::new("git")
            .args([
                "-C",
                &d,
                "push",
                "--force",
                &remote_url,
                &format!("{replacement}:refs/heads/daemon/remote"),
            ])
            .status()
            .unwrap();
        let error = manager
            .delete_branch_with_tombstone(
                &repo,
                &remote_url,
                "daemon/remote",
                &expected,
                "refs/quorum/cleanup/4/5/7",
            )
            .await
            .unwrap_err();
        assert!(error.contains("remote branch SHA mismatch"));
        assert_eq!(
            String::from_utf8_lossy(
                &git_output(&remote, &["rev-parse", "refs/heads/daemon/remote"]).stdout
            )
            .trim(),
            replacement
        );
    }

    #[tokio::test]
    async fn absent_finalized_branch_gets_tombstone_before_recreation() {
        let repo = tempfile::tempdir().unwrap();
        init_git_repo(repo.path());
        let d = repo.path().to_string_lossy().to_string();
        let expected = git_rev_parse(repo.path(), "main");
        let mgr = WorktreeManager::new();
        let tombstone = "refs/quorum/cleanup/9/8/7";
        mgr.delete_branch_with_tombstone(repo.path(), &d, "daemon/absent", &expected, tombstone)
            .await
            .unwrap();
        StdCommand::new("git")
            .args(["-C", &d, "branch", "daemon/absent", "main"])
            .status()
            .unwrap();
        mgr.delete_branch_with_tombstone(repo.path(), &d, "daemon/absent", &expected, tombstone)
            .await
            .unwrap();
        assert_eq!(git_rev_parse(repo.path(), "daemon/absent"), expected);
    }

    const DAEMON_IDENTITY_NAME: &str = "ag2trust-dev";
    const DAEMON_IDENTITY_EMAIL: &str = "ag2trust-dev@example.invalid";

    /// A git binary whose every invocation sees an empty global config, no
    /// system config, no `EMAIL`, and no identity guessing. Only the managed
    /// commands go through it; the fixture setup keeps using real `git`.
    #[cfg(unix)]
    fn identityless_git(base: &Path) -> PathBuf {
        let home = base.join("empty-home");
        std::fs::create_dir(&home).unwrap();
        let global = base.join("empty-gitconfig");
        std::fs::write(&global, "").unwrap();
        let real_git = StdCommand::new("sh")
            .args(["-c", "command -v git"])
            .output()
            .unwrap();
        let real_git = String::from_utf8_lossy(&real_git.stdout).trim().to_string();
        assert!(!real_git.is_empty(), "locate real git");
        let shim = base.join("identityless-git");
        crate::test_exec::write_executable(
            &shim,
            format!(
                "#!/bin/sh\nunset EMAIL\nHOME='{}' GIT_CONFIG_GLOBAL='{}' GIT_CONFIG_NOSYSTEM=1 exec '{real_git}' -c user.useConfigOnly=true \"$@\"\n",
                home.display(),
                global.display()
            ),
        );
        shim
    }

    /// Remove the fixture's repo-local identity so only the managed command's
    /// explicit identity (or nothing) remains.
    fn drop_local_identity(repo: &Path) {
        for key in ["user.name", "user.email"] {
            assert!(git_output(repo, &["config", "--unset", key])
                .status
                .success());
        }
    }

    fn identityless_manager(base: &Path, identity: bool) -> WorktreeManager {
        let mgr = WorktreeManager::with_config(
            identityless_git(base),
            DEFAULT_FETCH_TIMEOUT,
            DEFAULT_LOCAL_TIMEOUT,
        );
        if identity {
            mgr.with_commit_identity(CommitIdentity {
                name: DAEMON_IDENTITY_NAME.to_string(),
                email: DAEMON_IDENTITY_EMAIL.to_string(),
            })
        } else {
            mgr
        }
    }

    fn assert_commit_identity(dir: &Path, rev: &str) {
        let out = git_output(dir, &["log", "-1", "--format=%an%n%ae%n%cn%n%ce", rev]);
        assert!(out.status.success());
        assert_eq!(
            String::from_utf8_lossy(&out.stdout).trim(),
            format!(
                "{DAEMON_IDENTITY_NAME}\n{DAEMON_IDENTITY_EMAIL}\n{DAEMON_IDENTITY_NAME}\n{DAEMON_IDENTITY_EMAIL}"
            ),
            "daemon merge commit must carry the configured author and committer"
        );
    }

    /// Divergent `develop` (source) and `main` (target) pushed to origin,
    /// with the repo-local identity removed afterwards.
    fn divergent_sync_fixture(base: &Path) -> PathBuf {
        let (repo, _bare) = init_repo_with_bare_remote(base);
        push_branch(&repo, "develop");
        assert!(
            git_output(&repo, &["commit", "--allow-empty", "-m", "target only"])
                .status
                .success()
        );
        assert!(git_output(&repo, &["push", "origin", "main"])
            .status
            .success());
        drop_local_identity(&repo);
        repo
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn branch_sync_merge_uses_configured_identity_without_ambient_config() {
        let tmp = tempfile::tempdir().unwrap();
        let repo = divergent_sync_fixture(tmp.path());
        let mgr = identityless_manager(tmp.path(), true);
        let (source, target) = mgr.fetch_sync_tips(&repo, "develop", "main").await.unwrap();
        let worktree = tmp.path().join("sync-identity-wt");
        let SyncMerge::Clean { merge_sha } = mgr
            .prepare_sync_merge(&repo, &worktree, "sync/identity-1", &source, &target)
            .await
            .expect("sync merge with configured identity")
        else {
            panic!("expected clean sync merge");
        };
        assert_ne!(merge_sha, source);
        assert_ne!(merge_sha, target);
        assert_commit_identity(&worktree, &merge_sha);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn branch_sync_merge_without_identity_fails_on_empty_ambient_config() {
        let tmp = tempfile::tempdir().unwrap();
        let repo = divergent_sync_fixture(tmp.path());
        let mgr = identityless_manager(tmp.path(), false);
        let (source, target) = mgr.fetch_sync_tips(&repo, "develop", "main").await.unwrap();
        let worktree = tmp.path().join("sync-no-identity-wt");
        let error = mgr
            .prepare_sync_merge(&repo, &worktree, "sync/identity-2", &source, &target)
            .await
            .expect_err("negative control: no identity must reproduce the failure");
        assert!(
            error.contains("identity unknown"),
            "unexpected error: {error}"
        );
    }

    /// Divergent PR branch and `main` base pushed to origin; returns the repo
    /// (identity removed) and the PR head SHA.
    fn divergent_continuation_fixture(base: &Path) -> (PathBuf, String) {
        let (repo, _bare) = init_repo_with_bare_remote(base);
        let pr_head = push_branch(&repo, "fix/identity");
        assert!(
            git_output(&repo, &["commit", "--allow-empty", "-m", "base advance"])
                .status
                .success()
        );
        assert!(git_output(&repo, &["push", "origin", "main"])
            .status
            .success());
        drop_local_identity(&repo);
        (repo, pr_head)
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn continuation_base_merge_uses_configured_identity_without_ambient_config() {
        let tmp = tempfile::tempdir().unwrap();
        let (repo, pr_head) = divergent_continuation_fixture(tmp.path());
        let mgr = identityless_manager(tmp.path(), true);
        let worktree = tmp.path().join("continuation-identity-wt");
        mgr.fetch_and_provision(&repo, "remediation/Identity-t1", &worktree, "fix/identity")
            .await
            .expect("provision PR head");
        mgr.verify_head_sha(&worktree, &pr_head).await.unwrap();
        assert_eq!(
            mgr.integrate_continuation_base(&worktree, "main")
                .await
                .expect("base merge with configured identity"),
            ContinuationBaseMerge::Clean
        );
        let parents = git_output(&worktree, &["rev-list", "--parents", "-n", "1", "HEAD"]);
        assert_eq!(
            String::from_utf8_lossy(&parents.stdout)
                .split_whitespace()
                .count(),
            3,
            "divergent history must produce a merge commit"
        );
        assert_commit_identity(&worktree, "HEAD");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn continuation_base_merge_without_identity_fails_on_empty_ambient_config() {
        let tmp = tempfile::tempdir().unwrap();
        let (repo, pr_head) = divergent_continuation_fixture(tmp.path());
        let mgr = identityless_manager(tmp.path(), false);
        let worktree = tmp.path().join("continuation-no-identity-wt");
        mgr.fetch_and_provision(&repo, "remediation/Identity-t2", &worktree, "fix/identity")
            .await
            .expect("provision PR head");
        mgr.verify_head_sha(&worktree, &pr_head).await.unwrap();
        let error = mgr
            .integrate_continuation_base(&worktree, "main")
            .await
            .expect_err("negative control: no identity must reproduce the failure");
        assert!(
            error.contains("identity unknown"),
            "unexpected error: {error}"
        );
    }

    // ---- transport credentials ----

    const TRANSPORT_TOKEN: &str = "ghs_transport_secret_7f3a";

    /// The `Authorization` header value the credential env carries for
    /// [`TRANSPORT_TOKEN`], as the core helper builds it.
    fn transport_header() -> String {
        let env = quorum_core::git::credential_config_env("https://git.example/", TRANSPORT_TOKEN)
            .unwrap();
        let value = env
            .iter()
            .find(|(key, _)| key == "GIT_CONFIG_VALUE_1")
            .unwrap()
            .1
            .to_str()
            .unwrap()
            .to_string();
        assert!(value.starts_with("Authorization: Basic ") && !value.contains(TRANSPORT_TOKEN));
        value
    }

    /// A `git` wrapper that records, per invocation, `GIT_CONFIG_COUNT`, the
    /// credential header value (`GIT_CONFIG_VALUE_1`) and argv, then runs the
    /// real git with `HOME=<home>`, no system config, and no askpass or proxy
    /// from the host, so a runner's ambient git setup cannot change outcomes. For the plain-HTTP test server it also
    /// rescopes `http.https://…` keys to `http.http://…` and allows `http`;
    /// production code is unchanged.
    struct GitRecorder {
        bin: PathBuf,
        log: PathBuf,
        home: PathBuf,
    }

    /// One recorded git child.
    struct GitCall {
        count: String,
        header: String,
        argv: String,
    }

    impl GitCall {
        fn is_transport(&self) -> bool {
            let words: Vec<&str> = self.argv.split_whitespace().collect();
            !words.contains(&"--get-url")
                && words
                    .iter()
                    .any(|word| matches!(*word, "fetch" | "ls-remote" | "push"))
        }
    }

    impl GitRecorder {
        fn new(base: &Path) -> Self {
            let bin = base.join("git-recorder");
            let log = base.join("git-calls.log");
            let home = base.join("home");
            std::fs::create_dir_all(&home).unwrap();
            crate::test_exec::write_executable(
                &bin,
                format!(
                    "#!/bin/sh\n\
                     printf '%s|%s|%s\\n' \"${{GIT_CONFIG_COUNT:-}}\" \"${{GIT_CONFIG_VALUE_1:-}}\" \"$*\" >> '{log}'\n\
                     i=0\n\
                     while [ \"$i\" -lt \"${{GIT_CONFIG_COUNT:-0}}\" ]; do\n\
                       eval \"key=\\${{GIT_CONFIG_KEY_$i}}\"\n\
                       case \"$key\" in http.https://*) export \"GIT_CONFIG_KEY_$i=http.http://${{key#http.https://}}\" ;; esac\n\
                       i=$((i+1))\n\
                     done\n\
                     HOME='{home}'; export HOME\n\
                     GIT_CONFIG_NOSYSTEM=1; export GIT_CONFIG_NOSYSTEM\n\
                     unset XDG_CONFIG_HOME GIT_CONFIG_GLOBAL GIT_ASKPASS SSH_ASKPASS \
                     http_proxy https_proxy HTTP_PROXY HTTPS_PROXY all_proxy ALL_PROXY\n\
                     exec git -c protocol.http.allow=always \"$@\"\n",
                    log = log.display(),
                    home = home.display(),
                ),
            );
            Self { bin, log, home }
        }

        fn calls(&self) -> Vec<GitCall> {
            std::fs::read_to_string(&self.log)
                .unwrap_or_default()
                .lines()
                .map(|line| {
                    let mut fields = line.splitn(3, '|');
                    GitCall {
                        count: fields.next().unwrap().to_string(),
                        header: fields.next().unwrap().to_string(),
                        argv: fields.next().unwrap().to_string(),
                    }
                })
                .collect()
        }

        fn transport_calls(&self) -> Vec<GitCall> {
            self.calls()
                .into_iter()
                .filter(GitCall::is_transport)
                .collect()
        }

        fn manager(&self) -> WorktreeManager {
            WorktreeManager::with_config(
                self.bin.clone(),
                DEFAULT_FETCH_TIMEOUT,
                DEFAULT_LOCAL_TIMEOUT,
            )
        }
    }

    fn transport_credentials(
        source: &Arc<crate::github_credentials::FakeCredentialSource>,
        remote_url: &str,
    ) -> TransportCredentials {
        TransportCredentials::new(source.clone(), remote_url).unwrap()
    }

    /// No git config file under `roots` (repository, bare remote, worktree
    /// `config.worktree`, global) holds the token or its header.
    fn assert_token_in_no_config(roots: &[&Path]) {
        fn walk(dir: &Path, header: &str) {
            let Ok(entries) = std::fs::read_dir(dir) else {
                return;
            };
            for entry in entries.flatten() {
                let path = entry.path();
                if path.is_dir() {
                    walk(&path, header);
                } else if entry.file_name().to_string_lossy().contains("config")
                    || entry.file_name() == ".git-credentials"
                {
                    let contents = std::fs::read_to_string(&path).unwrap_or_default();
                    assert!(
                        !contents.contains(TRANSPORT_TOKEN) && !contents.contains(header),
                        "{}",
                        path.display()
                    );
                }
            }
        }
        let header = transport_header();
        let basic = header.trim_start_matches("Authorization: Basic ");
        for root in roots {
            walk(root, basic);
        }
    }

    fn commit_in(dir: &Path, message: &str) -> String {
        assert!(git_output(dir, &["commit", "--allow-empty", "-m", message])
            .status
            .success());
        git_rev_parse(dir, "HEAD")
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn transport_credentials_scope_every_transport_child_to_its_operation() {
        use crate::github_credentials::{FakeCredentialSource, GithubOperation::*};
        let tmp = tempfile::tempdir().unwrap();
        let (repo, bare) = init_repo_with_bare_remote(tmp.path());
        let recorder = GitRecorder::new(tmp.path());
        let source = Arc::new(FakeCredentialSource::token(TRANSPORT_TOKEN));
        let mgr = recorder
            .manager()
            .with_push_url(file_url(&bare))
            .with_transport_credentials(transport_credentials(
                &source,
                "https://git.example/owner/name.git",
            ));
        let mut expected = Vec::new();

        let pr_head = push_branch(&repo, "feature/creds");
        let review_wt = tmp.path().join("review-wt");
        mgr.fetch_and_provision(&repo, "review/creds", &review_wt, "feature/creds")
            .await
            .unwrap();
        expected.push(Read);
        mgr.fetch_sync_tips(&repo, "main", "feature/creds")
            .await
            .unwrap();
        expected.push(Read);
        mgr.fetch_branch_sync_target(&repo, "main").await.unwrap();
        expected.push(Read);
        mgr.fetch_base_and_verify_dependency_commits(&repo, "main", &[])
            .await
            .unwrap();
        expected.push(Read);
        mgr.find_merged_pr_commit(&repo, "main", 1).await.unwrap();
        expected.push(Read);
        assert!(git_output(
            &repo,
            &[
                "push",
                &file_url(&bare),
                &format!("{pr_head}:refs/pull/7/head")
            ]
        )
        .status
        .success());
        mgr.fetch_pr_and_provision(&repo, "review/pr7", &tmp.path().join("pr7-wt"), 7)
            .await
            .unwrap();
        expected.push(Read);
        mgr.integrate_continuation_base(&review_wt, "main")
            .await
            .unwrap();
        expected.push(Read);

        // Existing PR head: fetch, push, ls-remote verify.
        let pr_tip = commit_in(&review_wt, "pr follow-up");
        mgr.push_to_pr_head(&review_wt, "feature/creds", &pr_head, &pr_tip, "main")
            .await
            .unwrap();
        expected.extend([Read, Push, Read]);
        assert_eq!(git_rev_parse(&bare, "refs/heads/feature/creds"), pr_tip);

        // New branch: ls-remote, push, ls-remote verify.
        let new_wt = tmp.path().join("new-wt");
        mgr.provision(&repo, "daemon/creds-t1", &new_wt, "origin/main")
            .await
            .unwrap();
        let new_tip = commit_in(&new_wt, "new work");
        mgr.push_new_branch(&new_wt, "daemon/creds-t1", &new_tip)
            .await
            .unwrap();
        expected.extend([Read, Push, Read]);
        assert_eq!(git_rev_parse(&bare, "refs/heads/daemon/creds-t1"), new_tip);

        // Cleanup tombstone: ls-remote + atomic push, then resolve + push.
        let gone = push_branch(&repo, "daemon/gone");
        let remote_url = bare.to_string_lossy().to_string();
        let tombstone = "refs/quorum/cleanup/1/2/3";
        mgr.delete_branch_with_tombstone(&repo, &remote_url, "daemon/gone", &gone, tombstone)
            .await
            .unwrap();
        expected.extend([Read, Push]);
        mgr.retire_cleanup_tombstone(&repo, &remote_url, tombstone, &gone)
            .await
            .unwrap();
        expected.extend([Read, Push]);
        assert!(
            !git_output(&bare, &["show-ref", "--verify", "refs/heads/daemon/gone"])
                .status
                .success()
        );

        assert_eq!(source.operations(), expected);
        assert_eq!(
            expected
                .iter()
                .map(|op| op.wire_name())
                .filter(|name| *name == "clone")
                .count(),
            expected.len() - 4
        );
        // One token per transport child, carried only in the env.
        let header = transport_header();
        let basic = header.trim_start_matches("Authorization: Basic ");
        let calls = recorder.calls();
        let transport: Vec<_> = calls.iter().filter(|call| call.is_transport()).collect();
        assert_eq!(
            transport.len(),
            expected.len(),
            "{:?}",
            transport.iter().map(|c| &c.argv).collect::<Vec<_>>()
        );
        for call in &transport {
            assert_eq!(call.count, "3", "{}", call.argv);
            assert_eq!(call.header, header, "{}", call.argv);
        }
        for call in &calls {
            assert!(
                !call.argv.contains(TRANSPORT_TOKEN) && !call.argv.contains(basic),
                "{}",
                call.argv
            );
            if !call.is_transport() {
                assert_eq!(call.count, "", "local child got credentials: {}", call.argv);
            }
        }
        assert_token_in_no_config(&[&repo, &bare, &review_wt, &new_wt, &recorder.home]);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn failing_transport_credentials_fail_the_operation_without_spawning_git() {
        use crate::github_credentials::{
            FakeCredentialSource, GithubCredentialError, GithubOperation::*,
        };
        let tmp = tempfile::tempdir().unwrap();
        let (repo, bare) = init_repo_with_bare_remote(tmp.path());
        let pr_head = push_branch(&repo, "feature/denied");
        let recorder = GitRecorder::new(tmp.path());
        let source = Arc::new(FakeCredentialSource::failing(
            GithubCredentialError::CommandFailed {
                reason: "issuer unavailable".into(),
            },
        ));
        let mgr = recorder
            .manager()
            .with_push_url(file_url(&bare))
            .with_transport_credentials(transport_credentials(
                &source,
                "https://git.example/owner/name.git",
            ));
        let failed = |error: String| {
            assert!(
                error.contains("GitHub credential command failed: issuer unavailable"),
                "{error}"
            );
        };

        let review_wt = tmp.path().join("review-wt");
        failed(
            mgr.fetch_and_provision(&repo, "review/denied", &review_wt, "feature/denied")
                .await
                .unwrap_err(),
        );
        assert!(!review_wt.exists());
        failed(
            mgr.fetch_sync_tips(&repo, "main", "feature/denied")
                .await
                .unwrap_err(),
        );

        let wt = tmp.path().join("new-wt");
        mgr.provision(&repo, "daemon/denied-t1", &wt, "origin/main")
            .await
            .unwrap();
        let tip = commit_in(&wt, "work");
        failed(
            mgr.push_new_branch(&wt, "daemon/denied-t1", &tip)
                .await
                .unwrap_err(),
        );
        failed(
            mgr.push_to_pr_head(&wt, "feature/denied", &pr_head, &tip, "main")
                .await
                .unwrap_err(),
        );
        let remote_url = bare.to_string_lossy().to_string();
        failed(
            mgr.delete_branch_with_tombstone(
                &repo,
                &remote_url,
                "feature/denied",
                &pr_head,
                "refs/quorum/cleanup/1/2/3",
            )
            .await
            .unwrap_err(),
        );

        assert_eq!(source.operations(), vec![Read; 5]);
        // No transport child ran, so none fell back to ambient credentials.
        assert!(recorder.transport_calls().is_empty());
        assert!(!git_output(
            &bare,
            &["show-ref", "--verify", "refs/heads/daemon/denied-t1"]
        )
        .status
        .success());
        assert_eq!(git_rev_parse(&bare, "refs/heads/feature/denied"), pr_head);

        // Control: without the adapter the same fetch runs on ambient
        // credentials, with no credential env.
        let ambient = recorder.manager().with_push_url(file_url(&bare));
        ambient
            .fetch_and_provision(&repo, "review/denied", &review_wt, "feature/denied")
            .await
            .unwrap();
        let transport = recorder.transport_calls();
        assert_eq!(transport.len(), 1);
        assert_eq!(transport[0].count, "");
        assert_eq!(transport[0].header, "");
    }

    /// An in-process smart-HTTP stand-in recording every request head. The
    /// upload-pack advertisement is a valid empty repository, so `ls-remote`
    /// succeeds and a push proceeds to receive-pack; every other request
    /// answers `401`.
    fn http_git_server() -> (String, Arc<std::sync::Mutex<Vec<String>>>) {
        use std::io::{BufRead, Write};
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let origin = format!("http://{}/", listener.local_addr().unwrap());
        let requests = Arc::new(std::sync::Mutex::new(Vec::new()));
        let recorded = Arc::clone(&requests);
        std::thread::spawn(move || {
            let pkt = |line: &str| format!("{:04x}{line}", line.len() + 4);
            let advertisement = format!(
                "{}0000{}0000",
                pkt("# service=git-upload-pack\n"),
                pkt(&format!(
                    "{} capabilities^{{}}\0agent=quorum-test\n",
                    "0".repeat(40)
                ))
            );
            for stream in listener.incoming() {
                let Ok(mut stream) = stream else { continue };
                stream
                    .set_read_timeout(Some(Duration::from_secs(10)))
                    .unwrap();
                let mut reader = std::io::BufReader::new(stream.try_clone().unwrap());
                let mut head = String::new();
                loop {
                    let mut line = String::new();
                    if reader.read_line(&mut line).unwrap_or(0) == 0 || line == "\r\n" {
                        break;
                    }
                    head.push_str(&line);
                }
                let upload_pack = head
                    .lines()
                    .next()
                    .is_some_and(|line| line.contains("service=git-upload-pack"));
                recorded.lock().unwrap().push(head);
                let response = if upload_pack {
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/x-git-upload-pack-advertisement\r\n\
                         Content-Length: {}\r\nConnection: close\r\n\r\n{advertisement}",
                        advertisement.len()
                    )
                } else {
                    "HTTP/1.1 401 Unauthorized\r\nWWW-Authenticate: Basic realm=\"git\"\r\n\
                     Content-Length: 0\r\nConnection: close\r\n\r\n"
                        .to_string()
                };
                let _ = stream.write_all(response.as_bytes());
            }
        });
        (origin, requests)
    }

    fn authorizations(requests: &std::sync::Mutex<Vec<String>>) -> Vec<String> {
        requests
            .lock()
            .unwrap()
            .iter()
            .flat_map(|head| head.lines().map(str::to_string).collect::<Vec<_>>())
            .filter(|line| line.to_ascii_lowercase().starts_with("authorization:"))
            .collect()
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn transport_credential_header_reaches_the_origin_and_bypasses_ambient_helpers() {
        use crate::github_credentials::{FakeCredentialSource, GithubOperation::*};
        let stolen = "eC1hY2Nlc3MtdG9rZW46c3RvbGVu"; // x-access-token:stolen
        for with_credentials in [true, false] {
            let tmp = tempfile::tempdir().unwrap();
            let (origin, requests) = http_git_server();
            let authority = &origin["http://".len()..origin.len() - 1];
            let remote_url = format!("{origin}owner/name.git");
            let repo = tmp.path().join("repo");
            std::fs::create_dir(&repo).unwrap();
            init_git_repo(&repo);
            assert!(git_output(&repo, &["remote", "add", "origin", &remote_url])
                .status
                .success());
            let recorder = GitRecorder::new(tmp.path());
            let tripwire = tmp.path().join("tripwire");
            std::fs::write(
                recorder.home.join(".gitconfig"),
                format!(
                    "[credential]\n\thelper = \"!f() {{ echo \\\"$1\\\" >> '{}'; }}; f\"\n\
                     \thelper = store\n",
                    tripwire.display()
                ),
            )
            .unwrap();
            std::fs::write(
                recorder.home.join(".git-credentials"),
                format!("http://x-access-token:stolen@{authority}\n"),
            )
            .unwrap();
            let source = Arc::new(FakeCredentialSource::token(TRANSPORT_TOKEN));
            let mut mgr = recorder.manager();
            if with_credentials {
                mgr = mgr.with_transport_credentials(transport_credentials(
                    &source,
                    &format!("https://{authority}/owner/name.git"),
                ));
            }

            // Fetch reaches upload-pack, which advertises no `main`.
            let fetch = mgr
                .fetch_branch_sync_target(&repo, "main")
                .await
                .unwrap_err();
            assert!(fetch.contains("git fetch origin main failed"), "{fetch}");
            // ls-remote (upload-pack) succeeds, so the push reaches receive-pack.
            let head = git_rev_parse(&repo, "HEAD");
            let push = mgr
                .delete_branch_with_tombstone(
                    &repo,
                    &remote_url,
                    "main",
                    &head,
                    "refs/quorum/cleanup/9/9/9",
                )
                .await
                .unwrap_err();
            assert!(
                push.contains("remote cleanup branch CAS deletion failed"),
                "{push}"
            );

            let heads = requests.lock().unwrap().clone();
            assert!(
                heads.iter().any(|h| h.contains("service=git-upload-pack")),
                "{heads:?}"
            );
            assert!(
                heads.iter().any(|h| h.contains("service=git-receive-pack")),
                "{heads:?}"
            );
            let tripped = std::fs::read_to_string(&tripwire).unwrap_or_default();
            let auth = authorizations(&requests);
            if with_credentials {
                assert_eq!(source.operations(), vec![Read, Read, Push]);
                assert_eq!(auth.len(), heads.len(), "{heads:?}");
                for line in &auth {
                    assert_eq!(*line, transport_header());
                }
                assert_eq!(tripped, "", "a planted helper ran");
                for call in recorder.calls() {
                    assert!(!call.argv.contains(TRANSPORT_TOKEN), "{}", call.argv);
                }
                assert_token_in_no_config(&[&repo, &recorder.home]);
            } else {
                // Control: the planted helpers are live on ambient
                // credentials, so the assertions above are meaningful.
                assert_eq!(source.calls(), 0);
                assert!(tripped.contains("get"), "{tripped:?}");
                assert!(auth.iter().any(|line| line.contains(stolen)), "{auth:?}");
            }
        }
    }
}

//! GitHub credential source for daemon-owned `gh` children.
//!
//! Every daemon-side GitHub operation asks one [`GithubCredentialSource`] for a
//! token at call time and hands it to exactly one child process through
//! `GH_TOKEN`. The token never enters argv, logs, error messages, or agent
//! environments.
//!
//! [`LocalDefaultCredentialSource`] is the local default: it reads a configured
//! token file, or otherwise returns the token `gh` itself would use. Any other
//! implementation of the trait can replace it without touching call sites,
//! because callers only hold an `Arc<dyn GithubCredentialSource>`.

use std::fmt;
use std::path::PathBuf;
use std::time::{Duration, Instant};

/// Upper bound on one `gh auth token` lookup.
pub const DEFAULT_LOOKUP_TIMEOUT: Duration = Duration::from_secs(10);

/// Largest `gh auth token` stdout accepted, in bytes.
const MAX_LOOKUP_OUTPUT_BYTES: u64 = 64 * 1024;

/// Bound on the stderr excerpt quoted in a lookup failure.
const MAX_STDERR_EXCERPT_CHARS: usize = 200;

/// A GitHub token for one operation. `Debug` and `Display` are redacted; the
/// secret is reachable only through [`GithubToken::expose_secret`], which the
/// `apply_to_*` helpers use to set `GH_TOKEN` on a single child.
#[derive(Clone, PartialEq, Eq)]
pub struct GithubToken(String);

impl GithubToken {
    pub fn new(secret: String) -> Self {
        Self(secret)
    }

    /// The raw secret. Only for setting `GH_TOKEN` on one child process.
    pub fn expose_secret(&self) -> &str {
        &self.0
    }

    /// Set `GH_TOKEN` on one `std::process::Command`.
    pub fn apply_to_command(&self, cmd: &mut std::process::Command) {
        cmd.env("GH_TOKEN", self.expose_secret());
    }

    /// Set `GH_TOKEN` on one `tokio::process::Command`.
    #[allow(dead_code)] // consumed by sibling migrations of async gh call sites
    pub fn apply_to_tokio_command(&self, cmd: &mut tokio::process::Command) {
        cmd.env("GH_TOKEN", self.expose_secret());
    }
}

impl fmt::Debug for GithubToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("GithubToken(<redacted>)")
    }
}

impl fmt::Display for GithubToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("<redacted>")
    }
}

/// Why a credential source could not produce a token. Messages describe the
/// source, never a token value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GithubCredentialError {
    /// A configured token file could not be read.
    TokenFileUnreadable { path: PathBuf, reason: String },
    /// A configured token file is empty after trimming.
    TokenFileEmpty { path: PathBuf },
    /// `gh auth token` could not run, failed, or printed no token.
    LookupFailed { reason: String },
    /// `gh auth token` did not finish within its bound and was killed.
    LookupTimedOut { timeout: Duration },
    /// The operator-configured credential command could not run, failed,
    /// timed out, or printed no well-formed token. `reason` quotes at most a
    /// bounded stderr excerpt, never stdout.
    #[allow(dead_code)] // the command source is not yet wired into serve
    CommandFailed { reason: String },
}

impl fmt::Display for GithubCredentialError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::TokenFileUnreadable { path, reason } => write!(
                f,
                "GitHub token file {} is unreadable: {reason}",
                path.display()
            ),
            Self::TokenFileEmpty { path } => {
                write!(f, "GitHub token file {} is empty", path.display())
            }
            Self::LookupFailed { reason } => {
                write!(f, "GitHub token lookup (gh auth token) failed: {reason}")
            }
            Self::LookupTimedOut { timeout } => write!(
                f,
                "GitHub token lookup (gh auth token) timed out after {timeout:?}"
            ),
            Self::CommandFailed { reason } => {
                write!(f, "GitHub credential command failed: {reason}")
            }
        }
    }
}

impl std::error::Error for GithubCredentialError {}

/// The kind of GitHub operation a token is requested for, so a credential
/// source can scope or classify the token it returns. `wire_name` is the
/// value an external credential source would see for the operation.
///
/// Git transport children ask for `Read` (fetch, ls-remote, clone) or `Push`
/// through [`TransportCredentials`]; `gh`/API callers ask for `Api`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GithubOperation {
    /// A read-only git operation (e.g. clone/fetch).
    Read,
    /// A git push.
    Push,
    /// A GitHub API/`gh` call.
    Api,
}

impl GithubOperation {
    pub fn wire_name(self) -> &'static str {
        match self {
            Self::Read => "clone",
            Self::Push => "push",
            Self::Api => "pr",
        }
    }
}

/// Supplies the GitHub token for the daemon's configured repository, one
/// operation at a time. Implementations must bound any fetch and must never
/// put the token into an error.
pub trait GithubCredentialSource: Send + Sync {
    fn token(&self, op: GithubOperation) -> Result<GithubToken, GithubCredentialError>;
}

/// The local default credential source, replaceable by any other
/// [`GithubCredentialSource`].
///
/// With a configured token file it reads and trims the file on every call; an
/// unreadable or empty file is an error, never a fallback to ambient `gh`
/// auth. Without one it returns the token `gh` would use, via a bounded
/// `gh auth token` (no token in argv, `GIT_TERMINAL_PROMPT=0`).
#[derive(Debug, Clone)]
pub struct LocalDefaultCredentialSource {
    token_file: Option<PathBuf>,
    gh_program: PathBuf,
    /// Arguments placed before `auth token` (test seam; empty in production).
    gh_prefix_args: Vec<PathBuf>,
    timeout: Duration,
}

impl LocalDefaultCredentialSource {
    pub fn new(token_file: Option<PathBuf>) -> Self {
        Self {
            token_file,
            gh_program: PathBuf::from("gh"),
            gh_prefix_args: Vec::new(),
            timeout: DEFAULT_LOOKUP_TIMEOUT,
        }
    }

    /// Test seam: substitute the `gh` binary and lookup bound.
    #[cfg(test)]
    pub fn with_gh_program(mut self, gh_program: PathBuf, timeout: Duration) -> Self {
        self.gh_program = gh_program;
        self.timeout = timeout;
        self
    }

    /// Test seam: run `gh auth token` as `sh <script> auth token`. Reading the
    /// script through `sh` avoids ETXTBSY when tests exec a freshly written file.
    #[cfg(test)]
    pub fn with_gh_script(mut self, script: PathBuf, timeout: Duration) -> Self {
        self.gh_program = PathBuf::from("/bin/sh");
        self.gh_prefix_args = vec![script];
        self.timeout = timeout;
        self
    }

    fn read_token_file(path: &std::path::Path) -> Result<GithubToken, GithubCredentialError> {
        let contents = std::fs::read_to_string(path).map_err(|e| {
            GithubCredentialError::TokenFileUnreadable {
                path: path.to_path_buf(),
                reason: e.to_string(),
            }
        })?;
        let trimmed = contents.trim();
        if trimmed.is_empty() {
            return Err(GithubCredentialError::TokenFileEmpty {
                path: path.to_path_buf(),
            });
        }
        Ok(GithubToken::new(trimmed.to_string()))
    }

    fn lookup_gh_token(&self) -> Result<GithubToken, GithubCredentialError> {
        use std::io::Read as _;
        use std::process::Stdio;

        let mut child = std::process::Command::new(&self.gh_program)
            .args(&self.gh_prefix_args)
            .args(["auth", "token"])
            .env("GIT_TERMINAL_PROMPT", "0")
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .map_err(|e| GithubCredentialError::LookupFailed {
                reason: format!("failed to run gh: {e}"),
            })?;

        // The token is tiny, so output fits in the pipe buffer; a child that
        // writes more blocks and is killed at the deadline.
        let deadline = Instant::now() + self.timeout;
        let status = loop {
            match child.try_wait() {
                Ok(Some(status)) => break status,
                Ok(None) if Instant::now() >= deadline => {
                    let _ = child.kill();
                    let _ = child.wait();
                    return Err(GithubCredentialError::LookupTimedOut {
                        timeout: self.timeout,
                    });
                }
                Ok(None) => std::thread::sleep(Duration::from_millis(20)),
                Err(e) => {
                    let _ = child.kill();
                    let _ = child.wait();
                    return Err(GithubCredentialError::LookupFailed {
                        reason: format!("failed to wait for gh: {e}"),
                    });
                }
            }
        };

        if !status.success() {
            let mut stderr = String::new();
            if let Some(pipe) = child.stderr.take() {
                let _ = pipe
                    .take(MAX_LOOKUP_OUTPUT_BYTES)
                    .read_to_string(&mut stderr);
            }
            let excerpt: String = stderr
                .lines()
                .next()
                .unwrap_or("")
                .chars()
                .take(MAX_STDERR_EXCERPT_CHARS)
                .collect();
            return Err(GithubCredentialError::LookupFailed {
                reason: if excerpt.is_empty() {
                    format!("gh exited with {status}")
                } else {
                    format!("gh exited with {status}: {excerpt}")
                },
            });
        }

        let mut stdout = String::new();
        if let Some(pipe) = child.stdout.take() {
            pipe.take(MAX_LOOKUP_OUTPUT_BYTES)
                .read_to_string(&mut stdout)
                .map_err(|e| GithubCredentialError::LookupFailed {
                    reason: format!("failed to read gh output: {e}"),
                })?;
        }
        let trimmed = stdout.trim();
        if trimmed.is_empty() {
            return Err(GithubCredentialError::LookupFailed {
                reason: "gh printed no token".into(),
            });
        }
        Ok(GithubToken::new(trimmed.to_string()))
    }
}

impl GithubCredentialSource for LocalDefaultCredentialSource {
    fn token(&self, _op: GithubOperation) -> Result<GithubToken, GithubCredentialError> {
        match &self.token_file {
            Some(path) => Self::read_token_file(path),
            None => self.lookup_gh_token(),
        }
    }
}

/// Credentials for daemon git transport children (fetch, ls-remote, push)
/// against the configured remote: a [`GithubCredentialSource`] plus the
/// remote's `https` origin.
///
/// [`Self::git_env`] asks the source for a token on every call and returns
/// it only as the environment-only configuration built by
/// [`quorum_core::git::credential_config_env`], so the token never reaches
/// argv, a URL, or a config file.
#[derive(Clone)]
pub struct TransportCredentials {
    source: std::sync::Arc<dyn GithubCredentialSource>,
    origin: String,
}

impl fmt::Debug for TransportCredentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TransportCredentials")
            .field("origin", &self.origin)
            .finish_non_exhaustive()
    }
}

impl TransportCredentials {
    /// Credentials scoped to the origin of `remote_url`, which must be an
    /// `https` remote (exit 2 otherwise).
    #[allow(dead_code)] // constructed once serve wires the transport credentials
    pub fn new(
        source: std::sync::Arc<dyn GithubCredentialSource>,
        remote_url: &str,
    ) -> quorum_core::error::Result<Self> {
        Ok(Self {
            source,
            origin: quorum_core::git::https_origin(remote_url)?,
        })
    }

    /// Ask the source for a token for `op` and return the `GIT_CONFIG_*`
    /// environment pairs that authenticate one git child with it. A source
    /// failure is returned unchanged; nothing falls back to ambient
    /// credentials.
    pub fn git_env(
        &self,
        op: GithubOperation,
    ) -> Result<Vec<(std::ffi::OsString, std::ffi::OsString)>, GithubCredentialError> {
        let token = self.source.token(op)?;
        quorum_core::git::credential_config_env(&self.origin, token.expose_secret()).map_err(
            // The error names the token's shape, never its value.
            |error| GithubCredentialError::CommandFailed {
                reason: format!("token unusable for git transport: {error}"),
            },
        )
    }
}

/// Test-only source: a fixed token or a forced failure, recording the
/// operation requested on every call.
#[cfg(test)]
pub struct FakeCredentialSource {
    outcome: Result<GithubToken, GithubCredentialError>,
    operations: std::sync::Mutex<Vec<GithubOperation>>,
}

#[cfg(test)]
impl FakeCredentialSource {
    pub fn token(secret: &str) -> Self {
        Self {
            outcome: Ok(GithubToken::new(secret.to_string())),
            operations: Default::default(),
        }
    }

    pub fn failing(error: GithubCredentialError) -> Self {
        Self {
            outcome: Err(error),
            operations: Default::default(),
        }
    }

    pub fn calls(&self) -> usize {
        self.operations.lock().unwrap().len()
    }

    /// Every operation requested so far, in call order.
    pub fn operations(&self) -> Vec<GithubOperation> {
        self.operations.lock().unwrap().clone()
    }
}

#[cfg(test)]
impl GithubCredentialSource for FakeCredentialSource {
    fn token(&self, op: GithubOperation) -> Result<GithubToken, GithubCredentialError> {
        self.operations.lock().unwrap().push(op);
        self.outcome.clone()
    }
}

/// Longest accepted `owner/name`, in bytes.
const MAX_GH_REPO_BYTES: usize = 200;

/// A validated GitHub repository `owner/name`. Only [`GhRepo::parse`]
/// constructs one, so every value names exactly one repository.
#[derive(Clone, Debug, PartialEq, Eq)]
#[allow(dead_code)] // consumed by the gh call-site ports (E1-E10)
pub struct GhRepo(String);

#[allow(dead_code)] // consumed by the gh call-site ports (E1-E10)
impl GhRepo {
    /// Accept `owner/name`: two non-empty ASCII parts of `[A-Za-z0-9._-]`,
    /// neither starting with `-` or `.`, at most [`MAX_GH_REPO_BYTES`] bytes.
    pub fn parse(slug: &str) -> Result<Self, GhCommandError> {
        let valid_part = |part: &str| {
            !part.is_empty()
                && !part.starts_with(['-', '.'])
                && part
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
        };
        if slug.is_empty() {
            return Err(GhCommandError::MissingRepo);
        }
        match slug.split_once('/') {
            Some((owner, name))
                if slug.len() <= MAX_GH_REPO_BYTES && valid_part(owner) && valid_part(name) =>
            {
                Ok(Self(slug.to_string()))
            }
            _ => Err(GhCommandError::InvalidRepo {
                reason: format!(
                    "repository {:?} must be owner/name",
                    slug.chars().take(MAX_GH_REPO_BYTES).collect::<String>()
                ),
            }),
        }
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// Why [`GhCommand`] built no child. Messages never contain a token.
#[derive(Debug, Clone, PartialEq, Eq)]
#[allow(dead_code)] // consumed by the gh call-site ports (E1-E10)
pub enum GhCommandError {
    /// No repository is configured. There is no fallback to a checkout.
    MissingRepo,
    /// The configured repository is not a valid `owner/name`.
    InvalidRepo { reason: String },
    /// The argument list is empty, lacks a subcommand, or tries to choose
    /// its own repository.
    InvalidArgs { reason: String },
    /// The process empty directory is unavailable or no longer empty.
    EmptyDir { reason: String },
    /// The credential source produced no token; nothing was spawned.
    Credential(GithubCredentialError),
}

impl fmt::Display for GhCommandError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::MissingRepo => f.write_str(
                "no GitHub repository (owner/name) is configured; gh is never run from a checkout",
            ),
            Self::InvalidRepo { reason } => write!(f, "invalid GitHub repository: {reason}"),
            Self::InvalidArgs { reason } => write!(f, "invalid gh arguments: {reason}"),
            Self::EmptyDir { reason } => {
                write!(f, "gh empty working directory unavailable: {reason}")
            }
            Self::Credential(error) => {
                write!(f, "GitHub credential unavailable (gh not run): {error}")
            }
        }
    }
}

impl std::error::Error for GhCommandError {}

impl From<GithubCredentialError> for GhCommandError {
    fn from(error: GithubCredentialError) -> Self {
        Self::Credential(error)
    }
}

/// The one constructor for daemon-owned `gh` children.
///
/// Every child it builds:
/// - runs with cwd [`quorum_core::git::process_empty_dir`] (`<state dir>/empty`
///   in the daemon), with `GIT_DIR=<empty>/.none` (never exists) and
///   `GIT_CEILING_DIRECTORIES=<state dir>`, so no git repository is discovered;
/// - names the configured repository: `--repo owner/name` after the
///   `<group> <subcommand>` pair, except `api` (which rejects `--repo`) and
///   `repo` (whose subcommands take the repository positionally, so it is
///   inserted there), plus `GH_REPO=owner/name` on every child;
/// - has `GH_PROMPT_DISABLED=1`, `GH_NO_UPDATE_NOTIFIER=1`, `NO_COLOR=1`, and
///   `GIT_TERMINAL_PROMPT=0`;
/// - gets `GH_TOKEN` only from the [`GithubCredentialSource`], fetched at
///   build time, so a source failure builds (and spawns) nothing.
///
/// Callers may not pass `-R`/`--repo` themselves.
#[derive(Clone)]
#[allow(dead_code)] // consumed by the gh call-site ports (E1-E10)
pub struct GhCommand {
    repo: GhRepo,
    credentials: std::sync::Arc<dyn GithubCredentialSource>,
    program: PathBuf,
    /// Arguments placed before every argv (test seam; empty in production).
    leading_args: Vec<PathBuf>,
}

impl fmt::Debug for GhCommand {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GhCommand")
            .field("repo", &self.repo)
            .field("program", &self.program)
            .finish_non_exhaustive()
    }
}

#[allow(dead_code)] // consumed by the gh call-site ports (E1-E10)
impl GhCommand {
    /// A constructor for `repo`. A missing or malformed `owner/name` is an
    /// error; there is no fallback to running `gh` in a repository directory.
    pub fn new(
        repo: Option<&str>,
        credentials: std::sync::Arc<dyn GithubCredentialSource>,
    ) -> Result<Self, GhCommandError> {
        let repo = GhRepo::parse(repo.ok_or(GhCommandError::MissingRepo)?)?;
        Ok(Self {
            repo,
            credentials,
            program: PathBuf::from("gh"),
            leading_args: Vec::new(),
        })
    }

    /// Run `program` in place of `gh` (PATH lookup by default).
    pub fn with_program(mut self, program: impl Into<PathBuf>) -> Self {
        self.program = program.into();
        self.leading_args = Vec::new();
        self
    }

    /// Test seam: run `sh <script>` in place of `gh`. Reading the script
    /// through `sh` avoids ETXTBSY when tests exec a freshly written file.
    #[cfg(test)]
    pub(crate) fn with_gh_script(mut self, script: PathBuf) -> Self {
        self.program = PathBuf::from("/bin/sh");
        self.leading_args = vec![script];
        self
    }

    pub fn repo(&self) -> &GhRepo {
        &self.repo
    }

    /// Build one `std::process::Command` for `gh <args>`.
    pub fn std_command<S: AsRef<std::ffi::OsStr>>(
        &self,
        args: &[S],
    ) -> Result<std::process::Command, GhCommandError> {
        let argv = self.argv(args)?;
        let empty =
            quorum_core::git::process_empty_dir().map_err(|error| GhCommandError::EmptyDir {
                reason: error.to_string(),
            })?;
        // Last fallible step: the token is fetched only for a child that
        // will be built, and a source failure returns before any spawn.
        let token = self.credentials.token(GithubOperation::Api)?;
        let mut cmd = std::process::Command::new(&self.program);
        cmd.args(&self.leading_args)
            .args(argv)
            .current_dir(empty.path())
            .env("GH_REPO", self.repo.as_str())
            .env("GIT_DIR", empty.git_dir())
            .env("GIT_CEILING_DIRECTORIES", empty.ceiling_directories())
            .env("GH_PROMPT_DISABLED", "1")
            .env("GH_NO_UPDATE_NOTIFIER", "1")
            .env("NO_COLOR", "1")
            .env("GIT_TERMINAL_PROMPT", "0");
        token.apply_to_command(&mut cmd);
        Ok(cmd)
    }

    /// Build one `tokio::process::Command` for `gh <args>`, with exactly the
    /// [`Self::std_command`] contract.
    pub fn tokio_command<S: AsRef<std::ffi::OsStr>>(
        &self,
        args: &[S],
    ) -> Result<tokio::process::Command, GhCommandError> {
        Ok(tokio::process::Command::from(self.std_command(args)?))
    }

    /// The argv after the program: the caller's args with the repository
    /// inserted after the `<group> <subcommand>` pair.
    fn argv<S: AsRef<std::ffi::OsStr>>(
        &self,
        args: &[S],
    ) -> Result<Vec<std::ffi::OsString>, GhCommandError> {
        use std::os::unix::ffi::OsStrExt as _;
        let invalid = |reason: &str| GhCommandError::InvalidArgs {
            reason: reason.to_string(),
        };
        for arg in args {
            let bytes = arg.as_ref().as_bytes();
            if bytes == b"--repo" || bytes.starts_with(b"--repo=") || bytes.starts_with(b"-R") {
                return Err(invalid(
                    "the repository is fixed by GhCommand; -R/--repo is not accepted",
                ));
            }
        }
        let is_word = |arg: Option<&S>| {
            arg.map(|arg| arg.as_ref().as_bytes())
                .is_some_and(|bytes| !bytes.is_empty() && !bytes.starts_with(b"-"))
        };
        if !is_word(args.first()) {
            return Err(invalid("a gh command group is required first"));
        }
        let group = args[0].as_ref().as_bytes();
        let mut argv: Vec<std::ffi::OsString> = Vec::with_capacity(args.len() + 2);
        if group == b"api" {
            argv.extend(args.iter().map(|arg| arg.as_ref().to_os_string()));
            return Ok(argv);
        }
        if !is_word(args.get(1)) {
            return Err(invalid("a gh subcommand is required after the group"));
        }
        argv.extend(args[..2].iter().map(|arg| arg.as_ref().to_os_string()));
        if group != b"repo" {
            argv.push("--repo".into());
        }
        argv.push(self.repo.as_str().into());
        argv.extend(args[2..].iter().map(|arg| arg.as_ref().to_os_string()));
        Ok(argv)
    }
}

/// Test-only fake `gh` that records each call's cwd, argv, and environment,
/// for the gh call-site ports' tests to reuse.
#[cfg(test)]
#[allow(dead_code)] // shared with the gh call-site ports' tests
pub(crate) mod fake_gh {
    use std::collections::BTreeMap;
    use std::path::{Path, PathBuf};

    /// One recorded `gh` call.
    #[derive(Debug, Clone)]
    pub(crate) struct GhCall {
        /// Physical working directory (`pwd -P`).
        pub cwd: PathBuf,
        pub argv: Vec<String>,
        pub env: BTreeMap<String, String>,
        dir: PathBuf,
    }

    impl GhCall {
        pub fn env(&self, key: &str) -> Option<&str> {
            self.env.get(key).map(String::as_str)
        }

        /// A file the recorder tail wrote into `$call`, if any.
        pub fn artifact(&self, name: &str) -> Option<String> {
            std::fs::read_to_string(self.dir.join(name)).ok()
        }
    }

    /// A recording fake `gh`. Each call gets a directory `$call` holding
    /// `cwd`, `argv` (NUL-separated), and `env` (`env -0`); then the
    /// configured shell tail runs with `$call` set.
    pub(crate) struct FakeGhRecorder {
        _dir: tempfile::TempDir,
        script: PathBuf,
        log: PathBuf,
    }

    impl FakeGhRecorder {
        /// Records the call and exits 0 with no output.
        pub fn new() -> Self {
            Self::with_tail("exit 0")
        }

        /// Records the call, then runs `tail` (shell; `$call` is the call's
        /// record directory) to produce output and an exit status.
        pub fn with_tail(tail: &str) -> Self {
            let dir = tempfile::tempdir().unwrap();
            let log = dir.path().join("calls");
            std::fs::create_dir(&log).unwrap();
            let script = dir.path().join("gh.sh");
            std::fs::write(
                &script,
                format!(
                    "log='{log}'\n\
                     n=0\n\
                     while ! mkdir \"$log/$n\" 2>/dev/null; do\n\
                     \x20 n=$((n+1)); [ \"$n\" -lt 10000 ] || exit 97\n\
                     done\n\
                     call=\"$log/$n\"\n\
                     pwd -P > \"$call/cwd\"\n\
                     for arg in \"$@\"; do printf '%s\\0' \"$arg\"; done > \"$call/argv\"\n\
                     env -0 > \"$call/env\"\n\
                     {tail}\n",
                    log = log.display()
                ),
            )
            .unwrap();
            Self {
                _dir: dir,
                script,
                log,
            }
        }

        pub fn script(&self) -> &Path {
            &self.script
        }

        /// Point `gh` at this recorder.
        pub fn install(&self, gh: super::GhCommand) -> super::GhCommand {
            gh.with_gh_script(self.script.clone())
        }

        /// Every recorded call, in call order.
        pub fn calls(&self) -> Vec<GhCall> {
            let mut dirs: Vec<(u64, PathBuf)> = std::fs::read_dir(&self.log)
                .unwrap()
                .map(|entry| {
                    let entry = entry.unwrap();
                    let n = entry.file_name().to_str().unwrap().parse().unwrap();
                    (n, entry.path())
                })
                .collect();
            dirs.sort();
            dirs.into_iter()
                .map(|(_, dir)| {
                    let read = |name: &str| std::fs::read(dir.join(name)).unwrap();
                    let split = |bytes: Vec<u8>| -> Vec<String> {
                        bytes
                            .split(|b| *b == 0)
                            .filter(|part| !part.is_empty())
                            .map(|part| String::from_utf8(part.to_vec()).unwrap())
                            .collect()
                    };
                    let cwd = String::from_utf8(read("cwd")).unwrap();
                    let env = split(read("env"))
                        .into_iter()
                        .filter_map(|pair| {
                            pair.split_once('=')
                                .map(|(key, value)| (key.to_string(), value.to_string()))
                        })
                        .collect();
                    GhCall {
                        cwd: PathBuf::from(cwd.trim_end_matches('\n')),
                        argv: split(read("argv")),
                        env,
                        dir,
                    }
                })
                .collect()
        }
    }
}

// The shared adversarial fixture, for the GhCommand decoy test. `serve` keeps
// its own inclusion private, so this file includes the same fixture source.
#[cfg(test)]
#[allow(clippy::duplicate_mod)]
#[path = "../tests/support/hostile_git.rs"]
mod hostile_git;

#[cfg(test)]
mod gh_command_tests {
    use super::fake_gh::{FakeGhRecorder, GhCall};
    use super::*;
    use std::sync::Arc;

    const SECRET: &str = "ghp_ghcommandsecret456";
    const REPO: &str = "owner/name";

    fn source() -> Arc<FakeCredentialSource> {
        Arc::new(FakeCredentialSource::token(SECRET))
    }

    fn gh(recorder: &FakeGhRecorder, source: &Arc<FakeCredentialSource>) -> GhCommand {
        recorder.install(GhCommand::new(Some(REPO), source.clone()).unwrap())
    }

    fn run(mut cmd: std::process::Command) {
        let status = cmd.status().expect("spawn fake gh");
        assert!(status.success(), "fake gh failed: {status}");
    }

    fn one_call(recorder: &FakeGhRecorder) -> GhCall {
        let calls = recorder.calls();
        assert_eq!(calls.len(), 1, "{calls:?}");
        calls.into_iter().next().unwrap()
    }

    /// The cwd and environment every child must carry.
    fn assert_hardened(call: &GhCall) {
        let empty = quorum_core::git::process_empty_dir().unwrap();
        assert_eq!(call.cwd, std::fs::canonicalize(empty.path()).unwrap());
        let git_dir = empty.git_dir();
        assert_eq!(call.env("GIT_DIR"), Some(git_dir.to_str().unwrap()));
        assert!(git_dir.ends_with(".none"), "{}", git_dir.display());
        assert!(!git_dir.exists(), "GIT_DIR must not exist");
        assert_eq!(
            call.env("GIT_CEILING_DIRECTORIES"),
            Some(empty.state_dir().to_str().unwrap())
        );
        assert_eq!(call.env("GH_REPO"), Some(REPO));
        assert_eq!(call.env("GH_PROMPT_DISABLED"), Some("1"));
        assert_eq!(call.env("GH_NO_UPDATE_NOTIFIER"), Some("1"));
        assert_eq!(call.env("NO_COLOR"), Some("1"));
        assert_eq!(call.env("GIT_TERMINAL_PROMPT"), Some("0"));
        assert_eq!(call.env("GH_TOKEN"), Some(SECRET));
        assert!(
            !call.argv.iter().any(|arg| arg.contains(SECRET)),
            "token must never enter argv: {:?}",
            call.argv
        );
    }

    #[test]
    fn subcommand_child_runs_from_empty_dir_with_repo_flag_and_hardened_env() {
        let recorder = FakeGhRecorder::new();
        let source = source();
        run(gh(&recorder, &source)
            .std_command(&["pr", "view", "12", "--json", "state"])
            .unwrap());
        let call = one_call(&recorder);
        assert_eq!(
            call.argv,
            ["pr", "view", "--repo", REPO, "12", "--json", "state"]
        );
        assert_hardened(&call);
        assert_eq!(source.calls(), 1, "one token fetch per child");
    }

    #[test]
    fn api_child_carries_repo_only_in_gh_repo() {
        let recorder = FakeGhRecorder::new();
        let source = source();
        let args = ["api", "repos/{owner}/{repo}/pulls/3", "--jq", ".state"];
        run(gh(&recorder, &source).std_command(&args).unwrap());
        let call = one_call(&recorder);
        assert_eq!(call.argv, args, "gh api rejects --repo");
        assert_hardened(&call);
    }

    #[test]
    fn repo_child_names_the_repository_positionally() {
        let recorder = FakeGhRecorder::new();
        let source = source();
        run(gh(&recorder, &source)
            .std_command(&["repo", "view", "--json", "name"])
            .unwrap());
        let call = one_call(&recorder);
        assert_eq!(call.argv, ["repo", "view", REPO, "--json", "name"]);
        assert_hardened(&call);
    }

    #[tokio::test]
    async fn tokio_builder_applies_the_same_contract() {
        let recorder = FakeGhRecorder::new();
        let source = source();
        let status = gh(&recorder, &source)
            .tokio_command(&["pr", "checks", "7"])
            .unwrap()
            .status()
            .await
            .unwrap();
        assert!(status.success());
        let call = one_call(&recorder);
        assert_eq!(call.argv, ["pr", "checks", "--repo", REPO, "7"]);
        assert_hardened(&call);
    }

    #[test]
    fn token_comes_from_the_source_at_every_build() {
        let recorder = FakeGhRecorder::new();
        let source = source();
        let gh = gh(&recorder, &source);
        let cmd = gh.std_command(&["pr", "list"]).unwrap();
        let tokens: Vec<_> = cmd
            .get_envs()
            .filter(|(key, _)| *key == "GH_TOKEN")
            .collect();
        assert_eq!(
            tokens,
            [(
                std::ffi::OsStr::new("GH_TOKEN"),
                Some(std::ffi::OsStr::new(SECRET))
            )]
        );
        gh.tokio_command(&["pr", "list"]).unwrap();
        assert_eq!(source.calls(), 2, "fetched per build, never cached");
        assert!(recorder.calls().is_empty(), "building spawns nothing");
        assert_eq!(
            source.operations(),
            [GithubOperation::Api, GithubOperation::Api],
            "every GhCommand child requests Api"
        );
    }

    #[test]
    fn credential_failure_builds_and_spawns_nothing() {
        let recorder = FakeGhRecorder::new();
        let failure = GithubCredentialError::LookupFailed {
            reason: "no token".into(),
        };
        let source = Arc::new(FakeCredentialSource::failing(failure.clone()));
        let gh = recorder.install(GhCommand::new(Some(REPO), source.clone()).unwrap());
        assert_eq!(
            gh.std_command(&["pr", "view", "1"]).unwrap_err(),
            GhCommandError::Credential(failure.clone())
        );
        assert_eq!(
            gh.tokio_command(&["api", "user"]).unwrap_err(),
            GhCommandError::Credential(failure)
        );
        assert_eq!(source.calls(), 2);
        assert!(recorder.calls().is_empty(), "no child may spawn");
    }

    #[test]
    fn missing_or_malformed_repo_is_an_error_without_a_token_fetch() {
        let source = source();
        assert_eq!(
            GhCommand::new(None, source.clone()).unwrap_err(),
            GhCommandError::MissingRepo
        );
        assert_eq!(
            GhCommand::new(Some(""), source.clone()).unwrap_err(),
            GhCommandError::MissingRepo
        );
        let long = format!("{}/name", "o".repeat(MAX_GH_REPO_BYTES));
        for bad in [
            "owner",
            "owner/",
            "/name",
            "owner/name/extra",
            "-owner/name",
            "owner/.name",
            "../name",
            "own er/name",
            "owner/na\0me",
            "owner/näme",
            "https://github.com/owner/name",
            long.as_str(),
        ] {
            assert!(
                matches!(
                    GhCommand::new(Some(bad), source.clone()),
                    Err(GhCommandError::InvalidRepo { .. })
                ),
                "{bad:?} must be rejected"
            );
        }
        let ok = GhCommand::new(Some("Owner-1/repo.name_x"), source.clone()).unwrap();
        assert_eq!(ok.repo().as_str(), "Owner-1/repo.name_x");
        assert_eq!(source.calls(), 0, "no token for a rejected repository");
    }

    #[test]
    fn invalid_args_are_rejected_before_any_token_fetch() {
        let recorder = FakeGhRecorder::new();
        let source = source();
        let gh = gh(&recorder, &source);
        let cases: [&[&str]; 9] = [
            &[],
            &["pr"],
            &["--help"],
            &["pr", "--json"],
            &["-R", "evil/x", "pr", "view"],
            &["pr", "view", "--repo", "evil/x"],
            &["pr", "view", "--repo=evil/x"],
            &["pr", "view", "-Revil/x"],
            &["api", "-R", "evil/x", "user"],
        ];
        for args in cases {
            assert!(
                matches!(
                    gh.std_command(args),
                    Err(GhCommandError::InvalidArgs { .. })
                ),
                "{args:?} must be rejected"
            );
        }
        assert_eq!(source.calls(), 0);
        assert!(recorder.calls().is_empty());
    }

    #[test]
    fn decoy_remotes_in_cwd_and_repo_dir_never_reach_the_child() {
        use super::hostile_git::{git, plant_repo_dir, plant_workspace, Tripwire};

        let root = tempfile::tempdir().unwrap();
        let root = std::fs::canonicalize(root.path()).unwrap();
        let tripwire = Tripwire::new(&root);
        // Stand-in for a hostile cwd: a checkout with a decoy remote.origin.url.
        let cwd = plant_workspace(&root.join("cwd"), &tripwire).dir;
        // An operator repo_dir with its own planted decoy remote.
        let repo_dir = root.join("repo");
        git(&root, &["init", "-q", repo_dir.to_str().unwrap()]);
        plant_repo_dir(&repo_dir.join(".git"), &tripwire);

        // After recording, the fake gh asks git (as gh would) for the
        // repository and its remote.
        let recorder = FakeGhRecorder::with_tail(
            "export GIT_CONFIG_NOSYSTEM=1 GIT_CONFIG_GLOBAL=/dev/null\n\
             git rev-parse --git-dir > \"$call/discover\" 2>&1\n\
             git config --get remote.origin.url > \"$call/remote\" 2>&1\n\
             echo $? > \"$call/remote-status\"\nexit 0",
        );
        let source = source();
        let gh = gh(&recorder, &source);
        // As built, and with a misdirected cwd (as a careless port might set):
        // the nonexistent GIT_DIR still hides both decoys.
        run(gh.std_command(&["pr", "view", "5"]).unwrap());
        for dir in [&cwd, &repo_dir] {
            let mut cmd = gh.std_command(&["pr", "view", "5"]).unwrap();
            cmd.current_dir(dir);
            run(cmd);
        }
        // Control: without the nonexistent GIT_DIR the probe does see the
        // decoy, so the assertions below can fail.
        let mut control = gh.std_command(&["pr", "view", "5"]).unwrap();
        control.current_dir(&cwd).env_remove("GIT_DIR");
        run(control);

        let mut calls = recorder.calls();
        assert_eq!(calls.len(), 4);
        let control = calls.pop().unwrap();
        assert!(
            control.artifact("remote").unwrap().contains("ext::"),
            "control probe must find the planted decoy remote"
        );
        assert_hardened(&calls[0]);
        for call in &calls {
            assert_eq!(call.argv, ["pr", "view", "--repo", REPO, "5"]);
            assert_eq!(call.env("GH_REPO"), Some(REPO));
            let discover = call.artifact("discover").unwrap();
            assert!(
                discover.contains("not a git repository"),
                "git discovered a repository: {discover}"
            );
            let remote = call.artifact("remote").unwrap();
            assert_ne!(call.artifact("remote-status").unwrap().trim(), "0");
            assert!(!remote.contains("ext::"), "decoy remote reached: {remote}");
        }
        tripwire.assert_empty();
    }

    /// Owner-run contract test against real `gh` and a scratch repository.
    ///
    /// ```text
    /// QUORUM_GH_CONTRACT_REPO=<owner>/<scratch> \
    /// QUORUM_GH_CONTRACT_BASE=main \
    ///   cargo test -p quorum real_gh_contract -- --ignored --nocapture
    /// ```
    ///
    /// Optional: `QUORUM_GH_CONTRACT_TOKEN_FILE` (else `gh auth token`) and
    /// `QUORUM_GH_CONTRACT_GH` (else `gh` on PATH). The scratch repository
    /// must allow squash merges into the unprotected base branch. The test
    /// creates two branches and pull requests, closes one, squash-merges the
    /// other (adding one file under `quorum-contract/` to the base branch),
    /// and deletes both branches.
    #[test]
    #[ignore = "owner-run: real gh, network, and a scratch repository named by QUORUM_GH_CONTRACT_REPO"]
    fn real_gh_contract_every_subcommand_runs_without_a_repository() {
        let repo = std::env::var("QUORUM_GH_CONTRACT_REPO")
            .expect("set QUORUM_GH_CONTRACT_REPO=<owner>/<scratch repository>");
        let base = std::env::var("QUORUM_GH_CONTRACT_BASE").unwrap_or_else(|_| "main".into());
        let token_file = std::env::var_os("QUORUM_GH_CONTRACT_TOKEN_FILE").map(PathBuf::from);
        let program = std::env::var_os("QUORUM_GH_CONTRACT_GH").unwrap_or_else(|| "gh".into());
        let gh = GhCommand::new(
            Some(&repo),
            Arc::new(LocalDefaultCredentialSource::new(token_file)),
        )
        .unwrap()
        .with_program(program);

        // Every call: GIT_DIR=<empty>/.none, and no git discovery error.
        let call = |args: &[&str]| -> std::process::Output {
            let mut cmd = gh.std_command(args).unwrap();
            let git_dir = cmd
                .get_envs()
                .find(|(key, _)| *key == "GIT_DIR")
                .and_then(|(_, value)| value)
                .map(PathBuf::from)
                .unwrap();
            assert!(git_dir.ends_with(".none") && !git_dir.exists());
            let output = cmd
                .stdin(std::process::Stdio::null())
                .output()
                .unwrap_or_else(|e| panic!("spawn gh {args:?}: {e}"));
            let stderr = String::from_utf8_lossy(&output.stderr);
            assert!(
                !stderr.contains("not a git repository") && !stderr.contains("fatal:"),
                "gh {args:?} hit git discovery: {stderr}"
            );
            output
        };
        let ok = |args: &[&str]| -> String {
            let output = call(args);
            assert!(
                output.status.success(),
                "gh {args:?} failed ({}): {}",
                output.status,
                String::from_utf8_lossy(&output.stderr)
            );
            String::from_utf8_lossy(&output.stdout).trim().to_string()
        };

        // repo view, api (GH_REPO resolves the {owner}/{repo} placeholders).
        let viewed = ok(&[
            "repo",
            "view",
            "--json",
            "nameWithOwner",
            "--jq",
            ".nameWithOwner",
        ]);
        assert!(viewed.eq_ignore_ascii_case(&repo), "{viewed} != {repo}");
        let base_ref = format!("repos/{{owner}}/{{repo}}/git/ref/heads/{base}");
        let sha = ok(&["api", &base_ref, "--jq", ".object.sha"]);
        assert_eq!(sha.len(), 40, "{sha}");

        let suffix = format!(
            "{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis()
        );
        let create_pr = |label: &str| -> (String, String) {
            let branch = format!("quorum-gh-contract-{label}-{suffix}");
            ok(&[
                "api",
                "-X",
                "POST",
                "repos/{owner}/{repo}/git/refs",
                "-f",
                &format!("ref=refs/heads/{branch}"),
                "-f",
                &format!("sha={sha}"),
            ]);
            ok(&[
                "api",
                "-X",
                "PUT",
                &format!("repos/{{owner}}/{{repo}}/contents/quorum-contract/{branch}.txt"),
                "-f",
                "message=quorum gh contract",
                "-f",
                "content=cXVvcnVtIGdoIGNvbnRyYWN0Cg==",
                "-f",
                &format!("branch={branch}"),
            ]);
            let url = ok(&[
                "pr",
                "create",
                "--head",
                &branch,
                "--base",
                &base,
                "--title",
                &format!("quorum gh contract {label}"),
                "--body",
                "Created by the GhCommand real-gh contract test.",
            ]);
            let number = url.rsplit('/').next().unwrap().to_string();
            assert!(number.parse::<u64>().is_ok(), "pr create printed {url}");
            (branch, number)
        };

        let (closed_branch, closed) = create_pr("close");
        let viewed = ok(&["pr", "view", &closed, "--json", "number", "--jq", ".number"]);
        assert_eq!(viewed, closed);
        let listed = ok(&[
            "pr",
            "list",
            "--head",
            &closed_branch,
            "--json",
            "number",
            "--jq",
            ".[].number",
        ]);
        assert_eq!(listed, closed);
        // A fresh scratch PR may have no or pending checks (exit 8); either
        // is a successful repository-less run.
        let checks = call(&["pr", "checks", &closed]);
        let checks_stderr = String::from_utf8_lossy(&checks.stderr);
        assert!(
            checks.status.success()
                || checks.status.code() == Some(8)
                || checks_stderr.contains("no checks reported"),
            "gh pr checks failed ({}): {checks_stderr}",
            checks.status
        );
        ok(&[
            "pr",
            "comment",
            &closed,
            "--body",
            "quorum gh contract comment",
        ]);
        ok(&[
            "pr",
            "review",
            &closed,
            "--comment",
            "--body",
            "quorum gh contract review",
        ]);
        ok(&["pr", "close", &closed]);

        let (merged_branch, merged) = create_pr("merge");
        ok(&["pr", "merge", &merged, "--squash"]);

        // Best effort: a merged branch may already be auto-deleted.
        for branch in [closed_branch, merged_branch] {
            call(&[
                "api",
                "-X",
                "DELETE",
                &format!("repos/{{owner}}/{{repo}}/git/refs/heads/{branch}"),
            ]);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SECRET: &str = "ghp_supersecretvalue123";

    fn fake_gh(dir: &std::path::Path, body: &str) -> PathBuf {
        let path = dir.join("gh.sh");
        std::fs::write(&path, format!("{body}\n")).unwrap();
        path
    }

    #[test]
    fn token_file_is_read_and_trimmed_at_call_time() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("token");
        std::fs::write(&path, "  first-token \n").unwrap();
        let source = LocalDefaultCredentialSource::new(Some(path.clone()));
        assert_eq!(
            source.token(GithubOperation::Api).unwrap().expose_secret(),
            "first-token"
        );

        // Rotation is observed on the next call; nothing is cached.
        std::fs::write(&path, "second-token\n").unwrap();
        assert_eq!(
            source.token(GithubOperation::Api).unwrap().expose_secret(),
            "second-token"
        );
    }

    #[test]
    fn missing_token_file_is_a_typed_error_not_a_fallback() {
        let dir = tempfile::tempdir().unwrap();
        // A gh that would succeed proves the file error does not fall back.
        let gh = fake_gh(dir.path(), &format!("echo {SECRET}"));
        let source =
            LocalDefaultCredentialSource::new(Some(PathBuf::from("/nonexistent/path/token")))
                .with_gh_script(gh, Duration::from_secs(5));
        assert!(matches!(
            source.token(GithubOperation::Api),
            Err(GithubCredentialError::TokenFileUnreadable { .. })
        ));
    }

    #[test]
    fn empty_token_file_is_a_typed_error() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("token");
        std::fs::write(&path, " \n\t\n").unwrap();
        let source = LocalDefaultCredentialSource::new(Some(path));
        assert!(matches!(
            source.token(GithubOperation::Api),
            Err(GithubCredentialError::TokenFileEmpty { .. })
        ));
    }

    #[test]
    fn no_token_file_returns_gh_auth_token_output() {
        let dir = tempfile::tempdir().unwrap();
        // Assert the exact argv and that no token is passed on the command line.
        let gh = fake_gh(
            dir.path(),
            &format!(
                "[ \"$#\" = 2 ] && [ \"$1\" = auth ] && [ \"$2\" = token ] \
                 && [ \"$GIT_TERMINAL_PROMPT\" = 0 ] || exit 9\necho '  {SECRET}  '"
            ),
        );
        let source =
            LocalDefaultCredentialSource::new(None).with_gh_script(gh, Duration::from_secs(5));
        assert_eq!(
            source.token(GithubOperation::Api).unwrap().expose_secret(),
            SECRET
        );
    }

    #[test]
    fn gh_lookup_failure_is_a_typed_error() {
        let dir = tempfile::tempdir().unwrap();
        let gh = fake_gh(dir.path(), "echo 'no oauth token found' >&2\nexit 1");
        let source =
            LocalDefaultCredentialSource::new(None).with_gh_script(gh, Duration::from_secs(5));
        match source.token(GithubOperation::Api) {
            Err(GithubCredentialError::LookupFailed { reason }) => {
                assert!(reason.contains("no oauth token found"), "{reason}")
            }
            other => panic!("expected LookupFailed, got {other:?}"),
        }
    }

    #[test]
    fn gh_lookup_empty_output_is_a_typed_error() {
        let dir = tempfile::tempdir().unwrap();
        let gh = fake_gh(dir.path(), "echo");
        let source =
            LocalDefaultCredentialSource::new(None).with_gh_script(gh, Duration::from_secs(5));
        assert!(matches!(
            source.token(GithubOperation::Api),
            Err(GithubCredentialError::LookupFailed { .. })
        ));
    }

    #[test]
    fn missing_gh_binary_is_a_typed_error() {
        let source = LocalDefaultCredentialSource::new(None)
            .with_gh_program(PathBuf::from("/nonexistent/bin/gh"), Duration::from_secs(5));
        assert!(matches!(
            source.token(GithubOperation::Api),
            Err(GithubCredentialError::LookupFailed { .. })
        ));
    }

    #[test]
    fn gh_lookup_is_bounded_and_times_out_with_a_typed_error() {
        let dir = tempfile::tempdir().unwrap();
        let gh = fake_gh(dir.path(), "exec sleep 30");
        let timeout = Duration::from_millis(300);
        let source = LocalDefaultCredentialSource::new(None).with_gh_script(gh, timeout);
        let started = Instant::now();
        assert_eq!(
            source.token(GithubOperation::Api),
            Err(GithubCredentialError::LookupTimedOut { timeout })
        );
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "lookup must be bounded, took {:?}",
            started.elapsed()
        );
    }

    #[test]
    fn token_formatting_is_redacted() {
        let token = GithubToken::new(SECRET.into());
        for rendered in [
            format!("{token}"),
            format!("{token:?}"),
            format!("{token:#?}"),
        ] {
            assert!(!rendered.contains(SECRET), "{rendered}");
        }
        assert_eq!(token.expose_secret(), SECRET);
    }

    #[test]
    fn credential_errors_never_render_the_token() {
        let dir = tempfile::tempdir().unwrap();
        // gh prints a token to stdout but fails: the error must not quote it.
        let gh = fake_gh(dir.path(), &format!("echo {SECRET}\nexit 1"));
        let source =
            LocalDefaultCredentialSource::new(None).with_gh_script(gh, Duration::from_secs(5));
        let error = source.token(GithubOperation::Api).unwrap_err();
        for rendered in [error.to_string(), format!("{error:?}")] {
            assert!(!rendered.contains(SECRET), "{rendered}");
        }
    }

    #[test]
    fn apply_helpers_set_gh_token_on_one_child() {
        let token = GithubToken::new(SECRET.into());
        let mut cmd = std::process::Command::new("gh");
        token.apply_to_command(&mut cmd);
        let env: Vec<_> = cmd.get_envs().collect();
        assert_eq!(
            env,
            vec![(
                std::ffi::OsStr::new("GH_TOKEN"),
                Some(std::ffi::OsStr::new(SECRET))
            )]
        );
        assert_eq!(cmd.get_args().count(), 0, "token must never enter argv");

        let mut tokio_cmd = tokio::process::Command::new("gh");
        token.apply_to_tokio_command(&mut tokio_cmd);
        let env: Vec<_> = tokio_cmd.as_std().get_envs().collect();
        assert_eq!(
            env,
            vec![(
                std::ffi::OsStr::new("GH_TOKEN"),
                Some(std::ffi::OsStr::new(SECRET))
            )]
        );
    }

    #[test]
    fn fake_source_counts_calls_and_can_fail() {
        let ok = FakeCredentialSource::token(SECRET);
        assert_eq!(
            ok.token(GithubOperation::Api).unwrap().expose_secret(),
            SECRET
        );
        assert_eq!(ok.calls(), 1);
        assert_eq!(ok.operations(), [GithubOperation::Api]);
        let failing = FakeCredentialSource::failing(GithubCredentialError::LookupTimedOut {
            timeout: Duration::from_secs(1),
        });
        assert!(failing.token(GithubOperation::Push).is_err());
        assert_eq!(failing.calls(), 1);
        assert_eq!(failing.operations(), [GithubOperation::Push]);
    }

    #[test]
    fn operation_wire_names_are_stable() {
        assert_eq!(GithubOperation::Read.wire_name(), "clone");
        assert_eq!(GithubOperation::Push.wire_name(), "push");
        assert_eq!(GithubOperation::Api.wire_name(), "pr");
    }
}

//! Runner boundary: closed AgentKind enum and normalized AgentEvent.
//!
//! The daemon lifecycle consumes `AgentEvent`, never provider-specific event
//! shapes. Raw JSONL lines are retained in stream.jsonl (with Grok's repeated
//! in-progress tool output compacted); only fields Quorum consumes are parsed
//! into normalized events. Unknown events are inert.
//!
//! `journal.session_id` is an opaque runner continuation ID: Claude receives a
//! Quorum-generated UUID before spawn; Codex persists the thread ID from
//! `thread.started`; Grok persists the session ID from terminal `end`. The
//! column name is retained for schema compatibility.

use super::agent::AgentProc;
use super::codex_agent::CodexProc;
use super::external_agent::ExternalProc;
use super::grok_agent::{GrokAdapterConfig, GrokProc};
use quorum_core::runner_state::{self, PendingTurn};
use std::collections::VecDeque;
use std::fs::File;
use std::io::Write;
use std::os::fd::{AsRawFd, FromRawFd};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use tokio::io::AsyncReadExt;
use tokio::process::Command;

const DIAGNOSTIC_CAPACITY: usize = 256;
const DIAGNOSTIC_LINE_BYTES: usize = 16 * 1024;
const EXIT_EVIDENCE_LINES: usize = 256;
const EXIT_EVIDENCE_LINE_BYTES: usize = 16 * 1024;
pub(super) const EXIT_EVIDENCE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(2);

/// Closed, provider-neutral classification for runner failures observed before
/// a managed agent has produced an authoritative task or review outcome.
///
/// This is evidence only. It does not authorize route selection, assignment
/// replacement, lifecycle mutation, or recovery accounting by itself.
pub use quorum_core::routing_attempts::FailureDisposition;

/// Classified runner-boundary failure plus a bounded, non-authoritative
/// diagnostic. Lifecycle callers may report this value but must independently
/// prove that no managed task/review outcome exists before acting on it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunnerFailure {
    disposition: FailureDisposition,
    detail: String,
    io_kind: std::io::ErrorKind,
}

impl RunnerFailure {
    const DETAIL_BYTES: usize = 512;

    fn new(disposition: FailureDisposition, detail: impl Into<String>) -> Self {
        let detail = detail.into();
        let detail = if detail.len() <= Self::DETAIL_BYTES {
            detail
        } else {
            let mut end = Self::DETAIL_BYTES;
            while !detail.is_char_boundary(end) {
                end -= 1;
            }
            format!("{}…", &detail[..end])
        };
        Self {
            disposition,
            detail,
            io_kind: std::io::ErrorKind::Other,
        }
    }

    fn with_io_kind(mut self, kind: std::io::ErrorKind) -> Self {
        self.io_kind = kind;
        self
    }

    /// Build a classified I/O failure at an adapter boundary while retaining
    /// the original I/O kind for callers that need transport-level detail.
    pub(crate) fn classified(
        disposition: FailureDisposition,
        detail: impl Into<String>,
        io_kind: std::io::ErrorKind,
    ) -> Self {
        Self::new(disposition, detail).with_io_kind(io_kind)
    }

    pub fn disposition(&self) -> FailureDisposition {
        self.disposition
    }

    pub fn detail(&self) -> &str {
        &self.detail
    }

    pub fn kind(&self) -> std::io::ErrorKind {
        self.io_kind
    }
}

impl std::fmt::Display for RunnerFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.disposition, self.detail)
    }
}

impl std::error::Error for RunnerFailure {}

impl From<RunnerFailure> for std::io::Error {
    fn from(error: RunnerFailure) -> Self {
        std::io::Error::new(error.io_kind, error)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct FailureObservation {
    pub disposition: Option<FailureDisposition>,
    pub detail: Option<String>,
    pub terminal_success: bool,
    pub unknown_failure: bool,
    /// Bounded stderr that has no recognized provider meaning is retained for
    /// an unsuccessful exit, but cannot by itself contradict a completed
    /// Codex planner turn. Codex can emit informational stderr while it is
    /// still producing valid JSONL.
    pub deferred_stderr: bool,
}

impl FailureObservation {
    pub fn inert() -> Self {
        Self {
            disposition: None,
            detail: None,
            terminal_success: false,
            unknown_failure: false,
            deferred_stderr: false,
        }
    }

    pub fn classified(disposition: FailureDisposition, detail: impl Into<String>) -> Self {
        Self {
            disposition: Some(disposition),
            detail: Some(detail.into()),
            terminal_success: false,
            unknown_failure: false,
            deferred_stderr: false,
        }
    }

    pub fn unknown_failure(detail: impl Into<String>) -> Self {
        Self {
            disposition: None,
            detail: Some(detail.into()),
            terminal_success: false,
            unknown_failure: true,
            deferred_stderr: false,
        }
    }

    pub fn deferred_stderr(detail: impl Into<String>) -> Self {
        Self {
            detail: Some(detail.into()),
            deferred_stderr: true,
            ..Self::inert()
        }
    }

    pub fn success() -> Self {
        Self {
            terminal_success: true,
            ..Self::inert()
        }
    }
}

#[derive(Clone, Default)]
pub(super) struct FailureTracker(Arc<Mutex<FailureTrackerState>>);

#[derive(Default)]
struct FailureTrackerState {
    kind: Option<AgentKind>,
    classified: Option<RunnerFailure>,
    conflicting: bool,
    terminal_success: bool,
    saw_protocol_line: bool,
    unknown_failure: Option<String>,
    deferred_stderr: Option<String>,
    incomplete_evidence: Option<String>,
}

impl FailureTracker {
    pub fn for_kind(kind: AgentKind) -> Self {
        Self(Arc::new(Mutex::new(FailureTrackerState {
            kind: Some(kind),
            ..FailureTrackerState::default()
        })))
    }

    pub fn observe_stdout(&self, raw: &str) {
        if raw.is_empty() {
            return;
        }
        let kind = self.0.lock().expect("failure tracker poisoned").kind;
        let observation = match kind {
            Some(AgentKind::Claude) => AgentProc::failure_observation(raw),
            Some(AgentKind::Codex) => CodexProc::failure_observation(raw),
            Some(AgentKind::Grok) => GrokProc::failure_observation(raw),
            Some(AgentKind::External) | None => return,
        };
        self.record(observation, true);
    }

    pub fn observe_stderr(&self, text: &str) {
        let kind = self.0.lock().expect("failure tracker poisoned").kind;
        let observation = match kind {
            Some(AgentKind::Claude) => AgentProc::stderr_failure_observation(text),
            Some(AgentKind::Codex) => CodexProc::stderr_failure_observation(text),
            Some(AgentKind::Grok) => GrokProc::stderr_failure_observation(text),
            Some(AgentKind::External) | None => return,
        };
        self.record(observation, false);
    }

    pub fn observe_protocol_read_error(&self, detail: impl Into<String>) {
        self.record(
            FailureObservation::classified(FailureDisposition::NonFailover, detail),
            false,
        );
    }

    /// Start a fresh managed turn on a persistent provider process. Failure
    /// evidence is authoritative only within one pre-outcome turn; retaining
    /// success or conflicting evidence across rework/re-review turns would
    /// suppress or corrupt the later turn's classification.
    pub fn begin_turn(&self) {
        let mut state = self.0.lock().expect("failure tracker poisoned");
        let kind = state.kind;
        *state = FailureTrackerState {
            kind,
            ..FailureTrackerState::default()
        };
    }

    /// Record a result the external adapter decided itself (a protocol
    /// violation or its exit check). Same precedence as provider evidence:
    /// the first disposition wins and a different one is conflicting.
    pub(super) fn record_decided_failure(&self, failure: RunnerFailure) {
        self.record(
            FailureObservation::classified(failure.disposition, failure.detail),
            false,
        );
    }

    /// The external adapter's exit check released a successful terminal event.
    pub(super) fn record_terminal_success(&self) {
        self.record(FailureObservation::success(), false);
    }

    pub fn note_incomplete_evidence(&self, detail: impl Into<String>) {
        let mut state = self.0.lock().expect("failure tracker poisoned");
        if state.incomplete_evidence.is_none() {
            state.incomplete_evidence = Some(detail.into());
        }
    }

    fn record(&self, observation: FailureObservation, protocol_line: bool) {
        let mut state = self.0.lock().expect("failure tracker poisoned");
        state.saw_protocol_line |= protocol_line;
        state.terminal_success |= observation.terminal_success;
        if observation.unknown_failure && state.unknown_failure.is_none() {
            state.unknown_failure = observation.detail.clone();
        }
        if observation.deferred_stderr && state.deferred_stderr.is_none() {
            state.deferred_stderr = observation.detail.clone();
        }
        let Some(disposition) = observation.disposition else {
            return;
        };
        let failure = RunnerFailure::new(
            disposition,
            observation
                .detail
                .unwrap_or_else(|| "provider failure".into()),
        );
        match &state.classified {
            None => state.classified = Some(failure),
            Some(existing) if existing.disposition == disposition => {}
            Some(_) => state.conflicting = true,
        }
    }

    pub fn classify_exit(&self, status: std::process::ExitStatus) -> Option<RunnerFailure> {
        let state = self.0.lock().expect("failure tracker poisoned");
        if let Some(failure) = observed_failure(&state) {
            return Some(failure);
        }
        if state.terminal_success {
            return None;
        }
        if status.success() || state.saw_protocol_line {
            return Some(RunnerFailure::new(
                FailureDisposition::RetryableSameRoute,
                "provider reached EOF before a terminal protocol event",
            ));
        }
        Some(RunnerFailure::new(
            FailureDisposition::NonFailover,
            format!("provider exited with {status} without other failure evidence"),
        ))
    }

    pub fn observed_failure(&self) -> Option<RunnerFailure> {
        let state = self.0.lock().expect("failure tracker poisoned");
        observed_failure(&state)
    }

    /// Planner-only view: unknown bounded Codex stderr is useful evidence if
    /// the process exits without a terminal result, but is not authoritative
    /// while valid JSONL is still arriving.
    pub fn observed_planner_live_failure(&self) -> Option<RunnerFailure> {
        let state = self.0.lock().expect("failure tracker poisoned");
        observed_failure_without_deferred_stderr(&state)
    }

    /// Planner-only terminal-success view. A clean Codex exit after
    /// `turn.completed` wins over informational/unclassified stderr, while
    /// all protocol, classified, conflicting, and read-boundary evidence
    /// remains fail-closed.
    pub fn observed_planner_terminal_failure(&self) -> Option<RunnerFailure> {
        let state = self.0.lock().expect("failure tracker poisoned");
        observed_strict_failure_without_deferred_stderr(&state)
    }

    /// Grok withholds terminal success until EOF and zero exit, so any earlier
    /// protocol/diagnostic failure remains authoritative even if a later
    /// syntactically valid `end` was observed. Other providers retain their
    /// established terminal-success precedence through `observed_failure`.
    pub fn observed_strict_failure(&self) -> Option<RunnerFailure> {
        let state = self.0.lock().expect("failure tracker poisoned");
        observed_strict_failure(&state)
    }
}

fn observed_failure(state: &FailureTrackerState) -> Option<RunnerFailure> {
    if state.terminal_success {
        return None;
    }
    observed_strict_failure(state)
}

fn observed_failure_without_deferred_stderr(state: &FailureTrackerState) -> Option<RunnerFailure> {
    if state.terminal_success {
        return None;
    }
    observed_strict_failure_without_deferred_stderr(state)
}

fn observed_strict_failure(state: &FailureTrackerState) -> Option<RunnerFailure> {
    if let Some(detail) = &state.incomplete_evidence {
        return Some(RunnerFailure::new(
            FailureDisposition::Unclassified,
            detail.clone(),
        ));
    }
    if state.conflicting {
        return Some(RunnerFailure::new(
            FailureDisposition::Unclassified,
            "provider emitted conflicting failure evidence",
        ));
    }
    if let Some(failure) = &state.classified {
        return Some(failure.clone());
    }
    if let Some(detail) = &state.unknown_failure {
        return Some(RunnerFailure::new(
            FailureDisposition::Unclassified,
            detail.clone(),
        ));
    }
    if let Some(detail) = &state.deferred_stderr {
        return Some(RunnerFailure::new(
            FailureDisposition::Unclassified,
            detail.clone(),
        ));
    }
    None
}

fn observed_strict_failure_without_deferred_stderr(
    state: &FailureTrackerState,
) -> Option<RunnerFailure> {
    if let Some(detail) = &state.incomplete_evidence {
        return Some(RunnerFailure::new(
            FailureDisposition::Unclassified,
            detail.clone(),
        ));
    }
    if state.conflicting {
        return Some(RunnerFailure::new(
            FailureDisposition::Unclassified,
            "provider emitted conflicting failure evidence",
        ));
    }
    if let Some(failure) = &state.classified {
        return Some(failure.clone());
    }
    if let Some(detail) = &state.unknown_failure {
        return Some(RunnerFailure::new(
            FailureDisposition::Unclassified,
            detail.clone(),
        ));
    }
    None
}

pub enum CapturedOutput {
    Stdout(String),
    StdoutTruncated {
        dropped: usize,
    },
    Stderr(String),
    StderrTruncated {
        dropped: usize,
    },
    StderrBytesTruncated {
        dropped: usize,
    },
    /// The external runner's stderr, as counts only: its text is never
    /// classified or stored.
    StderrWithheld {
        lines: usize,
        bytes: usize,
    },
}

impl CapturedOutput {
    pub fn session_line(&self) -> String {
        match self {
            Self::Stdout(line) => line.clone(),
            Self::StdoutTruncated { dropped } => serde_json::json!({
                "type":"provider.stdout_truncated",
                "dropped_lines":dropped
            })
            .to_string(),
            Self::Stderr(text) => {
                serde_json::json!({"type":"provider.stderr","text":text}).to_string()
            }
            Self::StderrTruncated { dropped } => serde_json::json!({
                "type":"provider.stderr_truncated",
                "dropped_lines":dropped
            })
            .to_string(),
            Self::StderrBytesTruncated { dropped } => serde_json::json!({
                "type":"provider.stderr_bytes_truncated",
                "dropped_bytes":dropped
            })
            .to_string(),
            Self::StderrWithheld { lines, bytes } => serde_json::json!({
                "type":"provider.stderr_withheld",
                "lines":lines,
                "bytes":bytes
            })
            .to_string(),
        }
    }
}

#[derive(Clone, Default)]
pub struct DiagnosticBuffer {
    state: Arc<Mutex<DiagnosticState>>,
    failures: FailureTracker,
}

#[derive(Default)]
struct DiagnosticState {
    lines: VecDeque<String>,
    dropped: usize,
    dropped_bytes: usize,
}

impl DiagnosticBuffer {
    pub(super) fn for_kind(kind: AgentKind) -> Self {
        Self {
            state: Arc::new(Mutex::new(DiagnosticState::default())),
            failures: FailureTracker::for_kind(kind),
        }
    }

    pub(super) fn failures(&self) -> FailureTracker {
        self.failures.clone()
    }

    pub fn push(&self, line: String) {
        self.failures.observe_stderr(&line);
        let mut state = self.state.lock().expect("diagnostic buffer poisoned");
        if state.lines.len() == DIAGNOSTIC_CAPACITY {
            state.lines.pop_front();
            state.dropped += 1;
        }
        state.lines.push_back(line);
    }

    pub fn drain(&self) -> Vec<CapturedOutput> {
        let mut state = self.state.lock().expect("diagnostic buffer poisoned");
        let mut output = Vec::with_capacity(
            state.lines.len()
                + usize::from(state.dropped > 0)
                + usize::from(state.dropped_bytes > 0),
        );
        if state.dropped > 0 {
            output.push(CapturedOutput::StderrTruncated {
                dropped: state.dropped,
            });
            state.dropped = 0;
        }
        if state.dropped_bytes > 0 {
            output.push(CapturedOutput::StderrBytesTruncated {
                dropped: state.dropped_bytes,
            });
            state.dropped_bytes = 0;
        }
        output.extend(state.lines.drain(..).map(CapturedOutput::Stderr));
        output
    }

    fn note_dropped_bytes(&self, count: usize) {
        let mut state = self.state.lock().expect("diagnostic buffer poisoned");
        state.dropped_bytes = state.dropped_bytes.saturating_add(count);
    }

    fn note_read_error(&self, error: &std::io::Error) {
        self.failures.note_incomplete_evidence(format!(
            "provider stderr evidence could not be read: {error}"
        ));
    }
}

pub async fn capture_diagnostics<R>(mut reader: R, diagnostics: DiagnosticBuffer)
where
    R: tokio::io::AsyncRead + Unpin,
{
    let mut chunk = [0u8; 4096];
    let mut line = Vec::new();
    let mut line_dropped = 0usize;
    loop {
        match reader.read(&mut chunk).await {
            Ok(0) => break,
            Err(error) => {
                diagnostics.note_read_error(&error);
                break;
            }
            Ok(read) => {
                for &byte in &chunk[..read] {
                    if byte == b'\n' {
                        if line.last() == Some(&b'\r') {
                            line.pop();
                        }
                        diagnostics.push(String::from_utf8_lossy(&line).into_owned());
                        if line_dropped > 0 {
                            diagnostics.note_dropped_bytes(line_dropped);
                            line_dropped = 0;
                        }
                        line.clear();
                    } else if line.len() < DIAGNOSTIC_LINE_BYTES {
                        line.push(byte);
                    } else {
                        line_dropped = line_dropped.saturating_add(1);
                    }
                }
            }
        }
    }
    if !line.is_empty() {
        diagnostics.push(String::from_utf8_lossy(&line).into_owned());
    }
    if line_dropped > 0 {
        diagnostics.note_dropped_bytes(line_dropped);
    }
}
/// Closed runner enum — supporting another runner requires an explicit code
/// change, not configuration.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AgentKind {
    Claude,
    Codex,
    Grok,
    /// Operator-declared external CLI runner. Selected only from a routed
    /// profile's `runner = "external"`; [`AgentKind::for_model`] never
    /// returns it.
    External,
}

/// Unbound gate half returned by [`gated_command`]. Adapters bind it to the
/// process-group id of the wrapper they just spawned; only the resulting
/// [`LaunchGate`] can release that exact process.
#[allow(dead_code)] // consumed when fallback launch orchestration is wired
pub(crate) struct GateHandle {
    writer: File,
    kind: AgentKind,
}

#[allow(dead_code)] // consumed when fallback launch orchestration is wired
impl GateHandle {
    fn new(kind: AgentKind) -> std::io::Result<(Self, File)> {
        let mut fds = [-1; 2];
        if unsafe { libc::pipe(fds.as_mut_ptr()) } != 0 {
            return Err(std::io::Error::last_os_error());
        }
        // Both descriptors become owned immediately, so every error after
        // this point closes them through `File` drop rather than leaking an
        // inherited writer that would keep the wrapper alive.
        let read = unsafe { File::from_raw_fd(fds[0]) };
        let writer = unsafe { File::from_raw_fd(fds[1]) };
        for fd in [read.as_raw_fd(), writer.as_raw_fd()] {
            let flags = unsafe { libc::fcntl(fd, libc::F_GETFD) };
            if flags == -1
                || unsafe { libc::fcntl(fd, libc::F_SETFD, flags | libc::FD_CLOEXEC) } == -1
            {
                return Err(std::io::Error::last_os_error());
            }
        }
        Ok((Self { writer, kind }, read))
    }

    /// Bind the release authority to a spawned wrapper's process-group id.
    /// The pgid is captured from `child.id()` before any reap, matches
    /// [`RunnerProc::process_group_id`] for the same wrapper, and remains
    /// stable across leader exit — so [`LaunchGate::release`] can compare it
    /// to the caller-supplied process without relying on `pid()` staying live.
    pub(crate) fn bind(self, bound_pgid: i32) -> LaunchGate {
        LaunchGate {
            writer: self.writer,
            kind: self.kind,
            bound_pgid,
            deferred_claude_turn: None,
        }
    }
}

/// One-shot authority to replace a waiting launch wrapper with its provider.
///
/// The read side is inherited by the wrapper alone. Dropping this handle
/// closes the write side, which makes an unreleased wrapper exit without
/// executing the provider. Claude's initial turn is retained here because a
/// waiting wrapper cannot consume its stdin without risking a pipe-capacity
/// deadlock before the daemon has committed its launch boundary.
#[allow(dead_code)] // consumed when fallback launch orchestration is wired
pub struct LaunchGate {
    writer: File,
    kind: AgentKind,
    bound_pgid: i32,
    deferred_claude_turn: Option<String>,
}

#[allow(dead_code)] // consumed when fallback launch orchestration is wired
impl LaunchGate {
    pub(crate) fn defer_claude_turn(mut self, turn: String) -> Self {
        self.deferred_claude_turn = Some(turn);
        self
    }

    /// Release exactly the process this gate was bound to. A wrong provider
    /// kind or a mismatched process-group id is rejected before the release
    /// token is ever written: the mistaken process is killed and reaped, and
    /// dropping the writer at end of scope also EOFs the wrapper this gate
    /// really owned so it exits without executing its provider. The daemon
    /// therefore never keeps a released process it does not actually track.
    pub async fn release(self, proc: RunnerProc) -> Result<RunnerProc, RunnerFailure> {
        let LaunchGate {
            mut writer,
            kind,
            bound_pgid,
            deferred_claude_turn,
        } = self;
        if proc.kind() != kind {
            drop(writer);
            let _ = proc.kill_and_reap().await;
            return Err(RunnerFailure::classified(
                FailureDisposition::NonFailover,
                "launch gate does not belong to this provider process",
                std::io::ErrorKind::InvalidInput,
            ));
        }
        if proc.process_group_id() != bound_pgid {
            drop(writer);
            let _ = proc.kill_and_reap().await;
            return Err(RunnerFailure::classified(
                FailureDisposition::NonFailover,
                "launch gate does not belong to this process group",
                std::io::ErrorKind::InvalidInput,
            ));
        }
        if let Err(error) = writer.write_all(b"release\n") {
            drop(writer);
            let _ = proc.kill_and_reap().await;
            return Err(RunnerFailure::classified(
                FailureDisposition::NonFailover,
                format!("could not release {kind} launch gate: {error}"),
                error.kind(),
            ));
        }
        drop(writer);

        match (deferred_claude_turn, proc) {
            (Some(turn), RunnerProc::Claude(proc)) => proc
                .feed_initial_turn(&turn)
                .await
                .map(RunnerProc::Claude)
                .map_err(|error| classify_launch_error(AgentKind::Claude, error)),
            (None, proc) => Ok(proc),
            (Some(_), proc) => {
                let _ = proc.kill_and_reap().await;
                Err(RunnerFailure::classified(
                    FailureDisposition::NonFailover,
                    "Claude launch gate lost its Claude process",
                    std::io::ErrorKind::InvalidInput,
                ))
            }
        }
    }
}

const GATE_READ_FD: libc::c_int = 3;
const GATE_WRAPPER: &str = concat!(
    "IFS= read -r quorum_launch_gate <&3 || exit 0\n",
    "[ \"$quorum_launch_gate\" = release ] || exit 0\n",
    "exec 3<&-\n",
    "exec \"$@\""
);

/// Environment names no managed agent process may inherit, whatever its
/// provider, role, or MCP wiring. Agents signal Quorum only through the run's
/// agent MCP and never publish to GitHub themselves (pushes, formal reviews
/// and merges are daemon-owned), so GitHub credentials and Quorum home/DB
/// location are pure ambient authority here. The orchestrator MCP token is
/// not a Quorum input at all, but an operator who exported it must not
/// thereby hand a managed agent coordinator authority. `QUORUM_HOME` is the
/// only Quorum DB location input (`paths::home_dir`); the per-repo DB path is
/// derived beneath it.
pub(crate) const MANAGED_RUN_REMOVED_ENV: &[&str] = &[
    crate::orchestrator_mcp::TOKEN_ENV,
    "GH_TOKEN",
    "GITHUB_TOKEN",
    "GH_ENTERPRISE_TOKEN",
    "GITHUB_ENTERPRISE_TOKEN",
    "QUORUM_HOME",
];

/// The one managed-run environment policy shared by every provider spawn
/// path. It owns a freshly created, empty, run-private `GH_CONFIG_DIR`, so an
/// ambient `gh` login or config is unusable from the agent's shell, and a
/// run-private `GIT_CONFIG_GLOBAL` file seeded from the daemon's effective
/// global git config, so `git config --global` writes from the agent never
/// reach the host file. Both are removed when this value drops; provider
/// process wrappers hold it for the child's lifetime.
///
/// It also gives the child a run-private, owner-only scratch directory as
/// `TMPDIR`, `TMP` and `TEMP`. Turn-oriented providers (Codex, Grok,
/// external) respawn a process per turn within one run, each with its own
/// `ManagedRunEnv`, so the scratch directory belongs to the run, not the
/// process: every `ManagedRunEnv` applied to a command carrying the same run
/// capability (`QUORUM_RUN_ID`) shares one directory, removed when the last
/// of them drops. A command without a capability gets its own directory.
///
/// All three directories are created inside the daemon's registered
/// run-scratch parent (`run_scratch::run_parent`), or the system temp dir
/// outside `quorum serve`.
#[derive(Debug)]
pub(crate) struct ManagedRunEnv {
    gh_config: tempfile::TempDir,
    git_config: tempfile::TempDir,
    /// A fresh directory until `apply` binds it to the run's shared one.
    scratch: std::sync::Mutex<Arc<tempfile::TempDir>>,
}

/// File name of the run-private global git config inside its tempdir.
const RUN_GIT_CONFIG_FILE: &str = "config";

/// Environment names a managed child's temp-file APIs read for their scratch
/// directory (`TMPDIR` on Unix; `TMP`/`TEMP` for tools that check those).
const RUN_SCRATCH_ENV: &[&str] = &["TMPDIR", "TMP", "TEMP"];

/// Scratch directories of live runs, keyed by run capability. Entries are
/// weak: a directory lives exactly as long as some `ManagedRunEnv` of its run.
/// Dead entries are pruned on every bind, so the map is bounded by live runs.
static RUN_SCRATCH: std::sync::LazyLock<
    std::sync::Mutex<
        std::collections::HashMap<std::ffi::OsString, std::sync::Weak<tempfile::TempDir>>,
    >,
> = std::sync::LazyLock::new(Default::default);

/// Create an owner-only (0700 at creation) directory inside `parent`, or the
/// system temp dir when no run-scratch parent is registered.
fn owner_only_tempdir(parent: Option<&Path>, prefix: &str) -> std::io::Result<tempfile::TempDir> {
    use std::os::unix::fs::PermissionsExt;
    let mut builder = tempfile::Builder::new();
    builder
        .prefix(prefix)
        .permissions(std::fs::Permissions::from_mode(0o700));
    match parent {
        Some(parent) => builder.tempdir_in(parent),
        None => builder.tempdir(),
    }
}

impl ManagedRunEnv {
    pub(crate) fn create() -> std::io::Result<Self> {
        Self::create_seeded_from(|name| std::env::var_os(name))
    }

    /// `env` is the daemon environment the host global git config is
    /// resolved from; tests pass a fixed map instead of mutating process env.
    fn create_seeded_from(
        env: impl Fn(&str) -> Option<std::ffi::OsString>,
    ) -> std::io::Result<Self> {
        Self::create_in(super::run_scratch::run_parent(), env)
    }

    fn create_in(
        parent: Option<&Path>,
        env: impl Fn(&str) -> Option<std::ffi::OsString>,
    ) -> std::io::Result<Self> {
        use std::os::unix::fs::OpenOptionsExt;
        // Read the seed first: an unreadable host config fails the spawn
        // before anything run-private exists.
        let seed = host_global_git_config(&env)?;
        // Owner-only at creation: no other local user may read or seed them.
        let gh_config = owner_only_tempdir(parent, "quorum-run-gh-config-")?;
        let git_config = owner_only_tempdir(parent, "quorum-run-git-config-")?;
        let scratch = owner_only_tempdir(parent, "quorum-run-tmp-")?;
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(git_config.path().join(RUN_GIT_CONFIG_FILE))?;
        file.write_all(&seed)?;
        file.sync_all()?;
        Ok(Self {
            gh_config,
            git_config,
            scratch: std::sync::Mutex::new(Arc::new(scratch)),
        })
    }

    #[cfg(test)]
    pub(crate) fn gh_config_dir(&self) -> &Path {
        self.gh_config.path()
    }

    fn git_config_file(&self) -> PathBuf {
        self.git_config.path().join(RUN_GIT_CONFIG_FILE)
    }

    /// Bind this value's scratch directory to the run `command` belongs to
    /// and return its path. The first `ManagedRunEnv` of a run registers its
    /// own directory; later ones adopt it while it is still alive, and their
    /// unused fresh directory is removed.
    fn bind_scratch(&self, command: &Command) -> PathBuf {
        let mut scratch = self
            .scratch
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let run = command
            .as_std()
            .get_envs()
            .find(|(name, _)| *name == RUN_CAPABILITY_ENV)
            .and_then(|(_, value)| value)
            .filter(|value| !value.is_empty());
        if let Some(run) = run {
            let mut runs = RUN_SCRATCH
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            runs.retain(|_, dir| dir.strong_count() > 0);
            match runs.get(run).and_then(std::sync::Weak::upgrade) {
                Some(shared) => *scratch = shared,
                None => {
                    runs.insert(run.to_os_string(), Arc::downgrade(&scratch));
                }
            }
        }
        scratch.path().to_path_buf()
    }

    /// Apply the policy. Call this after the spec's environment and every
    /// provider-specific environment edit so nothing re-adds a removed value
    /// or overrides the private `GH_CONFIG_DIR` / `GIT_CONFIG_GLOBAL` or the
    /// run scratch `TMPDIR` / `TMP` / `TEMP`. The run bearer and endpoint
    /// variables the agent MCP needs are left untouched.
    pub(crate) fn apply(&self, command: &mut Command) {
        for name in MANAGED_RUN_REMOVED_ENV {
            command.env_remove(name);
        }
        command.env("GH_CONFIG_DIR", self.gh_config.path());
        // Wins over any provider `HOME`/`XDG_CONFIG_HOME` remap (Grok): git
        // reads and writes only this file as its global config when set.
        command.env("GIT_CONFIG_GLOBAL", self.git_config_file());
        let scratch = self.bind_scratch(command);
        for name in RUN_SCRATCH_ENV {
            command.env(name, &scratch);
        }
    }
}

/// The daemon's effective global git config, as git itself resolves it:
/// `GIT_CONFIG_GLOBAL` alone when set; otherwise `$XDG_CONFIG_HOME/git/config`
/// (or `$HOME/.config/git/config`) followed by `$HOME/.gitconfig`, both read
/// when both exist (git loads both, the latter winning). Missing files
/// contribute nothing; any other read failure is returned rather than
/// letting the run fall back to the host file. Location-dependent include
/// directives are rewritten so the copy resolves them as the original did.
fn host_global_git_config(
    env: &impl Fn(&str) -> Option<std::ffi::OsString>,
) -> std::io::Result<Vec<u8>> {
    let non_empty = |name: &str| env(name).filter(|value| !value.is_empty());
    let home = non_empty("HOME").map(PathBuf::from);
    let sources: Vec<PathBuf> = match env("GIT_CONFIG_GLOBAL") {
        Some(path) => vec![PathBuf::from(path)],
        None => non_empty("XDG_CONFIG_HOME")
            .map(PathBuf::from)
            .or_else(|| home.as_ref().map(|home| home.join(".config")))
            .map(|config| config.join("git").join("config"))
            .into_iter()
            .chain(home.as_ref().map(|home| home.join(".gitconfig")))
            .collect(),
    };
    let mut seed = Vec::new();
    for source in sources {
        let context = |error: std::io::Error| {
            std::io::Error::new(
                error.kind(),
                format!(
                    "cannot seed run-private git config from {}: {error}",
                    source.display()
                ),
            )
        };
        let bytes = match std::fs::read(&source) {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => return Err(context(error)),
        };
        // Relative include paths resolve against the directory of the path
        // git opened; `gitdir:./` patterns against its realpath directory.
        let absolute = std::path::absolute(&source).map_err(context)?;
        let real = std::fs::canonicalize(&source).map_err(context)?;
        let dirs = IncludeDirs {
            file_dir: absolute.parent().unwrap_or(Path::new("/")),
            real_dir: real.parent().unwrap_or(Path::new("/")),
            home: home.as_deref(),
        };
        let rewritten = rewrite_git_config_includes(&bytes, &dirs)
            .map_err(|why| context(std::io::Error::new(std::io::ErrorKind::InvalidData, why)))?;
        seed.extend_from_slice(&rewritten);
        if !seed.is_empty() && !seed.ends_with(b"\n") {
            seed.push(b'\n');
        }
    }
    Ok(seed)
}

struct IncludeDirs<'a> {
    file_dir: &'a Path,
    real_dir: &'a Path,
    home: Option<&'a Path>,
}

/// Rewrite the location-dependent parts of one git config file so a copy
/// elsewhere (and under a remapped `HOME`) resolves them exactly as the
/// original: relative and `~/` `include.path` / `includeIf.*.path` values,
/// and `./` / `~/` `includeIf "gitdir[/i]:…"` patterns. Every other byte is
/// copied verbatim. The tokenizer follows git's `config.c` parser; input git
/// would itself reject is an error.
fn rewrite_git_config_includes(src: &[u8], dirs: &IncludeDirs<'_>) -> Result<Vec<u8>, String> {
    let mut out = Vec::with_capacity(src.len());
    let mut copied = 0;
    let mut i = if src.starts_with(b"\xEF\xBB\xBF") {
        3
    } else {
        0
    };
    let mut include_section = false;
    while i < src.len() {
        let c = src[i];
        if c.is_ascii_whitespace() {
            i += 1;
        } else if c == b'#' || c == b';' {
            while i < src.len() && src[i] != b'\n' {
                i += 1;
            }
        } else if c == b'[' {
            let start = i;
            let (name, subsection) = parse_git_section_header(src, &mut i)?;
            include_section = name == b"include" || name == b"includeif";
            if name != b"includeif" {
                continue;
            }
            let Some(condition) = subsection.and_then(|sub| rewrite_gitdir_condition(&sub, dirs))
            else {
                continue;
            };
            out.extend_from_slice(&src[copied..start]);
            out.extend_from_slice(b"[includeIf \"");
            for &byte in &condition {
                if byte == b'\n' {
                    return Err("includeIf condition contains a newline".into());
                }
                if byte == b'"' || byte == b'\\' {
                    out.push(b'\\');
                }
                out.push(byte);
            }
            out.extend_from_slice(b"\"]");
            copied = i;
        } else if c.is_ascii_alphabetic() {
            let name_start = i;
            while i < src.len() && (src[i].is_ascii_alphanumeric() || src[i] == b'-') {
                i += 1;
            }
            let name = &src[name_start..i];
            while i < src.len() && (src[i] == b' ' || src[i] == b'\t') {
                i += 1;
            }
            if src[i..].starts_with(b"\r\n") || i == src.len() || src[i] == b'\n' {
                continue; // valueless boolean key
            }
            if src[i] != b'=' {
                return Err(format!("bad config line at byte {i}"));
            }
            i += 1;
            let value_start = i;
            let value = parse_git_config_value(src, &mut i)?;
            if !include_section || !name.eq_ignore_ascii_case(b"path") {
                continue;
            }
            let Some(path) = absolute_include_path(&value, dirs) else {
                continue;
            };
            out.extend_from_slice(&src[copied..value_start]);
            out.extend_from_slice(b" \"");
            for &byte in &path {
                match byte {
                    b'"' | b'\\' => out.extend_from_slice(&[b'\\', byte]),
                    b'\n' => out.extend_from_slice(b"\\n"),
                    b'\t' => out.extend_from_slice(b"\\t"),
                    _ => out.push(byte),
                }
            }
            out.push(b'"');
            copied = i;
        } else {
            return Err(format!("bad config line at byte {i}"));
        }
    }
    out.extend_from_slice(&src[copied..]);
    Ok(out)
}

/// Parse `[name]`, `[name.sub]` or `[name "sub"]` starting at `src[*i] ==
/// '['`; returns the lowercased name and the extended subsection, if any.
fn parse_git_section_header(
    src: &[u8],
    i: &mut usize,
) -> Result<(Vec<u8>, Option<Vec<u8>>), String> {
    let bad = |at: usize| format!("bad config section header at byte {at}");
    let start = *i;
    *i += 1;
    let mut name = Vec::new();
    loop {
        let &c = src.get(*i).ok_or_else(|| bad(start))?;
        *i += 1;
        if c == b']' {
            return Ok((name, None));
        }
        if c.is_ascii_whitespace() {
            break;
        }
        if !c.is_ascii_alphanumeric() && c != b'-' && c != b'.' {
            return Err(bad(start));
        }
        name.push(c.to_ascii_lowercase());
    }
    while src
        .get(*i)
        .is_some_and(|&c| c.is_ascii_whitespace() && c != b'\n')
    {
        *i += 1;
    }
    if src.get(*i) != Some(&b'"') {
        return Err(bad(start));
    }
    *i += 1;
    let mut subsection = Vec::new();
    loop {
        let mut c = *src.get(*i).ok_or_else(|| bad(start))?;
        *i += 1;
        if c == b'"' {
            break;
        }
        if c == b'\\' {
            c = *src.get(*i).ok_or_else(|| bad(start))?;
            *i += 1;
        }
        if c == b'\n' {
            return Err(bad(start));
        }
        subsection.push(c);
    }
    if src.get(*i) != Some(&b']') {
        return Err(bad(start));
    }
    *i += 1;
    Ok((name, Some(subsection)))
}

/// Decode a config value starting just after `=`, leaving `*i` at its
/// terminating newline (or end of input) so the newline is copied verbatim.
fn parse_git_config_value(src: &[u8], i: &mut usize) -> Result<Vec<u8>, String> {
    let start = *i;
    let (mut quote, mut comment, mut space) = (false, false, 0usize);
    let mut value = Vec::new();
    while *i < src.len() {
        let mut c = src[*i];
        if c == b'\n' || src[*i..].starts_with(b"\r\n") {
            break;
        }
        *i += 1;
        if comment {
            continue;
        }
        if c.is_ascii_whitespace() && !quote {
            if !value.is_empty() {
                space += 1;
            }
            continue;
        }
        if !quote && (c == b';' || c == b'#') {
            comment = true;
            continue;
        }
        value.extend(std::iter::repeat_n(b' ', std::mem::take(&mut space)));
        if c == b'\\' {
            c = *src.get(*i).ok_or("config value ends in a backslash")?;
            *i += 1;
            c = match c {
                b'\n' => continue,
                b'\r' if src.get(*i) == Some(&b'\n') => {
                    *i += 1;
                    continue;
                }
                b't' => b'\t',
                b'b' => 0x08,
                b'n' => b'\n',
                b'\\' | b'"' => c,
                _ => return Err(format!("bad escape in config value at byte {start}")),
            };
            value.push(c);
        } else if c == b'"' {
            quote = !quote;
        } else {
            value.push(c);
        }
    }
    if quote {
        return Err(format!(
            "unterminated quote in config value at byte {start}"
        ));
    }
    Ok(value)
}

/// The absolute form of a relative or `~`-based include path, or `None` when
/// the value already resolves the same from anywhere.
fn absolute_include_path(value: &[u8], dirs: &IncludeDirs<'_>) -> Option<Vec<u8>> {
    use std::os::unix::ffi::{OsStrExt, OsStringExt};
    let rest = match value {
        [] | [b'/', ..] => return None,
        [b'~'] => b"" as &[u8],
        [b'~', b'/', rest @ ..] => rest,
        // `~user/` and `%(prefix)/` do not depend on the file or `HOME`.
        [b'~', ..] => return None,
        _ if value.starts_with(b"%(prefix)/") => return None,
        relative => {
            let path = dirs.file_dir.join(std::ffi::OsStr::from_bytes(relative));
            return Some(path.into_os_string().into_vec());
        }
    };
    let home = dirs.home?;
    Some(
        home.join(std::ffi::OsStr::from_bytes(rest))
            .into_os_string()
            .into_vec(),
    )
}

/// `gitdir:` / `gitdir/i:` conditions whose `./` or `~/` pattern prefix
/// depends on the config file's location or `HOME`, made absolute.
fn rewrite_gitdir_condition(condition: &[u8], dirs: &IncludeDirs<'_>) -> Option<Vec<u8>> {
    use std::os::unix::ffi::OsStrExt;
    let prefix_len = [b"gitdir:" as &[u8], b"gitdir/i:"]
        .into_iter()
        .find(|prefix| condition.starts_with(prefix))?
        .len();
    let (prefix, pattern) = condition.split_at(prefix_len);
    let base = match pattern {
        [b'.', b'/', ..] => dirs.real_dir,
        [b'~', b'/', ..] => dirs.home?,
        _ => return None,
    };
    let mut rewritten = prefix.to_vec();
    rewritten.extend_from_slice(base.as_os_str().as_bytes());
    // Keep the pattern's own leading `/` after the base directory.
    rewritten.extend_from_slice(&pattern[1..]);
    Some(rewritten)
}

/// Start a process-group leader that waits on a close-on-exec pipe before it
/// replaces itself with `program`. Provider adapters append their normal argv,
/// environment, cwd, and stdio configuration to the returned command.
pub(crate) fn gated_command(
    kind: AgentKind,
    program: &str,
) -> std::io::Result<(Command, GateHandle)> {
    let (gate, read) = GateHandle::new(kind)?;
    let mut command = Command::new("/bin/sh");
    command
        .arg("-c")
        .arg(GATE_WRAPPER)
        .arg("quorum-launch-gate")
        .arg(program);
    unsafe {
        command.pre_exec(move || {
            let read_fd = read.as_raw_fd();
            if read_fd == GATE_READ_FD {
                let flags = libc::fcntl(GATE_READ_FD, libc::F_GETFD);
                if flags == -1
                    || libc::fcntl(GATE_READ_FD, libc::F_SETFD, flags & !libc::FD_CLOEXEC) == -1
                {
                    return Err(std::io::Error::last_os_error());
                }
            } else if libc::dup2(read_fd, GATE_READ_FD) == -1 {
                return Err(std::io::Error::last_os_error());
            }
            Ok(())
        });
    }
    Ok((command, gate))
}

/// Process lifetime declared by a runner adapter. Lifecycle orchestration uses
/// this capability instead of branching on a provider name.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TurnMode {
    /// One persistent child accepts later turns over its input stream.
    PersistentChild,
    /// Each turn is a new process and later turns resume opaque provider state.
    RespawnPerTurn,
}

/// Provider-neutral inputs for starting one runner turn.
///
/// Provider adapters translate this request into their private command specs.
/// `runner` comes from the profile the caller routed, never from the model
/// string. For a built-in runner the entry points still require
/// [`AgentKind::for_model`] to agree, so a run cannot spawn one runner and
/// persist another; an external runner's model is passed through verbatim and
/// `for_model` is never consulted. Cross-provider fallback is installed
/// by the lifecycle orchestrator as a fresh request; adapters never migrate a
/// provider continuation themselves.
pub struct LaunchRequest<'a> {
    /// Runner named by the routed profile.
    pub runner: AgentKind,
    pub model: &'a str,
    pub effort: &'a str,
    pub worktree: &'a Path,
    /// Raw prompt text. The Claude adapter wraps it as a stream-json user turn;
    /// turn-oriented adapters pass it through their command boundary.
    pub prompt: &'a str,
    pub environment: &'a [(String, String)],
    pub mode: LaunchMode,
    /// Opaque provider identity. Claude uses it as its pre-spawn session UUID;
    /// Codex uses it to resume the exact provider-issued thread; Grok uses it
    /// with the official CLI's exact-session `--resume` command.
    pub continuation_id: Option<&'a str>,
    /// Present on every daemon-managed worker or reviewer launch. A `Normal`
    /// launch carrying a run capability without it is refused, so no managed
    /// run can bypass the agent MCP wiring check.
    pub managed: Option<ManagedLaunch<'a>>,
    /// The local launcher's run spec for this run's workspace.
    /// [`RunWorkspace::LINKED_WORKTREE`] is today's launch.
    pub workspace: RunWorkspace<'a>,
}

impl LaunchRequest<'_> {
    /// The launch environment followed by the workspace's environment
    /// ([`RunWorkspace::environment`]), which therefore wins. Adapters pass
    /// this, never `environment` alone, to their provider command.
    pub fn run_environment(&self) -> std::io::Result<Vec<(String, String)>> {
        let mut environment = self.environment.to_vec();
        environment.extend(self.workspace.environment(self.worktree)?);
        Ok(environment)
    }
}

/// How the launcher mounts a run's workspace (sandboxed-workspace technical
/// spec, "Workspace lifecycle" §3). The local launcher passes the mode across
/// the seam and does not enforce it; an isolated launcher does.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MountMode {
    ReadWrite,
    ReadOnly,
}

/// Clone mode's repository identity and discovery boundary for one run
/// (spec, "No discovery outside the workspace" and §3's repository identity).
#[derive(Debug, Clone, Copy)]
pub struct CloneRunIdentity<'a> {
    /// The configured `owner/name`, given as `QUORUM_REPO` and `GH_REPO`:
    /// a clone-mode workspace has no remote to derive it from. Neither is a
    /// credential.
    pub repo: &'a str,
    /// The daemon's empty directory: a read-only run's `GIT_DIR` is its
    /// `.none`, a path that never exists.
    pub empty: &'a quorum_core::git::EmptyDir,
}

/// The local launcher's run spec: the workspace's mount mode, the inputs
/// directory of a read-only run, the export declaration of a writing run, and,
/// for a clone-mode run, its repository identity. The constructors keep the
/// combinations consistent: only a writing clone-mode run declares an export,
/// so a read-only run never reaches the export command.
#[derive(Debug, Clone, Copy)]
pub struct RunWorkspace<'a> {
    mount: MountMode,
    inputs_dir: Option<&'a Path>,
    #[cfg(unix)]
    export: Option<&'a crate::serve::export::RunExport>,
    clone: Option<CloneRunIdentity<'a>>,
}

impl<'a> RunWorkspace<'a> {
    /// A linked-worktree run, today's launch for every role: writable, no
    /// inputs directory, no export, and no added environment.
    pub const LINKED_WORKTREE: RunWorkspace<'static> = RunWorkspace {
        mount: MountMode::ReadWrite,
        inputs_dir: None,
        #[cfg(unix)]
        export: None,
        clone: None,
    };

    /// A writing role's clone-mode run, exported by `export` after its
    /// process tree ends.
    #[cfg(unix)]
    pub fn clone_writer(
        identity: CloneRunIdentity<'a>,
        export: &'a crate::serve::export::RunExport,
    ) -> Self {
        Self {
            mount: MountMode::ReadWrite,
            inputs_dir: None,
            export: Some(export),
            clone: Some(identity),
        }
    }

    /// A read-only role's clone-mode run over an exported tree, with the
    /// daemon-written materials in `inputs_dir`. It has no export declaration.
    pub fn clone_read_only(identity: CloneRunIdentity<'a>, inputs_dir: Option<&'a Path>) -> Self {
        Self {
            mount: MountMode::ReadOnly,
            inputs_dir,
            #[cfg(unix)]
            export: None,
            clone: Some(identity),
        }
    }

    #[allow(dead_code)] // read by the isolated launcher's mounts
    pub fn mount(&self) -> MountMode {
        self.mount
    }

    #[allow(dead_code)] // read by the isolated launcher's mounts
    pub fn inputs_dir(&self) -> Option<&'a Path> {
        self.inputs_dir
    }

    #[cfg(unix)]
    pub fn export(&self) -> Option<&'a crate::serve::export::RunExport> {
        self.export
    }

    /// Variables a run in `workspace` receives on top of its launch
    /// environment. None for a linked-worktree run. A clone-mode run gets
    /// `GIT_CEILING_DIRECTORIES=<workspace parent>`, so git and the CLI's
    /// own fallbacks (`paths::resolve_repo`, `paths::git_toplevel`) never
    /// discover a repository enclosing `worktree_base`, plus `QUORUM_REPO`
    /// and `GH_REPO`. A read-only run also gets `GIT_DIR=<state
    /// dir>/empty/.none`, so no repository is found even in its workspace.
    pub fn environment(&self, workspace: &Path) -> std::io::Result<Vec<(String, String)>> {
        let Some(identity) = self.clone else {
            return Ok(Vec::new());
        };
        let invalid =
            |detail: String| std::io::Error::new(std::io::ErrorKind::InvalidInput, detail);
        if identity.repo.is_empty() {
            return Err(invalid(
                "clone-mode run has no configured repository".into(),
            ));
        }
        let parent = workspace
            .parent()
            .filter(|_| workspace.is_absolute())
            .and_then(Path::to_str)
            .filter(|parent| !parent.is_empty())
            .ok_or_else(|| {
                invalid(format!(
                    "clone-mode workspace {} needs an absolute UTF-8 parent directory",
                    workspace.display()
                ))
            })?;
        let mut environment = vec![
            ("GIT_CEILING_DIRECTORIES".to_string(), parent.to_string()),
            ("QUORUM_REPO".to_string(), identity.repo.to_string()),
            ("GH_REPO".to_string(), identity.repo.to_string()),
        ];
        if self.mount == MountMode::ReadOnly {
            let git_dir = identity.empty.git_dir();
            let git_dir = git_dir.to_str().ok_or_else(|| {
                invalid(format!(
                    "empty directory {} is not UTF-8",
                    identity.empty.path().display()
                ))
            })?;
            environment.push(("GIT_DIR".to_string(), git_dir.to_string()));
        }
        Ok(environment)
    }
}

/// The managed role a capability-bearing launch is for, and where its launch
/// failure is durably recorded.
#[derive(Debug, Clone, Copy)]
pub struct ManagedLaunch<'a> {
    pub role: AgentMcpRole,
    pub db_path: &'a Path,
}

pub use crate::agent_mcp::AgentMcpRole;

/// Environment name of the managed run capability, which is also the agent
/// MCP bearer.
const RUN_CAPABILITY_ENV: &str = "QUORUM_RUN_ID";

/// The effective (last, as `Command::env` applies them) non-empty value of
/// `name` in a launch environment.
fn launch_env<'a>(environment: &'a [(String, String)], name: &str) -> Option<&'a str> {
    environment
        .iter()
        .rev()
        .find(|(key, _)| key == name)
        .map(|(_, value)| value.as_str())
        .filter(|value| !value.is_empty())
}

fn agent_mcp_launch_failure(detail: String) -> RunnerFailure {
    RunnerFailure::classified(
        FailureDisposition::NonFailover,
        format!("agent MCP launch check failed: {detail}; refusing to spawn without its MCP tools"),
        std::io::ErrorKind::InvalidInput,
    )
}

/// Verify that a `role` launch on `kind` carries complete agent MCP wiring
/// and that the tools `advertised` for every phase the role can reach include
/// each tool the role relies on. Pure: it spawns nothing and touches no
/// database, so the caller decides how the failure is recorded.
///
/// The endpoint locator, bearer, repository, and agent identity are needed by
/// every transport (the stdio child reads all four; the HTTP listener resolves
/// the bearer through the same endpoint). Claude and the external runner
/// attach over HTTP and also need the daemon listener URL.
pub(crate) fn check_agent_mcp_wiring(
    kind: AgentKind,
    role: AgentMcpRole,
    environment: &[(String, String)],
    advertised: impl Fn(crate::agent_mcp::RunPhase) -> Vec<String>,
) -> Result<(), RunnerFailure> {
    let mut required_env: Vec<&str> = AGENT_MCP_ENV_VARS.to_vec();
    if matches!(kind, AgentKind::Claude | AgentKind::External) {
        required_env.push(AGENT_MCP_URL_ENV);
    }
    let missing_env: Vec<&str> = required_env
        .into_iter()
        .filter(|name| launch_env(environment, name).is_none())
        .collect();
    if !missing_env.is_empty() {
        return Err(agent_mcp_launch_failure(format!(
            "{kind} {role} run is missing agent MCP wiring {}",
            missing_env.join(", ")
        )));
    }
    for &phase in role.phases() {
        let offered = advertised(phase);
        let missing_tools: Vec<&str> = role
            .required_tools()
            .iter()
            .copied()
            .filter(|tool| !offered.iter().any(|offered| offered == tool))
            .collect();
        if !missing_tools.is_empty() {
            return Err(agent_mcp_launch_failure(format!(
                "{kind} {role} run lacks role-required agent MCP tools in phase {phase}: {}",
                missing_tools.join(", ")
            )));
        }
    }
    Ok(())
}

/// The launch gate every `RunnerProc` entry point applies before any provider
/// process exists. A failure is logged and recorded in `errors` here, once,
/// so every caller's existing launch-failure path inherits the evidence.
fn require_managed_agent_mcp(
    kind: AgentKind,
    request: &LaunchRequest<'_>,
) -> Result<(), RunnerFailure> {
    let Some(managed) = request.managed else {
        if request.mode == LaunchMode::Normal
            && launch_env(request.environment, RUN_CAPABILITY_ENV).is_some()
        {
            return Err(agent_mcp_launch_failure(format!(
                "{kind} launch carries {RUN_CAPABILITY_ENV} but declares no managed role"
            )));
        }
        return Ok(());
    };
    let result = if request.mode == LaunchMode::Normal {
        check_agent_mcp_wiring(
            kind,
            managed.role,
            request.environment,
            crate::agent_mcp::advertised_tool_names,
        )
    } else {
        Err(agent_mcp_launch_failure(format!(
            "managed {} launch requested restricted mode",
            managed.role
        )))
    };
    if let Err(failure) = &result {
        record_agent_mcp_launch_failure(managed.db_path, failure);
    }
    result
}

/// Best-effort operator evidence for a refused managed launch: the daemon log
/// and one `errors` row. A failure to record never masks the refusal.
fn record_agent_mcp_launch_failure(db_path: &Path, failure: &RunnerFailure) {
    super::log(&format!("agent MCP: {failure}"));
    match quorum_core::db::open(db_path) {
        Ok(conn) => quorum_core::errlog::log_error(
            &conn,
            super::now_unix(),
            "agent_mcp_launch",
            failure.detail(),
        ),
        Err(error) => super::log(&format!(
            "agent MCP: could not record launch failure in errors: {error}"
        )),
    }
}

/// Credentialless stdio server registered only for a complete daemon-managed
/// worker or reviewer run envelope. Provider adapters receive the command
/// shape, never a database path, GitHub credential, role, or phase inventory;
/// the daemon endpoint derives and enforces all of that authority.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AgentMcpServer {
    pub command: &'static str,
    pub args: &'static [&'static str],
    /// Names whose values the provider must copy from its managed launch
    /// environment into the stdio child. Values never enter provider args.
    pub env_vars: &'static [&'static str],
}

pub const AGENT_MCP_ENV_VARS: &[&str] = &[
    "QUORUM_REPO",
    "QUORUM_AGENT",
    "QUORUM_RUN_ID",
    "QUORUM_AGENT_ENDPOINT",
];

/// Environment name carrying the daemon-embedded agent MCP Streamable HTTP
/// URL (`http://<bound addr>/mcp`) into every managed run, planners included.
/// Requests authenticate with `Authorization: Bearer $QUORUM_RUN_ID`. It is
/// deliberately not in [`AGENT_MCP_ENV_VARS`], which the retired stdio
/// adapters copy into their `quorum agent-mcp` child.
pub const AGENT_MCP_URL_ENV: &str = "QUORUM_AGENT_MCP_URL";

pub const AGENT_MCP_SERVER: AgentMcpServer = AgentMcpServer {
    command: "quorum",
    args: &["agent-mcp"],
    env_vars: AGENT_MCP_ENV_VARS,
};

/// The single MCP tool a decomposition planner may call. Workers and reviewers
/// hold the whole managed inventory, so this allowlist names one tool exactly
/// instead of the server-wide wildcard.
///
/// The allowlist is a narrowing, not the containment. A planner capability is
/// contained by the endpoint: `resolve_live_run_context`
/// (`quorum-core/src/capabilities.rs:113-116,140`) accepts only the `worker`
/// and `reviewer` operation roles and requires an exact role match, so a
/// `planner` capability satisfies no GitHub or lifecycle operation;
/// `resolve_planner_context` (`:313`, role check `:335`) is the only resolver
/// that accepts it, and `SubmitPlan` is bounded further by the once-only guard
/// and `MAX_PLAN_SUBMIT_REJECTIONS`
/// (`quorum-core/src/planner_submissions.rs:16`).
///
/// `quorum` is the server name registered by the provider adapters
/// (`agent::claude_mcp_config`, `mcp_servers.quorum` for Codex).
pub const PLANNER_MCP_ALLOWED_TOOL: &str = "mcp__quorum__submit_plan";

impl LaunchRequest<'_> {
    /// Restricted/internal turns lack this complete capability envelope. The
    /// run capability is the discriminator rather than `Normal` alone because
    /// collectors intentionally use the normal provider protocol while still
    /// having no managed worker/reviewer endpoint authority.
    pub fn agent_mcp_server(&self) -> Option<AgentMcpServer> {
        (self.mode == LaunchMode::Normal
            && AGENT_MCP_ENV_VARS.iter().all(|required| {
                self.environment
                    .iter()
                    .any(|(key, value)| key == required && !value.is_empty())
            }))
        .then_some(AGENT_MCP_SERVER)
    }
}

/// Complete identity for one managed Grok worker launch. This request keeps
/// task, assignment, role, and pending-turn identity intact until Grok emits
/// its terminal session identity.
pub struct RunnerRequest<'a> {
    pub launch: LaunchRequest<'a>,
    pub task_id: i64,
    pub role_assignment_id: i64,
    pub responsibility_key: &'a str,
    pub agent: &'a str,
    pub role: &'a str,
    pub pending_turn: PendingTurn,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerTurnRequest {
    pub task_id: i64,
    pub role_assignment_id: i64,
    pub responsibility_key: String,
    pub agent: String,
    pub role: String,
    pub provider: String,
    pub runner: String,
    pub model: String,
    pub effort: String,
    pub pending_turn: PendingTurn,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LaunchMode {
    Normal,
    Restricted,
}

/// Installed-runner settings interpreted only by the corresponding adapter.
/// These are deliberately separate from the neutral turn identity above.
pub struct AdapterConfig<'a> {
    pub executable: Option<&'a str>,
    pub claude_bare: bool,
    pub claude_allowed_tools: &'a str,
    pub codex_sandbox: &'a str,
    pub grok: GrokAdapterConfig<'a>,
    /// The daemon's validated `[external_runner]` declaration. An external
    /// launch without one is refused.
    pub external: Option<&'a crate::external_runner_spec::ExternalSpec>,
}

/// One raw provider line plus its normalized lifecycle events.
///
/// Claude's terminal `result` can carry the classifier's response without an
/// assistant event, so adapters expose that text without leaking raw protocol
/// parsing back into role orchestration.
pub struct NormalizedLine {
    pub events: Vec<AgentEvent>,
    pub terminal_text: Option<String>,
}

/// Provider-specific process transport behind the normalized runner boundary.
pub enum RunnerProc {
    Claude(AgentProc),
    Codex(CodexProc),
    Grok(GrokProc),
    External(ExternalProc),
}

impl RunnerProc {
    /// Launch an initial Grok worker through the shared request/process
    /// boundary so terminal session identity can be persisted atomically.
    pub async fn launch_internal_worker(
        request: &RunnerRequest<'_>,
        config: &AdapterConfig<'_>,
    ) -> Result<Self, RunnerFailure> {
        let kind = routed_runner(&request.launch)?;
        if kind != AgentKind::Grok
            || request.task_id <= 0
            || request.role_assignment_id <= 0
            || request.responsibility_key.is_empty()
            || request.agent.is_empty()
            || request.role != "worker"
            || request.launch.continuation_id.is_some()
            || request.pending_turn.turn_kind != "initial"
            || request.pending_turn.continuation_id.is_some()
            || request.pending_turn.requested
            || request.pending_turn.provider != kind.to_string()
            || request.pending_turn.model != request.launch.model
            || request.pending_turn.effort != request.launch.effort
            || request.pending_turn.prompt != request.launch.prompt
            || !runner_state::pending_turn_is_complete(&request.pending_turn)
        {
            return Err(RunnerFailure::new(
                FailureDisposition::NonFailover,
                "internal Grok worker request has incomplete or mismatched task, assignment, role, model, effort, or pending-turn identity",
            )
            .with_io_kind(std::io::ErrorKind::InvalidInput));
        }
        let identity = WorkerTurnRequest {
            task_id: request.task_id,
            role_assignment_id: request.role_assignment_id,
            responsibility_key: request.responsibility_key.to_string(),
            agent: request.agent.to_string(),
            role: request.role.to_string(),
            provider: kind.to_string(),
            runner: kind.to_string(),
            model: request.launch.model.to_string(),
            effort: request.launch.effort.to_string(),
            pending_turn: request.pending_turn.clone(),
        };
        match Self::launch(&request.launch, config).await? {
            Self::Grok(mut proc) => {
                proc.set_worker_request(identity);
                Ok(Self::Grok(proc))
            }
            _ => unreachable!("internal worker boundary accepted only Grok above"),
        }
    }

    /// Launch the adapter for the request's routed runner.
    pub async fn launch(
        request: &LaunchRequest<'_>,
        config: &AdapterConfig<'_>,
    ) -> Result<Self, RunnerFailure> {
        let kind = routed_runner(request)?;
        Self::launch_as(kind, request, config).await
    }

    async fn launch_as(
        kind: AgentKind,
        request: &LaunchRequest<'_>,
        config: &AdapterConfig<'_>,
    ) -> Result<Self, RunnerFailure> {
        require_managed_agent_mcp(kind, request)?;
        let result = match kind {
            AgentKind::Claude => AgentProc::launch(request, config).await.map(Self::Claude),
            AgentKind::Codex => CodexProc::launch(request, config).map(Self::Codex),
            AgentKind::Grok => GrokProc::launch(request, config).map(Self::Grok),
            AgentKind::External => ExternalProc::launch(request, config).map(Self::External),
        };
        result.map_err(|error| classify_launch_error(kind, error))
    }

    /// Launch a provider behind a one-shot daemon-owned gate. The returned
    /// process is the waiting wrapper's process-group leader and is therefore
    /// immediately killable; calling [`LaunchGate::release`] is the only path
    /// that can execute the provider.
    ///
    /// Existing [`Self::launch`] callers intentionally remain ungated. This
    /// dormant boundary is for fallback orchestration to use after its durable
    /// launch decision is committed.
    #[allow(dead_code)] // dormant fallback boundary; no lifecycle caller yet
    pub async fn launch_gated(
        request: &LaunchRequest<'_>,
        config: &AdapterConfig<'_>,
    ) -> Result<(Self, LaunchGate), RunnerFailure> {
        let kind = routed_runner(request)?;
        Self::launch_gated_as(kind, request, config).await
    }

    #[allow(dead_code)] // dormant fallback boundary; no lifecycle caller yet
    async fn launch_gated_as(
        kind: AgentKind,
        request: &LaunchRequest<'_>,
        config: &AdapterConfig<'_>,
    ) -> Result<(Self, LaunchGate), RunnerFailure> {
        require_managed_agent_mcp(kind, request)?;
        let result = match kind {
            AgentKind::Claude => AgentProc::launch_gated(request, config)
                .await
                .map(|(proc, gate)| (Self::Claude(proc), gate)),
            AgentKind::Codex => CodexProc::launch_gated(request, config)
                .map(|(proc, gate)| (Self::Codex(proc), gate)),
            AgentKind::Grok => {
                GrokProc::launch_gated(request, config).map(|(proc, gate)| (Self::Grok(proc), gate))
            }
            AgentKind::External => ExternalProc::launch_gated(request, config)
                .map(|(proc, gate)| (Self::External(proc), gate)),
        };
        result.map_err(|error| classify_launch_error(kind, error))
    }

    /// Restricted classifier launch whose deadline covers Claude's initial
    /// stdin feed as well as the returned slot lifetime. Single-turn adapters
    /// receive their prompt in argv and therefore have no pre-slot pipe wait.
    pub async fn launch_restricted_until(
        request: &LaunchRequest<'_>,
        config: &AdapterConfig<'_>,
        deadline: tokio::time::Instant,
    ) -> Result<Self, RunnerFailure> {
        if request.mode != LaunchMode::Restricted {
            return Err(RunnerFailure::new(
                FailureDisposition::NonFailover,
                "bounded restricted launch requires restricted mode",
            )
            .with_io_kind(std::io::ErrorKind::InvalidInput));
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(RunnerFailure::new(
                FailureDisposition::RetryableSameRoute,
                "restricted provider launch timed out",
            )
            .with_io_kind(std::io::ErrorKind::TimedOut));
        }
        let kind = routed_runner(request)?;
        Self::launch_restricted_until_as(kind, request, config, deadline).await
    }

    async fn launch_restricted_until_as(
        kind: AgentKind,
        request: &LaunchRequest<'_>,
        config: &AdapterConfig<'_>,
        deadline: tokio::time::Instant,
    ) -> Result<Self, RunnerFailure> {
        require_managed_agent_mcp(kind, request)?;
        let result = match kind {
            AgentKind::Claude => AgentProc::launch_restricted_until(request, config, deadline)
                .await
                .map(Self::Claude),
            AgentKind::Codex => CodexProc::launch(request, config).map(Self::Codex),
            AgentKind::Grok => GrokProc::launch(request, config).map(Self::Grok),
            AgentKind::External => ExternalProc::launch(request, config).map(Self::External),
        };
        result.map_err(|error| classify_launch_error(kind, error))
    }

    pub fn kind(&self) -> AgentKind {
        match self {
            Self::Claude(_) => AgentKind::Claude,
            Self::Codex(_) => AgentKind::Codex,
            Self::Grok(_) => AgentKind::Grok,
            Self::External(_) => AgentKind::External,
        }
    }

    pub fn worker_request(&self) -> Option<&WorkerTurnRequest> {
        match self {
            Self::Grok(proc) => proc.worker_request(),
            Self::Claude(_) | Self::Codex(_) | Self::External(_) => None,
        }
    }

    /// Return Grok's validated terminal session when its configured turn
    /// budget was exhausted. This is provider evidence only: lifecycle owns
    /// the durable checkpoint and retry decision.
    pub fn grok_max_turn_exhaustion(&self) -> Option<String> {
        match self {
            Self::Grok(proc) => proc
                .max_turn_exhaustion()
                .map(|exhaustion| exhaustion.session_id),
            Self::Claude(_) | Self::Codex(_) | Self::External(_) => None,
        }
    }

    /// The local launcher's end of a run: kill and reap the agent's process
    /// tree (a no-op kill after a natural exit), then, only when `workspace`
    /// declares an export (a writing clone-mode run), run the fixed export
    /// step into the run outbox. The export therefore runs after every exit
    /// path, including a timeout or kill, and never while an agent process
    /// can still write the workspace. A run with no declaration, such as
    /// every read-only run, spawns no export command and reports `None`.
    #[cfg(unix)]
    pub async fn finish(
        self,
        workspace: &RunWorkspace<'_>,
    ) -> (
        Vec<CapturedOutput>,
        Option<crate::serve::export::ExportReport>,
    ) {
        let evidence = self.kill_and_reap().await;
        let report = match workspace.export() {
            Some(export) => Some(export.run().await),
            None => None,
        };
        (evidence, report)
    }

    pub async fn kill_and_reap(self) -> Vec<CapturedOutput> {
        match self {
            Self::Claude(proc) => proc.kill_and_reap().await,
            Self::Codex(proc) => proc.kill_and_reap().await,
            Self::Grok(proc) => proc.kill_and_reap().await,
            Self::External(proc) => proc.kill_and_reap().await,
        }
    }

    /// After `try_wait` proves that the provider leader exited, consume the
    /// remaining bounded stdout records and join the stderr reader before a
    /// caller snapshots failure evidence. Descendants may retain pipes, so
    /// both work and allocation are bounded; incomplete evidence fails safe.
    pub async fn finalize_pre_authoritative_evidence(&mut self) -> Vec<CapturedOutput> {
        let deadline = tokio::time::Instant::now() + EXIT_EVIDENCE_TIMEOUT;
        let mut stdout = VecDeque::new();
        let mut dropped = 0usize;
        let mut stdout_complete = false;

        for index in 0..=EXIT_EVIDENCE_LINES {
            match tokio::time::timeout_at(
                deadline,
                self.next_exit_evidence_line_bounded(EXIT_EVIDENCE_LINE_BYTES),
            )
            .await
            {
                Ok(Ok(Some(line))) => {
                    if stdout.len() == EXIT_EVIDENCE_LINES {
                        stdout.pop_front();
                        dropped = dropped.saturating_add(1);
                    }
                    stdout.push_back(CapturedOutput::Stdout(line));
                    if index == EXIT_EVIDENCE_LINES {
                        self.failure_tracker().note_incomplete_evidence(format!(
                            "provider exit evidence exceeded {EXIT_EVIDENCE_LINES} stdout records"
                        ));
                        break;
                    }
                }
                Ok(Ok(None)) => {
                    stdout_complete = true;
                    break;
                }
                Ok(Err(error)) => {
                    self.failure_tracker().note_incomplete_evidence(format!(
                        "provider exit stdout could not be finalized: {error}"
                    ));
                    break;
                }
                Err(_) => {
                    self.failure_tracker()
                        .note_incomplete_evidence("provider exit stdout finalization timed out");
                    break;
                }
            }
        }

        if !stdout_complete && dropped == 0 {
            // The specific read/timeout path above records a diagnostic. This
            // fallback covers any future loop exit that does not reach EOF.
            self.failure_tracker()
                .note_incomplete_evidence("provider exit stdout evidence was incomplete");
        }
        if !self.finish_stderr_until(deadline).await {
            self.failure_tracker()
                .note_incomplete_evidence("provider exit stderr evidence was incomplete");
        }

        let mut output =
            Vec::with_capacity(stdout.len() + usize::from(dropped > 0) + DIAGNOSTIC_CAPACITY);
        if dropped > 0 {
            output.push(CapturedOutput::StdoutTruncated { dropped });
        }
        output.extend(stdout);
        output.extend(self.drain_diagnostics());
        output
    }

    fn failure_tracker(&self) -> FailureTracker {
        match self {
            Self::Claude(proc) => proc.failure_tracker(),
            Self::Codex(proc) => proc.failure_tracker(),
            Self::Grok(proc) => proc.failure_tracker(),
            Self::External(proc) => proc.failure_tracker(),
        }
    }

    async fn finish_stderr_until(&mut self, deadline: tokio::time::Instant) -> bool {
        match self {
            Self::Claude(proc) => proc.finish_stderr_until(deadline).await,
            Self::Codex(proc) => proc.finish_stderr_until(deadline).await,
            Self::Grok(proc) => proc.finish_stderr_until(deadline).await,
            Self::External(proc) => proc.finish_stderr_until(deadline).await,
        }
    }

    async fn next_exit_evidence_line_bounded(
        &mut self,
        max_bytes: usize,
    ) -> std::io::Result<Option<String>> {
        match self {
            Self::Claude(proc) => proc.next_raw_line_bounded(max_bytes).await,
            Self::Codex(proc) => proc.next_raw_line_bounded(max_bytes).await,
            Self::Grok(proc) => proc.next_raw_line_bounded(max_bytes).await,
            Self::External(proc) => proc.next_raw_line_bounded(max_bytes).await,
        }
    }

    pub fn pid(&self) -> Option<i32> {
        match self {
            Self::Claude(proc) => proc.pid(),
            Self::Codex(proc) => proc.pid(),
            Self::Grok(proc) => proc.pid(),
            Self::External(proc) => proc.pid(),
        }
    }

    /// Spawn-time process-group leader. Unlike [`Self::pid`], this remains
    /// available after `try_wait` reaps the leader so callers can still target
    /// descendants that inherited its provider process group.
    #[allow(dead_code)] // exposed for the future fallback launch owner
    pub fn process_group_id(&self) -> i32 {
        match self {
            Self::Claude(proc) => proc.process_group_id(),
            Self::Codex(proc) => proc.process_group_id(),
            Self::Grok(proc) => proc.process_group_id(),
            Self::External(proc) => proc.process_group_id(),
        }
    }

    pub fn try_wait(&mut self) -> std::io::Result<Option<std::process::ExitStatus>> {
        match self {
            Self::Claude(proc) => proc.try_wait(),
            Self::Codex(proc) => proc.try_wait(),
            Self::Grok(proc) => proc.try_wait(),
            Self::External(proc) => proc.try_wait(),
        }
    }

    /// Return pre-authoritative runner evidence for an exited process. The
    /// lifecycle must call this only after independently proving there is no
    /// completion, submission, agent reaction, or review verdict.
    pub fn classify_pre_authoritative_exit(
        &self,
        status: std::process::ExitStatus,
    ) -> Option<RunnerFailure> {
        match self {
            Self::Claude(proc) => proc.classify_pre_authoritative_exit(status),
            Self::Codex(proc) => proc.classify_pre_authoritative_exit(status),
            Self::Grok(proc) => proc.classify_pre_authoritative_exit(status),
            Self::External(proc) => proc.classify_pre_authoritative_exit(status),
        }
    }

    pub fn observed_pre_authoritative_failure(&self) -> Option<RunnerFailure> {
        match self {
            Self::Claude(proc) => proc.observed_pre_authoritative_failure(),
            Self::Codex(proc) => proc.observed_pre_authoritative_failure(),
            Self::Grok(proc) => proc.observed_pre_authoritative_failure(),
            Self::External(proc) => proc.observed_pre_authoritative_failure(),
        }
    }

    /// Whether an external run wrote any protocol line. Built-in runners have
    /// no external session, so `None`.
    pub fn external_saw_protocol_line(&self) -> Option<bool> {
        match self {
            Self::Claude(_) | Self::Codex(_) | Self::Grok(_) => None,
            Self::External(proc) => Some(proc.saw_protocol_line()),
        }
    }

    /// The external runner's blocked outcome for this turn, once it passed
    /// the exit check (spec "Blocked outcome"). Built-in runners have none.
    pub fn runner_blocked(&self) -> Option<&quorum_core::tasks::RunnerBlocked> {
        match self {
            Self::Claude(_) | Self::Codex(_) | Self::Grok(_) => None,
            Self::External(proc) => proc.runner_blocked(),
        }
    }

    /// Failure evidence for a one-shot turn that ended without a response.
    /// An exited process is finalized first so its buffered records count;
    /// the captured output is returned so the caller keeps its usage. This
    /// reaps an exited leader, so an owner that signals the numeric pgid must
    /// retire it first.
    pub async fn failed_turn_evidence(&mut self) -> (Option<RunnerFailure>, Vec<CapturedOutput>) {
        let captured = if matches!(self.try_wait(), Ok(Some(_))) {
            self.finalize_pre_authoritative_evidence().await
        } else {
            Vec::new()
        };
        (self.observed_pre_authoritative_failure(), captured)
    }

    pub fn observed_planner_live_failure(&self) -> Option<RunnerFailure> {
        self.failure_tracker().observed_planner_live_failure()
    }

    pub fn observed_planner_terminal_failure(&self) -> Option<RunnerFailure> {
        self.failure_tracker().observed_planner_terminal_failure()
    }

    /// Return any bounded failure evidence even after a syntactic terminal
    /// record. A caller that has separately established a nonzero exit must
    /// use this strict view so deferred stderr remains available for its
    /// durable failure summary.
    pub fn observed_strict_pre_authoritative_failure(&self) -> Option<RunnerFailure> {
        self.failure_tracker().observed_strict_failure()
    }

    pub async fn next_raw_line(&mut self) -> Option<String> {
        match self {
            Self::Claude(proc) => proc.next_raw_line().await,
            Self::Codex(proc) => proc.next_raw_line().await,
            Self::Grok(proc) => proc.next_raw_line().await,
            Self::External(proc) => proc.next_raw_line().await,
        }
    }

    /// Normalize a line for immediate stream delivery. Grok terminal records
    /// are raw evidence first; their lifecycle events are exposed separately
    /// only after the adapter proves terminal process evidence is complete.
    pub fn normalize_stream_line(&mut self, raw: &str) -> Vec<AgentEvent> {
        match self {
            Self::Grok(_) => GrokProc::normalize_stream_line(raw),
            Self::Claude(proc) => proc.normalize_stream_line(raw),
            Self::Codex(_) => normalize_line(self.kind(), raw),
            Self::External(_) => super::external_agent::normalize_line(raw).events,
        }
    }

    /// True while the provider has a tool call or background task that has
    /// not finished. Only Claude's persistent child reports this today.
    pub fn has_outstanding_work(&self) -> bool {
        matches!(self, Self::Claude(proc) if proc.has_outstanding_work())
    }

    pub fn unfed_turn_open(&self) -> bool {
        matches!(self, Self::Claude(proc) if proc.unfed_turn_open())
    }

    /// Bounded description of the outstanding work, when the provider reports it.
    pub fn outstanding_work_summary(&self) -> Option<String> {
        match self {
            Self::Claude(proc) => proc.outstanding_work_summary(),
            Self::Codex(_) | Self::Grok(_) | Self::External(_) => None,
        }
    }

    pub fn unfed_turns_since_feed(&self) -> u32 {
        match self {
            Self::Claude(proc) => proc.unfed_turns_since_feed(),
            Self::Codex(_) | Self::Grok(_) | Self::External(_) => 0,
        }
    }

    pub async fn authorized_grok_terminal(&mut self) -> Option<String> {
        match self {
            Self::Grok(proc) => proc.authorized_terminal().await,
            Self::Claude(_) | Self::Codex(_) | Self::External(_) => None,
        }
    }

    pub fn grok_terminal_evidence_pending(&self) -> bool {
        matches!(self, Self::Grok(proc) if proc.terminal_evidence_pending())
    }

    pub fn grok_terminal_candidate_pending(&self) -> bool {
        matches!(self, Self::Grok(proc) if proc.terminal_candidate_pending())
    }

    pub fn grok_terminal_handoff_pending(&self) -> bool {
        matches!(self, Self::Grok(proc) if proc.terminal_handoff_pending())
    }

    pub fn set_grok_raw_drain_budget_exhausted(&mut self, exhausted: bool) {
        if let Self::Grok(proc) = self {
            proc.set_raw_drain_budget_exhausted(exhausted);
        }
    }

    #[cfg(test)]
    pub fn inject_grok_stdout_read_error_after_lines(&mut self, lines: usize) {
        if let Self::Grok(proc) = self {
            proc.inject_stdout_read_error_after_lines(lines);
        }
    }

    #[cfg(test)]
    pub async fn inject_grok_stderr_read_error(&mut self) {
        if let Self::Grok(proc) = self {
            proc.inject_stderr_read_error().await;
        }
    }

    #[cfg(test)]
    pub fn grok_stderr_evidence_pending(&self) -> bool {
        matches!(self, Self::Grok(proc) if proc.stderr_evidence_pending())
    }

    /// Read one line with a hard boundary on bytes accumulated before a line
    /// terminator. Classifier and planner roles use this cancellation-safe
    /// boundary before accepting provider output into role-owned buffers.
    pub async fn next_raw_line_bounded(
        &mut self,
        max_bytes: usize,
    ) -> std::io::Result<Option<String>> {
        match self {
            Self::Claude(proc) => proc.next_raw_line_bounded(max_bytes).await,
            Self::Codex(proc) => proc.next_raw_line_bounded(max_bytes).await,
            Self::External(proc) => proc.next_raw_line_bounded(max_bytes).await,
            Self::Grok(_) => Err(std::io::Error::new(
                std::io::ErrorKind::Unsupported,
                "bounded role reads are unavailable for the Grok adapter",
            )),
        }
    }

    pub fn normalize_line(&self, raw: &str) -> NormalizedLine {
        match self {
            Self::Claude(_) => AgentProc::normalize_line(raw),
            Self::Codex(_) => CodexProc::normalize_line(raw),
            Self::Grok(_) => GrokProc::normalize_line(raw),
            Self::External(_) => super::external_agent::normalize_line(raw),
        }
    }

    pub async fn feed_turn(&mut self, turn: &str) -> std::io::Result<()> {
        match self {
            Self::Claude(proc) => proc.feed_turn(turn).await,
            Self::Codex(_) => Err(std::io::Error::new(
                std::io::ErrorKind::Unsupported,
                "Codex is turn-oriented — respawn with its thread ID",
            )),
            Self::Grok(_) => Err(std::io::Error::new(
                std::io::ErrorKind::Unsupported,
                "Grok is turn-oriented — respawn with its session ID",
            )),
            Self::External(_) => Err(std::io::Error::new(
                std::io::ErrorKind::Unsupported,
                "the external runner is turn-oriented — respawn per turn",
            )),
        }
    }

    pub fn drain_diagnostics(&mut self) -> Vec<CapturedOutput> {
        match self {
            Self::Claude(proc) => proc.drain_diagnostics(),
            Self::Codex(proc) => proc.drain_diagnostics(),
            Self::Grok(proc) => proc.drain_diagnostics(),
            Self::External(proc) => proc.drain_diagnostics(),
        }
    }
}

/// The classified failure carried by a launch `io::Error`, if any.
pub fn launch_failure(error: &std::io::Error) -> Option<RunnerFailure> {
    error
        .get_ref()
        .and_then(|source| source.downcast_ref::<RunnerFailure>())
        .cloned()
}

/// The runner a launch dispatches on. A built-in runner must agree with
/// [`AgentKind::for_model`]; an external runner never consults it (its model
/// is passed through verbatim).
fn routed_runner(request: &LaunchRequest<'_>) -> Result<AgentKind, RunnerFailure> {
    if request.runner == AgentKind::External {
        return Ok(AgentKind::External);
    }
    let model_kind = AgentKind::for_model(request.model).map_err(|error| {
        RunnerFailure::new(FailureDisposition::Unclassified, error)
            .with_io_kind(std::io::ErrorKind::InvalidInput)
    })?;
    if model_kind != request.runner {
        return Err(RunnerFailure::new(
            FailureDisposition::NonFailover,
            format!(
                "routed runner '{}' does not match model '{}' resolved as '{model_kind}'",
                request.runner, request.model
            ),
        )
        .with_io_kind(std::io::ErrorKind::InvalidInput));
    }
    Ok(request.runner)
}

fn classify_launch_error(kind: AgentKind, error: std::io::Error) -> RunnerFailure {
    // A Claude child can exit while the first stdin write races it. Its
    // adapter has already waited for the exit and classified its bounded
    // stderr, so preserve that evidence instead of letting BrokenPipe win.
    if let Some(failure) = launch_failure(&error) {
        return failure;
    }
    let disposition = match error.kind() {
        std::io::ErrorKind::TimedOut
        | std::io::ErrorKind::Interrupted
        | std::io::ErrorKind::WouldBlock
        | std::io::ErrorKind::BrokenPipe
        | std::io::ErrorKind::ConnectionAborted
        | std::io::ErrorKind::ConnectionReset
        | std::io::ErrorKind::ConnectionRefused => FailureDisposition::RetryableSameRoute,
        std::io::ErrorKind::NotFound
        | std::io::ErrorKind::PermissionDenied
        | std::io::ErrorKind::InvalidInput
        | std::io::ErrorKind::InvalidData
        | std::io::ErrorKind::Unsupported => FailureDisposition::NonFailover,
        _ => FailureDisposition::Unclassified,
    };
    RunnerFailure::new(
        disposition,
        format!("{kind} runner startup failed: {error}"),
    )
    .with_io_kind(error.kind())
}

impl AgentKind {
    pub fn turn_mode(self) -> TurnMode {
        match self {
            Self::Claude => TurnMode::PersistentChild,
            Self::Codex => TurnMode::RespawnPerTurn,
            Self::Grok => TurnMode::RespawnPerTurn,
            Self::External => TurnMode::RespawnPerTurn,
        }
    }

    /// Resolve the runner a routed profile's `runner` value names.
    pub fn for_profile_runner(runner: &str) -> Result<Self, String> {
        match runner {
            "claude" => Ok(Self::Claude),
            "codex" => Ok(Self::Codex),
            "grok" => Ok(Self::Grok),
            "external" => Ok(Self::External),
            other => Err(format!(
                "unknown profile runner '{other}' (expected claude, codex, grok, or external)"
            )),
        }
    }

    /// Resolve the provider from the model string chosen for a managed run.
    ///
    /// This is the authoritative model-to-runner mapping. Unknown models are
    /// rejected so callers cannot spawn one runner and persist another.
    pub fn for_model(model: &str) -> Result<Self, String> {
        if super::grok_agent::SUPPORTED_MODELS.contains(&model) {
            Ok(Self::Grok)
        } else if model == "o1"
            || model == "o3"
            || model.starts_with("o1-")
            || model.starts_with("o3-")
            || model.starts_with("o4-")
            || model.starts_with("gpt-")
        {
            Ok(Self::Codex)
        } else if model.starts_with("claude-")
            || model == "sonnet"
            || model.starts_with("sonnet-")
            || model == "opus"
            || model.starts_with("opus-")
            || model == "fable"
            || model.starts_with("fable-")
        {
            Ok(Self::Claude)
        } else {
            Err(format!(
                "unknown model '{model}': cannot resolve provider \
                 (expected claude-*/Claude alias, supported OpenAI model, or supported Grok model: {})",
                super::grok_agent::SUPPORTED_MODELS.join(", ")
            ))
        }
    }
}

impl std::fmt::Display for AgentKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Claude => f.write_str("claude"),
            Self::Codex => f.write_str("codex"),
            Self::Grok => f.write_str("grok"),
            Self::External => f.write_str("external"),
        }
    }
}

#[cfg(test)]
mod provider_tests {
    use super::AgentKind;

    #[test]
    fn exact_o_series_model_ids_route_to_codex() {
        assert_eq!(AgentKind::for_model("o1").unwrap(), AgentKind::Codex);
        assert_eq!(AgentKind::for_model("o3").unwrap(), AgentKind::Codex);
        assert_eq!(AgentKind::for_model("o4-mini").unwrap(), AgentKind::Codex);
    }

    #[test]
    fn adapters_declare_their_process_lifetime() {
        assert_eq!(
            AgentKind::Claude.turn_mode(),
            super::TurnMode::PersistentChild
        );
        assert_eq!(
            AgentKind::Codex.turn_mode(),
            super::TurnMode::RespawnPerTurn
        );
        assert_eq!(AgentKind::Grok.turn_mode(), super::TurnMode::RespawnPerTurn);
    }
}

/// Normalized event consumed by the daemon lifecycle.
#[derive(Debug, Clone, PartialEq)]
pub enum AgentEvent {
    ThreadStarted {
        thread_id: String,
    },
    /// Runner session identity established. For Claude this fires on the
    /// first assistant event (identity is pre-spawn); for Codex it fires on
    /// `thread.started`; for Grok it fires immediately before terminal success
    /// when the `end` event provides `sessionId`.
    AssistantText {
        text: String,
    },
    /// A completed Codex `agent_message`. Unlike `AssistantText`, this is a
    /// provider-confirmed final item and retains its provider item identity.
    CompletedAssistantText {
        item_id: String,
        text: String,
    },
    Activity {
        kind: ActivityKind,
        summary: String,
    },
    /// Terminal success. `cost_usd` is provider-optional (Claude provides
    /// session-cumulative USD; Codex does not; Grok provides it only when its
    /// structured terminal protocol marks the ledger complete).
    TurnCompleted {
        usage: Option<TokenUsage>,
        cost_usd: Option<f64>,
    },
    TurnFailed {
        message: String,
        usage: Option<TokenUsage>,
        cost_usd: Option<f64>,
    },
    /// Terminal "blocked, here is my question" from the external runner,
    /// released only after its exit check passed and only for a read-write
    /// run. The lifecycle parks the task as needs-info from the process's
    /// retained [`RunnerProc::runner_blocked`], not from this event.
    TurnBlocked {
        question: String,
        context: Vec<String>,
        usage: Option<TokenUsage>,
    },
    /// Mid-turn usage snapshot (Claude reports per-message usage on assistant
    /// events). Not terminal.
    MidTurnUsage {
        tokens: i64,
    },
    /// Provider progress without turn semantics: a tool call returned, a
    /// background task changed state, or a provider record the daemon must
    /// observe but never act on (e.g. a result for a turn it did not feed).
    /// Refreshes the idle watchdog only.
    Liveness {
        summary: String,
    },
    /// Usage reported by a provider `result` for a turn the daemon did not
    /// feed (self-continuation). Never terminal, but its spend still counts
    /// against the slot's token and cost budgets.
    UnfedTurnUsage {
        usage: Option<TokenUsage>,
        cost_usd: Option<f64>,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ActivityKind {
    ToolUse,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TokenUsage {
    /// Provider-reported input retained for existing live gauges and caps.
    pub input_tokens: u64,
    pub uncached_input_tokens: u64,
    pub cached_input_tokens: u64,
    pub cache_write_input_tokens: u64,
    pub output_tokens: u64,
    pub reasoning_tokens: u64,
}

impl TokenUsage {
    /// Cache activity is persisted separately and does not alter established
    /// live token-limit behavior.
    pub fn live_total_tokens(self) -> u64 {
        self.input_tokens.saturating_add(self.output_tokens)
    }

    /// Normalized non-cache input plus output for explicit uncached ceilings.
    pub fn uncached_total_tokens(self) -> u64 {
        self.uncached_input_tokens
            .saturating_add(self.output_tokens)
    }

    pub fn saturating_add_assign(&mut self, other: Self) {
        self.input_tokens = self.input_tokens.saturating_add(other.input_tokens);
        self.uncached_input_tokens = self
            .uncached_input_tokens
            .saturating_add(other.uncached_input_tokens);
        self.cached_input_tokens = self
            .cached_input_tokens
            .saturating_add(other.cached_input_tokens);
        self.cache_write_input_tokens = self
            .cache_write_input_tokens
            .saturating_add(other.cache_write_input_tokens);
        self.output_tokens = self.output_tokens.saturating_add(other.output_tokens);
        self.reasoning_tokens = self.reasoning_tokens.saturating_add(other.reasoning_tokens);
    }
}

/// Convert provider counters at the durable signed-integer boundary without
/// allowing malformed telemetry to wrap into negative SQLite values.
pub fn try_durable_token_usage(
    usage: TokenUsage,
) -> std::result::Result<quorum_core::token_usage::TokenUsage, &'static str> {
    Ok(quorum_core::token_usage::TokenUsage {
        uncached_input_tokens: i64::try_from(usage.uncached_input_tokens)
            .map_err(|_| "uncached_input_tokens exceeds i64::MAX")?,
        cached_input_tokens: i64::try_from(usage.cached_input_tokens)
            .map_err(|_| "cached_input_tokens exceeds i64::MAX")?,
        cache_write_input_tokens: i64::try_from(usage.cache_write_input_tokens)
            .map_err(|_| "cache_write_input_tokens exceeds i64::MAX")?,
        output_tokens: i64::try_from(usage.output_tokens)
            .map_err(|_| "output_tokens exceeds i64::MAX")?,
        reasoning_tokens: i64::try_from(usage.reasoning_tokens)
            .map_err(|_| "reasoning_tokens exceeds i64::MAX")?,
    })
}

/// Compatibility entry point for sites that do not hold a process instance.
/// Provider-specific raw parsing remains owned by the Claude adapter.
pub fn normalize_claude_line(raw: &str) -> Vec<AgentEvent> {
    AgentProc::normalize_line(raw).events
}

/// Compatibility entry point for sites that do not hold a process instance.
/// Provider-specific raw parsing remains owned by the Codex adapter.
pub fn normalize_codex_line(raw: &str) -> Vec<AgentEvent> {
    CodexProc::normalize_line(raw).events
}

/// Compatibility entry point for sites that do not hold a process instance.
/// Provider-specific raw parsing remains owned by the Grok adapter.
pub fn normalize_grok_line(raw: &str) -> Vec<AgentEvent> {
    GrokProc::normalize_line(raw).events
}

pub fn normalize_line(kind: AgentKind, raw: &str) -> Vec<AgentEvent> {
    match kind {
        AgentKind::Claude => normalize_claude_line(raw),
        AgentKind::Codex => normalize_codex_line(raw),
        AgentKind::Grok => normalize_grok_line(raw),
        // External records are built by the external adapter from the
        // operator-declared stream mapping; raw CLI lines decode to nothing.
        AgentKind::External => super::external_agent::normalize_line(raw).events,
    }
}

/// Compact tool label for live stats (matches existing `now_label` behavior).
pub(super) fn tool_summary(name: &str, input: &serde_json::Value) -> String {
    let snippet = match name {
        "Bash" => input
            .get("command")
            .and_then(|c| c.as_str())
            .map(|c| c.split_whitespace().take(3).collect::<Vec<_>>().join(" ")),
        "Read" | "Write" | "Edit" => input
            .get("file_path")
            .and_then(|p| p.as_str())
            .map(|p| p.rsplit('/').next().unwrap_or(p).to_string()),
        "Grep" => input
            .get("pattern")
            .and_then(|p| p.as_str())
            .map(|s| s.to_string()),
        "Glob" => input
            .get("pattern")
            .and_then(|p| p.as_str())
            .map(|s| s.to_string()),
        "Agent" => input
            .get("description")
            .and_then(|d| d.as_str())
            .map(|s| s.to_string()),
        _ => None,
    };
    match snippet {
        Some(s) => {
            let full = format!("{name}: {s}");
            truncate_label(&full, 24)
        }
        None => name.to_string(),
    }
}

fn truncate_label(s: &str, max: usize) -> String {
    if s.chars().count() <= max {
        s.to_string()
    } else {
        let t: String = s.chars().take(max - 1).collect();
        format!("{t}…")
    }
}

/// Provider env-capture tests print `gh_config=$GH_CONFIG_DIR`. Assert that a
/// launch saw a run-private directory rather than the ambient value, and that
/// the directory was removed once its process was reaped and dropped.
#[cfg(test)]
pub(crate) fn assert_run_private_gh_config(captured: &str, ambient: &str) {
    let dir = captured
        .lines()
        .find_map(|line| line.strip_prefix("gh_config="))
        .unwrap_or_else(|| panic!("no gh_config line: {captured}"));
    assert!(!dir.is_empty(), "GH_CONFIG_DIR unset: {captured}");
    assert_ne!(dir, ambient, "ambient GH_CONFIG_DIR leaked: {captured}");
    let name = Path::new(dir)
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or_default();
    assert!(
        name.starts_with("quorum-run-gh-config-"),
        "GH_CONFIG_DIR is not run-private: {captured}"
    );
    assert!(
        !Path::new(dir).exists(),
        "run-private GH_CONFIG_DIR outlived its process: {dir}"
    );
}

/// Runtime fixture for the clone-mode discovery boundary (sandboxed-workspace
/// implementation plan §13, "Enclosing repository" and "Restricted spawn"):
/// `worktree_base` sits inside a decoy repository whose `origin` names a decoy
/// slug, as the startup check would refuse. A provider stand-in records the
/// run's environment, `git rev-parse --show-toplevel`, and `quorum init`,
/// which resolves the repository (`paths::resolve_repo`) and writes the repo
/// skill only where `paths::git_toplevel` finds a checkout.
#[cfg(test)]
pub(crate) mod discovery_probe {
    use std::collections::BTreeMap;
    use std::path::{Path, PathBuf};

    pub(crate) const REPO: &str = "owner/name";
    pub(crate) const DECOY_REPO: &str = "decoy/decoy";

    pub(crate) struct Scene {
        root: tempfile::TempDir,
        pub(crate) decoy: PathBuf,
        pub(crate) worktree_base: PathBuf,
        pub(crate) empty: quorum_core::git::EmptyDir,
    }

    fn git(dir: &Path, args: &[&str]) {
        crate::serve::hostile_git::git(dir, args);
    }

    impl Scene {
        pub(crate) fn new() -> Self {
            let root = tempfile::tempdir().unwrap();
            let root_path = root.path().canonicalize().unwrap();
            let decoy = root_path.join("decoy");
            std::fs::create_dir(&decoy).unwrap();
            git(&decoy, &["init", "-q"]);
            git(
                &decoy,
                &[
                    "remote",
                    "add",
                    "origin",
                    &format!("git@github.com:{DECOY_REPO}.git"),
                ],
            );
            let worktree_base = decoy.join("worktrees");
            std::fs::create_dir(&worktree_base).unwrap();
            let state = root_path.join("state");
            std::fs::create_dir(&state).unwrap();
            let empty = quorum_core::git::EmptyDir::ensure(&state).unwrap();
            Self {
                root,
                decoy,
                worktree_base,
                empty,
            }
        }

        pub(crate) fn identity(&self) -> super::CloneRunIdentity<'_> {
            super::CloneRunIdentity {
                repo: REPO,
                empty: &self.empty,
            }
        }

        /// An exported tree: files, no `.git`.
        pub(crate) fn exported_tree(&self, name: &str) -> PathBuf {
            let tree = self.worktree_base.join(name);
            std::fs::create_dir(&tree).unwrap();
            std::fs::write(tree.join("README.md"), "exported\n").unwrap();
            tree
        }

        /// A writing role's self-contained clone.
        pub(crate) fn clone_workspace(&self, name: &str) -> PathBuf {
            let tree = self.exported_tree(name);
            git(&tree, &["init", "-q"]);
            tree
        }

        /// A provider stand-in for case `name`. It ignores its argv, reads at
        /// most the one initial turn line from stdin (Claude feeds one; Codex
        /// has none), and exits after recording; the `env` file appears last.
        pub(crate) fn probe(&self, name: &str) -> Probe {
            let dir = self.root.path().join(format!("probe-{name}"));
            std::fs::create_dir(&dir).unwrap();
            let quorum = crate::serve::collector::package_bin("quorum");
            let script = dir.join("provider");
            // Written by a child process, never through a descriptor this
            // process holds while other test threads fork (ETXTBSY).
            crate::serve::hostile_git::write_executable(
                &script,
                format!(
                    "#!/bin/sh\n\
                     out='{out}'\n\
                     IFS= read -r _turn || :\n\
                     git rev-parse --show-toplevel > \"$out/toplevel\" 2>/dev/null\n\
                     echo $? > \"$out/toplevel.code\"\n\
                     QUORUM_HOME=\"$out/home\" '{quorum}' init > \"$out/init.json\" 2> \"$out/init.err\"\n\
                     echo $? > \"$out/init.code\"\n\
                     env > \"$out/env.tmp\"\n\
                     mv \"$out/env.tmp\" \"$out/env\"\n",
                    out = dir.display(),
                    quorum = quorum.display(),
                ),
            );
            Probe { dir, script }
        }

        pub(crate) fn decoy_skill_written(&self) -> bool {
            self.decoy.join(".claude").exists()
        }
    }

    pub(crate) struct Probe {
        dir: PathBuf,
        pub(crate) script: PathBuf,
    }

    pub(crate) struct Report {
        pub(crate) env: BTreeMap<String, String>,
        /// `None` when `git rev-parse --show-toplevel` failed.
        pub(crate) toplevel: Option<PathBuf>,
        pub(crate) init_code: String,
        pub(crate) init: serde_json::Value,
        dir: PathBuf,
    }

    impl Report {
        /// The database path `quorum init` resolved for `repo`.
        pub(crate) fn db_for(&self, repo: &str) -> String {
            self.dir
                .join("home/repos")
                .join(repo.replace('/', "__"))
                .join("quorum.db")
                .display()
                .to_string()
        }
    }

    impl Probe {
        pub(crate) async fn report(&self) -> Report {
            let env_file = self.dir.join("env");
            tokio::time::timeout(std::time::Duration::from_secs(60), async {
                while !env_file.exists() {
                    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                }
            })
            .await
            .expect("the provider probe did not finish");
            let read = |name: &str| std::fs::read_to_string(self.dir.join(name)).unwrap();
            let env = read("env")
                .lines()
                .filter_map(|line| line.split_once('='))
                .map(|(key, value)| (key.to_string(), value.to_string()))
                .collect();
            let toplevel = (read("toplevel.code").trim() == "0")
                .then(|| PathBuf::from(read("toplevel").trim()));
            let init = serde_json::from_str(&read("init.json"))
                .unwrap_or_else(|_| serde_json::json!({ "stderr": read("init.err") }));
            Report {
                env,
                toplevel,
                init_code: read("init.code").trim().to_string(),
                init,
                dir: self.dir.clone(),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Spec environment that tries to hand a managed run ambient GitHub,
    /// Quorum-home and operator authority alongside its real run envelope.
    fn hostile_spec_environment() -> Vec<(&'static str, &'static str)> {
        vec![
            ("QUORUM_REPO", "owner/repo"),
            ("QUORUM_AGENT", "Keel-test"),
            ("QUORUM_RUN_ID", "run-capability"),
            ("QUORUM_AGENT_ENDPOINT", "/tmp/quorum-agent.sock"),
            ("QUORUM_AGENT_MCP_URL", "http://127.0.0.1:1/mcp"),
            ("GH_TOKEN", "ghp_ambient"),
            ("GITHUB_TOKEN", "ghp_ambient"),
            ("GH_ENTERPRISE_TOKEN", "ghp_ambient"),
            ("GITHUB_ENTERPRISE_TOKEN", "ghp_ambient"),
            ("QUORUM_HOME", "/ambient/quorum-home"),
            ("GH_CONFIG_DIR", "/ambient/gh-config"),
            ("GIT_CONFIG_GLOBAL", "/ambient/gitconfig"),
            (crate::orchestrator_mcp::TOKEN_ENV, "operator-token"),
        ]
    }

    fn env_map(pairs: &[(&str, &Path)]) -> impl Fn(&str) -> Option<std::ffi::OsString> + use<> {
        let map: std::collections::HashMap<String, std::ffi::OsString> = pairs
            .iter()
            .map(|(key, value)| (key.to_string(), value.as_os_str().to_owned()))
            .collect();
        move |name| map.get(name).cloned()
    }

    /// Run real `git` with the managed run environment applied over an
    /// ambient one that points at `ambient_home`'s config.
    async fn run_git(
        run_env: &ManagedRunEnv,
        ambient_home: &Path,
        args: &[&str],
    ) -> std::process::Output {
        let mut command = Command::new("git");
        command
            .args(args)
            .current_dir(ambient_home)
            .env("HOME", ambient_home)
            .env("XDG_CONFIG_HOME", ambient_home.join("xdg"))
            .env("GIT_CONFIG_GLOBAL", ambient_home.join(".gitconfig"))
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .env("GIT_CEILING_DIRECTORIES", ambient_home);
        run_env.apply(&mut command);
        command.output().await.unwrap()
    }

    async fn git_get(run_env: &ManagedRunEnv, ambient_home: &Path, key: &str) -> String {
        let output = run_git(run_env, ambient_home, &["config", "--global", "--get", key]).await;
        assert!(output.status.success(), "{key}: {output:?}");
        String::from_utf8(output.stdout)
            .unwrap()
            .trim_end()
            .to_string()
    }

    #[tokio::test]
    async fn managed_run_git_config_is_a_private_seeded_copy() {
        use std::os::unix::fs::PermissionsExt;

        let host = tempfile::tempdir().unwrap();
        let host_config = host.path().join("host-gitconfig");
        let original = b"[user]\n\tname = Host User\n\temail = host@example.com\n\
                         [credential]\n\thelper = store --file /tmp/host-creds\n";
        std::fs::write(&host_config, original).unwrap();
        let run_env = ManagedRunEnv::create_seeded_from(env_map(&[
            ("GIT_CONFIG_GLOBAL", &host_config),
            ("HOME", host.path()),
        ]))
        .unwrap();
        let run_file = run_env.git_config_file();

        // The ambient GIT_CONFIG_GLOBAL on the command (the host file) loses
        // to the run copy, which carries the host identity and helper.
        let ambient = tempfile::tempdir().unwrap();
        std::fs::write(
            ambient.path().join(".gitconfig"),
            b"[user]\n\tname = Ambient\n",
        )
        .unwrap();
        assert_eq!(
            git_get(&run_env, ambient.path(), "user.name").await,
            "Host User"
        );
        assert_eq!(
            git_get(&run_env, ambient.path(), "user.email").await,
            "host@example.com"
        );
        assert_eq!(
            git_get(&run_env, ambient.path(), "credential.helper").await,
            "store --file /tmp/host-creds"
        );

        let output = run_git(
            &run_env,
            ambient.path(),
            &["config", "--global", "user.name", "X"],
        )
        .await;
        assert!(output.status.success(), "{output:?}");
        assert_eq!(git_get(&run_env, ambient.path(), "user.name").await, "X");
        assert_eq!(std::fs::read(&host_config).unwrap(), original);
        assert_eq!(
            std::fs::read(ambient.path().join(".gitconfig")).unwrap(),
            b"[user]\n\tname = Ambient\n"
        );
        let copy = std::fs::read_to_string(&run_file).unwrap();
        assert!(copy.contains("name = X"), "{copy}");

        let file_mode = std::fs::metadata(&run_file).unwrap().permissions().mode();
        assert_eq!(file_mode & 0o777, 0o600, "run git config is not 0600");
        let dir_mode = std::fs::metadata(run_file.parent().unwrap())
            .unwrap()
            .permissions()
            .mode();
        assert_eq!(dir_mode & 0o777, 0o700, "run git config dir is not 0700");
        drop(run_env);
        assert!(!run_file.exists(), "run git config outlived its run");
        assert!(!run_file.parent().unwrap().exists());
    }

    #[tokio::test]
    async fn managed_run_git_config_reads_home_sources_and_keeps_includes_resolving() {
        let host = tempfile::tempdir().unwrap();
        let home = host.path();
        std::fs::create_dir_all(home.join("xdg/git")).unwrap();
        std::fs::create_dir_all(home.join("inc")).unwrap();
        std::fs::write(
            home.join("xdg/git/config"),
            b"[user]\n\temail = xdg@example.com\n\tname = Xdg Name\n",
        )
        .unwrap();
        std::fs::write(
            home.join(".gitconfig"),
            b"[user]\n\tname = Home Name\n\
              [include]\n\tpath = \"inc/creds\" ; relative to ~\n\
              [include] path = ~/inc/signing\n\
              [includeIf \"gitdir:./work/\"]\n\tpath = inc/work\n",
        )
        .unwrap();
        std::fs::write(home.join("inc/creds"), b"[credential]\n\thelper = cache\n").unwrap();
        std::fs::write(home.join("inc/signing"), b"[gpg]\n\tformat = ssh\n").unwrap();
        let run_env = ManagedRunEnv::create_seeded_from(env_map(&[
            ("HOME", home),
            ("XDG_CONFIG_HOME", &home.join("xdg")),
        ]))
        .unwrap();
        let copy = std::fs::read_to_string(run_env.git_config_file()).unwrap();
        let real_home = std::fs::canonicalize(home).unwrap();
        assert!(
            copy.contains(&format!("path = \"{}\"", home.join("inc/creds").display())),
            "{copy}"
        );
        assert!(
            copy.contains(&format!(
                "[includeIf \"gitdir:{}/work/\"]",
                real_home.display()
            )),
            "{copy}"
        );

        // A provider HOME/XDG remap (Grok's managed home) neither hides the
        // seeded identity nor breaks include resolution.
        let managed_home = tempfile::tempdir().unwrap();
        // Both XDG and ~/.gitconfig are loaded, ~/.gitconfig last.
        assert_eq!(
            git_get(&run_env, managed_home.path(), "user.email").await,
            "xdg@example.com"
        );
        assert_eq!(
            git_get(&run_env, managed_home.path(), "user.name").await,
            "Home Name"
        );
        let includes = |key: &'static str| {
            let run_env = &run_env;
            let cwd = managed_home.path().to_path_buf();
            async move {
                let output = run_git(
                    run_env,
                    &cwd,
                    &["config", "--global", "--includes", "--get", key],
                )
                .await;
                assert!(output.status.success(), "{key}: {output:?}");
                String::from_utf8(output.stdout)
                    .unwrap()
                    .trim_end()
                    .to_string()
            }
        };
        assert_eq!(includes("credential.helper").await, "cache");
        assert_eq!(includes("gpg.format").await, "ssh");
    }

    #[test]
    fn managed_run_git_config_missing_is_empty_and_unreadable_fails() {
        let home = tempfile::tempdir().unwrap();
        let run_env = ManagedRunEnv::create_seeded_from(env_map(&[("HOME", home.path())])).unwrap();
        assert_eq!(std::fs::read(run_env.git_config_file()).unwrap(), b"");

        // An unreadable source (here a directory) fails the spawn loudly.
        std::fs::create_dir(home.path().join(".gitconfig")).unwrap();
        let error = ManagedRunEnv::create_seeded_from(env_map(&[("HOME", home.path())]))
            .unwrap_err()
            .to_string();
        assert!(
            error.contains("cannot seed run-private git config"),
            "{error}"
        );
        let explicit = home.path().join(".gitconfig");
        assert!(
            ManagedRunEnv::create_seeded_from(env_map(&[("GIT_CONFIG_GLOBAL", &explicit)]))
                .is_err()
        );
        // Malformed config git itself would reject is refused too.
        let bad = home.path().join("bad");
        std::fs::write(&bad, b"[include \"unterminated\n").unwrap();
        assert!(
            ManagedRunEnv::create_seeded_from(env_map(&[("GIT_CONFIG_GLOBAL", &bad)])).is_err()
        );
    }

    #[test]
    fn git_config_include_rewrite_touches_only_location_dependent_paths() {
        let dirs = IncludeDirs {
            file_dir: Path::new("/h"),
            real_dir: Path::new("/real"),
            home: Some(Path::new("/home/u")),
        };
        let rewrite = |src: &str| {
            String::from_utf8(rewrite_git_config_includes(src.as_bytes(), &dirs).unwrap()).unwrap()
        };
        let untouched = "# c\n[user]\n\tname = a b ; c\n\tpath = rel\n[core]\n\tbare\n\
                         [include]\n\tpath = /abs\n\tpath = %(prefix)/x\n\tpath = ~other/x\n\
                         [includeIf \"onbranch:main\"]\n\tpath = /abs2\n\
                         [includeIf \"gitdir:/abs/\"]\n[includeIf \"gitdir:work/\"]\n\
                         [include.sub]\n\tpath = rel\n";
        assert_eq!(rewrite(untouched), untouched);
        assert_eq!(
            rewrite("[Include]\r\n\tPATH=a\\\"b # c\r\n[x]\n"),
            "[Include]\r\n\tPATH= \"/h/a\\\"b\"\r\n[x]\n"
        );
        assert_eq!(
            rewrite("[include]\n\tpath = ~/x\n\tpath = \"sp ace\"\n"),
            "[include]\n\tpath = \"/home/u/x\"\n\tpath = \"/h/sp ace\"\n"
        );
        assert_eq!(
            rewrite("[includeIf \"gitdir/i:~/w/\"] path = w\n[includeIf \"gitdir:./p\"]\n"),
            "[includeIf \"gitdir/i:/home/u/w/\"] path = \"/h/w\"\n[includeIf \"gitdir:/real/p\"]\n"
        );
        assert_eq!(
            rewrite("[include]\n\tpath = a\\\n b\n"),
            "[include]\n\tpath = \"/h/a b\"\n"
        );
        assert!(rewrite_git_config_includes(b"[include]\n\tpath = \"open\n", &dirs).is_err());
        assert!(rewrite_git_config_includes(b"[include]\n\t9 = x\n", &dirs).is_err());
    }

    #[tokio::test]
    async fn managed_run_env_strips_authority_and_pins_private_empty_gh_config() {
        use std::os::unix::fs::PermissionsExt;

        let run_env = ManagedRunEnv::create().unwrap();
        let gh_config = run_env.gh_config_dir().to_path_buf();
        let mut command = Command::new("/bin/sh");
        command.arg("-c").arg(
            "env; printf 'gh_config_entries=%s\\n' \"$(ls -A \"$GH_CONFIG_DIR\" | wc -l | tr -d ' ')\"",
        );
        for (key, value) in hostile_spec_environment() {
            command.env(key, value);
        }
        run_env.apply(&mut command);
        let output = command.output().await.unwrap();
        assert!(output.status.success());
        let stdout = String::from_utf8(output.stdout).unwrap();
        let env: std::collections::HashMap<&str, &str> = stdout
            .lines()
            .filter_map(|line| line.split_once('='))
            .collect();

        for removed in MANAGED_RUN_REMOVED_ENV {
            assert!(!env.contains_key(removed), "{removed} reached the run");
        }
        assert_eq!(
            env.get("GH_CONFIG_DIR").copied(),
            gh_config.to_str(),
            "{stdout}"
        );
        assert_eq!(env.get("gh_config_entries").copied(), Some("0"), "{stdout}");
        assert_eq!(
            env.get("GIT_CONFIG_GLOBAL").copied(),
            run_env.git_config_file().to_str(),
            "{stdout}"
        );
        // The run envelope the HTTP/stdio agent MCP needs survives.
        assert_eq!(env.get("QUORUM_RUN_ID").copied(), Some("run-capability"));
        assert_eq!(
            env.get("QUORUM_AGENT_ENDPOINT").copied(),
            Some("/tmp/quorum-agent.sock")
        );
        assert_eq!(
            env.get("QUORUM_AGENT_MCP_URL").copied(),
            Some("http://127.0.0.1:1/mcp")
        );
        assert_eq!(env.get("QUORUM_REPO").copied(), Some("owner/repo"));
        assert_eq!(env.get("QUORUM_AGENT").copied(), Some("Keel-test"));

        let mode = std::fs::metadata(&gh_config).unwrap().permissions().mode();
        assert_eq!(mode & 0o077, 0, "GH_CONFIG_DIR is not owner-private");
        // Each run gets its own directory, removed with the run.
        let other = ManagedRunEnv::create().unwrap();
        assert_ne!(other.gh_config_dir(), gh_config.as_path());
        drop(run_env);
        assert!(!gh_config.exists(), "GH_CONFIG_DIR outlived its run");
    }

    #[tokio::test]
    async fn managed_run_env_leaves_gh_not_logged_in() {
        let gh_available = std::process::Command::new("gh")
            .arg("--version")
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .status()
            .is_ok_and(|status| status.success());
        if !gh_available {
            eprintln!("skipping: `gh` is not on PATH");
            return;
        }
        let run_env = ManagedRunEnv::create().unwrap();
        let mut command = Command::new("gh");
        command.args(["auth", "status"]);
        for (key, value) in hostile_spec_environment() {
            command.env(key, value);
        }
        run_env.apply(&mut command);
        let output = command
            .stdin(std::process::Stdio::null())
            .output()
            .await
            .unwrap();
        let text = format!(
            "{}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(!output.status.success(), "gh reported a login: {text}");
        assert!(
            text.contains("not logged in"),
            "gh did not report not logged in: {text}"
        );
    }

    /// Run `script` under `/bin/sh` with `env` as the spec environment and
    /// `run_env` applied last, as every provider spawn path does.
    async fn sh_with_run_env(
        run_env: &ManagedRunEnv,
        env: &[(&str, &str)],
        script: &str,
    ) -> String {
        let mut command = Command::new("/bin/sh");
        command.arg("-c").arg(script);
        for (key, value) in env {
            command.env(key, value);
        }
        run_env.apply(&mut command);
        let output = command.output().await.unwrap();
        let stdout = String::from_utf8(output.stdout).unwrap();
        assert!(
            output.status.success(),
            "{stdout}{}",
            String::from_utf8_lossy(&output.stderr)
        );
        stdout
    }

    fn mode_of(path: &Path) -> u32 {
        use std::os::unix::fs::PermissionsExt;
        std::fs::symlink_metadata(path)
            .unwrap()
            .permissions()
            .mode()
            & 0o777
    }

    #[tokio::test]
    async fn managed_run_env_points_tmp_vars_at_private_scratch_removed_on_drop() {
        let run = uuid::Uuid::new_v4().to_string();
        let run_env = ManagedRunEnv::create().unwrap();
        // Spec/provider values are overridden: `apply` runs last.
        let stdout = sh_with_run_env(
            &run_env,
            &[
                ("QUORUM_RUN_ID", &run),
                ("TMPDIR", "/tmp"),
                ("TMP", "/tmp"),
                ("TEMP", "/tmp"),
            ],
            "printf '%s\\n%s\\n%s\\n' \"$TMPDIR\" \"$TMP\" \"$TEMP\"; \
             printf data > \"$TMPDIR/child-file\"",
        )
        .await;
        let lines: Vec<&str> = stdout.lines().collect();
        assert_eq!(lines.len(), 3, "{stdout}");
        assert!(lines.iter().all(|line| *line == lines[0]), "{stdout}");
        let scratch = PathBuf::from(lines[0]);
        assert_ne!(scratch, Path::new("/tmp"));
        assert_ne!(scratch, std::env::temp_dir());
        assert!(scratch.is_dir());
        assert_eq!(mode_of(&scratch), 0o700, "scratch is not owner-only");
        assert_ne!(scratch, run_env.gh_config_dir());
        assert!(!scratch.starts_with(run_env.gh_config_dir()));
        assert!(!run_env.git_config_file().starts_with(&scratch));
        assert_eq!(std::fs::read(scratch.join("child-file")).unwrap(), b"data");

        drop(run_env);
        assert!(!scratch.exists(), "run scratch outlived its run");
    }

    /// Codex, Grok and external runs respawn a process (and `ManagedRunEnv`)
    /// per turn under the same run capability; the next turn's process is
    /// launched before the previous one is released (`feed_worker_turn`).
    #[tokio::test]
    async fn managed_run_env_scratch_spans_the_run_not_the_process() {
        let run = uuid::Uuid::new_v4().to_string();
        let other_run = uuid::Uuid::new_v4().to_string();
        let print_and_write = "printf '%s' \"$TMPDIR\"; printf turn1 > \"$TMPDIR/carried\"";
        let print = "printf '%s' \"$TMPDIR\"";

        let first_turn = ManagedRunEnv::create().unwrap();
        let scratch = PathBuf::from(
            sh_with_run_env(&first_turn, &[("QUORUM_RUN_ID", &run)], print_and_write).await,
        );
        let second_turn = ManagedRunEnv::create().unwrap();
        let read_back = sh_with_run_env(
            &second_turn,
            &[("QUORUM_RUN_ID", &run)],
            "printf '%s|' \"$TMPDIR\"; cat \"$TMPDIR/carried\"",
        )
        .await;
        assert_eq!(read_back, format!("{}|turn1", scratch.display()));

        // Another run, and a launch without a capability, never share it.
        let other = ManagedRunEnv::create().unwrap();
        let other_scratch =
            PathBuf::from(sh_with_run_env(&other, &[("QUORUM_RUN_ID", &other_run)], print).await);
        let anonymous = ManagedRunEnv::create().unwrap();
        let anonymous_scratch = PathBuf::from(sh_with_run_env(&anonymous, &[], print).await);
        assert_ne!(other_scratch, scratch);
        assert_ne!(anonymous_scratch, scratch);
        assert_ne!(anonymous_scratch, other_scratch);

        // Releasing the previous turn's process keeps the run's directory.
        drop(first_turn);
        assert!(scratch.join("carried").is_file());
        assert_eq!(mode_of(&scratch), 0o700);
        // The last holder of the run removes it; a later launch under the
        // same capability starts from a fresh directory.
        drop(second_turn);
        assert!(!scratch.exists(), "run scratch outlived its run");
        let later = ManagedRunEnv::create().unwrap();
        let later_scratch =
            PathBuf::from(sh_with_run_env(&later, &[("QUORUM_RUN_ID", &run)], print).await);
        assert_ne!(later_scratch, scratch);
        assert!(other_scratch.is_dir() && anonymous_scratch.is_dir());
        drop((other, anonymous, later));
        assert!(!other_scratch.exists() && !anonymous_scratch.exists());
        assert!(!later_scratch.exists());
    }

    #[tokio::test]
    async fn managed_run_env_creates_every_run_dir_inside_the_registered_parent() {
        let parent = tempfile::tempdir().unwrap();
        let run_env = ManagedRunEnv::create_in(Some(parent.path()), env_map(&[])).unwrap();
        let scratch =
            PathBuf::from(sh_with_run_env(&run_env, &[], "printf '%s' \"$TMPDIR\"").await);
        let gh_config = run_env.gh_config_dir().to_path_buf();
        let git_config = run_env.git_config_file().parent().unwrap().to_path_buf();
        for dir in [&scratch, &gh_config, &git_config] {
            assert_eq!(dir.parent(), Some(parent.path()), "{}", dir.display());
            assert_eq!(mode_of(dir), 0o700, "{}", dir.display());
        }
        drop(run_env);
        assert_eq!(std::fs::read_dir(parent.path()).unwrap().count(), 0);
    }

    /// Real-binary boundary: the provider child resolves its temp dir from
    /// `TMPDIR` and writes there; ending the run removes the directory.
    #[tokio::test]
    async fn fake_agent_writes_into_run_scratch_removed_when_the_run_ends() {
        let fake = crate::serve::collector::package_bin("fake-agent");
        let fake = fake.to_str().unwrap().to_string();
        let worktree = tempfile::tempdir().unwrap();
        let reports = tempfile::tempdir().unwrap();
        let report = reports.path().join("probe-path");
        let environment = vec![(
            "FAKE_AGENT_TMPDIR_PROBE".to_string(),
            report.to_str().unwrap().to_string(),
        )];
        let proc = RunnerProc::launch(
            &LaunchRequest {
                workspace: RunWorkspace::LINKED_WORKTREE,
                runner: AgentKind::Claude,
                model: "claude-sonnet-5",
                effort: "high",
                worktree: worktree.path(),
                prompt: "write scratch",
                environment: &environment,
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
        .unwrap();
        let probe = tokio::time::timeout(std::time::Duration::from_secs(30), async {
            loop {
                if let Ok(path) = std::fs::read_to_string(&report) {
                    return PathBuf::from(path);
                }
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("fake_agent did not report its TMPDIR probe");
        assert_eq!(std::fs::read(&probe).unwrap(), b"probe");
        let scratch = probe.parent().unwrap().to_path_buf();
        assert_ne!(scratch, std::env::temp_dir());
        assert!(
            scratch
                .file_name()
                .unwrap()
                .to_str()
                .unwrap()
                .starts_with("quorum-run-tmp-"),
            "{}",
            scratch.display()
        );
        assert_eq!(mode_of(&scratch), 0o700);

        proc.kill_and_reap().await;
        assert!(!scratch.exists(), "run scratch outlived its run");
    }

    fn managed_environment() -> Vec<(String, String)> {
        vec![
            ("QUORUM_REPO".into(), "owner/repo".into()),
            ("QUORUM_AGENT".into(), "Keel-test".into()),
            ("QUORUM_RUN_ID".into(), "run-capability".into()),
            (
                "QUORUM_AGENT_ENDPOINT".into(),
                "/tmp/quorum-agent.sock".into(),
            ),
        ]
    }

    fn mcp_request<'a>(mode: LaunchMode, environment: &'a [(String, String)]) -> LaunchRequest<'a> {
        LaunchRequest {
            workspace: RunWorkspace::LINKED_WORKTREE,
            runner: AgentKind::Codex,
            model: "gpt-5.6-terra",
            effort: "high",
            worktree: std::path::Path::new("/tmp/worktree"),
            prompt: "exact pending turn",
            environment,
            mode,
            continuation_id: Some("provider-issued-thread"),
            managed: None,
        }
    }

    #[test]
    fn agent_mcp_registration_requires_normal_managed_run_authority() {
        let environment = managed_environment();

        assert_eq!(
            mcp_request(LaunchMode::Normal, &environment).agent_mcp_server(),
            Some(AGENT_MCP_SERVER)
        );
        assert_eq!(
            mcp_request(LaunchMode::Restricted, &environment).agent_mcp_server(),
            None,
            "restricted roles remain isolated even if authority is accidentally supplied"
        );
        for missing in [
            "QUORUM_REPO",
            "QUORUM_AGENT",
            "QUORUM_RUN_ID",
            "QUORUM_AGENT_ENDPOINT",
        ] {
            let incomplete: Vec<_> = environment
                .iter()
                .filter(|(key, _)| key != missing)
                .cloned()
                .collect();
            assert_eq!(
                mcp_request(LaunchMode::Normal, &incomplete).agent_mcp_server(),
                None,
                "missing {missing} must suppress registration"
            );
        }
        assert_eq!(AGENT_MCP_SERVER.command, "quorum");
        assert_eq!(AGENT_MCP_SERVER.args, ["agent-mcp"]);
        assert_eq!(
            AGENT_MCP_SERVER.env_vars,
            [
                "QUORUM_REPO",
                "QUORUM_AGENT",
                "QUORUM_RUN_ID",
                "QUORUM_AGENT_ENDPOINT",
            ]
        );
        let command_surface = format!(
            "{} {} {}",
            AGENT_MCP_SERVER.command,
            AGENT_MCP_SERVER.args.join(" "),
            AGENT_MCP_SERVER.env_vars.join(" ")
        );
        for forbidden in [".sqlite", "GH_TOKEN", "GITHUB_TOKEN", "ghp_"] {
            assert!(!command_surface.contains(forbidden), "{command_surface}");
        }
    }

    /// A provider stand-in that proves whether it ever executed.
    #[cfg(unix)]
    fn marker_runner(dir: &std::path::Path) -> (std::path::PathBuf, std::path::PathBuf) {
        let marker = dir.join("provider-ran");
        let runner = dir.join("provider");
        crate::test_exec::write_executable(
            &runner,
            format!("#!/bin/sh\ntouch '{}'\nexit 0\n", marker.display()),
        );
        (runner, marker)
    }

    fn agent_mcp_launch_errors(db_path: &std::path::Path) -> Vec<String> {
        let conn = quorum_core::db::open(db_path).unwrap();
        let mut statement = conn
            .prepare("SELECT detail FROM errors WHERE source = 'agent_mcp_launch' ORDER BY id")
            .unwrap();
        statement
            .query_map([], |row| row.get(0))
            .unwrap()
            .collect::<rusqlite::Result<Vec<String>>>()
            .unwrap()
    }

    fn assert_agent_mcp_refusal(failure: &RunnerFailure, names: &[&str]) {
        assert_eq!(failure.disposition(), FailureDisposition::NonFailover);
        assert_eq!(failure.kind(), std::io::ErrorKind::InvalidInput);
        assert!(
            failure
                .detail()
                .starts_with("agent MCP launch check failed: "),
            "{failure}"
        );
        for name in names {
            assert!(failure.detail().contains(name), "{name}: {failure}");
        }
    }

    /// Missing endpoint, bearer, or (Claude) listener URL: every launch entry
    /// point refuses before any provider process exists, with a classified
    /// failure and one `errors` row per refusal.
    #[cfg(unix)]
    #[tokio::test]
    async fn managed_launch_without_agent_mcp_wiring_fails_before_spawning() {
        let dir = tempfile::tempdir().unwrap();
        let (provider, marker) = marker_runner(dir.path());
        let db_path = dir.path().join("quorum.db");
        let config = AdapterConfig {
            executable: provider.to_str(),
            claude_bare: true,
            claude_allowed_tools: "Bash,Read",
            codex_sandbox: "danger-full-access",
            grok: Default::default(),
            external: None,
        };
        let mut complete_claude = managed_environment();
        complete_claude.push((AGENT_MCP_URL_ENV.into(), "http://127.0.0.1:4100/mcp".into()));
        let without = |environment: &[(String, String)], name: &str| -> Vec<(String, String)> {
            environment
                .iter()
                .filter(|(key, _)| key != name)
                .cloned()
                .collect()
        };
        let cases = [
            (
                "gpt-5.6-terra",
                AgentMcpRole::Worker,
                without(&managed_environment(), "QUORUM_AGENT_ENDPOINT"),
                "QUORUM_AGENT_ENDPOINT",
            ),
            (
                "claude-sonnet-5",
                AgentMcpRole::Reviewer,
                without(&complete_claude, "QUORUM_AGENT_ENDPOINT"),
                "QUORUM_AGENT_ENDPOINT",
            ),
            (
                "claude-sonnet-5",
                AgentMcpRole::Worker,
                without(&complete_claude, AGENT_MCP_URL_ENV),
                AGENT_MCP_URL_ENV,
            ),
            (
                "gpt-5.6-terra",
                AgentMcpRole::Reviewer,
                without(&managed_environment(), "QUORUM_RUN_ID"),
                "QUORUM_RUN_ID",
            ),
        ];
        for (index, (model, role, environment, missing)) in cases.iter().enumerate() {
            let request = LaunchRequest {
                workspace: RunWorkspace::LINKED_WORKTREE,
                runner: AgentKind::for_model(model).unwrap(),
                model,
                effort: "high",
                worktree: dir.path(),
                prompt: "exact pending turn",
                environment,
                mode: LaunchMode::Normal,
                continuation_id: None,
                managed: Some(ManagedLaunch {
                    role: *role,
                    db_path: &db_path,
                }),
            };
            let failure = match RunnerProc::launch(&request, &config).await {
                Ok(_) => panic!("{model} {role} launched without {missing}"),
                Err(failure) => failure,
            };
            assert_agent_mcp_refusal(&failure, &[missing, role.as_str()]);
            let failure = match RunnerProc::launch_gated(&request, &config).await {
                Ok(_) => panic!("gated {model} {role} launched without {missing}"),
                Err(failure) => failure,
            };
            assert_agent_mcp_refusal(&failure, &[missing]);
            let recorded = agent_mcp_launch_errors(&db_path);
            assert_eq!(recorded.len(), 2 * (index + 1), "{recorded:?}");
            assert!(recorded.last().unwrap().contains(missing), "{recorded:?}");
        }
        assert!(
            !marker.exists(),
            "no provider may run without its MCP tools"
        );
    }

    /// A capability-bearing launch that declares no managed role cannot skip
    /// the check, and a managed role cannot be launched restricted.
    #[cfg(unix)]
    #[tokio::test]
    async fn capability_launch_without_declared_role_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let (provider, marker) = marker_runner(dir.path());
        let db_path = dir.path().join("quorum.db");
        let config = AdapterConfig {
            executable: provider.to_str(),
            claude_bare: true,
            claude_allowed_tools: "",
            codex_sandbox: "read-only",
            grok: Default::default(),
            external: None,
        };
        let environment = managed_environment();
        let undeclared = mcp_request(LaunchMode::Normal, &environment);
        let failure = match RunnerProc::launch(&undeclared, &config).await {
            Ok(_) => panic!("capability launch without a declared role spawned"),
            Err(failure) => failure,
        };
        assert_agent_mcp_refusal(&failure, &["QUORUM_RUN_ID", "declares no managed role"]);

        let mut restricted = mcp_request(LaunchMode::Restricted, &environment);
        restricted.managed = Some(ManagedLaunch {
            role: AgentMcpRole::Worker,
            db_path: &db_path,
        });
        let failure = match RunnerProc::launch(&restricted, &config).await {
            Ok(_) => panic!("managed worker launched restricted"),
            Err(failure) => failure,
        };
        assert_agent_mcp_refusal(&failure, &["restricted mode"]);
        assert_eq!(agent_mcp_launch_errors(&db_path).len(), 1);
        assert!(
            !marker.exists(),
            "no provider may run without its MCP tools"
        );
    }

    /// Every role's required tools are advertised in every phase it reaches,
    /// on every provider: complete wiring passes the check.
    #[test]
    fn complete_wiring_offers_every_role_required_tool() {
        let mut environment = managed_environment();
        environment.push((AGENT_MCP_URL_ENV.into(), "http://127.0.0.1:4100/mcp".into()));
        for kind in [AgentKind::Claude, AgentKind::Codex, AgentKind::Grok] {
            for role in [
                AgentMcpRole::Worker,
                AgentMcpRole::Reviewer,
                AgentMcpRole::Planner,
            ] {
                check_agent_mcp_wiring(
                    kind,
                    role,
                    &environment,
                    crate::agent_mcp::advertised_tool_names,
                )
                .unwrap_or_else(|failure| panic!("{kind} {role}: {failure}"));
            }
        }
    }

    /// A role-required tool missing from any phase the role can reach is a
    /// classified refusal naming the tool and phase.
    #[test]
    fn missing_role_required_tool_is_a_classified_refusal() {
        use crate::agent_mcp::RunPhase;
        let environment = managed_environment();
        let without = |phase: RunPhase, dropped: RunPhase, tool: &'static str| {
            let mut offered = crate::agent_mcp::advertised_tool_names(phase);
            if phase == dropped {
                offered.retain(|name| name != tool);
            }
            offered
        };
        for (role, dropped, tool, phase_name) in [
            (
                AgentMcpRole::Worker,
                RunPhase::ReworkWorker,
                "submit_work",
                "rework-worker",
            ),
            (
                AgentMcpRole::Worker,
                RunPhase::InitialWorker,
                "react",
                "initial-worker",
            ),
            (
                AgentMcpRole::Reviewer,
                RunPhase::Reviewer,
                "alert_owner",
                "reviewer",
            ),
            (
                AgentMcpRole::Reviewer,
                RunPhase::Reviewer,
                "pull_request_review_write",
                "reviewer",
            ),
            (
                AgentMcpRole::Planner,
                RunPhase::Planner,
                "submit_plan",
                "planner",
            ),
        ] {
            let failure = check_agent_mcp_wiring(AgentKind::Codex, role, &environment, |phase| {
                without(phase, dropped, tool)
            })
            .expect_err("a missing role-required tool must refuse the launch");
            assert_agent_mcp_refusal(&failure, &[tool, phase_name, role.as_str()]);
        }
    }

    #[test]
    fn durable_token_conversion_rejects_every_overflowing_bucket() {
        let maximum = TokenUsage {
            input_tokens: u64::MAX,
            uncached_input_tokens: i64::MAX as u64,
            cached_input_tokens: i64::MAX as u64,
            cache_write_input_tokens: i64::MAX as u64,
            output_tokens: i64::MAX as u64,
            reasoning_tokens: i64::MAX as u64,
        };
        assert_eq!(
            try_durable_token_usage(maximum).unwrap(),
            quorum_core::token_usage::TokenUsage {
                uncached_input_tokens: i64::MAX,
                cached_input_tokens: i64::MAX,
                cache_write_input_tokens: i64::MAX,
                output_tokens: i64::MAX,
                reasoning_tokens: i64::MAX,
            }
        );

        for (error, overflow) in [
            (
                "uncached_input_tokens exceeds i64::MAX",
                TokenUsage {
                    uncached_input_tokens: i64::MAX as u64 + 1,
                    ..Default::default()
                },
            ),
            (
                "cached_input_tokens exceeds i64::MAX",
                TokenUsage {
                    cached_input_tokens: i64::MAX as u64 + 1,
                    ..Default::default()
                },
            ),
            (
                "cache_write_input_tokens exceeds i64::MAX",
                TokenUsage {
                    cache_write_input_tokens: i64::MAX as u64 + 1,
                    ..Default::default()
                },
            ),
            (
                "output_tokens exceeds i64::MAX",
                TokenUsage {
                    output_tokens: i64::MAX as u64 + 1,
                    ..Default::default()
                },
            ),
            (
                "reasoning_tokens exceeds i64::MAX",
                TokenUsage {
                    reasoning_tokens: i64::MAX as u64 + 1,
                    ..Default::default()
                },
            ),
        ] {
            assert_eq!(try_durable_token_usage(overflow), Err(error));
        }
    }

    #[cfg(unix)]
    fn recording_runner(dir: &std::path::Path) -> std::path::PathBuf {
        let runner = dir.join("recording-runner");
        let args = dir.join("args.log");
        let turn = dir.join("turn.log");
        let environment = dir.join("environment.log");
        let grok_config = dir.join("grok-config.log");
        let grok_sandbox = dir.join("grok-sandbox.log");
        let grok_overlay = dir.join("grok-overlay.log");
        crate::test_exec::write_executable(
            &runner,
            format!(
                "#!/bin/sh\n\
                 for arg in \"$@\"; do printf '<%s>\\n' \"$arg\"; done > '{}'\n\
                 printf '%s\\n' \"$QUORUM_ADAPTER_TEST\" > '{}'\n\
                 if [ -n \"$GROK_HOME\" ] && [ -f \"$GROK_HOME/config.toml\" ]; then\n\
                   cp \"$GROK_HOME/config.toml\" '{}'\n\
                 else\n\
                   : > '{}'\n\
                 fi\n\
                 if [ -n \"$GROK_HOME\" ] && [ -f \"$GROK_HOME/sandbox.toml\" ]; then\n\
                   cp \"$GROK_HOME/sandbox.toml\" '{}'\n\
                 else\n\
                   : > '{}'\n\
                 fi\n\
                 printf '%s\\n' \"${{GROK_CONFIG+x}}\" > '{}'\n\
                 if [ \"$1\" = '-p' ]; then\n\
                   IFS= read -r line\n\
                   printf '%s\\n' \"$line\" > '{}'\n\
                   printf '%s\\n' '{{\"type\":\"result\",\"result\":\"done\",\"is_error\":false}}'\n\
                 else\n\
                   printf '%s\\n' '{{\"type\":\"thread.started\",\"thread_id\":\"runner-thread\"}}'\n\
                   printf '%s\\n' '{{\"type\":\"turn.completed\"}}'\n\
                 fi\n",
                args.display(),
                environment.display(),
                grok_config.display(),
                grok_config.display(),
                grok_sandbox.display(),
                grok_sandbox.display(),
                grok_overlay.display(),
                turn.display(),
            ),
        );
        runner
    }

    #[cfg(unix)]
    async fn launch_recording_runner(
        request: &LaunchRequest<'_>,
        config: &AdapterConfig<'_>,
    ) -> RunnerProc {
        // `recording_runner` writes through `write_executable`, so no ETXTBSY
        // retry is needed here.
        RunnerProc::launch(request, config)
            .await
            .unwrap_or_else(|error| panic!("recording runner launch failed: {error}"))
    }

    #[cfg(unix)]
    async fn wait_for_file(path: &std::path::Path) {
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while !path.exists() {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("fixture did not create {}", path.display()));
    }

    #[cfg(unix)]
    async fn wait_for_exit(proc: &mut RunnerProc) -> std::process::ExitStatus {
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                if let Some(status) = proc.try_wait().unwrap() {
                    return status;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("gated wrapper did not exit")
    }

    #[cfg(unix)]
    fn gate_config<'a>(executable: &'a str) -> AdapterConfig<'a> {
        AdapterConfig {
            executable: Some(executable),
            claude_bare: true,
            claude_allowed_tools: "Bash,Read",
            codex_sandbox: "danger-full-access",
            grok: Default::default(),
            external: None,
        }
    }

    /// The gate starts a real process-group leader, but its provider argv,
    /// environment, and deferred Claude stdin do not become observable until
    /// the daemon-owned release handle writes its one allowed token.
    #[cfg(unix)]
    #[tokio::test]
    async fn gated_claude_launch_defers_provider_argv_environment_and_prompt() {
        let dir = tempfile::tempdir().unwrap();
        let runner = recording_runner(dir.path());
        let environment = vec![("QUORUM_ADAPTER_TEST".into(), "gated-claude-env".into())];
        let request = LaunchRequest {
            workspace: RunWorkspace::LINKED_WORKTREE,
            runner: AgentKind::Claude,
            model: "claude-sonnet-5",
            effort: "high",
            worktree: dir.path(),
            prompt: "deferred Claude prompt",
            environment: &environment,
            mode: LaunchMode::Normal,
            continuation_id: None,
            managed: None,
        };

        let (proc, gate) =
            RunnerProc::launch_gated(&request, &gate_config(runner.to_str().unwrap()))
                .await
                .expect("spawn gated Claude wrapper");
        assert!(
            proc.pid().is_some(),
            "wrapper PID is available before release"
        );
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        for name in ["args.log", "environment.log", "turn.log"] {
            assert!(
                !dir.path().join(name).exists(),
                "provider ran before gate release: {name}"
            );
        }

        let proc = gate.release(proc).await.expect("release gated Claude");
        wait_for_file(&dir.path().join("turn.log")).await;
        let args = std::fs::read_to_string(dir.path().join("args.log")).unwrap();
        let argv: Vec<_> = args
            .lines()
            .map(|arg| {
                arg.strip_prefix('<')
                    .and_then(|arg| arg.strip_suffix('>'))
                    .expect("recorded argv shape")
            })
            .collect();
        let session_flag = argv
            .iter()
            .position(|arg| *arg == "--session-id")
            .expect("Claude session argument");
        let session_id = argv[session_flag + 1];
        assert!(uuid::Uuid::parse_str(session_id).is_ok(), "{args}");
        assert_eq!(
            argv,
            vec![
                "-p",
                "--input-format",
                "stream-json",
                "--output-format",
                "stream-json",
                "--verbose",
                "--model",
                "claude-sonnet-5",
                "--effort",
                "high",
                "--session-id",
                session_id,
                "--add-dir",
                dir.path().to_str().unwrap(),
                "--permission-mode",
                "dontAsk",
                "--allowedTools",
                "Bash,Read",
                "--bare",
            ],
            "gated launch must preserve the exact Claude argv"
        );
        assert_eq!(
            std::fs::read_to_string(dir.path().join("environment.log"))
                .unwrap()
                .trim(),
            "gated-claude-env"
        );
        let turn: serde_json::Value = serde_json::from_str(
            std::fs::read_to_string(dir.path().join("turn.log"))
                .unwrap()
                .trim(),
        )
        .unwrap();
        assert_eq!(turn["message"]["content"], "deferred Claude prompt");
        proc.kill_and_reap().await;
    }

    /// Dropping the only writer models daemon death at the crash boundary. The
    /// shell wrapper must observe EOF and exit without `exec`ing any provider.
    #[cfg(unix)]
    #[tokio::test]
    async fn unreleased_gated_launch_exits_without_running_each_provider() {
        for (model, continuation_id) in [
            ("claude-sonnet-5", None),
            ("gpt-5.6-terra", None),
            (super::super::grok_agent::DEFAULT_MODEL, None),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let runner = recording_runner(dir.path());
            let environment = vec![("QUORUM_ADAPTER_TEST".into(), "must-not-run".into())];
            let request = LaunchRequest {
                workspace: RunWorkspace::LINKED_WORKTREE,
                runner: AgentKind::for_model(model).unwrap(),
                model,
                effort: "high",
                worktree: dir.path(),
                prompt: "provider must not run",
                environment: &environment,
                mode: LaunchMode::Normal,
                continuation_id,
                managed: None,
            };
            let (mut proc, gate) =
                RunnerProc::launch_gated(&request, &gate_config(runner.to_str().unwrap()))
                    .await
                    .unwrap_or_else(|error| panic!("spawn gated {model}: {error}"));
            assert!(proc.pid().is_some(), "{model} wrapper has no PID");
            assert_eq!(
                proc.pid(),
                Some(proc.process_group_id()),
                "{model} wrapper is not its process-group leader"
            );
            assert_eq!(
                unsafe { libc::killpg(proc.process_group_id(), 0) },
                0,
                "{model} wrapper process group is not killable"
            );
            drop(gate);
            assert!(wait_for_exit(&mut proc).await.success(), "{model}");
            assert!(
                !dir.path().join("args.log").exists(),
                "{model} provider ran after gate EOF"
            );
            proc.kill_and_reap().await;
        }
    }

    /// Each adapter reaches its provider command once after release. This
    /// checks the shared wrapper without depending on provider protocol
    /// parsing: the marker is written by the executable itself.
    #[cfg(unix)]
    #[tokio::test]
    async fn releasing_gated_launch_executes_each_provider_exactly_once() {
        for model in [
            "claude-sonnet-5",
            "gpt-5.6-terra",
            super::super::grok_agent::DEFAULT_MODEL,
        ] {
            let dir = tempfile::tempdir().unwrap();
            let marker = dir.path().join("provider-started");
            let runner = dir.path().join("marker-runner");
            crate::test_exec::write_executable(
                &runner,
                format!(
                    "#!/bin/sh\nprintf started >> '{}'\nif [ \"$1\" = '-p' ]; then IFS= read -r _ || true; fi\n",
                    marker.display()
                ),
            );
            let environment = Vec::new();
            let request = LaunchRequest {
                workspace: RunWorkspace::LINKED_WORKTREE,
                runner: AgentKind::for_model(model).unwrap(),
                model,
                effort: "high",
                worktree: dir.path(),
                prompt: "one execution",
                environment: &environment,
                mode: LaunchMode::Normal,
                continuation_id: None,
                managed: None,
            };
            let (proc, gate) =
                RunnerProc::launch_gated(&request, &gate_config(runner.to_str().unwrap()))
                    .await
                    .unwrap_or_else(|error| panic!("spawn gated {model}: {error}"));
            assert!(!marker.exists(), "{model} ran before release");
            let mut proc = gate
                .release(proc)
                .await
                .unwrap_or_else(|error| panic!("release gated {model}: {error}"));
            assert!(wait_for_exit(&mut proc).await.success(), "{model}");
            assert_eq!(
                std::fs::read_to_string(&marker).unwrap().lines().count(),
                1,
                "{model} provider execution count"
            );
            proc.kill_and_reap().await;
        }
    }

    /// Two same-provider gated launches must not be cross-releasable. The
    /// `AgentKind` check alone cannot tell them apart, so the pgid binding is
    /// the only signal that prevents `gate_a.release(proc_b)` from executing
    /// wrapper A's provider while handing wrapper B back to the daemon.
    #[cfg(unix)]
    #[tokio::test]
    async fn crossed_same_provider_gate_pair_rejects_release_and_kills_both_wrappers() {
        for model in [
            "claude-sonnet-5",
            "gpt-5.6-terra",
            super::super::grok_agent::DEFAULT_MODEL,
        ] {
            let dir = tempfile::tempdir().unwrap();
            let marker = dir.path().join("provider-started");
            let runner = dir.path().join("marker-runner");
            crate::test_exec::write_executable(
                &runner,
                format!(
                    "#!/bin/sh\nprintf started >> '{}'\nif [ \"$1\" = '-p' ]; then IFS= read -r _ || true; fi\n",
                    marker.display()
                ),
            );
            let environment = Vec::new();
            let cfg = gate_config(runner.to_str().unwrap());
            let make_request = || LaunchRequest {
                workspace: RunWorkspace::LINKED_WORKTREE,
                runner: AgentKind::for_model(model).unwrap(),
                model,
                effort: "high",
                worktree: dir.path(),
                prompt: "must not run",
                environment: &environment,
                mode: LaunchMode::Normal,
                continuation_id: None,
                managed: None,
            };

            let (proc_a, gate_a) = RunnerProc::launch_gated(&make_request(), &cfg)
                .await
                .unwrap_or_else(|error| panic!("spawn gated {model} A: {error}"));
            let (proc_b, gate_b) = RunnerProc::launch_gated(&make_request(), &cfg)
                .await
                .unwrap_or_else(|error| panic!("spawn gated {model} B: {error}"));

            let kind_a = proc_a.kind();
            let kind_b = proc_b.kind();
            let pgid_a = proc_a.process_group_id();
            let pgid_b = proc_b.process_group_id();
            assert_eq!(kind_a, kind_b, "{model}: same-provider pair required");
            assert_ne!(
                pgid_a, pgid_b,
                "{model}: each launch must own its own process group"
            );

            let err_a = gate_a
                .release(proc_b)
                .await
                .err()
                .unwrap_or_else(|| panic!("{model}: crossed release must fail"));
            assert!(
                err_a.detail().contains("process group"),
                "{model}: unexpected detail {}",
                err_a.detail()
            );
            let err_b = gate_b
                .release(proc_a)
                .await
                .err()
                .unwrap_or_else(|| panic!("{model}: reverse crossed release must fail"));
            assert!(
                err_b.detail().contains("process group"),
                "{model}: unexpected detail {}",
                err_b.detail()
            );

            // Wrapper shells that saw EOF may still be dying; give them a
            // bounded window to reach the scheduler before probing.
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
            for pgid in [pgid_a, pgid_b] {
                loop {
                    if unsafe { libc::killpg(pgid, 0) } == -1
                        && std::io::Error::last_os_error().raw_os_error() == Some(libc::ESRCH)
                    {
                        break;
                    }
                    assert!(
                        std::time::Instant::now() < deadline,
                        "{model}: process group {pgid} outlived rejected release"
                    );
                    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                }
            }

            assert!(
                !marker.exists(),
                "{model}: crossed release must not execute either provider"
            );
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn normal_launch_dispatches_to_each_explicit_adapter() {
        let claude_dir = tempfile::tempdir().unwrap();
        let claude_bin = recording_runner(claude_dir.path());
        let claude_environment = vec![("QUORUM_ADAPTER_TEST".into(), "claude-env".into())];
        let mut claude = launch_recording_runner(
            &LaunchRequest {
                workspace: RunWorkspace::LINKED_WORKTREE,
                runner: AgentKind::Claude,
                model: "claude-sonnet-5",
                effort: "high",
                worktree: claude_dir.path(),
                prompt: "claude prompt",
                environment: &claude_environment,
                mode: LaunchMode::Normal,
                continuation_id: None,
                managed: None,
            },
            &AdapterConfig {
                executable: claude_bin.to_str(),
                claude_bare: true,
                claude_allowed_tools: "Bash,Read",
                codex_sandbox: "danger-full-access",
                grok: Default::default(),
                external: None,
            },
        )
        .await;
        assert_eq!(claude.kind(), AgentKind::Claude);
        let _ = claude.next_raw_line().await;
        claude.kill_and_reap().await;
        let args = std::fs::read_to_string(claude_dir.path().join("args.log")).unwrap();
        assert!(args.contains("<--add-dir>"), "{args}");
        assert!(args.contains("<--bare>"), "{args}");
        assert!(args.contains("<Bash,Read>"), "{args}");
        assert!(!args.contains("<--safe-mode>"), "{args}");
        assert!(!args.contains("<--setting-sources>"), "{args}");
        assert!(!args.contains("<--append-system-prompt-file>"), "{args}");
        let argv: Vec<&str> = args.lines().collect();
        let session_flag = argv
            .iter()
            .position(|arg| *arg == "<--session-id>")
            .unwrap();
        let session_id = argv[session_flag + 1]
            .strip_prefix('<')
            .and_then(|value| value.strip_suffix('>'))
            .unwrap();
        assert!(uuid::Uuid::parse_str(session_id).is_ok(), "{args}");
        let turn = std::fs::read_to_string(claude_dir.path().join("turn.log")).unwrap();
        let turn: serde_json::Value = serde_json::from_str(turn.trim()).unwrap();
        assert_eq!(turn["message"]["content"], "claude prompt");
        assert_eq!(
            std::fs::read_to_string(claude_dir.path().join("environment.log"))
                .unwrap()
                .trim(),
            "claude-env"
        );

        let codex_dir = tempfile::tempdir().unwrap();
        let codex_bin = recording_runner(codex_dir.path());
        let codex_environment = vec![("QUORUM_ADAPTER_TEST".into(), "codex-env".into())];
        let mut codex = launch_recording_runner(
            &LaunchRequest {
                workspace: RunWorkspace::LINKED_WORKTREE,
                runner: AgentKind::Codex,
                model: "gpt-5.6-terra",
                effort: "medium",
                worktree: codex_dir.path(),
                prompt: "codex prompt",
                environment: &codex_environment,
                mode: LaunchMode::Normal,
                continuation_id: None,
                managed: None,
            },
            &AdapterConfig {
                executable: codex_bin.to_str(),
                claude_bare: false,
                claude_allowed_tools: "",
                codex_sandbox: "workspace-write",
                grok: Default::default(),
                external: None,
            },
        )
        .await;
        assert_eq!(codex.kind(), AgentKind::Codex);
        while codex.next_raw_line().await.is_some() {}
        codex.kill_and_reap().await;
        let args = std::fs::read_to_string(codex_dir.path().join("args.log")).unwrap();
        assert!(
            args.contains("<--dangerously-bypass-approvals-and-sandbox>"),
            "{args}"
        );
        assert!(args.contains("<workspace-write>"), "{args}");
        assert!(args.contains("<codex prompt>"), "{args}");
        assert_eq!(
            std::fs::read_to_string(codex_dir.path().join("environment.log"))
                .unwrap()
                .trim(),
            "codex-env"
        );

        for model in crate::serve::grok_agent::SUPPORTED_MODELS {
            let grok_dir = tempfile::tempdir().unwrap();
            let grok_bin = recording_runner(grok_dir.path());
            let grok_environment = vec![("QUORUM_ADAPTER_TEST".into(), "grok-env".into())];
            let mut grok = launch_recording_runner(
                &LaunchRequest {
                    workspace: RunWorkspace::LINKED_WORKTREE,
                    runner: AgentKind::for_model(model).unwrap(),
                    model,
                    effort: "high",
                    worktree: grok_dir.path(),
                    prompt: "grok prompt",
                    environment: &grok_environment,
                    mode: LaunchMode::Normal,
                    continuation_id: None,
                    managed: None,
                },
                &AdapterConfig {
                    executable: grok_bin.to_str(),
                    claude_bare: true,
                    claude_allowed_tools: "Bash,Read",
                    codex_sandbox: "danger-full-access",
                    grok: Default::default(),
                    external: None,
                },
            )
            .await;
            assert_eq!(grok.kind(), AgentKind::Grok);
            while grok.next_raw_line().await.is_some() {}
            grok.kill_and_reap().await;
            let args = std::fs::read_to_string(grok_dir.path().join("args.log")).unwrap();
            assert!(args.contains("<streaming-json>"), "{args}");
            assert!(args.contains(&format!("<{model}>")), "{args}");
            assert!(args.contains("<grok prompt>"), "{args}");
            assert!(!args.contains("<--bare>"), "{args}");
            assert!(!args.contains("<Bash,Read>"), "{args}");
            assert_eq!(
                std::fs::read_to_string(grok_dir.path().join("environment.log"))
                    .unwrap()
                    .trim(),
                "grok-env"
            );
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn managed_launches_inject_exact_provider_mcp_boundaries_and_pending_turns() {
        // Complete wiring launches unchanged and records no refusal.
        let error_dir = tempfile::tempdir().unwrap();
        let error_db = error_dir.path().join("quorum.db");
        let claude_dir = tempfile::tempdir().unwrap();
        let claude_bin = recording_runner(claude_dir.path());
        let mut claude_environment = managed_environment();
        claude_environment.push(("QUORUM_ADAPTER_TEST".into(), "managed-claude".into()));
        claude_environment.push((AGENT_MCP_URL_ENV.into(), "http://127.0.0.1:4100/mcp".into()));
        let claude_session = "00000000-0000-4000-8000-000000000042";
        let mut claude = launch_recording_runner(
            &LaunchRequest {
                workspace: RunWorkspace::LINKED_WORKTREE,
                runner: AgentKind::Claude,
                model: "claude-sonnet-5",
                effort: "high",
                worktree: claude_dir.path(),
                prompt: "exact claude pending turn",
                environment: &claude_environment,
                mode: LaunchMode::Normal,
                continuation_id: Some(claude_session),
                managed: Some(ManagedLaunch {
                    role: AgentMcpRole::Worker,
                    db_path: &error_db,
                }),
            },
            &AdapterConfig {
                executable: claude_bin.to_str(),
                claude_bare: true,
                claude_allowed_tools: "Bash,Read",
                codex_sandbox: "danger-full-access",
                grok: Default::default(),
                external: None,
            },
        )
        .await;
        while claude.next_raw_line().await.is_some() {}
        claude.kill_and_reap().await;
        let claude_args = std::fs::read_to_string(claude_dir.path().join("args.log")).unwrap();
        assert!(
            claude_args.contains(&format!("<{claude_session}>")),
            "{claude_args}"
        );
        assert!(claude_args.contains("<--mcp-config>"), "{claude_args}");
        assert!(
            claude_args.contains("<--strict-mcp-config>"),
            "{claude_args}"
        );
        assert!(
            claude_args.contains("<Bash,Read,mcp__quorum__*>"),
            "{claude_args}"
        );
        let config_line = claude_args
            .lines()
            .find(|line| line.contains("\"mcpServers\""))
            .expect("Claude MCP JSON argument");
        let config: serde_json::Value =
            serde_json::from_str(config_line.trim_matches(&['<', '>'][..])).unwrap();
        assert_eq!(
            config,
            serde_json::json!({
                "mcpServers": {
                    "quorum": {
                        "type": "http",
                        "url": "http://127.0.0.1:4100/mcp",
                        "headers": {"Authorization": "Bearer ${QUORUM_RUN_ID}"}
                    }
                }
            })
        );
        assert!(!claude_args.contains("agent-mcp"), "{claude_args}");
        assert!(!claude_args.contains("run-capability"), "{claude_args}");
        let turn = std::fs::read_to_string(claude_dir.path().join("turn.log")).unwrap();
        let turn: serde_json::Value = serde_json::from_str(turn.trim()).unwrap();
        assert_eq!(turn["message"]["content"], "exact claude pending turn");

        let codex_dir = tempfile::tempdir().unwrap();
        let codex_bin = recording_runner(codex_dir.path());
        let mut codex_environment = managed_environment();
        codex_environment.push(("QUORUM_ADAPTER_TEST".into(), "managed-codex".into()));
        let mut codex = launch_recording_runner(
            &LaunchRequest {
                workspace: RunWorkspace::LINKED_WORKTREE,
                runner: AgentKind::Codex,
                model: "gpt-5.6-terra",
                effort: "high",
                worktree: codex_dir.path(),
                prompt: "exact codex pending turn",
                environment: &codex_environment,
                mode: LaunchMode::Normal,
                continuation_id: Some("provider-issued-thread-42"),
                managed: Some(ManagedLaunch {
                    role: AgentMcpRole::Worker,
                    db_path: &error_db,
                }),
            },
            &AdapterConfig {
                executable: codex_bin.to_str(),
                claude_bare: false,
                claude_allowed_tools: "",
                codex_sandbox: "danger-full-access",
                grok: Default::default(),
                external: None,
            },
        )
        .await;
        while codex.next_raw_line().await.is_some() {}
        codex.kill_and_reap().await;
        let codex_args = std::fs::read_to_string(codex_dir.path().join("args.log")).unwrap();
        let codex_argv: Vec<_> = codex_args.lines().collect();
        assert_eq!(
            &codex_argv[..3],
            ["<exec>", "<resume>", "<provider-issued-thread-42>"]
        );
        assert!(
            codex_args.contains(
                r#"<mcp_servers.quorum={command="quorum",args=["agent-mcp"],env_vars=["QUORUM_REPO","QUORUM_AGENT","QUORUM_RUN_ID","QUORUM_AGENT_ENDPOINT"]}>"#
            ),
            "{codex_args}"
        );
        assert_eq!(
            codex_argv.last(),
            Some(&"<exact codex pending turn>"),
            "{codex_args}"
        );

        let grok_dir = tempfile::tempdir().unwrap();
        let grok_bin = recording_runner(grok_dir.path());
        let mut grok_environment = managed_environment();
        grok_environment.push(("QUORUM_ADAPTER_TEST".into(), "managed-grok".into()));
        let original_grok_home = grok_dir.path().join("original-grok-home");
        std::fs::create_dir_all(original_grok_home.join("sessions")).unwrap();
        std::fs::write(
            original_grok_home.join("config.toml"),
            "[models]\ndefault_reasoning_effort = \"high\"\n",
        )
        .unwrap();
        std::fs::write(
            original_grok_home
                .join("sessions")
                .join("persisted-session"),
            "provider-issued-grok-session-42",
        )
        .unwrap();
        grok_environment.push(("GROK_HOME".into(), original_grok_home.display().to_string()));
        let mut grok = launch_recording_runner(
            &LaunchRequest {
                workspace: RunWorkspace::LINKED_WORKTREE,
                runner: AgentKind::Grok,
                model: "grok-4.5",
                effort: "high",
                worktree: grok_dir.path(),
                prompt: "exact grok pending turn",
                environment: &grok_environment,
                mode: LaunchMode::Normal,
                continuation_id: Some("provider-issued-grok-session-42"),
                managed: Some(ManagedLaunch {
                    role: AgentMcpRole::Worker,
                    db_path: &error_db,
                }),
            },
            &AdapterConfig {
                executable: grok_bin.to_str(),
                claude_bare: false,
                claude_allowed_tools: "",
                codex_sandbox: "danger-full-access",
                grok: crate::serve::grok_agent::GrokAdapterConfig {
                    sandbox: "workspace",
                    permission_mode: crate::serve::grok_agent::DEFAULT_PERMISSION_MODE,
                    max_turns: crate::serve::grok_agent::DEFAULT_MAX_TURNS,
                },
                external: None,
            },
        )
        .await;
        while grok.next_raw_line().await.is_some() {}
        grok.kill_and_reap().await;
        let grok_args = std::fs::read_to_string(grok_dir.path().join("args.log")).unwrap();
        assert!(
            grok_args.starts_with("<--resume>\n<provider-issued-grok-session-42>"),
            "{grok_args}"
        );
        assert!(
            grok_args.contains("<exact grok pending turn>"),
            "{grok_args}"
        );
        assert!(grok_args.contains("<--no-leader>"), "{grok_args}");
        assert!(
            grok_args.contains("<--sandbox>\n<quorum_managed_workspace>"),
            "{grok_args}"
        );
        let grok_config = std::fs::read_to_string(grok_dir.path().join("grok-config.log")).unwrap();
        let grok_config: toml::Value = toml::from_str(&grok_config).unwrap();
        assert_eq!(
            grok_config["mcp_servers"]["quorum"]["command"].as_str(),
            Some("quorum")
        );
        assert_eq!(
            grok_config["mcp_servers"]["quorum"]["args"]
                .as_array()
                .unwrap(),
            &[toml::Value::String("agent-mcp".into())]
        );
        assert_eq!(
            grok_config["models"]["default_reasoning_effort"].as_str(),
            Some("high"),
            "the invocation-local layer must retain the operator config"
        );
        assert_eq!(
            std::fs::read_to_string(grok_dir.path().join("grok-overlay.log"))
                .unwrap()
                .trim(),
            "",
            "the filtered GROK_CONFIG overlay must not be used"
        );
        let grok_sandbox: toml::Value = toml::from_str(
            &std::fs::read_to_string(grok_dir.path().join("grok-sandbox.log")).unwrap(),
        )
        .unwrap();
        let profile = &grok_sandbox["profiles"]["quorum_managed_workspace"];
        assert_eq!(profile["extends"].as_str(), Some("workspace"));
        assert_eq!(
            profile["read_write"].as_array().unwrap(),
            &[toml::Value::String(
                std::fs::canonicalize(&original_grok_home)
                    .unwrap()
                    .display()
                    .to_string()
            )],
            "the managed profile must restore Grok's durable state root"
        );
        assert_eq!(
            std::fs::read_to_string(original_grok_home.join("config.toml")).unwrap(),
            "[models]\ndefault_reasoning_effort = \"high\"\n",
            "managed injection must not mutate persistent Grok config"
        );
        assert_eq!(
            std::fs::read_to_string(
                original_grok_home
                    .join("sessions")
                    .join("persisted-session")
            )
            .unwrap(),
            "provider-issued-grok-session-42"
        );

        for surface in [claude_args, codex_args, grok_args] {
            for forbidden in ["GH_TOKEN", "GITHUB_TOKEN", ".sqlite", "db_path"] {
                assert!(!surface.contains(forbidden), "{surface}");
            }
        }
        assert!(
            !error_db.exists(),
            "a complete managed launch must not record an agent MCP refusal"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn restricted_launch_dispatches_to_each_safe_adapter() {
        for (model, expected_kind) in [
            ("claude-haiku-4-5-20251001", AgentKind::Claude),
            ("gpt-5.6-terra", AgentKind::Codex),
            ("grok-4.5", AgentKind::Grok),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let executable = recording_runner(dir.path());
            let grok_home = dir.path().join("restricted-grok-home");
            std::fs::create_dir_all(&grok_home).unwrap();
            std::fs::write(
                grok_home.join("config.toml"),
                "[models]\ndefault_reasoning_effort = \"low\"\n",
            )
            .unwrap();
            let environment = vec![("GROK_HOME".into(), grok_home.display().to_string())];
            let mut proc = launch_recording_runner(
                &LaunchRequest {
                    workspace: RunWorkspace::LINKED_WORKTREE,
                    runner: expected_kind,
                    model,
                    effort: "low",
                    worktree: dir.path(),
                    prompt: "restricted prompt",
                    environment: &environment,
                    mode: LaunchMode::Restricted,
                    continuation_id: None,
                    managed: None,
                },
                &AdapterConfig {
                    executable: executable.to_str(),
                    claude_bare: false,
                    claude_allowed_tools: "",
                    codex_sandbox: "danger-full-access",
                    grok: Default::default(),
                    external: None,
                },
            )
            .await;
            assert_eq!(proc.kind(), expected_kind);
            while proc.next_raw_line().await.is_some() {}
            proc.kill_and_reap().await;
            let args = std::fs::read_to_string(dir.path().join("args.log")).unwrap();
            match expected_kind {
                AgentKind::Claude => {
                    assert!(!args.contains("<--safe-mode>"), "{args}");
                    let argv: Vec<&str> = args.lines().collect();
                    let sources = argv
                        .iter()
                        .position(|arg| *arg == "<--setting-sources>")
                        .unwrap_or_else(|| panic!("--setting-sources missing: {args}"));
                    assert_eq!(argv.get(sources + 1), Some(&"<>"), "{args}");
                    assert!(args.contains("<--no-session-persistence>"), "{args}");
                    assert!(!args.contains("<--add-dir>"), "{args}");
                }
                AgentKind::Codex => {
                    assert!(args.contains("<read-only>"), "{args}");
                    assert!(
                        !args.contains("<--dangerously-bypass-approvals-and-sandbox>"),
                        "{args}"
                    );
                }
                AgentKind::Grok => {
                    assert!(args.contains("<read-only>"), "{args}");
                    assert!(args.contains("<dontAsk>"), "{args}");
                    let config =
                        std::fs::read_to_string(dir.path().join("grok-config.log")).unwrap();
                    assert!(!config.contains("mcp_servers"), "{config}");
                    let sandbox =
                        std::fs::read_to_string(dir.path().join("grok-sandbox.log")).unwrap();
                    assert!(!sandbox.contains("quorum_managed_workspace"), "{sandbox}");
                    assert_eq!(
                        std::fs::read_to_string(dir.path().join("grok-overlay.log"))
                            .unwrap()
                            .trim(),
                        ""
                    );
                }
                AgentKind::External => unreachable!("for_model never resolves External"),
            }
        }
    }

    #[tokio::test]
    async fn launch_rejects_unknown_model_before_adapter_dispatch() {
        let dir = tempfile::tempdir().unwrap();
        let error = match RunnerProc::launch(
            &LaunchRequest {
                workspace: RunWorkspace::LINKED_WORKTREE,
                runner: AgentKind::Claude,
                model: "unknown-runner-model",
                effort: "low",
                worktree: dir.path(),
                prompt: "prompt",
                environment: &[],
                mode: LaunchMode::Normal,
                continuation_id: None,
                managed: None,
            },
            &AdapterConfig {
                executable: Some("/definitely/not/a/runner"),
                claude_bare: false,
                claude_allowed_tools: "",
                codex_sandbox: "read-only",
                grok: Default::default(),
                external: None,
            },
        )
        .await
        {
            Ok(_) => panic!("unknown model unexpectedly launched"),
            Err(error) => error,
        };
        assert_eq!(error.kind(), std::io::ErrorKind::InvalidInput);
        assert!(error.to_string().contains("unknown model"));
        assert_eq!(error.disposition(), FailureDisposition::Unclassified);
    }

    /// Launch through every public entry point with `runner` and `model`.
    async fn launch_all_entry_points(
        runner: AgentKind,
        model: &str,
    ) -> Vec<(&'static str, RunnerFailure)> {
        let dir = tempfile::tempdir().unwrap();
        let request = |mode| LaunchRequest {
            workspace: RunWorkspace::LINKED_WORKTREE,
            runner,
            model,
            effort: "custom_effort",
            worktree: dir.path(),
            prompt: "prompt",
            environment: &[],
            mode,
            continuation_id: None,
            managed: None,
        };
        let config = AdapterConfig {
            executable: Some("/definitely/not/a/runner"),
            claude_bare: false,
            claude_allowed_tools: "",
            codex_sandbox: "read-only",
            grok: Default::default(),
            external: None,
        };
        let mut failures = Vec::new();
        match RunnerProc::launch(&request(LaunchMode::Normal), &config).await {
            Ok(_) => panic!("{runner} launch with model {model} unexpectedly started"),
            Err(error) => failures.push(("launch", error)),
        }
        match RunnerProc::launch_gated(&request(LaunchMode::Normal), &config).await {
            Ok(_) => panic!("{runner} gated launch with model {model} unexpectedly started"),
            Err(error) => failures.push(("launch_gated", error)),
        }
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(30);
        match RunnerProc::launch_restricted_until(
            &request(LaunchMode::Restricted),
            &config,
            deadline,
        )
        .await
        {
            Ok(_) => panic!("{runner} restricted launch with model {model} unexpectedly started"),
            Err(error) => failures.push(("launch_restricted_until", error)),
        }
        let internal = RunnerRequest {
            launch: request(LaunchMode::Normal),
            task_id: 1,
            role_assignment_id: 1,
            responsibility_key: "worker:task:1:1",
            agent: "agent",
            role: "worker",
            pending_turn: PendingTurn {
                provider: runner.to_string(),
                model: model.to_string(),
                effort: "custom_effort".into(),
                prompt: "prompt".into(),
                turn_kind: "initial".into(),
                continuation_id: None,
                requested: false,
            },
        };
        match RunnerProc::launch_internal_worker(&internal, &config).await {
            Ok(_) => panic!("{runner} internal worker with model {model} unexpectedly started"),
            Err(error) => failures.push(("launch_internal_worker", error)),
        }
        failures
    }

    #[tokio::test]
    async fn built_in_runner_with_mismatched_model_is_refused_at_every_entry_point() {
        for (runner, model) in [
            (AgentKind::Claude, "gpt-5.6-terra"),
            (AgentKind::Codex, "claude-sonnet-5"),
            (AgentKind::Grok, "gpt-5"),
        ] {
            for (entry, error) in launch_all_entry_points(runner, model).await {
                assert_eq!(
                    error.disposition(),
                    FailureDisposition::NonFailover,
                    "{entry}: {error}"
                );
                assert_eq!(error.kind(), std::io::ErrorKind::InvalidInput, "{entry}");
                assert!(
                    error
                        .detail()
                        .contains(&format!("routed runner '{runner}' does not match model")),
                    "{entry}: {error}"
                );
            }
        }
    }

    #[tokio::test]
    async fn external_kind_launch_without_spec_is_non_failover() {
        // A model the built-in mapping resolves to Codex must not launch
        // Codex when the routed profile names the external runner.
        let failures = launch_all_entry_points(AgentKind::External, "gpt-5").await;
        assert_eq!(failures.len(), 4);
        for (entry, error) in failures {
            assert_eq!(
                error.disposition(),
                FailureDisposition::NonFailover,
                "{entry}"
            );
            let want = if entry == "launch_internal_worker" {
                "internal Grok worker request has incomplete or mismatched task, assignment, role, model, effort, or pending-turn identity"
            } else {
                super::super::external_agent::DETAIL_NO_SPEC
            };
            assert_eq!(error.detail(), want, "{entry}");
        }
        assert_eq!(
            AgentKind::for_profile_runner("external").unwrap(),
            AgentKind::External
        );
        assert_eq!(
            AgentKind::for_profile_runner("codex").unwrap(),
            AgentKind::Codex
        );
        assert!(AgentKind::for_profile_runner("gpt-5").is_err());
        // The model string never selects the external runner.
        assert_eq!(AgentKind::for_model("gpt-5").unwrap(), AgentKind::Codex);
        assert_eq!(AgentKind::External.to_string(), "external");
        assert_eq!(
            AgentKind::External.turn_mode(),
            super::TurnMode::RespawnPerTurn
        );
    }

    #[tokio::test]
    async fn missing_runner_binary_is_non_failover_startup_failure() {
        let dir = tempfile::tempdir().unwrap();
        let error = match RunnerProc::launch(
            &LaunchRequest {
                workspace: RunWorkspace::LINKED_WORKTREE,
                runner: AgentKind::Codex,
                model: "gpt-5.6-terra",
                effort: "medium",
                worktree: dir.path(),
                prompt: "prompt",
                environment: &[],
                mode: LaunchMode::Normal,
                continuation_id: None,
                managed: None,
            },
            &AdapterConfig {
                executable: Some("/definitely/not/a/runner"),
                claude_bare: false,
                claude_allowed_tools: "",
                codex_sandbox: "read-only",
                grok: Default::default(),
                external: None,
            },
        )
        .await
        {
            Ok(_) => panic!("missing binary unexpectedly launched"),
            Err(error) => error,
        };
        assert_eq!(error.kind(), std::io::ErrorKind::NotFound);
        assert_eq!(error.disposition(), FailureDisposition::NonFailover);
    }

    #[test]
    fn classified_first_turn_exit_beats_broken_pipe_retryability() {
        let error = std::io::Error::from(RunnerFailure::classified(
            FailureDisposition::NonFailover,
            "Claude rejected an invalid startup argument",
            std::io::ErrorKind::BrokenPipe,
        ));
        let failure = classify_launch_error(AgentKind::Claude, error);
        assert_eq!(failure.disposition(), FailureDisposition::NonFailover);
        assert_eq!(failure.kind(), std::io::ErrorKind::BrokenPipe);
        assert!(failure.detail().contains("invalid startup argument"));
    }

    #[test]
    fn failure_disposition_is_a_closed_five_way_contract() {
        let dispositions = [
            FailureDisposition::ProviderUnavailable,
            FailureDisposition::ProfileUnavailable,
            FailureDisposition::RetryableSameRoute,
            FailureDisposition::NonFailover,
            FailureDisposition::Unclassified,
        ];
        assert_eq!(dispositions.len(), 5);
        assert_eq!(FailureDisposition::Unclassified.to_string(), "unclassified");
    }

    #[test]
    fn blank_provider_records_leave_failure_tracking_inert() {
        for kind in [AgentKind::Claude, AgentKind::Codex, AgentKind::Grok] {
            let tracker = FailureTracker::for_kind(kind);
            tracker.observe_stdout("");
            let state = tracker.0.lock().unwrap();
            assert!(
                !state.saw_protocol_line,
                "{kind} blank line became protocol evidence"
            );
            assert!(state.classified.is_none());
            assert!(state.unknown_failure.is_none());
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn continuation_identity_dispatches_to_codex_resume_only_in_normal_mode() {
        let dir = tempfile::tempdir().unwrap();
        let executable = recording_runner(dir.path());
        let mut proc = launch_recording_runner(
            &LaunchRequest {
                workspace: RunWorkspace::LINKED_WORKTREE,
                runner: AgentKind::Codex,
                model: "gpt-5.6-terra",
                effort: "high",
                worktree: dir.path(),
                prompt: "continue exactly",
                environment: &[],
                mode: LaunchMode::Normal,
                continuation_id: Some("provider-thread-7"),
                managed: None,
            },
            &AdapterConfig {
                executable: executable.to_str(),
                claude_bare: false,
                claude_allowed_tools: "",
                codex_sandbox: "danger-full-access",
                grok: Default::default(),
                external: None,
            },
        )
        .await;
        while proc.next_raw_line().await.is_some() {}
        proc.kill_and_reap().await;
        let args = std::fs::read_to_string(dir.path().join("args.log")).unwrap();
        let argv: Vec<&str> = args.lines().collect();
        assert_eq!(&argv[..3], &["<exec>", "<resume>", "<provider-thread-7>"]);
        assert!(args.contains("<continue exactly>"), "{args}");

        let error = match RunnerProc::launch(
            &LaunchRequest {
                workspace: RunWorkspace::LINKED_WORKTREE,
                runner: AgentKind::Codex,
                model: "gpt-5.6-terra",
                effort: "high",
                worktree: dir.path(),
                prompt: "invalid restricted resume",
                environment: &[],
                mode: LaunchMode::Restricted,
                continuation_id: Some("provider-thread-7"),
                managed: None,
            },
            &AdapterConfig {
                executable: executable.to_str(),
                claude_bare: false,
                claude_allowed_tools: "",
                codex_sandbox: "danger-full-access",
                grok: Default::default(),
                external: None,
            },
        )
        .await
        {
            Ok(_) => panic!("restricted continuation unexpectedly launched"),
            Err(error) => error,
        };
        assert_eq!(error.kind(), std::io::ErrorKind::InvalidInput);
    }

    #[test]
    fn normalize_result_success() {
        let line = r#"{"type":"result","result":"done","usage":{"input_tokens":100,"output_tokens":50},"total_cost_usd":0.05}"#;
        let events = normalize_claude_line(line);
        assert_eq!(events.len(), 1);
        match &events[0] {
            AgentEvent::TurnCompleted { usage, cost_usd } => {
                let u = usage.unwrap();
                assert_eq!(u.input_tokens, 100);
                assert_eq!(u.output_tokens, 50);
                assert!((cost_usd.unwrap() - 0.05).abs() < f64::EPSILON);
            }
            other => panic!("expected TurnCompleted, got {other:?}"),
        }
    }

    #[test]
    fn normalize_result_error_carries_usage_and_cost() {
        let line = r#"{"type":"result","result":"quota exceeded","is_error":true,"usage":{"input_tokens":500,"output_tokens":200},"total_cost_usd":0.03}"#;
        let events = normalize_claude_line(line);
        assert_eq!(events.len(), 1);
        match &events[0] {
            AgentEvent::TurnFailed {
                message,
                usage,
                cost_usd,
            } => {
                assert_eq!(message, "quota exceeded");
                let u = usage.unwrap();
                assert_eq!(u.input_tokens, 500);
                assert_eq!(u.output_tokens, 200);
                assert!((cost_usd.unwrap() - 0.03).abs() < f64::EPSILON);
            }
            other => panic!("expected TurnFailed, got {other:?}"),
        }
    }

    #[test]
    fn normalize_result_error_without_usage() {
        let line = r#"{"type":"result","result":"","is_error":true}"#;
        let events = normalize_claude_line(line);
        assert_eq!(events.len(), 1);
        match &events[0] {
            AgentEvent::TurnFailed {
                message,
                usage,
                cost_usd,
            } => {
                assert_eq!(message, "agent returned an error result");
                assert!(usage.is_none());
                assert!(cost_usd.is_none());
            }
            other => panic!("expected TurnFailed, got {other:?}"),
        }
    }

    #[test]
    fn normalize_assistant_text() {
        let line = r#"{"type":"assistant","message":{"content":"hello world"}}"#;
        let events = normalize_claude_line(line);
        assert_eq!(events.len(), 1);
        match &events[0] {
            AgentEvent::AssistantText { text } => assert_eq!(text, "hello world"),
            other => panic!("expected AssistantText, got {other:?}"),
        }
    }

    #[test]
    fn normalize_assistant_with_content_array() {
        let line = r#"{"type":"assistant","message":{"content":[{"type":"text","text":"hi"},{"type":"tool_use","name":"Bash","input":{"command":"cargo test"}}]}}"#;
        let events = normalize_claude_line(line);
        assert_eq!(events.len(), 2);
        assert!(matches!(&events[0], AgentEvent::AssistantText { text } if text == "hi"));
        match &events[1] {
            AgentEvent::Activity { kind, summary } => {
                assert_eq!(*kind, ActivityKind::ToolUse);
                assert!(summary.contains("Bash"));
            }
            other => panic!("expected Activity, got {other:?}"),
        }
    }

    #[test]
    fn normalize_assistant_with_mid_turn_usage() {
        let line = r#"{"type":"assistant","message":{"content":"text","usage":{"input_tokens":200,"output_tokens":100}}}"#;
        let events = normalize_claude_line(line);
        assert_eq!(events.len(), 2);
        assert!(matches!(&events[0], AgentEvent::AssistantText { .. }));
        match &events[1] {
            AgentEvent::MidTurnUsage { tokens } => assert_eq!(*tokens, 300),
            other => panic!("expected MidTurnUsage, got {other:?}"),
        }
    }

    #[test]
    fn normalize_top_level_tool_use() {
        let line = r#"{"type":"tool_use","name":"Read","input":{"file_path":"/src/main.rs"}}"#;
        let events = normalize_claude_line(line);
        assert_eq!(events.len(), 1);
        match &events[0] {
            AgentEvent::Activity { kind, summary } => {
                assert_eq!(*kind, ActivityKind::ToolUse);
                assert!(summary.contains("Read"));
                assert!(summary.contains("main.rs"));
            }
            other => panic!("expected Activity, got {other:?}"),
        }
    }

    #[test]
    fn normalize_unknown_event_type_is_inert() {
        let line = r#"{"type":"mystery","message":"init"}"#;
        let events = normalize_claude_line(line);
        assert!(events.is_empty(), "unknown events must be inert");
        let line = r#"{"type":"rate_limit_event","rate_limit_info":{"status":"allowed"}}"#;
        assert!(normalize_claude_line(line).is_empty());
    }

    #[test]
    fn normalize_system_and_tool_result_lines_are_liveness_only() {
        for line in [
            r#"{"type":"system","subtype":"task_started","task_id":"b1","description":"tests"}"#,
            r#"{"type":"system","subtype":"init"}"#,
            r#"{"type":"user","message":{"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_1","content":"ok"}]}}"#,
        ] {
            let events = normalize_claude_line(line);
            assert!(
                matches!(events.as_slice(), [AgentEvent::Liveness { .. }]),
                "{line} must refresh liveness without turn semantics: {events:?}"
            );
        }
    }

    #[test]
    fn normalize_invalid_json_is_inert() {
        assert!(normalize_claude_line("not json").is_empty());
        assert!(normalize_claude_line("").is_empty());
        assert!(normalize_claude_line("{broken").is_empty());
    }

    #[test]
    fn normalize_result_without_usage() {
        let line = r#"{"type":"result","result":"ok"}"#;
        let events = normalize_claude_line(line);
        assert_eq!(events.len(), 1);
        match &events[0] {
            AgentEvent::TurnCompleted { usage, cost_usd } => {
                assert!(usage.is_none());
                assert!(cost_usd.is_none());
            }
            other => panic!("expected TurnCompleted, got {other:?}"),
        }
    }

    #[test]
    fn normalize_thinking_only_assistant_is_empty() {
        let line = r#"{"type":"assistant","message":{"content":[{"type":"thinking","thinking":"internal"}]}}"#;
        let events = normalize_claude_line(line);
        assert!(
            events.is_empty(),
            "thinking-only assistant should produce no events"
        );
    }

    #[test]
    fn agent_kind_display() {
        assert_eq!(AgentKind::Claude.to_string(), "claude");
        assert_eq!(AgentKind::Codex.to_string(), "codex");
        assert_eq!(AgentKind::Grok.to_string(), "grok");
    }

    #[test]
    fn for_model_claude_prefix() {
        assert_eq!(
            AgentKind::for_model("claude-sonnet-5").unwrap(),
            AgentKind::Claude
        );
        assert_eq!(
            AgentKind::for_model("claude-opus-4-6").unwrap(),
            AgentKind::Claude
        );
        assert_eq!(
            AgentKind::for_model("claude-opus-4-7").unwrap(),
            AgentKind::Claude
        );
        assert_eq!(
            AgentKind::for_model("claude-opus-4-8").unwrap(),
            AgentKind::Claude
        );
    }

    #[test]
    fn for_model_codex_models() {
        assert_eq!(AgentKind::for_model("o4-mini").unwrap(), AgentKind::Codex);
        assert_eq!(AgentKind::for_model("gpt-4o").unwrap(), AgentKind::Codex);
        assert_eq!(
            AgentKind::for_model("gpt-5.6-codex").unwrap(),
            AgentKind::Codex
        );
        assert_eq!(
            AgentKind::for_model("gpt-5.6-terra").unwrap(),
            AgentKind::Codex
        );
    }

    #[test]
    fn for_model_grok_is_exact_and_closed() {
        assert_eq!(AgentKind::for_model("grok-4.5").unwrap(), AgentKind::Grok);
        assert_eq!(AgentKind::for_model("grok-4.6").unwrap(), AgentKind::Grok);
        assert_eq!(AgentKind::for_model("grok-4.7").unwrap(), AgentKind::Grok);
        assert!(AgentKind::for_model("grok").is_err());
        assert!(AgentKind::for_model("grok-4.7-build-fast").is_err());
        assert!(AgentKind::for_model("/opt/bin/grok").is_err());

        let error = AgentKind::for_model("grok-4.7-build-fast").unwrap_err();
        assert!(
            error.contains(&crate::serve::grok_agent::SUPPORTED_MODELS.join(", ")),
            "{error}"
        );
    }

    #[test]
    fn for_model_unknown_is_rejected() {
        assert!(AgentKind::for_model("unknown-model").is_err());
    }

    #[test]
    fn for_model_short_claude_aliases() {
        assert_eq!(AgentKind::for_model("sonnet").unwrap(), AgentKind::Claude);
        assert_eq!(AgentKind::for_model("sonnet-5").unwrap(), AgentKind::Claude);
        assert_eq!(AgentKind::for_model("opus").unwrap(), AgentKind::Claude);
        assert_eq!(AgentKind::for_model("opus-46").unwrap(), AgentKind::Claude);
        assert_eq!(AgentKind::for_model("opus-47").unwrap(), AgentKind::Claude);
        assert_eq!(AgentKind::for_model("opus-48").unwrap(), AgentKind::Claude);
        assert_eq!(AgentKind::for_model("fable").unwrap(), AgentKind::Claude);
        assert_eq!(
            AgentKind::for_model("fable-preview").unwrap(),
            AgentKind::Claude
        );
        assert!(AgentKind::for_model("haiku").is_err());
    }

    #[test]
    fn tool_summary_truncation() {
        let summary = tool_summary(
            "Bash",
            &serde_json::json!({"command": "this is a very long command that should be truncated"}),
        );
        assert!(summary.chars().count() <= 24, "summary too long: {summary}");
    }

    #[test]
    fn raw_line_preservation_round_trip() {
        let raw = r#"{"type":"result","result":"done","extra_field":"preserved","usage":{"input_tokens":1,"output_tokens":2}}"#;
        let events = normalize_claude_line(raw);
        assert_eq!(events.len(), 1);
        // The raw line is distinct from re-serialized — it contains extra_field
        assert!(raw.contains("extra_field"));
    }

    #[test]
    fn diagnostic_buffer_is_bounded_and_stderr_is_explicitly_typed() {
        let buffer = DiagnosticBuffer::default();
        for index in 0..(DIAGNOSTIC_CAPACITY + 50) {
            buffer.push(format!("diagnostic-{index}"));
        }
        let captured = buffer.drain();
        assert_eq!(captured.len(), DIAGNOSTIC_CAPACITY + 1);
        assert!(matches!(
            captured.first(),
            Some(CapturedOutput::StderrTruncated { dropped: 50 })
        ));
        assert!(captured
            .last()
            .unwrap()
            .session_line()
            .contains("diagnostic-305"));
    }

    #[tokio::test]
    async fn newline_free_diagnostic_is_byte_bounded_with_exact_marker() {
        let input = vec![b'x'; DIAGNOSTIC_LINE_BYTES + 1234];
        let buffer = DiagnosticBuffer::default();
        capture_diagnostics(std::io::Cursor::new(input), buffer.clone()).await;
        let captured = buffer.drain();
        assert!(matches!(
            captured.first(),
            Some(CapturedOutput::StderrBytesTruncated { dropped: 1234 })
        ));
        assert!(matches!(
            captured.last(),
            Some(CapturedOutput::Stderr(line)) if line.len() == DIAGNOSTIC_LINE_BYTES
        ));
    }
}

/// The local launcher's run spec and the clone-mode run environment
/// (sandboxed-workspace implementation plan §13).
#[cfg(test)]
mod run_workspace_tests {
    use super::discovery_probe::{Scene, DECOY_REPO, REPO};
    use super::*;
    use crate::serve::export::{test_hook, ExportDeclaration, RunExport, RunOutbox};
    use std::collections::BTreeMap;

    fn env_of(pairs: Vec<(String, String)>) -> BTreeMap<String, String> {
        let map: BTreeMap<String, String> = pairs.iter().cloned().collect();
        assert_eq!(map.len(), pairs.len(), "duplicate names: {pairs:?}");
        map
    }

    fn expected(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
    }

    fn writer_export(scene: &Scene, workspace: &Path, run_id: &str) -> RunExport {
        RunExport {
            workspace: workspace.to_path_buf(),
            outbox: RunOutbox::create(scene.empty.state_dir(), run_id).unwrap(),
            declaration: ExportDeclaration::new("quorum/task-7", vec!["a".repeat(40)]).unwrap(),
            git: "git".into(),
            parent_env: std::env::vars_os().collect(),
            timeout: crate::serve::export::EXPORT_TIMEOUT,
        }
    }

    /// The exact variables each kind of run adds, from the run spec alone.
    #[test]
    fn workspace_environment_is_exact_per_role() {
        let scene = Scene::new();
        let ws = scene.worktree_base.join("ws");
        let base = scene.worktree_base.to_str().unwrap();
        let none = scene.empty.git_dir();
        let none = none.to_str().unwrap();

        // Linked worktree, every role today: nothing added.
        let linked = RunWorkspace::LINKED_WORKTREE;
        assert_eq!(linked.mount(), MountMode::ReadWrite);
        assert!(linked.inputs_dir().is_none() && linked.export().is_none());
        assert!(linked.environment(&ws).unwrap().is_empty());

        // Writing clone-mode run: ceiling and identity, its own `.git` stays
        // discoverable (no GIT_DIR), and it declares an export.
        let export = writer_export(&scene, &ws, "run-writer");
        let writer = RunWorkspace::clone_writer(scene.identity(), &export);
        assert_eq!(writer.mount(), MountMode::ReadWrite);
        assert!(writer.inputs_dir().is_none());
        assert!(writer.export().is_some());
        assert_eq!(
            env_of(writer.environment(&ws).unwrap()),
            expected(&[
                ("GIT_CEILING_DIRECTORIES", base),
                ("QUORUM_REPO", REPO),
                ("GH_REPO", REPO),
            ])
        );

        // Read-only clone-mode run (reviewer, review-only, continuation
        // reviewer, planner): also GIT_DIR at the nonexistent `.none`, the
        // inputs directory, and no export declaration.
        let inputs = scene.empty.state_dir().join("runs/r1/inputs");
        for inputs_dir in [Some(inputs.as_path()), None] {
            let read_only = RunWorkspace::clone_read_only(scene.identity(), inputs_dir);
            assert_eq!(read_only.mount(), MountMode::ReadOnly);
            assert_eq!(read_only.inputs_dir(), inputs_dir);
            assert!(read_only.export().is_none());
            assert_eq!(
                env_of(read_only.environment(&ws).unwrap()),
                expected(&[
                    ("GIT_CEILING_DIRECTORIES", base),
                    ("QUORUM_REPO", REPO),
                    ("GH_REPO", REPO),
                    ("GIT_DIR", none),
                ])
            );
        }
        assert!(!Path::new(none).exists());
    }

    #[test]
    fn workspace_environment_refuses_an_unbounded_or_anonymous_run() {
        let scene = Scene::new();
        let read_only = RunWorkspace::clone_read_only(scene.identity(), None);
        for workspace in ["relative/ws", "/"] {
            let error = read_only.environment(Path::new(workspace)).unwrap_err();
            assert_eq!(
                error.kind(),
                std::io::ErrorKind::InvalidInput,
                "{workspace}"
            );
        }
        let anonymous = RunWorkspace::clone_read_only(
            CloneRunIdentity {
                repo: "",
                empty: &scene.empty,
            },
            None,
        );
        assert!(anonymous
            .environment(&scene.worktree_base.join("ws"))
            .is_err());
    }

    /// The workspace layer comes last, so a launch environment cannot
    /// replace the discovery boundary or the repository identity.
    #[test]
    fn run_environment_appends_the_workspace_layer_last() {
        let scene = Scene::new();
        let ws = scene.exported_tree("review");
        let launch_env = vec![
            ("QUORUM_REPO".to_string(), DECOY_REPO.to_string()),
            (
                "GIT_DIR".to_string(),
                scene.decoy.join(".git").display().to_string(),
            ),
            ("HARMLESS".to_string(), "kept".to_string()),
        ];
        let mut request = LaunchRequest {
            workspace: RunWorkspace::LINKED_WORKTREE,
            runner: AgentKind::Codex,
            model: "gpt-5.6-terra",
            effort: "high",
            worktree: &ws,
            prompt: "p",
            environment: &launch_env,
            mode: LaunchMode::Normal,
            continuation_id: None,
            managed: None,
        };
        assert_eq!(request.run_environment().unwrap(), launch_env);
        request.workspace = RunWorkspace::clone_read_only(scene.identity(), None);
        let got = request.run_environment().unwrap();
        assert_eq!(&got[..launch_env.len()], &launch_env[..]);
        let effective: BTreeMap<_, _> = got.into_iter().collect();
        assert_eq!(effective["QUORUM_REPO"], REPO);
        assert_eq!(
            effective["GIT_DIR"],
            scene.empty.git_dir().display().to_string()
        );
        assert_eq!(effective["HARMLESS"], "kept");
    }

    async fn probe_run(
        scene: &Scene,
        name: &str,
        worktree: &Path,
        workspace: RunWorkspace<'_>,
    ) -> (super::discovery_probe::Report, RunnerProc) {
        let probe = scene.probe(name);
        let executable = probe.script.to_str().unwrap().to_string();
        let request = LaunchRequest {
            workspace,
            runner: AgentKind::Codex,
            model: "gpt-5.6-terra",
            effort: "high",
            worktree,
            prompt: "probe the run environment",
            environment: &[],
            mode: LaunchMode::Normal,
            continuation_id: None,
            managed: None,
        };
        let config = AdapterConfig {
            executable: Some(&executable),
            claude_bare: true,
            claude_allowed_tools: "Bash,Read",
            codex_sandbox: "read-only",
            grok: Default::default(),
            external: None,
        };
        let proc = RunnerProc::launch(&request, &config).await.unwrap();
        (probe.report().await, proc)
    }

    /// Plan §13 "Enclosing repository" with the startup check bypassed:
    /// `worktree_base` is inside a decoy repository. A read-only run's
    /// `git rev-parse --show-toplevel` and the CLI's `git_toplevel` find no
    /// repository, and `resolve_repo` takes the configured slug from
    /// `QUORUM_REPO`. A writing run finds only its own clone. The launcher
    /// spawns the export command for the writer alone.
    #[tokio::test]
    async fn read_only_run_under_an_enclosing_repository_discovers_nothing() {
        let scene = Scene::new();

        let review = scene.exported_tree("review-pr-9");
        let inputs = scene.empty.state_dir().join("inputs-r1");
        let read_only = RunWorkspace::clone_read_only(scene.identity(), Some(&inputs));
        let (report, proc) = probe_run(&scene, "read-only", &review, read_only).await;
        assert_eq!(report.toplevel, None, "a read-only run found a repository");
        assert_eq!(report.init_code, "0", "{}", report.init);
        assert_eq!(report.init["db"], report.db_for(REPO), "{}", report.init);
        assert!(!scene.decoy_skill_written(), "git_toplevel found the decoy");
        assert_eq!(
            report.env.get("GIT_DIR"),
            Some(&scene.empty.git_dir().display().to_string())
        );
        assert_eq!(
            report
                .env
                .get("GIT_CEILING_DIRECTORIES")
                .map(String::as_str),
            scene.worktree_base.to_str()
        );
        assert_eq!(
            report.env.get("QUORUM_REPO").map(String::as_str),
            Some(REPO)
        );
        assert_eq!(report.env.get("GH_REPO").map(String::as_str), Some(REPO));
        for credential in MANAGED_RUN_REMOVED_ENV {
            assert!(
                !report.env.contains_key(*credential),
                "{credential} reached the run"
            );
        }
        let spawns = test_hook::export_spawns();
        let (_evidence, export) = proc.finish(&read_only).await;
        assert!(export.is_none(), "a read-only run reported an export");
        assert_eq!(
            test_hook::export_spawns(),
            spawns,
            "a read-only run spawned the export"
        );
        assert!(!scene.empty.git_dir().exists());

        // A writing clone-mode run: its own clone is the repository, never
        // the enclosing one, and no GIT_DIR redirects it.
        let task = scene.clone_workspace("task-7");
        let export = writer_export(&scene, &task, "run-writer");
        let writer = RunWorkspace::clone_writer(scene.identity(), &export);
        let (report, proc) = probe_run(&scene, "writer", &task, writer).await;
        assert_eq!(report.toplevel.as_deref(), Some(task.as_path()));
        assert_eq!(report.init["db"], report.db_for(REPO), "{}", report.init);
        assert!(!report.env.contains_key("GIT_DIR"));
        assert_eq!(report.env.get("GH_REPO").map(String::as_str), Some(REPO));
        let (_evidence, export) = proc.finish(&writer).await;
        assert!(export.is_some(), "a writing run declares an export");
        assert_eq!(test_hook::export_spawns(), spawns + 1);

        // Control: the same tree launched as today's linked-worktree run
        // discovers the decoy, which is what the clone-mode boundary removes.
        let control = scene.exported_tree("linked-control");
        let (report, proc) =
            probe_run(&scene, "linked", &control, RunWorkspace::LINKED_WORKTREE).await;
        assert_eq!(report.toplevel.as_deref(), Some(scene.decoy.as_path()));
        for name in ["GIT_DIR", "GIT_CEILING_DIRECTORIES", "GH_REPO"] {
            assert!(
                !report.env.contains_key(name),
                "{name} added to a linked run"
            );
        }
        let (_evidence, export) = proc.finish(&RunWorkspace::LINKED_WORKTREE).await;
        assert!(export.is_none());
        assert_eq!(test_hook::export_spawns(), spawns + 1);
    }
}

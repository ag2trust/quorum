//! AgentProc: spawn, feed, read, and kill one claude child process.

use super::runner::{
    capture_diagnostics, gated_command, tool_summary, ActivityKind, AdapterConfig, AgentEvent,
    AgentKind, AgentMcpServer, CapturedOutput, DiagnosticBuffer, FailureDisposition,
    FailureObservation, FailureTracker, LaunchGate, LaunchMode, LaunchRequest, NormalizedLine,
    RunnerFailure, TokenUsage, AGENT_MCP_URL_ENV,
};
use super::stream::{self, Event};
use std::path::PathBuf;
use std::process::Stdio;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, Command};

pub struct AgentSpec {
    #[allow(dead_code)] // consumed when runner dispatch is added
    pub kind: AgentKind,
    pub model: String,
    pub effort: String,
    pub session_id: String,
    pub worktree: PathBuf,
    pub bare: bool,
    pub allowed_tools: String,
    pub env_vars: Vec<(String, String)>,
}

/// Fresh session id for a spawned agent. The claude CLI validates
/// `--session-id` as a UUID and exits before the first turn on anything else
/// ("Invalid session ID. Must be a valid UUID."), which the daemon only sees
/// as "process exited without response" — observed live 2026-07-10 as a
/// classifier respawn-loop. Every `AgentSpec.session_id` must come from here.
pub fn new_session_id() -> String {
    uuid::Uuid::new_v4().to_string()
}

/// Repository instruction file a restricted Claude run receives explicitly,
/// relative to the worktree root.
const REPO_INSTRUCTIONS_FILE: &str = "CLAUDE.md";

/// Largest repository instruction file passed to a restricted run. Its bytes
/// travel as one argv element, which Linux limits to 128 KiB.
const REPO_INSTRUCTIONS_CAP: u64 = 96 * 1024;

/// Read the worktree's repository instruction file for a restricted run.
///
/// The run controls the worktree, so the file is opened beneath the worktree
/// root descriptor through `untrusted_fs`. One in-tree symbolic-link hop to a
/// plain relative path is followed (see below); any other symbolic link, a
/// FIFO, hard link, directory, or over-cap file is refused, and the refusal
/// fails the spawn
/// rather than silently dropping the instructions. The run receives the
/// bytes, never a path into the worktree. An absent or empty file yields
/// `None`.
fn read_repo_instructions(worktree: &std::path::Path) -> std::io::Result<Option<String>> {
    use std::os::fd::AsFd as _;
    use std::os::unix::fs::OpenOptionsExt as _;

    let root = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_DIRECTORY | libc::O_CLOEXEC)
        .open(worktree)?;
    let refused = |e: std::io::Error| {
        std::io::Error::new(
            e.kind(),
            format!("repository instruction file refused for a restricted run: {e}"),
        )
    };
    // A repository may track its instruction file as a symbolic link to
    // another tracked file (this one does: CLAUDE.md -> AGENT_GUIDE.md), and
    // a frozen `git archive` view keeps the link. Resolve exactly one hop by
    // re-opening the link's target through `open_regular_beneath`: an
    // absolute target, a `..` or `.` component, a further link anywhere on
    // the path, a hard link, or an over-cap file stays refused. If the entry
    // is swapped between `read_link` and the open, the no-follow open still
    // refuses whatever it finds.
    let (rel, via_link) = match std::fs::read_link(worktree.join(REPO_INSTRUCTIONS_FILE)) {
        Ok(target) => (target, true),
        Err(_) => (std::path::PathBuf::from(REPO_INSTRUCTIONS_FILE), false),
    };
    let file = match crate::untrusted_fs::open_regular_beneath(
        root.as_fd(),
        &rel,
        REPO_INSTRUCTIONS_CAP,
    ) {
        Ok(file) => file,
        // Only a genuinely absent file means "no instructions"; a dangling
        // link is refused like any other unusable link.
        Err(e) if !via_link && e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) if via_link => {
            return Err(refused(std::io::Error::new(
                e.kind(),
                format!("{REPO_INSTRUCTIONS_FILE} is a symbolic link whose target {e}"),
            )))
        }
        Err(e) => return Err(refused(e)),
    };
    let bytes = file.read_to_vec().map_err(refused)?;
    let text = String::from_utf8(bytes).map_err(|_| {
        refused(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "not valid UTF-8",
        ))
    })?;
    if text.contains('\0') {
        return Err(refused(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "contains a NUL byte",
        )));
    }
    Ok((!text.is_empty()).then_some(text))
}

pub struct AgentProc {
    child: Child,
    process_group_id: libc::pid_t,
    // A successful wait releases the pid namespace entry. Do not signal that
    // numeric process group again after it could have been recycled.
    process_group_reaped: bool,
    // Marker-based tree (`proctree`) reaching descendants that left the
    // spawn-time process group via `setsid`/`setpgid`. `None` only for
    // test-only `from_parts` processes, which carry no marker.
    tree: Option<crate::serve::proctree::TreeHandle>,
    #[cfg(test)]
    killpg_calls: Option<std::sync::Arc<std::sync::atomic::AtomicUsize>>,
    stdin: tokio::process::ChildStdin,
    reader: BufReader<tokio::process::ChildStdout>,
    line_buffer: Vec<u8>,
    diagnostics: DiagnosticBuffer,
    failures: FailureTracker,
    stderr_task: Option<tokio::task::JoinHandle<()>>,
    /// Outstanding tool/background work and exact attribution of `result`
    /// lines to daemon-fed turns (see `stream::ClaudeTurnTracker`).
    turns: stream::ClaudeTurnTracker,
    /// Keeps the run-private `GH_CONFIG_DIR` alive for the child's lifetime;
    /// `None` only for test-constructed processes.
    _run_env: Option<crate::serve::runner::ManagedRunEnv>,
}

/// Tool allowlist for spawned agents (dontAsk auto-denies everything else).
/// `Skill` is required so reviewers can invoke the pinned `pr-review` skill
/// (#206) — without it the Skill call is silently denied and the review
/// degrades to an unstructured read.
pub(crate) const ALLOWED_TOOLS: &str = "Bash,Read,Edit,Write,Glob,Grep,TodoWrite,WebFetch,Skill";
const AGENT_MCP_ALLOWED_TOOL: &str = "mcp__quorum__*";
const FIRST_TURN_EXIT_EVIDENCE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(2);
const FIRST_TURN_EXIT_POLL_INTERVAL: std::time::Duration = std::time::Duration::from_millis(10);
const FIRST_TURN_STDERR_TAIL_BYTES: usize = 384;
/// Build a stream-json user turn. The claude CLI requires `message.role` and
/// exits 1 on the first message without it — every turn fed to an agent MUST
/// go through this helper (first live run died instantly on a role-less turn).
pub fn user_turn(content: &str) -> String {
    serde_json::json!({
        "type": "user",
        "message": { "role": "user", "content": content }
    })
    .to_string()
}

/// Environment name of the managed run capability, which is also the agent
/// MCP bearer.
const RUN_CAPABILITY_ENV: &str = "QUORUM_RUN_ID";
/// Claude expands `${NAME}` in `--mcp-config` headers from its own process
/// environment, so the capability reaches the HTTP request without ever
/// entering argv (process listings).
const CLAUDE_MCP_AUTHORIZATION: &str = "Bearer ${QUORUM_RUN_ID}";

/// The effective (last, as `Command::env` applies them) non-empty value of
/// `name` in a managed launch environment.
fn managed_env<'a>(environment: &'a [(String, String)], name: &str) -> Option<&'a str> {
    environment
        .iter()
        .rev()
        .find(|(key, _)| key == name)
        .map(|(_, value)| value.as_str())
        .filter(|value| !value.is_empty())
}

fn agent_mcp_configuration_error(detail: &str) -> std::io::Error {
    std::io::Error::new(
        std::io::ErrorKind::InvalidInput,
        format!(
            "Claude agent MCP configuration error: {detail}; refusing to spawn \
             (there is no stdio fallback)"
        ),
    )
}

/// The `--mcp-config` for a run attached to the daemon-embedded agent MCP:
/// one Streamable HTTP server named `quorum` at the run's
/// `QUORUM_AGENT_MCP_URL`, authenticated by its `QUORUM_RUN_ID` bearer via
/// env expansion. The stdio `{command, args}` shape is never rendered.
fn claude_mcp_config(environment: &[(String, String)]) -> std::io::Result<String> {
    let url = managed_env(environment, AGENT_MCP_URL_ENV).ok_or_else(|| {
        agent_mcp_configuration_error(&format!("{AGENT_MCP_URL_ENV} is missing or empty"))
    })?;
    if managed_env(environment, RUN_CAPABILITY_ENV).is_none() {
        return Err(agent_mcp_configuration_error(&format!(
            "{RUN_CAPABILITY_ENV} is missing or empty"
        )));
    }
    Ok(serde_json::json!({
        "mcpServers": {
            "quorum": {
                "type": "http",
                "url": url,
                "headers": { "Authorization": CLAUDE_MCP_AUTHORIZATION },
            }
        }
    })
    .to_string())
}

/// The attach decision for a `Normal` launch. A run capability without the
/// agent MCP URL is a broken managed envelope and fails loudly rather than
/// launching a run that cannot signal.
fn normal_launch_agent_mcp(request: &LaunchRequest<'_>) -> std::io::Result<Option<AgentMcpServer>> {
    if managed_env(request.environment, RUN_CAPABILITY_ENV).is_some()
        && managed_env(request.environment, AGENT_MCP_URL_ENV).is_none()
    {
        return Err(agent_mcp_configuration_error(&format!(
            "a managed run carries {RUN_CAPABILITY_ENV} but {AGENT_MCP_URL_ENV} is missing \
             or empty"
        )));
    }
    Ok(request.agent_mcp_server())
}

impl AgentProc {
    /// Translate a neutral runner request into Claude's persistent stream-json
    /// process and feed its initial user turn.
    pub async fn launch(
        request: &LaunchRequest<'_>,
        config: &AdapterConfig<'_>,
    ) -> std::io::Result<Self> {
        Self::launch_with_deadline(request, config, None).await
    }

    /// Spawn the persistent Claude transport behind a daemon release gate.
    /// The initial turn stays with the gate until release: a waiting wrapper
    /// cannot read Claude's stdin, so writing it early could fill the pipe
    /// before the daemon has established its durable launch boundary.
    #[allow(dead_code)] // dormant fallback boundary; no lifecycle caller yet
    pub async fn launch_gated(
        request: &LaunchRequest<'_>,
        config: &AdapterConfig<'_>,
    ) -> std::io::Result<(Self, LaunchGate)> {
        let spec = AgentSpec {
            kind: AgentKind::Claude,
            model: request.model.to_string(),
            effort: request.effort.to_string(),
            session_id: request
                .continuation_id
                .map(str::to_owned)
                .unwrap_or_else(new_session_id),
            worktree: request.worktree.to_path_buf(),
            bare: config.claude_bare,
            allowed_tools: config.claude_allowed_tools.to_string(),
            env_vars: request.run_environment()?,
        };
        let (proc, gate) = match request.mode {
            LaunchMode::Normal => Self::spawn_configured_gated(
                &spec,
                config.executable,
                RestrictedMode::None,
                normal_launch_agent_mcp(request)?,
            )?,
            LaunchMode::Restricted => Self::spawn_configured_gated(
                &spec,
                config.executable,
                RestrictedMode::ClosedBook,
                None,
            )?,
        };
        Ok((proc, gate.defer_claude_turn(user_turn(request.prompt))))
    }

    /// Launch a restricted role whose total turn deadline includes feeding
    /// the initial stdin payload. A provider that never reads cannot strand
    /// the caller before slot ownership exists: expiry kills and reaps the
    /// child before returning.
    pub async fn launch_restricted_until(
        request: &LaunchRequest<'_>,
        config: &AdapterConfig<'_>,
        deadline: tokio::time::Instant,
    ) -> std::io::Result<Self> {
        if request.mode != LaunchMode::Restricted {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "bounded restricted launch requires restricted mode",
            ));
        }
        Self::launch_with_deadline(request, config, Some(deadline)).await
    }

    async fn launch_with_deadline(
        request: &LaunchRequest<'_>,
        config: &AdapterConfig<'_>,
        deadline: Option<tokio::time::Instant>,
    ) -> std::io::Result<Self> {
        let spec = AgentSpec {
            kind: AgentKind::Claude,
            model: request.model.to_string(),
            effort: request.effort.to_string(),
            session_id: request
                .continuation_id
                .map(str::to_owned)
                .unwrap_or_else(new_session_id),
            worktree: request.worktree.to_path_buf(),
            bare: config.claude_bare,
            allowed_tools: config.claude_allowed_tools.to_string(),
            env_vars: request.run_environment()?,
        };
        let mut proc = match request.mode {
            LaunchMode::Normal => Self::spawn_configured(
                &spec,
                config.executable,
                RestrictedMode::None,
                normal_launch_agent_mcp(request)?,
            )?,
            LaunchMode::Restricted => Self::spawn_restricted(&spec, config.executable)?,
        };
        let turn = user_turn(request.prompt);
        let fed = match deadline {
            Some(deadline) => proc.feed_turn_until(&turn, deadline).await,
            None => proc.feed_turn(&turn).await,
        };
        if let Err(error) = fed {
            return Err(proc.diagnose_first_turn_feed_failure(error, deadline).await);
        }
        Ok(proc)
    }

    pub fn normalize_line(raw: &str) -> NormalizedLine {
        let event = stream::parse_line(raw);
        let terminal_text = match &event {
            Some(Event::Result { result, .. }) => Some(stream::result_text(result)),
            _ => None,
        };
        let mut events = event.map(normalize_event).unwrap_or_default();
        if events.is_empty() {
            if let Some(summary) = stream::claude_liveness_summary(raw) {
                events.push(AgentEvent::Liveness { summary });
            }
        }
        NormalizedLine {
            events,
            terminal_text,
        }
    }

    /// Normalize one line read from this child's stdout for the daemon's
    /// lifecycle drain. Unlike the stateless `normalize_line`, this updates
    /// outstanding-work tracking and demotes any `result` that does not end
    /// the daemon-fed turn (self-continuation after a background task, stale
    /// backlog) to `Liveness`, so it can never complete or fail a turn.
    pub fn normalize_stream_line(&mut self, raw: &str) -> Vec<AgentEvent> {
        let events = Self::normalize_line(raw).events;
        if self.turns.observe_line(raw) != stream::LineAttribution::Unattributed {
            return events;
        }
        events
            .into_iter()
            .flat_map(|event| match event {
                AgentEvent::TurnCompleted { usage, cost_usd } => vec![
                    AgentEvent::Liveness {
                        summary: "ignored result for a turn the daemon did not feed".into(),
                    },
                    AgentEvent::UnfedTurnUsage { usage, cost_usd },
                ],
                AgentEvent::TurnFailed {
                    message,
                    usage,
                    cost_usd,
                } => vec![
                    AgentEvent::Liveness {
                        summary: format!(
                            "ignored error result for a turn the daemon did not feed: {}",
                            message.chars().take(80).collect::<String>()
                        ),
                    },
                    AgentEvent::UnfedTurnUsage { usage, cost_usd },
                ],
                other => vec![other],
            })
            .collect()
    }

    /// True while a tool call awaits its result or a background task runs.
    pub fn has_outstanding_work(&self) -> bool {
        self.turns.has_outstanding_work()
    }

    /// Bounded description of the outstanding tool/background work.
    pub fn outstanding_work_summary(&self) -> Option<String> {
        self.turns.outstanding_work_summary()
    }

    /// Self-continued provider turns completed since the latest daemon feed.
    pub fn unfed_turns_since_feed(&self) -> u32 {
        self.turns.unfed_results_since_feed()
    }

    pub fn unfed_turn_open(&self) -> bool {
        self.turns.unfed_turn_open()
    }

    pub(super) fn failure_observation(raw: &str) -> FailureObservation {
        if raw.is_empty() {
            return FailureObservation::inert();
        }
        let Ok(value) = serde_json::from_str::<serde_json::Value>(raw) else {
            return FailureObservation::classified(
                FailureDisposition::NonFailover,
                "Claude emitted malformed stream-json",
            );
        };
        match value.get("type").and_then(|kind| kind.as_str()) {
            Some("assistant") => {
                let error = value.get("error").and_then(|error| error.as_str());
                match error {
                    Some("authentication_failed" | "billing_error" | "credit_balance_too_low") => {
                        FailureObservation::classified(
                            FailureDisposition::ProviderUnavailable,
                            format!(
                                "Claude structured provider error: {}",
                                error.expect("matched Some")
                            ),
                        )
                    }
                    Some("rate_limit") if claude_quota_text(&claude_assistant_text(&value)) => {
                        FailureObservation::classified(
                            FailureDisposition::ProviderUnavailable,
                            "Claude reported an account/session quota limit",
                        )
                    }
                    Some("rate_limit") => FailureObservation::unknown_failure(
                        "Claude rate limit did not prove account/session quota",
                    ),
                    Some("model_not_found" | "invalid_model" | "model_unavailable") => {
                        FailureObservation::classified(
                            FailureDisposition::ProfileUnavailable,
                            format!(
                                "Claude structured model error: {}",
                                error.expect("matched Some")
                            ),
                        )
                    }
                    Some("overloaded_error") => FailureObservation::classified(
                        FailureDisposition::ProviderUnavailable,
                        "Claude reported provider overload",
                    ),
                    Some("connection_error") => FailureObservation::classified(
                        FailureDisposition::RetryableSameRoute,
                        "Claude reported a connection error",
                    ),
                    Some(other)
                        if value.get("is_api_error_message").and_then(|v| v.as_bool())
                            == Some(true) =>
                    {
                        FailureObservation::unknown_failure(format!(
                            "Claude emitted unclassified API error code {other}"
                        ))
                    }
                    _ => FailureObservation::inert(),
                }
            }
            Some("rate_limit_event")
                if value
                    .pointer("/rate_limit_info/status")
                    .and_then(|v| v.as_str())
                    == Some("rejected") =>
            {
                FailureObservation::classified(
                    FailureDisposition::ProviderUnavailable,
                    "Claude rejected the request at the account quota boundary",
                )
            }
            Some("result") if value.get("is_error").and_then(|v| v.as_bool()) == Some(true) => {
                let status = value.get("api_error_status").and_then(|v| v.as_u64());
                let result = value.get("result").and_then(|v| v.as_str()).unwrap_or("");
                if status == Some(429) && claude_quota_text(result) {
                    return FailureObservation::classified(
                        FailureDisposition::ProviderUnavailable,
                        "Claude returned API status 429 with account/session quota evidence",
                    );
                }
                if status == Some(429) {
                    return FailureObservation::unknown_failure(
                        "Claude API status 429 did not prove account/session quota",
                    );
                }
                if matches!(status, Some(500 | 502 | 503 | 529)) {
                    return FailureObservation::classified(
                        FailureDisposition::ProviderUnavailable,
                        format!(
                            "Claude provider outage status {}",
                            status.expect("matched Some")
                        ),
                    );
                }
                if status == Some(404) && claude_model_unavailable_text(result) {
                    return FailureObservation::classified(
                        FailureDisposition::ProfileUnavailable,
                        "Claude reported the selected model unavailable",
                    );
                }
                if claude_auth_text(result) {
                    return FailureObservation::classified(
                        FailureDisposition::ProviderUnavailable,
                        "Claude reported missing authentication",
                    );
                }
                FailureObservation::unknown_failure(
                    "Claude terminal error did not match a bounded provider signal",
                )
            }
            Some("result") => FailureObservation::success(),
            _ => FailureObservation::inert(),
        }
    }

    pub(super) fn stderr_failure_observation(text: &str) -> FailureObservation {
        if text.len() > 16 * 1024 {
            return FailureObservation::unknown_failure(
                "Claude stderr exceeded classification bound",
            );
        }
        if text == "Invalid session ID. Must be a valid UUID."
            || text.starts_with("error: unexpected argument")
            || text.starts_with("error: invalid value")
            || text.starts_with("error: unknown option")
            || text.starts_with("error: unrecognized option")
        {
            return FailureObservation::classified(
                FailureDisposition::NonFailover,
                "Claude rejected the execution protocol or arguments",
            );
        }
        if text.is_empty() {
            FailureObservation::inert()
        } else {
            FailureObservation::unknown_failure(
                "Claude stderr did not match a bounded provider signal",
            )
        }
    }

    pub fn classify_pre_authoritative_exit(
        &self,
        status: std::process::ExitStatus,
    ) -> Option<RunnerFailure> {
        self.failures.classify_exit(status)
    }

    pub fn observed_pre_authoritative_failure(&self) -> Option<RunnerFailure> {
        self.failures.observed_failure()
    }

    pub(super) fn failure_tracker(&self) -> FailureTracker {
        self.failures.clone()
    }

    pub(super) async fn finish_stderr_until(&mut self, deadline: tokio::time::Instant) -> bool {
        let Some(mut task) = self.stderr_task.take() else {
            return true;
        };
        match tokio::time::timeout_at(deadline, &mut task).await {
            Ok(Ok(())) => true,
            Ok(Err(_)) => false,
            Err(_) => {
                task.abort();
                let _ = task.await;
                false
            }
        }
    }

    pub fn spawn(spec: &AgentSpec, agent_bin: Option<&str>) -> std::io::Result<Self> {
        Self::spawn_configured(spec, agent_bin, RestrictedMode::None, None)
    }

    /// Spawn a closed-book classifier while preserving the configured auth
    /// path. `--setting-sources ""` loads no user/project settings, hooks, or
    /// plugins, without the credential restrictions of `--bare`; the empty
    /// tool surface prevents the classifier from acquiring context beyond its
    /// supplied turn and the repo CLAUDE.md injected below.
    pub fn spawn_restricted(spec: &AgentSpec, agent_bin: Option<&str>) -> std::io::Result<Self> {
        Self::spawn_configured(spec, agent_bin, RestrictedMode::ClosedBook, None)
    }

    /// Spawn a read-only planning turn. Unlike the closed-book classifier,
    /// the planner may inspect the frozen repository, but cannot invoke Bash,
    /// write files, persist a provider session, or load user/project
    /// settings, hooks, or plugins (`--setting-sources ""`). The repo
    /// CLAUDE.md bytes are injected explicitly via `--append-system-prompt`
    /// when present (see [`read_repo_instructions`]), since Claude's native CLAUDE.md discovery is gated on
    /// the `project` settings source that this closes.
    ///
    /// `agent_mcp` is `Some` only for a planner carrying a complete managed run
    /// envelope. It adds exactly one tool — `submit_plan` — and the planner
    /// keeps its read-only `--tools` surface.
    ///
    /// The tool surface narrows what the planner reaches for; it is not what
    /// bounds the capability now in its environment. A `planner` capability is
    /// honored by `SubmitPlan` alone — `resolve_live_run_context`
    /// (`quorum-core/src/capabilities.rs:113-116,140`) admits only the `worker`
    /// and `reviewer` roles — under a once-only guard and a bounded rejection
    /// budget.
    #[allow(dead_code)] // consumed by the pending daemon decomposition coordinator
    pub fn spawn_planner(
        spec: &AgentSpec,
        agent_bin: Option<&str>,
        agent_mcp: Option<AgentMcpServer>,
    ) -> std::io::Result<Self> {
        Self::spawn_planner_in(
            spec,
            agent_bin,
            agent_mcp,
            &crate::serve::runner::RunWorkspace::LINKED_WORKTREE,
        )
    }

    /// [`Self::spawn_planner`] for a run in `workspace`. Its environment
    /// ([`crate::serve::runner::RunWorkspace::environment`]) is applied after
    /// the tool-less planner's coordination strip, so a clone-mode planner
    /// keeps `QUORUM_REPO` (not a credential) and its discovery boundary.
    pub fn spawn_planner_in(
        spec: &AgentSpec,
        agent_bin: Option<&str>,
        agent_mcp: Option<AgentMcpServer>,
        workspace: &crate::serve::runner::RunWorkspace<'_>,
    ) -> std::io::Result<Self> {
        let workspace_env = workspace.environment(&spec.worktree)?;
        Self::spawn_configured_in(
            spec,
            agent_bin,
            RestrictedMode::Planner,
            agent_mcp,
            &workspace_env,
        )
    }

    fn spawn_configured(
        spec: &AgentSpec,
        agent_bin: Option<&str>,
        restricted: RestrictedMode,
        agent_mcp: Option<AgentMcpServer>,
    ) -> std::io::Result<Self> {
        Self::spawn_configured_in(spec, agent_bin, restricted, agent_mcp, &[])
    }

    /// `workspace_env` is applied after every strip and before the shared
    /// run policy, so no strip removes it and it cannot replace the policy.
    fn spawn_configured_in(
        spec: &AgentSpec,
        agent_bin: Option<&str>,
        restricted: RestrictedMode,
        agent_mcp: Option<AgentMcpServer>,
        workspace_env: &[(String, String)],
    ) -> std::io::Result<Self> {
        // Rendered before anything is built so a broken envelope or a
        // refused instruction file spawns nothing.
        let mcp_config = agent_mcp
            .map(|_| claude_mcp_config(&spec.env_vars))
            .transpose()?;
        let repo_instructions = if restricted == RestrictedMode::None {
            None
        } else {
            read_repo_instructions(&spec.worktree)?
        };
        let bin = agent_bin.unwrap_or("claude");
        let mut cmd = Command::new(bin);
        cmd.arg("-p")
            .arg("--input-format")
            .arg("stream-json")
            .arg("--output-format")
            .arg("stream-json")
            .arg("--verbose")
            .arg("--model")
            .arg(&spec.model)
            .arg("--effort")
            .arg(&spec.effort);

        cmd.arg("--session-id").arg(&spec.session_id);

        if let Some(config) = &mcp_config {
            cmd.arg("--mcp-config")
                .arg(config)
                .arg("--strict-mcp-config");
        }

        if restricted != RestrictedMode::None {
            cmd.arg("--setting-sources")
                .arg("")
                .arg("--disable-slash-commands")
                .arg("--tools")
                .arg(match restricted {
                    RestrictedMode::Planner => "Read,Glob,Grep",
                    _ => "",
                })
                .arg("--no-session-persistence");
            if restricted == RestrictedMode::Planner {
                cmd.arg("--add-dir").arg(&spec.worktree);
            }
            // `--setting-sources ""` gates Claude's native CLAUDE.md
            // discovery along with settings/hooks/plugins, so inject the
            // repo instructions explicitly, as bytes read through
            // `untrusted_fs` — never as a path into the worktree.
            if let Some(text) = &repo_instructions {
                cmd.arg("--append-system-prompt").arg(text);
            }
        } else {
            cmd.arg("--add-dir").arg(&spec.worktree);
        }

        // In dontAsk mode every tool call OUTSIDE the allowlist is auto-denied
        // (there is no human to ask). Without --allowedTools a managed agent
        // cannot edit files, run git/gh, or signal `quorum submit` — it stalls
        // forever in awaiting-review (observed second live run). Restricted
        // classifier spawns pass an empty list in addition to `--tools ""`.
        //
        // A planner never receives the server-wide wildcard: its MCP surface is
        // exactly `submit_plan`, so any other managed tool the server advertises
        // stays auto-denied.
        let mcp_allowed_tool = match restricted {
            RestrictedMode::Planner => crate::serve::runner::PLANNER_MCP_ALLOWED_TOOL,
            _ => AGENT_MCP_ALLOWED_TOOL,
        };
        let allowed_tools = match agent_mcp {
            Some(_) if spec.allowed_tools.is_empty() => mcp_allowed_tool.to_string(),
            Some(_)
                if !spec
                    .allowed_tools
                    .split(',')
                    .any(|tool| tool == mcp_allowed_tool) =>
            {
                format!("{},{}", spec.allowed_tools, mcp_allowed_tool)
            }
            _ => spec.allowed_tools.clone(),
        };
        cmd.arg("--permission-mode")
            .arg("dontAsk")
            .arg("--allowedTools")
            .arg(allowed_tools);

        if spec.bare {
            cmd.arg("--bare");
        }

        for (k, v) in &spec.env_vars {
            cmd.env(k, v);
        }

        // A planner without an MCP server holds no endpoint authority at all,
        // so every coordination name is removed. A planner with one must keep
        // its run envelope: Claude expands the `${QUORUM_RUN_ID}` bearer in
        // `claude_mcp_config` from this process environment. GitHub and
        // daemon-home authority is stripped by the shared run policy below.
        if restricted == RestrictedMode::Planner && agent_mcp.is_none() {
            strip_coordination_env(&mut cmd);
        }
        for (k, v) in workspace_env {
            cmd.env(k, v);
        }
        let run_env = crate::serve::runner::ManagedRunEnv::create()?;
        run_env.apply(&mut cmd);
        // After every env strip, which would otherwise drop the marker.
        let tree = crate::serve::proctree::apply(&mut cmd);

        cmd.current_dir(&spec.worktree);
        cmd.stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());

        unsafe {
            cmd.pre_exec(|| {
                if libc::setpgid(0, 0) != 0 {
                    return Err(std::io::Error::last_os_error());
                }
                Ok(())
            });
        }

        Self::from_child(cmd.spawn()?, tree, Some(run_env))
    }

    fn spawn_configured_gated(
        spec: &AgentSpec,
        agent_bin: Option<&str>,
        restricted: RestrictedMode,
        agent_mcp: Option<AgentMcpServer>,
    ) -> std::io::Result<(Self, LaunchGate)> {
        let mcp_config = agent_mcp
            .map(|_| claude_mcp_config(&spec.env_vars))
            .transpose()?;
        let repo_instructions = if restricted == RestrictedMode::None {
            None
        } else {
            read_repo_instructions(&spec.worktree)?
        };
        let bin = agent_bin.unwrap_or("claude");
        let (mut cmd, gate) = gated_command(AgentKind::Claude, bin)?;
        cmd.arg("-p")
            .arg("--input-format")
            .arg("stream-json")
            .arg("--output-format")
            .arg("stream-json")
            .arg("--verbose")
            .arg("--model")
            .arg(&spec.model)
            .arg("--effort")
            .arg(&spec.effort);

        cmd.arg("--session-id").arg(&spec.session_id);

        if let Some(config) = &mcp_config {
            cmd.arg("--mcp-config")
                .arg(config)
                .arg("--strict-mcp-config");
        }

        if restricted != RestrictedMode::None {
            cmd.arg("--setting-sources")
                .arg("")
                .arg("--disable-slash-commands")
                .arg("--tools")
                .arg(match restricted {
                    RestrictedMode::Planner => "Read,Glob,Grep",
                    _ => "",
                })
                .arg("--no-session-persistence");
            if restricted == RestrictedMode::Planner {
                cmd.arg("--add-dir").arg(&spec.worktree);
            }
            if let Some(text) = &repo_instructions {
                cmd.arg("--append-system-prompt").arg(text);
            }
        } else {
            cmd.arg("--add-dir").arg(&spec.worktree);
        }

        let mcp_allowed_tool = match restricted {
            RestrictedMode::Planner => crate::serve::runner::PLANNER_MCP_ALLOWED_TOOL,
            _ => AGENT_MCP_ALLOWED_TOOL,
        };
        let allowed_tools = match agent_mcp {
            Some(_) if spec.allowed_tools.is_empty() => mcp_allowed_tool.to_string(),
            Some(_)
                if !spec
                    .allowed_tools
                    .split(',')
                    .any(|tool| tool == mcp_allowed_tool) =>
            {
                format!("{},{}", spec.allowed_tools, mcp_allowed_tool)
            }
            _ => spec.allowed_tools.clone(),
        };
        cmd.arg("--permission-mode")
            .arg("dontAsk")
            .arg("--allowedTools")
            .arg(allowed_tools);

        if spec.bare {
            cmd.arg("--bare");
        }

        for (k, v) in &spec.env_vars {
            cmd.env(k, v);
        }

        if restricted == RestrictedMode::Planner && agent_mcp.is_none() {
            strip_coordination_env(&mut cmd);
        }
        let run_env = crate::serve::runner::ManagedRunEnv::create()?;
        run_env.apply(&mut cmd);
        // After every env strip, which would otherwise drop the marker.
        let tree = crate::serve::proctree::apply(&mut cmd);

        cmd.current_dir(&spec.worktree);
        cmd.stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());

        unsafe {
            cmd.pre_exec(|| {
                if libc::setpgid(0, 0) != 0 {
                    return Err(std::io::Error::last_os_error());
                }
                Ok(())
            });
        }

        let proc = Self::from_child(cmd.spawn()?, tree, Some(run_env))?;
        let gate = gate.bind(proc.process_group_id());
        Ok((proc, gate))
    }

    fn from_child(
        mut child: Child,
        mut tree: crate::serve::proctree::TreeHandle,
        run_env: Option<crate::serve::runner::ManagedRunEnv>,
    ) -> std::io::Result<Self> {
        // `Child::id()` becomes `None` after `try_wait()` observes leader
        // exit, but descendants may still hold the process group's pipes.
        // Persist the group ID before any caller can reap the leader.
        let leader_pid = child.id().ok_or_else(|| {
            std::io::Error::other("spawned Claude process has no process-group ID")
        })?;
        tree.bind_leader(leader_pid);
        let process_group_id = leader_pid as libc::pid_t;
        let stdin = child.stdin.take().expect("stdin was piped");
        let stdout = child.stdout.take().expect("stdout was piped");
        let reader = BufReader::new(stdout);
        let stderr = BufReader::new(child.stderr.take().expect("stderr was piped"));
        let diagnostics = DiagnosticBuffer::for_kind(AgentKind::Claude);
        let failures = diagnostics.failures();
        let stderr_diagnostics = diagnostics.clone();
        let stderr_task =
            tokio::spawn(async move { capture_diagnostics(stderr, stderr_diagnostics).await });

        Ok(Self {
            child,
            process_group_id,
            process_group_reaped: false,
            tree: Some(tree),
            #[cfg(test)]
            killpg_calls: None,
            stdin,
            reader,
            line_buffer: Vec::new(),
            turns: stream::ClaudeTurnTracker::with_implicit_turn(),
            diagnostics,
            failures,
            stderr_task: Some(stderr_task),
            _run_env: run_env,
        })
    }

    pub async fn feed_turn(&mut self, json_turn: &str) -> std::io::Result<()> {
        self.failures.begin_turn();
        let (json_turn, command_uuid) = tag_user_turn(json_turn);
        self.turns.begin_fed_turn(command_uuid);
        self.stdin.write_all(json_turn.as_bytes()).await?;
        self.stdin.write_all(b"\n").await?;
        self.stdin.flush().await?;
        Ok(())
    }

    /// Complete the first deferred gated turn with the same bounded failure
    /// diagnosis used by the normal launch path. Consuming `self` lets a
    /// failed first write kill and reap the wrapper/provider group instead of
    /// leaving a released process without a usable owner.
    pub(crate) async fn feed_initial_turn(mut self, turn: &str) -> std::io::Result<Self> {
        if let Err(error) = self.feed_turn(turn).await {
            return Err(self.diagnose_first_turn_feed_failure(error, None).await);
        }
        Ok(self)
    }

    pub async fn feed_turn_until(
        &mut self,
        json_turn: &str,
        deadline: tokio::time::Instant,
    ) -> std::io::Result<()> {
        match tokio::time::timeout_at(deadline, self.feed_turn(json_turn)).await {
            Ok(result) => result,
            Err(_) => Err(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                "provider stdin feed timed out",
            )),
        }
    }

    /// A write-side `BrokenPipe` races an early Claude CLI exit. Before
    /// treating it as transient, wait briefly for the child and drain the
    /// already-bounded stderr reader. Argument and authentication failures
    /// then retain their actual diagnostic and classification irrespective of
    /// which side of the pipe race won.
    pub async fn diagnose_first_turn_feed_failure(
        mut self,
        feed_error: std::io::Error,
        turn_deadline: Option<tokio::time::Instant>,
    ) -> std::io::Error {
        let evidence_deadline = tokio::time::Instant::now() + FIRST_TURN_EXIT_EVIDENCE_TIMEOUT;
        let deadline = turn_deadline
            .map(|deadline| std::cmp::min(deadline, evidence_deadline))
            .unwrap_or(evidence_deadline);
        let status = loop {
            match self.try_wait() {
                Ok(Some(status)) => break Some(status),
                Ok(None) if tokio::time::Instant::now() >= deadline => break None,
                Ok(None) => {
                    let next_check = std::cmp::min(
                        deadline,
                        tokio::time::Instant::now() + FIRST_TURN_EXIT_POLL_INTERVAL,
                    );
                    tokio::time::sleep_until(next_check).await;
                }
                Err(error) => {
                    let _ = self.kill_and_reap().await;
                    return std::io::Error::from(RunnerFailure::classified(
                        FailureDisposition::NonFailover,
                        format!(
                            "could not inspect Claude after its first stdin feed failed: {error}"
                        ),
                        feed_error.kind(),
                    ));
                }
            }
        };

        let Some(status) = status else {
            let _ = self.kill_and_reap().await;
            return feed_error;
        };

        // The leader was reaped by `try_wait`, so `child.id()` is now None.
        // The spawn-time group ID still reaches any launcher or MCP
        // descendant holding the pipes open, and the tree marker reaches
        // descendants that left that group.
        self.kill_tree();
        // `try_wait` above reaped the leader, and this signal covered every
        // remaining member of its spawn-time group. A later Drop must not
        // signal a process group whose numeric ID may now be reused.
        self.process_group_reaped = true;
        let stderr_complete = self.finish_stderr_until(deadline).await;
        let stderr_tail = first_turn_stderr_tail(self.drain_diagnostics());
        let disposition = self
            .classify_pre_authoritative_exit(status)
            .map(|failure| failure.disposition())
            .unwrap_or(FailureDisposition::NonFailover);
        let stderr_state = if stderr_complete { "" } else { " (incomplete)" };
        std::io::Error::from(RunnerFailure::classified(
            disposition,
            format!(
                "Claude exited before accepting its first turn ({status}); stderr tail{stderr_state}: {stderr_tail}; stdin feed error: {feed_error}"
            ),
            feed_error.kind(),
        ))
    }

    /// Return the next raw stdout line, or `None` on EOF/error.
    /// Used by the daemon to preserve verbatim JSONL in session logs.
    pub async fn next_raw_line(&mut self) -> Option<String> {
        self.read_raw_line(None).await.ok().flatten()
    }

    /// Read one provider line while bounding the partial, not-yet-delimited
    /// allocation. The buffer lives on the process so cancelling a polling
    /// future cannot discard bytes already consumed from the pipe.
    pub async fn next_raw_line_bounded(
        &mut self,
        max_bytes: usize,
    ) -> std::io::Result<Option<String>> {
        self.read_raw_line(Some(max_bytes)).await
    }

    async fn read_raw_line(&mut self, max_bytes: Option<usize>) -> std::io::Result<Option<String>> {
        loop {
            let available = self.reader.fill_buf().await?;
            if available.is_empty() {
                if self.line_buffer.is_empty() {
                    return Ok(None);
                }
                return self.take_buffered_line();
            }

            if let Some(newline) = available.iter().position(|byte| *byte == b'\n') {
                if max_bytes
                    .is_some_and(|limit| self.line_buffer.len().saturating_add(newline) > limit)
                {
                    return Err(line_limit_error(max_bytes.expect("checked limit")));
                }
                self.line_buffer.extend_from_slice(&available[..newline]);
                self.reader.consume(newline + 1);
                return self.take_buffered_line();
            }

            if max_bytes
                .is_some_and(|limit| self.line_buffer.len().saturating_add(available.len()) > limit)
            {
                return Err(line_limit_error(max_bytes.expect("checked limit")));
            }
            let consumed = available.len();
            self.line_buffer.extend_from_slice(available);
            self.reader.consume(consumed);
        }
    }

    fn take_buffered_line(&mut self) -> std::io::Result<Option<String>> {
        if self.line_buffer.last() == Some(&b'\r') {
            self.line_buffer.pop();
        }
        let bytes = std::mem::take(&mut self.line_buffer);
        String::from_utf8(bytes)
            .map(|line| {
                self.failures.observe_stdout(&line);
                Some(line)
            })
            .map_err(|error| {
                self.failures
                    .observe_protocol_read_error(format!("Claude stdout is not UTF-8: {error}"));
                std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!("provider stdout is not UTF-8: {error}"),
                )
            })
    }

    pub async fn next_event(&mut self) -> Option<Event> {
        loop {
            match self.read_raw_line(None).await {
                Ok(Some(line)) => {
                    if let Some(event) = stream::parse_line(&line) {
                        return Some(event);
                    }
                }
                Ok(None) => return None,
                Err(_) => return None,
            }
        }
    }

    pub fn pid(&self) -> Option<i32> {
        self.child.id().map(|id| id as i32)
    }

    #[allow(dead_code)] // exposed for the future fallback launch owner
    pub fn process_group_id(&self) -> i32 {
        self.process_group_id
    }

    /// Immediate, synchronous `SIGKILL` of the whole agent tree: the
    /// spawn-time process group (only while `process_group_reaped` is false,
    /// so a possibly recycled numeric pgid is never signalled) plus every
    /// marker-verified descendant. Never sleeps or waits, so `Drop` uses it.
    fn kill_tree(&self) {
        let include_pgid = !self.process_group_reaped && self.process_group_id != 0;
        #[cfg(test)]
        if include_pgid {
            if let Some(calls) = &self.killpg_calls {
                calls.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
        }
        match &self.tree {
            Some(tree) => crate::serve::proctree::kill_tree_now(tree, include_pgid),
            None if include_pgid => unsafe {
                libc::killpg(self.process_group_id, libc::SIGKILL);
            },
            None => {}
        }
    }

    #[cfg(test)]
    fn track_killpg_calls(&mut self) -> std::sync::Arc<std::sync::atomic::AtomicUsize> {
        let calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        self.killpg_calls = Some(calls.clone());
        calls
    }

    /// Non-blocking check for child exit. Returns `Some(status)` if the child
    /// has already terminated, `None` if still running. `try_wait` also reaps
    /// the child on the caller's behalf when it has exited.
    pub fn try_wait(&mut self) -> std::io::Result<Option<std::process::ExitStatus>> {
        self.child.try_wait()
    }

    pub fn drain_diagnostics(&mut self) -> Vec<CapturedOutput> {
        self.diagnostics.drain()
    }

    /// Like [`Self::from_parts`] for a child spawned with `process_group(0)`:
    /// teardown kills that group instead of waiting for a natural exit.
    #[cfg(test)]
    pub fn from_parts_in_own_group(
        child: Child,
        stdin: tokio::process::ChildStdin,
        reader: BufReader<tokio::process::ChildStdout>,
    ) -> Self {
        let process_group_id = child.id().expect("fixture child is running") as i32;
        let mut proc = Self::from_parts(child, stdin, reader);
        proc.process_group_id = process_group_id;
        proc
    }

    #[cfg(test)]
    pub fn from_parts(
        child: Child,
        stdin: tokio::process::ChildStdin,
        reader: BufReader<tokio::process::ChildStdout>,
    ) -> Self {
        let diagnostics = DiagnosticBuffer::for_kind(AgentKind::Claude);
        let failures = diagnostics.failures();
        Self {
            child,
            // Test-only callers do not create a process group.
            process_group_id: 0,
            process_group_reaped: false,
            // Nor do they carry a tree marker: the inert handle kills nothing.
            tree: None,
            killpg_calls: None,
            stdin,
            reader,
            line_buffer: Vec::new(),
            turns: stream::ClaudeTurnTracker::with_implicit_turn(),
            diagnostics,
            failures,
            stderr_task: None,
            _run_env: None,
        }
    }

    pub async fn kill_and_reap(mut self) -> Vec<CapturedOutput> {
        // Always target the spawn-time process group, even when `try_wait`
        // already observed and reaped the leader. Descendants can otherwise
        // retain stdout/stderr and make the drains below wait forever. The
        // tree marker also reaches descendants that called setsid/setpgid.
        self.kill_tree();
        // Reap the child to avoid zombie accumulation
        if self.child.wait().await.is_ok() {
            self.process_group_reaped = true;
        }
        // Callers release the agent worktree only after this returns, so wait
        // (bounded and logged by proctree) until the marked tree is gone.
        if let Some(tree) = &self.tree {
            let deadline = tokio::time::Instant::now() + crate::serve::proctree::TREE_REAP_TIMEOUT;
            let _ = crate::serve::proctree::reap_tree(tree, deadline).await;
        }
        let mut terminal = Vec::new();
        while let Ok(Some(line)) = self.read_raw_line(None).await {
            terminal.push(CapturedOutput::Stdout(line));
        }
        let diagnostics = self.diagnostics.clone();
        if let Some(stderr_task) = self.stderr_task.take() {
            let _ = stderr_task.await;
        }
        terminal.extend(diagnostics.drain());
        terminal
    }
}

impl Drop for AgentProc {
    fn drop(&mut self) {
        // Synchronous and non-blocking. After a reaped leader the numeric
        // pgid is skipped; marker-verified survivors are still killed.
        self.kill_tree();
    }
}

fn first_turn_stderr_tail(output: Vec<CapturedOutput>) -> String {
    let Some(line) = output.iter().rev().find_map(|captured| match captured {
        CapturedOutput::Stderr(line) if !line.is_empty() => Some(line.as_str()),
        _ => None,
    }) else {
        return "<none captured>".into();
    };
    if line.len() <= FIRST_TURN_STDERR_TAIL_BYTES {
        return line.into();
    }
    let mut start = line.len() - FIRST_TURN_STDERR_TAIL_BYTES;
    while !line.is_char_boundary(start) {
        start += 1;
    }
    format!("…{}", &line[start..])
}

fn claude_auth_text(text: &str) -> bool {
    text.len() <= 4096
        && (text == "Not logged in · Please run /login"
            || text == "Not logged in. Please run /login")
}

fn claude_assistant_text(value: &serde_json::Value) -> String {
    let Some(content) = value.pointer("/message/content").and_then(|v| v.as_array()) else {
        return String::new();
    };
    let mut text = String::new();
    for fragment in content
        .iter()
        .filter_map(|item| item.get("text").and_then(|value| value.as_str()))
    {
        let separator = usize::from(!text.is_empty());
        if text
            .len()
            .saturating_add(separator)
            .saturating_add(fragment.len())
            > 4096
        {
            return String::new();
        }
        if !text.is_empty() {
            text.push(' ');
        }
        text.push_str(fragment);
    }
    text
}

fn claude_quota_text(text: &str) -> bool {
    if text.is_empty() || text.len() > 4096 {
        return false;
    }
    let text = text.to_ascii_lowercase();
    text.contains("session limit")
        || text.contains("account quota")
        || text.contains("credit balance is too low")
        || text.contains("billing hard limit")
        || text.contains("spend limit")
}

fn claude_model_unavailable_text(text: &str) -> bool {
    text.len() <= 4096
        && text.contains("model")
        && (text.contains("not found")
            || text.contains("does not exist")
            || text.contains("not available"))
}

/// Give a stream-json user turn a fresh `uuid`. Claude Code (verified on
/// 2.1.304) then reports `command_lifecycle` records for that exact command,
/// which lets the turn tracker attribute the following `result` exactly. Turns
/// that are not JSON user objects pass through untouched.
fn tag_user_turn(json_turn: &str) -> (std::borrow::Cow<'_, str>, Option<String>) {
    let Ok(serde_json::Value::Object(mut turn)) = serde_json::from_str(json_turn) else {
        return (std::borrow::Cow::Borrowed(json_turn), None);
    };
    if turn.get("type").and_then(|kind| kind.as_str()) != Some("user") {
        return (std::borrow::Cow::Borrowed(json_turn), None);
    }
    if let Some(existing) = turn.get("uuid").and_then(|uuid| uuid.as_str()) {
        let existing = existing.to_string();
        return (std::borrow::Cow::Borrowed(json_turn), Some(existing));
    }
    let command_uuid = uuid::Uuid::new_v4().to_string();
    turn.insert(
        "uuid".into(),
        serde_json::Value::String(command_uuid.clone()),
    );
    (
        std::borrow::Cow::Owned(serde_json::Value::Object(turn).to_string()),
        Some(command_uuid),
    )
}

fn line_limit_error(limit: usize) -> std::io::Error {
    std::io::Error::new(
        std::io::ErrorKind::InvalidData,
        format!("provider stdout line exceeded {limit}-byte limit"),
    )
}

fn normalize_event(event: Event) -> Vec<AgentEvent> {
    match event {
        Event::Result {
            result,
            usage,
            total_cost_usd,
            is_error,
            ..
        } => {
            let usage = usage.map(|usage| TokenUsage {
                input_tokens: usage.input_tokens,
                uncached_input_tokens: usage
                    .input_tokens
                    .saturating_sub(usage.cache_read_input_tokens),
                cached_input_tokens: usage.cache_read_input_tokens,
                cache_write_input_tokens: usage.cache_creation_input_tokens,
                output_tokens: usage.output_tokens,
                reasoning_tokens: 0,
            });
            if is_error.unwrap_or(false) {
                let message = stream::result_text(&result);
                vec![AgentEvent::TurnFailed {
                    message: if message.is_empty() {
                        "agent returned an error result".into()
                    } else {
                        message
                    },
                    usage,
                    cost_usd: total_cost_usd,
                }]
            } else {
                vec![AgentEvent::TurnCompleted {
                    usage,
                    cost_usd: total_cost_usd,
                }]
            }
        }
        Event::Assistant { message } => {
            let mut events = Vec::new();
            if let Some(text) = stream::assistant_text(&message) {
                events.push(AgentEvent::AssistantText { text });
            }
            if let Some(blocks) = message
                .get("content")
                .and_then(|content| content.as_array())
            {
                for block in blocks {
                    if block.get("type").and_then(|kind| kind.as_str()) == Some("tool_use") {
                        if let Some(name) = block.get("name").and_then(|name| name.as_str()) {
                            let input = block
                                .get("input")
                                .cloned()
                                .unwrap_or(serde_json::Value::Null);
                            events.push(AgentEvent::Activity {
                                kind: ActivityKind::ToolUse,
                                summary: tool_summary(name, &input),
                            });
                        }
                    }
                }
            }
            if let Some(usage) = message.get("usage") {
                let input = usage
                    .get("input_tokens")
                    .and_then(|value| value.as_i64())
                    .unwrap_or(0);
                let output = usage
                    .get("output_tokens")
                    .and_then(|value| value.as_i64())
                    .unwrap_or(0);
                if input + output > 0 {
                    events.push(AgentEvent::MidTurnUsage {
                        tokens: input + output,
                    });
                }
            }
            events
        }
        Event::ToolUse { name, input } => vec![AgentEvent::Activity {
            kind: ActivityKind::ToolUse,
            summary: tool_summary(&name, &input),
        }],
        Event::Other => vec![],
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RestrictedMode {
    None,
    ClosedBook,
    Planner,
}

/// A tool-less planner holds no run envelope at all. GitHub, Quorum-home and
/// operator authority is removed for every managed spawn by
/// `runner::ManagedRunEnv`; this removes the remaining coordination names.
fn strip_coordination_env(cmd: &mut Command) {
    for name in ["QUORUM_AGENT", "QUORUM_REPO", "QUORUM_RUN_ID"] {
        cmd.env_remove(name);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn claude_usage_separates_uncached_and_cache_read_input() {
        let event = stream::parse_line(
            r#"{"type":"result","result":"done","usage":{"input_tokens":100,"cache_read_input_tokens":80,"cache_creation_input_tokens":5,"output_tokens":7}}"#,
        )
        .unwrap();
        let events = normalize_event(event);
        match events.as_slice() {
            [AgentEvent::TurnCompleted {
                usage: Some(usage), ..
            }] => {
                assert_eq!(usage.input_tokens, 100);
                assert_eq!(usage.uncached_input_tokens, 20);
                assert_eq!(usage.cached_input_tokens, 80);
                assert_eq!(usage.cache_write_input_tokens, 5);
                assert_eq!(usage.output_tokens, 7);
            }
            other => panic!("expected completed event, got {other:?}"),
        }
    }

    async fn shell_proc(script: &str) -> AgentProc {
        let mut command = Command::new("/bin/sh");
        command
            .arg("-c")
            .arg(script)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        unsafe {
            command.pre_exec(|| {
                if libc::setpgid(0, 0) != 0 {
                    return Err(std::io::Error::last_os_error());
                }
                Ok(())
            });
        }
        // Marked exactly like the production spawn paths.
        let tree = crate::serve::proctree::apply(&mut command);
        AgentProc::from_child(command.spawn().unwrap(), tree, None).unwrap()
    }

    /// The claude CLI rejects any non-UUID --session-id before the first turn;
    /// a formatted string here respawn-loops the daemon (observed 2026-07-10).
    #[test]
    fn session_id_is_valid_uuid() {
        let sid = new_session_id();
        assert!(
            uuid::Uuid::parse_str(&sid).is_ok(),
            "claude CLI rejects any non-UUID --session-id, got: {sid}"
        );
    }

    /// Zero-token contract tests against the REAL installed claude CLI.
    ///
    /// Both 2026-07-10 live incidents (non-UUID --session-id crash-loop, then
    /// bare-agent "Not logged in" crash-loop) failed at the CLI boundary
    /// *before* any API call — fake_agent accepts anything, so only the real
    /// binary can catch them. These tests guarantee zero token spend by
    /// pointing CLAUDE_CONFIG_DIR at an empty dir and blanking every
    /// credential env var: the run can reach auth, never the API.
    ///
    /// Skipped (pass with a note) when no `claude` is on PATH (e.g. CI).
    fn claude_available() -> bool {
        std::process::Command::new("claude")
            .arg("--version")
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .map(|s| s.success())
            .unwrap_or(false)
    }

    fn no_auth_env(tmp: &std::path::Path) -> Vec<(String, String)> {
        vec![
            ("CLAUDE_CONFIG_DIR".into(), tmp.display().to_string()),
            ("ANTHROPIC_API_KEY".into(), String::new()),
            ("ANTHROPIC_AUTH_TOKEN".into(), String::new()),
            ("CLAUDE_CODE_OAUTH_TOKEN".into(), String::new()),
        ]
    }

    fn classifier_spec(worktree: &std::path::Path, bare: bool) -> AgentSpec {
        AgentSpec {
            kind: AgentKind::Claude,
            model: crate::serve::classifier::CLASSIFIER_MODEL.to_string(),
            effort: crate::serve::classifier::CLASSIFIER_EFFORT.to_string(),
            session_id: new_session_id(),
            worktree: worktree.to_path_buf(),
            bare,
            allowed_tools: String::new(),
            env_vars: vec![],
        }
    }

    const TEST_MCP_URL: &str = "http://127.0.0.1:4100/mcp";
    const TEST_CAPABILITY: &str = "run-capability-7f3a9c";

    /// A complete managed run envelope, agent MCP URL included.
    fn managed_mcp_env() -> Vec<(String, String)> {
        vec![
            ("QUORUM_REPO".into(), "owner/repo".into()),
            ("QUORUM_AGENT".into(), "Worker-test".into()),
            ("QUORUM_RUN_ID".into(), TEST_CAPABILITY.into()),
            (
                "QUORUM_AGENT_ENDPOINT".into(),
                "/tmp/quorum-agent.sock".into(),
            ),
            (AGENT_MCP_URL_ENV.into(), TEST_MCP_URL.into()),
        ]
    }

    /// The single HTTP server every attached Claude spawn must describe.
    fn assert_http_mcp_config(args: &[String]) {
        assert!(
            args.iter().any(|arg| arg == "--strict-mcp-config"),
            "{args:?}"
        );
        let config: serde_json::Value =
            serde_json::from_str(flag_value(args, "--mcp-config")).expect("mcp config is JSON");
        assert_eq!(
            config,
            serde_json::json!({"mcpServers": {"quorum": {
                "type": "http",
                "url": TEST_MCP_URL,
                "headers": {"Authorization": "Bearer ${QUORUM_RUN_ID}"},
            }}}),
            "{args:?}"
        );
        assert!(
            !args.iter().any(|arg| arg.contains(TEST_CAPABILITY)),
            "the run capability leaked into argv: {args:?}"
        );
        assert!(
            !args.iter().any(|arg| arg.contains("agent-mcp")),
            "a stdio agent-mcp server is still configured: {args:?}"
        );
    }

    /// Capture the exact argv one spawn path hands the Claude CLI, plus a
    /// marker proving whether any process ran at all.
    #[cfg(unix)]
    fn recording_claude(dir: &std::path::Path) -> (PathBuf, PathBuf) {
        use std::os::unix::fs::PermissionsExt;

        let args_path = dir.join("claude-args");
        let fake = dir.join("claude");
        std::fs::write(
            &fake,
            format!(
                "#!/bin/sh\nprintf '%s\\n' \"$@\" > '{0}.tmp'\nmv '{0}.tmp' '{0}'\n\
                 while IFS= read -r _line; do :; done\n",
                args_path.display()
            ),
        )
        .unwrap();
        std::fs::set_permissions(&fake, std::fs::Permissions::from_mode(0o755)).unwrap();
        (fake, args_path)
    }

    #[cfg(unix)]
    async fn read_recorded_args(args_path: &std::path::Path) -> Vec<String> {
        for _ in 0..200 {
            if args_path.exists() {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(25)).await;
        }
        std::fs::read_to_string(args_path)
            .expect("fake claude did not capture its argument surface")
            .lines()
            .map(str::to_string)
            .collect()
    }

    /// Worker/reviewer/rework spawn paths, ungated and gated, both describe
    /// the HTTP server and keep the capability out of argv.
    #[cfg(unix)]
    #[tokio::test]
    async fn managed_claude_spawns_render_http_mcp_without_capability_in_argv() {
        for gated in [false, true] {
            let tmp = tempfile::tempdir().unwrap();
            let (fake, args_path) = recording_claude(tmp.path());
            let mut spec = classifier_spec(tmp.path(), true);
            spec.allowed_tools = ALLOWED_TOOLS.into();
            spec.env_vars = managed_mcp_env();
            let server = Some(crate::serve::runner::AGENT_MCP_SERVER);
            let proc = if gated {
                let (proc, gate) = AgentProc::spawn_configured_gated(
                    &spec,
                    fake.to_str(),
                    RestrictedMode::None,
                    server,
                )
                .unwrap();
                gate.release(crate::serve::runner::RunnerProc::Claude(proc))
                    .await
                    .unwrap()
            } else {
                crate::serve::runner::RunnerProc::Claude(
                    AgentProc::spawn_configured(&spec, fake.to_str(), RestrictedMode::None, server)
                        .unwrap(),
                )
            };
            let args = read_recorded_args(&args_path).await;
            let _ = proc.kill_and_reap().await;
            assert_http_mcp_config(&args);
            assert!(args.iter().any(|arg| arg == "--bare"), "{args:?}");
            assert!(
                flag_value(&args, "--allowedTools")
                    .split(',')
                    .any(|tool| tool == AGENT_MCP_ALLOWED_TOOL),
                "{args:?}"
            );
        }
    }

    /// An attach decision without a complete HTTP envelope is a loud
    /// configuration error on every spawn path, and nothing is spawned.
    #[cfg(unix)]
    #[tokio::test]
    async fn attached_claude_spawn_without_url_or_capability_spawns_nothing() {
        for missing in [AGENT_MCP_URL_ENV, "QUORUM_RUN_ID"] {
            for empty in [false, true] {
                let tmp = tempfile::tempdir().unwrap();
                let (fake, args_path) = recording_claude(tmp.path());
                let mut spec = classifier_spec(tmp.path(), false);
                spec.env_vars = managed_mcp_env();
                if empty {
                    spec.env_vars
                        .iter_mut()
                        .filter(|(name, _)| name == missing)
                        .for_each(|(_, value)| value.clear());
                } else {
                    spec.env_vars.retain(|(name, _)| name != missing);
                }
                let server = Some(crate::serve::runner::AGENT_MCP_SERVER);
                let errors = [
                    AgentProc::spawn_configured(&spec, fake.to_str(), RestrictedMode::None, server)
                        .err(),
                    AgentProc::spawn_configured_gated(
                        &spec,
                        fake.to_str(),
                        RestrictedMode::None,
                        server,
                    )
                    .err(),
                    AgentProc::spawn_planner(&spec, fake.to_str(), server).err(),
                ];
                for error in errors {
                    let error = error.expect("an incomplete HTTP envelope must refuse to spawn");
                    assert_eq!(error.kind(), std::io::ErrorKind::InvalidInput);
                    let message = error.to_string();
                    assert!(message.contains(missing), "{message}");
                    assert!(message.contains("no stdio fallback"), "{message}");
                }
                tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                assert!(!args_path.exists(), "a refused spawn ran a provider");
            }
        }
    }

    fn launch_request<'a>(
        worktree: &'a std::path::Path,
        environment: &'a [(String, String)],
        mode: LaunchMode,
    ) -> LaunchRequest<'a> {
        LaunchRequest {
            workspace: crate::serve::runner::RunWorkspace::LINKED_WORKTREE,
            runner: AgentKind::Claude,
            model: "claude-opus-4-6",
            effort: "high",
            worktree,
            prompt: "ping",
            environment,
            mode,
            continuation_id: None,
            managed: None,
        }
    }

    fn adapter_config(executable: Option<&str>) -> AdapterConfig<'_> {
        AdapterConfig {
            executable,
            claude_bare: true,
            claude_allowed_tools: ALLOWED_TOOLS,
            codex_sandbox: "workspace-write",
            grok: Default::default(),
            external: None,
        }
    }

    /// A Normal launch carrying a run capability but no agent MCP URL fails
    /// loudly on both launch paths — even when the rest of the envelope is
    /// too incomplete for the attach decision — and spawns nothing.
    #[cfg(unix)]
    #[tokio::test]
    async fn normal_launch_with_capability_but_no_url_fails_loudly() {
        for complete_envelope in [true, false] {
            let tmp = tempfile::tempdir().unwrap();
            let (fake, args_path) = recording_claude(tmp.path());
            let mut environment = managed_mcp_env();
            environment.retain(|(name, _)| name != AGENT_MCP_URL_ENV);
            if !complete_envelope {
                environment.retain(|(name, _)| name != "QUORUM_AGENT");
            }
            let request = launch_request(tmp.path(), &environment, LaunchMode::Normal);
            let config = adapter_config(fake.to_str());
            let errors = [
                AgentProc::launch(&request, &config).await.err(),
                AgentProc::launch_gated(&request, &config).await.err(),
            ];
            for error in errors {
                let error = error.expect("a capability without a URL must refuse to launch");
                assert_eq!(error.kind(), std::io::ErrorKind::InvalidInput);
                assert!(error.to_string().contains(AGENT_MCP_URL_ENV), "{error}");
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            assert!(!args_path.exists(), "a refused launch ran a provider");
        }
    }

    /// Closed-book launches and runs without a capability attach no MCP, and
    /// a Normal managed launch attaches the HTTP server.
    #[cfg(unix)]
    #[tokio::test]
    async fn launch_attaches_http_mcp_only_for_managed_normal_runs() {
        for (mode, environment, attached) in [
            (LaunchMode::Normal, managed_mcp_env(), true),
            (LaunchMode::Restricted, managed_mcp_env(), false),
            (
                LaunchMode::Normal,
                vec![(AGENT_MCP_URL_ENV.into(), TEST_MCP_URL.into())],
                false,
            ),
        ] {
            let tmp = tempfile::tempdir().unwrap();
            let (fake, args_path) = recording_claude(tmp.path());
            let request = launch_request(tmp.path(), &environment, mode);
            let config = adapter_config(fake.to_str());
            let proc = AgentProc::launch(&request, &config).await.unwrap();
            let args = read_recorded_args(&args_path).await;
            let _ = proc.kill_and_reap().await;
            assert!(args.iter().any(|arg| arg == "--bare"), "{args:?}");
            if attached {
                assert_http_mcp_config(&args);
            } else {
                for absent in ["--mcp-config", "--strict-mcp-config"] {
                    assert!(!args.iter().any(|arg| arg == absent), "{mode:?}: {args:?}");
                }
            }
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn managed_mcp_claude_child_scrubs_ambient_authority() {
        use std::ffi::OsString;
        use std::os::unix::fs::PermissionsExt;

        static ENV_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

        struct EnvRestore {
            name: &'static str,
            previous: Option<OsString>,
        }

        impl EnvRestore {
            fn poison(name: &'static str, value: &str) -> Self {
                let previous = std::env::var_os(name);
                std::env::set_var(name, value);
                Self { name, previous }
            }
        }

        impl Drop for EnvRestore {
            fn drop(&mut self) {
                if let Some(value) = self.previous.take() {
                    std::env::set_var(self.name, value);
                } else {
                    std::env::remove_var(self.name);
                }
            }
        }

        let _environment = ENV_LOCK.lock().await;
        let _gh = EnvRestore::poison("GH_TOKEN", "ambient-gh-token");
        let _github = EnvRestore::poison("GITHUB_TOKEN", "ambient-github-token");
        let _quorum_home = EnvRestore::poison("QUORUM_HOME", "/ambient/quorum-home");
        let _gh_config = EnvRestore::poison("GH_CONFIG_DIR", "/ambient/gh-config");
        let _orchestrator = EnvRestore::poison("QUORUM_ORCHESTRATOR_TOKEN", "ambient-token");

        let root = tempfile::tempdir().unwrap();
        let capture = root.path().join("claude-environment.log");
        // Publish the capture with rename: the poll below treats existence as
        // completion, so a truncating `>` redirect would expose partial lines.
        // With HTTP MCP there is no stdio child: the managed provider process
        // itself is what must hold no ambient authority.
        let fake_claude = root.path().join("claude");
        std::fs::write(
            &fake_claude,
            format!(
                "#!/bin/sh\n\\
                 {{\n\\
                   printf 'repo=%s\\n' \"$QUORUM_REPO\"\n\\
                   printf 'agent=%s\\n' \"$QUORUM_AGENT\"\n\\
                   printf 'run=%s\\n' \"$QUORUM_RUN_ID\"\n\\
                   printf 'endpoint=%s\\n' \"$QUORUM_AGENT_ENDPOINT\"\n\\
                   printf 'mcp_url=%s\\n' \"$QUORUM_AGENT_MCP_URL\"\n\\
                   printf 'gh=%s\\n' \"$GH_TOKEN\"\n\\
                   printf 'github=%s\\n' \"$GITHUB_TOKEN\"\n\\
                   printf 'quorum_home=%s\\n' \"$QUORUM_HOME\"\n\\
                   printf 'gh_config=%s\\n' \"$GH_CONFIG_DIR\"\n\\
                   printf 'orchestrator=%s\\n' \"$QUORUM_ORCHESTRATOR_TOKEN\"\n\\
                   printf 'arg=%s\\n' \"$@\"\n\\
                 }} > '{capture}.partial' && mv '{capture}.partial' '{capture}'\n\\
                 while IFS= read -r _line; do :; done\n",
                capture = capture.display()
            ),
        )
        .unwrap();
        std::fs::set_permissions(&fake_claude, std::fs::Permissions::from_mode(0o755)).unwrap();

        let mut spec = classifier_spec(root.path(), true);
        spec.env_vars = managed_mcp_env();
        let proc = AgentProc::spawn_configured(
            &spec,
            fake_claude.to_str(),
            RestrictedMode::None,
            Some(crate::serve::runner::AGENT_MCP_SERVER),
        )
        .unwrap();
        for _ in 0..100 {
            if capture.exists() {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(25)).await;
        }
        let _ = proc.kill_and_reap().await;

        let captured = std::fs::read_to_string(&capture)
            .expect("managed Claude did not report its environment");
        assert!(!captured.contains("arg=agent-mcp\n"), "{captured}");
        assert!(captured.contains("arg=--bare\n"), "{captured}");
        assert!(
            captured.contains(&format!("mcp_url={TEST_MCP_URL}\n")),
            "{captured}"
        );
        assert!(captured.contains("repo=owner/repo\n"), "{captured}");
        assert!(captured.contains("agent=Worker-test\n"), "{captured}");
        assert!(
            captured.contains(&format!("run={TEST_CAPABILITY}\n")),
            "{captured}"
        );
        assert!(
            !captured.contains(&format!("arg={TEST_CAPABILITY}")),
            "{captured}"
        );
        assert!(
            captured.contains("endpoint=/tmp/quorum-agent.sock\n"),
            "{captured}"
        );
        for absent in ["gh=\n", "github=\n", "quorum_home=\n", "orchestrator=\n"] {
            assert!(captured.contains(absent), "{captured}");
        }
        crate::serve::runner::assert_run_private_gh_config(&captured, "/ambient/gh-config");
    }

    #[tokio::test]
    async fn feed_turn_tags_each_user_turn_with_a_fresh_command_uuid() {
        let mut proc = shell_proc("read -r a; read -r b; printf '%s\n%s\n' \"$a\" \"$b\"").await;
        proc.feed_turn(&user_turn("one")).await.unwrap();
        proc.feed_turn(&user_turn("two")).await.unwrap();
        let first: serde_json::Value =
            serde_json::from_str(&proc.next_raw_line().await.unwrap()).unwrap();
        let second: serde_json::Value =
            serde_json::from_str(&proc.next_raw_line().await.unwrap()).unwrap();
        for turn in [&first, &second] {
            let uuid = turn["uuid"].as_str().expect("fed turn carries a uuid");
            assert_eq!(uuid::Uuid::parse_str(uuid).unwrap().get_version_num(), 4);
            assert_eq!(turn["message"]["role"], "user");
        }
        assert_ne!(first["uuid"], second["uuid"]);
        assert_eq!(first["message"]["content"], "one");
        let _ = proc.kill_and_reap().await;

        // Non-JSON or non-user payloads are written verbatim.
        assert_eq!(tag_user_turn("done").0, "done");
        assert!(tag_user_turn("done").1.is_none());
        let control = r#"{"type":"control_request"}"#;
        assert_eq!(tag_user_turn(control).0, control);
    }

    #[tokio::test]
    async fn unfed_result_normalizes_to_liveness_never_a_turn_terminal() {
        let mut proc = shell_proc("sleep 5").await;
        let fed = r#"{"type":"result","result":"fed","total_cost_usd":1.0}"#;
        let unfed = r#"{"type":"result","result":"bg","total_cost_usd":2.0}"#;
        let unfed_error = r#"{"type":"result","result":"boom","is_error":true}"#;
        assert!(matches!(
            proc.normalize_stream_line(fed).as_slice(),
            [AgentEvent::TurnCompleted { .. }]
        ));
        for line in [unfed, unfed_error] {
            assert!(
                matches!(
                    proc.normalize_stream_line(line).as_slice(),
                    [
                        AgentEvent::Liveness { .. },
                        AgentEvent::UnfedTurnUsage { .. }
                    ]
                ),
                "{line}"
            );
        }
        // The next daemon feed opens a new attributable turn.
        proc.feed_turn(&user_turn("next")).await.unwrap();
        assert!(matches!(
            proc.normalize_stream_line(fed).as_slice(),
            [AgentEvent::TurnCompleted { .. }]
        ));
        let _ = proc.kill_and_reap().await;
    }

    /// Provider boundary: the real CLI reports `command_lifecycle` for the
    /// daemon's tagged turn before its `result`, so attribution is exact even
    /// on an auth-failure terminal.
    #[tokio::test]
    async fn real_cli_attributes_tagged_turn_result_via_command_lifecycle() {
        if !claude_available() {
            eprintln!("skipped: no claude binary on PATH");
            return;
        }
        let tmp = tempfile::tempdir().unwrap();
        let mut spec = classifier_spec(tmp.path(), true);
        spec.env_vars = no_auth_env(tmp.path());
        let mut proc = AgentProc::spawn(&spec, None).expect("spawn claude");
        proc.feed_turn(&user_turn("ping")).await.expect("feed turn");
        let mut saw_lifecycle = false;
        let terminal = tokio::time::timeout(std::time::Duration::from_secs(60), async {
            while let Some(line) = proc.next_raw_line().await {
                saw_lifecycle |= line.contains(r#""type":"command_lifecycle""#);
                let events = proc.normalize_stream_line(&line);
                if events.iter().any(|event| {
                    matches!(
                        event,
                        AgentEvent::TurnCompleted { .. } | AgentEvent::TurnFailed { .. }
                    )
                }) {
                    return true;
                }
            }
            false
        })
        .await
        .expect("claude produced no terminal within 60s");
        let _ = proc.kill_and_reap().await;
        assert!(
            saw_lifecycle,
            "CLI no longer reports command_lifecycle records"
        );
        assert!(terminal, "the fed turn's result must be attributed to it");
    }

    /// Positive contract: a production-built spec must clear the CLI's
    /// argument validation. Any stream event back (init, assistant,
    /// result — even an auth-failure result) proves the args parsed;
    /// instant exit with no events is exactly the crash-loop signature.
    #[tokio::test]
    async fn real_cli_accepts_production_agent_spec_args() {
        if !claude_available() {
            eprintln!("skipped: no claude binary on PATH");
            return;
        }
        let tmp = tempfile::tempdir().unwrap();
        let probe = AuthorizationProbe::bind();
        let mut spec = classifier_spec(tmp.path(), true);
        spec.env_vars = no_auth_env(tmp.path());
        spec.env_vars.extend(probe.managed_env());

        let mut proc = AgentProc::spawn_configured(
            &spec,
            None,
            RestrictedMode::None,
            Some(crate::serve::runner::AGENT_MCP_SERVER),
        )
        .expect("spawn claude with strict MCP config");
        proc.feed_turn(&user_turn("ping")).await.expect("feed turn");
        let event = tokio::time::timeout(std::time::Duration::from_secs(60), proc.next_event())
            .await
            .expect("claude produced no event within 60s — args may hang the CLI");
        let authorization = probe.first_authorization().await;
        let _terminal_output = proc.kill_and_reap().await;
        assert_eq!(
            authorization.as_deref(),
            Some(format!("Bearer {TEST_CAPABILITY}").as_str()),
            "the real CLI must expand the env bearer in the HTTP MCP request"
        );
        assert!(
            event.is_some(),
            "claude exited without emitting any stream event — the AgentSpec \
             argument surface was rejected at CLI validation (crash-loop class)"
        );
    }

    /// The closed-book Claude launch surface must remain accepted by the real
    /// CLI while using normal (non-bare) auth semantics.
    #[tokio::test]
    async fn real_cli_accepts_restricted_classifier_spec_args() {
        if !claude_available() {
            eprintln!("skipped: no claude binary on PATH");
            return;
        }
        let tmp = tempfile::tempdir().unwrap();
        // Exercise the injected repository instruction argument.
        std::fs::write(tmp.path().join("CLAUDE.md"), "# Repo rules\n- be brief\n").unwrap();
        let mut spec = classifier_spec(tmp.path(), false);
        spec.env_vars = no_auth_env(tmp.path());

        let mut proc = AgentProc::spawn_restricted(&spec, None).expect("spawn claude");
        proc.feed_turn(&user_turn("ping")).await.expect("feed turn");
        let event = tokio::time::timeout(std::time::Duration::from_secs(60), proc.next_event())
            .await
            .expect("restricted claude produced no event within 60s — args may hang the CLI");
        let _terminal_output = proc.kill_and_reap().await;
        assert!(
            event.is_some(),
            "claude exited without emitting any stream event — the restricted \
             classifier argument surface was rejected at CLI validation"
        );
    }

    /// Planner-specific read-only arguments must clear the real CLI parser.
    /// Blanked credentials make this a zero-token boundary test.
    #[tokio::test]
    async fn real_cli_accepts_restricted_planner_spec_args() {
        if !claude_available() {
            eprintln!("skipped: no claude binary on PATH");
            return;
        }
        let tmp = tempfile::tempdir().unwrap();
        // Exercise the injected repository instruction argument.
        std::fs::write(tmp.path().join("CLAUDE.md"), "# Repo rules\n- be brief\n").unwrap();
        let mut spec = classifier_spec(tmp.path(), false);
        spec.model = "claude-opus-4-6".into();
        spec.effort = "high".into();
        spec.allowed_tools = "Read,Glob,Grep".into();
        spec.env_vars = no_auth_env(tmp.path());

        let mut proc = AgentProc::spawn_planner(&spec, None, None).expect("spawn planner claude");
        proc.feed_turn(&user_turn("return an empty JSON object"))
            .await
            .expect("feed planner turn");
        let event = tokio::time::timeout(std::time::Duration::from_secs(60), proc.next_event())
            .await
            .expect("planner claude produced no event within 60s");
        let _ = proc.kill_and_reap().await;
        assert!(
            event.is_some(),
            "claude rejected the planner argument boundary before authentication"
        );
    }

    /// A loopback HTTP listener that records the `Authorization` header of
    /// every request and answers 503, standing in for the agent MCP so a
    /// real CLI test can observe what Claude actually sends.
    struct AuthorizationProbe {
        url: String,
        seen: std::sync::Arc<std::sync::Mutex<Vec<Option<String>>>>,
    }

    impl AuthorizationProbe {
        fn bind() -> Self {
            use std::io::{BufRead, Write};

            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let url = format!("http://{}/mcp", listener.local_addr().unwrap());
            let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
            let recorded = std::sync::Arc::clone(&seen);
            std::thread::spawn(move || {
                for stream in listener.incoming() {
                    let Ok(mut stream) = stream else { return };
                    let mut reader = std::io::BufReader::new(stream.try_clone().unwrap());
                    let mut authorization = None;
                    let mut line = String::new();
                    while reader.read_line(&mut line).is_ok_and(|read| read > 0) {
                        if line == "\r\n" {
                            break;
                        }
                        if let Some((name, value)) = line.split_once(':') {
                            if name.eq_ignore_ascii_case("authorization") {
                                authorization = Some(value.trim().to_string());
                            }
                        }
                        line.clear();
                    }
                    recorded.lock().unwrap().push(authorization);
                    let _ = stream.write_all(
                        b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                    );
                }
            });
            Self { url, seen }
        }

        /// The managed envelope pointed at this probe.
        fn managed_env(&self) -> Vec<(String, String)> {
            let mut environment = managed_mcp_env();
            for (name, value) in &mut environment {
                if name == AGENT_MCP_URL_ENV {
                    value.clone_from(&self.url);
                }
            }
            environment
        }

        /// The first request's `Authorization`, waiting briefly for Claude
        /// to connect; `None` if no request arrived or it had no header.
        async fn first_authorization(&self) -> Option<String> {
            for _ in 0..400 {
                if let Some(first) = self.seen.lock().unwrap().first() {
                    return first.clone();
                }
                tokio::time::sleep(std::time::Duration::from_millis(25)).await;
            }
            None
        }
    }

    /// Real-CLI planner boundary: the planner flag set (`--setting-sources
    /// ""`, read-only `--tools`) must not suppress the attached MCP server
    /// (`--safe-mode` once silently did). The real CLI dials the HTTP server
    /// with the env-expanded bearer before any model call, so blanked
    /// credentials keep this zero-token.
    #[cfg(unix)]
    #[tokio::test]
    async fn real_cli_planner_dials_http_mcp_with_env_bearer() {
        if !claude_available() {
            eprintln!("skipped: no claude binary on PATH");
            return;
        }
        let tmp = tempfile::tempdir().unwrap();
        let probe = AuthorizationProbe::bind();
        let mut spec = planner_spec(tmp.path());
        spec.env_vars = no_auth_env(tmp.path());
        spec.env_vars.extend(probe.managed_env());

        let mut proc =
            AgentProc::spawn_planner(&spec, None, Some(crate::serve::runner::AGENT_MCP_SERVER))
                .expect("spawn planner claude with HTTP MCP");
        proc.feed_turn(&user_turn("return an empty JSON object"))
            .await
            .expect("feed planner turn");
        let authorization = probe.first_authorization().await;
        let _ = proc.kill_and_reap().await;
        assert_eq!(
            authorization.as_deref(),
            Some(format!("Bearer {TEST_CAPABILITY}").as_str()),
            "the planner never reached its HTTP MCP server with the run bearer"
        );
    }

    fn planner_spec(worktree: &std::path::Path) -> AgentSpec {
        let mut spec = classifier_spec(worktree, false);
        spec.model = "claude-opus-4-6".into();
        spec.effort = "high".into();
        spec.allowed_tools = "Read,Glob,Grep".into();
        spec
    }

    /// Capture the exact argv a planner spawn hands the Claude CLI. The fake
    /// binary renames its capture into place so a partially written file can
    /// never be read as the complete argument surface.
    #[cfg(unix)]
    async fn capture_planner_args(
        dir: &std::path::Path,
        spec: &AgentSpec,
        agent_mcp: Option<AgentMcpServer>,
    ) -> Vec<String> {
        let (fake, args_path) = recording_claude(dir);
        let proc = AgentProc::spawn_planner(spec, fake.to_str(), agent_mcp).unwrap();
        let captured = read_recorded_args(&args_path).await;
        let _ = proc.kill_and_reap().await;
        captured
    }

    fn flag_value<'a>(args: &'a [String], flag: &str) -> &'a str {
        let index = args
            .iter()
            .position(|arg| arg == flag)
            .unwrap_or_else(|| panic!("{flag} missing from planner arguments {args:?}"));
        args.get(index + 1)
            .unwrap_or_else(|| panic!("{flag} carried no value in {args:?}"))
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn planner_launch_passes_no_provider_budget() {
        let tmp = tempfile::tempdir().unwrap();
        let spec = planner_spec(tmp.path());
        let args = capture_planner_args(tmp.path(), &spec, None).await;
        // Owner decision: no provider spend ceiling on planning turns for now.
        assert!(!args.iter().any(|arg| arg == "--max-budget-usd"));
    }

    /// The planner's MCP surface is exactly one tool. The server-wide wildcard
    /// workers and reviewers carry would hand the planner every managed
    /// GitHub and lifecycle operation the endpoint advertises.
    #[cfg(unix)]
    #[tokio::test]
    async fn claude_planner_with_mcp_allows_only_submit_plan() {
        let tmp = tempfile::tempdir().unwrap();
        let mut spec = planner_spec(tmp.path());
        spec.env_vars = managed_mcp_env();
        let args = capture_planner_args(
            tmp.path(),
            &spec,
            Some(crate::serve::runner::AGENT_MCP_SERVER),
        )
        .await;

        // The planner path renders the same HTTP server, capability-free argv.
        assert_http_mcp_config(&args);
        assert_eq!(
            crate::serve::runner::PLANNER_MCP_ALLOWED_TOOL,
            "mcp__quorum__submit_plan"
        );

        let allowed = flag_value(&args, "--allowedTools");
        assert!(
            allowed
                .split(',')
                .any(|tool| tool == crate::serve::runner::PLANNER_MCP_ALLOWED_TOOL),
            "planner allowlist {allowed} omits submit_plan"
        );
        assert_eq!(
            allowed
                .split(',')
                .filter(|tool| tool.starts_with("mcp__"))
                .collect::<Vec<_>>(),
            vec![crate::serve::runner::PLANNER_MCP_ALLOWED_TOOL],
            "planner MCP allowlist {allowed} must agree with its quorum server key"
        );
        assert!(
            !allowed.contains("mcp__quorum__*"),
            "planner allowlist {allowed} carries the server-wide wildcard"
        );
        // The read-only inspection surface must survive: dontAsk auto-denies
        // every tool outside --allowedTools.
        for tool in ["Read", "Glob", "Grep"] {
            assert!(
                allowed.split(',').any(|allowed| allowed == tool),
                "planner allowlist {allowed} dropped {tool}"
            );
        }
        assert_eq!(flag_value(&args, "--tools"), "Read,Glob,Grep");
        assert_eq!(flag_value(&args, "--setting-sources"), "");
        assert!(
            !args.iter().any(|arg| arg == "--safe-mode"),
            "planner still carries the flag that silently suppressed its MCP server: {args:?}"
        );
    }

    /// `None` must leave the historical planner surface byte-identical: no MCP
    /// flags and no MCP tool anywhere in the allowlist.
    #[cfg(unix)]
    #[tokio::test]
    async fn claude_planner_without_envelope_has_no_mcp() {
        let tmp = tempfile::tempdir().unwrap();
        let spec = planner_spec(tmp.path());
        let args = capture_planner_args(tmp.path(), &spec, None).await;

        for absent in ["--mcp-config", "--strict-mcp-config"] {
            assert!(
                !args.iter().any(|arg| arg == absent),
                "tool-less planner carries {absent}: {args:?}"
            );
        }
        assert!(
            !args.iter().any(|arg| arg.contains("mcp__")),
            "tool-less planner carries an MCP tool: {args:?}"
        );
        assert_eq!(flag_value(&args, "--allowedTools"), "Read,Glob,Grep");
        assert_eq!(flag_value(&args, "--tools"), "Read,Glob,Grep");
        assert_eq!(flag_value(&args, "--setting-sources"), "");
        assert!(
            !args.iter().any(|arg| arg == "--safe-mode"),
            "tool-less planner still carries --safe-mode: {args:?}"
        );
    }

    /// Every restricted spawn path: (mode, gated).
    const RESTRICTED_PATHS: [(RestrictedMode, bool); 4] = [
        (RestrictedMode::ClosedBook, false),
        (RestrictedMode::ClosedBook, true),
        (RestrictedMode::Planner, false),
        (RestrictedMode::Planner, true),
    ];

    /// Spawn one restricted path against a recording fake and return its
    /// argv, or the spawn error. On error, asserts no provider ran.
    #[cfg(unix)]
    async fn spawn_restricted_path(
        worktree: &std::path::Path,
        mode: RestrictedMode,
        gated: bool,
    ) -> std::io::Result<Vec<String>> {
        let (fake, args_path) = recording_claude(worktree);
        let spec = planner_spec(worktree);
        let spawned = if gated {
            match AgentProc::spawn_configured_gated(&spec, fake.to_str(), mode, None) {
                Ok((proc, gate)) => Ok(gate
                    .release(crate::serve::runner::RunnerProc::Claude(proc))
                    .await
                    .unwrap()),
                Err(e) => Err(e),
            }
        } else {
            AgentProc::spawn_configured(&spec, fake.to_str(), mode, None)
                .map(crate::serve::runner::RunnerProc::Claude)
        };
        match spawned {
            Ok(proc) => {
                let args = read_recorded_args(&args_path).await;
                let _ = proc.kill_and_reap().await;
                Ok(args)
            }
            Err(e) => {
                tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                assert!(!args_path.exists(), "a refused spawn ran a provider");
                Err(e)
            }
        }
    }

    /// `--setting-sources ""` gates Claude's native CLAUDE.md discovery, so a
    /// restricted spawn injects it explicitly when present — as bytes read
    /// through `untrusted_fs`, never as a path into the worktree — and
    /// injects nothing when absent or empty.
    #[cfg(unix)]
    #[tokio::test]
    async fn claude_restricted_injects_claude_md_bytes_only_when_present() {
        const BODY: &str = "# Repo customizations\nline two\n";
        for (mode, gated) in RESTRICTED_PATHS {
            for content in [None, Some(""), Some(BODY)] {
                let tmp = tempfile::tempdir().unwrap();
                let claude_md = tmp.path().join("CLAUDE.md");
                if let Some(content) = content {
                    std::fs::write(&claude_md, content).unwrap();
                }
                let args = spawn_restricted_path(tmp.path(), mode, gated)
                    .await
                    .expect("restricted spawn");
                let context = format!("{mode:?} gated={gated} content={content:?}: {args:?}");
                assert!(
                    !args.iter().any(|arg| arg == "--append-system-prompt-file"),
                    "{context}"
                );
                assert!(
                    !args
                        .iter()
                        .any(|arg| arg.contains(&*claude_md.to_string_lossy())),
                    "an argv element names the worktree instruction file: {context}"
                );
                if mode == RestrictedMode::ClosedBook {
                    // The closed-book run receives no worktree path at all.
                    assert!(
                        !args
                            .iter()
                            .any(|arg| arg.contains(&*tmp.path().to_string_lossy())),
                        "{context}"
                    );
                }
                // The bare-agent and settings gates are unchanged.
                assert_eq!(flag_value(&args, "--setting-sources"), "", "{context}");
                assert!(!args.iter().any(|arg| arg == "--bare"), "{context}");
                if content == Some(BODY) {
                    // The recorder prints one argv element per line, so the
                    // multi-line value follows the flag across lines.
                    let index = args
                        .iter()
                        .position(|arg| arg == "--append-system-prompt")
                        .unwrap_or_else(|| panic!("instructions not injected: {context}"));
                    assert_eq!(args[index + 1..index + 3].join("\n") + "\n", BODY);
                } else {
                    assert!(
                        !args.iter().any(|arg| arg == "--append-system-prompt"),
                        "{context}"
                    );
                }
            }
        }
    }

    /// Regression: a repository may track CLAUDE.md as a symbolic link to
    /// another tracked file (this repository does: CLAUDE.md ->
    /// AGENT_GUIDE.md), and the frozen planner view keeps the link. One
    /// in-tree hop is resolved through `untrusted_fs` and its bytes are
    /// injected; no argv element names the link or its target path.
    #[cfg(unix)]
    #[tokio::test]
    async fn claude_restricted_follows_one_in_tree_claude_md_link() {
        const BODY: &str = "# Agent guide\nshared rules\n";
        for target in ["AGENT_GUIDE.md", "docs/guide.md"] {
            for (mode, gated) in RESTRICTED_PATHS {
                let tmp = tempfile::tempdir().unwrap();
                let target_path = tmp.path().join(target);
                std::fs::create_dir_all(target_path.parent().unwrap()).unwrap();
                std::fs::write(&target_path, BODY).unwrap();
                std::os::unix::fs::symlink(target, tmp.path().join("CLAUDE.md")).unwrap();
                let args = spawn_restricted_path(tmp.path(), mode, gated)
                    .await
                    .unwrap_or_else(|e| panic!("{target} {mode:?} gated={gated}: {e}"));
                let context = format!("{target} {mode:?} gated={gated}: {args:?}");
                let index = args
                    .iter()
                    .position(|arg| arg == "--append-system-prompt")
                    .unwrap_or_else(|| panic!("instructions not injected: {context}"));
                assert_eq!(
                    args[index + 1..index + 3].join("\n") + "\n",
                    BODY,
                    "{context}"
                );
                assert!(
                    !args
                        .iter()
                        .any(|arg| arg.contains("CLAUDE.md") || arg.contains(target)),
                    "{context}"
                );
            }
        }
    }

    /// HARDEN H3: a run-controlled worktree may replace its instruction file
    /// with a symbolic link to a secret, a hard link to it, a FIFO, a
    /// directory, or an over-cap file. Every restricted spawn path refuses
    /// it loudly, spawns nothing, and the secret never reaches an argv
    /// element or an error message.
    #[cfg(unix)]
    #[tokio::test]
    async fn claude_restricted_refuses_hostile_claude_md_without_leaking() {
        const SENTINEL: &str = "H3-SENTINEL-secret-4b1d";
        let outside = tempfile::tempdir().unwrap();
        let secret = outside.path().join("secret");
        std::fs::write(&secret, SENTINEL).unwrap();

        type Plant = fn(&std::path::Path, &std::path::Path);
        let plants: [(&str, Plant); 11] = [
            ("symlink", |secret, md| {
                std::os::unix::fs::symlink(secret, md).unwrap()
            }),
            ("dangling symlink", |secret, md| {
                std::os::unix::fs::symlink(secret.with_file_name("missing"), md).unwrap()
            }),
            ("dangling relative symlink", |_, md| {
                std::os::unix::fs::symlink("missing.md", md).unwrap()
            }),
            ("dot-dot symlink", |secret, md| {
                // `../<tmp>/secret` style escape; refused by its `..`.
                let escape = std::path::Path::new("..").join(
                    secret
                        .strip_prefix(md.parent().unwrap().parent().unwrap())
                        .unwrap_or(secret),
                );
                std::os::unix::fs::symlink(escape, md).unwrap()
            }),
            ("symlink chain", |secret, md| {
                let hop = md.with_file_name("hop.md");
                std::os::unix::fs::symlink(secret, &hop).unwrap();
                std::os::unix::fs::symlink("hop.md", md).unwrap()
            }),
            ("symlink through linked dir", |secret, md| {
                let dir = md.with_file_name("docs");
                std::os::unix::fs::symlink(secret.parent().unwrap(), &dir).unwrap();
                std::os::unix::fs::symlink("docs/secret", md).unwrap()
            }),
            ("symlink to hard link", |secret, md| {
                std::fs::hard_link(secret, md.with_file_name("guide.md")).unwrap();
                std::os::unix::fs::symlink("guide.md", md).unwrap()
            }),
            ("hard link", |secret, md| {
                std::fs::hard_link(secret, md).unwrap()
            }),
            ("fifo", |_, md| {
                let path = std::ffi::CString::new(md.as_os_str().as_encoded_bytes()).unwrap();
                assert_eq!(unsafe { libc::mkfifo(path.as_ptr(), 0o600) }, 0);
            }),
            ("directory", |_, md| std::fs::create_dir(md).unwrap()),
            ("over cap", |_, md| {
                let mut body = SENTINEL.to_string();
                body.push_str(&"x".repeat(REPO_INSTRUCTIONS_CAP as usize));
                std::fs::write(md, body).unwrap();
            }),
        ];
        for (name, plant) in plants {
            for (mode, gated) in RESTRICTED_PATHS {
                let tmp = tempfile::tempdir().unwrap();
                plant(&secret, &tmp.path().join("CLAUDE.md"));
                let error = spawn_restricted_path(tmp.path(), mode, gated)
                    .await
                    .expect_err(&format!("{name} {mode:?} gated={gated} must refuse"));
                let message = error.to_string();
                assert!(
                    message.contains("repository instruction file refused"),
                    "{name}: {message}"
                );
                assert!(!message.contains(SENTINEL), "{name}: {message}");
            }
        }
        // The secret itself is untouched.
        assert_eq!(std::fs::read_to_string(&secret).unwrap(), SENTINEL);
    }

    /// Non-restricted spawns keep their existing discovery: no instruction
    /// bytes are read or injected, and a hostile file does not fail them.
    #[cfg(unix)]
    #[tokio::test]
    async fn claude_normal_spawn_does_not_read_claude_md() {
        let outside = tempfile::tempdir().unwrap();
        let secret = outside.path().join("secret");
        std::fs::write(&secret, "H3-SENTINEL-normal").unwrap();
        let tmp = tempfile::tempdir().unwrap();
        std::os::unix::fs::symlink(&secret, tmp.path().join("CLAUDE.md")).unwrap();
        let args = spawn_restricted_path(tmp.path(), RestrictedMode::None, false)
            .await
            .expect("normal spawn");
        assert!(
            !args
                .iter()
                .any(|arg| arg.starts_with("--append-system-prompt")),
            "{args:?}"
        );
        assert!(
            !args.iter().any(|arg| arg.contains("H3-SENTINEL")),
            "{args:?}"
        );
    }

    /// Claude expands the `${QUORUM_RUN_ID}` bearer from the planner process
    /// environment, so the run envelope must survive exactly when the tool is
    /// attached — and never when it is not. GitHub credentials never survive
    /// either way.
    #[cfg(unix)]
    #[tokio::test]
    async fn claude_planner_run_envelope_survives_only_with_mcp() {
        use std::os::unix::fs::PermissionsExt;

        let tmp = tempfile::tempdir().unwrap();
        let capture = tmp.path().join("env");
        let fake = tmp.path().join("claude");
        std::fs::write(
            &fake,
            format!(
                r#"#!/bin/sh
printf '{{"repo":"%s","agent":"%s","run":"%s","endpoint":"%s","home":"%s","gh":"%s"}}\n' \
  "$QUORUM_REPO" "$QUORUM_AGENT" "$QUORUM_RUN_ID" "$QUORUM_AGENT_ENDPOINT" \
  "$QUORUM_HOME" "$GH_TOKEN" > '{0}.tmp'
mv '{0}.tmp' '{0}'
while IFS= read -r _line; do :; done
"#,
                capture.display()
            ),
        )
        .unwrap();
        std::fs::set_permissions(&fake, std::fs::Permissions::from_mode(0o755)).unwrap();

        let envelope = vec![
            ("QUORUM_REPO".to_string(), "owner/repo".to_string()),
            ("QUORUM_AGENT".to_string(), "Planner-test".to_string()),
            ("QUORUM_RUN_ID".to_string(), "run-capability".to_string()),
            (
                "QUORUM_AGENT_ENDPOINT".to_string(),
                "/tmp/quorum-planner.sock".to_string(),
            ),
            (AGENT_MCP_URL_ENV.to_string(), TEST_MCP_URL.to_string()),
            ("QUORUM_HOME".to_string(), "home-authority".to_string()),
            ("GH_TOKEN".to_string(), "gh-authority".to_string()),
        ];

        for (agent_mcp, expect_envelope) in [
            (Some(crate::serve::runner::AGENT_MCP_SERVER), true),
            (None, false),
        ] {
            let _ = std::fs::remove_file(&capture);
            let mut spec = planner_spec(tmp.path());
            spec.env_vars = envelope.clone();
            let proc = AgentProc::spawn_planner(&spec, fake.to_str(), agent_mcp).unwrap();
            for _ in 0..200 {
                if capture.exists() {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(25)).await;
            }
            let observed: serde_json::Value = serde_json::from_str(
                &std::fs::read_to_string(&capture).expect("planner did not report its environment"),
            )
            .unwrap();
            let _ = proc.kill_and_reap().await;

            if expect_envelope {
                assert_eq!(observed["repo"], "owner/repo");
                assert_eq!(observed["agent"], "Planner-test");
                assert_eq!(observed["run"], "run-capability");
                assert_eq!(observed["endpoint"], "/tmp/quorum-planner.sock");
            } else {
                for name in ["repo", "agent", "run"] {
                    assert_eq!(observed[name], "", "{name} reached a tool-less planner");
                }
            }
            // Never reachable in either shape.
            assert_eq!(observed["home"], "");
            assert_eq!(observed["gh"], "");
        }
    }

    /// Negative control pinning the #297 failure mode: a non-UUID session id
    /// must make the CLI exit with NO stream events. If this ever starts
    /// emitting events, the CLI relaxed its validation and the positive
    /// test's discriminator needs a rethink.
    #[tokio::test]
    async fn real_cli_rejects_non_uuid_session_id() {
        if !claude_available() {
            eprintln!("skipped: no claude binary on PATH");
            return;
        }
        let tmp = tempfile::tempdir().unwrap();
        let mut spec = classifier_spec(tmp.path(), true);
        spec.session_id = "classifier-1".into();
        spec.env_vars = no_auth_env(tmp.path());

        let mut proc = AgentProc::spawn(&spec, None).expect("spawn claude");
        let _ = proc.feed_turn(&user_turn("ping")).await; // may fail: process already dead
        let event = tokio::time::timeout(std::time::Duration::from_secs(60), proc.next_event())
            .await
            .expect("claude neither exited nor emitted within 60s");
        let _terminal_output = proc.kill_and_reap().await;
        assert!(
            event.is_none(),
            "claude accepted a non-UUID --session-id — CLI validation changed"
        );
    }

    /// The real CLI must not be retried as a transient pipe failure when it
    /// rejects an argument before it ever reads the initial stream-json turn.
    /// Repeat the boundary because the write can race the parser's early exit:
    /// every observed EPIPE must retain the CLI's stderr diagnosis.
    #[cfg(unix)]
    #[tokio::test]
    async fn real_cli_invalid_flag_first_turn_exit_is_non_failover() {
        use std::os::unix::fs::PermissionsExt;

        if !claude_available() {
            eprintln!("skipped: no claude binary on PATH");
            return;
        }
        let tmp = tempfile::tempdir().unwrap();
        let wrapper = tmp.path().join("claude-invalid-flag");
        std::fs::write(
            &wrapper,
            "#!/bin/sh\nexec claude --quorum-invalid-first-turn-flag \"$@\"\n",
        )
        .unwrap();
        std::fs::set_permissions(&wrapper, std::fs::Permissions::from_mode(0o755)).unwrap();

        for attempt in 0..20 {
            let mut spec = classifier_spec(tmp.path(), true);
            spec.env_vars = no_auth_env(tmp.path());
            let mut proc = AgentProc::spawn(&spec, wrapper.to_str()).unwrap();
            let feed = proc.feed_turn(&user_turn("ping")).await;
            let error = match feed {
                Err(error) => proc.diagnose_first_turn_feed_failure(error, None).await,
                Ok(()) => {
                    // The pipe write won, but the CLI still exits before
                    // consuming it. Waiting here exercises the other side of
                    // the race before asking the same shared helper to
                    // diagnose the resulting closed pipe.
                    tokio::time::timeout(std::time::Duration::from_secs(5), async {
                        loop {
                            if proc.try_wait().unwrap().is_some() {
                                break;
                            }
                            tokio::time::sleep(FIRST_TURN_EXIT_POLL_INTERVAL).await;
                        }
                    })
                    .await
                    .expect("real Claude did not reject the invalid flag");
                    let error = proc
                        .feed_turn(&user_turn("second write after CLI exit"))
                        .await
                        .expect_err("Claude accepted a turn after exiting");
                    proc.diagnose_first_turn_feed_failure(error, None).await
                }
            };
            let failure = error
                .get_ref()
                .and_then(|source| source.downcast_ref::<RunnerFailure>())
                .expect("early Claude exit must retain its classified failure");
            assert_eq!(
                failure.disposition(),
                FailureDisposition::NonFailover,
                "attempt {attempt}: {error}"
            );
            assert!(
                error.to_string().contains("unknown option"),
                "attempt {attempt}: {error}"
            );
        }
    }

    #[tokio::test]
    async fn first_turn_exit_kills_descendant_group_after_leader_is_reaped() {
        let mut proc = shell_proc("trap '' HUP; (trap '' HUP; exec sleep 30) & exit 2").await;
        let process_group_id = proc.process_group_id;

        let status = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                if let Some(status) = proc.try_wait().unwrap() {
                    return status;
                }
                tokio::time::sleep(FIRST_TURN_EXIT_POLL_INTERVAL).await;
            }
        })
        .await
        .expect("fixture leader did not exit");
        assert_eq!(status.code(), Some(2));
        assert!(
            proc.child.id().is_none(),
            "test must exercise diagnosis after try_wait loses the leader ID"
        );
        assert_eq!(
            unsafe { libc::killpg(process_group_id, 0) },
            0,
            "fixture descendant must still hold the process group"
        );

        // A sibling test forking concurrently can briefly inherit the stdin
        // read end (until its exec closes the CLOEXEC copy), so one write may
        // still land. Retry, bounded, until the pipe reports the closed reader.
        let feed_error = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                match proc
                    .feed_turn(&user_turn("first turn after CLI exit"))
                    .await
                {
                    Err(error) => return error,
                    Ok(()) => tokio::time::sleep(FIRST_TURN_EXIT_POLL_INTERVAL).await,
                }
            }
        })
        .await
        .expect("fixture kept accepting turns after its leader exited");
        let error = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            proc.diagnose_first_turn_feed_failure(feed_error, None),
        )
        .await
        .expect("post-exit diagnosis hung on a descendant-held pipe");
        assert!(error
            .to_string()
            .contains("exited before accepting its first turn"));

        let group_gone = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while unsafe { libc::killpg(process_group_id, 0) } == 0 {
                tokio::time::sleep(FIRST_TURN_EXIT_POLL_INTERVAL).await;
            }
        })
        .await
        .is_ok();
        if !group_gone {
            unsafe {
                libc::killpg(process_group_id, libc::SIGKILL);
            }
        }
        assert!(group_gone, "Claude descendant process group was not reaped");
    }

    #[tokio::test]
    async fn drop_kills_process_group() {
        let mut proc = shell_proc("sleep 300 & printf 'ready\\n'; wait").await;
        assert_eq!(proc.next_raw_line().await.as_deref(), Some("ready"));
        let process_group_id = proc.process_group_id;

        drop(proc);

        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                if unsafe { libc::killpg(process_group_id, 0) } == -1
                    && std::io::Error::last_os_error().raw_os_error() == Some(libc::ESRCH)
                {
                    return;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("Drop did not kill the Claude process group");
    }

    #[tokio::test]
    async fn kill_and_reap_disarms_drop_kill_guard() {
        let mut proc = shell_proc("exec sleep 300").await;
        let calls = proc.track_killpg_calls();

        proc.kill_and_reap().await;

        assert_eq!(
            calls.load(std::sync::atomic::Ordering::Relaxed),
            1,
            "Drop must not signal a process group after kill_and_reap reaped its leader"
        );
    }

    /// Spawn a marked Claude-shaped `AgentProc` whose leader starts a
    /// `setsid` grandchild that appends to `<dir>/f` forever. Returns the
    /// proc and the grandchild pid once the grandchild is running.
    #[cfg(target_os = "linux")]
    async fn setsid_writer_proc(dir: &std::path::Path) -> (AgentProc, libc::pid_t) {
        let dir = dir.to_str().expect("utf-8 tempdir");
        let pid_file = format!("{dir}/escaped.pid");
        let script = format!(
            "setsid sh -c 'echo $$ > \"$1.tmp\"; mv \"$1.tmp\" \"$1\"; \
             while :; do echo x >> \"$2/f\"; sleep 0.05; done' sh '{pid_file}' '{dir}' & \
             while [ ! -s '{pid_file}' ]; do sleep 0.01; done; printf 'ready\\n'; wait"
        );
        let mut proc = shell_proc(&script).await;
        let ready = tokio::time::timeout(std::time::Duration::from_secs(10), proc.next_raw_line())
            .await
            .expect("setsid fixture never became ready");
        assert_eq!(ready.as_deref(), Some("ready"));
        let pid: libc::pid_t = std::fs::read_to_string(&pid_file)
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        // The fixture is only meaningful if the grandchild really escaped the
        // spawn-time process group that the old killpg-only path targeted.
        assert_ne!(unsafe { libc::getpgid(pid) }, proc.process_group_id);
        assert_ne!(unsafe { libc::getsid(pid) }, unsafe {
            libc::getsid(proc.process_group_id)
        });
        (proc, pid)
    }

    #[cfg(target_os = "linux")]
    fn pid_alive(pid: libc::pid_t) -> bool {
        unsafe { libc::kill(pid, 0) == 0 }
    }

    /// Wait (bounded) for `kill(pid, 0)` to report ESRCH. Callers first assert
    /// the tree has no live member, so this only covers init reaping the
    /// already-dead, reparented zombie.
    #[cfg(target_os = "linux")]
    async fn wait_pid_esrch(pid: libc::pid_t) -> bool {
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                if unsafe { libc::kill(pid, 0) } == -1
                    && std::io::Error::last_os_error().raw_os_error() == Some(libc::ESRCH)
                {
                    return;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .is_ok()
    }

    #[cfg(target_os = "linux")]
    fn git(args: &[&str]) -> std::process::Output {
        std::process::Command::new("git")
            .args(["-c", "user.email=test@test.com", "-c", "user.name=Test"])
            .args(["-c", "commit.gpgsign=false"])
            .args(args)
            .output()
            .unwrap()
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn kill_and_reap_kills_setsid_grandchild_before_worktree_removal() {
        let root = tempfile::tempdir().unwrap();
        let repo = root.path().join("repo");
        let worktree = root.path().join("wt");
        std::fs::create_dir(&repo).unwrap();
        let repo_s = repo.to_str().unwrap();
        let worktree_s = worktree.to_str().unwrap();
        assert!(git(&["-C", repo_s, "init", "-b", "main"]).status.success());
        assert!(
            git(&["-C", repo_s, "commit", "--allow-empty", "-m", "init"])
                .status
                .success()
        );
        let add = git(&["-C", repo_s, "worktree", "add", "-b", "agent", worktree_s]);
        assert!(
            add.status.success(),
            "{}",
            String::from_utf8_lossy(&add.stderr)
        );

        let (proc, grandchild) = setsid_writer_proc(&worktree).await;
        let tree = proc.tree.clone().expect("spawned proc is marked");
        assert!(pid_alive(grandchild));

        let _ = tokio::time::timeout(std::time::Duration::from_secs(30), proc.kill_and_reap())
            .await
            .expect("kill_and_reap hung on an escaped descendant");

        assert!(
            crate::serve::proctree::members(&tree).is_empty(),
            "kill_and_reap returned while the agent tree still had live members"
        );
        assert!(
            wait_pid_esrch(grandchild).await,
            "setsid grandchild {grandchild} survived kill_and_reap"
        );
        let remove = git(&["-C", repo_s, "worktree", "remove", "--force", worktree_s]);
        assert!(
            remove.status.success(),
            "git worktree remove failed: {}",
            String::from_utf8_lossy(&remove.stderr)
        );
        assert!(!worktree.exists(), "worktree directory reappeared");
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn kill_and_reap_spares_other_agent_trees_and_the_daemon() {
        let dir_a = tempfile::tempdir().unwrap();
        let dir_b = tempfile::tempdir().unwrap();
        let (proc_a, grandchild_a) = setsid_writer_proc(dir_a.path()).await;
        let (proc_b, grandchild_b) = setsid_writer_proc(dir_b.path()).await;
        let leader_b = proc_b.pid().expect("leader b running");

        let _ = tokio::time::timeout(std::time::Duration::from_secs(30), proc_a.kill_and_reap())
            .await
            .expect("kill_and_reap hung");
        assert!(
            wait_pid_esrch(grandchild_a).await,
            "agent A grandchild survived"
        );

        assert!(pid_alive(unsafe { libc::getpid() }));
        assert!(
            pid_alive(leader_b),
            "tearing down agent A killed agent B's leader"
        );
        assert!(
            pid_alive(grandchild_b),
            "tearing down agent A killed agent B's setsid grandchild"
        );

        let _ = tokio::time::timeout(std::time::Duration::from_secs(30), proc_b.kill_and_reap())
            .await
            .expect("kill_and_reap hung");
        assert!(
            wait_pid_esrch(grandchild_b).await,
            "agent B grandchild survived"
        );
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn drop_kills_setsid_grandchild_without_blocking() {
        let dir = tempfile::tempdir().unwrap();
        let (proc, grandchild) = setsid_writer_proc(dir.path()).await;

        let started = std::time::Instant::now();
        drop(proc);
        let elapsed = started.elapsed();

        assert!(
            elapsed < std::time::Duration::from_secs(1),
            "Drop blocked for {elapsed:?}"
        );
        assert!(
            wait_pid_esrch(grandchild).await,
            "Drop did not kill the setsid grandchild {grandchild}"
        );
    }

    /// #206: reviewers are instructed to invoke the pinned `pr-review` skill;
    /// without `Skill` in the allowlist the invocation is auto-denied under
    /// dontAsk and the review silently degrades to an unstructured read.
    #[test]
    fn allowed_tools_include_skill() {
        assert!(ALLOWED_TOOLS.split(',').any(|t| t == "Skill"));
    }

    /// #220: allowed_tools flows through AgentSpec — a custom list must reach
    /// the spawn site unchanged (not silently replaced by the default constant).
    #[test]
    fn agent_spec_carries_allowed_tools() {
        let spec = AgentSpec {
            kind: AgentKind::Claude,
            model: "opus".into(),
            effort: "high".into(),
            session_id: "sid".into(),
            worktree: PathBuf::from("/tmp"),
            bare: false,
            allowed_tools: "Bash,Read".to_string(),
            env_vars: vec![],
        };
        assert_eq!(spec.allowed_tools, "Bash,Read");
    }

    /// Default ALLOWED_TOOLS constant contains the baseline tool set.
    #[test]
    fn default_allowed_tools_contains_baseline() {
        let tools: Vec<&str> = ALLOWED_TOOLS.split(',').collect();
        for expected in ["Bash", "Read", "Edit", "Write", "Glob", "Grep"] {
            assert!(tools.contains(&expected), "missing {expected}");
        }
    }

    #[test]
    fn user_turn_has_type_role_and_content() {
        let turn = user_turn("hello world");
        let parsed: serde_json::Value = serde_json::from_str(&turn).unwrap();
        assert_eq!(parsed["type"], "user");
        assert_eq!(
            parsed["message"]["role"], "user",
            "claude CLI exits 1 on turns without message.role"
        );
        assert_eq!(parsed["message"]["content"], "hello world");
    }

    #[test]
    fn real_claude_quota_and_auth_fixtures_are_provider_wide() {
        // Captured from Claude Code 2.1.229 at the real stream-json boundary.
        let quota = r#"{"type":"assistant","message":{"model":"<synthetic>","content":[{"type":"text","text":"You've hit your session limit"}]},"error":"rate_limit","is_api_error_message":true}"#;
        let auth = r#"{"type":"assistant","message":{"model":"<synthetic>","content":[{"type":"text","text":"Not logged in · Please run /login"}]},"error":"authentication_failed","is_api_error_message":true}"#;
        for fixture in [quota, auth] {
            assert_eq!(
                AgentProc::failure_observation(fixture).disposition,
                Some(FailureDisposition::ProviderUnavailable)
            );
        }
    }

    #[test]
    fn claude_http_429_requires_account_or_session_quota_evidence() {
        let quota = r#"{"type":"result","result":"You've hit your session limit","is_error":true,"api_error_status":429}"#;
        assert_eq!(
            AgentProc::failure_observation(quota).disposition,
            Some(FailureDisposition::ProviderUnavailable)
        );

        for transient in [
            r#"{"type":"result","result":"upstream rate limit exceeded","is_error":true,"api_error_status":429}"#,
            r#"{"type":"assistant","message":{"content":[{"type":"text","text":"upstream rate limit exceeded"}]},"error":"rate_limit","is_api_error_message":true}"#,
        ] {
            let observation = AgentProc::failure_observation(transient);
            assert_eq!(observation.disposition, None);
            assert!(observation.unknown_failure);
        }
    }

    #[test]
    fn claude_model_fixture_is_profile_scoped_and_unknown_is_fail_safe() {
        let model = r#"{"type":"assistant","message":{"model":"<synthetic>"},"error":"model_not_found","is_api_error_message":true}"#;
        assert_eq!(
            AgentProc::failure_observation(model).disposition,
            Some(FailureDisposition::ProfileUnavailable)
        );

        let unknown = r#"{"type":"assistant","message":{"content":"future failure"},"error":"future_provider_code","is_api_error_message":true}"#;
        let observation = AgentProc::failure_observation(unknown);
        assert!(observation.disposition.is_none());
        assert!(observation.unknown_failure);
    }

    #[test]
    fn claude_semantic_text_never_enters_provider_taxonomy() {
        for text in [
            "cargo test failed; I will fix the compilation error",
            "I reported failed through quorum react",
            "I reported blocked through quorum react",
            "I reported needs-info through quorum react",
            "BLOCKING review finding: the state transition is unsafe",
        ] {
            let line = serde_json::json!({
                "type": "assistant",
                "message": {"content": text}
            })
            .to_string();
            let observation = AgentProc::failure_observation(&line);
            assert_eq!(observation, FailureObservation::inert(), "{text}");
        }
    }

    #[tokio::test]
    async fn claude_quota_is_available_before_persistent_child_exit() {
        let mut proc = shell_proc(
            "printf '%s\\n' \
             '{\"type\":\"assistant\",\"message\":{\"model\":\"<synthetic>\"},\"error\":\"rate_limit\",\"is_api_error_message\":true}' \
             '{\"type\":\"result\",\"result\":\"session limit\",\"is_error\":true,\"api_error_status\":429}'; \
             exec sleep 30",
        )
        .await;
        let _ = proc.next_raw_line().await;
        let _ = proc.next_raw_line().await;
        assert_eq!(
            proc.observed_pre_authoritative_failure()
                .unwrap()
                .disposition(),
            FailureDisposition::ProviderUnavailable
        );
        proc.kill_and_reap().await;
    }

    #[tokio::test]
    async fn persistent_claude_tracker_is_scoped_to_each_managed_turn() {
        let mut proc = shell_proc(
            "IFS= read -r first; \
             printf '%s\\n' '{\"type\":\"result\",\"result\":\"submitted\",\"is_error\":false}'; \
             IFS= read -r second; \
             printf '%s\\n' '{\"type\":\"assistant\",\"message\":{\"content\":[{\"type\":\"text\",\"text\":\"Not logged in · Please run /login\"}]},\"error\":\"authentication_failed\",\"is_api_error_message\":true}'; \
             exec sleep 30",
        )
        .await;

        proc.feed_turn(&user_turn("initial work")).await.unwrap();
        let _ = proc.next_raw_line().await.unwrap();
        assert!(proc.observed_pre_authoritative_failure().is_none());

        proc.feed_turn(&user_turn("review requested changes"))
            .await
            .unwrap();
        let _ = proc.next_raw_line().await.unwrap();
        assert_eq!(
            proc.observed_pre_authoritative_failure()
                .unwrap()
                .disposition(),
            FailureDisposition::ProviderUnavailable
        );
        proc.kill_and_reap().await;
    }

    #[tokio::test]
    async fn claude_boundary_bounds_stderr_drains_terminal_output_and_reaps() {
        // 17618 bytes must stay above runner::DIAGNOSTIC_LINE_BYTES (16384) and 306
        // lines above runner::DIAGNOSTIC_CAPACITY (256) — both constants are private
        // to runner, so mirror the margins its own unit tests use (+1234 / +50).
        // `exec sleep` (not `sleep`) so the shell never forks a grandchild: killpg
        // races a concurrent fork(), and a child born after the kernel's group scan
        // starts with an empty pending-signal set, survives as an orphan, and holds
        // the stderr pipe open until it exits on its own — a 30s hang, not a deadlock.
        let mut proc = shell_proc(
            "printf '\\377invalid\\n' >&2; \
             head -c 17618 /dev/zero | tr '\\000' x >&2; echo >&2; \
             i=0; while [ $i -lt 306 ]; do echo claude-stderr-$i >&2; i=$((i+1)); done; \
             printf '%s\\n%s\\n' '{\"type\":\"provider.ready\"}' \
               '{\"type\":\"result\",\"result\":\"trailing\"}'; \
             exec sleep 30",
        )
        .await;
        let pid = proc.pid().unwrap();
        // 30s catches a genuine deadlock without reporting CPU contention as one.
        let ready = tokio::time::timeout(std::time::Duration::from_secs(30), proc.next_raw_line())
            .await
            .expect("provider never finished stderr")
            .expect("provider stdout ended before ready");
        assert!(ready.contains("provider.ready"));
        let output = tokio::time::timeout(std::time::Duration::from_secs(30), proc.kill_and_reap())
            .await
            .expect("kill_and_reap deadlocked");
        assert!(
            output.len() <= 259,
            "two markers, bounded stderr, and one stdout"
        );
        assert!(output.iter().any(
            |line| matches!(line, CapturedOutput::StderrTruncated { dropped } if *dropped > 0)
        ));
        assert!(output.iter().any(
            |line| matches!(line, CapturedOutput::StderrBytesTruncated { dropped } if *dropped > 0)
        ));
        assert!(output
            .iter()
            .any(|line| matches!(line, CapturedOutput::Stdout(text) if text.contains("trailing"))));
        assert!(output.iter().any(
            |line| matches!(line, CapturedOutput::Stderr(text) if text == "claude-stderr-305")
        ));
        assert_eq!(unsafe { libc::kill(pid, 0) }, -1, "child was not reaped");
    }
}

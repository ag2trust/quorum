//! Command-line surface (clap). clap handles `--help`/usage errors itself, exiting 2 —
//! which matches our usage-error exit code.

use clap::{Parser, Subcommand};
use std::path::PathBuf;

const fn long_version() -> &'static str {
    concat!(
        env!("CARGO_PKG_VERSION"),
        " (",
        env!("QUORUM_GIT_SHA_SHORT"),
        ")",
    )
}

pub fn short_version() -> &'static str {
    env!("QUORUM_GIT_DESCRIBE")
}

/// Commit SHA embedded independently of the human-readable version string.
/// `git describe` is just a tag for an exact-tag release, so it cannot be the
/// sole source of the running build's identity.
pub fn build_sha_short() -> &'static str {
    env!("QUORUM_GIT_SHA_SHORT")
}

#[derive(Parser)]
#[command(
    name = "quorum",
    version = long_version(),
    about = "Local, daemon-managed coding agents",
    // We define our own `help` subcommand below (the agent cheat-sheet, recovery-safe).
    // Without this, clap auto-generates a generic `help` that would collide with ours.
    disable_help_subcommand = true
)]
pub struct Cli {
    #[command(subcommand)]
    pub command: Command,
}

#[derive(Subcommand)]
#[allow(clippy::large_enum_variant)]
pub enum Command {
    /// Create ~/.quorum/, the database, and run migrations (idempotent).
    Init,
    /// Wipe ALL state — drop the database and recreate a clean schema. Requires `--yes`.
    Reset {
        /// Confirm the destructive wipe. Without it, `reset` refuses (exit 2) — no accidental wipe.
        #[arg(long)]
        yes: bool,
    },
    /// Create a new open task. Body (free text) via --body-stdin or --body-file.
    TaskCreate {
        #[arg(long = "created-by")]
        created_by: String,
        #[arg(long)]
        title: String,
        #[arg(long)]
        priority: Option<i64>,
        /// JSON array of labels, e.g. '["ui","p1"]'.
        #[arg(long)]
        labels: Option<String>,
        /// JSON of non-authoritative external refs. PR association requires --review-pr,
        /// --review-only, or --continue-pr; refs.pr is rejected.
        #[arg(long)]
        refs: Option<String>,
        /// JSON array of task ids this task depends on, e.g. '[1,3]'. Claim (auto-pick AND
        /// explicit --task-id) skips this task until every listed dep is `closed` (reviewed
        /// + finalized). Validated as a JSON array of ints at create — malformed exits 2.
        #[arg(long = "depends-on")]
        depends_on: Option<String>,
        /// Create a review + remediate task (starts in in-review). The PR number is stored in
        /// refs.pr. Blocking findings, failed CI, or merge conflicts enter bounded rework with a
        /// daemon-managed remediation worker on the same PR.
        #[arg(long = "review-pr", conflicts_with_all = ["continue_pr", "review_only"])]
        review_pr: Option<i64>,
        /// Create a reviewer-only task for PR N (starts in in-review). Reviewers review the PR;
        /// Quorum never reworks it. Approval merges normally. Requested changes, failed CI, or a
        /// merge conflict close the task as `done` with refs.review_outcome, a findings note, a
        /// daemon-owned GitHub REQUEST_CHANGES review, and an owner alert — no remediation worker.
        #[arg(long = "review-only", value_name = "N", conflicts_with_all = ["continue_pr", "review_pr"])]
        review_only: Option<i64>,
        /// Continue implementation from an existing PR. Starts as an open implementation task;
        /// the daemon provisions the worker from this PR rather than the configured base.
        #[arg(long = "continue-pr", conflicts_with_all = ["review_pr", "review_only"])]
        continue_pr: Option<i64>,
        /// Local branch to target. Defaults to this repository's configured daemon base branch.
        #[arg(long = "base-branch")]
        base_branch: Option<String>,
        #[arg(long = "body-stdin")]
        body_stdin: bool,
        #[arg(long = "body-file")]
        body_file: Option<PathBuf>,
        /// Target repo as owner/name (e.g. ag2trust/quorum). Routes to that repo's DB
        /// instead of resolving from cwd/env.
        #[arg(long)]
        repo: Option<String>,
    },
    /// Update a task: transition status, set refs/body, or append a note. The single
    /// task-transition command — replaces the former `task-release` and `task-cancel`.
    ///
    /// Valid `--status` values and their guards:
    ///   `open`      — assignee-only, from `claimed` (release/give-up semantics).
    ///   `cancelled` — creator OR assignee, from non-terminal (won't-do).
    ///   Omitted     — metadata-only update (body/refs/note). Assignee guard if
    ///                  claimed; creator guard if unclaimed (open + no assignee).
    ///
    /// `done` is NOT settable via task-update — use `quorum submit` (finished work)
    /// or `quorum task-close` (manual close). This prevents marking tasks done while
    /// PRs remain unreviewed/unmerged.
    ///
    /// `--note-stdin`/`--note-file` appends a breadcrumb to the task's note history. Notes
    /// have **no assignee guard** (any agent can leave one) and can be combined with the
    /// other field updates in the same call. A daemon-managed run may use only this
    /// note operation; its task and agent are derived from the run capability and must
    /// agree with the required flags.
    ///
    /// Verdict transitions are daemon-managed only — use `quorum submit --verdict`.
    TaskUpdate {
        #[arg(long)]
        agent: String,
        #[arg(long = "task-id")]
        task_id: i64,
        /// Current task revision. Required when changing body, refs, or dependencies.
        /// A stale revision, a no-op edit, or the 3-edit limit is refused (exit 1) with
        /// a message naming the cause.
        #[arg(long = "expected-revision")]
        expected_revision: Option<i64>,
        #[arg(long)]
        status: Option<String>,
        #[arg(long)]
        refs: Option<String>,
        #[arg(long = "body-stdin", conflicts_with = "note_stdin")]
        body_stdin: bool,
        #[arg(long = "body-file")]
        body_file: Option<PathBuf>,
        /// Read a free-text note from stdin and append it to the task's history.
        #[arg(long = "note-stdin")]
        note_stdin: bool,
        /// Read a free-text note from a file and append it to the task's history.
        #[arg(long = "note-file")]
        note_file: Option<PathBuf>,
        /// Replace this task's dependency list. JSON array of task ids, e.g. '[1,3]'.
        /// Pass '[]' to clear all dependencies. Creator or assignee guard; blocked on
        /// done and cancelled tasks, and on failed tasks unless the daemon parked them.
        #[arg(long = "depends-on")]
        depends_on: Option<String>,
    },
    /// List tasks, optionally filtered by status/label/assignee. `--brief` returns summary rows
    /// (no body) for a token-cheap queue scan; the full body is one `task-get <id>` away.
    TaskList {
        #[arg(long)]
        status: Option<String>,
        #[arg(long)]
        label: Option<String>,
        #[arg(long)]
        assignee: Option<String>,
        /// Summary rows only — id, title, labels, priority, status, assignee, ready (omits body).
        #[arg(long)]
        brief: bool,
    },
    /// Fetch a single task by id.
    TaskGet {
        #[arg(long = "task-id")]
        task_id: i64,
    },
    /// Enqueue one configured, daemon-internal branch synchronization, list
    /// active and recent rows, or cancel one active row. A clean
    /// synchronization remains taskless; later daemon work handles it.
    ///
    /// Modes:
    ///   `--by <id> --from <src> --to <dst>` — enqueue one request.
    ///   `--list` — JSON of active rows plus the last 10 terminal rows.
    ///   `--cancel <id> --by <agent>` — cancel one cancellable active row.
    ///
    /// The modes are mutually exclusive.
    #[command(name = "branch-sync")]
    BranchSync {
        /// Identity recorded as the requestor or canceller.
        #[arg(long)]
        by: Option<String>,
        /// Source branch whose commits will be synchronized.
        #[arg(long, conflicts_with_all = ["list", "cancel"])]
        from: Option<String>,
        /// Target branch to receive the source commits.
        #[arg(long, conflicts_with_all = ["list", "cancel"])]
        to: Option<String>,
        /// List active and recent branch-sync rows as JSON.
        #[arg(long, conflicts_with_all = ["from", "to", "cancel"])]
        list: bool,
        /// Cancel one active branch-sync by id. Requires `--by <agent>`.
        #[arg(long, conflicts_with_all = ["from", "to", "list"])]
        cancel: Option<i64>,
        /// Target repo as owner/name (e.g. ag2trust/quorum). Routes to that
        /// repo's DB and serve configuration instead of cwd/env.
        #[arg(long)]
        repo: Option<String>,
    },
    /// Post a message to the feed. Body (free text) via --body-stdin or --body-file.
    /// `--to <agent>` marks it as a direct message to that agent; omitted = broadcast.
    Post {
        #[arg(long)]
        agent: String,
        /// One of: info, request, claim, done, hello, critical.
        #[arg(long)]
        kind: String,
        #[arg(long)]
        topic: Option<String>,
        /// Direct-message recipient. Omit for a broadcast.
        #[arg(long = "to")]
        to: Option<String>,
        /// Message TTL, e.g. 48h, 2h, 30m. Defaults to 48h.
        #[arg(long)]
        ttl: Option<String>,
        /// JSON of external refs.
        #[arg(long)]
        refs: Option<String>,
        #[arg(long = "body-stdin")]
        body_stdin: bool,
        #[arg(long = "body-file")]
        body_file: Option<PathBuf>,
    },
    /// Read messages from the feed. With `--agent`, returns new messages since your cursor
    /// (broadcasts + direct-to-you); `--ack-through` advances the cursor. Without `--agent`,
    /// returns unexpired messages without touching any cursor (replaces the former `peek`
    /// command). `--direct` / `--broadcasts` filter the feed; `--since` sets a seq floor
    /// for agent-less reads.
    Read {
        #[arg(long)]
        agent: Option<String>,
        #[arg(long)]
        topic: Option<String>,
        #[arg(long = "ack-through")]
        ack_through: Option<i64>,
        #[arg(long)]
        limit: Option<i64>,
        /// Show only direct-to-you messages (requires --agent).
        #[arg(long, conflicts_with = "broadcasts")]
        direct: bool,
        /// Show only broadcasts (no recipient).
        #[arg(long)]
        broadcasts: bool,
        /// Seq floor for agent-less reads: return messages with seq > since.
        #[arg(long)]
        since: Option<i64>,
    },
    /// Read the auto-emitted state-change event log (separate from the message feed).
    /// `--since <seq>` returns events strictly after a seq; `--refs <subject>` filters by
    /// the entity (e.g. `task#42`, `pr#2459`).
    Log {
        #[arg(long)]
        since: Option<i64>,
        #[arg(long = "refs")]
        refs: Option<String>,
        #[arg(long)]
        limit: Option<i64>,
    },
    /// Emergency stop — halt every agent (`global`, default) or a specific one
    /// (`--agent <id>`). Stopped agents are expected to do no work but keep cheap-polling
    /// for the matching `resume`. Reason via --reason-stdin or --reason-file (never a flag).
    /// Non-expiring: the row lives until you `quorum resume` it. Re-issuing on the same
    /// scope replaces reason+by+since (idempotent).
    Stop {
        /// Target a specific agent (omit for a global stop).
        #[arg(long)]
        agent: Option<String>,
        /// Who is issuing this stop.
        #[arg(long)]
        by: String,
        #[arg(long = "reason-stdin")]
        reason_stdin: bool,
        #[arg(long = "reason-file")]
        reason_file: Option<PathBuf>,
    },
    /// Clear a stop. Omit `--agent` to clear the global stop; pass `--agent <id>` to clear
    /// that targeted stop. Emits a `stop_cleared` event (subject = `global` or `agent:<id>`)
    /// so a halted agent's next poll learns the halt is over. Exit 1 if no stop was set on
    /// that scope (clean "didn't get it", not an error).
    Resume {
        #[arg(long)]
        agent: Option<String>,
        /// Who is clearing this stop.
        #[arg(long)]
        by: String,
    },
    /// List every active stop (global and per-agent). Read-only.
    Stops,
    /// Post a pinned standing notice. Non-expiring and cursor-independent —
    /// surfaced in EVERY agent's `sync.pinned` until explicitly unpinned. Body (free
    /// text) via --body-stdin or --body-file.
    Pin {
        #[arg(long)]
        agent: String,
        #[arg(long = "body-stdin")]
        body_stdin: bool,
        #[arg(long = "body-file")]
        body_file: Option<PathBuf>,
    },
    /// Remove a pinned notice by id. Creator-only — `--agent` must match the original
    /// author. Exit 1 (clean "didn't") if the id doesn't exist or isn't yours.
    Unpin {
        #[arg(long)]
        agent: String,
        #[arg(long)]
        id: i64,
    },
    /// List every active pinned notice (oldest first). Read-only.
    Pins,
    /// [INTERNAL] Single-call agent tick. Daemon-only — not part of the public CLI surface.
    /// Retained for internal daemon use and tests.
    #[command(hide = true)]
    Sync {
        #[arg(long)]
        agent: String,
        #[arg(long = "match-label")]
        match_label: Vec<String>,
    },
    /// Health snapshot. --json for machine output; --watch to refresh continuously.
    /// --agents lists known agents with derived online/offline presence (replaces the
    /// former `roster` command).
    Status {
        #[arg(long)]
        json: bool,
        #[arg(long)]
        watch: bool,
        /// List agent presence (online/offline). Replaces the former `roster` command.
        #[arg(long)]
        agents: bool,
    },
    /// Serve the read-only local dashboard (binds to 127.0.0.1 by default).
    Web {
        /// TCP port for the dashboard.
        #[arg(long, default_value_t = 8080)]
        port: u16,
        /// Loopback address (127.0.0.1 or ::1 only; remote serving is unsupported).
        #[arg(long, default_value = "127.0.0.1")]
        bind: String,
        /// Session-log root. Defaults to the repository's configured daemon log_dir, then
        /// ~/.quorum/logs when the serve configuration does not set one.
        #[arg(long)]
        log_dir: Option<PathBuf>,
    },
    /// Reclaim all expired rows and checkpoint the WAL.
    Sweep,
    /// EXPERIMENTAL — register a Claude session UUID → agent name
    /// for the optional PostToolUse activity hook. Stats-only; no workflow
    /// impact. Idempotent; re-register extends the session TTL (48h).
    SessionRegister {
        #[arg(long)]
        agent: String,
        #[arg(long)]
        session: String,
    },
    /// EXPERIMENTAL — record one tool-use event for the activity
    /// stats surface. Resolves `--session` → agent name via the
    /// `session-register` mapping; fail-open (unregistered session is still
    /// recorded with `agent_name = NULL` → counted as "unknown" in stats).
    /// Designed for `~/.claude/settings.json` PostToolUse hook invocation.
    Activity {
        #[arg(long)]
        session: String,
        #[arg(long)]
        tool: String,
    },
    /// Send a message to another daemon-managed agent. The daemon delivers
    /// the payload as a turn when the target agent is idle. Body (free text)
    /// via --body-stdin or --body-file.
    Message {
        /// Sender agent name.
        #[arg(long)]
        from: String,
        /// Target agent name.
        #[arg(long)]
        to: String,
        #[arg(long = "body-stdin")]
        body_stdin: bool,
        #[arg(long = "body-file")]
        body_file: Option<PathBuf>,
    },
    /// Signal a non-terminal agent state to the daemon. Managed calls are
    /// forwarded to the daemon endpoint, which derives the authoritative task.
    React {
        #[arg(long)]
        agent: String,
        #[arg(long = "task-id")]
        task_id: i64,
        /// One of: blocked, failed, needs-info, note.
        #[arg(long)]
        state: String,
        /// Read the reason from stdin. REQUIRED for `blocked` and `needs-info`:
        /// state the blocker or the full question; it is stored on the parked task.
        #[arg(long = "reason-stdin")]
        reason_stdin: bool,
        /// Read the reason from a file (alternative to --reason-stdin).
        #[arg(long = "reason-file")]
        reason_file: Option<PathBuf>,
        /// Daemon-issued run capability token. Falls back to QUORUM_RUN_ID env var.
        #[arg(long = "run-id")]
        run_id: Option<String>,
    },
    /// Run the credentialless, tools-only managed-agent MCP server over stdio,
    /// or over loopback Streamable HTTP with `--listen`.
    #[command(name = "agent-mcp")]
    AgentMcp {
        /// Serve Streamable HTTP MCP at `http://<addr>/mcp` instead of stdio.
        /// Loopback addresses only; plain HTTP. Each request carries its run
        /// capability as `Authorization: Bearer <run id>`.
        #[arg(long, value_name = "SOCKETADDR")]
        listen: Option<std::net::SocketAddr>,
    },
    /// Serve the coordinator MCP tools for one repository over Streamable HTTP
    /// at `http://<addr>/mcp`: create, list, inspect, cancel, and retry tasks,
    /// and message a managed agent, all as the one `--identity`. Plain HTTP.
    /// Every request must carry the operator's token as
    /// `Authorization: Bearer <token>`; the token is read only from
    /// `--token-file`, never from an argument value or the environment.
    #[command(name = "orchestrator-mcp")]
    OrchestratorMcp {
        /// Address to bind. A non-loopback address also requires `--allowed-host`.
        #[arg(long, value_name = "SOCKETADDR")]
        listen: std::net::SocketAddr,
        /// File holding the bearer token (32 to 512 printable ASCII
        /// characters). It must be owned by the current user and not readable
        /// by group or others.
        #[arg(long = "token-file", value_name = "PATH")]
        token_file: PathBuf,
        /// The coordinator identity every tool acts as: the creator of tasks
        /// it creates, the sender of its messages, and the identity whose
        /// creator-or-assignee standing decides what it may cancel.
        #[arg(long, value_name = "NAME")]
        identity: String,
        /// A `Host` (or `host:port`) clients may address. Repeatable. The
        /// loopback names are always accepted on a loopback bind.
        #[arg(long = "allowed-host", value_name = "HOST")]
        allowed_host: Vec<String>,
        /// Target repo as owner/name, which must already have a database.
        /// Defaults to `QUORUM_REPO`, then the current checkout.
        #[arg(long)]
        repo: Option<String>,
    },
    /// Signal task completion (worker) or emit a review verdict (reviewer).
    /// The daemon endpoint writes the mailbox row after deriving authority from
    /// the run capability; CLI task, PR, and identity flags are compatibility inputs.
    ///
    /// Requires daemon run identity: `--run-id` flag or `QUORUM_RUN_ID` env var.
    /// Identity is validated against the capability — `--agent` must match.
    ///
    /// `quorum done` is a deprecated alias — use `quorum submit`.
    #[command(alias = "done")]
    Submit {
        #[arg(long)]
        agent: String,
        #[arg(long)]
        pr: Option<i64>,
        #[arg(long)]
        summary: Option<String>,
        /// Review verdict: approved or changes.
        #[arg(long)]
        verdict: Option<String>,
        /// Compatibility input for short review feedback. Prefer --feedback-file because
        /// feedback becomes free-text rework instructions.
        #[arg(long, conflicts_with = "feedback_file")]
        feedback: Option<String>,
        /// Read review feedback from a file. Required with --verdict changes unless the
        /// compatibility --feedback flag is supplied.
        #[arg(long = "feedback-file")]
        feedback_file: Option<PathBuf>,
        /// Closed bounded JSON evidence for `--verdict graph-blocker`.
        #[arg(long = "feedback-json", conflicts_with_all = ["feedback", "feedback_file", "blocking"])]
        feedback_json: Option<String>,
        /// Count of BLOCKING findings in your review. `--verdict approved`
        /// requires `--blocking 0` — any blocking finding requires
        /// `--verdict changes`.
        #[arg(long)]
        blocking: Option<u32>,
        /// Daemon-issued run capability token. Falls back to QUORUM_RUN_ID env var.
        #[arg(long = "run-id")]
        run_id: Option<String>,
    },
    /// Send a non-authoritative blocking-review draft to the daemon. This is
    /// continuation context only: it never records a verdict or changes task lifecycle.
    ///
    /// Requires daemon reviewer run identity: `--run-id` flag or `QUORUM_RUN_ID` env var.
    ReviewDraft {
        #[arg(long)]
        agent: String,
        #[arg(long)]
        pr: i64,
        /// Positive count of BLOCKING findings in the draft.
        #[arg(long)]
        blocking: u32,
        /// Read the bounded continuation summary from a text file.
        #[arg(long = "feedback-file")]
        feedback_file: PathBuf,
        /// Daemon-issued reviewer run capability token. Falls back to QUORUM_RUN_ID env var.
        #[arg(long = "run-id")]
        run_id: Option<String>,
    },
    /// Launch the agent-manager daemon. Spawns and drives Claude or Codex agents,
    /// polls their lifecycle signals, and shuts down on Ctrl-C.
    Serve {
        /// Path to a TOML config file. Default: ~/.quorum/serve/<owner>__<repo>.toml
        /// if present. CLI flags override config-file values.
        #[arg(long)]
        config: Option<String>,
        /// Maximum concurrent worker agents (default: 4).
        #[arg(long)]
        cap: Option<usize>,
        /// Path to the git repo the daemon manages.
        #[arg(long)]
        repo_dir: Option<String>,
        /// Base directory for agent worktrees.
        #[arg(long)]
        worktree_base: Option<String>,
        /// Path to the agent names file (one name per line).
        /// When absent, names are auto-generated.
        #[arg(long)]
        names_file: Option<String>,
        /// Override the agent binary (default: "claude" or "codex" per runner).
        #[arg(long)]
        agent_bin: Option<String>,
        /// Path to a file containing a GitHub token for merging PRs.
        /// Read at merge time; never passed to agent processes. Without it, the daemon
        /// runs in one-identity mode: it merges using its own publishing identity and
        /// cannot formally approve its own PR, so branch protection that requires an
        /// approving review from someone other than the author then needs a person.
        #[arg(long)]
        merge_token_file: Option<String>,
        /// Override the merge command (for testing). Replaces `{pr}` with the PR number.
        /// When set, bypasses `gh pr merge` and runs this shell command instead.
        #[arg(long, hide = true)]
        merge_cmd: Option<String>,
        /// Override the checks command (for testing). Replaces `{pr}` with the PR number.
        /// stdout first line: "ready"|"pending"|"failed"; if "failed", subsequent lines
        /// are failing check names.
        #[arg(long, hide = true)]
        merge_checks_cmd: Option<String>,
        /// Override the mergeability check command (for testing). Replaces `{pr}` with the
        /// PR number. stdout: "conflicting" => PR has conflicts; anything else => mergeable.
        #[arg(long, hide = true)]
        merge_mergeability_cmd: Option<String>,
        /// Test-only gate for the incomplete clone workspace mode. Without it,
        /// `workspace_mode = "clone"` is refused (exit 2). Removed once clone
        /// mode is complete.
        #[arg(long, hide = true)]
        incomplete_clone_mode: bool,
        /// Test-only seam that bypasses clone-mode startup's enclosing-repository
        /// refusal, for tests that must run from inside a scratch repository.
        /// Removed once clone mode is complete.
        #[arg(long, hide = true)]
        skip_enclosing_repo_check: bool,
        /// Test-only seam: with `github_credential_command` configured, accept
        /// a `file://` push URL anyway. For fixtures that stand in for GitHub
        /// with a local bare repository; a real command-issued token still
        /// cannot authenticate `ssh://` or scp-like remotes, which this does
        /// not affect.
        #[arg(long, hide = true)]
        allow_file_credential_remote: bool,
        /// Seconds to wait for required status checks before merging (default: 900).
        #[arg(long)]
        merge_checks_timeout_secs: Option<u64>,
        /// Poll interval for status checks in seconds (default: 30).
        #[arg(long, hide = true)]
        merge_checks_poll_secs: Option<u64>,
        /// Use the operator's installed Claude login for spawned agents
        /// (default: true — no --bare). Set `no_bare_agent = false` in the
        /// config file to pass --bare, which strips operator-local hooks,
        /// plugins, memory, and MCP config but requires separate non-interactive
        /// credentials (e.g. ANTHROPIC_API_KEY) in the daemon environment.
        #[arg(long)]
        no_bare_agent: bool,
        /// Max tokens per single turn using the serve file token_limit_basis
        /// (raw input+output by default). Exceeding kills the agent.
        #[arg(long)]
        max_turn_tokens: Option<i64>,
        /// Max cumulative tokens per task using the serve file token_limit_basis
        /// (raw input+output by default). Exceeding kills the agent.
        #[arg(long)]
        max_task_tokens: Option<i64>,
        /// Max USD cost per single turn (delta from session-cumulative total_cost_usd).
        #[arg(long)]
        max_turn_cost_usd: Option<f64>,
        /// Max cumulative USD cost per task.
        #[arg(long)]
        max_task_cost_usd: Option<f64>,
        /// Deprecated alias for --max-idle-secs.
        #[arg(long)]
        max_turn_wall_secs: Option<u64>,
        /// Max seconds an active worker/reviewer may go without emitting an event.
        #[arg(long)]
        max_idle_secs: Option<u64>,
        /// Idle limit while an agent has an outstanding tool call or background
        /// task (default: 3600, max: 86400; never below max_idle_secs).
        #[arg(long)]
        max_busy_idle_secs: Option<u64>,
        /// Max wall-clock seconds per task (across all turns).
        #[arg(long)]
        max_task_wall_secs: Option<u64>,
        /// Legacy idle limit. Prefer max_idle_secs (default: 900).
        #[arg(long)]
        idle_timeout_secs: Option<u64>,
        /// Comma-separated tool allowlist for spawned agents (overrides built-in default).
        #[arg(long)]
        allowed_tools: Option<String>,
        /// Directory for daemon and per-agent logs. Daemon messages append to serve.log,
        /// rotating at 1 MiB and retaining the active file plus two prior files.
        /// Defaults to {quorum_home}/logs when omitted.
        #[arg(long)]
        log_dir: Option<String>,
        /// Enable self-update drain mode. When the daemon merges a PR for its
        /// own repo (or detects the configured self-update branch advancing via git
        /// ls-remote), it drains in-flight agents and exits 75 so a supervisor can
        /// rebuild and relaunch.
        #[arg(long)]
        self_update_drain: bool,
        /// Seconds to wait for in-flight agents to finish before force-killing
        /// them during a drain (default: 900).
        #[arg(long)]
        drain_timeout_secs: Option<u64>,
        /// Owner/name of the daemon's own repo (e.g. "ag2trust/quorum").
        /// Default: the configured --repo.
        #[arg(long)]
        self_repo: Option<String>,
        /// Interval between git ls-remote build-staleness checks in seconds (default: 600).
        #[arg(long, hide = true)]
        sha_poll_interval_secs: Option<u64>,
        /// Repo this daemon manages (e.g. "ag2trust/quorum"). Required
        /// (via flag or config file). The daemon opens this repo's per-repo DB
        /// and sets QUORUM_REPO for all spawned workers/reviewers.
        #[arg(long)]
        repo: Option<String>,
        /// Task/PR base branch for worktree provisioning, PR publication,
        /// validation, and merge targeting (default: main).
        #[arg(long)]
        base_branch: Option<String>,
        /// Branch to poll for daemon self-updates. Defaults to the resolved
        /// --base-branch value when omitted.
        #[arg(long)]
        self_update_branch: Option<String>,
        /// Directory the build-staleness poll runs `git ls-remote` in to check
        /// for daemon self-updates. Defaults to the resolved --repo-dir value
        /// when omitted, so a daemon run without a supervisor is unaffected.
        /// A supervisor passes its own quorum checkout here so the poll tracks
        /// quorum's own origin regardless of which repo this daemon manages.
        #[arg(long)]
        self_update_source_dir: Option<String>,
        /// Path to a sentinel file. When set, serve polls for this file's
        /// existence every tick and initiates shutdown when it disappears.
        /// Used by test fixtures to self-terminate when the parent test
        /// process dies and its tempdir is cleaned up.
        #[arg(long, hide = true)]
        exit_when_gone: Option<String>,
        /// Enable the doctor agent — a one-shot troubleshooter spawned for
        /// tasks stalled with no active worker/reviewer. Default: off.
        #[arg(long)]
        doctor_enabled: bool,
        /// Author/committer name for commits the daemon's own git merges create
        /// (branch sync, remediation/continuation base merges). Requires
        /// --commit-identity-email. Overrides [commit_identity] name/email in the
        /// config file. Default: the host's global git identity
        /// (git config --global user.name / user.email), read once at startup.
        /// When no identity resolves, serve exits 2 at startup.
        #[arg(long, requires = "commit_identity_email")]
        commit_identity_name: Option<String>,
        /// Author/committer email for daemon merge commits. Requires
        /// --commit-identity-name. See --commit-identity-name.
        #[arg(long, requires = "commit_identity_name")]
        commit_identity_email: Option<String>,
    },
    /// Stream rendered events from an agent's session log. Resolves the agent's
    /// in-flight session log via the journal, else the newest retained session
    /// directory (`<log_dir>/<agent>-<start>`, kept ~7 days). Default: print events so far
    /// and exit. `--follow` keeps tailing until Ctrl-C.
    Tail {
        /// Agent name whose session log to tail.
        agent: String,
        /// Keep following new events (like `tail -f`).
        #[arg(long, short = 'f')]
        follow: bool,
        /// Emit raw JSONL lines instead of rendered text.
        #[arg(long)]
        raw: bool,
    },
    /// Performance report: model × effort aggregates over terminal tasks.
    /// Read-only, no mutations.
    Perf {
        /// Cut dimension: `complexity`, `reviewer`, or `risk-flag`.
        #[arg(long)]
        by: Option<String>,
        /// Include historical tasks from before the analytics rollout boundary.
        #[arg(long)]
        all: bool,
        /// Emit JSON instead of a table.
        #[arg(long)]
        json: bool,
        /// Emit the versioned read-only facts report (requires `--json`).
        #[arg(long, requires = "json", conflicts_with = "by")]
        facts: bool,
    },
    /// Classify tasks: assign complexity, size, readiness, readiness reason,
    /// and duplicate candidates. Primarily driven by the daemon; this command
    /// is for manual backfill of historical tasks.
    Classify {
        /// Backfill all tasks (any status) that lack a complete classification.
        #[arg(long)]
        backfill: bool,
        /// Path to the same TOML config the daemon consumes. When present,
        /// backfill stamps `rework_cap` from this file. Default:
        /// `~/.quorum/serve/<owner>__<repo>.toml` if present, mirroring
        /// `serve`. Pass the daemon's `--config` value to guarantee the
        /// stamped cap matches the daemon's `max_rework` policy.
        #[arg(long)]
        config: Option<String>,
        /// Override the agent binary (default: "claude").
        #[arg(long)]
        agent_bin: Option<String>,
        /// Use the operator's installed Claude login (default: true).
        /// Set to false to pass --bare, requiring non-interactive credentials
        /// in the environment.
        #[arg(long, action = clap::ArgAction::Set, default_value_t = true)]
        no_bare_agent: bool,
    },
    /// Interpret PR review comments: fetch both comment endpoints, run a cheap
    /// Haiku pass to extract structured findings (blocking, suggestion, rebuttal),
    /// and store them in review_findings. One-shot per PR.
    #[command(name = "review-interpret")]
    ReviewInterpret {
        /// PR number to interpret.
        #[arg(long)]
        pr: i64,
        /// GitHub repo slug (owner/name). Required for the GitHub fetch: gh is
        /// never run from a checkout, so an omitted slug fails loudly.
        #[arg(long)]
        repo: Option<String>,
        /// Task ID to associate findings with.
        #[arg(long)]
        task_id: Option<i64>,
        /// Override the agent binary (default: "claude").
        #[arg(long)]
        agent_bin: Option<String>,
        /// Use the operator's installed Claude login (default: true).
        /// Set to false to pass --bare, requiring non-interactive credentials
        /// in the environment.
        #[arg(long)]
        no_bare_agent: bool,
        /// Emit JSON output instead of a summary.
        #[arg(long)]
        json: bool,
    },
    /// Explicitly close a task from any state except `done`/`cancelled`, with a
    /// required reason. For manual/external resolution (merged by hand, fixed
    /// elsewhere, obsolete) — including a `failed` task whose PR later landed,
    /// which otherwise has no route to `done` and leaves dependents parked.
    /// Sets the task to `done` but emits a `task_closed_manual` event (never
    /// `task_done`), so the audit log distinguishes manual closes from the
    /// reviewed+merged lifecycle. Dependents start from the closed task's
    /// recovered PR merge commit; a closed task with no PR lets them start
    /// from the current base branch head. A PR whose merge cannot be
    /// recovered (still open, closed unmerged, or unavailable) keeps them waiting.
    /// Reason via --reason-stdin or --reason-file.
    TaskClose {
        #[arg(long)]
        agent: String,
        #[arg(long = "task-id")]
        task_id: i64,
        #[arg(long = "reason-stdin")]
        reason_stdin: bool,
        #[arg(long = "reason-file")]
        reason_file: Option<PathBuf>,
    },
    /// Explicitly retry a daemon park, provider block, or eligible exhausted decomposition plan
    /// or external_constraint planner hold.
    TaskRetry {
        #[arg(long = "task-id")]
        task_id: i64,
        /// Operator identity recorded in the audit event.
        #[arg(long)]
        by: String,
    },
    /// Answer a needs-info park and resume the task. Refuses any task that
    /// is not daemon-parked waiting for an answer. Answer text via
    /// --body-stdin or --body-file.
    TaskAnswer {
        #[arg(long = "task-id")]
        task_id: i64,
        /// Identity recorded as the answer note's author.
        #[arg(long)]
        by: String,
        #[arg(long = "body-stdin")]
        body_stdin: bool,
        #[arg(long = "body-file")]
        body_file: Option<PathBuf>,
        /// Target repo as owner/name (e.g. ag2trust/quorum). Routes to that repo's DB
        /// instead of resolving from cwd/env.
        #[arg(long)]
        repo: Option<String>,
    },
    /// Explicitly adopt one completed managed continuation as the exact
    /// delivery of the final failed member of an active decomposition. This
    /// operator-only incident recovery requires durable publication, managed
    /// approval, exact approved-head, and merge evidence; it never infers a
    /// relationship from task text or a shared PR alone. Replay or any
    /// mismatched evidence is a clean negative (exit 1).
    DecompositionAdoptRecovery {
        /// Exact failed generated child to complete.
        #[arg(long = "original-child-id")]
        original_child_id: i64,
        /// Exact completed continuation whose delivery is being adopted.
        #[arg(long = "recovery-task-id")]
        recovery_task_id: i64,
        /// Coordinator/operator identity recorded in durable recovery provenance.
        #[arg(long)]
        by: String,
    },
    /// Hard-terminate a daemon-managed agent. Writes a kill request to the
    /// mailbox; the daemon consumes it and SIGTERM→SIGKILL the child process,
    /// releases the slot, and runs the post-mortem ladder on any held task.
    /// Exit 0 = kill delivered to mailbox. The daemon acts on it at next tick.
    Kill {
        /// Target agent name to kill.
        #[arg(long)]
        agent: String,
        /// Who is requesting the kill.
        #[arg(long)]
        by: String,
        #[arg(long = "reason-stdin")]
        reason_stdin: bool,
        #[arg(long = "reason-file")]
        reason_file: Option<PathBuf>,
    },
    /// Update repo-level artifacts (SKILL.md) from the embedded copy in this binary.
    /// Prints a unified diff and replaces the file. `--check` diffs without writing.
    Upgrade {
        /// Diff only — exit 0 if current, exit 1 if stale. No writes.
        #[arg(long)]
        check: bool,
    },
    /// Print a short role-based workflow guide. Use `<command> --help` for exact flags.
    /// `help-agent` is kept as a back-compat alias.
    #[command(name = "help", alias = "help-agent")]
    Help,
    /// Inspect a single message by seq number. Read-only diagnostic — includes expired
    /// rows and retention caveats.
    InspectMessage {
        #[arg(long)]
        seq: i64,
        /// Emit raw row without wrapper.
        #[arg(long)]
        raw: bool,
    },
    /// Inspect messages with bounded filters. Read-only diagnostic — includes expired
    /// rows and retention caveats.
    InspectMessages {
        #[arg(long)]
        author: Option<String>,
        #[arg(long)]
        recipient: Option<String>,
        #[arg(long)]
        kind: Option<String>,
        #[arg(long)]
        topic: Option<String>,
        /// Filter messages whose refs JSON contains this substring.
        #[arg(long = "refs-contains")]
        refs_contains: Option<String>,
        /// Filter by derived state: live or expired.
        #[arg(long)]
        state: Option<String>,
        #[arg(long = "since-seq")]
        since_seq: Option<i64>,
        #[arg(long = "before-seq")]
        before_seq: Option<i64>,
        #[arg(long = "since-ts")]
        since_ts: Option<i64>,
        #[arg(long = "before-ts")]
        before_ts: Option<i64>,
        #[arg(long)]
        limit: Option<i64>,
        /// Emit raw rows without wrapper.
        #[arg(long)]
        raw: bool,
    },
    /// Inspect events with bounded filters. Read-only diagnostic — includes expired
    /// rows and retention caveats.
    InspectEvents {
        #[arg(long)]
        kind: Option<String>,
        /// Exact subject filter (e.g. task#42, pr#2459).
        #[arg(long)]
        subject: Option<String>,
        /// Filter by derived state: live or expired.
        #[arg(long)]
        state: Option<String>,
        #[arg(long = "since-seq")]
        since_seq: Option<i64>,
        #[arg(long = "before-seq")]
        before_seq: Option<i64>,
        #[arg(long = "since-ts")]
        since_ts: Option<i64>,
        #[arg(long = "before-ts")]
        before_ts: Option<i64>,
        #[arg(long)]
        limit: Option<i64>,
        /// Emit raw rows without wrapper.
        #[arg(long)]
        raw: bool,
    },
    /// Inspect errors with bounded filters. Read-only diagnostic — includes expired
    /// rows and retention caveats.
    InspectErrors {
        #[arg(long)]
        source: Option<String>,
        /// Filter by derived state: live or expired.
        #[arg(long)]
        state: Option<String>,
        #[arg(long = "since-id")]
        since_id: Option<i64>,
        #[arg(long = "before-id")]
        before_id: Option<i64>,
        #[arg(long = "since-ts")]
        since_ts: Option<i64>,
        #[arg(long = "before-ts")]
        before_ts: Option<i64>,
        #[arg(long)]
        limit: Option<i64>,
        /// Emit raw rows without wrapper.
        #[arg(long)]
        raw: bool,
    },
}

#[cfg(test)]
mod tests {
    use super::{Cli, Command};
    use clap::{CommandFactory, Parser};

    #[test]
    fn classify_defaults_to_operator_login_and_allows_explicit_bare_auth() {
        let default = Cli::try_parse_from(["quorum", "classify", "--backfill"]).unwrap();
        let Command::Classify {
            no_bare_agent,
            config,
            ..
        } = default.command
        else {
            panic!("expected classify command");
        };
        assert!(no_bare_agent);
        assert!(config.is_none());

        let explicit_bare =
            Cli::try_parse_from(["quorum", "classify", "--backfill", "--no-bare-agent=false"])
                .unwrap();
        let Command::Classify { no_bare_agent, .. } = explicit_bare.command else {
            panic!("expected classify command");
        };
        assert!(!no_bare_agent);
    }

    #[test]
    fn classify_accepts_explicit_config_path_mirroring_serve() {
        let parsed = Cli::try_parse_from([
            "quorum",
            "classify",
            "--backfill",
            "--config",
            "/tmp/explicit.toml",
        ])
        .unwrap();
        let Command::Classify { config, .. } = parsed.command else {
            panic!("expected classify command");
        };
        assert_eq!(config.as_deref(), Some("/tmp/explicit.toml"));
    }

    #[test]
    fn serve_token_ceiling_help_names_the_selected_config_basis() {
        let mut command = Cli::command();
        let serve = command
            .find_subcommand_mut("serve")
            .expect("serve subcommand");
        let help = serve.render_long_help().to_string();
        assert!(help.contains("token_limit_basis"), "serve help: {help}");
        assert!(
            help.contains("raw input+output by default"),
            "serve help: {help}"
        );
    }
}

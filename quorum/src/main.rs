//! `quorum` — daemon-less CLI for local agent coordination.
//!
//! Each invocation opens the SQLite store, performs one atomic operation, prints JSON, and
//! exits with a stable code: 0 success · 1 clean "didn't get it"/not-holder · 2 usage/bad
//! input · 3 internal/DB/migration error.

mod agent_client;
mod agent_mcp;
mod cheatsheet;
mod cli;
mod clone_retention;
mod cockpit;
mod config;
mod coordinator;
mod external_runner_spec;
mod github_credentials;
mod github_credentials_command;
mod graph_blocker;
mod input;
mod orchestrator_mcp;
mod output;
mod paths;
mod resource_health;
mod secret_file;
mod serve;
mod serve_config;
mod untrusted_fs;
mod verdict;
mod web;
// Race-free executable fixtures for unit tests (see the file for the ETXTBSY
// race); the integration suites include the same file.
#[cfg(all(test, unix))]
#[allow(clippy::duplicate_mod)]
#[path = "../tests/support/write_executable.rs"]
mod test_exec;

use clap::Parser;
use quorum_core::error::{QuorumError, Result};
use serve::merge::MergeExecutor as _;

const EMBEDDED_SKILL: &str = include_str!("../../.claude/skills/quorum/SKILL.md");
const MIN_EXTERNAL_POLL_INTERVAL_SECS: u64 = 30;

const DEFAULT_SERVE_TOML: &str = "\
# quorum serve config — edit repository paths and routing percentages as needed.

## Required — no defaults (serve will error without these or equivalent flags)
# repo = \"owner/name\"
# repo_dir = \"/path/to/checkout\"
# worktree_base = \"/path/to/worktrees\"

## Required model routing — every percentage pool must total exactly 100.
[model_profiles.primary]
runner = \"claude\"
model = \"claude-opus-4-6\"
effort = \"high\"

[routing.classifier]
primary = 100
[routing.planner]
primary = 100
[routing.collector]
primary = 100
[routing.worker.\"1\"]
primary = 100
[routing.worker.\"2\"]
primary = 100
[routing.worker.\"3\"]
primary = 100
[routing.worker.\"4\"]
primary = 100
[routing.worker.\"5\"]
primary = 100
[routing.reviewer.\"1\"]
primary = 100
[routing.reviewer.\"2\"]
primary = 100
[routing.reviewer.\"3\"]
primary = 100
[routing.reviewer.\"4\"]
primary = 100
[routing.reviewer.\"5\"]
primary = 100
# cap = 4
# names_file = \"/path/to/names.txt\"
# agent_bin = \"/path/to/provider-cli\"
# no_bare_agent = true   # default: use operator's Claude login (no --bare)
# allowed_tools = \"Bash,Read,Write,Edit,Grep,Glob\"
# base_branch = \"main\" # task/PR base: worktrees, PRs, validation, and merges
# sync_pairs = [[\"main\", \"develop\"], [\"develop\", \"main\"]] # disabled when omitted
# self_update_branch = \"main\" # daemon update poll; defaults to resolved base_branch

## Daemon merge commit identity (branch sync, continuation base merges).
## Default: host global git user.name/user.email read at startup; serve exits 2
## when neither this table nor the host identity resolves. Restart-only.
# [commit_identity]
# name = \"Your Bot\"
# email = \"bot@example.com\"

## Agent MCP (Streamable HTTP at http://<addr>/mcp, bearer = QUORUM_RUN_ID)
# agent_mcp_listen = \"127.0.0.1:0\"     # default: loopback, ephemeral port
# agent_mcp_allowed_hosts = [\"host:port\"] # required for a non-loopback bind
# orchestrator_mcp_listen = \"127.0.0.1:8811\" # declared only; must differ from agent_mcp_listen

## Grok Build settings for managed worker roles only.
# [grok]
# sandbox = \"off\"                        # off|workspace (default: off)
# permission_mode = \"bypassPermissions\"
# max_turns = 256                        # 1..=256

## Token / cost / wall-clock limits (unlimited when absent)
# max_turn_tokens = 200000
# max_task_tokens = 1000000
# token_limit_basis = \"raw\" # raw (default) | uncached
# max_turn_cost_usd = 5.0
# max_task_cost_usd = 50.0
# max_idle_secs = 900
# max_busy_idle_secs = 3600 # idle limit while a tool call/background task is outstanding
# max_task_wall_secs = 14400
# idle_timeout_secs = 300 # legacy alias for max_idle_secs

## Merge
# merge_token_file = \"/path/to/token\"

## GitHub credential command (optional; mutually exclusive with merge_token_file)
## An issuer that prints a short-lived token. Each daemon gh call runs it with
## this argv plus one appended operation word (`pr` for every gh call); no shell,
## cleared env (fixed PATH, LANG=C), stdin /dev/null. The first stdout line is
## the token. Any failure fails that operation: no fallback to gh auth.
## One identity then serves publication and merge.
# github_credential_command = [\"/absolute/path/to/issuer\", \"--some-flag\"]
# github_credential_timeout_secs = 20 # range: 1..=60
# merge_checks_timeout_secs = 900
# merge_checks_poll_secs = 30 # minimum: 30 seconds
# required_jobs = [\"ci\"]
# master_ci_gate = false
# master_ci_timeout_secs = 300

## Self-update drain
# self_update_drain = false
# drain_timeout_secs = 900
# self_repo = \"owner/name\"
# sha_poll_interval_secs = 600 # minimum: 30 seconds

## Diagnostics
# log_dir = \"/path/to/logs\" # daemon serve.log rotates at 1 MiB; keeps 3 files
# doctor_enabled = false
# resource_poll_secs = 30                  # range: 5..=3600
# disk_warn_free_gib = 80
# disk_critical_free_gib = 40              # must be less than warning
# memory_warn_available_pct = 15
# memory_critical_available_pct = 8        # must be less than warning

## R2 pre-merge review sampling (safe defaults remain mandatory).
## r2_enabled = true                 # false disables sampling, not the R2 gate
## r2_target_per_stratum = 0         # guaranteed coverage before probability
## r2_steady_state_p = 1.0           # 1.0 preserves mandatory R2 by default

## Rework ceiling: max changes-to-rework rounds before a task fails. Stamped
## onto each task at adoption; unset keeps the compiled default (7).
# max_rework = 7

## Decomposition: children of one graph that may be working at once. Unset
## defaults to cap; must be >= 1; values above cap are bounded by cap.
# max_graph_children_working = 4

## Concurrent reviewer processes (R1 + R2 + review-only). Unset defaults to
## max(cap, 2); must be 1..=32. Excess review work waits for a free slot.
# reviewer_cap = 4

## Graphs that may be counted (active, blocked, or planning) at once across
## the daemon. Unset defaults to 2; must be >= 1. Enforced atomically at
## planning admission and activation; one graph still plans at a time.
# max_active_graphs = 2
";

fn run() -> Result<i32> {
    let cli = cli::Cli::parse();
    let source = command_source(&cli.command);
    let result = dispatch(cli.command);
    // Best-effort: log genuinely abnormal failures (exit 3) — never normal lost-race (1) or
    // usage errors (2).
    if let Err(ref e) = result {
        if e.exit_code() == 3 && source != "agent-mcp" && !managed_endpoint_command(source) {
            best_effort_errlog(source, &e.to_string());
        }
    }
    result
}

/// Managed endpoint calls deliberately lack repository authority. In
/// particular, an endpoint failure must not be followed by an error-log write
/// that opens the provider's private Quorum database.
fn managed_endpoint_command(source: &str) -> bool {
    matches!(source, "task-update" | "react" | "submit")
        && std::env::var_os("QUORUM_RUN_ID").is_some()
}

fn command_source(cmd: &cli::Command) -> &'static str {
    match cmd {
        cli::Command::Init => "init",
        cli::Command::Reset { .. } => "reset",
        cli::Command::TaskCreate { .. } => "task-create",
        cli::Command::TaskUpdate { .. } => "task-update",
        cli::Command::TaskList { .. } => "task-list",
        cli::Command::TaskGet { .. } => "task-get",
        cli::Command::BranchSync { .. } => "branch-sync",
        cli::Command::Post { .. } => "post",
        cli::Command::Read { .. } => "read",
        cli::Command::Log { .. } => "log",
        cli::Command::Stop { .. } => "stop",
        cli::Command::Resume { .. } => "resume",
        cli::Command::Stops => "stops",
        cli::Command::Pin { .. } => "pin",
        cli::Command::Unpin { .. } => "unpin",
        cli::Command::Pins => "pins",
        cli::Command::Sync { .. } => "sync",
        cli::Command::Status { .. } => "status",
        cli::Command::Web { .. } => "web",
        cli::Command::Sweep => "sweep",
        cli::Command::Message { .. } => "message",
        cli::Command::React { .. } => "react",
        cli::Command::AgentMcp { .. } => "agent-mcp",
        cli::Command::OrchestratorMcp { .. } => "orchestrator-mcp",
        cli::Command::Submit { .. } => "submit",
        cli::Command::ReviewDraft { .. } => "review-draft",
        cli::Command::Serve { .. } => "serve",
        cli::Command::SessionRegister { .. } => "session-register",
        cli::Command::Activity { .. } => "activity",
        cli::Command::Tail { .. } => "tail",
        cli::Command::Perf { .. } => "perf",
        cli::Command::Classify { .. } => "classify",
        cli::Command::TaskClose { .. } => "task-close",
        cli::Command::TaskRetry { .. } => "task-retry",
        cli::Command::TaskAnswer { .. } => "task-answer",
        cli::Command::DecompositionAdoptRecovery { .. } => "decomposition-adopt-recovery",
        cli::Command::Kill { .. } => "kill",
        cli::Command::ReviewInterpret { .. } => "review-interpret",
        cli::Command::Upgrade { .. } => "upgrade",
        cli::Command::Help => "help",
        cli::Command::InspectMessage { .. } => "inspect-message",
        cli::Command::InspectMessages { .. } => "inspect-messages",
        cli::Command::InspectEvents { .. } => "inspect-events",
        cli::Command::InspectErrors { .. } => "inspect-errors",
    }
}

/// Gather one DB snapshot, close its connection, and only then perform OS
/// resource sampling. Keeping this ordering in the shared one-shot/watch path
/// prevents a slow platform syscall from extending the WAL reader lifetime.
fn status_snapshot(online_window: i64) -> Result<quorum_core::stats::Stats> {
    let now = quorum_core::clock::now();
    let db_path = paths::db_path()?;
    let reviewer_cap = status_reviewer_cap();
    let max_active_graphs = status_max_active_graphs();
    assemble_status_snapshot(
        || {
            let conn = quorum_core::db::open(&db_path)?;
            let mut stats = quorum_core::stats::stats_with_options(
                &conn,
                now,
                online_window,
                reviewer_cap,
                max_active_graphs,
            )?;
            stats.daemon =
                quorum_core::daemon_lock::liveness(&conn, now, DAEMON_STALE_SECS, pid_is_alive)?;
            drop(conn); // load-bearing: close the short DB read before returning
            Ok(stats)
        },
        || status_resources(&db_path, now),
    )
}

/// Best-effort reviewer cap for the read-only status path. Uses the same
/// `serve_config::load` the `web` command relies on, so a missing `serve.toml` (the
/// default, supported configuration) still resolves `file_reviewer_cap`'s default cap
/// exactly like `quorum web` does, rather than silently reporting no cap (issue #415).
/// `None` when no repo is resolvable or the file is unreadable/malformed, so `quorum
/// status` keeps working before the daemon is fully configured; the daemon itself is
/// the authority that validates and enforces `reviewer_cap` at `quorum serve` startup.
fn status_reviewer_cap() -> Option<i64> {
    let repo = paths::try_resolve_repo()?;
    let path = serve_config::default_config_path(&repo).ok()?;
    let file_cfg = serve_config::load(&path, false).ok()?;
    serve_config::file_reviewer_cap(&file_cfg).ok()
}

/// Best-effort `max_active_graphs` for the read-only status path, mirroring
/// `status_reviewer_cap`. `None` when no repo is resolvable or the file is
/// unreadable/malformed (the same supported-but-unconfigured cases as the
/// reviewer cap), so `quorum status` keeps working before the daemon is
/// fully configured; a planner-routed hold reason is simply omitted rather
/// than guessed. Falls back to `serve_config::DEFAULT_MAX_ACTIVE_GRAPHS` when
/// the repo's config omits the key, exactly like daemon startup resolution.
fn status_max_active_graphs() -> Option<i64> {
    let repo = paths::try_resolve_repo()?;
    let path = serve_config::default_config_path(&repo).ok()?;
    let file_cfg = serve_config::load(&path, false).ok()?;
    serve_config::resolve_max_active_graphs(file_cfg.max_active_graphs)
        .ok()
        .and_then(|limit| i64::try_from(limit).ok())
}

fn assemble_status_snapshot<Read, Sample>(
    read: Read,
    sample: Sample,
) -> Result<quorum_core::stats::Stats>
where
    Read: FnOnce() -> Result<quorum_core::stats::Stats>,
    Sample: FnOnce() -> quorum_core::stats::HostResourcesView,
{
    let mut stats = read()?;
    let resources = sample();
    resource_health::attach_to_stats(&mut stats, resources);
    Ok(stats)
}

fn status_resources(db_path: &std::path::Path, now: i64) -> quorum_core::stats::HostResourcesView {
    let mut monitor = resource_health::ResourceMonitorConfig::default();
    let mut targets = vec![resource_health::DiskTarget {
        label: "database",
        path: db_path.to_path_buf(),
    }];
    let mut config_error = None;
    if let Some(repo) = paths::try_resolve_repo() {
        match serve_config::status_resource_config(&repo) {
            Ok(status) => {
                monitor = status.monitor;
                if let Some(path) = status.worktree_base {
                    targets.push(resource_health::DiskTarget {
                        label: "worktrees",
                        path,
                    });
                }
            }
            Err(error) => config_error = Some(format!("resource config: {error}")),
        }
    }
    let mut resources = resource_health::sample_system(now, &targets, monitor);
    if let Some(error) = config_error {
        resources.complete = false;
        resources.errors.push(error);
    }
    resources
}

/// `status --watch`: re-render every ~1.5s. Opens a FRESH short-lived connection per tick and
/// closes it before every host-resource sample and sleep — never holds a reader across ticks.
fn watch_status(online_window: i64) -> Result<()> {
    loop {
        let s = status_snapshot(online_window)?;
        print!("\x1b[H\x1b[J");
        cockpit::render(&s);
        std::io::Write::flush(&mut std::io::stdout()).ok();
        std::thread::sleep(std::time::Duration::from_millis(1500));
    }
}

const DAEMON_STALE_SECS: i64 = 30;

fn pid_is_alive(pid: i64) -> bool {
    let ret = unsafe { libc::kill(pid as libc::pid_t, 0) };
    if ret == 0 {
        return true;
    }
    std::io::Error::last_os_error().raw_os_error() != Some(libc::ESRCH)
}

/// Reject a negative numeric flag value (fail loud per the input-validation principle).
fn check_nonneg(flag: &str, v: Option<i64>) -> Result<()> {
    match v {
        Some(n) if n < 0 => Err(QuorumError::Usage(format!("{flag} must be >= 0"))),
        _ => Ok(()),
    }
}

/// External API polls must leave enough room for service-side rate limits.
fn validate_external_poll_interval(name: &str, seconds: u64) -> Result<()> {
    if seconds < MIN_EXTERNAL_POLL_INTERVAL_SECS {
        return Err(QuorumError::Usage(format!(
            "{name} must be at least {MIN_EXTERNAL_POLL_INTERVAL_SECS} seconds"
        )));
    }
    Ok(())
}

/// Resolve run identity: explicit `--run-id` flag, then `QUORUM_RUN_ID` env var.
fn resolve_run_id(flag: Option<String>, command: &str) -> Result<String> {
    flag.or_else(|| std::env::var("QUORUM_RUN_ID").ok())
        .ok_or_else(|| {
            QuorumError::Usage(format!(
                "{command} requires daemon run identity: pass --run-id or set QUORUM_RUN_ID"
            ))
        })
}

/// Resolve an optional free-text body from `--body-stdin` / `--body-file` (at most one).
fn read_optional_body(stdin: bool, file: Option<std::path::PathBuf>) -> Result<Option<String>> {
    read_optional_text(stdin, file, "--body-stdin", "--body-file")
}

/// Resolve an optional free-text note from `--note-stdin` / `--note-file` (at most one).
fn read_optional_note(stdin: bool, file: Option<std::path::PathBuf>) -> Result<Option<String>> {
    read_optional_text(stdin, file, "--note-stdin", "--note-file")
}

fn read_optional_text(
    stdin: bool,
    file: Option<std::path::PathBuf>,
    stdin_flag: &str,
    file_flag: &str,
) -> Result<Option<String>> {
    match (stdin, file) {
        (true, Some(_)) => Err(QuorumError::Usage(format!(
            "use only one of {stdin_flag} / {file_flag}"
        ))),
        (true, None) => Ok(Some(input::read_text(input::TextSource::Stdin)?)),
        (false, Some(p)) => Ok(Some(input::read_text(input::TextSource::File(p))?)),
        (false, None) => Ok(None),
    }
}

/// Load config from the standard path. Called lazily, only by commands that read its fields,
/// so a malformed config never breaks recovery (`help`) or maintenance (`sweep`/`init`).
fn load_cfg() -> Result<config::Config> {
    config::load(&paths::config_path()?)
}

/// Resolve repo identity: explicit `--repo owner/name` override, or cwd/env fallback.
fn resolve_repo_override(repo: Option<&str>) -> Result<String> {
    match repo {
        Some(r) => {
            let slash_count = r.chars().filter(|&c| c == '/').count();
            if slash_count != 1 || r.starts_with('/') || r.ends_with('/') {
                return Err(QuorumError::Usage(format!(
                    "--repo must be owner/name (got {r:?})"
                )));
            }
            Ok(r.to_string())
        }
        None => paths::resolve_repo(),
    }
}

fn best_effort_errlog(source: &str, detail: &str) {
    if let Ok(db) = paths::db_path() {
        if let Ok(conn) = quorum_core::db::open(&db) {
            quorum_core::errlog::log_error(&conn, quorum_core::clock::now(), source, detail);
        }
    }
}

/// Largest accepted TTL: ~100 years in seconds. There are two TTL input paths — the `--ttl`
/// flag (bounded here in `parse_ttl`) and the `message_ttl_secs` / `task_lease_ttl_secs`
/// config defaults used when `--ttl` is omitted (bounded in `config::validate`). Clamping
/// BOTH to this ceiling guarantees `now + ttl` can never overflow i64 at any write site for
/// any realistic `now` — preserving the at-most-one-active-claim invariant (an overflowed
/// `expires_at` wraps into the past, silently letting a second agent re-win the target).
/// Unbounded TTLs aren't a real need: "non-expiring" control state lives in its own table,
/// not in a huge lease.
const MAX_TTL_SECS: i64 = 100 * 365 * 86_400;

/// Parse a duration like `45m`, `1h`, `30s`, `2d`, or bare seconds, into seconds.
fn parse_ttl(s: &str) -> Result<i64> {
    let s = s.trim();
    // The suffix arms only match 1-byte ASCII units, so `s[..len-1]` always lands on a char
    // boundary (a multi-byte suffix falls through to the `_` arm and is never sliced).
    let (num, mult) = match s.chars().last() {
        Some('s') => (&s[..s.len() - 1], 1),
        Some('m') => (&s[..s.len() - 1], 60),
        Some('h') => (&s[..s.len() - 1], 3600),
        Some('d') => (&s[..s.len() - 1], 86400),
        _ => (s, 1),
    };
    let v: i64 = num
        .trim()
        .parse()
        .map_err(|_| QuorumError::Usage(format!("invalid duration: {s}")))?;
    if v <= 0 {
        return Err(QuorumError::Usage(format!(
            "duration must be positive: {s}"
        )));
    }
    // `checked_mul` guards the unit multiply (wraps in release, panics in debug); the ceiling
    // then bounds the result so every downstream `now + ttl` is overflow-safe. Both map to a
    // clean usage error (exit 2) rather than a silent wrap or a panic.
    v.checked_mul(mult)
        .filter(|&secs| secs <= MAX_TTL_SECS)
        .ok_or_else(|| QuorumError::Usage(format!("duration too large (max {MAX_TTL_SECS}s): {s}")))
}

fn manual_close_reason_marks_obsolete(reason: &str) -> bool {
    let words = reason
        .split(|ch: char| !ch.is_alphanumeric())
        .filter(|word| !word.is_empty())
        .map(str::to_ascii_lowercase)
        .collect::<Vec<_>>();

    // `obsolete:` is an explicit operator marker. Otherwise require an
    // affirmative declaration about the task itself, rather than treating an
    // incidental or negated mention (for example, "not obsolete") as
    // authorization to close an open PR.
    matches!(words.first().map(String::as_str), Some("obsolete"))
        || words.windows(3).any(|words| {
            matches!(
                words,
                [subject, copula, obsolete]
                    if matches!(subject.as_str(), "task" | "this" | "it")
                        && matches!(copula.as_str(), "is" | "was")
                        && obsolete == "obsolete"
            )
        })
        || words.windows(4).any(|words| {
            matches!(
                words,
                [article, subject, copula, obsolete]
                    if matches!(article.as_str(), "the" | "this")
                        && subject == "task"
                        && matches!(copula.as_str(), "is" | "was")
                        && obsolete == "obsolete"
            )
        })
}

fn dispatch(cmd: cli::Command) -> Result<i32> {
    let now = quorum_core::clock::now();
    match cmd {
        cli::Command::Init => {
            paths::ensure_home()?;
            let db = paths::db_path()?;
            let (_conn, info) = quorum_core::db::open_init(&db)?;
            // Write a default config if absent (don't clobber an existing one).
            let cfg_path = paths::config_path()?;
            if !cfg_path.exists() {
                std::fs::write(&cfg_path, config::DEFAULT_TOML)
                    .map_err(|e| QuorumError::Io(e.to_string()))?;
            }
            let mut out = serde_json::json!({
                "ok": true,
                "db": db.to_string_lossy(),
                "schema_version": info.schema_version,
            });
            if info.migrated_from > 0 && info.migrated_from != info.schema_version {
                out["migrated_from"] = serde_json::json!(info.migrated_from);
            }

            // Repo skill: create .claude/skills/quorum/SKILL.md if missing.
            // Never overwrite — report stale if differs (use `quorum upgrade` to replace).
            if let Some(toplevel) = paths::git_toplevel() {
                let skill_path = toplevel.join(".claude/skills/quorum/SKILL.md");
                match std::fs::read_to_string(&skill_path) {
                    Ok(existing) if existing == EMBEDDED_SKILL => {}
                    Ok(_) => {
                        out["skill"] = serde_json::json!("stale");
                    }
                    Err(_) => {
                        if let Some(parent) = skill_path.parent() {
                            std::fs::create_dir_all(parent)
                                .map_err(|e| QuorumError::Io(e.to_string()))?;
                        }
                        std::fs::write(&skill_path, EMBEDDED_SKILL)
                            .map_err(|e| QuorumError::Io(e.to_string()))?;
                        out["skill"] = serde_json::json!({
                            "path": skill_path.to_string_lossy(),
                            "action": "created",
                        });
                    }
                }
            }

            // Serve config scaffold: create ~/.quorum/serve/<slug>.toml if absent.
            if let Some(repo_slug) = paths::try_resolve_repo() {
                let serve_path = serve_config::default_config_path(&repo_slug)?;
                if !serve_path.exists() {
                    if let Some(parent) = serve_path.parent() {
                        std::fs::create_dir_all(parent)
                            .map_err(|e| QuorumError::Io(e.to_string()))?;
                    }
                    std::fs::write(&serve_path, DEFAULT_SERVE_TOML)
                        .map_err(|e| QuorumError::Io(e.to_string()))?;
                    out["serve_config"] = serde_json::json!({
                        "path": serve_path.to_string_lossy(),
                        "action": "scaffolded",
                    });
                }
            }

            output::emit(&out);
            Ok(0)
        }
        cli::Command::Reset { yes } => {
            // Destructive: refuse without explicit confirmation (exit 2, no wipe).
            if !yes {
                return Err(QuorumError::Usage(
                    "reset wipes ALL state (agents, tasks, claims, messages). Re-run with --yes to confirm.".into(),
                ));
            }
            paths::ensure_home()?;
            let db = paths::db_path()?;
            // Remove the SQLite DB and its WAL/SHM sidecars (absent = fine), then recreate a
            // clean schema via open() (migrations run on the fresh file).
            let fname = db
                .file_name()
                .map(|f| f.to_string_lossy().into_owned())
                .unwrap_or_else(|| "quorum.db".into());
            for suffix in ["", "-wal", "-shm"] {
                let p = db.with_file_name(format!("{fname}{suffix}"));
                match std::fs::remove_file(&p) {
                    Ok(()) => {}
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                    Err(e) => return Err(QuorumError::Io(e.to_string())),
                }
            }
            quorum_core::db::open(&db)?;
            output::emit(
                &serde_json::json!({ "ok": true, "reset": true, "db": db.to_string_lossy() }),
            );
            Ok(0)
        }
        cli::Command::TaskCreate {
            created_by,
            title,
            priority,
            labels,
            refs,
            body_stdin,
            depends_on,
            review_pr,
            review_only,
            continue_pr,
            base_branch,
            body_file,
            repo,
        } => {
            let body = read_optional_body(body_stdin, body_file)?;
            let task = coordinator::NewTask {
                created_by: &created_by,
                title: &title,
                body: body.as_deref(),
                priority,
                labels: labels.as_deref(),
                refs: refs.as_deref(),
                depends_on: depends_on.as_deref(),
                review_pr,
                review_only,
                continue_pr,
                base_branch: base_branch.as_deref(),
            };
            coordinator::validate_new_task(&task)?;
            let resolved_repo = resolve_repo_override(repo.as_deref())?;
            let id = coordinator::task_create(&resolved_repo, &task, now)?;
            output::emit(&serde_json::json!({ "id": id, "repo": resolved_repo }));
            Ok(0)
        }
        cli::Command::BranchSync {
            by,
            from,
            to,
            list,
            cancel,
            repo,
        } => {
            let resolved_repo = resolve_repo_override(repo.as_deref())?;
            let db_path = paths::ensure_repo_dir(&resolved_repo)?;
            if list {
                if by.is_some() {
                    return Err(QuorumError::Usage(
                        "branch-sync --list does not take --by".into(),
                    ));
                }
                let conn = quorum_core::db::open(&db_path)?;
                let active: Vec<_> = quorum_core::branch_sync::list_active(&conn)?
                    .iter()
                    .map(quorum_core::stats::BranchSyncSummary::from)
                    .collect();
                let recent: Vec<_> = quorum_core::branch_sync::list_recent_terminal(&conn, 10)?
                    .iter()
                    .map(quorum_core::stats::BranchSyncSummary::from)
                    .collect();
                output::emit(&serde_json::json!({
                    "active": active,
                    "recent_terminal": recent,
                }));
                return Ok(0);
            }
            if let Some(id) = cancel {
                let Some(by) = by else {
                    return Err(QuorumError::Usage(
                        "branch-sync --cancel requires --by <agent>".into(),
                    ));
                };
                let mut conn = quorum_core::db::open(&db_path)?;
                match quorum_core::branch_sync::cancel_request(&mut conn, id, &by, now)? {
                    quorum_core::branch_sync::CancelOutcome::Cancelled(sync) => {
                        output::emit(&serde_json::json!({
                            "ok": true,
                            "id": sync.id,
                            "phase": sync.phase,
                            "from": sync.source_branch,
                            "to": sync.target_branch,
                        }));
                        Ok(0)
                    }
                    quorum_core::branch_sync::CancelOutcome::NotFound => {
                        output::emit(&serde_json::json!({
                            "ok": false,
                            "reason": "no branch-sync row at that id",
                            "id": id,
                        }));
                        Ok(1)
                    }
                    quorum_core::branch_sync::CancelOutcome::NotCancellable(sync) => {
                        output::emit(&serde_json::json!({
                            "ok": false,
                            "reason": "row is not in a coordinator-cancellable state",
                            "id": sync.id,
                            "phase": sync.phase,
                            "active": sync.active,
                            "task_id": sync.task_id,
                        }));
                        Ok(1)
                    }
                }
            } else {
                let (Some(by), Some(from), Some(to)) = (by, from, to) else {
                    return Err(QuorumError::Usage(
                        "branch-sync requires --by, --from, and --to (or --list / --cancel)".into(),
                    ));
                };
                quorum_core::tasks::validate_target_branch(&from)?;
                quorum_core::tasks::validate_target_branch(&to)?;
                if from == to {
                    return Err(QuorumError::Usage(
                        "branch-sync --from and --to must differ".into(),
                    ));
                }
                let configured = serve_config::branch_sync_pairs(&resolved_repo)?;
                if !configured
                    .iter()
                    .any(|pair| pair[0] == from && pair[1] == to)
                {
                    return Err(QuorumError::Usage(format!(
                        "branch sync pair {from:?} -> {to:?} is not configured in sync_pairs"
                    )));
                }
                let mut conn = quorum_core::db::open(&db_path)?;
                match quorum_core::branch_sync::request(&mut conn, &from, &to, &by, now)? {
                    quorum_core::branch_sync::RequestOutcome::Requested(sync) => {
                        output::emit(&serde_json::json!({ "id": sync.id, "phase": sync.phase }));
                        Ok(0)
                    }
                    quorum_core::branch_sync::RequestOutcome::AlreadyActive(sync) => {
                        output::emit(&serde_json::json!({
                            "ok": false,
                            "id": sync.id,
                            "phase": sync.phase,
                        }));
                        Ok(1)
                    }
                }
            }
        }
        cli::Command::TaskUpdate {
            agent,
            task_id,
            expected_revision,
            status,
            refs,
            body_stdin,
            body_file,
            note_stdin,
            note_file,
            depends_on,
        } => {
            quorum_core::tasks::validate_creator_refs(refs.as_deref())?;
            let body = read_optional_body(body_stdin, body_file)?;
            let note = read_optional_note(note_stdin, note_file)?;
            let has_field_update =
                status.is_some() || refs.is_some() || body.is_some() || depends_on.is_some();
            if !has_field_update && note.is_none() {
                return Err(QuorumError::Usage(
                    "task-update needs at least one of --status/--refs/\
                     --body-stdin/--body-file/--note-stdin/--note-file/--depends-on"
                        .into(),
                ));
            }
            // A run identity always takes the scoped path. In particular, a
            // provider must not regain caller-selected task/agent writes by
            // inheriting QUORUM_HOME or by losing its endpoint setting.
            let managed_run = std::env::var_os("QUORUM_RUN_ID").is_some();
            if managed_run {
                if has_field_update || note.is_none() {
                    return Err(QuorumError::Usage(
                        "daemon-managed task-update supports only --note-stdin or --note-file"
                            .into(),
                    ));
                }
                let run_id = resolve_run_id(None, "task-update")?;
                // Retain prompt-compatible flags as identity constraints; the
                // endpoint derives the authoritative task and agent from the
                // run capability and rejects a mismatch before writing.
                let note_id = agent_client::append_note(agent_client::AppendNote {
                    capability: &run_id,
                    task_id,
                    agent: &agent,
                    note: note.as_deref().unwrap(),
                })?;
                output::emit(&serde_json::json!({ "ok": true, "note_id": note_id }));
                return Ok(0);
            }
            let mut conn = quorum_core::db::open(&paths::db_path()?)?;
            let task = if has_field_update {
                let fields = quorum_core::tasks::TaskUpdate {
                    status: status.as_deref(),
                    body: body.as_deref(),
                    refs: refs.as_deref(),
                    verdict: None,
                    depends_on: depends_on.as_deref(),
                    expected_revision,
                };
                quorum_core::tasks::update(&mut conn, &agent, task_id, &fields, now)?
            } else {
                match quorum_core::tasks::get(&conn, task_id)? {
                    Some(t) => t,
                    None => {
                        output::emit(&serde_json::json!({ "ok": false, "reason": "not found" }));
                        return Ok(1);
                    }
                }
            };
            let note_id: Option<i64> = if let Some(body) = note {
                match quorum_core::tasks::add_note(&mut conn, &agent, task_id, &body, now)? {
                    Some(id) => Some(id),
                    None => {
                        output::emit(&serde_json::json!({ "ok": false, "reason": "not found" }));
                        return Ok(1);
                    }
                }
            } else {
                None
            };
            let mut compact = quorum_core::tasks::TaskCompact::from(&task);
            compact.note_id = note_id;
            output::emit(&compact);
            Ok(0)
        }
        cli::Command::TaskList {
            status,
            label,
            assignee,
            brief,
        } => {
            let conn = quorum_core::db::open(&paths::db_path()?)?;
            let list = quorum_core::tasks::list(
                &conn,
                status.as_deref(),
                label.as_deref(),
                assignee.as_deref(),
            )?;
            // --brief projects each task to a summary row (no body) for a cheap queue scan;
            // the full record stays available via `task-get`.
            if brief {
                let rows: Vec<quorum_core::tasks::TaskBrief> =
                    list.iter().map(Into::into).collect();
                output::emit(&rows);
            } else {
                output::emit(&list);
            }
            Ok(0)
        }
        cli::Command::TaskGet { task_id } => {
            match coordinator::task_get(&paths::db_path()?, task_id)? {
                Some(view) => {
                    output::emit(&view);
                    Ok(0)
                }
                None => {
                    output::emit(&serde_json::json!({ "ok": false, "reason": "not found" }));
                    Ok(1)
                }
            }
        }
        cli::Command::Post {
            agent,
            kind,
            topic,
            to,
            ttl,
            refs,
            body_stdin,
            body_file,
        } => {
            let body = read_optional_body(body_stdin, body_file)?.ok_or_else(|| {
                QuorumError::Usage("post requires --body-stdin or --body-file".into())
            })?;
            let ttl = match ttl {
                Some(s) => parse_ttl(&s)?,
                None => load_cfg()?.message_ttl_secs,
            };
            let mut conn = quorum_core::db::open(&paths::db_path()?)?;
            let r = quorum_core::feed::post(
                &mut conn,
                &agent,
                &kind,
                topic.as_deref(),
                &body,
                refs.as_deref(),
                to.as_deref(),
                ttl,
                now,
            )?;
            output::emit(&r);
            Ok(0)
        }
        cli::Command::Read {
            agent,
            topic,
            ack_through,
            limit,
            direct,
            broadcasts,
            since,
        } => {
            check_nonneg("--limit", limit)?;
            let read_limit = load_cfg()?.read_limit;
            match agent {
                Some(ref ag) => {
                    // Agent-based read: cursor-aware, filter by recipient.
                    let filter = match (direct, broadcasts) {
                        (true, false) => quorum_core::feed::ReadFilter::Direct,
                        (false, true) => quorum_core::feed::ReadFilter::Broadcasts,
                        _ => quorum_core::feed::ReadFilter::All,
                    };
                    let mut conn = quorum_core::db::open(&paths::db_path()?)?;
                    let msgs = quorum_core::feed::read(
                        &mut conn,
                        ag,
                        topic.as_deref(),
                        ack_through,
                        filter,
                        limit.unwrap_or(read_limit),
                        now,
                    )?;
                    output::emit(&msgs);
                }
                None => {
                    // Agent-less read (replaces `peek`): no cursor, no recipient filter.
                    if ack_through.is_some() {
                        return Err(QuorumError::Usage("--ack-through requires --agent".into()));
                    }
                    if direct {
                        return Err(QuorumError::Usage("--direct requires --agent".into()));
                    }
                    check_nonneg("--since", since)?;
                    let conn = quorum_core::db::open(&paths::db_path()?)?;
                    let msgs = quorum_core::feed::peek(
                        &conn,
                        topic.as_deref(),
                        since,
                        limit.unwrap_or(read_limit),
                        now,
                    )?;
                    output::emit(&msgs);
                }
            }
            Ok(0)
        }
        cli::Command::Log { since, refs, limit } => {
            check_nonneg("--limit", limit)?;
            check_nonneg("--since", since)?;
            let read_limit = load_cfg()?.read_limit;
            let conn = quorum_core::db::open(&paths::db_path()?)?;
            let evs = quorum_core::events::list(
                &conn,
                since.unwrap_or(0),
                refs.as_deref(),
                limit.unwrap_or(read_limit),
                now,
            )?;
            output::emit(&evs);
            Ok(0)
        }
        cli::Command::Status {
            json,
            watch,
            agents,
        } => {
            let cfg = load_cfg()?;
            if agents {
                let conn = quorum_core::db::open(&paths::db_path()?)?;
                let roster = quorum_core::agents::roster(&conn, now, cfg.online_window_secs)?;
                output::emit(&roster);
                return Ok(0);
            }
            if watch {
                watch_status(cfg.online_window_secs)?;
                Ok(0)
            } else {
                let s = status_snapshot(cfg.online_window_secs)?;
                if json {
                    output::emit(&s);
                } else {
                    cockpit::render(&s);
                }
                Ok(0)
            }
        }
        cli::Command::Web {
            port,
            bind,
            log_dir,
        } => {
            // The Ready band must apply the daemon's effective per-graph
            // working-children limit, so serve config is always resolved.
            let repo = paths::resolve_repo()?;
            let serve_config_path = serve_config::default_config_path(&repo)?;
            let file_cfg = serve_config::load(&serve_config_path, false)?;
            let graph_children_limit = serve_config::file_graph_children_working_limit(&file_cfg)?;
            let reviewer_cap = serve_config::file_reviewer_cap(&file_cfg)?;
            web::serve(
                paths::db_path()?,
                resolve_web_log_dir(log_dir, file_cfg.log_dir, paths::home_dir()?),
                &bind,
                port,
                load_cfg()?.online_window_secs,
                graph_children_limit,
                reviewer_cap,
            )?;
            Ok(0)
        }
        cli::Command::Stop {
            agent,
            by,
            reason_stdin,
            reason_file,
        } => {
            // Reason must come via stdin/file per Invariant #10 (free text never as a flag).
            let reason = read_optional_body(reason_stdin, reason_file)?.ok_or_else(|| {
                QuorumError::Usage("--reason-stdin or --reason-file is required for `stop`".into())
            })?;
            let mut conn = quorum_core::db::open(&paths::db_path()?)?;
            let s = quorum_core::control::stop(&mut conn, agent.as_deref(), &reason, &by, now)?;
            output::emit(&s);
            Ok(0)
        }
        cli::Command::Resume { agent, by } => {
            let mut conn = quorum_core::db::open(&paths::db_path()?)?;
            match quorum_core::control::resume(&mut conn, agent.as_deref(), &by, now)? {
                Some(cleared) => {
                    output::emit(&serde_json::json!({
                        "ok": true,
                        "cleared": cleared,
                    }));
                    Ok(0)
                }
                None => {
                    output::emit(&serde_json::json!({
                        "ok": false,
                        "reason": "no active stop on that scope",
                    }));
                    Ok(1)
                }
            }
        }
        cli::Command::Stops => {
            let conn = quorum_core::db::open(&paths::db_path()?)?;
            let stops = quorum_core::control::list(&conn)?;
            output::emit(&stops);
            Ok(0)
        }
        cli::Command::Pin {
            agent,
            body_stdin,
            body_file,
        } => {
            // Body via stdin/file per Invariant #10 (free text never as a flag).
            let body = read_optional_body(body_stdin, body_file)?.ok_or_else(|| {
                QuorumError::Usage("--body-stdin or --body-file is required for `pin`".into())
            })?;
            let mut conn = quorum_core::db::open(&paths::db_path()?)?;
            let p = quorum_core::pinned::pin(&mut conn, &agent, &body, now)?;
            output::emit(&p);
            Ok(0)
        }
        cli::Command::Unpin { agent, id } => {
            let mut conn = quorum_core::db::open(&paths::db_path()?)?;
            match quorum_core::pinned::unpin(&mut conn, id, &agent, now)? {
                quorum_core::pinned::UnpinResult::Removed(p) => {
                    output::emit(&serde_json::json!({ "ok": true, "cleared": p }));
                    Ok(0)
                }
                quorum_core::pinned::UnpinResult::NotFound => {
                    output::emit(&serde_json::json!({
                        "ok": false,
                        "reason": "no pin at that id",
                    }));
                    Ok(1)
                }
                quorum_core::pinned::UnpinResult::NotCreator { author } => {
                    output::emit(&serde_json::json!({
                        "ok": false,
                        "reason": "creator-only: this pin belongs to another agent",
                        "author": author,
                    }));
                    Ok(1)
                }
            }
        }
        cli::Command::Pins => {
            let conn = quorum_core::db::open(&paths::db_path()?)?;
            let pins = quorum_core::pinned::list(&conn)?;
            output::emit(&pins);
            Ok(0)
        }
        cli::Command::Sync { agent, match_label } => {
            let cfg = load_cfg()?;
            let mut conn = quorum_core::db::open(&paths::db_path()?)?;
            let labels: Vec<&str> = match_label.iter().map(String::as_str).collect();
            let snap = quorum_core::sync::tick_with_budget(
                &mut conn,
                &agent,
                &labels,
                now,
                cfg.retire_after_active_secs,
                cfg.retire_after_tasks,
                cfg.retire_after_wall_secs,
            )?;
            output::emit(&snap);
            Ok(0)
        }
        cli::Command::Sweep => {
            let conn = quorum_core::db::open(&paths::db_path()?)?;
            quorum_core::sweep::sweep_all(&conn, now)?;
            output::emit(&serde_json::json!({ "ok": true }));
            Ok(0)
        }
        // EXPERIMENTAL (issue #101): session-register + activity. Both are stats-only;
        // failure is silent (exit 0) per the issue's "MUST NOT affect any existing
        // workflow" hard rule. A bad arg / DB-down hook firing must never error
        // the agent's tool call.
        cli::Command::SessionRegister { agent, session } => {
            // Best-effort: a missing DB or invalid input here returns exit 0 (stats only).
            if let Ok(conn) = quorum_core::db::open(&paths::db_path()?) {
                let _ = quorum_core::activity::register_session(&conn, &session, &agent, now);
            }
            output::emit(&serde_json::json!({ "ok": true }));
            Ok(0)
        }
        cli::Command::Activity { session, tool } => {
            if let Ok(conn) = quorum_core::db::open(&paths::db_path()?) {
                let _ = quorum_core::activity::record_activity(&conn, &session, &tool, now);
            }
            output::emit(&serde_json::json!({ "ok": true }));
            Ok(0)
        }
        cli::Command::Message {
            from,
            to,
            body_stdin,
            body_file,
        } => {
            let payload = read_optional_body(body_stdin, body_file)?;
            let payload = match payload {
                Some(p) => p,
                None => {
                    return Err(QuorumError::Usage(
                        "message requires --body-stdin or --body-file".into(),
                    ));
                }
            };
            let id = coordinator::message(&paths::db_path()?, from, to, payload)?;
            output::emit(&serde_json::json!({ "ok": true, "mailbox_id": id }));
            Ok(0)
        }
        cli::Command::React {
            agent,
            task_id,
            state,
            reason_stdin,
            reason_file,
            run_id,
        } => {
            match state.as_str() {
                "blocked" | "failed" | "needs-info" | "note" => {}
                _ => {
                    return Err(QuorumError::Usage(format!(
                        "--state must be 'blocked', 'failed', 'needs-info', or 'note', got '{state}'"
                    )));
                }
            }
            let reason =
                read_optional_text(reason_stdin, reason_file, "--reason-stdin", "--reason-file")?;
            let reason = quorum_core::tasks::validate_react_reason(&state, reason.as_deref())?;
            let rid = resolve_run_id(run_id, "react")?;
            // Retain the legacy intent flags, but never trust them as target
            // authority: the endpoint derives agent and task from `rid`.
            let _ = (agent, task_id);
            let id = agent_client::react(&rid, &state, reason.as_deref())?;
            output::emit(&serde_json::json!({ "ok": true, "mailbox_id": id }));
            Ok(0)
        }
        cli::Command::AgentMcp { listen } => {
            agent_mcp::run(listen)?;
            Ok(0)
        }
        cli::Command::OrchestratorMcp {
            listen,
            token_file,
            identity,
            allowed_host,
            repo,
        } => {
            orchestrator_mcp::run(listen, &token_file, identity, allowed_host, repo)?;
            Ok(0)
        }
        cli::Command::Submit {
            agent,
            pr,
            summary,
            verdict,
            mut feedback,
            feedback_file,
            feedback_json,
            blocking,
            run_id,
        } => {
            if let Some(ref v) = verdict {
                match v.as_str() {
                    "approved" | "changes" | "graph-blocker" => {}
                    _ => {
                        return Err(QuorumError::Usage(format!(
                            "--verdict must be 'approved', 'changes', or 'graph-blocker', got '{v}'"
                        )));
                    }
                }
            }
            if verdict.as_deref() == Some("graph-blocker") && feedback_json.is_none() {
                return Err(QuorumError::Usage(
                    "--verdict graph-blocker requires --feedback-json".into(),
                ));
            }
            if verdict.as_deref() == Some("graph-blocker") && pr.is_none() {
                return Err(QuorumError::Usage(
                    "--verdict graph-blocker requires --pr".into(),
                ));
            }
            if feedback_json.is_some() && verdict.as_deref() != Some("graph-blocker") {
                return Err(QuorumError::Usage(
                    "--feedback-json requires --verdict graph-blocker".into(),
                ));
            }
            if (feedback.is_some() || feedback_file.is_some())
                && verdict.as_deref() != Some("changes")
            {
                return Err(QuorumError::Usage(
                    "--feedback-file/--feedback requires --verdict changes".into(),
                ));
            }
            if let Some(path) = feedback_file {
                feedback = Some(input::read_text(input::TextSource::File(path))?);
            }
            if verdict.as_deref() != Some("graph-blocker") {
                verdict::validate(verdict.as_deref(), blocking, feedback.as_deref(), true)
                    .map_err(QuorumError::Usage)?;
            } else if blocking.is_some() || feedback.is_some() {
                return Err(QuorumError::Usage(
                    "graph-blocker uses only --feedback-json, not ordinary review feedback or --blocking"
                        .into(),
                ));
            }
            let rid = resolve_run_id(run_id, "submit")?;
            if let Some(raw) = feedback_json.as_deref() {
                graph_blocker::parse_feedback(raw).map_err(QuorumError::Usage)?;
            }
            // The endpoint derives agent, task, PR, role, and revision from the
            // capability. These parsed compatibility flags are not authority.
            let _ = (agent, pr);
            let id = agent_client::submit(agent_client::Submit {
                capability: &rid,
                summary: summary.as_deref(),
                verdict: verdict.as_deref(),
                feedback: feedback.as_deref(),
                feedback_json: feedback_json.as_deref(),
                blocking,
                publication_failure: None,
            })?;
            output::emit(&serde_json::json!({ "ok": true, "mailbox_id": id }));
            Ok(0)
        }
        cli::Command::ReviewDraft {
            agent,
            pr,
            blocking,
            feedback_file,
            run_id,
        } => {
            let feedback = input::read_text(input::TextSource::File(feedback_file))?;
            verdict::validate_review_draft(blocking, &feedback).map_err(QuorumError::Usage)?;
            let rid = resolve_run_id(run_id, "review-draft")?;
            let db = paths::db_path()?;
            let mut conn = quorum_core::db::open(&db)?;
            let cap = quorum_core::capabilities::validate(&conn, &rid, &agent, "reviewer", None)
                .map_err(|e| QuorumError::Usage(format!("run-id validation: {e}")))?;
            let row = quorum_core::mailbox::MailboxRow {
                agent,
                kind: quorum_core::mailbox::MailboxKind::ReviewDraft,
                task_id: Some(cap.task_id),
                pr: Some(pr),
                verdict: None,
                feedback: Some(feedback),
                note: None,
                to_agent: None,
                payload: verdict::attestation_payload(Some(blocking)),
            };
            let id = quorum_core::mailbox::append(&mut conn, &row)?;
            output::emit(&serde_json::json!({ "ok": true, "mailbox_id": id }));
            Ok(0)
        }
        cli::Command::TaskClose {
            agent,
            task_id,
            reason_stdin,
            reason_file,
        } => {
            let reason = read_optional_body(reason_stdin, reason_file)?.ok_or_else(|| {
                QuorumError::Usage(
                    "--reason-stdin or --reason-file is required for `task-close`".into(),
                )
            })?;
            let repo = paths::resolve_repo()?;
            let db_path = paths::db_path_for_repo(&repo)?;
            let conn = quorum_core::db::open(&db_path)?;
            let pr = quorum_core::tasks::task_pr_reference(&conn, task_id)?;
            drop(conn);
            // This network lookup deliberately precedes the close transaction:
            // task-close must never keep a SQLite write lock while asking
            // GitHub whether its retained PR actually merged.
            let merge_commit_sha = if let Some(pr) = pr {
                let executor = serve::merge::GhMergeExecutor {
                    // task-close resolves no serve config, so it keeps using
                    // the token gh itself would use (no merge token file).
                    credentials: std::sync::Arc::new(
                        github_credentials::LocalDefaultCredentialSource::new(None),
                    ),
                    publication_credentials: std::sync::Arc::new(
                        github_credentials::LocalDefaultCredentialSource::new(None),
                    ),
                    gh_repo: Some(repo),
                    // task-close only queries PR state; these merge-policy
                    // fields are not consulted by merge_commit_status.
                    base_branch: "main".into(),
                    self_update_branch: "main".into(),
                    gh_program: std::path::PathBuf::from("gh"),
                };
                match executor.merge_commit_status(pr, std::path::Path::new(".")) {
                    serve::merge::MergeCommitStatus::Merged {
                        merge_commit_sha: Some(sha),
                    } => Some(sha),
                    serve::merge::MergeCommitStatus::Merged {
                        merge_commit_sha: None,
                    } => {
                        return Err(QuorumError::Io(format!(
                            "PR #{pr} is merged but GitHub did not return its merge commit SHA"
                        )));
                    }
                    serve::merge::MergeCommitStatus::Open
                        if !manual_close_reason_marks_obsolete(&reason) =>
                    {
                        return Err(QuorumError::Usage(format!(
                            "PR #{pr} is still open; task-close requires a reason explicitly marking the task obsolete"
                        )));
                    }
                    serve::merge::MergeCommitStatus::Open
                    | serve::merge::MergeCommitStatus::Closed => None,
                    serve::merge::MergeCommitStatus::Unknown => {
                        return Err(QuorumError::Io(format!(
                            "could not determine whether PR #{pr} is merged; refusing manual close"
                        )));
                    }
                }
            } else {
                None
            };
            let mut conn = quorum_core::db::open(&db_path)?;
            match quorum_core::tasks::close_manual(
                &mut conn,
                &agent,
                task_id,
                &reason,
                merge_commit_sha.as_deref(),
                now,
            )? {
                Some(task) => {
                    let compact = quorum_core::tasks::TaskCompact::from(&task);
                    output::emit(&compact);
                    Ok(0)
                }
                None => {
                    output::emit(&serde_json::json!({
                        "ok": false,
                        "reason": "task not found or already done/cancelled",
                    }));
                    Ok(1)
                }
            }
        }
        cli::Command::TaskRetry { task_id, by } => {
            let (json, exit) = coordinator::task_retry(&paths::db_path()?, task_id, &by, now)?;
            println!("{json}");
            Ok(exit)
        }
        cli::Command::TaskAnswer {
            task_id,
            by,
            body_stdin,
            body_file,
            repo,
        } => {
            let answer = read_optional_body(body_stdin, body_file)?.ok_or_else(|| {
                QuorumError::Usage(
                    "--body-stdin or --body-file is required for `task-answer`".into(),
                )
            })?;
            let resolved_repo = resolve_repo_override(repo.as_deref())?;
            let db_path = paths::ensure_repo_dir(&resolved_repo)?;
            let (json, exit) = coordinator::task_answer(&db_path, task_id, &by, &answer, now)?;
            println!("{json}");
            Ok(exit)
        }
        cli::Command::DecompositionAdoptRecovery {
            original_child_id,
            recovery_task_id,
            by,
        } => {
            let mut conn = quorum_core::db::open(&paths::db_path()?)?;
            let adopted = quorum_core::decomposition::adopt_explicit_recovery_delivery(
                &mut conn,
                &quorum_core::decomposition::ExplicitRecoveryAdoption {
                    original_child_id,
                    recovery_task_id,
                    authorized_by: &by,
                    now,
                },
            )?;
            if adopted {
                output::emit(&serde_json::json!({
                    "ok": true,
                    "original_child_id": original_child_id,
                    "recovery_task_id": recovery_task_id,
                    "authorized_by": by,
                }));
                Ok(0)
            } else {
                output::emit(&serde_json::json!({
                    "ok": false,
                    "reason": "exact recovery pair is ineligible, stale, or already adopted",
                    "original_child_id": original_child_id,
                    "recovery_task_id": recovery_task_id,
                }));
                Ok(1)
            }
        }
        cli::Command::Kill {
            agent,
            by,
            reason_stdin,
            reason_file,
        } => {
            let reason = read_optional_body(reason_stdin, reason_file)?;
            let db = paths::db_path()?;
            let mut conn = quorum_core::db::open(&db)?;
            let row = quorum_core::mailbox::MailboxRow {
                agent: by,
                kind: quorum_core::mailbox::MailboxKind::Kill,
                task_id: None,
                pr: None,
                verdict: None,
                feedback: None,
                note: reason,
                to_agent: Some(agent),
                payload: None,
            };
            let id = quorum_core::mailbox::append(&mut conn, &row)?;
            output::emit(&serde_json::json!({ "ok": true, "mailbox_id": id }));
            Ok(0)
        }
        cli::Command::Serve {
            config: config_flag,
            cap,
            repo_dir,
            worktree_base,
            names_file,
            agent_bin,
            merge_token_file,
            merge_cmd,
            merge_checks_cmd,
            merge_mergeability_cmd,
            incomplete_clone_mode,
            skip_enclosing_repo_check,
            allow_file_credential_remote,
            merge_checks_timeout_secs,
            merge_checks_poll_secs,
            no_bare_agent,
            max_turn_tokens,
            max_task_tokens,
            max_turn_cost_usd,
            max_task_cost_usd,
            max_turn_wall_secs,
            max_idle_secs,
            max_busy_idle_secs,
            max_task_wall_secs,
            idle_timeout_secs,
            allowed_tools,
            log_dir,
            self_update_drain,
            drain_timeout_secs,
            self_repo,
            sha_poll_interval_secs,
            repo,
            base_branch,
            self_update_branch,
            self_update_source_dir,
            exit_when_gone,
            doctor_enabled,
            commit_identity_name,
            commit_identity_email,
        } => {
            // The orchestrator MCP token is not a daemon input. If the
            // operator exported it anyway, drop it here, before any thread
            // exists, so no process the daemon starts can inherit it.
            std::env::remove_var(orchestrator_mcp::TOKEN_ENV);
            use serve_config::*;

            // Step 1: determine repo identity (needed for default config path).
            // Flag > file-at-explicit-path > error. We need repo before we can
            // resolve the default config path, but repo might BE in the config file.
            // Break the cycle: if --config is explicit, load that; if --repo is
            // given, derive the default path from it; otherwise try loading from
            // repo_dir detection.
            let (file_cfg, config_path_used) = if let Some(ref p) = config_flag {
                let path = std::path::Path::new(p);
                let cfg = load(path, true)?;
                (cfg, Some(p.clone()))
            } else if let Some(ref r) = repo {
                let path = default_config_path(r)?;
                if path.exists() {
                    let cfg = load(&path, false)?;
                    (cfg, Some(path.to_string_lossy().into_owned()))
                } else {
                    (ServeFileConfig::default(), None)
                }
            } else {
                (ServeFileConfig::default(), None)
            };

            let r_repo = resolve_str(repo.as_deref(), file_cfg.repo.as_deref(), "");
            if r_repo.value.is_empty() {
                return Err(QuorumError::Usage(
                    "serve requires --repo (or repo in config file)".into(),
                ));
            }
            // The configured repository is the daemon's only GitHub target:
            // it is never inferred from repo_dir's remote.
            let gh_repo = github_credentials::GhRepo::parse(&r_repo.value).map_err(|error| {
                QuorumError::Usage(format!(
                    "serve requires --repo (or repo in config file) to be a GitHub owner/name: \
                     {error}"
                ))
            })?;
            // Register `<state dir>/empty` before any daemon gh or git call.
            let db = paths::ensure_repo_dir(&r_repo.value)?;
            let state_dir = db
                .parent()
                .ok_or_else(|| QuorumError::Io("quorum.db path has no parent directory".into()))?;
            quorum_core::git::register_process_empty_dir(quorum_core::git::EmptyDir::ensure(
                state_dir,
            )?)?;

            // If we didn't load a config (no --config, no --repo for default path),
            // try the default path using the now-resolved repo.
            let (file_cfg, config_path_used) =
                if config_path_used.is_none() && config_flag.is_none() {
                    let path = default_config_path(&r_repo.value)?;
                    if path.exists() {
                        let cfg = load(&path, false)?;
                        let p = path.to_string_lossy().into_owned();
                        (cfg, Some(p))
                    } else {
                        (file_cfg, None)
                    }
                } else {
                    (file_cfg, config_path_used)
                };

            // Routing is a coherent hard cutover: even an absent default file
            // must fail before the daemon can claim work.
            serve_config::validate_model_routing(&file_cfg)?;
            // Clone workspace mode is incomplete: reachable only behind the
            // hidden test-only gate. Linked-worktree stays the default.
            let workspace = serve_config::resolve_workspace(&file_cfg)?;
            if workspace.mode == quorum_core::git::WorkspaceMode::Clone && !incomplete_clone_mode {
                return Err(QuorumError::Usage(
                    "workspace_mode = \"clone\" is not available yet; use the default \
                     \"linked-worktree\""
                        .into(),
                ));
            }

            let r_repo_dir = resolve_str(repo_dir.as_deref(), file_cfg.repo_dir.as_deref(), "");
            if r_repo_dir.value.is_empty() {
                return Err(QuorumError::Usage(
                    "serve requires --repo-dir (or repo_dir in config file)".into(),
                ));
            }
            let r_wt = resolve_str(
                worktree_base.as_deref(),
                file_cfg.worktree_base.as_deref(),
                "",
            );
            if r_wt.value.is_empty() {
                return Err(QuorumError::Usage(
                    "serve requires --worktree-base (or worktree_base in config file)".into(),
                ));
            }
            let r_cap = resolve_val(cap, file_cfg.cap, serve_config::DEFAULT_CAP);
            let r_names = resolve_opt_str(names_file.as_deref(), file_cfg.names_file.as_deref());
            let r_agent_bin = resolve_opt_str(agent_bin.as_deref(), file_cfg.agent_bin.as_deref());
            let r_merge_token = resolve_opt_str(
                merge_token_file.as_deref(),
                file_cfg.merge_token_file.as_deref(),
            );
            // Checked against the merge token file resolved from flag or file,
            // so `--merge-token-file` plus a configured command is refused too.
            let r_github_credential_command = serve_config::resolve_github_credential_command(
                &file_cfg,
                r_merge_token.value.as_deref(),
            )?;
            let credential_command_configured = r_github_credential_command.is_some();
            if credential_command_configured && merge_cmd.is_some() {
                // The `--merge-cmd` test executor has no credential source of
                // its own; refusing keeps every daemon `gh` call on the command.
                return Err(QuorumError::Usage(
                    "github_credential_command cannot be combined with --merge-cmd".into(),
                ));
            }
            let r_no_bare = resolve_bool(no_bare_agent, file_cfg.no_bare_agent, true);
            let r_max_turn_tokens = resolve_opt(max_turn_tokens, file_cfg.max_turn_tokens);
            let r_max_task_tokens = resolve_opt(max_task_tokens, file_cfg.max_task_tokens);
            let r_token_limit_basis =
                resolve_token_limit_basis(file_cfg.token_limit_basis.as_deref())?;
            validate_token_ceilings(r_max_turn_tokens.value, r_max_task_tokens.value)?;
            let r_max_turn_cost = resolve_opt(max_turn_cost_usd, file_cfg.max_turn_cost_usd);
            let r_max_task_cost = resolve_opt(max_task_cost_usd, file_cfg.max_task_cost_usd);
            serve_config::validate_routed_cost_limits(
                &file_cfg,
                r_max_turn_cost.value,
                r_max_task_cost.value,
            )?;
            let r_max_turn_wall = resolve_opt(max_turn_wall_secs, file_cfg.max_turn_wall_secs);
            let r_max_idle = serve_config::resolve_idle_limit(
                max_idle_secs,
                max_turn_wall_secs,
                file_cfg.max_idle_secs,
                file_cfg.max_turn_wall_secs,
            );
            if r_max_turn_wall.value.is_some() {
                eprintln!(
                    "quorum serve: WARNING: max_turn_wall_secs is deprecated; it now sets the max_idle_secs idle timeout when max_idle_secs is unset"
                );
            }
            let r_max_busy_idle = resolve_val(
                max_busy_idle_secs,
                file_cfg.max_busy_idle_secs,
                serve_config::DEFAULT_MAX_BUSY_IDLE_SECS,
            );
            serve_config::validate_busy_idle_secs(r_max_busy_idle.value)
                .map_err(QuorumError::Usage)?;
            let r_max_task_wall = resolve_opt(max_task_wall_secs, file_cfg.max_task_wall_secs);
            let r_idle_timeout = resolve_opt(idle_timeout_secs, file_cfg.idle_timeout_secs);
            let r_allowed_tools =
                resolve_opt_str(allowed_tools.as_deref(), file_cfg.allowed_tools.as_deref());
            let r_log_dir = resolve_opt_str(log_dir.as_deref(), file_cfg.log_dir.as_deref());
            let r_self_update = resolve_bool(self_update_drain, file_cfg.self_update_drain, false);
            let r_drain_timeout = resolve_val(drain_timeout_secs, file_cfg.drain_timeout_secs, 900);
            let r_self_repo = resolve_opt_str(self_repo.as_deref(), file_cfg.self_repo.as_deref());
            let r_sha_poll =
                resolve_val(sha_poll_interval_secs, file_cfg.sha_poll_interval_secs, 600);
            validate_external_poll_interval("sha_poll_interval_secs", r_sha_poll.value)?;
            let r_base_branch = resolve_str(
                base_branch.as_deref(),
                file_cfg.base_branch.as_deref(),
                "main",
            );
            // Self-update polling has an independent branch, but preserves
            // existing deployments by inheriting the fully resolved task/PR base.
            let r_self_update_branch =
                if self_update_branch.is_some() || file_cfg.self_update_branch.is_some() {
                    resolve_str(
                        self_update_branch.as_deref(),
                        file_cfg.self_update_branch.as_deref(),
                        "main",
                    )
                } else {
                    r_base_branch.clone()
                };
            // The self-update source dir has no file-config counterpart: it
            // defaults to the resolved repo_dir so a daemon run without a
            // supervisor polls the same repo it manages, exactly as before.
            let r_self_update_source_dir =
                resolve_str(self_update_source_dir.as_deref(), None, &r_repo_dir.value);
            let r_merge_checks_timeout = resolve_val(
                merge_checks_timeout_secs,
                file_cfg.merge_checks_timeout_secs,
                900,
            );
            let r_merge_checks_poll =
                resolve_val(merge_checks_poll_secs, file_cfg.merge_checks_poll_secs, 30);
            validate_external_poll_interval("merge_checks_poll_secs", r_merge_checks_poll.value)?;
            let r_required_jobs: Vec<String> = file_cfg.required_jobs.clone().unwrap_or_default();
            let r_master_ci_gate = resolve_bool(false, file_cfg.master_ci_gate, false);
            let r_master_ci_timeout = resolve_val(None, file_cfg.master_ci_timeout_secs, 300);
            let r_doctor_enabled = resolve_bool(doctor_enabled, file_cfg.doctor_enabled, false);
            let resource_monitor = serve_config::resolve_resource_monitor_config(&file_cfg)?;
            let r_resource_poll = resolve_val(
                None,
                file_cfg.resource_poll_secs,
                resource_health::DEFAULT_RESOURCE_POLL_SECS,
            );
            let r_disk_warn = resolve_val(
                None,
                file_cfg.disk_warn_free_gib,
                resource_health::DEFAULT_DISK_WARN_FREE_GIB,
            );
            let r_disk_critical = resolve_val(
                None,
                file_cfg.disk_critical_free_gib,
                resource_health::DEFAULT_DISK_CRITICAL_FREE_GIB,
            );
            let r_memory_warn = resolve_val(
                None,
                file_cfg.memory_warn_available_pct,
                resource_health::DEFAULT_MEMORY_WARN_AVAILABLE_PCT,
            );
            let r_memory_critical = resolve_val(
                None,
                file_cfg.memory_critical_available_pct,
                resource_health::DEFAULT_MEMORY_CRITICAL_AVAILABLE_PCT,
            );
            // Defaults preserve the mandatory R2 gate.  Sampling is opt-in by
            // lowering p (and optionally setting a coverage floor).
            let r_r2_enabled = file_cfg.r2_enabled.unwrap_or(true);
            let r_r2_target_per_stratum = file_cfg.r2_target_per_stratum.unwrap_or(0);
            let r_r2_steady_state_p = file_cfg.r2_steady_state_p.unwrap_or(1.0);
            serve_config::validate_r2_sampling(r_r2_target_per_stratum, r_r2_steady_state_p)?;

            // Rework ceiling: unset preserves the compiled default. Stamped onto
            // each task at adoption, immutable thereafter.
            let r_max_rework = file_cfg
                .max_rework
                .unwrap_or(quorum_core::lifecycle::REWORK_CAP);
            serve_config::validate_max_rework(r_max_rework)?;
            let r_max_graph_children_working = serve_config::resolve_max_graph_children_working(
                file_cfg.max_graph_children_working,
                r_cap.value,
            )?;
            let r_reviewer_cap = serve_config::Sourced {
                value: serve_config::resolve_reviewer_cap(file_cfg.reviewer_cap, r_cap.value)?,
                source: if file_cfg.reviewer_cap.is_some() {
                    serve_config::Source::File
                } else {
                    serve_config::Source::Default
                },
            };
            let r_max_active_graphs =
                serve_config::resolve_max_active_graphs(file_cfg.max_active_graphs)?;

            let model_profiles = file_cfg.model_profiles.clone().ok_or_else(|| {
                QuorumError::Usage("serve config requires [model_profiles]".into())
            })?;
            serve_config::validate_agent_bin_for_profiles(
                r_agent_bin.value.as_deref(),
                &model_profiles,
            )?;
            let routing = file_cfg
                .routing
                .clone()
                .ok_or_else(|| QuorumError::Usage("serve config requires [routing]".into()))?;
            let codex_sandbox = file_cfg
                .codex
                .as_ref()
                .and_then(|c| c.sandbox.clone())
                .unwrap_or_else(|| "danger-full-access".to_string());
            let grok = serve_config::resolve_grok_adapter(file_cfg.grok.as_ref())?;
            let external_runner =
                serve_config::resolve_external_runner(&file_cfg)?.map(std::sync::Arc::new);
            let agent_mcp = serve_config::resolve_agent_mcp(&file_cfg)?;
            // Captured once, before any daemon work: an unresolvable identity
            // fails startup instead of a later sync or remediation merge.
            let commit_identity = serve_config::resolve_commit_identity(
                commit_identity_name
                    .as_deref()
                    .zip(commit_identity_email.as_deref()),
                file_cfg.commit_identity.as_ref(),
                || serve_config::host_global_git_identity(&[]),
            )?;

            // Print the resolved config banner.
            let banner_text = banner(&BannerData {
                config_path: config_path_used.as_deref(),
                repo: &r_repo,
                repo_dir: &r_repo_dir,
                worktree_base: &r_wt,
                base_branch: &r_base_branch,
                self_update_branch: &r_self_update_branch,
                self_update_source_dir: &r_self_update_source_dir,
                cap: &r_cap,
                reviewer_cap: &r_reviewer_cap,
                model_profiles: &model_profiles,
                routing: &routing,
                log_dir: &r_log_dir,
                no_bare_agent: &r_no_bare,
                self_update_drain: &r_self_update,
                drain_timeout_secs: &r_drain_timeout,
                max_idle_secs: &r_max_idle,
                max_busy_idle_secs: &r_max_busy_idle,
                max_task_wall_secs: &r_max_task_wall,
                idle_timeout_secs: &r_idle_timeout,
                max_turn_tokens: &r_max_turn_tokens,
                max_task_tokens: &r_max_task_tokens,
                token_limit_basis: &r_token_limit_basis,
                max_turn_cost_usd: &r_max_turn_cost,
                max_task_cost_usd: &r_max_task_cost,
                merge_checks_timeout_secs: &r_merge_checks_timeout,
                required_jobs: &r_required_jobs,
                master_ci_gate: &r_master_ci_gate,
                master_ci_timeout_secs: &r_master_ci_timeout,
                doctor_enabled: &r_doctor_enabled,
                resource_poll_secs: &r_resource_poll,
                disk_warn_free_gib: &r_disk_warn,
                disk_critical_free_gib: &r_disk_critical,
                memory_warn_available_pct: &r_memory_warn,
                memory_critical_available_pct: &r_memory_critical,
                commit_identity: &commit_identity,
            });
            eprintln!(
                "quorum serve: {}",
                banner_text.replace('\n', "\nquorum serve: ")
            );

            let r_session_base = serve_config::resolve_session_base(
                file_cfg.session_base.as_deref(),
                state_dir,
                std::path::Path::new(&r_wt.value),
            )?;

            let merge_executor: std::sync::Arc<dyn serve::merge::MergeExecutor> =
                if let Some(cmd) = merge_cmd {
                    std::sync::Arc::new(serve::merge::CommandMergeExecutor {
                        command: cmd,
                        checks_cmd: merge_checks_cmd,
                        mergeability_cmd: merge_mergeability_cmd,
                    })
                } else {
                    let (credentials, publication_credentials) = serve_github_credentials(
                        r_github_credential_command,
                        r_merge_token.value.as_deref(),
                    );
                    std::sync::Arc::new(serve::merge::GhMergeExecutor {
                        credentials,
                        publication_credentials,
                        gh_repo: Some(gh_repo.as_str().to_string()),
                        base_branch: r_base_branch.value.clone(),
                        self_update_branch: r_self_update_branch.value.clone(),
                        gh_program: std::path::PathBuf::from("gh"),
                    })
                };

            let resolved_log_dir = Some(
                r_log_dir
                    .value
                    .map(std::path::PathBuf::from)
                    .unwrap_or_else(|| {
                        paths::home_dir()
                            .unwrap_or_else(|_| std::path::PathBuf::from(".quorum"))
                            .join("logs")
                    }),
            );
            // The daemon push URL is resolved and rewrite-checked once, here;
            // no push ever reads a worktree's `remote.origin.url`.
            let push_url = serve_config::resolve_push_url(
                &workspace,
                std::path::Path::new(&r_repo_dir.value),
                state_dir,
            )?;
            eprintln!(
                "quorum serve: push URL {} ({})",
                push_url.url.as_str(),
                push_url.source
            );
            serve_config::validate_credential_command_push_url(
                &push_url,
                credential_command_configured,
                allow_file_credential_remote,
            )?;
            // Resolved before clone-mode startup creates anything. With a
            // command, `merge_executor` holds the one shared command source.
            let transport_credentials = serve::managed_remote_transport_credentials(
                credential_command_configured.then(|| merge_executor.github_credentials()),
                push_url.url.as_str(),
                workspace.mode == quorum_core::git::WorkspaceMode::Clone,
            )?;
            let clone_read_only = if workspace.mode == quorum_core::git::WorkspaceMode::Clone {
                Some(std::sync::Arc::new(clone_mode_startup(
                    &push_url.url,
                    &workspace,
                    state_dir,
                    std::path::Path::new(&r_repo_dir.value),
                    std::path::Path::new(&r_wt.value),
                    resolved_log_dir.as_deref().unwrap_or(state_dir),
                    skip_enclosing_repo_check,
                )?))
            } else {
                None
            };
            let resolved_self_repo = if r_self_update.value {
                r_self_repo
                    .value
                    // Defaults to the configured managed repository (never
                    // repo_dir's remote).
                    .or_else(|| Some(gh_repo.as_str().to_string()))
            } else {
                None
            };

            let config = serve::ServeConfig {
                db_path: db,
                cap: r_cap.value,
                repo_dir: std::path::PathBuf::from(r_repo_dir.value),
                worktree_base: std::path::PathBuf::from(r_wt.value),
                session_base: r_session_base,
                names_file: r_names.value.map(std::path::PathBuf::from),
                agent_bin: r_agent_bin.value,
                codex_sandbox,
                grok,
                pr_target_program: None,
                model_profiles,
                routing,
                merge_executor,
                bare_agent: !r_no_bare.value,
                limits: serve::CostLimits {
                    max_turn_tokens: r_max_turn_tokens.value,
                    max_task_tokens: r_max_task_tokens.value,
                    token_limit_basis: r_token_limit_basis.value,
                    max_turn_cost_usd: r_max_turn_cost.value,
                    max_task_cost_usd: r_max_task_cost.value,
                    max_idle_secs: r_max_idle.value,
                    max_busy_idle_secs: Some(r_max_busy_idle.value),
                    max_task_wall_secs: r_max_task_wall.value,
                    idle_timeout_secs: r_idle_timeout.value,
                },
                log_dir: resolved_log_dir,
                self_update_drain: r_self_update.value,
                drain_timeout_secs: r_drain_timeout.value,
                self_repo: resolved_self_repo,
                sha_poll_interval_secs: r_sha_poll.value,
                merge_checks_timeout_secs: r_merge_checks_timeout.value,
                merge_checks_poll_secs: r_merge_checks_poll.value,
                repo: r_repo.value,
                base_branch: r_base_branch.value,
                self_update_branch: r_self_update_branch.value,
                self_update_source_dir: std::path::PathBuf::from(r_self_update_source_dir.value),
                exit_when_gone: exit_when_gone.map(std::path::PathBuf::from),
                required_jobs: r_required_jobs,
                master_ci_gate: r_master_ci_gate.value,
                master_ci_timeout_secs: r_master_ci_timeout.value,
                allowed_tools: r_allowed_tools.value.map(|s| s.to_string()),
                doctor_enabled: r_doctor_enabled.value,
                resource_monitor,
                r2_enabled: r_r2_enabled,
                r2_target_per_stratum: r_r2_target_per_stratum,
                r2_steady_state_p: r_r2_steady_state_p,
                max_rework: r_max_rework,
                max_graph_children_working: Some(r_max_graph_children_working),
                reviewer_cap: r_reviewer_cap.value,
                max_active_graphs: r_max_active_graphs,
                // Set by `run_serve` once the agent MCP listener is bound.
                agent_mcp_url: None,
                review_publication: None,
                external_runner,
                commit_identity: commit_identity.identity,
                push_url: Some(push_url.url.as_str().to_string()),
                clone_read_only,
                transport_credentials,
            };
            Ok(serve::run_serve(config, agent_mcp)?)
        }
        cli::Command::Tail { agent, follow, raw } => {
            let conn = quorum_core::db::open(&paths::db_path()?)?;
            let entries = quorum_core::journal::list_in_flight(&conn)?;
            let in_flight_dir = entries
                .iter()
                .find(|e| e.agent == agent)
                .and_then(|e| e.log_dir.clone())
                .map(std::path::PathBuf::from);
            let session_dir = match in_flight_dir {
                Some(dir) => dir,
                None => {
                    // Not in flight: fall back to the newest retained session dir.
                    let repo = paths::resolve_repo()?;
                    let serve_config_path = serve_config::default_config_path(&repo)?;
                    let configured = serve_config::load(&serve_config_path, false)?.log_dir;
                    let log_root = resolve_web_log_dir(None, configured, paths::home_dir()?);
                    serve::session_log::latest_session_dir(&log_root, &agent)
                        .map_err(|e| QuorumError::Io(e.to_string()))?
                        .ok_or_else(|| {
                            QuorumError::Usage(format!(
                                "no session log found for agent '{agent}' (not in flight, and no retained session directory under {})",
                                log_root.display()
                            ))
                        })?
                }
            };
            let log_dir = session_dir.as_path();
            let stream_path = log_dir.join("stream.jsonl");
            if !stream_path.exists() {
                return Err(QuorumError::Usage(format!(
                    "stream.jsonl not found at {}",
                    stream_path.display()
                )));
            }
            drop(conn);

            use std::io::{BufRead, BufReader, Seek, SeekFrom};

            let print_from = |file: &mut std::fs::File| -> std::io::Result<()> {
                let reader = BufReader::new(file.try_clone()?);
                for line in reader.lines() {
                    let line = line?;
                    if line.trim().is_empty() {
                        continue;
                    }
                    if let Some(rendered) = tail_output_for_line(&agent, raw, &line) {
                        if raw {
                            println!("{rendered}");
                        } else {
                            print!("{rendered}");
                        }
                    }
                }
                Ok(())
            };

            let mut file =
                std::fs::File::open(&stream_path).map_err(|e| QuorumError::Io(e.to_string()))?;
            print_from(&mut file).map_err(|e| QuorumError::Io(e.to_string()))?;

            if follow {
                loop {
                    std::thread::sleep(std::time::Duration::from_millis(500));
                    let pos = file
                        .stream_position()
                        .map_err(|e| QuorumError::Io(e.to_string()))?;
                    let meta = file
                        .metadata()
                        .map_err(|e| QuorumError::Io(e.to_string()))?;
                    if meta.len() > pos {
                        file.seek(SeekFrom::Start(pos))
                            .map_err(|e| QuorumError::Io(e.to_string()))?;
                        print_from(&mut file).map_err(|e| QuorumError::Io(e.to_string()))?;
                    }
                }
            }

            Ok(0)
        }
        cli::Command::Perf {
            by,
            all,
            json,
            facts,
        } => {
            if facts {
                let conn = quorum_core::db::open(&paths::db_path()?)?;
                let report = quorum_core::perf::perf_facts(&conn, all)?;
                output::emit(&report);
                return Ok(0);
            }
            let cut = match by.as_deref() {
                None => quorum_core::perf::PerfCut::Default,
                Some("complexity") => quorum_core::perf::PerfCut::Complexity,
                Some("reviewer") => quorum_core::perf::PerfCut::Reviewer,
                Some("risk-flag" | "risk_flag") => quorum_core::perf::PerfCut::RiskFlag,
                Some(other) => {
                    return Err(QuorumError::Usage(format!(
                        "unknown --by value '{other}'; valid: complexity, reviewer, risk-flag"
                    )));
                }
            };
            let conn = quorum_core::db::open(&paths::db_path()?)?;
            let report = quorum_core::perf::perf_with(&conn, cut, "pending", "pending", all)?;
            if json {
                output::emit(&report);
            } else {
                quorum_core::perf::render_table(&report);
            }
            Ok(0)
        }
        cli::Command::Classify {
            backfill,
            config: config_flag,
            agent_bin,
            no_bare_agent,
        } => {
            if !backfill {
                return Err(QuorumError::Usage(
                    "classify requires --backfill (daemon handles live classification)".into(),
                ));
            }
            let db = paths::db_path()?;
            // Backfill is a supported classification writer, so a task it makes
            // dispatchable must receive the durable adoption-time cap before
            // claim — otherwise lifecycle/R2/reviewer consumers fall back to the
            // compiled default despite a configured `max_rework`.
            //
            // When the operator passes `--config <path>`, resolve from that
            // exact file so the stamped cap matches the daemon started with
            // the same `--config`. When absent, resolve from the same
            // per-repo default path the daemon uses. Explicit-config missing
            // must fail exit 2 (same policy as `serve --config`) so backfill
            // cannot silently diverge from an intended non-default policy;
            // an absent default file falls back to `REWORK_CAP`, matching
            // `serve` without a config.
            let max_rework = if let Some(ref p) = config_flag {
                let path = std::path::Path::new(p);
                if !path.exists() {
                    return Err(QuorumError::Usage(format!(
                        "classify --config: file not found: {}",
                        path.display()
                    )));
                }
                serve_config::resolve_max_rework_at(path)?
            } else {
                let repo_slug = paths::try_resolve_repo().ok_or_else(|| {
                    QuorumError::Usage(
                        "classify --backfill: cannot resolve the current repository".into(),
                    )
                })?;
                serve_config::resolve_max_rework(&repo_slug)?
            };
            let mut total_stored = 0;
            let mut total_tasks = 0;
            let rt = tokio::runtime::Runtime::new()
                .map_err(|e| QuorumError::Io(format!("tokio runtime: {e}")))?;

            loop {
                // The query itself is bounded. Re-open between batches so the
                // provider call never keeps a SQLite connection or read
                // transaction alive.
                let (tasks, dup_context) = {
                    let conn = quorum_core::db::open(&db)?;
                    let tasks = quorum_core::classify::tasks_missing_cx_all(&conn)?;
                    let task_ids: Vec<i64> = tasks.iter().map(|task| task.id).collect();
                    let dup_context: Vec<_> = quorum_core::classify::dup_context_tasks(&conn)?
                        .into_iter()
                        .filter(|task| !task_ids.contains(&task.id))
                        .take(quorum_core::classify::DUP_CONTEXT_LIMIT)
                        .collect();
                    (tasks, dup_context)
                };
                if tasks.is_empty() {
                    break;
                }
                let pending_task_ids: Vec<i64> = tasks.iter().map(|task| task.id).collect();
                let pending_inputs = quorum_core::classify::classification_inputs(&tasks);

                let results = rt.block_on(async {
                    let mut slot = serve::classifier::spawn_classifier_configured(
                        &tasks,
                        &dup_context,
                        agent_bin.as_deref(),
                        !no_bare_agent,
                        // The built-in default classifier profile runs on Claude.
                        serve::runner::AgentKind::Claude,
                        serve::classifier::CLASSIFIER_MODEL,
                        serve::classifier::CLASSIFIER_EFFORT,
                        "workspace-write",
                        None,
                        "",
                    )
                    .await
                    .map_err(|e| QuorumError::Io(format!("spawn classifier: {e}")))?;

                    let deadline =
                        tokio::time::Instant::now() + serve::classifier::CLASSIFIER_TIMEOUT;
                    let response = loop {
                        if let Some(result) =
                            serve::classifier::drain_classifier_events(&mut slot).await
                        {
                            break match result {
                                serve::classifier::ClassifierResult::Done(text) => Ok(text),
                                serve::classifier::ClassifierResult::Error(error) => {
                                    Err(QuorumError::Io(error))
                                }
                            };
                        }
                        if matches!(slot.proc.try_wait(), Ok(Some(_))) {
                            break if slot.response_text.is_empty() {
                                Err(QuorumError::Io(
                                    "classifier exited without a response".into(),
                                ))
                            } else {
                                Ok(std::mem::take(&mut slot.response_text))
                            };
                        }
                        if tokio::time::Instant::now() >= deadline {
                            break Err(QuorumError::Io("classifier timed out".into()));
                        }
                    };
                    slot.kill_and_reap().await;
                    let response = response?;
                    serve::classifier::parse_validated_response(&response, &pending_task_ids)
                        .map_err(QuorumError::Io)
                })?;

                let stored = {
                    let mut conn = quorum_core::db::open(&db)?;
                    quorum_core::classify::store_classifications_and_stamp_rework_cap(
                        &mut conn,
                        &results,
                        &pending_inputs,
                        &quorum_core::classify::classifier_provenance(
                            serve::classifier::CLASSIFIER_MODEL,
                        ),
                        quorum_core::clock::now(),
                        max_rework,
                    )?
                };
                total_stored += stored;
                total_tasks += pending_task_ids.len();
            }

            output::emit(&serde_json::json!({
                "classified": total_stored,
                "total_tasks": total_tasks,
                "message": if total_stored == 0 {
                    "all tasks already have a complete v2 classification"
                } else {
                    "classification backfill complete"
                },
            }));
            Ok(0)
        }
        cli::Command::ReviewInterpret {
            pr,
            repo,
            task_id,
            agent_bin,
            no_bare_agent,
            json,
        } => {
            // Manual re-run / backfill surface for the automatic post-merge
            // collector (see quorum/src/serve/collector.rs). Normal merged PRs
            // are collected by the daemon automatically; this command exists to
            // (a) backfill review_findings on PRs that merged before the
            // collector existed, and (b) retry when a collector run recorded
            // status='failed'. Both paths write through the same idempotent
            // pipeline — retries overwrite prior rows keyed on pr_number.
            let db = paths::db_path()?;
            let repo_dir = paths::git_toplevel()
                .unwrap_or_else(|| std::env::current_dir().unwrap_or_else(|_| ".".into()));

            let request = serve::collector::CollectionRequest::new(
                pr,
                task_id,
                repo.clone(),
                db.clone(),
                repo_dir,
                agent_bin.clone(),
                !no_bare_agent,
            );

            let rt = tokio::runtime::Runtime::new()
                .map_err(|e| QuorumError::Io(format!("tokio runtime: {e}")))?;
            let outcome = rt.block_on(serve::collector::run_collection(&request))?;

            let mut conn = quorum_core::db::open(&db)?;
            let findings = quorum_core::review_findings::list_for_pr(&conn, pr)?;
            // #127: a successful CLI run consumes any pending daemon retry job
            // for the same PR — no need for the tick loop to re-run. Idempotent:
            // no row → no-op. Only clears on a real success; a failed manual
            // run leaves the row in place so the daemon retries with backoff.
            if outcome.status == quorum_core::review_findings::RunStatus::Success {
                let _ = quorum_core::review_interpret_jobs::delete(&mut conn, pr);
            }

            if json {
                output::emit(&serde_json::json!({
                    "pr": pr,
                    "status": match outcome.status {
                        quorum_core::review_findings::RunStatus::Success => "success",
                        quorum_core::review_findings::RunStatus::Failed => "failed",
                    },
                    "findings_count": outcome.findings_count,
                    "collector_model": serve::classifier::CLASSIFIER_MODEL,
                    "collector_version": serve::collector::COLLECTOR_VERSION,
                    "findings": findings,
                }));
            } else {
                eprintln!(
                    "PR #{}: {} findings stored (collector {} / {})",
                    pr,
                    outcome.findings_count,
                    serve::classifier::CLASSIFIER_MODEL,
                    serve::collector::COLLECTOR_VERSION,
                );
                for f in &findings {
                    let pushback = if f.author_pushback {
                        let accepted = match f.pushback_accepted {
                            Some(true) => " (accepted)",
                            Some(false) => " (overridden)",
                            None => "",
                        };
                        format!(" [pushback{accepted}]")
                    } else {
                        String::new()
                    };
                    let addressed = f
                        .addressed_status
                        .as_deref()
                        .map(|s| format!(" <{s}>"))
                        .unwrap_or_default();
                    eprintln!(
                        "  [{}/{}] {}{}{} (from {})",
                        f.kind,
                        f.severity.as_deref().unwrap_or("?"),
                        f.text,
                        addressed,
                        pushback,
                        f.source_endpoint,
                    );
                }
            }

            Ok(0)
        }
        cli::Command::Upgrade { check } => {
            let toplevel = paths::git_toplevel()
                .ok_or_else(|| QuorumError::Usage("not inside a git repository".into()))?;
            let skill_path = toplevel.join(".claude/skills/quorum/SKILL.md");
            let existing: String = std::fs::read_to_string(&skill_path).unwrap_or_default();
            if existing == EMBEDDED_SKILL {
                output::emit(&serde_json::json!({"ok": true, "status": "current"}));
                return Ok(0);
            }
            // Print unified diff to stderr (human-readable).
            for line in diff_lines(&existing, EMBEDDED_SKILL) {
                eprintln!("{line}");
            }
            if check {
                output::emit(&serde_json::json!({"ok": false, "status": "stale"}));
                return Ok(1);
            }
            if let Some(parent) = skill_path.parent() {
                std::fs::create_dir_all(parent).map_err(|e| QuorumError::Io(e.to_string()))?;
            }
            std::fs::write(&skill_path, EMBEDDED_SKILL)
                .map_err(|e| QuorumError::Io(e.to_string()))?;
            output::emit(&serde_json::json!({
                "ok": true,
                "status": "upgraded",
                "path": skill_path.to_string_lossy(),
            }));
            Ok(0)
        }
        cli::Command::Help => {
            print!("{}", cheatsheet::cheatsheet());
            Ok(0)
        }
        cli::Command::InspectMessage { seq, raw } => {
            let conn = quorum_core::db::open(&paths::db_path()?)?;
            match quorum_core::inspect::get_message(&conn, seq, now)? {
                Some(msg) => {
                    if raw {
                        output::emit(&msg);
                    } else {
                        output::emit(&serde_json::json!({
                            "message": msg,
                            "as_of": now,
                            "retention": quorum_core::inspect::MESSAGES_RETENTION,
                        }));
                    }
                    Ok(0)
                }
                None => {
                    output::emit(&serde_json::json!({
                        "ok": false,
                        "reason": "not found",
                        "as_of": now,
                        "retention": quorum_core::inspect::MESSAGES_RETENTION,
                    }));
                    Ok(1)
                }
            }
        }
        cli::Command::InspectMessages {
            author,
            recipient,
            kind,
            topic,
            refs_contains,
            state,
            since_seq,
            before_seq,
            since_ts,
            before_ts,
            limit,
            raw,
        } => {
            if let Some(ref s) = state {
                if s != "live" && s != "expired" {
                    return Err(QuorumError::Usage(format!(
                        "--state must be 'live' or 'expired' (got '{s}')"
                    )));
                }
            }
            check_nonneg("--limit", limit)?;
            let read_limit = load_cfg()?.read_limit;
            let effective_limit = limit.unwrap_or(read_limit);
            let conn = quorum_core::db::open(&paths::db_path()?)?;
            let f = quorum_core::inspect::MessagesFilter {
                author: author.as_deref(),
                recipient: recipient.as_deref(),
                kind: kind.as_deref(),
                topic: topic.as_deref(),
                refs_contains: refs_contains.as_deref(),
                state: state.as_deref(),
                since_seq,
                before_seq,
                since_ts,
                before_ts,
                limit: effective_limit,
            };
            let msgs = quorum_core::inspect::list_messages(&conn, &f, now)?;
            if raw {
                output::emit(&msgs);
            } else {
                let bounded = msgs.len() as i64 >= effective_limit;
                output::emit(&serde_json::json!({
                    "messages": msgs,
                    "count": msgs.len(),
                    "bounded": bounded,
                    "as_of": now,
                    "retention": quorum_core::inspect::MESSAGES_RETENTION,
                }));
            }
            Ok(0)
        }
        cli::Command::InspectEvents {
            kind,
            subject,
            state,
            since_seq,
            before_seq,
            since_ts,
            before_ts,
            limit,
            raw,
        } => {
            if let Some(ref s) = state {
                if s != "live" && s != "expired" {
                    return Err(QuorumError::Usage(format!(
                        "--state must be 'live' or 'expired' (got '{s}')"
                    )));
                }
            }
            check_nonneg("--limit", limit)?;
            let read_limit = load_cfg()?.read_limit;
            let effective_limit = limit.unwrap_or(read_limit);
            let conn = quorum_core::db::open(&paths::db_path()?)?;
            let f = quorum_core::inspect::EventsFilter {
                kind: kind.as_deref(),
                subject: subject.as_deref(),
                state: state.as_deref(),
                since_seq,
                before_seq,
                since_ts,
                before_ts,
                limit: effective_limit,
            };
            let evts = quorum_core::inspect::list_events(&conn, &f, now)?;
            if raw {
                output::emit(&evts);
            } else {
                let bounded = evts.len() as i64 >= effective_limit;
                output::emit(&serde_json::json!({
                    "events": evts,
                    "count": evts.len(),
                    "bounded": bounded,
                    "as_of": now,
                    "retention": quorum_core::inspect::EVENTS_RETENTION,
                }));
            }
            Ok(0)
        }
        cli::Command::InspectErrors {
            source,
            state,
            since_id,
            before_id,
            since_ts,
            before_ts,
            limit,
            raw,
        } => {
            if let Some(ref s) = state {
                if s != "live" && s != "expired" {
                    return Err(QuorumError::Usage(format!(
                        "--state must be 'live' or 'expired' (got '{s}')"
                    )));
                }
            }
            check_nonneg("--limit", limit)?;
            let read_limit = load_cfg()?.read_limit;
            let effective_limit = limit.unwrap_or(read_limit);
            let conn = quorum_core::db::open(&paths::db_path()?)?;
            let f = quorum_core::inspect::ErrorsFilter {
                source: source.as_deref(),
                state: state.as_deref(),
                since_id,
                before_id,
                since_ts,
                before_ts,
                limit: effective_limit,
            };
            let errs = quorum_core::inspect::list_errors(&conn, &f, now)?;
            if raw {
                output::emit(&errs);
            } else {
                let bounded = errs.len() as i64 >= effective_limit;
                output::emit(&serde_json::json!({
                    "errors": errs,
                    "count": errs.len(),
                    "bounded": bounded,
                    "as_of": now,
                    "retention": quorum_core::inspect::ERRORS_RETENTION,
                }));
            }
            Ok(0)
        }
    }
}

fn resolve_web_log_dir(
    explicit: Option<std::path::PathBuf>,
    configured: Option<String>,
    quorum_home: std::path::PathBuf,
) -> std::path::PathBuf {
    explicit
        .or_else(|| configured.map(std::path::PathBuf::from))
        .unwrap_or_else(|| quorum_home.join("logs"))
}

/// Format a single `quorum tail` record. Decomposition planners use a closed,
/// sanitized stream; every other agent keeps the existing provider-stream
/// renderer unchanged.
fn tail_output_for_line(agent: &str, raw: bool, line: &str) -> Option<String> {
    if agent.starts_with("decomposition-planner-") {
        let event = serde_json::from_str::<serve::session_log::SanitizedSessionEvent>(line).ok()?;
        return Some(if raw {
            line.to_string()
        } else {
            serve::render::render_sanitized_session_event(&event)
        });
    }

    if raw {
        Some(line.to_string())
    } else {
        grok_delta_tail_output(line).or_else(|| {
            serve::stream::parse_line(line).and_then(|event| serve::render::render_event(&event))
        })
    }
}

/// Grok in-progress tool updates are stored as output deltas. Render the
/// delta itself so `quorum tail` remains useful without reconstructing and
/// retaining every previous full snapshot.
fn grok_delta_tail_output(line: &str) -> Option<String> {
    let value = serde_json::from_str::<serde_json::Value>(line).ok()?;
    if value.get("type").and_then(serde_json::Value::as_str)
        == Some("provider.stream_bytes_truncated")
    {
        let limit = value
            .get("stream_limit_bytes")
            .and_then(serde_json::Value::as_u64)
            .unwrap_or(0);
        return Some(format!("> Session raw output truncated at {limit} bytes\n"));
    }
    if value.get("type").and_then(serde_json::Value::as_str) != Some("tool_call_update")
        || value
            .get("quorum_output_delta")
            .and_then(serde_json::Value::as_bool)
            != Some(true)
    {
        return None;
    }
    let tool_call_id = value
        .get("toolCallId")
        .and_then(serde_json::Value::as_str)?;
    let text = value
        .get("content")
        .and_then(serde_json::Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|item| {
            item.pointer("/content/text")
                .and_then(serde_json::Value::as_str)
        })
        .collect::<String>();
    Some(if text.is_empty() {
        format!("> Grok tool {tool_call_id} in progress\n")
    } else {
        format!("> Grok tool {tool_call_id}: {text}\n")
    })
}

fn diff_lines(old: &str, new: &str) -> Vec<String> {
    let mut out = Vec::new();
    let old_lines: Vec<&str> = old.lines().collect();
    let new_lines: Vec<&str> = new.lines().collect();
    out.push("--- installed".to_string());
    out.push("+++ embedded".to_string());
    // Simple line-by-line diff (good enough for a single small file).
    let max = old_lines.len().max(new_lines.len());
    let mut i = 0;
    while i < max {
        let ol = old_lines.get(i).copied().unwrap_or("");
        let nl = new_lines.get(i).copied().unwrap_or("");
        if ol == nl {
            out.push(format!(" {ol}"));
        } else {
            if i < old_lines.len() {
                out.push(format!("-{ol}"));
            }
            if i < new_lines.len() {
                out.push(format!("+{nl}"));
            }
        }
        i += 1;
    }
    out
}

fn main() {
    match run() {
        Ok(code) => std::process::exit(code),
        Err(e) => {
            output::emit_err(&e);
            std::process::exit(e.exit_code());
        }
    }
}

/// Clone-mode startup (behind `--incomplete-clone-mode`): refuse a
/// `worktree_base` enclosed by a git repository, then, with the remote URL
/// already resolved by `serve_config::resolve_push_url`, create the private
/// repository when absent, and verify it, then run the retention sweep of
/// `<worktree_base>/.retired/`. A tampered or misplaced private repository or
/// a sweep failure is exit 3. Returns the source of reviewer-family
/// workspaces: the verified private repository and its fetch source against
/// `remote_url` (a rewritten URL or an invalid `git_fsck_ignore` entry is
/// exit 2).
fn clone_mode_startup(
    remote_url: &quorum_core::private_repo::RemoteUrl,
    workspace: &serve_config::WorkspaceSettings,
    state_dir: &std::path::Path,
    repo_dir: &std::path::Path,
    worktree_base: &std::path::Path,
    log_dir: &std::path::Path,
    skip_enclosing_repo_check: bool,
) -> Result<serve::reviewer::CloneReadOnly> {
    use quorum_core::git::{HardenedGit, ObjectFormat, WorkspaceMode};
    use quorum_core::private_repo::{FetchSource, PrivateRepo, VerifyPaths};

    if !skip_enclosing_repo_check {
        refuse_enclosing_repository(worktree_base)?;
    }

    eprintln!(
        "quorum serve: clone workspace mode (incomplete, test-only): remote_url {}",
        remote_url.as_str()
    );
    let hardened = HardenedGit::startup("git", state_dir, WorkspaceMode::Clone)?;
    let path = workspace
        .private_repo
        .clone()
        .unwrap_or_else(|| state_dir.join(serve_config::PRIVATE_REPO_DIR_NAME));
    let repo = match std::fs::symlink_metadata(&path) {
        Ok(_) => PrivateRepo::open(&hardened, &path, ObjectFormat::Sha1),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            let repo = PrivateRepo::create(&hardened, &path, ObjectFormat::Sha1)?;
            eprintln!(
                "quorum serve: created private repository {}",
                path.display()
            );
            repo
        }
        Err(error) => {
            return Err(QuorumError::Io(format!(
                "inspect private repository {}: {error}",
                path.display()
            )))
        }
    };
    repo.verify(&VerifyPaths {
        repo_dir: repo_dir.to_path_buf(),
        worktree_base: worktree_base.to_path_buf(),
        log_dir: log_dir.to_path_buf(),
        staging_dir: worktree_base.join(CLONE_STAGING_DIR_NAME),
    })?;
    eprintln!(
        "quorum serve: verified private repository {}",
        path.display()
    );
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(|error| QuorumError::Io(format!("system clock before unix epoch: {error}")))?
        .as_secs();
    let swept = clone_retention::sweep_retired(
        worktree_base,
        now,
        clone_retention::DEFAULT_RETENTION_SECS,
    )?;
    for removed in &swept.removed {
        eprintln!(
            "quorum serve: retention sweep removed {}",
            removed.display()
        );
    }
    let fetch = FetchSource::new(
        &hardened,
        &repo,
        remote_url,
        workspace.transport_config,
        &workspace.limits.git_fsck_ignore,
    )?;
    let import_limits = quorum_core::private_repo::ImportLimits {
        max_objects: workspace.limits.max_objects,
        max_inflated_bytes: workspace.limits.max_inflated_bytes,
        ..quorum_core::private_repo::ImportLimits::new(workspace.limits.max_bundle_bytes)
    };
    Ok(serve::reviewer::CloneReadOnly {
        repo,
        fetch,
        state_dir: state_dir.to_path_buf(),
        max_export_bytes: workspace.limits.max_export_bytes,
        export_timeout: serve::reviewer::clone_export_timeout(),
        export_fold_case: serve::reviewer::clone_export_fold_case(),
        import_limits,
    })
}

/// Refuse (exit 2) a `worktree_base` with a `.git` entry (directory or file,
/// as a linked worktree has) in itself or in any ancestor directory. Git
/// searches parent directories for a repository when the current one has
/// none; an enclosed `worktree_base` would let an agent's `git` commands, or
/// the CLI's own repo-discovery fallbacks, reach that enclosing repository
/// instead of staying confined to the workspace (sandboxed-workspace spec,
/// "No discovery outside the workspace"). This is a filesystem walk only; it
/// runs no git.
fn refuse_enclosing_repository(worktree_base: &std::path::Path) -> Result<()> {
    let mut current = match worktree_base.canonicalize() {
        Ok(canonical) => canonical,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            std::path::absolute(worktree_base).map_err(|error| {
                QuorumError::Io(format!(
                    "resolve absolute path for {}: {error}",
                    worktree_base.display()
                ))
            })?
        }
        Err(error) => {
            return Err(QuorumError::Io(format!(
                "canonicalize {}: {error}",
                worktree_base.display()
            )))
        }
    };
    loop {
        let git_entry = current.join(".git");
        match std::fs::symlink_metadata(&git_entry) {
            Ok(_) => {
                return Err(QuorumError::Usage(format!(
                    "worktree_base {} is inside a git repository ({} exists); clone mode \
                     requires worktree_base outside any repository",
                    worktree_base.display(),
                    git_entry.display()
                )))
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => {
                return Err(QuorumError::Io(format!(
                    "inspect {}: {error}",
                    git_entry.display()
                )))
            }
        }
        current = match current.parent() {
            Some(parent) => parent.to_path_buf(),
            None => return Ok(()),
        };
    }
}

/// Staging directory for clone-mode workspaces, inside `worktree_base` so the
/// no-replace handover rename stays on one filesystem.
const CLONE_STAGING_DIR_NAME: &str = ".staging";

/// A GitHub credential source shared across daemon `gh` consumers.
type SharedGithubCredentials = std::sync::Arc<dyn github_credentials::GithubCredentialSource>;

/// The serve daemon's `(merge, publication)` GitHub credential sources.
///
/// With `github_credential_command` configured, one shared
/// [`github_credentials_command::CommandCredentialSource`] serves both, so
/// publication and merge are one identity (`GhMergeExecutor` detects that per
/// PR via `viewerDidAuthor` and posts a `COMMENT` verdict instead of a formal
/// review). No local default source is built: there is no fallback to
/// `gh auth token`, a token file, or ambient `gh` auth. The validator already
/// refused combining the command with `merge_token_file`.
///
/// Without a command, the wiring is unchanged: merge uses the local default
/// source with the optional merge token file, and PR authoring stays on the
/// token `gh` itself would use, never the merge token.
fn serve_github_credentials(
    command: Option<serve_config::GithubCredentialCommandConfig>,
    merge_token_file: Option<&str>,
) -> (SharedGithubCredentials, SharedGithubCredentials) {
    match command {
        Some(command) => {
            let source: SharedGithubCredentials =
                std::sync::Arc::new(github_credentials_command::CommandCredentialSource::new(
                    command.argv,
                    command.timeout,
                ));
            (std::sync::Arc::clone(&source), source)
        }
        None => (
            std::sync::Arc::new(github_credentials::LocalDefaultCredentialSource::new(
                merge_token_file.map(std::path::PathBuf::from),
            )),
            std::sync::Arc::new(github_credentials::LocalDefaultCredentialSource::new(None)),
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::{
        assemble_status_snapshot, parse_ttl, resolve_repo_override, resolve_web_log_dir,
        tail_output_for_line, validate_external_poll_interval,
    };

    /// With a command configured, one shared command source serves merge and
    /// publication (one-identity mode) and every token request runs the
    /// issuer with exactly the configured argv plus `pr`.
    #[cfg(unix)]
    #[test]
    fn serve_github_credentials_shares_one_command_source() {
        use crate::github_credentials::GithubOperation;
        let dir = tempfile::tempdir().unwrap();
        let log = dir.path().join("calls");
        let issuer = dir.path().join("issuer");
        crate::test_exec::write_executable(
            &issuer,
            format!(
                "#!/bin/sh\nprintf '%s\\n' \"$*\" >> '{}'\necho issued-secret\n",
                log.display()
            ),
        );
        let (merge, publication) = super::serve_github_credentials(
            Some(crate::serve_config::GithubCredentialCommandConfig {
                // Through `sh` so a concurrent fork holding the fresh
                // script's write fd cannot cause ETXTBSY.
                argv: vec![
                    "/bin/sh".into(),
                    issuer.to_str().unwrap().to_string(),
                    "--flag".into(),
                ],
                timeout: std::time::Duration::from_secs(5),
            }),
            None,
        );
        assert!(std::sync::Arc::ptr_eq(&merge, &publication));
        for source in [&merge, &publication] {
            let token = source.token(GithubOperation::Api).unwrap();
            assert_eq!(token.expose_secret(), "issued-secret");
        }
        assert_eq!(
            std::fs::read_to_string(&log).unwrap(),
            "--flag pr\n--flag pr\n"
        );
    }

    /// Without a command, merge and publication stay two distinct local
    /// default sources: the merge token file never authors PRs.
    #[test]
    fn serve_github_credentials_without_command_keeps_local_default() {
        let (merge, publication) = super::serve_github_credentials(None, Some("/no/such/token"));
        assert!(!std::sync::Arc::ptr_eq(&merge, &publication));
        // The merge source reads the configured token file (and fails on a
        // missing one) without consulting gh.
        assert!(matches!(
            merge.token(crate::github_credentials::GithubOperation::Api),
            Err(crate::github_credentials::GithubCredentialError::TokenFileUnreadable { .. })
        ));
    }

    #[test]
    fn task_get_view_serializes_terminal_leaf() {
        let dir = tempfile::tempdir().unwrap();
        let mut conn = quorum_core::db::open(&dir.path().join("task-get.db")).unwrap();
        let id = quorum_core::tasks::create(
            &mut conn,
            "owner",
            "terminal child",
            None,
            0,
            None,
            None,
            None,
            None,
            1,
        )
        .unwrap();
        conn.execute("UPDATE tasks SET terminal_leaf=1 WHERE id=?1", [id])
            .unwrap();
        drop(conn);
        let view = crate::coordinator::task_get(&dir.path().join("task-get.db"), id)
            .unwrap()
            .unwrap();

        let json = serde_json::to_value(view).unwrap();
        assert_eq!(json["terminal_leaf"], true);
    }

    #[test]
    fn web_log_dir_prefers_explicit_then_configured_then_home_default() {
        use std::path::PathBuf;

        let home = PathBuf::from("/quorum-home");
        assert_eq!(
            resolve_web_log_dir(
                Some(PathBuf::from("/explicit")),
                Some("/configured".into()),
                home.clone(),
            ),
            PathBuf::from("/explicit")
        );
        assert_eq!(
            resolve_web_log_dir(None, Some("/configured".into()), home.clone()),
            PathBuf::from("/configured")
        );
        assert_eq!(
            resolve_web_log_dir(None, None, home),
            PathBuf::from("/quorum-home/logs")
        );
    }

    #[test]
    fn status_read_scope_drops_before_resource_sampling() {
        use std::cell::RefCell;
        use std::rc::Rc;

        struct ReadScope(Rc<RefCell<Vec<&'static str>>>);
        impl Drop for ReadScope {
            fn drop(&mut self) {
                self.0.borrow_mut().push("read scope dropped");
            }
        }

        let events = Rc::new(RefCell::new(Vec::new()));
        let read_events = Rc::clone(&events);
        let sample_events = Rc::clone(&events);
        let snapshot = assemble_status_snapshot(
            move || {
                let _scope = ReadScope(Rc::clone(&read_events));
                read_events.borrow_mut().push("read");
                Ok(quorum_core::stats::Stats::default())
            },
            move || {
                sample_events.borrow_mut().push("sample");
                quorum_core::stats::HostResourcesView {
                    sampled_at: 1,
                    complete: true,
                    severity: quorum_core::stats::ResourceSeverity::Normal,
                    memory: None,
                    disks: Vec::new(),
                    errors: Vec::new(),
                }
            },
        )
        .unwrap();

        assert!(snapshot.resources.is_some());
        assert_eq!(*events.borrow(), ["read", "read scope dropped", "sample"]);
    }

    #[test]
    fn planner_tail_accepts_only_sanitized_records_in_rendered_and_raw_modes() {
        let secret = "sk-tail-secret-must-not-appear";
        let record = r#"{"event":"command_summary","command":"shell","outcome":"succeeded","details":{"summary":"structural","shape":"string","captured_bytes":30}}"#;
        let rendered = tail_output_for_line("decomposition-planner-17", false, record).unwrap();
        assert!(rendered.contains("Command shell succeeded"));
        assert!(!rendered.contains(secret));

        assert_eq!(
            tail_output_for_line("decomposition-planner-17", true, record).as_deref(),
            Some(record),
            "raw planner tail preserves the bounded sanitized record"
        );
        assert!(tail_output_for_line(
            "decomposition-planner-17",
            false,
            &format!(r#"{{"event":"command_summary","credential":"{secret}"}}"#),
        )
        .is_none());
        assert!(tail_output_for_line("decomposition-planner-17", true, secret).is_none());
    }

    #[test]
    fn tail_renders_grok_tool_output_deltas() {
        let delta = r#"{"type":"tool_call_update","toolCallId":"call-7","status":"in_progress","quorum_output_delta":true,"content":[{"type":"content","content":{"type":"text","text":"new output"}}]}"#;
        assert_eq!(
            tail_output_for_line("GrokAgent", false, delta).as_deref(),
            Some("> Grok tool call-7: new output\n")
        );
        assert_eq!(
            tail_output_for_line("GrokAgent", true, delta).as_deref(),
            Some(delta)
        );
    }

    #[test]
    fn parse_ttl_units() {
        assert_eq!(parse_ttl("30s").unwrap(), 30);
        assert_eq!(parse_ttl("45m").unwrap(), 45 * 60);
        assert_eq!(parse_ttl("1h").unwrap(), 3600);
        assert_eq!(parse_ttl("2d").unwrap(), 2 * 86400);
        assert_eq!(parse_ttl("90").unwrap(), 90);
    }

    #[test]
    fn parse_ttl_rejects_bad() {
        assert!(parse_ttl("abc").is_err());
        assert!(parse_ttl("0").is_err());
        assert!(parse_ttl("-5").is_err());
    }

    #[test]
    fn parse_ttl_rejects_overflow() {
        // Unit multiply must not wrap (release) or panic (debug): `200000000000000d`
        // overflows i64 when multiplied by 86_400.
        assert!(parse_ttl("200000000000000d").is_err());
        // A bare value larger than the ceiling but still in i64 range is rejected too,
        // so no downstream `now + ttl` can overflow and break the claim invariant.
        assert!(parse_ttl(&i64::MAX.to_string()).is_err());
        assert!(parse_ttl(&(super::MAX_TTL_SECS + 1).to_string()).is_err());
    }

    #[test]
    fn parse_ttl_accepts_ceiling() {
        // The ceiling itself is valid (boundary), and so is a generous real-world TTL.
        assert_eq!(
            parse_ttl(&super::MAX_TTL_SECS.to_string()).unwrap(),
            super::MAX_TTL_SECS
        );
        assert_eq!(parse_ttl("30d").unwrap(), 30 * 86_400);
    }

    #[test]
    fn external_poll_intervals_require_30_second_floor() {
        for name in ["merge_checks_poll_secs", "sha_poll_interval_secs"] {
            let error = validate_external_poll_interval(name, 10).unwrap_err();
            assert_eq!(error.exit_code(), 2);
            assert_eq!(
                error.to_string(),
                format!("usage: {name} must be at least 30 seconds")
            );

            assert!(validate_external_poll_interval(name, 30).is_ok());
        }
        assert!(validate_external_poll_interval("sha_poll_interval_secs", 600).is_ok());
    }

    #[test]
    fn resolve_repo_override_accepts_valid_slug() {
        assert_eq!(
            resolve_repo_override(Some("ag2trust/quorum")).unwrap(),
            "ag2trust/quorum"
        );
    }

    #[test]
    fn resolve_repo_override_rejects_malformed() {
        for bad in &["noslash", "too/many/slashes", "/leading", "trailing/", ""] {
            assert!(
                resolve_repo_override(Some(bad)).is_err(),
                "should reject {bad:?}"
            );
        }
    }
}

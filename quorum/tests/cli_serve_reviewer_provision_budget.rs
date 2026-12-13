//! Reviewer provisioning budget regressions.
//!
//! Every real failure that happens after a reviewer identity and worktree exist
//! must burn the durable `reviewer_provision_attempts` budget and park at the
//! cap. A fetched branch advancing past stale PR metadata is synchronization,
//! not failure, and a generated child whose graph plan is stale is held without
//! allocating a reviewer. Split from `cli_serve_review_only_orphan.rs` only to
//! keep each test binary inside the preflight per-binary time budget.
//!
//! Asserts DB state (attempts rows, task status/refs), not just console lines.

mod common;

use std::env;
use std::io::{BufRead, BufReader, Write};
#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;
use std::process::{Command, Stdio};
use std::sync::mpsc;
use std::time::Duration;

fn cargo_bin(name: &str) -> std::path::PathBuf {
    assert_cmd::cargo::cargo_bin(name)
}

fn write_named_pool(dir: &std::path::Path, names: &[String]) -> std::path::PathBuf {
    let path = dir.join("names.txt");
    let mut f = std::fs::File::create(&path).unwrap();
    for name in names {
        writeln!(f, "{name}").unwrap();
    }
    path
}

fn init_git_repo(dir: &std::path::Path) {
    let d = dir.to_string_lossy();
    Command::new("git")
        .args(["-C", &d, "init", "-b", "main"])
        .status()
        .unwrap();
    Command::new("git")
        .args(["-C", &d, "config", "user.email", "test@test.com"])
        .status()
        .unwrap();
    Command::new("git")
        .args(["-C", &d, "config", "user.name", "Test"])
        .status()
        .unwrap();
    Command::new("git")
        .args(["-C", &d, "commit", "--allow-empty", "-m", "init"])
        .status()
        .unwrap();
    Command::new("git")
        .args(["-C", &d, "remote", "add", "origin", &*d])
        .status()
        .unwrap();
    Command::new("git")
        .args(["-C", &d, "fetch", "origin"])
        .status()
        .unwrap();
}

struct ServeHandle {
    child: std::process::Child,
    rx: mpsc::Receiver<String>,
    lines: Vec<String>,
    _sentinel: Option<tempfile::TempDir>,
    _gh_shim: Option<tempfile::TempDir>,
}

impl Drop for ServeHandle {
    fn drop(&mut self) {
        if self.child.try_wait().ok().flatten().is_none() {
            let pid = self.child.id() as libc::pid_t;
            unsafe {
                libc::kill(pid, libc::SIGKILL);
            }
            let _ = self.child.wait();
        }
    }
}

impl ServeHandle {
    fn start(
        home: &std::path::Path,
        repo: &std::path::Path,
        wt_base: &std::path::Path,
        names: &std::path::Path,
        merge_cmd: &str,
        extra_args: &[&str],
    ) -> Self {
        let fake_agent = cargo_bin("fake-agent");
        Self::start_with_agent_bin(
            home,
            repo,
            wt_base,
            names,
            merge_cmd,
            extra_args,
            &fake_agent,
        )
    }

    fn start_with_agent_bin(
        home: &std::path::Path,
        repo: &std::path::Path,
        wt_base: &std::path::Path,
        names: &std::path::Path,
        merge_cmd: &str,
        extra_args: &[&str],
        agent_bin: &std::path::Path,
    ) -> Self {
        Self::start_with_agent_bin_env(
            home,
            repo,
            wt_base,
            names,
            merge_cmd,
            extra_args,
            agent_bin,
            &[],
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn start_with_agent_bin_env(
        home: &std::path::Path,
        repo: &std::path::Path,
        wt_base: &std::path::Path,
        names: &std::path::Path,
        merge_cmd: &str,
        extra_args: &[&str],
        agent_bin: &std::path::Path,
        extra_env: &[(&str, &str)],
    ) -> Self {
        let sentinel = tempfile::tempdir().unwrap();
        let sentinel_path = sentinel.path().to_string_lossy().to_string();
        let gh_shim = tempfile::tempdir().unwrap();
        let gh_path = gh_shim.path().join("gh");
        std::fs::write(
            &gh_path,
            r#"#!/bin/sh
set -eu
cmd="${1:-} ${2:-}"
if [ "$cmd" = "auth token" ]; then printf 'shim-token\n'; exit 0; fi
if [ "$cmd" = "pr list" ]; then
  printf '[]\n'
elif [ "$cmd" = "pr view" ]; then
  # GhCommand argv: `pr view --repo owner/name <pr> ...`; the fake plays
  # GitHub, so its own git reads ignore the child's nonexistent GIT_DIR.
  pr=""; for a in "$@"; do case "$a" in ''|*[!0-9]*) ;; *) pr="$a"; break ;; esac; done
  unset GIT_DIR GIT_CEILING_DIRECTORIES
  branch="daemon/origworker-t1"
  sha="${QUORUM_TEST_GH_SHA:-}"
  if [ -z "$sha" ]; then
    sha="$(git -C "$QUORUM_TEST_REPO" ls-remote origin "refs/heads/$branch" | awk '{print $1}')"
    if [ -z "$sha" ]; then sha="$(git -C "$QUORUM_TEST_REPO" rev-parse "refs/heads/$branch")"; fi
  fi
  printf '{"headRefName":"%s","headRefOid":"%s","isCrossRepository":false,"baseRefName":"main","state":"OPEN"}\n' "$branch" "$sha"
elif [ "${1:-} ${2:-}" = "api --paginate" ]; then
  # The daemon's pending-review probe: the publisher holds no draft.
  case "${3:-}" in
    repos/*/pulls/*/reviews\?per_page=100) ;;
    *) printf 'unsupported gh invocation: %s\n' "$*" >&2; exit 1 ;;
  esac
else
  printf 'unsupported gh invocation: %s\n' "$*" >&2
  exit 1
fi
"#,
        )
        .unwrap();
        std::fs::set_permissions(&gh_path, std::fs::Permissions::from_mode(0o755)).unwrap();
        let path = format!(
            "{}:{}",
            gh_shim.path().display(),
            env::var("PATH").unwrap_or_default()
        );
        let mut args = vec![
            "serve",
            "--repo",
            "test/repo",
            "--cap",
            "1",
            "--repo-dir",
            &repo.to_string_lossy(),
            "--worktree-base",
            &wt_base.to_string_lossy(),
            "--names-file",
            &names.to_string_lossy(),
            "--agent-bin",
            &agent_bin.to_string_lossy(),
            "--merge-cmd",
            merge_cmd,
            "--exit-when-gone",
            &sentinel_path,
        ]
        .into_iter()
        .map(|s| s.to_string())
        .collect::<Vec<_>>();
        for a in extra_args {
            args.push(a.to_string());
        }

        let mut child = common::test_daemon_command(cargo_bin("quorum"))
            .env("QUORUM_HOME", home)
            .env("QUORUM_REPO", "test/repo")
            .env("PATH", path)
            .env("QUORUM_TEST_REPO", repo)
            .envs(extra_env.iter().copied())
            .args(&args)
            .stderr(Stdio::piped())
            .stdout(Stdio::null())
            .spawn()
            .unwrap();

        let stderr = child.stderr.take().unwrap();
        let (tx, rx) = mpsc::channel::<String>();
        std::thread::spawn(move || {
            let reader = BufReader::new(stderr);
            for line in reader.lines().map_while(Result::ok) {
                if tx.send(line).is_err() {
                    break;
                }
            }
        });

        ServeHandle {
            child,
            rx,
            lines: Vec::new(),
            _sentinel: Some(sentinel),
            _gh_shim: Some(gh_shim),
        }
    }

    fn wait_for(&mut self, needle: &str, timeout_secs: u64) -> bool {
        let deadline = std::time::Instant::now() + Duration::from_secs(timeout_secs);
        while std::time::Instant::now() < deadline {
            let remaining = deadline - std::time::Instant::now();
            match self.rx.recv_timeout(remaining) {
                Ok(line) => {
                    let found = line.contains(needle);
                    self.lines.push(line);
                    if found {
                        return true;
                    }
                }
                Err(mpsc::RecvTimeoutError::Timeout) => return false,
                Err(mpsc::RecvTimeoutError::Disconnected) => return false,
            }
        }
        false
    }

    fn drain_pending_lines(&mut self) {
        while let Ok(line) = self.rx.try_recv() {
            self.lines.push(line);
        }
    }

    fn extract_agent_name(&self, prefix: &str) -> Option<String> {
        self.lines.iter().find_map(|line| {
            let rest = line.split(prefix).nth(1)?;
            Some(rest.split_whitespace().next().unwrap_or("").to_string())
        })
    }
}

fn db_path(home: &std::path::Path) -> std::path::PathBuf {
    home.join("repos").join("test__repo").join("quorum.db")
}

fn get_task(home: &std::path::Path, task_id: i64) -> quorum_core::tasks::Task {
    let conn = quorum_core::db::open(&db_path(home)).unwrap();
    quorum_core::tasks::get(&conn, task_id).unwrap().unwrap()
}

fn seed_in_review_task(home: &std::path::Path, author: &str, pr: i64) -> i64 {
    let mut conn = quorum_core::db::open(&db_path(home)).unwrap();
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64;
    let id = quorum_core::tasks::create(
        &mut conn,
        "test",
        "PR #3806 orphan regression task",
        Some("Regression for the review-only orphan incident"),
        0,
        None,
        None,
        None,
        None,
        now,
    )
    .unwrap();
    quorum_core::classify::store_classifications(
        &mut conn,
        &[quorum_core::classify::TaskClassification {
            task_id: id,
            cx_est: 3,
            size: "M".into(),
            size_reason: "bounded test classification rationale".into(),
            ready: true,
            not_ready_reason: None,
            duplicate_of: vec![],
            risk_flags: vec![],
        }],
        "test:v2",
        now,
    )
    .unwrap();
    quorum_core::tasks::claim(&mut conn, author, Some(id), &[], 3600, now).unwrap();
    quorum_core::tasks::apply_event(
        &mut conn,
        author,
        id,
        &quorum_core::lifecycle::Event::SignaledDone { pr: pr.to_string() },
        now + 1,
    )
    .unwrap();
    let task = quorum_core::tasks::get(&conn, id).unwrap().unwrap();
    assert_eq!(task.status, "in-review");
    id
}

fn create_author_branch(repo_dir: &std::path::Path, author: &str, task_id: i64) {
    let branch = format!("daemon/{}-t{}", author.to_lowercase(), task_id);
    let d = repo_dir.to_string_lossy();
    Command::new("git")
        .args(["-C", &d, "branch", &branch])
        .status()
        .unwrap();
}

fn record_closed_run(home: &std::path::Path, task_id: i64, agent: &str, role: &str) {
    let conn = quorum_core::db::open(&db_path(home)).unwrap();
    let run_id = quorum_core::agent_runs::insert(
        &conn,
        task_id,
        agent,
        role,
        "claude-opus-4-6",
        "high",
        "claude",
        100,
    )
    .unwrap();
    quorum_core::agent_runs::close(&conn, run_id, 101, "test teardown").unwrap();
}

fn task_retry(home: &std::path::Path, task_id: i64, by: &str) -> std::process::Output {
    Command::new(cargo_bin("quorum"))
        .env("QUORUM_HOME", home)
        .env("QUORUM_REPO", "test/repo")
        .args(["task-retry", "--task-id", &task_id.to_string(), "--by", by])
        .output()
        .unwrap()
}

fn provision_attempts_total(home: &std::path::Path, task_id: i64) -> i64 {
    quorum_core::db::open(&db_path(home))
        .unwrap()
        .query_row(
            "SELECT COALESCE(SUM(attempts), 0) FROM reviewer_provision_attempts WHERE task_id=?1",
            rusqlite::params![task_id],
            |row| row.get(0),
        )
        .unwrap()
}

/// Submit a reviewer verdict through the live daemon endpoint, the same path a
/// managed reviewer uses.
fn submit_approval(home: &std::path::Path, agent: &str, pr: i64) {
    let db = db_path(home);
    let run_id =
        quorum_core::capabilities::active_for_agent(&quorum_core::db::open(&db).unwrap(), agent)
            .unwrap()
            .expect("live reviewer capability")
            .run_id;
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    std::hash::Hash::hash(&db, &mut hasher);
    let endpoint = std::env::temp_dir()
        .join(format!(
            "quorum-agent-{:016x}",
            std::hash::Hasher::finish(&hasher)
        ))
        .join("endpoint.sock");
    let out = Command::new(cargo_bin("quorum"))
        .env("QUORUM_HOME", home)
        .env("QUORUM_REPO", "test/repo")
        .env("QUORUM_AGENT_ENDPOINT", endpoint)
        .env("QUORUM_RUN_ID", run_id)
        .args([
            "done",
            "--agent",
            agent,
            "--pr",
            &pr.to_string(),
            "--verdict",
            "approved",
            "--blocking",
            "0",
        ])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "verdict failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
}

/// A generated child whose graph is no longer the current active plan can never
/// be issued reviewer authority. It is HELD in-review: no reviewer identity, no
/// worktree, no strike, and no park — the daemon waits for an operator to
/// unblock or cancel the graph. Every provisioning path applies the same hold,
/// so a restart (which turns a tracked worker into an orphan) cannot escalate a
/// held child into a parked one.
#[test]
fn stale_graph_child_is_held_not_provisioned_or_parked() {
    let home = tempfile::tempdir().unwrap();
    let repo_dir = tempfile::tempdir().unwrap();
    let wt_base = tempfile::tempdir().unwrap();
    init_git_repo(repo_dir.path());

    Command::new(cargo_bin("quorum"))
        .env("QUORUM_HOME", home.path())
        .env("QUORUM_REPO", "test/repo")
        .arg("init")
        .status()
        .unwrap();

    let author = "Worker";
    let task_id = seed_in_review_task(home.path(), author, 42);
    create_author_branch(repo_dir.path(), author, task_id);
    record_closed_run(home.path(), task_id, author, "worker");
    let names = write_named_pool(home.path(), &["Reviewer".into()]);
    {
        let conn = quorum_core::db::open(&db_path(home.path())).unwrap();
        conn.execute(
            "INSERT INTO tasks(id,title,body,status,created_by,created_at,updated_at)
             VALUES (9001,'graph source','source outcome','decomposed','owner',1,1)",
            [],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO task_decompositions(id,source_task_id,state,active,freeze_active,
                 planned_source_revision,plan_revision,accepted_plan_revision,created_at,updated_at)
             VALUES (9,9001,'completed',0,0,1,2,2,1,1)",
            [],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO task_graph_members(graph_id,task_id,local_key,plan_revision,active)
             VALUES (9,?1,'parser',2,1)",
            rusqlite::params![task_id],
        )
        .unwrap();
    }

    let mut handle = ServeHandle::start(
        home.path(),
        repo_dir.path(),
        wt_base.path(),
        &names,
        "true",
        &[],
    );
    assert!(
        handle.wait_for("holding in-review, not provisioning a reviewer", 60),
        "stale graph child was not held: {:?}",
        handle.lines
    );
    // Several more ticks: the hold must be stable, not a slow path to a park.
    std::thread::sleep(Duration::from_secs(5));
    handle.drain_pending_lines();

    assert!(
        !handle
            .lines
            .iter()
            .any(|line| line.contains("spawning reviewer")),
        "held child must not allocate a reviewer identity or worktree: {:?}",
        handle.lines
    );
    assert!(
        !handle
            .lines
            .iter()
            .any(|line| line.contains("provision strike")),
        "held child must not burn the provision budget: {:?}",
        handle.lines
    );
    // The rate limiter keeps a permanently held child from logging every tick.
    let hold_logs = handle
        .lines
        .iter()
        .filter(|line| line.contains("holding in-review, not provisioning a reviewer"))
        .count();
    assert_eq!(
        hold_logs, 1,
        "hold notice must be rate limited: {:?}",
        handle.lines
    );

    let conn = quorum_core::db::open(&db_path(home.path())).unwrap();
    let attempts: i64 = conn
        .query_row(
            "SELECT COALESCE(SUM(attempts), 0) FROM reviewer_provision_attempts WHERE task_id=?1",
            rusqlite::params![task_id],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(
        attempts, 0,
        "a held child must not record provision strikes"
    );
    let held = get_task(home.path(), task_id);
    assert_eq!(held.status, "in-review", "held child must stay in-review");
    assert_eq!(held.reviewer, None);
    drop(handle);
}

/// The strike path itself must stay covered for a task that IS reviewable: an
/// authority failure that the pre-flight hold cannot predict (here, capability
/// issuance failing inside the same transaction) still burns the durable budget
/// and parks at the cap.
#[test]
fn authority_failure_for_reviewable_task_stops_after_provision_budget() {
    let home = tempfile::tempdir().unwrap();
    let repo_dir = tempfile::tempdir().unwrap();
    let wt_base = tempfile::tempdir().unwrap();
    init_git_repo(repo_dir.path());

    Command::new(cargo_bin("quorum"))
        .env("QUORUM_HOME", home.path())
        .env("QUORUM_REPO", "test/repo")
        .arg("init")
        .status()
        .unwrap();

    let author = "Worker";
    let task_id = seed_in_review_task(home.path(), author, 42);
    create_author_branch(repo_dir.path(), author, task_id);
    record_closed_run(home.path(), task_id, author, "worker");
    let names = write_named_pool(home.path(), &["Reviewer".into()]);
    {
        // Not a graph member, so the hold does not apply — authority issuance
        // itself fails, after the worktree already exists.
        let conn = quorum_core::db::open(&db_path(home.path())).unwrap();
        conn.execute_batch(
            "CREATE TRIGGER fail_reviewer_capability
             BEFORE INSERT ON run_capabilities
             WHEN NEW.role = 'reviewer'
             BEGIN
               SELECT RAISE(ABORT, 'capability issuance unavailable');
             END;",
        )
        .unwrap();
    }

    let mut handle = ServeHandle::start(
        home.path(),
        repo_dir.path(),
        wt_base.path(),
        &names,
        "true",
        &[],
    );
    assert!(
        handle.wait_for("orphan in-review task #1 PR #42: provision exhausted", 90),
        "authority failure did not exhaust and park: {:?}",
        handle.lines
    );
    std::thread::sleep(Duration::from_millis(500));
    handle.drain_pending_lines();

    let authority_failures = handle
        .lines
        .iter()
        .filter(|line| line.contains("reviewer authority validation failed"))
        .count();
    assert_eq!(
        authority_failures, 3,
        "daemon must stop re-provisioning at the durable strike cap: {:?}",
        handle.lines
    );
    let conn = quorum_core::db::open(&db_path(home.path())).unwrap();
    let attempts: i64 = conn
        .query_row(
            "SELECT COALESCE(SUM(attempts), 0) FROM reviewer_provision_attempts WHERE task_id=?1",
            rusqlite::params![task_id],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(
        attempts, 3,
        "authority failure must record provision strikes"
    );
    let parked = get_task(home.path(), task_id);
    assert_eq!(parked.status, "failed", "task was not parked");
    assert!(
        parked
            .refs
            .as_deref()
            .unwrap_or_default()
            .contains("reviewer provision exhausted"),
        "park reason missing from refs: {:?}",
        parked.refs
    );
    assert_eq!(parked.reviewer, None);
    drop(handle);
}

/// A `ReviewerAttached` transition that keeps being rejected fails after the
/// reviewer process is already running. It must burn the budget too — and the
/// durable strikes are only cleared once the transition actually succeeds, so a
/// persistent rejection cannot wipe its own accounting on every attempt.
#[test]
fn persistent_attachment_rejection_stops_after_provision_budget() {
    let home = tempfile::tempdir().unwrap();
    let repo_dir = tempfile::tempdir().unwrap();
    let wt_base = tempfile::tempdir().unwrap();
    init_git_repo(repo_dir.path());

    Command::new(cargo_bin("quorum"))
        .env("QUORUM_HOME", home.path())
        .env("QUORUM_REPO", "test/repo")
        .arg("init")
        .status()
        .unwrap();

    let author = "Worker";
    let task_id = seed_in_review_task(home.path(), author, 42);
    create_author_branch(repo_dir.path(), author, task_id);
    record_closed_run(home.path(), task_id, author, "worker");
    let names = write_named_pool(home.path(), &["Reviewer".into()]);
    {
        let conn = quorum_core::db::open(&db_path(home.path())).unwrap();
        conn.execute_batch(
            "CREATE TRIGGER fail_reviewer_attach
             BEFORE UPDATE ON tasks
             WHEN NEW.reviewer IS NOT NULL
                  AND (OLD.reviewer IS NULL OR OLD.reviewer <> NEW.reviewer)
             BEGIN
               SELECT RAISE(ABORT, 'reviewer attachment unavailable');
             END;",
        )
        .unwrap();
    }

    let mut handle = ServeHandle::start(
        home.path(),
        repo_dir.path(),
        wt_base.path(),
        &names,
        "true",
        &[],
    );
    assert!(
        handle.wait_for("orphan in-review task #1 PR #42: provision exhausted", 90),
        "persistent attachment rejection did not exhaust and park: {:?}",
        handle.lines
    );
    std::thread::sleep(Duration::from_millis(500));
    handle.drain_pending_lines();

    let rejections = handle
        .lines
        .iter()
        .filter(|line| line.contains("ReviewerAttached was rejected after provisioning"))
        .count();
    assert_eq!(
        rejections, 3,
        "daemon must stop re-provisioning at the durable strike cap: {:?}",
        handle.lines
    );
    let conn = quorum_core::db::open(&db_path(home.path())).unwrap();
    let attempts: i64 = conn
        .query_row(
            "SELECT COALESCE(SUM(attempts), 0) FROM reviewer_provision_attempts WHERE task_id=?1",
            rusqlite::params![task_id],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(
        attempts, 3,
        "a rejected attachment must not clear its own strikes"
    );
    let parked = get_task(home.path(), task_id);
    assert_eq!(parked.status, "failed", "task was not parked");
    assert_eq!(parked.reviewer, None);
    drop(handle);
}

/// A provider CLI that cannot be spawned at all (missing binary, bad path,
/// authentication failure) fails after the worktree, branch, journal row, and
/// capability have all been created. It is the most expensive provisioning
/// failure there is, and callers treat `Failed` as "retry next tick", so it
/// must burn the durable budget and park like every other post-worktree failure.
#[test]
fn persistent_reviewer_spawn_failure_stops_after_provision_budget() {
    let home = tempfile::tempdir().unwrap();
    let repo_dir = tempfile::tempdir().unwrap();
    let wt_base = tempfile::tempdir().unwrap();
    init_git_repo(repo_dir.path());

    Command::new(cargo_bin("quorum"))
        .env("QUORUM_HOME", home.path())
        .env("QUORUM_REPO", "test/repo")
        .arg("init")
        .status()
        .unwrap();

    let author = "Worker";
    let task_id = seed_in_review_task(home.path(), author, 42);
    create_author_branch(repo_dir.path(), author, task_id);
    record_closed_run(home.path(), task_id, author, "worker");
    let names = write_named_pool(home.path(), &["Reviewer".into()]);

    // A path that cannot be executed makes `RunnerProc::launch` fail before any
    // provider protocol exists — `fake_agent` cannot reproduce this.
    let missing_dir = tempfile::tempdir().unwrap();
    let missing_agent = missing_dir.path().join("no-such-provider-cli");

    let mut handle = ServeHandle::start_with_agent_bin(
        home.path(),
        repo_dir.path(),
        wt_base.path(),
        &names,
        "true",
        &[],
        &missing_agent,
    );
    assert!(
        handle.wait_for("orphan in-review task #1 PR #42: provision exhausted", 90),
        "persistent spawn failure did not exhaust and park: {:?}",
        handle.lines
    );
    std::thread::sleep(Duration::from_millis(500));
    handle.drain_pending_lines();

    let spawn_failures = handle
        .lines
        .iter()
        .filter(|line| line.contains("failed to spawn reviewer"))
        .count();
    assert_eq!(
        spawn_failures, 3,
        "daemon must stop re-provisioning at the durable strike cap: {:?}",
        handle.lines
    );
    let conn = quorum_core::db::open(&db_path(home.path())).unwrap();
    let attempts: i64 = conn
        .query_row(
            "SELECT COALESCE(SUM(attempts), 0) FROM reviewer_provision_attempts WHERE task_id=?1",
            rusqlite::params![task_id],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(attempts, 3, "spawn failure must record provision strikes");
    let parked = get_task(home.path(), task_id);
    assert_eq!(parked.status, "failed", "task was not parked");
    assert_eq!(parked.reviewer, None);
    drop(handle);
}

/// PR #135 incident: GitHub's PR metadata briefly repeated the previous head
/// while a fresh fetch already observed the new branch tip. That disagreement
/// invalidates the gate; it is not three independent reviewer provision
/// failures and must never consume the per-head strike budget.
#[test]
fn fetched_newer_head_invalidates_stale_gate_without_provision_strike() {
    let home = tempfile::tempdir().unwrap();
    let repo_dir = tempfile::tempdir().unwrap();
    let wt_base = tempfile::tempdir().unwrap();
    init_git_repo(repo_dir.path());

    Command::new(cargo_bin("quorum"))
        .env("QUORUM_HOME", home.path())
        .env("QUORUM_REPO", "test/repo")
        .arg("init")
        .status()
        .unwrap();

    let author = "OrigWorker";
    let task_id = seed_in_review_task(home.path(), author, 42);
    create_author_branch(repo_dir.path(), author, task_id);
    record_closed_run(home.path(), task_id, author, "worker");
    let names = write_named_pool(home.path(), &["Reviewer".into()]);
    let repo = repo_dir.path().to_string_lossy();
    let stale_head = String::from_utf8(
        Command::new("git")
            .args(["-C", &repo, "rev-parse", "daemon/origworker-t1"])
            .output()
            .unwrap()
            .stdout,
    )
    .unwrap()
    .trim()
    .to_string();
    Command::new("git")
        .args(["-C", &repo, "checkout", "daemon/origworker-t1"])
        .status()
        .unwrap();
    Command::new("git")
        .args(["-C", &repo, "commit", "--allow-empty", "-m", "new head"])
        .status()
        .unwrap();
    Command::new("git")
        .args(["-C", &repo, "checkout", "main"])
        .status()
        .unwrap();

    let mut handle = ServeHandle::start_with_agent_bin_env(
        home.path(),
        repo_dir.path(),
        wt_base.path(),
        &names,
        "true",
        &[],
        &cargo_bin("fake-agent"),
        &[("QUORUM_TEST_GH_SHA", stale_head.as_str())],
    );
    assert!(
        handle.wait_for("without charging a reviewer provision strike", 30),
        "stale API/fetched-head disagreement was not classified as synchronization: {:?}",
        handle.lines
    );

    let conn = quorum_core::db::open(&db_path(home.path())).unwrap();
    let attempts: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM reviewer_provision_attempts WHERE task_id=?1",
            [task_id],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(attempts, 0, "head movement must not consume a strike");
    let reviewer_runs: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM agent_runs WHERE task_id=?1 AND role='reviewer'",
            [task_id],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(
        reviewer_runs, 0,
        "no reviewer process may start on a stale gate"
    );
    assert!(
        quorum_core::pr_targets::get(&conn, task_id, 42)
            .unwrap()
            .is_none(),
        "the disproven durable PR target must be invalidated"
    );
    assert_eq!(get_task(home.path(), task_id).status, "in-review");
    drop(handle);
}

/// Task #231 / PR #778: a reviewer that spawns fine, completes a turn, and
/// exits cleanly without ever calling `quorum submit` used to record nothing in
/// `reviewer_provision_attempts`, so the daemon re-provisioned it every tick
/// until the 12-run lifetime cap parked the task. Each such exit must burn the
/// per-head strike and pause before the next provision, so the orphan loop
/// parks after three reviewers and never spawns a fourth.
#[test]
fn no_verdict_reviewer_exit_stops_after_provision_budget() {
    let home = tempfile::tempdir().unwrap();
    let repo_dir = tempfile::tempdir().unwrap();
    let wt_base = tempfile::tempdir().unwrap();
    init_git_repo(repo_dir.path());

    Command::new(cargo_bin("quorum"))
        .env("QUORUM_HOME", home.path())
        .env("QUORUM_REPO", "test/repo")
        .arg("init")
        .status()
        .unwrap();

    let author = "Worker";
    let task_id = seed_in_review_task(home.path(), author, 42);
    create_author_branch(repo_dir.path(), author, task_id);
    record_closed_run(home.path(), task_id, author, "worker");
    let names = write_named_pool(home.path(), &["Reviewer".into()]);

    // A well-formed Claude stream-json reviewer that reads its turn, reports a
    // completed result, and exits 0 without submitting a verdict — the exact
    // shape of the incident (`fake_agent` always submits or stays resident).
    let silent_reviewer = home.path().join("silent-reviewer.sh");
    std::fs::write(
        &silent_reviewer,
        r#"#!/bin/sh
IFS= read -r _line
printf '{"type":"assistant","message":{"content":"No new review is due until the PR head changes."}}\n'
printf '{"type":"result","result":"no new review due","usage":{"input_tokens":10,"output_tokens":5},"total_cost_usd":0.001,"is_error":false}\n'
exit 0
"#,
    )
    .unwrap();
    #[cfg(unix)]
    std::fs::set_permissions(&silent_reviewer, std::fs::Permissions::from_mode(0o755)).unwrap();

    let mut handle = ServeHandle::start_with_agent_bin_env(
        home.path(),
        repo_dir.path(),
        wt_base.path(),
        &names,
        "true",
        &[],
        &silent_reviewer,
        // Keep the pause real but short so three cycles fit the test budget.
        &[("QUORUM_TEST_REVIEWER_RESPAWN_BACKOFF_MS", "250")],
    );
    assert!(
        handle.wait_for("orphan in-review task #1 PR #42: provision exhausted", 90),
        "no-verdict exits did not exhaust and park: {:?}",
        handle.lines
    );
    std::thread::sleep(Duration::from_millis(500));
    handle.drain_pending_lines();

    let no_verdict_exits = handle
        .lines
        .iter()
        .filter(|line| line.contains("exited without a verdict for task #1 PR #42"))
        .count();
    assert_eq!(
        no_verdict_exits, 3,
        "each no-verdict exit must burn exactly one strike: {:?}",
        handle.lines
    );
    let conn = quorum_core::db::open(&db_path(home.path())).unwrap();
    let attempts: i64 = conn
        .query_row(
            "SELECT COALESCE(SUM(attempts), 0) FROM reviewer_provision_attempts WHERE task_id=?1",
            rusqlite::params![task_id],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(
        attempts, 3,
        "no-verdict exits must record provision strikes"
    );
    let reviewer_runs: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM agent_runs WHERE task_id=?1 AND role='reviewer'",
            rusqlite::params![task_id],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(
        reviewer_runs, 3,
        "the per-head budget must park before a fourth reviewer is spawned"
    );
    let parked = get_task(home.path(), task_id);
    assert_eq!(parked.status, "failed", "task was not parked");
    assert!(
        parked
            .refs
            .as_deref()
            .unwrap_or_default()
            .contains("reviewer provision exhausted for orphan PR #42"),
        "park reason missing from refs: {:?}",
        parked.refs
    );
    assert_eq!(parked.reviewer, None);
    drop(handle);
}

/// A reviewer whose provider is unavailable with no eligible alternate settles
/// as `provider_blocked`. Each such teardown must burn one durable per-head
/// strike and defer the next provision by the exponential respawn backoff, so
/// the task parks only after the strike budget is spent across that schedule
/// instead of re-provisioning the blocked provider every tick.
#[test]
fn provider_blocked_reviewer_strikes_backs_off_and_parks_after_budget() {
    let home = tempfile::tempdir().unwrap();
    let repo_dir = tempfile::tempdir().unwrap();
    let wt_base = tempfile::tempdir().unwrap();
    init_git_repo(repo_dir.path());

    Command::new(cargo_bin("quorum"))
        .env("QUORUM_HOME", home.path())
        .env("QUORUM_REPO", "test/repo")
        .arg("init")
        .status()
        .unwrap();

    let author = "Worker";
    let task_id = seed_in_review_task(home.path(), author, 42);
    create_author_branch(repo_dir.path(), author, task_id);
    record_closed_run(home.path(), task_id, author, "worker");
    let names = write_named_pool(home.path(), &["Reviewer".into()]);

    // A Claude stream-json reviewer that reports a provider outage status,
    // which classifies as ProviderUnavailable; the default single-profile pool
    // has no eligible alternate, so the fallback settles as provider_blocked.
    let blocked_reviewer = home.path().join("blocked-reviewer.sh");
    std::fs::write(
        &blocked_reviewer,
        "#!/bin/sh\nIFS= read -r _line\nprintf '{\"type\":\"result\",\"result\":\"overloaded\",\"is_error\":true,\"api_error_status\":529}\\n'\nexit 1\n",
    )
    .unwrap();
    #[cfg(unix)]
    std::fs::set_permissions(&blocked_reviewer, std::fs::Permissions::from_mode(0o755)).unwrap();

    let base = Duration::from_millis(1_000);
    let mut handle = ServeHandle::start_with_agent_bin_env(
        home.path(),
        repo_dir.path(),
        wt_base.path(),
        &names,
        "true",
        &[],
        &blocked_reviewer,
        // The per-profile cooldown (default 120s) also defers the blocked
        // profile; shrink it to its floor so the per-(task, PR) respawn
        // backoff under test is the delay that gates each respawn.
        &[
            ("QUORUM_TEST_REVIEWER_RESPAWN_BACKOFF_MS", "1000"),
            ("QUORUM_TEST_PROFILE_COOLDOWN_MS", "10"),
        ],
    );

    let strike_line = "ended provider_blocked for task #1 PR #42";
    let mut strike_seen_at = Vec::new();
    for strike in 1..=3 {
        assert!(
            handle.wait_for(strike_line, 90),
            "provider_blocked teardown {strike} recorded no strike: {:?}",
            handle.lines
        );
        strike_seen_at.push(std::time::Instant::now());
        let last = handle.lines.last().unwrap();
        assert!(
            last.contains("recorded a R1 provider-failure strike"),
            "strike {strike} was not durable: {last}"
        );
        let expected_delay = base * (1 << (strike - 1));
        assert!(
            last.contains(&format!(
                "deferring the next provision by {:.1}s",
                expected_delay.as_secs_f64()
            )),
            "strike {strike} did not schedule the exponential backoff: {last}"
        );
        if strike < 3 {
            // Durable strikes advance by exactly one per teardown.
            let conn = quorum_core::db::open(&db_path(home.path())).unwrap();
            let attempts: i64 = conn
                .query_row(
                    "SELECT COALESCE(SUM(attempts), 0) FROM reviewer_provision_attempts \
                     WHERE task_id=?1",
                    rusqlite::params![task_id],
                    |row| row.get(0),
                )
                .unwrap();
            assert_eq!(attempts, strike, "strikes must advance by one per teardown");
        }
    }
    // Each successive failure waited out the previous strike's backoff
    // (1s, then 2s) instead of respawning on the next tick.
    for (gap, expected) in [
        (strike_seen_at[1] - strike_seen_at[0], base),
        (strike_seen_at[2] - strike_seen_at[1], base * 2),
    ] {
        assert!(
            gap >= expected.mul_f64(0.9),
            "reviewer respawned after {gap:?}, before its {expected:?} backoff elapsed: {:?}",
            handle.lines
        );
    }
    assert!(
        handle.wait_for("orphan in-review task #1 PR #42: provision exhausted", 60),
        "provider_blocked strikes did not exhaust and park: {:?}",
        handle.lines
    );
    std::thread::sleep(Duration::from_millis(500));
    handle.drain_pending_lines();

    assert_eq!(
        handle
            .lines
            .iter()
            .filter(|line| line.contains(strike_line))
            .count(),
        3,
        "each provider_blocked teardown must burn exactly one strike: {:?}",
        handle.lines
    );
    let conn = quorum_core::db::open(&db_path(home.path())).unwrap();
    let attempts: i64 = conn
        .query_row(
            "SELECT COALESCE(SUM(attempts), 0) FROM reviewer_provision_attempts WHERE task_id=?1",
            rusqlite::params![task_id],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(
        attempts, 3,
        "provider_blocked teardowns must record strikes"
    );
    let blocked_runs: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM agent_runs \
             WHERE task_id=?1 AND role='reviewer' AND end_reason='provider_blocked'",
            rusqlite::params![task_id],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(
        blocked_runs, 3,
        "the per-head budget must park before a fourth reviewer is spawned"
    );
    let parked = get_task(home.path(), task_id);
    assert_eq!(parked.status, "failed", "task was not parked");
    assert!(
        parked
            .refs
            .as_deref()
            .unwrap_or_default()
            .contains("reviewer provision exhausted for orphan PR #42"),
        "park reason missing from refs: {:?}",
        parked.refs
    );
    drop(handle);
}

/// A terminal provider error is durable strike evidence, so the exhausted park
/// reason remains actionable even though the daemon only decides to park on a
/// later tick after the failed reviewer has been reaped.
///
/// Each owner retry then grants exactly one bounded budget: a provider that is
/// still failing parks again at the same bound, and a healthy one completes the
/// review on the restored task.
#[test]
fn provider_failure_budget_park_names_durable_error_and_is_retryable() {
    let home = tempfile::tempdir().unwrap();
    let repo_dir = tempfile::tempdir().unwrap();
    let wt_base = tempfile::tempdir().unwrap();
    init_git_repo(repo_dir.path());

    Command::new(cargo_bin("quorum"))
        .env("QUORUM_HOME", home.path())
        .env("QUORUM_REPO", "test/repo")
        .arg("init")
        .status()
        .unwrap();

    // The gh shim resolves this author's branch, which a healthy review needs.
    let author = "OrigWorker";
    let task_id = seed_in_review_task(home.path(), author, 42);
    create_author_branch(repo_dir.path(), author, task_id);
    record_closed_run(home.path(), task_id, author, "worker");
    let names = write_named_pool(home.path(), &["Reviewer".into(), "SecondReviewer".into()]);

    let provider_error = "simulated reviewer provider outage";
    let failing_reviewer = home.path().join("failing-reviewer.sh");
    std::fs::write(
        &failing_reviewer,
        format!(
            "#!/bin/sh\nIFS= read -r _line\nprintf '{{\"type\":\"result\",\"result\":\"{provider_error}\",\"is_error\":true}}\\n'\nexit 1\n"
        ),
    )
    .unwrap();
    #[cfg(unix)]
    std::fs::set_permissions(&failing_reviewer, std::fs::Permissions::from_mode(0o755)).unwrap();

    let mut handle = ServeHandle::start_with_agent_bin_env(
        home.path(),
        repo_dir.path(),
        wt_base.path(),
        &names,
        "true",
        &[],
        &failing_reviewer,
        &[("QUORUM_TEST_REVIEWER_RESPAWN_BACKOFF_MS", "250")],
    );
    assert!(
        handle.wait_for("orphan in-review task #1 PR #42: provision exhausted", 90),
        "provider failures did not exhaust and park: {:?}",
        handle.lines
    );
    std::thread::sleep(Duration::from_millis(500));
    handle.drain_pending_lines();

    let parked = get_task(home.path(), task_id);
    assert_eq!(parked.status, "failed", "task was not parked");
    let reason = parked.refs.unwrap_or_default();
    assert!(
        reason.contains("reviewer provision exhausted for orphan PR #42"),
        "park reason lost its exhausted prefix: {reason}"
    );
    assert!(
        reason.contains("after 3 attempts at head "),
        "park reason omitted the durable attempt count and head: {reason}"
    );
    assert!(
        reason.contains(provider_error),
        "park reason omitted the durable provider error: {reason}"
    );
    let conn = quorum_core::db::open(&db_path(home.path())).unwrap();
    let notification: String = conn
        .query_row(
            "SELECT body FROM messages WHERE recipient='owner' ORDER BY seq DESC LIMIT 1",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert!(
        notification.contains(provider_error),
        "park notification omitted the durable provider error: {notification}"
    );
    drop(conn);
    drop(handle);
    assert_eq!(provision_attempts_total(home.path(), task_id), 3);

    let retry = task_retry(home.path(), task_id, "Owner");
    assert!(
        retry.status.success(),
        "parked provider failure task was not retryable: {retry:?}"
    );
    assert_eq!(
        get_task(home.path(), task_id).status,
        "in-review",
        "task-retry did not restore the parked review state"
    );
    assert_eq!(
        provision_attempts_total(home.path(), task_id),
        0,
        "task-retry must clear provider-failure strikes with the restore"
    );

    // Still failing: the retry bought one more bounded budget, not a loop.
    // SIGKILL leaves the daemon lock Held, so each restart clears the row.
    common::clear_daemon_lock(&db_path(home.path()));
    let mut still_failing = ServeHandle::start_with_agent_bin_env(
        home.path(),
        repo_dir.path(),
        wt_base.path(),
        &names,
        "true",
        &[],
        &failing_reviewer,
        &[("QUORUM_TEST_REVIEWER_RESPAWN_BACKOFF_MS", "250")],
    );
    assert!(
        still_failing.wait_for("orphan in-review task #1 PR #42: provision exhausted", 90),
        "a still-failing provider did not park again: {:?}",
        still_failing.lines
    );
    std::thread::sleep(Duration::from_millis(500));
    still_failing.drain_pending_lines();
    let respawns = still_failing
        .lines
        .iter()
        .filter(|line| line.contains("spawning reviewer"))
        .count();
    assert_eq!(
        respawns, 3,
        "each owner retry grants exactly one strike budget: {:?}",
        still_failing.lines
    );
    assert_eq!(get_task(home.path(), task_id).status, "failed");
    assert_eq!(provision_attempts_total(home.path(), task_id), 3);
    drop(still_failing);

    // Provider healthy again: the restored task completes its review.
    assert!(task_retry(home.path(), task_id, "Owner").status.success());
    common::clear_daemon_lock(&db_path(home.path()));
    let mut healthy = ServeHandle::start(
        home.path(),
        repo_dir.path(),
        wt_base.path(),
        &names,
        "true",
        &[],
    );
    assert!(
        healthy.wait_for("spawning reviewer", 30),
        "no reviewer provisioned after retry: {:?}",
        healthy.lines
    );
    let r1 = healthy.extract_agent_name("spawning reviewer ").unwrap();
    assert!(
        healthy.wait_for("result", 15),
        "R1 produced no result: {:?}",
        healthy.lines
    );
    submit_approval(home.path(), &r1, 42);
    assert!(
        healthy.wait_for("R2: pre-merge reviewer", 30),
        "R2 was not provisioned after R1 approval: {:?}",
        healthy.lines
    );
    let r2 = healthy
        .extract_agent_name("R2: pre-merge reviewer ")
        .unwrap();
    assert!(
        healthy.wait_for("result", 15),
        "R2 produced no result: {:?}",
        healthy.lines
    );
    submit_approval(home.path(), &r2, 42);
    assert!(
        healthy.wait_for("PR #42 merged — firing MergeSucceeded", 30),
        "reviewed task did not merge: {:?}",
        healthy.lines
    );
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while get_task(home.path(), task_id).status != "done" {
        assert!(
            std::time::Instant::now() < deadline,
            "merge success did not complete the task: {:?}",
            healthy.lines
        );
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// `task-retry` on a truly cap-exhausted task is a loud clean negative. Before
/// this refusal it reported success, and the next provision pass decided
/// `Exhausted` and parked the task again. The park, its refs, and the audit log
/// stay untouched, and an active decomposition freeze keeps its own exit code.
#[test]
fn task_retry_refuses_cap_exhausted_task_with_reason() {
    let home = tempfile::tempdir().unwrap();

    Command::new(cargo_bin("quorum"))
        .env("QUORUM_HOME", home.path())
        .env("QUORUM_REPO", "test/repo")
        .arg("init")
        .status()
        .unwrap();

    let task_id = seed_in_review_task(home.path(), "OrigWorker", 42);
    let cap = quorum_core::provision_attempts::MAX_TOTAL_REVIEWER_RUNS;
    for n in 0..cap {
        record_closed_run(home.path(), task_id, &format!("Spent{n}"), "reviewer");
    }
    {
        let mut conn = quorum_core::db::open(&db_path(home.path())).unwrap();
        quorum_core::tasks::park(
            &mut conn,
            task_id,
            "reviewer provision exhausted for orphan PR #42",
            "in-review",
            5000,
        )
        .unwrap()
        .expect("task parked");
    }
    let parked_refs = get_task(home.path(), task_id).refs;

    let refused = task_retry(home.path(), task_id, "Owner");
    assert_eq!(
        refused.status.code(),
        Some(1),
        "cap refusal must be a clean negative: {refused:?}"
    );
    let payload: serde_json::Value = serde_json::from_slice(&refused.stdout).unwrap();
    assert_eq!(payload["ok"], serde_json::json!(false));
    assert_eq!(payload["outcome"], "task-retry-rejected");
    let reason = payload["reason"].as_str().unwrap_or_default();
    assert!(
        reason.starts_with(&format!("reviewer run cap exhausted ({cap}/{cap})")),
        "payload must name the cap: {payload}"
    );

    let task = get_task(home.path(), task_id);
    assert_eq!(task.status, "failed", "task must stay parked");
    assert_eq!(
        task.refs, parked_refs,
        "a refused retry must not touch refs"
    );
    let mut conn = quorum_core::db::open(&db_path(home.path())).unwrap();
    let audit_count = |conn: &quorum_core::Connection, sql: &str| -> i64 {
        conn.query_row(sql, [], |row| row.get(0)).unwrap()
    };
    assert_eq!(
        audit_count(&conn, "SELECT COUNT(*) FROM events WHERE kind='task_retry'"),
        0,
        "a refused retry must not emit task_retry"
    );
    assert_eq!(
        audit_count(&conn, "SELECT COUNT(*) FROM errors"),
        0,
        "an expected refusal must not log an error"
    );

    let source = quorum_core::tasks::create(
        &mut conn,
        "test",
        "graph source",
        None,
        0,
        None,
        None,
        None,
        None,
        5000,
    )
    .unwrap();
    conn.execute(
        "INSERT INTO task_decompositions(source_task_id,state,active,freeze_active,
             planned_source_revision,created_at,updated_at)
         VALUES (?1,'draining',0,1,1,1000,1000)",
        [source],
    )
    .unwrap();
    // The freeze guards only its own source: an unrelated graph's freeze leaves
    // the cap refusal (clean exit 1) in charge for this task.
    let unrelated = task_retry(home.path(), task_id, "Owner");
    assert_eq!(
        unrelated.status.code(),
        Some(1),
        "an unrelated freeze must not mask the cap refusal: {unrelated:?}"
    );
    let payload: serde_json::Value = serde_json::from_slice(&unrelated.stdout).unwrap();
    assert!(
        payload["reason"]
            .as_str()
            .unwrap_or_default()
            .starts_with("reviewer run cap exhausted"),
        "payload must still name the cap: {payload}"
    );
    // When this task is itself the planning source, the freeze keeps its usage
    // refusal at the cap.
    conn.execute(
        "UPDATE task_decompositions SET source_task_id=?1 WHERE source_task_id=?2",
        [task_id, source],
    )
    .unwrap();
    drop(conn);
    assert_eq!(
        task_retry(home.path(), task_id, "Owner").status.code(),
        Some(2),
        "the planning source's own freeze must keep its usage refusal at the cap"
    );
}

/// If the durable strike cannot be written, the durable budget can never be
/// reached — but an unrecordable strike is a DB fault, not a lifecycle verdict.
/// The daemon must stay loud and keep going (a transient write-lock holder must
/// not park a task, which for a generated child would block its whole graph),
/// and only the in-memory backstop parks after three consecutive failures.
#[test]
fn unrecordable_provision_strikes_park_only_via_the_in_memory_backstop() {
    let home = tempfile::tempdir().unwrap();
    let repo_dir = tempfile::tempdir().unwrap();
    let wt_base = tempfile::tempdir().unwrap();
    init_git_repo(repo_dir.path());

    Command::new(cargo_bin("quorum"))
        .env("QUORUM_HOME", home.path())
        .env("QUORUM_REPO", "test/repo")
        .arg("init")
        .status()
        .unwrap();

    let author = "Worker";
    let task_id = seed_in_review_task(home.path(), author, 42);
    create_author_branch(repo_dir.path(), author, task_id);
    record_closed_run(home.path(), task_id, author, "worker");
    let names = write_named_pool(home.path(), &["Reviewer".into()]);
    {
        let conn = quorum_core::db::open(&db_path(home.path())).unwrap();
        conn.execute_batch(
            "CREATE TRIGGER fail_reviewer_run_forever
             BEFORE INSERT ON agent_runs
             WHEN NEW.role = 'reviewer'
             BEGIN
               SELECT RAISE(ABORT, 'persistent reviewer run failure');
             END;
             CREATE TRIGGER fail_provision_strike
             BEFORE INSERT ON reviewer_provision_attempts
             BEGIN
               SELECT RAISE(ABORT, 'strike recording unavailable');
             END;",
        )
        .unwrap();
    }

    let mut handle = ServeHandle::start(
        home.path(),
        repo_dir.path(),
        wt_base.path(),
        &names,
        "true",
        &[],
    );
    assert!(
        handle.wait_for("PARKED: task #1", 90),
        "in-memory backstop did not park after repeated unrecordable strikes: {:?}",
        handle.lines
    );
    std::thread::sleep(Duration::from_millis(500));
    handle.drain_pending_lines();

    // The park must come only after the third consecutive unrecordable strike —
    // one DB hiccup must not be a lifecycle transition.
    let park_index = handle
        .lines
        .iter()
        .position(|line| line.contains("PARKED: task #1"))
        .expect("park line present");
    let backstop_before_park = handle.lines[..park_index]
        .iter()
        .filter(|line| line.contains("could not record provision strike"))
        .count();
    assert_eq!(
        backstop_before_park, 3,
        "backstop must park only on the third consecutive unrecordable strike: {:?}",
        handle.lines
    );
    assert!(
        handle
            .lines
            .iter()
            .any(|line| line.contains("in-memory backstop 1/3")),
        "unrecordable strikes must be logged as in-memory, not durable: {:?}",
        handle.lines
    );
    // Errors stay contained in the per-task path, not the whole tick.
    assert!(
        !handle.lines.iter().any(|line| line.contains("tick error")),
        "an unrecordable strike must not abort the tick: {:?}",
        handle.lines
    );

    let conn = quorum_core::db::open(&db_path(home.path())).unwrap();
    let attempts: i64 = conn
        .query_row(
            "SELECT COALESCE(SUM(attempts), 0) FROM reviewer_provision_attempts WHERE task_id=?1",
            rusqlite::params![task_id],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(attempts, 0, "no strike could be recorded durably");
    let parked = get_task(home.path(), task_id);
    assert_eq!(parked.status, "failed", "task was not parked");
    assert!(
        parked
            .refs
            .as_deref()
            .unwrap_or_default()
            .contains("could not be recorded"),
        "park reason missing from refs: {:?}",
        parked.refs
    );
    drop(handle);
}

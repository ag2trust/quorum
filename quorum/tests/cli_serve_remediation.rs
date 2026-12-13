//! Integration tests for #175: remediation worker provisioning when the
//! original worker is absent during actionable rework (failed CI, merge
//! conflict, reviewer changes).
//!
//! Scenario: daemon restarts after the worker submitted a PR. On restart
//! the in-memory workers vector is empty but the task is still in-review.
//! When the reviewer approves and merge handling encounters a failure, the
//! daemon must spawn a remediation worker instead of firing AgentFailed.

mod common;

use std::env;
use std::ffi::CString;
use std::io::{BufRead, BufReader, Write};
#[cfg(unix)]
use std::os::unix::ffi::OsStrExt;
#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;
use std::process::{Command, Stdio};
use std::sync::mpsc;
use std::time::Duration;

fn cargo_bin(name: &str) -> std::path::PathBuf {
    assert_cmd::cargo::cargo_bin(name)
}

fn write_names_file(dir: &std::path::Path) -> std::path::PathBuf {
    let path = dir.join("names.txt");
    let mut f = std::fs::File::create(&path).unwrap();
    for i in 0..20 {
        writeln!(f, "Agent{i}").unwrap();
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
        Self::start_with_env(home, repo, wt_base, names, merge_cmd, extra_args, &[])
    }

    fn start_with_env(
        home: &std::path::Path,
        repo: &std::path::Path,
        wt_base: &std::path::Path,
        names: &std::path::Path,
        merge_cmd: &str,
        extra_args: &[&str],
        extra_env: &[(String, String)],
    ) -> Self {
        let sentinel = tempfile::tempdir().unwrap();
        let sentinel_path = sentinel.path().to_string_lossy().to_string();
        let gh_shim = tempfile::tempdir().unwrap();
        let gh_state = gh_shim.path().join("state");
        std::fs::create_dir_all(&gh_state).unwrap();
        let gh_path = gh_shim.path().join("gh");
        std::fs::write(
            &gh_path,
            r#"#!/bin/sh
set -eu
cmd="${1:-} ${2:-}"
if [ "$cmd" = "auth token" ]; then printf 'shim-token\n'; exit 0; fi
if [ "$cmd" = "pr create" ]; then
  shift 2
  head=""
  while [ "$#" -gt 0 ]; do
    if [ "$1" = "--head" ]; then head="$2"; shift 2; else shift; fi
  done
  pr="${head##*-t}"
  printf '%s' "$head" > "$QUORUM_TEST_GH_STATE/$pr"
  printf 'https://github.com/test/repo/pull/%s\n' "$pr"
elif [ "$cmd" = "pr list" ]; then
  printf '[]\n'
elif [ "$cmd" = "pr view" ]; then
  # GhCommand argv: `pr view --repo owner/name <pr> ...`; the fake plays
  # GitHub, so its own git reads ignore the child's nonexistent GIT_DIR.
  pr=""; for a in "$@"; do case "$a" in ''|*[!0-9]*) ;; *) pr="$a"; break ;; esac; done
  unset GIT_DIR GIT_CEILING_DIRECTORIES
  if [ -n "${QUORUM_TEST_GH_BLOCK_DIR:-}" ]; then
    : > "$QUORUM_TEST_GH_BLOCK_DIR/started"
    IFS= read -r _ < "$QUORUM_TEST_GH_BLOCK_DIR/release"
  fi
  if [ -f "$QUORUM_TEST_GH_STATE/$pr" ]; then
    branch="$(cat "$QUORUM_TEST_GH_STATE/$pr")"
  else
    branch="daemon/origworker-t$pr"
  fi
  sha="$(git -C "$QUORUM_TEST_REPO" ls-remote origin "refs/heads/$branch" | awk '{print $1}')"
  if [ -z "$sha" ]; then
    sha="$(git -C "$QUORUM_TEST_REPO" rev-parse "refs/heads/$branch")"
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
        let fake_agent = cargo_bin("fake-agent");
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
            &fake_agent.to_string_lossy(),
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

        let mut command = common::test_daemon_command(cargo_bin("quorum"));
        command
            .env("QUORUM_HOME", home)
            .env("QUORUM_REPO", "test/repo")
            .env("PATH", path)
            .env("QUORUM_TEST_GH_STATE", &gh_state)
            .env("QUORUM_TEST_REPO", repo)
            .args(&args)
            .stderr(Stdio::piped())
            .stdout(Stdio::null());
        for (key, value) in extra_env {
            command.env(key, value);
        }
        let mut child = command.spawn().unwrap();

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
                Err(mpsc::RecvTimeoutError::Timeout) => {
                    self.record_process_state("output wait timed out");
                    return false;
                }
                Err(mpsc::RecvTimeoutError::Disconnected) => {
                    self.record_process_state("stderr disconnected");
                    return false;
                }
            }
        }
        self.record_process_state("output wait deadline elapsed");
        false
    }

    fn drain_pending_lines(&mut self) {
        common::drain_pending_lines(&self.rx, &mut self.lines);
    }

    fn wait_for_count(&mut self, needle: &str, count: usize, timeout_secs: u64) -> bool {
        common::wait_for_count(
            &mut self.child,
            &self.rx,
            &mut self.lines,
            needle,
            count,
            timeout_secs,
        )
    }

    fn wait_until<F>(&mut self, description: &str, timeout_secs: u64, ready: F)
    where
        F: FnMut() -> bool,
    {
        common::wait_for_daemon_state(
            &mut self.child,
            &self.rx,
            &mut self.lines,
            description,
            timeout_secs,
            ready,
        );
    }

    fn terminate_and_drain(&mut self) {
        common::terminate_and_drain(&mut self.child, &self.rx, &mut self.lines);
    }

    fn record_process_state(&mut self, context: &str) {
        common::record_process_state(&mut self.child, &mut self.lines, context);
    }

    fn extract_agent_name(&self, prefix: &str) -> Option<String> {
        for line in &self.lines {
            if let Some(rest) = line.split(prefix).nth(1) {
                return Some(rest.split_whitespace().next().unwrap_or("").to_string());
            }
        }
        None
    }

    fn sigkill(mut self) {
        unsafe {
            libc::kill(self.child.id() as libc::pid_t, libc::SIGKILL);
        }
        let _ = self.child.wait();
        while let Ok(line) = self.rx.try_recv() {
            self.lines.push(line);
        }
    }
}

/// Put an executable `gh` that always fails first on PATH. This makes the
/// fallback deterministic even on machines with authenticated GitHub CLI
/// credentials.
fn gh_unavailable_path(home: &std::path::Path) -> String {
    let bin = home.join("gh-unavailable-bin");
    std::fs::create_dir(&bin).unwrap();
    let gh = bin.join("gh");
    std::fs::write(&gh, "#!/bin/sh\nexit 1\n").unwrap();
    std::fs::set_permissions(&gh, std::fs::Permissions::from_mode(0o755)).unwrap();
    let path = std::env::var("PATH").unwrap_or_default();
    format!("{}:{path}", bin.display())
}

fn resolve_run_id(home: &std::path::Path, agent: &str, role: &str) -> String {
    let db = home.join("repos").join("test__repo").join("quorum.db");
    let mut conn = quorum_core::db::open(&db).unwrap();
    match quorum_core::capabilities::active_for_agent(&conn, agent).unwrap() {
        Some(cap) => cap.run_id,
        None => {
            let rid = format!("test-{agent}-{}", std::process::id());
            quorum_core::capabilities::issue(&mut conn, &rid, 0, agent, role, 1000).unwrap();
            rid
        }
    }
}

fn agent_endpoint(home: &std::path::Path) -> std::path::PathBuf {
    let db = home.join("repos").join("test__repo").join("quorum.db");
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    std::hash::Hash::hash(&db, &mut hasher);
    std::env::temp_dir()
        .join(format!(
            "quorum-agent-{:016x}",
            std::hash::Hasher::finish(&hasher)
        ))
        .join("endpoint.sock")
}

fn quorum_done(home: &std::path::Path, args: &[&str]) {
    let agent = args
        .iter()
        .zip(args.iter().skip(1))
        .find(|(k, _)| **k == "--agent")
        .map(|(_, v)| *v)
        .expect("quorum_done requires --agent");
    let role = if args.contains(&"--verdict") {
        "reviewer"
    } else {
        "worker"
    };
    let run_id = resolve_run_id(home, agent, role);
    let mut cmd_args = vec!["done"];
    cmd_args.extend_from_slice(args);
    let out = Command::new(cargo_bin("quorum"))
        .env("QUORUM_HOME", home)
        .env("QUORUM_REPO", "test/repo")
        .env("QUORUM_AGENT_ENDPOINT", agent_endpoint(home))
        .env("QUORUM_RUN_ID", &run_id)
        .args(&cmd_args)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "done failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
}

/// Seed an in-review task directly in the DB with a known author, so
/// the daemon can derive the PR branch without `gh`.
fn seed_in_review_task(home: &std::path::Path, author: &str, pr: i64) -> i64 {
    let db_path = home.join("repos").join("test__repo").join("quorum.db");
    let mut conn = quorum_core::db::open(&db_path).unwrap();
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64;
    let id = quorum_core::tasks::create(
        &mut conn,
        "test",
        "Remediation test task",
        Some("Fix the widget"),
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

/// Create the git branch that the remediation worker's worktree provision
/// expects (daemon convention: `daemon/{author}-t{task_id}`).
fn create_pr_branch(repo_dir: &std::path::Path, author: &str, task_id: i64) {
    let branch = format!("daemon/{}-t{}", author.to_lowercase(), task_id);
    let d = repo_dir.to_string_lossy();
    Command::new("git")
        .args(["-C", &d, "branch", &branch])
        .status()
        .unwrap();
}

fn stage_failed_ci_remediation(
    home: &std::path::Path,
    repo_dir: &std::path::Path,
    task_id: i64,
    pr: i64,
) -> String {
    let head_sha = String::from_utf8(
        Command::new("git")
            .args(["-C", &repo_dir.to_string_lossy(), "rev-parse", "HEAD"])
            .output()
            .unwrap()
            .stdout,
    )
    .unwrap()
    .trim()
    .to_string();
    let db_path = home.join("repos").join("test__repo").join("quorum.db");
    let mut conn = quorum_core::db::open(&db_path).unwrap();
    quorum_core::tasks::apply_checks_failed_with_remediation(
        &mut conn,
        task_id,
        pr,
        &head_sha,
        &["ci-test".into()],
        "CI checks failed before review for PR #1: ci-test\n\nFix the failing checks.",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs() as i64,
    )
    .unwrap();
    head_sha
}

fn complete_r2_review_after(
    home: &std::path::Path,
    handle: &mut ServeHandle,
    pr: &str,
    before_submit: impl FnOnce(),
) {
    assert!(
        handle.wait_for("R2: pre-merge reviewer", 15),
        "R2 reviewer was not spawned: {:?}",
        handle.lines
    );
    let r2_name = handle
        .extract_agent_name("R2: pre-merge reviewer ")
        .expect("could not extract R2 reviewer name");
    let r2_name = r2_name.split_whitespace().next().unwrap().to_string();

    assert!(
        handle.wait_for("result", 15),
        "R2 reviewer did not produce result: {:?}",
        handle.lines
    );

    before_submit();
    quorum_done(
        home,
        &[
            "--agent",
            &r2_name,
            "--pr",
            pr,
            "--verdict",
            "approved",
            "--blocking",
            "0",
        ],
    );
}

/// #175: Failed CI checks + absent worker → remediation worker spawned
/// on the same task and PR branch (no duplicate PR/branch).
#[test]
fn failed_checks_absent_worker_spawns_remediation() {
    let home = tempfile::tempdir().unwrap();
    let repo_dir = tempfile::tempdir().unwrap();
    let wt_base = tempfile::tempdir().unwrap();

    init_git_repo(repo_dir.path());
    let names_file = write_names_file(home.path());

    Command::new(cargo_bin("quorum"))
        .env("QUORUM_HOME", home.path())
        .env("QUORUM_REPO", "test/repo")
        .arg("init")
        .status()
        .unwrap();

    // Seed an in-review task directly (worker is absent from the start).
    let author = "OrigWorker";
    let pr: i64 = 1;
    let task_id = seed_in_review_task(home.path(), author, pr);
    create_pr_branch(repo_dir.path(), author, task_id);
    let head_sha = String::from_utf8(
        Command::new("git")
            .args([
                "-C",
                &repo_dir.path().to_string_lossy(),
                "rev-parse",
                "HEAD",
            ])
            .output()
            .unwrap()
            .stdout,
    )
    .unwrap();
    {
        let mut conn =
            quorum_core::db::open(&home.path().join("repos/test__repo/quorum.db")).unwrap();
        let branch = format!("daemon/{}-t{}", author.to_lowercase(), task_id);
        quorum_core::pr_targets::upsert(&mut conn, task_id, pr, &branch, head_sha.trim(), false)
            .unwrap();
    }

    // Start daemon with failing checks command.
    let mut handle = ServeHandle::start(
        home.path(),
        repo_dir.path(),
        wt_base.path(),
        &names_file,
        "true",
        &[
            "--merge-checks-cmd",
            "printf 'failed\\nci-lint\\nci-test'",
            "--merge-checks-timeout-secs",
            "10",
            "--merge-checks-poll-secs",
            "30",
        ],
    );

    assert!(
        handle.wait_for("recovery: complete", 15),
        "recovery did not complete. Lines: {:?}",
        handle.lines
    );

    // The daemon detects failed CI before reviewer provisioning and enters the
    // normal remediation path directly.
    assert!(
        handle.wait_for("entering rework without spawning a reviewer", 30),
        "pre-review CI failure not detected. Lines: {:?}",
        handle.lines
    );
    assert!(
        !handle
            .lines
            .iter()
            .any(|line| line.contains("spawning reviewer")),
        "failed CI must not consume a reviewer. Lines: {:?}",
        handle.lines
    );
    assert!(
        handle.wait_for("spawning remediation worker", 15),
        "remediation worker was not spawned. Lines: {:?}",
        handle.lines
    );
    assert!(
        handle.wait_for("spawned for task", 20),
        "remediation worker never finished provisioning. Lines: {:?}",
        handle.lines
    );
    let remediation_agent = handle
        .extract_agent_name("spawning remediation worker ")
        .expect("remediation agent name after completed provisioning");
    let db_path = home.path().join("repos/test__repo/quorum.db");
    handle.wait_until("durable remediation journal and run", 15, || {
        let conn = quorum_core::db::open(&db_path).unwrap();
        let task = quorum_core::tasks::get(&conn, task_id).unwrap().unwrap();
        let journal_ready = quorum_core::journal::list_in_flight(&conn)
            .unwrap()
            .iter()
            .any(|entry| {
                entry.agent == remediation_agent
                    && entry.role == "worker"
                    && entry.task_id == Some(task_id)
                    && entry.phase == "working"
            });
        let run_ready = quorum_core::agent_runs::runs_for_task(&conn, task_id)
            .unwrap()
            .iter()
            .any(|run| {
                run.agent == remediation_agent && run.role == "worker" && run.ended_at.is_none()
            });
        task.status == "rework" && journal_ready && run_ready
    });

    // Verify the old AgentFailed("no worker for rework") path did NOT fire.
    // The new path logs "spawning remediation worker" — that's correct, not an error.
    let old_error = handle
        .lines
        .iter()
        .any(|l| l.contains("AgentFailed") && l.contains("no worker for rework"));
    assert!(
        !old_error,
        "old AgentFailed('no worker for rework') fired — remediation should have handled it. Lines: {:?}",
        handle.lines
    );

    handle.terminate_and_drain();

    // Negative: no duplicate PR created (remediation works on existing PR).
    let new_pr_lines = handle
        .lines
        .iter()
        .filter(|l| l.contains("gh pr create") || l.contains("opening new PR"))
        .count();
    assert_eq!(
        new_pr_lines, 0,
        "remediation should NOT create a new PR. Lines: {:?}",
        handle.lines
    );
}

/// Regression (2026-07-29): a PR head branch checked out in an unrelated
/// worktree (a human's `~/dev/*-wt/...`) used to make remediation provisioning
/// fail instantly with "branch collision", burning rework rounds without ever
/// running a remediation agent. The daemon must check out a run-unique local
/// branch and only fetch the PR head.
#[test]
fn remediation_provisions_when_pr_branch_held_by_external_worktree() {
    let home = tempfile::tempdir().unwrap();
    let repo_dir = tempfile::tempdir().unwrap();
    let wt_base = tempfile::tempdir().unwrap();
    let global_git_config = home.path().join("gitconfig");
    std::fs::write(&global_git_config, "[push]\n\tdefault = current\n").unwrap();
    // Outside wt_base so daemon GC never touches it.
    let external_wt = tempfile::tempdir().unwrap();

    init_git_repo(repo_dir.path());
    let names_file = write_names_file(home.path());

    Command::new(cargo_bin("quorum"))
        .env("QUORUM_HOME", home.path())
        .env("QUORUM_REPO", "test/repo")
        .arg("init")
        .status()
        .unwrap();

    let author = "OrigWorker";
    let pr: i64 = 1;
    let task_id = seed_in_review_task(home.path(), author, pr);
    create_pr_branch(repo_dir.path(), author, task_id);
    let pr_branch = format!("daemon/{}-t{}", author.to_lowercase(), task_id);

    // Someone else holds the PR branch checked out locally.
    let held = external_wt.path().join("human-checkout");
    let add = Command::new("git")
        .args([
            "-C",
            &repo_dir.path().to_string_lossy(),
            "worktree",
            "add",
            &held.to_string_lossy(),
            &pr_branch,
        ])
        .output()
        .unwrap();
    assert!(
        add.status.success(),
        "external worktree add failed: {}",
        String::from_utf8_lossy(&add.stderr)
    );
    assert!(Command::new("git")
        .args([
            "-C",
            &held.to_string_lossy(),
            "commit",
            "--allow-empty",
            "-m",
            "published PR work",
        ])
        .status()
        .unwrap()
        .success());
    let published_pr_head = String::from_utf8(
        Command::new("git")
            .args(["-C", &held.to_string_lossy(), "rev-parse", "HEAD"])
            .output()
            .unwrap()
            .stdout,
    )
    .unwrap()
    .trim()
    .to_string();
    assert!(Command::new("git")
        .args([
            "-C",
            &repo_dir.path().to_string_lossy(),
            "commit",
            "--allow-empty",
            "-m",
            "advance main after PR publication",
        ])
        .status()
        .unwrap()
        .success());
    let base_head = String::from_utf8(
        Command::new("git")
            .args([
                "-C",
                &repo_dir.path().to_string_lossy(),
                "rev-parse",
                "main",
            ])
            .output()
            .unwrap()
            .stdout,
    )
    .unwrap()
    .trim()
    .to_string();

    let mut handle = ServeHandle::start_with_env(
        home.path(),
        repo_dir.path(),
        wt_base.path(),
        &names_file,
        "true",
        &[
            "--merge-checks-cmd",
            "printf 'failed\\nci-test'",
            "--merge-checks-timeout-secs",
            "10",
            "--merge-checks-poll-secs",
            "30",
            // The private global config carries no identity, so the daemon
            // commit identity must be configured explicitly.
            "--commit-identity-name",
            "Quorum Test Daemon",
            "--commit-identity-email",
            "quorum-test-daemon@example.invalid",
        ],
        &[(
            "GIT_CONFIG_GLOBAL".to_string(),
            global_git_config.to_string_lossy().into_owned(),
        )],
    );

    assert!(
        handle.wait_for("recovery: complete", 15),
        "recovery did not complete. Lines: {:?}",
        handle.lines
    );
    assert!(
        handle.wait_for("spawning remediation worker", 30),
        "remediation worker was not spawned. Lines: {:?}",
        handle.lines
    );
    let agent = handle
        .extract_agent_name("spawning remediation worker ")
        .expect("remediation agent name");
    assert!(
        handle.wait_for("spawned for task", 20),
        "remediation worker never finished provisioning. Lines: {:?}",
        handle.lines
    );
    assert!(
        !handle
            .lines
            .iter()
            .any(|l| l.contains("provision failed") || l.contains("branch collision")),
        "provisioning must not collide with the externally held PR branch. Lines: {:?}",
        handle.lines
    );

    // State, not logs: the remediation worktree exists on a namespaced local
    // branch whose upstream is the PR branch on origin.
    let wt_path = wt_base.path().join(format!("{agent}-t{task_id}"));
    assert!(
        wt_path.is_dir(),
        "remediation worktree missing at {}",
        wt_path.display()
    );
    let git = |args: &[&str]| -> String {
        let out = Command::new("git")
            .arg("-C")
            .arg(&wt_path)
            .env("GIT_CONFIG_GLOBAL", &global_git_config)
            .args(args)
            .output()
            .unwrap();
        String::from_utf8_lossy(&out.stdout).trim().to_string()
    };
    let git_config = |key: &str| -> Vec<(String, String)> {
        let out = Command::new("git")
            .arg("-C")
            .arg(&wt_path)
            .env("GIT_CONFIG_GLOBAL", &global_git_config)
            .args(["config", "--show-scope", "--get-all", key])
            .output()
            .unwrap();
        assert!(
            matches!(out.status.code(), Some(0 | 1)),
            "git config failed for {key}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8(out.stdout)
            .unwrap()
            .lines()
            .map(|line| {
                let (scope, value) = line
                    .split_once('\t')
                    .unwrap_or_else(|| panic!("git config omitted scope for {key}: {line}"));
                (scope.to_string(), value.to_string())
            })
            .collect()
    };
    let local_branch = git(&["rev-parse", "--abbrev-ref", "HEAD"]);
    assert_eq!(
        local_branch,
        format!("remediation/{}-t{task_id}", agent.to_lowercase()),
        "remediation worktree must use a daemon-owned local branch name"
    );
    assert_eq!(
        git(&["config", "--get", &format!("branch.{local_branch}.merge")]),
        format!("refs/heads/{pr_branch}"),
        "plain `git push` must target the PR branch"
    );
    let push_defaults = git_config("push.default");
    assert!(
        push_defaults
            .iter()
            .any(|(scope, value)| scope == "global" && value == "current"),
        "regression setup must expose the caller's global push default"
    );
    assert!(
        !push_defaults
            .iter()
            .any(|(scope, _)| scope == "local" || scope == "worktree"),
        "remediation workers must not receive repository-local push defaults"
    );
    let push_refspecs = git_config("remote.origin.push");
    assert!(
        !push_refspecs
            .iter()
            .any(|(scope, _)| scope == "local" || scope == "worktree"),
        "remediation workers must not receive repository-local push refspecs"
    );
    for ancestor in [&published_pr_head, &base_head] {
        assert!(
            Command::new("git")
                .args([
                    "-C",
                    &wt_path.to_string_lossy(),
                    "merge-base",
                    "--is-ancestor",
                    ancestor,
                    "HEAD",
                ])
                .status()
                .unwrap()
                .success(),
            "remediation worktree must preserve published PR and current base ancestry: {ancestor}"
        );
    }
    // The external checkout is untouched.
    assert_eq!(
        String::from_utf8_lossy(
            &Command::new("git")
                .args([
                    "-C",
                    &held.to_string_lossy(),
                    "rev-parse",
                    "--abbrev-ref",
                    "HEAD"
                ])
                .output()
                .unwrap()
                .stdout
        )
        .trim(),
        pr_branch
    );

    handle.sigkill();
}

#[test]
fn restart_after_checks_failed_recovers_exact_same_pr_remediation() {
    let home = tempfile::tempdir().unwrap();
    let repo_dir = tempfile::tempdir().unwrap();
    let wt_base = tempfile::tempdir().unwrap();
    init_git_repo(repo_dir.path());
    let names_file = write_names_file(home.path());

    Command::new(cargo_bin("quorum"))
        .env("QUORUM_HOME", home.path())
        .env("QUORUM_REPO", "test/repo")
        .arg("init")
        .status()
        .unwrap();
    let author = "OrigWorker";
    let pr = 1;
    let task_id = seed_in_review_task(home.path(), author, pr);
    create_pr_branch(repo_dir.path(), author, task_id);
    let staged_head = stage_failed_ci_remediation(home.path(), repo_dir.path(), task_id, pr);

    // This DB state is the crash window: ChecksFailed and its exact intent
    // committed, but no remediation process or journal row exists.
    let mut handle = ServeHandle::start(
        home.path(),
        repo_dir.path(),
        wt_base.path(),
        &names_file,
        "true",
        &[],
    );
    assert!(
        handle.wait_for("preserving exact CI remediation", 15),
        "restart did not preserve the staged intent: {:?}",
        handle.lines
    );
    assert!(
        handle.wait_for("remediation worker", 15),
        "restart did not provision same-PR remediation: {:?}",
        handle.lines
    );
    assert!(
        !handle
            .lines
            .iter()
            .any(|line| line.contains("spawning agent")),
        "recovery must not launch a generic implementation worker: {:?}",
        handle.lines
    );

    let db_path = home
        .path()
        .join("repos")
        .join("test__repo")
        .join("quorum.db");
    let conn = quorum_core::db::open(&db_path).unwrap();
    let task = quorum_core::tasks::get(&conn, task_id).unwrap().unwrap();
    assert_eq!(task.status, "rework");
    let intent = quorum_core::tasks::ci_remediation_intent(task.refs.as_deref())
        .unwrap()
        .unwrap();
    assert_eq!(intent.pr, pr);
    assert_eq!(intent.head_sha, staged_head);
    assert!(intent.feedback.contains("ci-test"));
    handle.sigkill();
}

/// Restart while a pre-review conflict rework is pending (MergeConflict and
/// its durable intent committed, no worker yet) provisions exactly one
/// remediation worker carrying the merge-base feedback.
#[test]
fn restart_after_pre_review_conflict_provisions_one_remediation_worker() {
    let home = tempfile::tempdir().unwrap();
    let repo_dir = tempfile::tempdir().unwrap();
    let wt_base = tempfile::tempdir().unwrap();
    init_git_repo(repo_dir.path());
    let names_file = write_names_file(home.path());

    Command::new(cargo_bin("quorum"))
        .env("QUORUM_HOME", home.path())
        .env("QUORUM_REPO", "test/repo")
        .arg("init")
        .status()
        .unwrap();
    let author = "OrigWorker";
    let pr = 1;
    let task_id = seed_in_review_task(home.path(), author, pr);
    create_pr_branch(repo_dir.path(), author, task_id);
    let head_sha = String::from_utf8(
        Command::new("git")
            .args([
                "-C",
                &repo_dir.path().to_string_lossy(),
                "rev-parse",
                "HEAD",
            ])
            .output()
            .unwrap()
            .stdout,
    )
    .unwrap()
    .trim()
    .to_string();
    let db_path = home
        .path()
        .join("repos")
        .join("test__repo")
        .join("quorum.db");
    let feedback = "PR #1 has conflicts with main (a sibling PR likely merged first).\n\n\
                    Preserve the published PR head, merge main into the PR branch, resolve \
                    conflicts, commit, and submit without pushing. Never rebase.";
    {
        let mut conn = quorum_core::db::open(&db_path).unwrap();
        let entered = quorum_core::tasks::apply_pre_review_conflict_with_remediation(
            &mut conn,
            task_id,
            pr,
            &head_sha,
            feedback,
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_secs() as i64,
        )
        .unwrap();
        assert_eq!(entered.task.status, "rework");
        assert_eq!(entered.task.rework_round, 1);
    }

    let mut handle = ServeHandle::start(
        home.path(),
        repo_dir.path(),
        wt_base.path(),
        &names_file,
        "true",
        &[],
    );
    assert!(
        handle.wait_for("remediation worker", 15),
        "restart did not provision the conflict remediation: {:?}",
        handle.lines
    );
    // Let several more ticks run: the reconciler must not provision again.
    std::thread::sleep(std::time::Duration::from_secs(3));

    let conn = quorum_core::db::open(&db_path).unwrap();
    let task = quorum_core::tasks::get(&conn, task_id).unwrap().unwrap();
    assert_eq!(task.status, "rework");
    assert_eq!(task.rework_round, 1, "restart must not spend another round");
    let runs = quorum_core::agent_runs::runs_for_task(&conn, task_id).unwrap();
    let worker_runs: Vec<_> = runs.iter().filter(|run| run.role == "worker").collect();
    assert_eq!(
        worker_runs.len(),
        1,
        "exactly one remediation worker after restart: {runs:?}"
    );
    let intent = quorum_core::tasks::ci_remediation_intent(task.refs.as_deref())
        .unwrap()
        .unwrap();
    assert_eq!(intent.head_sha, head_sha);
    assert_eq!(intent.feedback, feedback);
    handle.sigkill();
}

/// A durable CI remediation with a cancelled (unsatisfiable) dependency must park
/// instead of retrying its clean-negative claim on every daemon tick.
#[test]
fn terminal_dependency_parks_durable_ci_remediation() {
    let home = tempfile::tempdir().unwrap();
    let repo_dir = tempfile::tempdir().unwrap();
    let wt_base = tempfile::tempdir().unwrap();
    init_git_repo(repo_dir.path());
    let names_file = write_names_file(home.path());

    Command::new(cargo_bin("quorum"))
        .env("QUORUM_HOME", home.path())
        .env("QUORUM_REPO", "test/repo")
        .arg("init")
        .status()
        .unwrap();

    let author = "OrigWorker";
    let pr = 1;
    let task_id = seed_in_review_task(home.path(), author, pr);
    let db_path = home
        .path()
        .join("repos")
        .join("test__repo")
        .join("quorum.db");
    {
        let mut conn = quorum_core::db::open(&db_path).unwrap();
        let dependency = quorum_core::tasks::create(
            &mut conn,
            "owner",
            "cancelled dependency",
            None,
            0,
            None,
            None,
            None,
            None,
            1000,
        )
        .unwrap();
        conn.execute(
            "UPDATE tasks SET status='cancelled' WHERE id=?1",
            rusqlite::params![dependency],
        )
        .unwrap();
        conn.execute(
            "UPDATE tasks SET depends_on=?2 WHERE id=?1",
            rusqlite::params![task_id, format!("[{dependency}]")],
        )
        .unwrap();
    }
    stage_failed_ci_remediation(home.path(), repo_dir.path(), task_id, pr);

    let mut handle = ServeHandle::start(
        home.path(),
        repo_dir.path(),
        wt_base.path(),
        &names_file,
        "true",
        &[],
    );
    assert!(
        handle.wait_for("remediation: claim lost for task", 15),
        "durable CI reconciler did not attempt the dependency-gated claim: {:?}",
        handle.lines
    );

    let conn = quorum_core::db::open(&db_path).unwrap();
    let task = quorum_core::tasks::get(&conn, task_id).unwrap().unwrap();
    assert_eq!(
        task.status, "failed",
        "terminal dependency must park rework"
    );
    let refs: serde_json::Value = serde_json::from_str(task.refs.as_deref().unwrap()).unwrap();
    assert_eq!(refs["daemon_parked"], true);
    assert_eq!(refs["daemon_resume_status"], "rework");
    assert!(refs["daemon_parked_reason"]
        .as_str()
        .unwrap()
        .contains("cancelled — unsatisfiable"));
    assert!(
        quorum_core::tasks::ci_remediation_intent(task.refs.as_deref())
            .unwrap()
            .is_some(),
        "parking must preserve the CI remediation context for an explicit retry"
    );
    assert!(
        !handle
            .lines
            .iter()
            .any(|line| line.contains("spawning remediation worker")),
        "a terminal dependency must stop remediation provisioning: {:?}",
        handle.lines
    );
    handle.sigkill();
}

/// A clean dependency-gated inline remediation claim must retain the accepted
/// reviewer feedback so the durable retry path, rather than generic dispatch,
/// resumes the original rework once the dependency completes.
#[test]
fn pending_dependency_preserves_inline_remediation_feedback() {
    let home = tempfile::tempdir().unwrap();
    let repo_dir = tempfile::tempdir().unwrap();
    let wt_base = tempfile::tempdir().unwrap();
    init_git_repo(repo_dir.path());
    let names_file = write_names_file(home.path());

    Command::new(cargo_bin("quorum"))
        .env("QUORUM_HOME", home.path())
        .env("QUORUM_REPO", "test/repo")
        .arg("init")
        .status()
        .unwrap();

    let author = "OrigWorker";
    let pr = 1;
    let task_id = seed_in_review_task(home.path(), author, pr);
    create_pr_branch(repo_dir.path(), author, task_id);
    let db_path = home
        .path()
        .join("repos")
        .join("test__repo")
        .join("quorum.db");
    let prompt_log = home.path().join("inline-remediation-prompts.jsonl");
    let feedback = "preserve this inline remediation feedback";

    let mut handle = ServeHandle::start_with_env(
        home.path(),
        repo_dir.path(),
        wt_base.path(),
        &names_file,
        "true",
        &[],
        &[(
            "FAKE_AGENT_PROMPT_LOG".into(),
            prompt_log.to_string_lossy().to_string(),
        )],
    );
    assert!(
        handle.wait_for("spawning reviewer", 30),
        "reviewer not provisioned: {:?}",
        handle.lines
    );
    let reviewer_name = handle.extract_agent_name("spawning reviewer ").unwrap();
    assert!(
        handle.wait_for("result", 15),
        "reviewer result not seen: {:?}",
        handle.lines
    );

    let dependency;
    {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs() as i64;
        let mut conn = quorum_core::db::open(&db_path).unwrap();
        dependency = quorum_core::tasks::create(
            &mut conn,
            "owner",
            "pending dependency",
            None,
            0,
            None,
            None,
            None,
            None,
            now,
        )
        .unwrap();
        conn.execute(
            "UPDATE tasks SET depends_on=?2 WHERE id=?1",
            rusqlite::params![task_id, format!("[{dependency}]")],
        )
        .unwrap();
    }

    quorum_done(
        home.path(),
        &[
            "--agent",
            &reviewer_name,
            "--pr",
            &pr.to_string(),
            "--verdict",
            "changes",
            "--blocking",
            "1",
            "--feedback",
            feedback,
        ],
    );
    assert!(
        handle.wait_for("remediation: retained blocked retry", 15),
        "inline clean negative did not retain retry intent: {:?}",
        handle.lines
    );

    {
        let mut conn = quorum_core::db::open(&db_path).unwrap();
        let task = quorum_core::tasks::get(&conn, task_id).unwrap().unwrap();
        assert_eq!(task.status, "rework");
        let refs: serde_json::Value = serde_json::from_str(task.refs.as_deref().unwrap()).unwrap();
        assert_eq!(refs["daemon_rework_retry_requested"], true);
        assert_eq!(refs["remediation_feedback"], feedback);

        // Age the task beyond grace and exercise the guarded claim's
        // sweep-on-write. The durable intent must keep it in rework.
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs() as i64;
        conn.execute(
            "UPDATE tasks SET updated_at=?2 WHERE id=?1",
            rusqlite::params![
                task_id,
                now - quorum_core::sweep::REWORK_PROVISIONING_GRACE_SECS - 1
            ],
        )
        .unwrap();
        assert!(quorum_core::tasks::claim_remediation_rework(
            &mut conn,
            "test-remediation",
            task_id,
            3600,
            now,
        )
        .unwrap()
        .is_none());
        assert_eq!(
            quorum_core::tasks::get(&conn, task_id)
                .unwrap()
                .unwrap()
                .status,
            "rework"
        );
    }

    {
        let conn = quorum_core::db::open(&db_path).unwrap();
        conn.execute(
            "UPDATE tasks SET status='done' WHERE id=?1",
            rusqlite::params![dependency],
        )
        .unwrap();
    }
    assert!(
        handle.wait_for("durable remediation retry: provisioning task", 15),
        "resolved dependency did not use durable retry: {:?}",
        handle.lines
    );
    assert!(
        handle.wait_for("spawning remediation worker", 15),
        "durable retry did not provision remediation: {:?}",
        handle.lines
    );
    assert!(
        handle.wait_for("result", 15),
        "remediation worker did not receive its turn: {:?}",
        handle.lines
    );
    let prompts = std::fs::read_to_string(&prompt_log).unwrap();
    assert!(
        prompts.contains(feedback),
        "replacement worker must receive preserved feedback: {prompts}"
    );
    handle.sigkill();
}

/// Terminal dependency cascading must retain inline verdict feedback so an
/// explicit owner retry can resume the same remediation after resolution.
#[test]
fn terminal_dependency_retry_preserves_inline_remediation_feedback() {
    let home = tempfile::tempdir().unwrap();
    let repo_dir = tempfile::tempdir().unwrap();
    let wt_base = tempfile::tempdir().unwrap();
    init_git_repo(repo_dir.path());
    let names_file = write_names_file(home.path());

    Command::new(cargo_bin("quorum"))
        .env("QUORUM_HOME", home.path())
        .env("QUORUM_REPO", "test/repo")
        .arg("init")
        .status()
        .unwrap();

    let author = "OrigWorker";
    let pr = 1;
    let task_id = seed_in_review_task(home.path(), author, pr);
    create_pr_branch(repo_dir.path(), author, task_id);
    let db_path = home
        .path()
        .join("repos")
        .join("test__repo")
        .join("quorum.db");
    let prompt_log = home
        .path()
        .join("terminal-inline-remediation-prompts.jsonl");
    let feedback = "preserve feedback across terminal dependency park";

    let mut handle = ServeHandle::start_with_env(
        home.path(),
        repo_dir.path(),
        wt_base.path(),
        &names_file,
        "true",
        &[],
        &[(
            "FAKE_AGENT_PROMPT_LOG".into(),
            prompt_log.to_string_lossy().to_string(),
        )],
    );
    assert!(
        handle.wait_for("spawning reviewer", 30),
        "reviewer not provisioned: {:?}",
        handle.lines
    );
    let reviewer_name = handle.extract_agent_name("spawning reviewer ").unwrap();
    assert!(
        handle.wait_for("result", 15),
        "reviewer result not seen: {:?}",
        handle.lines
    );

    let dependency;
    {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs() as i64;
        let mut conn = quorum_core::db::open(&db_path).unwrap();
        dependency = quorum_core::tasks::create(
            &mut conn,
            "owner",
            "cancelled dependency",
            None,
            0,
            None,
            None,
            None,
            None,
            now,
        )
        .unwrap();
        conn.execute(
            "UPDATE tasks SET status='cancelled' WHERE id=?1",
            rusqlite::params![dependency],
        )
        .unwrap();
        conn.execute(
            "UPDATE tasks SET depends_on=?2 WHERE id=?1",
            rusqlite::params![task_id, format!("[{dependency}]")],
        )
        .unwrap();
    }

    quorum_done(
        home.path(),
        &[
            "--agent",
            &reviewer_name,
            "--pr",
            &pr.to_string(),
            "--verdict",
            "changes",
            "--blocking",
            "1",
            "--feedback",
            feedback,
        ],
    );
    assert!(
        handle.wait_for("remediation: claim lost for task", 15),
        "terminal dependency did not gate inline remediation: {:?}",
        handle.lines
    );
    {
        let conn = quorum_core::db::open(&db_path).unwrap();
        let task = quorum_core::tasks::get(&conn, task_id).unwrap().unwrap();
        assert_eq!(task.status, "failed");
        let refs: serde_json::Value = serde_json::from_str(task.refs.as_deref().unwrap()).unwrap();
        assert_eq!(refs["daemon_parked"], true);
        assert_eq!(refs["daemon_resume_status"], "rework");
        assert_eq!(refs["remediation_feedback"], feedback);
    }

    {
        let conn = quorum_core::db::open(&db_path).unwrap();
        conn.execute(
            "UPDATE tasks SET status='done' WHERE id=?1",
            rusqlite::params![dependency],
        )
        .unwrap();
    }
    let retry = Command::new(cargo_bin("quorum"))
        .env("QUORUM_HOME", home.path())
        .env("QUORUM_REPO", "test/repo")
        .args([
            "task-retry",
            "--task-id",
            &task_id.to_string(),
            "--by",
            "owner",
        ])
        .output()
        .unwrap();
    assert!(
        retry.status.success(),
        "task-retry failed: {}",
        String::from_utf8_lossy(&retry.stderr)
    );
    assert!(
        handle.wait_for("durable remediation retry: provisioning task", 15),
        "owner retry did not use durable remediation: {:?}",
        handle.lines
    );
    assert!(
        handle.wait_for("spawning remediation worker", 15),
        "owner retry did not provision remediation: {:?}",
        handle.lines
    );
    assert!(
        handle.wait_for("result", 15),
        "remediation worker did not receive its turn: {:?}",
        handle.lines
    );
    let prompts = std::fs::read_to_string(&prompt_log).unwrap();
    assert!(
        prompts.contains(feedback),
        "replacement worker must receive preserved feedback: {prompts}"
    );
    handle.sigkill();
}

/// An owner-requested remediation retry must retain its rework identity while
/// waiting beyond the provisioning grace for a dependency to complete.
#[test]
fn pending_dependency_preserves_owner_requested_remediation_retry() {
    let home = tempfile::tempdir().unwrap();
    let repo_dir = tempfile::tempdir().unwrap();
    let wt_base = tempfile::tempdir().unwrap();
    init_git_repo(repo_dir.path());
    let names_file = write_names_file(home.path());

    Command::new(cargo_bin("quorum"))
        .env("QUORUM_HOME", home.path())
        .env("QUORUM_REPO", "test/repo")
        .arg("init")
        .status()
        .unwrap();

    let author = "OrigWorker";
    let pr = 1;
    let task_id = seed_in_review_task(home.path(), author, pr);
    create_pr_branch(repo_dir.path(), author, task_id);
    let db_path = home
        .path()
        .join("repos")
        .join("test__repo")
        .join("quorum.db");
    let prompt_log = home.path().join("remediation-prompts.jsonl");
    let feedback = "preserved remediation feedback after dependency wait";
    let dependency;
    {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs() as i64;
        let mut conn = quorum_core::db::open(&db_path).unwrap();
        dependency = quorum_core::tasks::create(
            &mut conn,
            "owner",
            "pending dependency",
            None,
            0,
            None,
            None,
            None,
            None,
            now,
        )
        .unwrap();
        conn.execute(
            "UPDATE tasks SET depends_on=?2, status='rework' WHERE id=?1",
            rusqlite::params![task_id, format!("[{dependency}]")],
        )
        .unwrap();
        quorum_core::tasks::set_remediation_feedback(&conn, task_id, feedback, now).unwrap();
        quorum_core::tasks::park(
            &mut conn,
            task_id,
            "previous remediation provisioning failed",
            "rework",
            now,
        )
        .unwrap()
        .expect("rework task must park before owner retry");
        let retried = quorum_core::tasks::retry_parked(&mut conn, task_id, "owner", true, now + 1)
            .unwrap()
            .expect("owner retry must restore rework");
        assert_eq!(retried.status, "rework");
        assert!(!retried.ready, "pending dependency must gate the retry");
        conn.execute(
            "UPDATE tasks SET updated_at=?2 WHERE id=?1",
            rusqlite::params![
                task_id,
                now - quorum_core::sweep::REWORK_PROVISIONING_GRACE_SECS - 1
            ],
        )
        .unwrap();
    }

    let mut handle = ServeHandle::start_with_env(
        home.path(),
        repo_dir.path(),
        wt_base.path(),
        &names_file,
        "true",
        &[],
        &[(
            "FAKE_AGENT_PROMPT_LOG".into(),
            prompt_log.to_string_lossy().to_string(),
        )],
    );
    assert!(
        handle.wait_for("serving (cap=1)", 15),
        "daemon did not start: {:?}",
        handle.lines
    );
    // The dedicated retry reconciler must leave the retained retry untouched
    // while its dependency is unresolved. In particular, it must not spend a
    // remediation provisioning round-trip only to lose the claim.
    std::thread::sleep(Duration::from_secs(2));
    handle.drain_pending_lines();
    assert!(
        !handle.lines.iter().any(|line| {
            line.contains("durable remediation retry: provisioning task")
                || line.contains("remediation: claim lost for task")
        }),
        "dependency-gated retry must not provision or attempt a claim: {:?}",
        handle.lines
    );

    {
        let conn = quorum_core::db::open(&db_path).unwrap();
        let task = quorum_core::tasks::get(&conn, task_id).unwrap().unwrap();
        assert_eq!(task.status, "rework", "pending retry must outlive grace");
        let refs: serde_json::Value = serde_json::from_str(task.refs.as_deref().unwrap()).unwrap();
        assert_eq!(refs["daemon_rework_retry_requested"], true);
        assert_eq!(refs["remediation_feedback"], feedback);
    }

    {
        let conn = quorum_core::db::open(&db_path).unwrap();
        conn.execute(
            "UPDATE tasks SET status='done' WHERE id=?1",
            rusqlite::params![dependency],
        )
        .unwrap();
    }
    assert!(
        handle.wait_for("durable remediation retry: provisioning task", 15),
        "resolved dependency did not return to the dedicated retry reconciler: {:?}",
        handle.lines
    );
    assert!(
        handle.wait_for("spawning remediation worker", 15),
        "dedicated retry did not provision remediation: {:?}",
        handle.lines
    );
    assert!(
        handle.wait_for("result", 15),
        "remediation worker did not receive its rework turn: {:?}",
        handle.lines
    );
    let prompts = std::fs::read_to_string(&prompt_log).unwrap();
    assert!(
        prompts.contains(feedback),
        "replacement worker must receive preserved remediation feedback: {prompts}"
    );
    handle.sigkill();
}

/// Regression: a failed remediation provisioning attempt must not overwrite
/// the original managed worker identity. When GitHub is unavailable on the
/// later attempt and no PR target was persisted, remediation must fetch the
/// original PR branch rather than a branch derived from the first remediation
/// agent name.
#[test]
fn remediation_retry_fetches_original_branch_when_github_is_unavailable() {
    let home = tempfile::tempdir().unwrap();
    let repo_dir = tempfile::tempdir().unwrap();
    let wt_base = tempfile::tempdir().unwrap();
    init_git_repo(repo_dir.path());
    let names_file = write_names_file(home.path());

    Command::new(cargo_bin("quorum"))
        .env("QUORUM_HOME", home.path())
        .env("QUORUM_REPO", "test/repo")
        .arg("init")
        .status()
        .unwrap();

    let author = "OrigWorker";
    let first_remediation = "FirstRemediation";
    let pr = 1;
    let task_id = seed_in_review_task(home.path(), author, pr);
    create_pr_branch(repo_dir.path(), author, task_id);
    stage_failed_ci_remediation(home.path(), repo_dir.path(), task_id, pr);

    // Model a first provision attempt that acquired then released its lease.
    // The second, durable CI remediation must still derive the PR branch from
    // OrigWorker, not from FirstRemediation.
    let db_path = home
        .path()
        .join("repos")
        .join("test__repo")
        .join("quorum.db");
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64;
    let mut conn = quorum_core::db::open(&db_path).unwrap();
    assert!(
        quorum_core::pr_targets::get(&conn, task_id, pr)
            .unwrap()
            .is_none(),
        "test requires no persisted authoritative PR target"
    );
    quorum_core::tasks::claim_remediation_rework(&mut conn, first_remediation, task_id, 3600, now)
        .unwrap()
        .expect("first remediation claim");
    quorum_core::tasks::release_remediation_lease(&mut conn, first_remediation, task_id, now + 1)
        .unwrap();
    let task = quorum_core::tasks::get(&conn, task_id).unwrap().unwrap();
    assert_eq!(task.author.as_deref(), Some(author));
    drop(conn);

    let path = gh_unavailable_path(home.path());
    let mut handle = ServeHandle::start_with_env(
        home.path(),
        repo_dir.path(),
        wt_base.path(),
        &names_file,
        "true",
        &[],
        &[("PATH".into(), path)],
    );
    assert!(
        handle.wait_for("preserving exact CI remediation", 15),
        "retry did not enter durable remediation: {:?}",
        handle.lines
    );
    assert!(
        handle.wait_for("spawning remediation worker", 15),
        "retry did not spawn remediation with GitHub unavailable: {:?}",
        handle.lines
    );
    let agent = handle
        .extract_agent_name("spawning remediation worker ")
        .expect("remediation agent name");
    assert!(
        handle.wait_for("spawned for task", 15),
        "retry did not finish provisioning: {:?}",
        handle.lines
    );

    let expected_branch = format!("daemon/{}-t{task_id}", author.to_lowercase());
    let wrong_branch = format!("daemon/{}-t{task_id}", first_remediation.to_lowercase());
    let expected_ref = format!("refs/remotes/origin/{expected_branch}");
    assert!(
        Command::new("git")
            .args([
                "-C",
                &repo_dir.path().to_string_lossy(),
                "show-ref",
                "--verify",
                "--quiet",
                &expected_ref,
            ])
            .status()
            .unwrap()
            .success(),
        "offline retry must fetch the original managed PR branch"
    );

    let wt_path = wt_base.path().join(format!("{agent}-t{task_id}"));
    let worktree = Command::new("git")
        .args([
            "-C",
            &wt_path.to_string_lossy(),
            "rev-parse",
            "--is-inside-work-tree",
        ])
        .output()
        .unwrap();
    assert!(
        worktree.status.success(),
        "remediation worktree is unavailable"
    );

    // Negative: the first remediation agent has no managed PR branch, and an
    // offline retry must not invent or fetch one under that agent's name.
    let wrong_ref = format!("refs/remotes/origin/{wrong_branch}");
    assert!(
        !Command::new("git")
            .args([
                "-C",
                &repo_dir.path().to_string_lossy(),
                "show-ref",
                "--verify",
                "--quiet",
                &wrong_ref,
            ])
            .status()
            .unwrap()
            .success(),
        "offline retry must not fetch the prior remediation agent branch"
    );

    handle.sigkill();
}

/// Regression for #270: a creator may cancel after the remediation claim
/// commits while the bounded PR lookup is still in flight. The post-lookup DB
/// guard must observe the terminal transition and stop before any provisioning
/// state, worktree, capability, run, process, park, or notification is created.
#[test]
fn cancellation_after_remediation_claim_prevents_provisioning() {
    let home = tempfile::tempdir().unwrap();
    let repo_dir = tempfile::tempdir().unwrap();
    let wt_base = tempfile::tempdir().unwrap();
    let gh_block = tempfile::tempdir().unwrap();
    let release_fifo = gh_block.path().join("release");
    let release_fifo_c = CString::new(release_fifo.as_os_str().as_bytes()).unwrap();
    assert_eq!(
        unsafe { libc::mkfifo(release_fifo_c.as_ptr(), 0o600) },
        0,
        "create gh release FIFO: {}",
        std::io::Error::last_os_error()
    );
    // Retain both ends before the daemon starts so releasing cannot block on
    // opening a writer if the bounded gh child exits after publishing started.
    let mut release_handle = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(&release_fifo)
        .expect("open retained gh release FIFO handle");
    init_git_repo(repo_dir.path());
    let names_file = write_names_file(home.path());

    Command::new(cargo_bin("quorum"))
        .env("QUORUM_HOME", home.path())
        .env("QUORUM_REPO", "test/repo")
        .arg("init")
        .status()
        .unwrap();

    let author = "OrigWorker";
    let creator = "test";
    let pr = 1;
    let task_id = seed_in_review_task(home.path(), author, pr);
    create_pr_branch(repo_dir.path(), author, task_id);
    stage_failed_ci_remediation(home.path(), repo_dir.path(), task_id, pr);

    let db_path = home.path().join("repos/test__repo/quorum.db");
    let baseline = {
        let conn = quorum_core::db::open(&db_path).unwrap();
        let event_count: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM events WHERE subject=?1",
                [format!("task#{task_id}")],
                |row| row.get(0),
            )
            .unwrap();
        let note_count: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM task_notes WHERE task_id=?1",
                [task_id],
                |row| row.get(0),
            )
            .unwrap();
        let message_count: i64 = conn
            .query_row("SELECT COUNT(*) FROM messages", [], |row| row.get(0))
            .unwrap();
        let task_message_count: i64 = conn
            .query_row("SELECT COUNT(*) FROM task_messages", [], |row| row.get(0))
            .unwrap();
        (event_count, note_count, message_count, task_message_count)
    };

    let mut handle = ServeHandle::start_with_env(
        home.path(),
        repo_dir.path(),
        wt_base.path(),
        &names_file,
        "true",
        &[],
        &[(
            "QUORUM_TEST_GH_BLOCK_DIR".into(),
            gh_block.path().to_string_lossy().into_owned(),
        )],
    );

    let lookup_started = gh_block.path().join("started");
    handle.wait_until("remediation PR lookup to start", 15, || {
        lookup_started.exists()
    });

    let claimed_agent: String = {
        let conn = quorum_core::db::open(&db_path).unwrap();
        let status: String = conn
            .query_row("SELECT status FROM tasks WHERE id=?1", [task_id], |row| {
                row.get(0)
            })
            .unwrap();
        assert_eq!(status, "rework", "lookup must be blocked after the claim");
        conn.query_row(
            "SELECT holder FROM claims
             WHERE target=?1 AND active=1 AND expires_at > unixepoch()",
            [format!("task#{task_id}")],
            |row| row.get(0),
        )
        .expect("remediation lookup must hold a live claim")
    };

    let task_id_arg = task_id.to_string();
    let cancelled = Command::new(cargo_bin("quorum"))
        .env("QUORUM_HOME", home.path())
        .env("QUORUM_REPO", "test/repo")
        .env_remove("QUORUM_AGENT")
        .env_remove("QUORUM_RUN_ID")
        .env_remove("QUORUM_AGENT_ENDPOINT")
        .args([
            "task-update",
            "--task-id",
            &task_id_arg,
            "--agent",
            creator,
            "--status",
            "cancelled",
        ])
        .output()
        .unwrap();
    assert!(
        cancelled.status.success(),
        "creator cancellation failed: {}",
        String::from_utf8_lossy(&cancelled.stderr)
    );

    release_handle.write_all(b"release\n").unwrap();
    assert!(
        handle.wait_for("claim lost after PR lookup", 15),
        "post-lookup claim loss was not observed: {:?}",
        handle.lines
    );
    handle.terminate_and_drain();

    assert!(
        handle
            .lines
            .iter()
            .all(|line| !line.contains("spawning remediation worker")),
        "cancelled task reached worker provisioning: {:?}",
        handle.lines
    );
    assert!(
        handle.lines.iter().all(|line| !line.contains("PARKED:")),
        "clean post-lookup claim loss must not re-park: {:?}",
        handle.lines
    );
    assert_eq!(
        std::fs::read_dir(wt_base.path()).unwrap().count(),
        0,
        "no remediation worktree may be provisioned"
    );

    let conn = quorum_core::db::open(&db_path).unwrap();
    let task = quorum_core::tasks::get(&conn, task_id).unwrap().unwrap();
    assert_eq!(task.status, "cancelled");
    let refs: serde_json::Value = serde_json::from_str(task.refs.as_deref().unwrap()).unwrap();
    assert_ne!(refs["daemon_parked"], serde_json::Value::Bool(true));

    let active_claims: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM claims WHERE target=?1 AND active=1",
            [format!("task#{task_id}")],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(active_claims, 0, "cancellation must revoke the claim");
    let remediation_claims: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM events
             WHERE subject=?1 AND kind='task_claimed' AND body LIKE '%(remediation)%'",
            [format!("task#{task_id}")],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(remediation_claims, 1, "one guarded claim should commit");
    let cancellations: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM events WHERE subject=?1 AND kind='task_cancelled'",
            [format!("task#{task_id}")],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(cancellations, 1);
    let recovered_intents: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM events
             WHERE subject=?1 AND kind='ci_remediation_recovered'",
            [format!("task#{task_id}")],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(recovered_intents, 1, "durable intent recovers once");
    let event_count: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM events WHERE subject=?1",
            [format!("task#{task_id}")],
            |row| row.get(0),
        )
        .unwrap();
    let event_kinds = conn
        .prepare("SELECT kind FROM events WHERE subject=?1 ORDER BY seq")
        .unwrap()
        .query_map([format!("task#{task_id}")], |row| row.get::<_, String>(0))
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    assert_eq!(
        event_count,
        baseline.0 + 3,
        "only intent recovery, claim, and cancellation may add task events: {event_kinds:?}"
    );
    let note_count: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM task_notes WHERE task_id=?1",
            [task_id],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(
        note_count, baseline.1,
        "claim loss must not add a park note"
    );
    let message_count: i64 = conn
        .query_row("SELECT COUNT(*) FROM messages", [], |row| row.get(0))
        .unwrap();
    assert_eq!(
        message_count, baseline.2,
        "claim loss must not send a creator alert"
    );
    let task_message_count: i64 = conn
        .query_row("SELECT COUNT(*) FROM task_messages", [], |row| row.get(0))
        .unwrap();
    assert_eq!(
        task_message_count, baseline.3,
        "claim loss must not enqueue a task message"
    );
    let agent_runs: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM agent_runs WHERE task_id=?1",
            [task_id],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(agent_runs, 0, "no remediation run may be recorded");
    let journal_rows: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM journal WHERE task_id=?1",
            [task_id],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(journal_rows, 0, "no remediation journal row may be written");
    let capabilities: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM run_capabilities WHERE task_id=?1",
            [task_id],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(capabilities, 0, "no remediation capability may be issued");
    assert!(
        conn.query_row(
            "SELECT COUNT(*) FROM events
             WHERE subject=?1 AND kind='remediation_lease_released'",
            [format!("task#{task_id}")],
            |row| row.get::<_, i64>(0),
        )
        .unwrap()
            == 0,
        "cancelled claim loss must not emit a redundant lease-release event"
    );

    assert!(
        !claimed_agent.is_empty(),
        "the committed remediation holder must be observable"
    );
}

/// A fork PR head names a branch in the fork, not in origin, and the daemon
/// holds no fork credentials. Remediation must park instead of provisioning a
/// worktree aimed at a same-named origin branch.
#[test]
fn fork_pr_remediation_parks_without_configuring_origin_upstream() {
    let home = tempfile::tempdir().unwrap();
    let repo_dir = tempfile::tempdir().unwrap();
    let wt_base = tempfile::tempdir().unwrap();
    init_git_repo(repo_dir.path());
    let names_file = write_names_file(home.path());

    Command::new(cargo_bin("quorum"))
        .env("QUORUM_HOME", home.path())
        .env("QUORUM_REPO", "test/repo")
        .arg("init")
        .status()
        .unwrap();

    let author = "ForkAuthor";
    let pr: i64 = 1;
    let task_id = seed_in_review_task(home.path(), author, pr);
    // The branch exists locally and on origin, so a collision is NOT the
    // reason provisioning must fail — the fork guard is.
    create_pr_branch(repo_dir.path(), author, task_id);
    let head_sha = stage_failed_ci_remediation(home.path(), repo_dir.path(), task_id, pr);
    {
        let db_path = home
            .path()
            .join("repos")
            .join("test__repo")
            .join("quorum.db");
        let mut conn = quorum_core::db::open(&db_path).unwrap();
        // A fork PR whose head ref collides with a base-repo branch name.
        quorum_core::pr_targets::upsert(&mut conn, task_id, pr, "main", &head_sha, true).unwrap();
    }

    let mut handle = ServeHandle::start(
        home.path(),
        repo_dir.path(),
        wt_base.path(),
        &names_file,
        "true",
        &[],
    );
    assert!(
        handle.wait_for("fork PR: no pushable remote", 20),
        "fork remediation was not refused. Lines: {:?}",
        handle.lines
    );
    assert!(
        handle.wait_for("PARKED", 20),
        "refused fork remediation did not park. Lines: {:?}",
        handle.lines
    );
    handle.terminate_and_drain();

    let db_path = home
        .path()
        .join("repos")
        .join("test__repo")
        .join("quorum.db");
    let conn = quorum_core::db::open(&db_path).unwrap();
    let task = quorum_core::tasks::get(&conn, task_id).unwrap().unwrap();
    assert_eq!(task.status, "failed", "fork remediation must park the task");
    let active_claims: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM claims WHERE target=?1 AND active=1",
            rusqlite::params![format!("task:{task_id}")],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(active_claims, 0, "parking releases the remediation claim");
    drop(conn);

    // Nothing was configured to push at origin, and no worktree survives.
    let upstream = Command::new("git")
        .args([
            "-C",
            &repo_dir.path().to_string_lossy(),
            "config",
            "--get-regexp",
            "^branch\\.remediation/",
        ])
        .output()
        .unwrap();
    assert!(
        !upstream.status.success(),
        "fork remediation must not configure an origin upstream: {}",
        String::from_utf8_lossy(&upstream.stdout)
    );
    assert_eq!(
        std::fs::read_dir(wt_base.path()).unwrap().count(),
        0,
        "fork remediation must not leave a worktree behind"
    );
}

#[test]
fn repeated_ci_remediation_provision_failure_parks_without_open_fallback() {
    let home = tempfile::tempdir().unwrap();
    let repo_dir = tempfile::tempdir().unwrap();
    let wt_base = tempfile::tempdir().unwrap();
    init_git_repo(repo_dir.path());
    let names_file = write_names_file(home.path());

    Command::new(cargo_bin("quorum"))
        .env("QUORUM_HOME", home.path())
        .env("QUORUM_REPO", "test/repo")
        .arg("init")
        .status()
        .unwrap();
    let author = "MissingBranchWorker";
    let pr = 1;
    let task_id = seed_in_review_task(home.path(), author, pr);
    let staged_head = stage_failed_ci_remediation(home.path(), repo_dir.path(), task_id, pr);
    // Deliberately do not create the expected PR branch: provisioning must
    // fail repeatedly, remain same-PR rework, then park loudly.

    let mut handle = ServeHandle::start(
        home.path(),
        repo_dir.path(),
        wt_base.path(),
        &names_file,
        "true",
        &[],
    );
    assert!(
        handle.wait_for("CI remediation provision strike 3/3", 20),
        "bounded provision failures not observed: {:?}",
        handle.lines
    );
    assert!(
        handle.wait_for("PARKED", 10),
        "exhausted CI remediation did not park loudly: {:?}",
        handle.lines
    );
    handle.terminate_and_drain();
    assert!(
        !handle
            .lines
            .iter()
            .any(|line| line.contains("spawning agent")),
        "failed remediation must not fall through to a generic worker: {:?}",
        handle.lines
    );

    let db_path = home
        .path()
        .join("repos")
        .join("test__repo")
        .join("quorum.db");
    let conn = quorum_core::db::open(&db_path).unwrap();
    let task = quorum_core::tasks::get(&conn, task_id).unwrap().unwrap();
    assert_eq!(task.status, "failed", "parked task must not become open");
    let intent = quorum_core::tasks::ci_remediation_intent(task.refs.as_deref())
        .unwrap()
        .unwrap();
    assert_eq!(intent.pr, pr);
    assert_eq!(intent.head_sha, staged_head);
    assert_eq!(intent.attempts, 3);
}

/// #175: Remediation worker submits → same PR returns to review.
#[test]
fn remediation_worker_resubmits_same_pr() {
    let home = tempfile::tempdir().unwrap();
    let repo_dir = tempfile::tempdir().unwrap();
    let wt_base = tempfile::tempdir().unwrap();

    init_git_repo(repo_dir.path());
    let names_file = write_names_file(home.path());

    Command::new(cargo_bin("quorum"))
        .env("QUORUM_HOME", home.path())
        .env("QUORUM_REPO", "test/repo")
        .arg("init")
        .status()
        .unwrap();

    let author = "OrigWorker";
    let pr: i64 = 1;
    let task_id = seed_in_review_task(home.path(), author, pr);
    create_pr_branch(repo_dir.path(), author, task_id);
    let head_sha = String::from_utf8(
        Command::new("git")
            .args([
                "-C",
                &repo_dir.path().to_string_lossy(),
                "rev-parse",
                "HEAD",
            ])
            .output()
            .unwrap()
            .stdout,
    )
    .unwrap();
    {
        let mut conn =
            quorum_core::db::open(&home.path().join("repos/test__repo/quorum.db")).unwrap();
        let branch = format!("daemon/{}-t{}", author.to_lowercase(), task_id);
        quorum_core::pr_targets::upsert(&mut conn, task_id, pr, &branch, head_sha.trim(), false)
            .unwrap();
    }

    // Reviewer gives changes verdict directly (no merge-checks path).
    let mut handle = ServeHandle::start(
        home.path(),
        repo_dir.path(),
        wt_base.path(),
        &names_file,
        "true",
        &[],
    );

    assert!(
        handle.wait_for("recovery: complete", 15),
        "recovery did not complete. Lines: {:?}",
        handle.lines
    );

    assert!(
        handle.wait_for("spawning reviewer", 30),
        "reviewer not provisioned. Lines: {:?}",
        handle.lines
    );
    let reviewer_name = handle.extract_agent_name("spawning reviewer ").unwrap();

    assert!(
        handle.wait_for("result", 15),
        "reviewer result not seen. Lines: {:?}",
        handle.lines
    );

    // Reviewer returns changes verdict → rework → no worker → remediation.
    quorum_done(
        home.path(),
        &[
            "--agent",
            &reviewer_name,
            "--pr",
            &pr.to_string(),
            "--verdict",
            "changes",
            "--blocking",
            "2",
            "--feedback",
            "Fix the error handling in main.rs",
        ],
    );

    assert!(
        handle.wait_for("spawning remediation worker", 15),
        "remediation worker was not spawned. Lines: {:?}",
        handle.lines
    );

    // Remediation worker gets spawned, completes, submits same PR.
    assert!(
        handle.wait_for("remediation worker", 15),
        "remediation worker log not seen. Lines: {:?}",
        handle.lines
    );
    let remediation_name = handle
        .extract_agent_name("remediation worker ")
        .expect("could not extract remediation worker name");
    let remediation_name = remediation_name
        .split_whitespace()
        .next()
        .unwrap()
        .to_string();

    // Regression: a turn-oriented reviewer exits after its accepted changes
    // verdict. Once remediation owns the rework phase, that exit must not fire
    // reviewer AgentFailed and reopen the task.
    let db_path = home.path().join("repos/test__repo/quorum.db");
    let conn = quorum_core::db::open(&db_path).unwrap();
    let reviewer_pid: i32 = conn
        .query_row(
            "SELECT pid FROM journal WHERE agent=?1",
            [&reviewer_name],
            |row| row.get(0),
        )
        .unwrap();
    drop(conn);
    let kill_result = unsafe { libc::kill(reviewer_pid, libc::SIGKILL) };
    assert_eq!(
        kill_result,
        0,
        "failed to SIGKILL reviewer pid {reviewer_pid}: {}",
        std::io::Error::last_os_error()
    );
    assert!(
        handle.wait_for(&format!("reviewer {reviewer_name} process exited"), 15),
        "reviewer process exit not observed. Lines: {:?}",
        handle.lines
    );
    assert!(
        handle.wait_for("exited after recorded verdict", 15),
        "reviewer exit was not treated as teardown-only. Lines: {:?}",
        handle.lines
    );
    let conn = quorum_core::db::open(&db_path).unwrap();
    let task = quorum_core::tasks::get(&conn, task_id).unwrap().unwrap();
    assert_eq!(task.status, "rework");
    assert_eq!(task.assignee.as_deref(), Some(remediation_name.as_str()));
    let remediation_runs: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM agent_runs
             WHERE task_id=?1 AND role='worker' AND agent_name=?2",
            rusqlite::params![task_id, remediation_name],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(remediation_runs, 1, "must not spawn duplicate remediation");
    let reviewer_runs: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM agent_runs
             WHERE task_id=?1 AND role='reviewer'",
            [task_id],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(
        reviewer_runs, 1,
        "rework must not spawn a second reviewer before remediation resubmits"
    );
    drop(conn);

    let remediation_result_seen = handle
        .lines
        .iter()
        .any(|line| line.contains(&format!("worker {remediation_name} result")))
        || handle.wait_for(&format!("worker {remediation_name} result"), 15);
    assert!(
        remediation_result_seen,
        "remediation result not seen. Lines: {:?}",
        handle.lines
    );

    // Remediation worker commits and signals; the daemon updates the same PR.
    quorum_done(home.path(), &["--agent", &remediation_name]);

    // Task should transition back to in-review (rework pushed).
    assert!(
        handle.wait_for("ready for review", 15),
        "PR not returned to review after remediation submit. Lines: {:?}",
        handle.lines
    );

    handle.sigkill();
}

/// #175 negative: pending/timed-out CI does NOT spawn a remediation worker.
#[test]
fn pending_checks_no_remediation() {
    let home = tempfile::tempdir().unwrap();
    let repo_dir = tempfile::tempdir().unwrap();
    let wt_base = tempfile::tempdir().unwrap();

    init_git_repo(repo_dir.path());
    let names_file = write_names_file(home.path());
    let checks_state = home.path().join("pending_checks_state");
    std::fs::write(&checks_state, "ready").unwrap();
    let checks_cmd = format!("cat {}", checks_state.to_string_lossy());

    Command::new(cargo_bin("quorum"))
        .env("QUORUM_HOME", home.path())
        .env("QUORUM_REPO", "test/repo")
        .arg("init")
        .status()
        .unwrap();

    let author = "OrigWorker";
    let pr: i64 = 1;
    let task_id = seed_in_review_task(home.path(), author, pr);
    create_pr_branch(repo_dir.path(), author, task_id);

    // Checks always return "pending" → will timeout.
    let mut handle = ServeHandle::start(
        home.path(),
        repo_dir.path(),
        wt_base.path(),
        &names_file,
        "true",
        &[
            "--merge-checks-cmd",
            &checks_cmd,
            "--merge-checks-timeout-secs",
            "2",
            "--merge-checks-poll-secs",
            "30",
        ],
    );

    assert!(
        handle.wait_for("recovery: complete", 15),
        "recovery did not complete. Lines: {:?}",
        handle.lines
    );

    assert!(
        handle.wait_for("spawning reviewer", 30),
        "reviewer not provisioned. Lines: {:?}",
        handle.lines
    );
    let reviewer_name = handle.extract_agent_name("spawning reviewer ").unwrap();

    assert!(
        handle.wait_for("result", 15),
        "reviewer result not seen. Lines: {:?}",
        handle.lines
    );

    quorum_done(
        home.path(),
        &[
            "--agent",
            &reviewer_name,
            "--pr",
            &pr.to_string(),
            "--verdict",
            "approved",
            "--blocking",
            "0",
        ],
    );
    complete_r2_review_after(home.path(), &mut handle, &pr.to_string(), || {
        std::fs::write(&checks_state, "pending").unwrap();
    });

    // Wait for timeout to fire.
    assert!(
        handle.wait_for("timed out", 30) || handle.wait_for("checks timeout", 30),
        "checks timeout not detected. Lines: {:?}",
        handle.lines
    );
    assert!(
        handle.wait_for_count("merge wait:", 2, 15),
        "second pending-CI merge-wait tick not observed. Lines: {:?}",
        handle.lines
    );

    handle.terminate_and_drain();

    // No remediation worker should be spawned for timeout.
    let remediation_spawned = handle
        .lines
        .iter()
        .any(|l| l.contains("spawning remediation worker"));
    assert!(
        !remediation_spawned,
        "remediation worker should NOT be spawned for timed-out CI. Lines: {:?}",
        handle.lines
    );
}

/// #175: rework cap bounds replacement attempts. After cap exhaustion,
/// task goes to failed — no unbounded respawn loop.
#[test]
fn rework_cap_bounds_remediation_attempts() {
    let home = tempfile::tempdir().unwrap();
    let repo_dir = tempfile::tempdir().unwrap();
    let wt_base = tempfile::tempdir().unwrap();

    init_git_repo(repo_dir.path());
    let names_file = write_names_file(home.path());

    Command::new(cargo_bin("quorum"))
        .env("QUORUM_HOME", home.path())
        .env("QUORUM_REPO", "test/repo")
        .arg("init")
        .status()
        .unwrap();

    let author = "OrigWorker";
    let pr: i64 = 1;
    let task_id = seed_in_review_task(home.path(), author, pr);
    create_pr_branch(repo_dir.path(), author, task_id);

    // Set rework_round to the cap directly so the next VerdictChanges
    // exceeds it and transitions to Failed.
    {
        let db_path = home
            .path()
            .join("repos")
            .join("test__repo")
            .join("quorum.db");
        let conn = quorum_core::db::open(&db_path).unwrap();
        conn.execute(
            "UPDATE tasks SET rework_round=?1 WHERE id=?2",
            rusqlite::params![quorum_core::lifecycle::REWORK_CAP, task_id],
        )
        .unwrap();
        let task = quorum_core::tasks::get(&conn, task_id).unwrap().unwrap();
        assert_eq!(
            task.rework_round,
            i64::from(quorum_core::lifecycle::REWORK_CAP)
        );
    }

    let mut handle = ServeHandle::start(
        home.path(),
        repo_dir.path(),
        wt_base.path(),
        &names_file,
        "true",
        &[
            "--merge-checks-cmd",
            "printf 'failed\\nci-lint'",
            "--merge-checks-timeout-secs",
            "10",
            "--merge-checks-poll-secs",
            "30",
        ],
    );

    assert!(
        handle.wait_for("recovery: complete", 15),
        "recovery did not complete. Lines: {:?}",
        handle.lines
    );

    // Checks fail before review, but the rework cap is exhausted: the task
    // fails directly without consuming a reviewer or spawning remediation.
    assert!(
        handle.wait_for("lifecycle: task #1 -> failed", 30),
        "capped pre-review CI failure not seen. Lines: {:?}",
        handle.lines
    );
    assert!(
        !handle
            .lines
            .iter()
            .any(|line| line.contains("spawning reviewer")),
        "capped failed CI must not consume a reviewer. Lines: {:?}",
        handle.lines
    );

    handle.terminate_and_drain();

    let remediation_spawned = handle
        .lines
        .iter()
        .any(|l| l.contains("spawning remediation worker"));
    assert!(
        !remediation_spawned,
        "remediation should NOT be spawned when rework cap is exhausted. Lines: {:?}",
        handle.lines
    );

    // Verify the task transitions to failed (rework cap exceeded path).
    let db_path = home
        .path()
        .join("repos")
        .join("test__repo")
        .join("quorum.db");
    let conn = quorum_core::db::open(&db_path).unwrap();
    let task = quorum_core::tasks::get(&conn, task_id).unwrap().unwrap();
    assert_eq!(
        task.status, "failed",
        "task should be failed after rework cap exhaustion, got: {}",
        task.status
    );
}

/// #270: a production-shaped terminal retry marker set is cleanup-only. It
/// must remain inert across repeated ticks and daemon restart.
#[test]
fn terminal_parked_retry_markers_reconcile_once_without_provisioning() {
    let home = tempfile::tempdir().unwrap();
    let repo_dir = tempfile::tempdir().unwrap();
    let wt_base = tempfile::tempdir().unwrap();
    init_git_repo(repo_dir.path());
    let names_file = write_names_file(home.path());
    Command::new(cargo_bin("quorum"))
        .env("QUORUM_HOME", home.path())
        .env("QUORUM_REPO", "test/repo")
        .arg("init")
        .status()
        .unwrap();

    let db_path = home.path().join("repos/test__repo/quorum.db");
    let exact_261 = serde_json::json!({
        "cx_est": 3,
        "cx_size": "M",
        "cx_ready": true,
        "cx_not_ready_reason": null,
        "cx_by": "integration-test:v2",
        "daemon_parked": true,
        "daemon_parked_reason": "remediation worker provisioning failed for PR #478",
        "daemon_resume_status": "rework",
        "daemon_rework_retry_requested": true,
        "remediation_feedback": "blocking feedback",
        "pr": 478
    });
    let task_ids = {
        let mut conn = quorum_core::db::open(&db_path).unwrap();
        ["failed", "done", "cancelled"].map(|status| {
            let id = quorum_core::tasks::create(
                &mut conn,
                "test",
                &format!("legacy {status} retry"),
                None,
                0,
                None,
                Some(&exact_261.to_string()),
                None,
                None,
                1000,
            )
            .unwrap();
            conn.execute(
                "UPDATE tasks SET status=?2, refs=?3 WHERE id=?1",
                rusqlite::params![id, status, exact_261.to_string()],
            )
            .unwrap();
            id
        })
    };

    // The read-only pre-start audit must expose the latent runnable state.
    let status = Command::new(cargo_bin("quorum"))
        .env("QUORUM_HOME", home.path())
        .env("QUORUM_REPO", "test/repo")
        .args(["status", "--json"])
        .output()
        .unwrap();
    assert!(status.status.success());
    let status_json: serde_json::Value = serde_json::from_slice(&status.stdout).unwrap();
    assert_eq!(
        status_json["alerts"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|alert| alert["body"]
                .as_str()
                .unwrap_or("")
                .contains("runnable daemon retry"))
            .count(),
        3
    );

    let baseline = {
        let conn = quorum_core::db::open(&db_path).unwrap();
        task_ids.map(|id| {
            let events: i64 = conn
                .query_row(
                    "SELECT COUNT(*) FROM events WHERE subject=?1",
                    [format!("task#{id}")],
                    |row| row.get(0),
                )
                .unwrap();
            let notes: i64 = conn
                .query_row(
                    "SELECT COUNT(*) FROM task_notes WHERE task_id=?1",
                    [id],
                    |row| row.get(0),
                )
                .unwrap();
            (events, notes)
        })
    };

    let run_daemon = || {
        ServeHandle::start(
            home.path(),
            repo_dir.path(),
            wt_base.path(),
            &names_file,
            "true",
            &[],
        )
    };
    let mut first = run_daemon();
    assert!(
        first.wait_for("recovery: complete", 15),
        "{:?}",
        first.lines
    );
    assert!(
        first.wait_for_count("reconciled stale terminal remediation retry markers", 3, 15,),
        "{:?}",
        first.lines
    );
    first.terminate_and_drain();
    assert_eq!(
        first
            .lines
            .iter()
            .filter(|line| line.contains("reconciled stale terminal remediation retry markers"))
            .count(),
        3,
        "each row reconciles once: {:?}",
        first.lines
    );
    for forbidden in [
        "auto-retrying daemon-caused remediation park",
        "durable remediation retry: provisioning",
        "remediation: claim failed",
        "PARKED:",
        "notified creator",
    ] {
        assert!(
            first.lines.iter().all(|line| !line.contains(forbidden)),
            "unexpected {forbidden}: {:?}",
            first.lines
        );
    }
    // SIGKILL + immediate restart is Held until stale or cleared (instance-id
    // authority); tests clear the leftover row instead of waiting stale_secs.
    common::clear_daemon_lock(&db_path);
    let mut restarted = run_daemon();
    assert!(
        restarted.wait_for("recovery: complete", 15),
        "{:?}",
        restarted.lines
    );
    // Task updates are consumed in Phase 2. Once this row is consumed, SIGINT
    // can only be acted on between ticks, after Phase 5c has run.
    let tick_witness = {
        let mut conn = quorum_core::db::open(&db_path).unwrap();
        quorum_core::mailbox::append(
            &mut conn,
            &quorum_core::mailbox::MailboxRow {
                agent: "restart-tick-witness".into(),
                kind: quorum_core::mailbox::MailboxKind::TaskUpdate,
                task_id: None,
                pr: None,
                verdict: None,
                feedback: None,
                note: Some("prove restarted tick reached Phase 2".into()),
                to_agent: None,
                payload: None,
            },
        )
        .unwrap()
    };
    restarted.wait_until("restarted tick to consume its mailbox witness", 15, || {
        let conn = quorum_core::db::open(&db_path).unwrap();
        conn.query_row(
            "SELECT consumed_at IS NOT NULL FROM mailbox WHERE id=?1",
            [tick_witness],
            |row| row.get::<_, bool>(0),
        )
        .unwrap()
    });
    assert_eq!(
        unsafe { libc::kill(restarted.child.id() as libc::pid_t, libc::SIGINT) },
        0,
        "signal daemon after witnessed tick: {}",
        std::io::Error::last_os_error()
    );
    assert!(
        restarted.wait_for("shutting down (signal, no in-flight agents)", 15),
        "restart did not finish its witnessed tick before graceful shutdown: {:?}",
        restarted.lines
    );
    restarted.terminate_and_drain();
    assert!(
        restarted
            .lines
            .iter()
            .all(|line| !line.contains("remediation retry")),
        "restart must be inert: {:?}",
        restarted.lines
    );
    let conn = quorum_core::db::open(&db_path).unwrap();
    let messages: i64 = conn
        .query_row("SELECT COUNT(*) FROM messages", [], |row| row.get(0))
        .unwrap();
    assert_eq!(messages, 0, "no persistent alerts or notifications");
    for (index, id) in task_ids.into_iter().enumerate() {
        let task = quorum_core::tasks::get(&conn, id).unwrap().unwrap();
        let refs: serde_json::Value = serde_json::from_str(task.refs.as_deref().unwrap()).unwrap();
        assert!(refs.get("daemon_rework_retry_requested").is_none());
        if task.status == "failed" {
            assert_eq!(refs["daemon_parked"], true);
            assert_eq!(refs["daemon_resume_status"], "rework");
        } else {
            assert!(refs.get("daemon_parked").is_none());
            assert!(refs.get("daemon_resume_status").is_none());
        }
        let claims: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM claims WHERE target=?1 AND active=1",
                [format!("task#{id}")],
                |row| row.get(0),
            )
            .unwrap();
        let runs: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM agent_runs WHERE task_id=?1",
                [id],
                |row| row.get(0),
            )
            .unwrap();
        let events: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM events WHERE subject=?1",
                [format!("task#{id}")],
                |row| row.get(0),
            )
            .unwrap();
        let notes: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM task_notes WHERE task_id=?1",
                [id],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(claims, 0);
        assert_eq!(runs, 0);
        assert_eq!(events, baseline[index].0, "no retry/park events");
        assert_eq!(notes, baseline[index].1 + 1, "one audit note only");
    }
}

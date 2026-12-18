//! Clone-mode reviewer, review-only, and continuation-reviewer workspaces
//! (sandboxed-workspace plan §13), through a real `quorum serve
//! --incomplete-clone-mode` with a `file://` remote, a fake `gh`, and
//! `fake_agent` behind a capturing wrapper.
//!
//! - Each reviewer-family role runs in the exported tree of the verified PR
//!   head: no `.git`, files equal to `ls-tree -r` of the head, the read-only
//!   run environment, and a populated inputs directory. A run that makes its
//!   own repository and commits leaves no bundle, and nothing is pushed.
//! - The journal records the exported SHA, and late verdict recovery uses it
//!   even when the run planted a `.git` naming another commit.
//! - `export-too-large` and `export-unsafe-path` park after exactly one
//!   attempt; an export timeout is retried at most 3 times, then parks.
//!
//! Asserts DB rows (task status and park reason, `reviewer_export_failed`
//! events, `reviewer_provision_attempts`, journal, approvals), not log lines.

mod common;
#[path = "support/hostile_git.rs"]
mod hostile_git;

use common::{wait_until, WaitState};
use hostile_git::*;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::Duration;

const REPO: &str = "test/repo";
const PR: i64 = 42;
const AUTHOR: &str = "Worker";
const REVIEWER: &str = "Reviewer";
const WAIT: Duration = Duration::from_secs(90);

struct ServeGuard(Child);

impl Drop for ServeGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// Which reviewer-family role the seeded task gets.
#[derive(Clone, Copy, Debug)]
enum Role {
    /// A worker-authored task in review.
    Reviewer,
    /// An externally authored review-only task.
    ReviewOnly,
    /// A continuation task (`continue_pr`) in review.
    ContinuationReviewer,
}

/// After capturing its workspace, the agent wrapper either keeps the fake
/// agent alive or makes it commit into the run-made repository and exit.
#[derive(Clone, Copy, PartialEq, Eq)]
enum AgentExit {
    StayAlive,
    CommitAndExit,
}

struct Scene {
    root: tempfile::TempDir,
    home: PathBuf,
    remote: PathBuf,
    repo_dir: PathBuf,
    worktrees: PathBuf,
    /// `main`'s tip.
    base: String,
    /// The PR head.
    head: String,
    /// The PR head's own commits beyond `main`, and the paths they change.
    pr_paths: Vec<String>,
    capture: PathBuf,
    _sentinel: tempfile::TempDir,
    log: PathBuf,
}

fn quorum(home: &Path) -> Command {
    let mut command = Command::new(assert_cmd::cargo::cargo_bin("quorum"));
    command.env("QUORUM_HOME", home).env("QUORUM_REPO", REPO);
    command
}

fn now() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64
}

fn commit_file(dir: &Path, path: &str, body: &[u8], message: &str) -> String {
    if let Some(parent) = Path::new(path).parent() {
        std::fs::create_dir_all(dir.join(parent)).unwrap();
    }
    std::fs::write(dir.join(path), body).unwrap();
    git(dir, &["add", "-A"]);
    git(dir, &["commit", "-q", "-m", message]);
    git(dir, &["rev-parse", "HEAD"])
}

impl Scene {
    /// A `file://` remote with `main` and a PR head served as
    /// `refs/pull/42/head` (and the worker's branch). `customize` adds
    /// files to the PR head's commit.
    fn new(customize: impl FnOnce(&Path)) -> Self {
        let root = tempfile::tempdir().unwrap();
        let home = root.path().join("home");
        let src = root.path().join("src");
        let remote = root.path().join("remote.git");
        let repo_dir = root.path().join("repo");
        let worktrees = root.path().join("worktrees");
        for dir in [&home, &src, &worktrees, &home.join("private")] {
            std::fs::create_dir_all(dir).unwrap();
        }
        git(
            root.path(),
            &["init", "-q", "--bare", remote.to_str().unwrap()],
        );
        git(&src, &["init", "-q", "-b", "main"]);
        commit_file(&src, "README.md", b"base\n", "base");
        let base = commit_file(&src, "src/lib.rs", b"pub fn base() {}\n", "lib");
        git(&src, &["checkout", "-q", "-b", "feature"]);
        customize(&src);
        std::fs::write(src.join("feature.txt"), "feature\n").unwrap();
        git(&src, &["add", "-A"]);
        git(&src, &["commit", "-q", "-m", "feature work"]);
        let head = git(&src, &["rev-parse", "HEAD"]);
        let pr_paths = git(&src, &["diff", "--name-only", &base, &head])
            .lines()
            .map(str::to_string)
            .collect();
        let remote_path = remote.to_str().unwrap();
        git(&src, &["push", "-q", remote_path, "main:refs/heads/main"]);
        git(
            &src,
            &[
                "push",
                "-q",
                remote_path,
                &format!("{head}:refs/pull/{PR}/head"),
            ],
        );
        git(
            &src,
            &[
                "push",
                "-q",
                remote_path,
                &format!("{head}:refs/heads/daemon/worker-t1"),
            ],
        );
        git(
            root.path(),
            &[
                "clone",
                "-q",
                &file_url(&remote),
                repo_dir.to_str().unwrap(),
            ],
        );
        // The shell merge executor reads the PR head as `repo_dir`'s HEAD.
        git(&repo_dir, &["checkout", "-q", "--detach", &head]);
        let init = quorum(&home).arg("init").output().unwrap();
        assert!(init.status.success(), "{init:?}");
        Scene {
            capture: root.path().join("capture"),
            log: root.path().join("serve.log"),
            root,
            home,
            remote,
            repo_dir,
            worktrees,
            base,
            head,
            pr_paths,
            _sentinel: tempfile::tempdir().unwrap(),
        }
    }

    fn db(&self) -> PathBuf {
        self.home.join("repos/test__repo/quorum.db")
    }

    fn state_dir(&self) -> PathBuf {
        self.home.join("repos/test__repo")
    }

    fn conn(&self) -> rusqlite::Connection {
        quorum_core::db::open(&self.db()).unwrap()
    }

    fn remote_refs(&self) -> String {
        git(
            &self.remote,
            &["for-each-ref", "--format=%(refname) %(objectname)"],
        )
    }

    fn seed(&self, role: Role) -> i64 {
        let mut conn = self.conn();
        let now = now();
        let (review_pr, continue_pr) = match role {
            Role::Reviewer => (None, None),
            Role::ReviewOnly => (Some(PR), None),
            Role::ContinuationReviewer => (None, Some(PR)),
        };
        let id = quorum_core::tasks::create_with_continue_pr(
            &mut conn,
            "test",
            "clone-mode read-only review",
            Some("Review the PR in a clone-mode read-only workspace"),
            0,
            None,
            None,
            None,
            review_pr,
            continue_pr,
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
        if !matches!(role, Role::ReviewOnly) {
            quorum_core::tasks::claim(&mut conn, AUTHOR, Some(id), &[], 3600, now).unwrap();
            quorum_core::tasks::apply_event(
                &mut conn,
                AUTHOR,
                id,
                &quorum_core::lifecycle::Event::SignaledDone { pr: PR.to_string() },
                now + 1,
            )
            .unwrap();
            let run = quorum_core::agent_runs::insert(
                &conn,
                id,
                AUTHOR,
                "worker",
                "claude-opus-4-6",
                "high",
                "claude",
                100,
            )
            .unwrap();
            quorum_core::agent_runs::close(&conn, run, 101, "test teardown").unwrap();
            let task = quorum_core::tasks::get(&conn, id).unwrap().unwrap();
            assert_eq!(task.status, "in-review");
        }
        id
    }

    fn config(&self, max_export_bytes: u64) -> PathBuf {
        let path = self.root.path().join("serve.toml");
        let mut routing = String::new();
        for table in ["classifier", "planner", "collector"] {
            routing.push_str(&format!("[routing.{table}]\nprimary = 100\n"));
        }
        for role in ["worker", "reviewer"] {
            for tier in 1..=5 {
                routing.push_str(&format!("[routing.{role}.\"{tier}\"]\nprimary = 100\n"));
            }
        }
        std::fs::write(
            &path,
            format!(
                "workspace_mode = \"clone\"\n\
                 private_repo = \"{private}\"\n\
                 remote_url = \"{remote}\"\n\
                 git_transport_config = \"hermetic\"\n\
                 repo = \"{REPO}\"\n\
                 repo_dir = \"{repo_dir}\"\n\
                 worktree_base = \"{worktrees}\"\n\
                 [commit_identity]\nname = \"Quorum Test\"\nemail = \"quorum@example.test\"\n\
                 [model_profiles.primary]\nrunner = \"claude\"\nmodel = \"claude-opus-4-6\"\n\
                 effort = \"high\"\n\
                 {routing}\
                 [workspace_limits]\nmax_export_bytes = {max_export_bytes}\n",
                private = self.home.join("private/repository.git").display(),
                remote = file_url(&self.remote),
                repo_dir = self.repo_dir.display(),
                worktrees = self.worktrees.display(),
            ),
        )
        .unwrap();
        path
    }

    /// The fake `gh`: the PR is open with the scene's head on `main`.
    fn gh_dir(&self, role: Role) -> PathBuf {
        let dir = self.root.path().join("gh-bin");
        std::fs::create_dir_all(&dir).unwrap();
        let branch = match role {
            Role::ReviewOnly => "external/feature",
            Role::Reviewer | Role::ContinuationReviewer => "daemon/worker-t1",
        };
        write_executable(
            dir.join("gh"),
            format!(
                r#"#!/bin/sh
cmd="${{1:-}} ${{2:-}}"
if [ "$cmd" = "auth token" ]; then printf 'shim-token\n'; exit 0; fi
if [ "$cmd" = "pr list" ]; then printf '[]\n'; exit 0; fi
if [ "$cmd" = "pr view" ]; then
  printf '{{"headRefName":"{branch}","headRefOid":"{head}","isCrossRepository":false,"baseRefName":"main","state":"OPEN"}}\n'
  exit 0
fi
if [ "$cmd" = "api --paginate" ]; then
  case "${{3:-}}" in
    repos/*/pulls/*/reviews\?per_page=100) exit 0 ;;
  esac
fi
printf 'unsupported gh invocation: %s\n' "$*" >&2
exit 1
"#,
                head = self.head,
            ),
        );
        dir
    }

    /// The provider stand-in: on its first start, copy the workspace and its
    /// inputs directory, record the run environment, then make its own
    /// repository in the workspace and commit. It then runs `fake_agent`.
    fn agent(&self, exit: AgentExit) -> PathBuf {
        let path = self.root.path().join("agent");
        let fake_agent = assert_cmd::cargo::cargo_bin("fake-agent");
        let then = match exit {
            AgentExit::StayAlive => String::new(),
            AgentExit::CommitAndExit => {
                "unset GIT_DIR\nexport FAKE_AGENT_COMMIT_AND_EXIT=1\n".into()
            }
        };
        write_executable(
            &path,
            format!(
                r#"#!/bin/sh
capture='{capture}'
if [ ! -e "$capture" ]; then
  mkdir -p "$capture.tmp"
  cp -RP "$PWD" "$capture.tmp/workspace"
  cp -RP '{runs}'/"$(basename "$PWD")"/inputs "$capture.tmp/inputs"
  pwd > "$capture.tmp/pwd"
  env | grep -E '^(GIT_DIR|GIT_CEILING_DIRECTORIES|QUORUM_REPO|GH_REPO)=' | sort > "$capture.tmp/env"
  (
    unset GIT_DIR
    export GIT_CONFIG_GLOBAL=/dev/null GIT_CONFIG_NOSYSTEM=1
    export GIT_AUTHOR_NAME=run GIT_AUTHOR_EMAIL=run@example.invalid
    export GIT_COMMITTER_NAME=run GIT_COMMITTER_EMAIL=run@example.invalid
    git init -q . && echo planted > planted.txt && git add -A && git commit -q -m planted &&
      git rev-parse HEAD > "$capture.tmp/planted-head"
  ) > "$capture.tmp/planted.log" 2>&1
  mv "$capture.tmp" "$capture"
fi
{then}export GIT_AUTHOR_NAME=run GIT_AUTHOR_EMAIL=run@example.invalid
export GIT_COMMITTER_NAME=run GIT_COMMITTER_EMAIL=run@example.invalid
exec '{fake_agent}' "$@"
"#,
                capture = self.capture.display(),
                runs = self.state_dir().join("runs").display(),
                fake_agent = fake_agent.display(),
            ),
        );
        path
    }

    fn serve(
        &self,
        role: Role,
        exit: AgentExit,
        max_export_bytes: u64,
        env: &[(&str, &str)],
    ) -> ServeGuard {
        let names = self.root.path().join("names.txt");
        std::fs::write(&names, format!("{REVIEWER}\n")).unwrap();
        let path = std::env::join_paths(
            std::iter::once(self.gh_dir(role))
                .chain(std::env::split_paths(&std::env::var_os("PATH").unwrap())),
        )
        .unwrap();
        let mut serve =
            common::test_daemon_command(assert_cmd::cargo::cargo_bin("quorum"), &self.home);
        serve
            .env("QUORUM_HOME", &self.home)
            .env_remove("QUORUM_REPO")
            .env("PATH", path)
            .envs(env.iter().copied())
            .args(["serve", "--incomplete-clone-mode", "--config"])
            .arg(self.config(max_export_bytes))
            .args(["--cap", "1", "--merge-cmd", "true"])
            .arg("--names-file")
            .arg(&names)
            .arg("--agent-bin")
            .arg(self.agent(exit))
            .arg("--exit-when-gone")
            .arg(self._sentinel.path())
            .stdout(Stdio::null())
            .stderr(
                std::fs::OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(&self.log)
                    .unwrap(),
            );
        ServeGuard(serve.spawn().unwrap())
    }

    fn log_tail(&self) -> String {
        let log = std::fs::read_to_string(&self.log).unwrap_or_default();
        let lines: Vec<&str> = log.lines().collect();
        lines[lines.len().saturating_sub(25)..].join("\n")
    }

    fn check_alive(&self, guard: &mut ServeGuard) {
        if let Some(status) = guard.0.try_wait().unwrap() {
            panic!("serve exited {status}: {}", self.log_tail());
        }
    }

    fn wait_capture(&self, guard: &mut ServeGuard) {
        wait_until("the reviewer workspace capture", WAIT, || {
            if self.capture.exists() {
                return WaitState::Ready(());
            }
            self.check_alive(guard);
            WaitState::Pending(format!(
                "no capture yet; serve log tail:\n{}",
                self.log_tail()
            ))
        });
    }

    fn task(&self, id: i64) -> quorum_core::tasks::Task {
        quorum_core::tasks::get(&self.conn(), id).unwrap().unwrap()
    }

    fn wait_parked(&self, guard: &mut ServeGuard, id: i64) -> String {
        wait_until("the task to park", WAIT, || {
            let task = self.task(id);
            if task.status == "failed" {
                let refs: serde_json::Value =
                    serde_json::from_str(task.refs.as_deref().unwrap_or("{}")).unwrap();
                return WaitState::Ready(
                    refs[quorum_core::tasks::PARKED_REASON_REF]
                        .as_str()
                        .unwrap_or_default()
                        .to_string(),
                );
            }
            self.check_alive(guard);
            WaitState::Pending(format!(
                "task #{id} is {}; serve log tail:\n{}",
                task.status,
                self.log_tail()
            ))
        })
    }

    fn export_failures(&self, id: i64) -> i64 {
        self.conn()
            .query_row(
                "SELECT COUNT(*) FROM events WHERE kind='reviewer_export_failed' AND subject=?1",
                [quorum_core::tasks::lease_target(id)],
                |row| row.get(0),
            )
            .unwrap()
    }

    fn provision_attempts(&self, id: i64) -> i64 {
        self.conn()
            .query_row(
                "SELECT COALESCE(SUM(attempts), 0) FROM reviewer_provision_attempts
                 WHERE task_id=?1",
                [id],
                |row| row.get(0),
            )
            .unwrap()
    }

    fn reviewer_runs(&self, id: i64) -> i64 {
        self.conn()
            .query_row(
                "SELECT COUNT(*) FROM agent_runs WHERE task_id=?1 AND role='reviewer'",
                [id],
                |row| row.get(0),
            )
            .unwrap()
    }

    /// Workspace-like entries of `worktree_base` (not `.retired`/`.staging`).
    fn live_workspaces(&self) -> Vec<String> {
        std::fs::read_dir(&self.worktrees)
            .unwrap()
            .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
            .filter(|name| !name.starts_with('.'))
            .collect()
    }
}

/// Relative paths of every non-directory entry under `dir`, no symlink
/// followed.
fn listing(dir: &Path) -> Vec<String> {
    fn walk(root: &Path, dir: &Path, out: &mut Vec<String>) {
        for entry in std::fs::read_dir(dir).unwrap() {
            let entry = entry.unwrap();
            if entry.file_type().unwrap().is_dir() {
                walk(root, &entry.path(), out);
            } else {
                out.push(
                    entry
                        .path()
                        .strip_prefix(root)
                        .unwrap()
                        .to_string_lossy()
                        .into_owned(),
                );
            }
        }
    }
    let mut out = Vec::new();
    walk(dir, dir, &mut out);
    out.sort();
    out
}

/// Every path under `dir` (no symlink followed) whose file name is `name`.
fn find_named(dir: &Path, name: &str) -> Vec<PathBuf> {
    let mut found = Vec::new();
    let Ok(entries) = std::fs::read_dir(dir) else {
        return found;
    };
    for entry in entries {
        let entry = entry.unwrap();
        if entry.file_name() == name {
            found.push(entry.path());
        }
        if entry.file_type().unwrap().is_dir() {
            found.extend(find_named(&entry.path(), name));
        }
    }
    found
}

fn json(path: &Path) -> serde_json::Value {
    serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap()
}

/// The reviewer-family run of `role` gets a `.git`-free exported tree of the
/// verified head, the read-only environment, and its materials; the journal
/// seeds the exported SHA. A run that makes its own repository and commits
/// before exiting leaves no bundle anywhere, and nothing is pushed.
fn read_only_role_gets_exported_tree_and_exports_nothing(role: Role) {
    let scene = Scene::new(|src| {
        std::os::unix::fs::symlink("../outside/target", src.join("link")).unwrap();
    });
    let task_id = scene.seed(role);
    let remote_before = scene.remote_refs();
    let mut guard = scene.serve(role, AgentExit::CommitAndExit, 1 << 20, &[]);
    scene.wait_capture(&mut guard);

    let workspace = scene.worktrees.join(format!("pr-{PR}-{REVIEWER}"));
    assert_eq!(
        std::fs::read_to_string(scene.capture.join("pwd"))
            .unwrap()
            .trim(),
        workspace.to_str().unwrap()
    );
    // No `.git`, no refs, no objects: exactly the head's tree, symlinks kept.
    let captured = scene.capture.join("workspace");
    let tree = git(
        &scene.remote,
        &["ls-tree", "-r", "--name-only", &scene.head],
    );
    let mut expected: Vec<String> = tree.lines().map(str::to_string).collect();
    expected.sort();
    assert_eq!(listing(&captured), expected, "{role:?}");
    assert!(std::fs::symlink_metadata(captured.join(".git")).is_err());
    assert_eq!(
        std::fs::read_link(captured.join("link")).unwrap(),
        Path::new("../outside/target")
    );
    // The read-only run spec: no repository discoverable, identity given.
    let env = std::fs::read_to_string(scene.capture.join("env")).unwrap();
    let state = scene.state_dir().canonicalize().unwrap();
    for line in [
        format!("GIT_DIR={}", state.join("empty/.none").display()),
        format!("GIT_CEILING_DIRECTORIES={}", scene.worktrees.display()),
        format!("QUORUM_REPO={REPO}"),
        format!("GH_REPO={REPO}"),
    ] {
        assert!(env.lines().any(|l| l == line), "{line:?} not in {env}");
    }
    // The materials cover the PR against `main`.
    let inputs = scene.capture.join("inputs");
    let commits: Vec<String> = json(&inputs.join("log.json"))["commits"]
        .as_array()
        .unwrap()
        .iter()
        .map(|commit| commit["sha"].as_str().unwrap().to_string())
        .collect();
    assert_eq!(commits, vec![scene.head.clone()], "{role:?}");
    let mut paths: Vec<String> = json(&inputs.join("files.json"))["files"]
        .as_array()
        .unwrap()
        .iter()
        .map(|file| file["path"].as_str().unwrap().to_string())
        .collect();
    paths.sort();
    let mut pr_paths = scene.pr_paths.clone();
    pr_paths.sort();
    assert_eq!(paths, pr_paths);
    assert!(inputs.join("diff.patch").is_file());
    assert_ne!(scene.base, scene.head);
    // The run did make its own repository and commit.
    assert_eq!(
        std::fs::read_to_string(scene.capture.join("planted-head"))
            .unwrap_or_default()
            .trim()
            .len(),
        40,
        "planted commit failed: {}",
        std::fs::read_to_string(scene.capture.join("planted.log")).unwrap_or_default()
    );

    // The run exits without a verdict: its workspace is retired and its run
    // directory removed, with no bundle and no outbox anywhere.
    let run_dir = scene
        .state_dir()
        .join("runs")
        .join(format!("pr-{PR}-{REVIEWER}"));
    wait_until("the first reviewer workspace to retire", WAIT, || {
        let retired = std::fs::read_dir(scene.worktrees.join(".retired"))
            .map(|entries| {
                entries
                    .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
                    .any(|name| name.starts_with(&format!("pr-{PR}-{REVIEWER}-")))
            })
            .unwrap_or(false);
        if retired && !run_dir.exists() {
            return WaitState::Ready(());
        }
        scene.check_alive(&mut guard);
        WaitState::Pending(format!(
            "not retired yet; serve log tail:\n{}",
            scene.log_tail()
        ))
    });
    assert!(scene.reviewer_runs(task_id) >= 1);
    drop(guard);
    assert_eq!(
        find_named(&scene.home, "delivery.bundle"),
        Vec::<PathBuf>::new()
    );
    assert_eq!(find_named(&scene.home, "outbox"), Vec::<PathBuf>::new());
    assert_eq!(scene.remote_refs(), remote_before, "nothing may be pushed");
    let private = scene.home.join("private/repository.git");
    let private_refs = git(&private, &["for-each-ref", "--format=%(refname)"]);
    assert!(
        private_refs.lines().all(
            |name| name == format!("refs/quorum/pr/{PR}") || name == "refs/remotes/origin/main"
        ),
        "nothing may be imported: {private_refs}"
    );
}

#[test]
fn reviewer_workspace_is_exported_tree_with_inputs_and_no_export() {
    read_only_role_gets_exported_tree_and_exports_nothing(Role::Reviewer);
}

#[test]
fn review_only_workspace_is_exported_tree_with_inputs_and_no_export() {
    read_only_role_gets_exported_tree_and_exports_nothing(Role::ReviewOnly);
}

#[test]
fn continuation_reviewer_workspace_is_exported_tree_with_inputs_and_no_export() {
    read_only_role_gets_exported_tree_and_exports_nothing(Role::ContinuationReviewer);
}

/// The journal records the exported SHA. A verdict that arrives while the
/// daemon is down is recovered at restart against that SHA, never against
/// the `.git` (and its different `HEAD`) the run planted in its workspace.
#[test]
fn late_verdict_recovery_uses_the_exported_sha() {
    let scene = Scene::new(|_| {});
    let task_id = scene.seed(Role::Reviewer);
    let mut guard = scene.serve(Role::Reviewer, AgentExit::StayAlive, 1 << 20, &[]);
    scene.wait_capture(&mut guard);
    let planted = std::fs::read_to_string(scene.capture.join("planted-head")).unwrap();
    assert_ne!(planted.trim(), scene.head);
    let workspace = scene.worktrees.join(format!("pr-{PR}-{REVIEWER}"));
    assert_eq!(
        git(&workspace, &["rev-parse", "HEAD"]),
        planted.trim(),
        "the run's own repository names another commit"
    );
    let seeded = wait_until(
        "the seeded head",
        WAIT,
        || match quorum_core::journal::seeded_head_sha(&scene.conn(), REVIEWER, task_id, PR)
            .unwrap()
        {
            Some(seeded) => WaitState::Ready(seeded),
            None => WaitState::Pending("no seeded head yet".into()),
        },
    );
    assert_eq!(seeded, scene.head);

    // The daemon dies before the reviewer's verdict is consumed.
    drop(guard);
    common::clear_daemon_lock(&scene.db());
    quorum_core::mailbox::append(
        &mut scene.conn(),
        &quorum_core::mailbox::MailboxRow {
            agent: REVIEWER.into(),
            kind: quorum_core::mailbox::MailboxKind::Done,
            task_id: Some(task_id),
            pr: Some(PR),
            verdict: Some("approved".into()),
            feedback: None,
            note: None,
            to_agent: None,
            payload: Some(r#"{"blocking":0}"#.into()),
        },
    )
    .unwrap();
    // Startup merge authority keeps a recovered R1 approval only beside an
    // exact sampled-R2 decision for this task and head; without one it
    // invalidates R1 and spawns a fresh review. Seed the decision a real
    // recovered approval needs (R2 required, so nothing merges).
    quorum_core::review_audits::record_r2_requirement(
        &mut scene.conn(),
        task_id,
        PR,
        &scene.head,
        true,
    )
    .unwrap();
    let mut guard = scene.serve(Role::Reviewer, AgentExit::StayAlive, 1 << 20, &[]);
    // The fold commits R1 before approval recovery judges it, so wait for
    // recovery's verdict and then read the settled row, never the transient.
    wait_until("approval recovery to finish", WAIT, || {
        let log = std::fs::read_to_string(&scene.log).unwrap_or_default();
        if log.contains("approval-recovery: adopted=") {
            return WaitState::Ready(());
        }
        scene.check_alive(&mut guard);
        WaitState::Pending(format!(
            "approval recovery has not run; serve log tail:\n{}",
            scene.log_tail()
        ))
    });
    let log = std::fs::read_to_string(&scene.log).unwrap();
    assert!(
        log.contains("startup verdict recovery: folded Reviewer approved verdict"),
        "{log}"
    );
    assert!(
        log.contains(&format!(
            "approval-recovery: PR #{PR} (task #{task_id}) — r2 not approved"
        )),
        "{log}"
    );
    assert!(!log.contains("no exact sampled-R2 decision"), "{log}");
    let approved = quorum_core::approvals::get(&scene.conn(), PR, "r1")
        .unwrap()
        .unwrap_or_else(|| panic!("the recovered approval survives recovery: {log}"));
    drop(guard);
    assert_eq!(approved.verdict, "approved");
    assert_eq!(approved.reviewer, REVIEWER);
    assert_eq!(approved.approved_head_sha, scene.head);
}

/// A frozen tree whose archive exceeds `max_export_bytes` parks with
/// `export-too-large` after exactly one attempt: no strike, no retry.
#[test]
fn oversized_export_parks_after_exactly_one_attempt() {
    let scene = Scene::new(|src| {
        std::fs::write(src.join("big.bin"), vec![b'x'; 256 << 10]).unwrap();
    });
    let task_id = scene.seed(Role::Reviewer);
    let mut guard = scene.serve(Role::Reviewer, AgentExit::StayAlive, 64 << 10, &[]);
    let reason = scene.wait_parked(&mut guard, task_id);
    assert!(reason.contains("export-too-large"), "{reason}");
    // Many more ticks: still exactly one attempt.
    std::thread::sleep(Duration::from_secs(2));
    scene.check_alive(&mut guard);
    assert_eq!(scene.export_failures(task_id), 1);
    assert_eq!(scene.provision_attempts(task_id), 0);
    assert_eq!(scene.reviewer_runs(task_id), 0);
    assert!(!scene.capture.exists(), "no reviewer may start");
    assert_eq!(scene.live_workspaces(), Vec::<String>::new());
    assert_eq!(
        std::fs::read_dir(scene.worktrees.join(".staging"))
            .map(|entries| entries.count())
            .unwrap_or(0),
        0
    );
}

/// An export timeout is an infrastructure failure: retried at most 3 times
/// (one durable strike each), then parked with `export-too-large`.
#[test]
fn export_timeout_retries_at_most_three_times_then_parks() {
    let scene = Scene::new(|_| {});
    let task_id = scene.seed(Role::Reviewer);
    let mut guard = scene.serve(
        Role::Reviewer,
        AgentExit::StayAlive,
        1 << 20,
        &[("QUORUM_TEST_EXPORT_TIMEOUT_MS", "0")],
    );
    let reason = scene.wait_parked(&mut guard, task_id);
    assert!(reason.contains("export-too-large"), "{reason}");
    assert!(reason.contains("export-timeout"), "{reason}");
    std::thread::sleep(Duration::from_secs(2));
    scene.check_alive(&mut guard);
    assert_eq!(scene.export_failures(task_id), 3);
    assert_eq!(scene.provision_attempts(task_id), 3);
    assert_eq!(scene.reviewer_runs(task_id), 0);
    assert_eq!(scene.live_workspaces(), Vec::<String>::new());
}

/// An entry the extractor refuses (here a case-folding collision of an `A`
/// symlink and `a/pwn`) parks with `export-unsafe-path` after one attempt,
/// and nothing is written through the symlink.
#[test]
fn unsafe_path_export_parks_without_retry() {
    let target = tempfile::tempdir().unwrap();
    let target_path = target.path().to_path_buf();
    let scene = Scene::new(move |src| {
        std::os::unix::fs::symlink(&target_path, src.join("A")).unwrap();
        std::fs::create_dir_all(src.join("a")).unwrap();
        std::fs::write(src.join("a/pwn"), "pwned\n").unwrap();
    });
    let task_id = scene.seed(Role::Reviewer);
    let mut guard = scene.serve(
        Role::Reviewer,
        AgentExit::StayAlive,
        1 << 20,
        &[("QUORUM_TEST_EXPORT_FOLD_CASE", "1")],
    );
    let reason = scene.wait_parked(&mut guard, task_id);
    assert!(reason.contains("export-unsafe-path"), "{reason}");
    std::thread::sleep(Duration::from_secs(2));
    scene.check_alive(&mut guard);
    assert_eq!(scene.export_failures(task_id), 1);
    assert_eq!(scene.provision_attempts(task_id), 0);
    assert_eq!(scene.reviewer_runs(task_id), 0);
    assert_eq!(std::fs::read_dir(target.path()).unwrap().count(), 0);
    assert_eq!(scene.live_workspaces(), Vec::<String>::new());
}

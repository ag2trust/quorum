//! End-to-end harness for clone-mode workers: a real `quorum serve
//! --incomplete-clone-mode` against a real DB, a bare `file://` remote, a
//! fake `gh` whose PR state lives in files, and `fake_agent` behind a wrapper
//! (sandboxed-workspace plan §12).
//!
//! The wrapper tells the roles apart by their workspace: a worker's clone
//! has a `.git`, a read-only reviewer's exported tree has none.
//!
//! - A worker run uses `fake_agent`'s existing modes: `quorum submit`
//!   (`FAKE_AGENT_SIDE_EFFECTS=1`) then commit and exit
//!   (`FAKE_AGENT_COMMIT_AND_EXIT=1`). Before that it records its physical
//!   working directory and that directory's inode, one line per run, in
//!   `worker-runs`.
//! - A reviewer run optionally submits one `changes` verdict (the first
//!   reviewer run only), then stays alive as `fake_agent` does.
//!
//! The fake `gh` creates PR `<task id>` for `--head <branch>`, serves the
//! remote branch tip as its head, and mirrors it to `refs/pull/<n>/head` on
//! every `pr view`, as the hosting side would. It also detaches `repo_dir`'s
//! `HEAD` at that tip, which is where the `--merge-cmd` test executor reads
//! the PR head (`CommandMergeExecutor::head_sha`).
//!
//! Include with `#[path = "support/clone_serve.rs"] mod clone_serve;` next
//! to `mod common;` and `#[path = "support/hostile_git.rs"] mod hostile_git;`.

#![allow(dead_code)]

use crate::common::{self, wait_until, WaitState};
use crate::hostile_git::{file_url, git, write_executable};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::Duration;

pub const REPO: &str = "test/repo";
pub const WAIT: Duration = Duration::from_secs(120);
/// Worker names, in pool order: the first worker, then a rework worker.
pub const NAMES: &[&str] = &["Worker", "Reviewer", "Fixer", "Spare"];

pub struct ServeGuard(Child);

impl Drop for ServeGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// What a reviewer run does before it stays alive.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReviewerAction {
    /// Post no verdict: the task stays in review.
    Silent,
    /// The first reviewer run submits a `changes` verdict for PR `pr`.
    RequestChangesOnce { pr: i64 },
}

pub struct CloneServe {
    pub root: tempfile::TempDir,
    pub home: PathBuf,
    pub remote: PathBuf,
    pub repo_dir: PathBuf,
    pub worktrees: PathBuf,
    /// `main`'s tip on the remote.
    pub base: String,
    gh_state: PathBuf,
    log: PathBuf,
    sentinel: tempfile::TempDir,
}

pub fn quorum(home: &Path) -> Command {
    let mut command = Command::new(assert_cmd::cargo::cargo_bin("quorum"));
    command.env("QUORUM_HOME", home).env("QUORUM_REPO", REPO);
    command
}

pub fn now() -> i64 {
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

impl CloneServe {
    /// A bare remote with `main`, a `repo_dir` clone of it, and an
    /// initialized Quorum home.
    pub fn new() -> Self {
        let root = tempfile::tempdir().unwrap();
        let home = root.path().join("home");
        let src = root.path().join("src");
        let remote = root.path().join("remote.git");
        let repo_dir = root.path().join("repo");
        let worktrees = root.path().join("worktrees");
        let gh_state = root.path().join("gh-state");
        for dir in [&home, &src, &worktrees, &home.join("private"), &gh_state] {
            std::fs::create_dir_all(dir).unwrap();
        }
        git(
            root.path(),
            &["init", "-q", "--bare", remote.to_str().unwrap()],
        );
        git(&src, &["init", "-q", "-b", "main"]);
        commit_file(&src, "README.md", b"base\n", "base");
        let base = commit_file(&src, "src/lib.rs", b"pub fn base() {}\n", "lib");
        // The remote keeps a reflog, so a test can read the sequence of
        // tips each push left.
        git(&remote, &["config", "core.logAllRefUpdates", "always"]);
        git(
            &src,
            &[
                "push",
                "-q",
                remote.to_str().unwrap(),
                "main:refs/heads/main",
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
        let init = quorum(&home).arg("init").output().unwrap();
        assert!(init.status.success(), "{init:?}");
        CloneServe {
            log: root.path().join("serve.log"),
            root,
            home,
            remote,
            repo_dir,
            worktrees,
            base,
            gh_state,
            sentinel: tempfile::tempdir().unwrap(),
        }
    }

    pub fn db(&self) -> PathBuf {
        self.home.join("repos/test__repo/quorum.db")
    }

    pub fn state_dir(&self) -> PathBuf {
        self.home.join("repos/test__repo")
    }

    pub fn conn(&self) -> rusqlite::Connection {
        quorum_core::db::open(&self.db()).unwrap()
    }

    /// An open, classified, ready worker task.
    pub fn create_task(&self) -> i64 {
        let mut conn = self.conn();
        let now = now();
        let id = quorum_core::tasks::create_with_continue_pr(
            &mut conn,
            "test",
            "clone-mode worker",
            Some("Append a line to fake-agent.txt and commit it"),
            0,
            None,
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
        id
    }

    /// The serve config, with `extra` (whole TOML tables, e.g.
    /// `[workspace_limits]`) appended.
    fn config(&self, extra: &str) -> PathBuf {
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
                 {routing}{extra}",
                private = self.home.join("private/repository.git").display(),
                remote = file_url(&self.remote),
                repo_dir = self.repo_dir.display(),
                worktrees = self.worktrees.display(),
            ),
        )
        .unwrap();
        path
    }

    /// The fake `gh`, with every path embedded so no variable needs to
    /// survive the daemon's `gh` environment.
    fn gh_dir(&self) -> PathBuf {
        let dir = self.root.path().join("gh-bin");
        std::fs::create_dir_all(&dir).unwrap();
        write_executable(
            dir.join("gh"),
            format!(
                r#"#!/bin/sh
set -eu
state='{state}'
remote='{remote}'
rgit() {{ env -u GIT_DIR -u GIT_CEILING_DIRECTORIES GIT_CONFIG_GLOBAL=/dev/null GIT_CONFIG_NOSYSTEM=1 git --git-dir="$remote" "$@"; }}
cmd="${{1:-}} ${{2:-}}"
if [ "$cmd" = "auth token" ]; then printf 'shim-token\n'; exit 0; fi
if [ "$cmd" = "pr create" ]; then
  shift 2
  head=""
  while [ "$#" -gt 0 ]; do
    if [ "$1" = "--head" ]; then head="$2"; shift 2; else shift; fi
  done
  pr="${{head##*-t}}"
  printf '%s' "$head" > "$state/$pr"
  printf 'https://github.com/{REPO}/pull/%s\n' "$pr"
  exit 0
fi
if [ "$cmd" = "pr list" ]; then
  shift 2
  head=""
  while [ "$#" -gt 0 ]; do
    if [ "$1" = "--head" ]; then head="$2"; shift 2; else shift; fi
  done
  pr="${{head##*-t}}"
  if [ -f "$state/$pr" ]; then printf '[{{"number":%s,"state":"OPEN"}}]\n' "$pr"; else printf '[]\n'; fi
  exit 0
fi
if [ "$cmd" = "pr view" ]; then
  pr="$3"
  if [ "$pr" = "--repo" ]; then pr="$5"; fi
  branch="$(cat "$state/$pr")"
  sha="$(rgit rev-parse "refs/heads/$branch")"
  rgit update-ref "refs/pull/$pr/head" "$sha"
  # The `--merge-cmd` executor reads the PR head as `repo_dir`'s HEAD.
  env -u GIT_DIR -u GIT_CEILING_DIRECTORIES GIT_CONFIG_GLOBAL=/dev/null GIT_CONFIG_NOSYSTEM=1 \
    git --git-dir='{repo_dir}/.git' fetch -q "$remote" "+refs/heads/$branch:refs/quorum-test/head" >&2
  env -u GIT_DIR -u GIT_CEILING_DIRECTORIES GIT_CONFIG_GLOBAL=/dev/null GIT_CONFIG_NOSYSTEM=1 \
    git --git-dir='{repo_dir}/.git' update-ref --no-deref HEAD "$sha"
  printf '{{"headRefName":"%s","headRefOid":"%s","isCrossRepository":false,"baseRefName":"main","state":"OPEN"}}\n' "$branch" "$sha"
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
                state = self.gh_state.display(),
                remote = self.remote.display(),
                repo_dir = self.repo_dir.display(),
            ),
        );
        dir
    }

    /// Every worker run's `<physical cwd> <inode>`, one line per run.
    pub fn worker_runs_file(&self) -> PathBuf {
        self.root.path().join("worker-runs")
    }

    pub fn worker_runs(&self) -> Vec<String> {
        std::fs::read_to_string(self.worker_runs_file())
            .unwrap_or_default()
            .lines()
            .map(str::to_string)
            .collect()
    }

    /// The provider stand-in (see the module documentation).
    fn agent(&self, reviewer: ReviewerAction) -> PathBuf {
        let path = self.root.path().join("agent");
        let fake_agent = assert_cmd::cargo::cargo_bin("fake-agent");
        let quorum_bin = assert_cmd::cargo::cargo_bin("quorum");
        let review = match reviewer {
            ReviewerAction::Silent => "  :\n".to_string(),
            ReviewerAction::RequestChangesOnce { pr } => format!(
                r#"  if mkdir '{marker}' 2>/dev/null; then
    '{quorum_bin}' submit --agent "$QUORUM_AGENT" --pr {pr} --verdict changes \
      --blocking 1 --feedback 'BLOCKING: add a second line' > '{marker}/out' 2>&1 || true
  fi
"#,
                marker = self.root.path().join("changes-requested").display(),
                quorum_bin = quorum_bin.display(),
            ),
        };
        write_executable(
            &path,
            format!(
                r#"#!/bin/sh
export GIT_AUTHOR_NAME=run GIT_AUTHOR_EMAIL=run@example.invalid
export GIT_COMMITTER_NAME=run GIT_COMMITTER_EMAIL=run@example.invalid
if [ -e .git ]; then
  printf '%s %s\n' "$(pwd -P)" "$(ls -di . | awk '{{print $1}}')" >> '{runs}'
  export FAKE_AGENT_SIDE_EFFECTS=1 FAKE_AGENT_COMMIT_AND_EXIT=1
else
{review}fi
exec '{fake_agent}' "$@"
"#,
                runs = self.worker_runs_file().display(),
                fake_agent = fake_agent.display(),
            ),
        );
        path
    }

    pub fn serve(&self, reviewer: ReviewerAction) -> ServeGuard {
        self.serve_with(reviewer, "", &[])
    }

    /// [`Self::serve`] with `extra_config` tables appended to the config and
    /// `path_first` directories ahead of the fake `gh` on the daemon's `PATH`.
    pub fn serve_with(
        &self,
        reviewer: ReviewerAction,
        extra_config: &str,
        path_first: &[PathBuf],
    ) -> ServeGuard {
        let names = self.root.path().join("names.txt");
        std::fs::write(&names, NAMES.join("\n") + "\n").unwrap();
        let path = std::env::join_paths(
            path_first
                .iter()
                .cloned()
                .chain(std::iter::once(self.gh_dir()))
                .chain(std::env::split_paths(&std::env::var_os("PATH").unwrap())),
        )
        .unwrap();
        let mut serve =
            common::test_daemon_command(assert_cmd::cargo::cargo_bin("quorum"), &self.home);
        serve
            .env("QUORUM_HOME", &self.home)
            .env_remove("QUORUM_REPO")
            .env("PATH", path)
            .args(["serve", "--incomplete-clone-mode", "--config"])
            .arg(self.config(extra_config))
            .args(["--cap", "1", "--merge-cmd", "true"])
            .arg("--names-file")
            .arg(&names)
            .arg("--agent-bin")
            .arg(self.agent(reviewer))
            .arg("--exit-when-gone")
            .arg(self.sentinel.path())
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

    pub fn log_tail(&self) -> String {
        let log = std::fs::read_to_string(&self.log).unwrap_or_default();
        let lines: Vec<&str> = log.lines().collect();
        lines[lines.len().saturating_sub(40)..].join("\n")
    }

    pub fn check_alive(&self, guard: &mut ServeGuard) {
        if let Some(status) = guard.0.try_wait().unwrap() {
            panic!("serve exited {status}: {}", self.log_tail());
        }
    }

    pub fn task(&self, id: i64) -> quorum_core::tasks::Task {
        quorum_core::tasks::get(&self.conn(), id).unwrap().unwrap()
    }

    pub fn workspace_state(&self, id: i64) -> quorum_core::workspace_state::WorkspaceState {
        quorum_core::workspace_state::get(&self.conn(), id)
            .unwrap()
            .unwrap_or_default()
    }

    /// `(branch, worktree)` of the task's allocation, once recorded.
    pub fn allocation(&self, id: i64) -> Option<(String, PathBuf)> {
        use rusqlite::OptionalExtension;
        self.conn()
            .query_row(
                "SELECT branch, worktree FROM task_branches WHERE task_id = ?1",
                [id],
                |row| Ok((row.get(0)?, PathBuf::from(row.get::<_, String>(1)?))),
            )
            .optional()
            .unwrap()
    }

    /// The remote's tip of `branch`, if it exists.
    pub fn remote_tip(&self, branch: &str) -> Option<String> {
        let out = git(
            &self.remote,
            &[
                "for-each-ref",
                "--format=%(objectname)",
                &format!("refs/heads/{branch}"),
            ],
        );
        (!out.is_empty()).then_some(out)
    }

    /// The tips `branch` has had on the remote, oldest first.
    pub fn remote_history(&self, branch: &str) -> Vec<String> {
        if self.remote_tip(branch).is_none() {
            return Vec::new();
        }
        let out = git(
            &self.remote,
            &[
                "reflog",
                "show",
                "--format=%H",
                &format!("refs/heads/{branch}"),
            ],
        );
        let mut tips: Vec<String> = out.lines().map(str::to_string).collect();
        tips.reverse();
        tips
    }

    /// Wait until `observe` is ready, failing fast if serve exits.
    pub fn wait<T>(
        &self,
        guard: &mut ServeGuard,
        what: &str,
        mut observe: impl FnMut(&Self) -> Option<T>,
    ) -> T {
        wait_until(what, WAIT, || {
            if let Some(value) = observe(self) {
                return WaitState::Ready(value);
            }
            self.check_alive(guard);
            WaitState::Pending(format!("serve log tail:\n{}", self.log_tail()))
        })
    }
}

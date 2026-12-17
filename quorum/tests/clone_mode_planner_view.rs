//! Clone-mode planner frozen view and frozen-base capture (sandboxed-workspace
//! technical spec, "Review and planning materials"; audit rows M25 and M26).
//!
//! A real `quorum serve --incomplete-clone-mode` runs against a real DB. The
//! upstream is a bare repository named by `remote_url`. `repo_dir` is a
//! decoy operator checkout: its `HEAD` moved to a commit the upstream never
//! had, its `origin` names a second decoy upstream, and its git directory is
//! planted with every hostile key and hook. The daemon must capture the
//! frozen base from the upstream into the private repository and hand the
//! planner `Workspace::export_tree` of that commit: no `.git`, exactly the
//! commit's tree, plus an empty inputs directory.

mod common;
#[path = "support/hostile_git.rs"]
mod hostile_git;

use common::{wait_until, WaitState};
use hostile_git::*;
use std::collections::BTreeMap;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::Duration;

const REPO: &str = "test/repo";

struct ServeGuard(std::process::Child);

impl Drop for ServeGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn quorum(home: &Path) -> Command {
    let mut command = Command::new(assert_cmd::cargo::cargo_bin("quorum"));
    command.env("QUORUM_HOME", home).env("QUORUM_REPO", REPO);
    command
}

fn state_dir(home: &Path) -> PathBuf {
    home.join("repos/test__repo")
}

fn db_path(home: &Path) -> PathBuf {
    state_dir(home).join("quorum.db")
}

fn commit_all(dir: &Path, message: &str) -> String {
    git(dir, &["add", "-A"]);
    git(dir, &["commit", "-q", "-m", message]);
    git(dir, &["rev-parse", "HEAD"])
}

/// A bare upstream whose `main` holds `files`; returns (bare path, commit).
fn upstream(root: &Path, name: &str, files: &[(&str, &str)]) -> (PathBuf, String) {
    let src = root.join(format!("{name}-src"));
    std::fs::create_dir_all(&src).unwrap();
    git(&src, &["init", "-q", "-b", "main"]);
    for (path, content) in files {
        let path = src.join(path);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, content).unwrap();
    }
    let sha = commit_all(&src, name);
    let bare = root.join(format!("{name}.git"));
    git(root, &["init", "-q", "--bare", bare.to_str().unwrap()]);
    git(
        &src,
        &["push", "-q", bare.to_str().unwrap(), "main:refs/heads/main"],
    );
    (bare, sha)
}

/// A provider stand-in: once, copy the directory it was started in (the
/// planner view), record that path, and list every planner inputs directory
/// with its contents; then hand the session to the fake agent.
fn capturing_agent(root: &Path, capture: &Path, runs: &Path) -> PathBuf {
    let path = root.join("capturing-agent");
    let fake_agent = assert_cmd::cargo::cargo_bin("fake-agent");
    write_executable(
        &path,
        format!(
            "#!/bin/sh\n\
             if [ ! -e '{capture}' ]; then\n\
             \tmkdir '{capture}.tmp'\n\
             \tcp -a \"$PWD\" '{capture}.tmp/view'\n\
             \tprintf '%s\\n' \"$PWD\" > '{capture}.tmp/pwd'\n\
             \tfor d in '{runs}'/planner-inputs-*; do\n\
             \t\tprintf 'dir %s\\n' \"$d\" >> '{capture}.tmp/inputs'\n\
             \t\tls -A \"$d\" >> '{capture}.tmp/inputs'\n\
             \tdone\n\
             \tmv '{capture}.tmp' '{capture}'\n\
             fi\n\
             exec '{fake_agent}' \"$@\"\n",
            capture = capture.display(),
            runs = runs.display(),
            fake_agent = fake_agent.display(),
        ),
    );
    path
}

struct Scene {
    _root: tempfile::TempDir,
    root: PathBuf,
    home: PathBuf,
    repo_dir: PathBuf,
    worktrees: PathBuf,
    tripwire: Tripwire,
    /// The upstream `main`: the frozen base the daemon must bind.
    frozen: String,
    /// `repo_dir`'s moved `HEAD`.
    repo_dir_head: String,
    /// The decoy upstream `repo_dir`'s `origin` names.
    decoy: String,
    remote_url: String,
}

impl Scene {
    fn new() -> Self {
        let root_dir = tempfile::tempdir().unwrap();
        let root = root_dir.path().to_path_buf();
        let tripwire = Tripwire::new(&root);
        let (bare, frozen) = upstream(
            &root,
            "upstream",
            &[
                ("README.md", "frozen upstream\n"),
                ("src/lib.rs", "pub fn planned() {}\n"),
                ("docs/deep/nested/notes.txt", "nested\n"),
                ("run.sh", "#!/bin/sh\necho run\n"),
            ],
        );
        // An executable bit and a symlink in the frozen tree.
        let src = root.join("upstream-src");
        std::fs::set_permissions(src.join("run.sh"), std::fs::Permissions::from_mode(0o755))
            .unwrap();
        std::os::unix::fs::symlink("README.md", src.join("readme-link")).unwrap();
        let frozen_two = commit_all(&src, "mode and link");
        assert_ne!(frozen, frozen_two);
        git(
            &src,
            &["push", "-q", bare.to_str().unwrap(), "main:refs/heads/main"],
        );
        let frozen = frozen_two;

        let (decoy_bare, decoy) = upstream(&root, "decoy", &[("DECOY.md", "decoy origin\n")]);

        // The operator checkout: cloned from the upstream, then its HEAD
        // moves to a commit the upstream never had, its origin is the decoy,
        // and its git directory is planted.
        let repo_dir = root.join("repo");
        git(
            &root,
            &[
                "clone",
                "-q",
                bare.to_str().unwrap(),
                repo_dir.to_str().unwrap(),
            ],
        );
        std::fs::write(repo_dir.join("MOVED.md"), "repo_dir moved\n").unwrap();
        let repo_dir_head = commit_all(&repo_dir, "repo_dir moved");
        git(
            &repo_dir,
            &[
                "config",
                "--replace-all",
                "remote.origin.url",
                &file_url(&decoy_bare),
            ],
        );
        git(&repo_dir, &["fetch", "-q", "origin"]);
        plant_repo_dir(&repo_dir.join(".git"), &tripwire);

        let home = root.join("home");
        std::fs::create_dir_all(&home).unwrap();
        let worktrees = root.join("worktrees");
        std::fs::create_dir_all(&worktrees).unwrap();
        Scene {
            _root: root_dir,
            root,
            home,
            repo_dir,
            worktrees,
            tripwire,
            frozen,
            repo_dir_head,
            decoy,
            remote_url: file_url(&bare),
        }
    }

    /// Init the DB with one source task in a freshly frozen graph.
    fn seed(&self) {
        let init = quorum(&self.home).arg("init").output().unwrap();
        assert!(init.status.success(), "{init:?}");
        let created = quorum(&self.home)
            .args(["task-create", "--created-by", "boss", "--title", "plan it"])
            .output()
            .unwrap();
        assert!(created.status.success(), "{created:?}");
        let conn = quorum_core::db::open(&db_path(&self.home)).unwrap();
        conn.execute("UPDATE tasks SET status='planning' WHERE id=1", [])
            .unwrap();
        conn.execute(
            "INSERT INTO task_decompositions(
                 source_task_id,state,planned_source_revision,freeze_active,
                 created_at,updated_at)
             VALUES (1,'draining',1,1,1,1)",
            [],
        )
        .unwrap();
    }

    fn serve(&self, workspace_limits: &str, agent: &Path) -> (ServeGuard, PathBuf) {
        let config = self.root.join("serve.toml");
        let mut text = format!(
            "workspace_mode = \"clone\"\nremote_url = \"{}\"\n\
             [commit_identity]\nname = \"Quorum Test\"\nemail = \"quorum@example.test\"\n\
             [model_profiles.test]\nrunner = \"claude\"\nmodel = \"claude-opus-4-6\"\n\
             effort = \"high\"\n[routing.classifier]\ntest = 100\n[routing.planner]\n\
             test = 100\n[routing.collector]\ntest = 100\n",
            self.remote_url
        );
        for role in ["worker", "reviewer"] {
            for level in 1..=5 {
                text.push_str(&format!("[routing.{role}.{level}]\ntest = 100\n"));
            }
        }
        text.push_str(workspace_limits);
        std::fs::write(&config, text).unwrap();
        let names = self.root.join("names.txt");
        std::fs::write(&names, "Planner\n").unwrap();
        let sentinel = self.root.join("sentinel");
        std::fs::create_dir_all(&sentinel).unwrap();
        let log = self.root.join("serve.log");
        let mut serve =
            common::test_daemon_command(assert_cmd::cargo::cargo_bin("quorum"), &self.home);
        serve
            .env("QUORUM_HOME", &self.home)
            .env("QUORUM_REPO", REPO)
            .args(["serve", "--incomplete-clone-mode", "--config"])
            .arg(&config)
            .args(["--repo", REPO, "--cap", "1", "--repo-dir"])
            .arg(&self.repo_dir)
            .arg("--worktree-base")
            .arg(&self.worktrees)
            .arg("--names-file")
            .arg(&names)
            .arg("--agent-bin")
            .arg(agent)
            .arg("--exit-when-gone")
            .arg(&sentinel)
            .stdout(Stdio::null())
            .stderr(std::fs::File::create(&log).unwrap());
        (ServeGuard(serve.spawn().unwrap()), log)
    }

    fn private_repo(&self) -> PathBuf {
        state_dir(&self.home).join("repository.git")
    }

    fn graph_state(&self) -> String {
        let conn = quorum_core::db::open(&db_path(&self.home)).unwrap();
        let graph: Option<String> = conn
            .query_row(
                "SELECT state||' base='||COALESCE(frozen_base_sha,'-')||' hold='||
                        COALESCE(hold_code,'-')||': '||COALESCE(hold_summary,'-')
                 FROM task_decompositions WHERE source_task_id=1",
                [],
                |row| row.get(0),
            )
            .ok();
        let attempts: Vec<String> = conn
            .prepare("SELECT kind||'/'||reason_code||': '||summary FROM decomposition_attempts")
            .unwrap()
            .query_map([], |row| row.get(0))
            .unwrap()
            .map(Result::unwrap)
            .collect();
        format!("graph {graph:?}; attempts {attempts:#?}")
    }
}

fn log_tail(log: &Path) -> Vec<String> {
    let log = std::fs::read_to_string(log).unwrap_or_default();
    log.lines().rev().take(12).map(str::to_string).collect()
}

#[derive(Debug, PartialEq, Eq)]
enum Found {
    File { executable: bool, content: Vec<u8> },
    Link(String),
}

/// Every non-directory entry under `dir`, keyed by its relative path; any
/// `.git` entry at any depth fails the test.
fn walk(dir: &Path, prefix: &str, out: &mut BTreeMap<String, Found>) {
    for entry in std::fs::read_dir(dir).unwrap() {
        let entry = entry.unwrap();
        let name = entry.file_name().into_string().unwrap();
        assert!(
            !name.eq_ignore_ascii_case(".git"),
            "the planner view holds {prefix}{name}"
        );
        let rel = format!("{prefix}{name}");
        let meta = std::fs::symlink_metadata(entry.path()).unwrap();
        if meta.file_type().is_symlink() {
            let target = std::fs::read_link(entry.path()).unwrap();
            out.insert(rel, Found::Link(target.to_str().unwrap().to_string()));
        } else if meta.is_dir() {
            walk(&entry.path(), &format!("{rel}/"), out);
        } else {
            out.insert(
                rel,
                Found::File {
                    executable: meta.permissions().mode() & 0o111 != 0,
                    content: std::fs::read(entry.path()).unwrap(),
                },
            );
        }
    }
}

/// `ls-tree -r` of `sha` in `repo`, as the same map.
fn tree_of(repo: &Path, sha: &str) -> BTreeMap<String, Found> {
    let mut out = BTreeMap::new();
    for line in git(repo, &["ls-tree", "-r", sha]).lines() {
        let (meta, path) = line.split_once('\t').unwrap();
        let mut fields = meta.split(' ');
        let mode = fields.next().unwrap();
        let oid = fields.nth(1).unwrap();
        let blob = fixture_git(repo)
            .args(["cat-file", "blob", oid])
            .output()
            .unwrap();
        assert!(blob.status.success());
        let found = match mode {
            "100644" => Found::File {
                executable: false,
                content: blob.stdout,
            },
            "100755" => Found::File {
                executable: true,
                content: blob.stdout,
            },
            "120000" => Found::Link(String::from_utf8(blob.stdout).unwrap()),
            other => panic!("unexpected mode {other} for {path}"),
        };
        out.insert(path.to_string(), found);
    }
    out
}

#[test]
fn clone_planner_view_is_the_private_repository_export_of_the_frozen_base() {
    let scene = Scene::new();
    scene.seed();
    let capture = scene.root.join("captured");
    let runs = state_dir(&scene.home).join("runs");
    let agent = capturing_agent(&scene.root, &capture, &runs);
    let (mut guard, log) = scene.serve("", &agent);

    wait_until("the planner view capture", Duration::from_secs(90), || {
        if capture.exists() {
            return WaitState::Ready(());
        }
        if let Some(status) = guard.0.try_wait().unwrap() {
            panic!(
                "serve exited {status}: {}",
                std::fs::read_to_string(&log).unwrap_or_default()
            );
        }
        WaitState::Pending(format!(
            "no capture yet; {}; serve log tail: {:#?}",
            scene.graph_state(),
            log_tail(&log)
        ))
    });
    drop(guard);

    // M26: the frozen base is the upstream tip, fetched into the private
    // repository, never repo_dir's HEAD or its planted origin.
    let frozen: String = quorum_core::db::open(&db_path(&scene.home))
        .unwrap()
        .query_row(
            "SELECT frozen_base_sha FROM task_decompositions WHERE source_task_id=1",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(frozen, scene.frozen, "{}", scene.graph_state());
    assert_ne!(frozen, scene.repo_dir_head);
    assert_ne!(frozen, scene.decoy);
    assert_eq!(
        git(
            &scene.private_repo(),
            &["rev-parse", "refs/remotes/origin/main"]
        ),
        scene.frozen
    );
    assert_eq!(
        git(&scene.repo_dir, &["rev-parse", "HEAD"]),
        scene.repo_dir_head,
        "repo_dir was touched"
    );

    // M25: the view is `export_tree` under worktree_base, with no `.git`,
    // and its files equal `ls-tree -r` of the frozen commit.
    let pwd = std::fs::read_to_string(capture.join("pwd")).unwrap();
    let pwd = Path::new(pwd.trim());
    assert_eq!(
        pwd.parent().unwrap().canonicalize().unwrap(),
        scene.worktrees.canonicalize().unwrap()
    );
    assert!(
        pwd.file_name()
            .unwrap()
            .to_str()
            .unwrap()
            .starts_with("quorum-planner-"),
        "{}",
        pwd.display()
    );
    let mut found = BTreeMap::new();
    walk(&capture.join("view"), "", &mut found);
    let expected = tree_of(&scene.private_repo(), &scene.frozen);
    assert!(expected.contains_key("readme-link") && expected.contains_key("run.sh"));
    assert_eq!(found, expected);

    // The planner's inputs directory existed and was empty.
    let inputs = std::fs::read_to_string(capture.join("inputs")).unwrap();
    let lines: Vec<&str> = inputs.lines().collect();
    assert_eq!(lines.len(), 1, "{inputs}");
    assert!(
        lines[0].starts_with(&format!("dir {}/planner-inputs-", runs.display())),
        "{inputs}"
    );

    scene.tripwire.assert_empty();
}

#[test]
fn clone_planner_view_too_large_holds_the_graph_without_retry() {
    let scene = Scene::new();
    scene.seed();
    let capture = scene.root.join("captured");
    let runs = state_dir(&scene.home).join("runs");
    let agent = capturing_agent(&scene.root, &capture, &runs);
    let (mut guard, log) = scene.serve("[workspace_limits]\nmax_export_bytes = 1", &agent);

    let held = wait_until("the export-too-large hold", Duration::from_secs(90), || {
        if let Some(status) = guard.0.try_wait().unwrap() {
            panic!(
                "serve exited {status}: {}",
                std::fs::read_to_string(&log).unwrap_or_default()
            );
        }
        let conn = quorum_core::db::open(&db_path(&scene.home)).unwrap();
        let row: Option<(String, Option<String>, String)> = conn
            .query_row(
                "SELECT d.state,d.hold_code,t.status FROM task_decompositions d
                 JOIN tasks t ON t.id=d.source_task_id WHERE d.source_task_id=1",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .ok();
        match row {
            Some(row) if row.0 == "held" => WaitState::Ready(row),
            _ => WaitState::Pending(format!(
                "{}; serve log tail: {:#?}",
                scene.graph_state(),
                log_tail(&log)
            )),
        }
    });
    drop(guard);

    assert_eq!(held.1.as_deref(), Some("export-too-large"));
    assert_eq!(held.2, "failed");
    assert!(!capture.exists(), "the planner started on a refused view");
    let conn = quorum_core::db::open(&db_path(&scene.home)).unwrap();
    let attempts: Vec<(String, String)> = conn
        .prepare("SELECT kind,reason_code FROM decomposition_attempts ORDER BY rowid")
        .unwrap()
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
        .unwrap()
        .map(Result::unwrap)
        .collect();
    assert_eq!(
        attempts,
        vec![("blocker".to_string(), "export-too-large".to_string())],
        "a non-retryable export failure is one blocker, not a provider retry"
    );
    // No view or staging entry is left under worktree_base.
    let leftovers: Vec<String> = std::fs::read_dir(&scene.worktrees)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .filter(|name| name.starts_with("quorum-planner-"))
        .collect();
    assert!(leftovers.is_empty(), "{leftovers:?}");
    scene.tripwire.assert_empty();
}

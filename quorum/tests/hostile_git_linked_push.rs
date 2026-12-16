//! Daemon push in linked-worktree mode (sandboxed-workspace plan, REMOVE row
//! R1): the push URL is the configured `remote_url` (or is derived once from
//! `repo_dir` at startup) and passes the URL-rewrite check; no push reads the
//! worktree's `remote.origin.url`.
//!
//! The push test runs a real `quorum serve` whose `repo_dir` is the planted
//! workspace (`plant_workspace` plus `plant_repo_dir`): every worker worktree
//! carries the `.githooks/pre-push` and `preflight.sh` tripwires in its tree,
//! `core.hooksPath=.githooks`, and an `origin` naming a decoy repository. The
//! daemon's push must reach the configured remote, leave the decoy and the
//! worktree's `remote.origin.url` untouched, and run no `pre-push`,
//! `reference-transaction`, or `preflight.sh` tripwire.
//!
//! The startup tests plant an operator `url.*.insteadOf`/`pushInsteadOf`
//! (`plant_operator`) rewriting the configured or derived URL: `serve` exits 2.

mod common;
#[path = "support/hostile_git.rs"]
mod hostile_git;

use common::{wait_until, WaitState};
use hostile_git::*;
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::time::Duration;

const REPO: &str = "test/repo";
const DELIVERY_SUBJECT: &str = "hostile linked push delivery";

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

/// `quorum init` under `home`, with `top_level` keys prepended to the
/// generated serve config (top-level keys must precede its tables).
fn init_home(home: &Path, top_level: &str) {
    std::fs::create_dir_all(home).unwrap();
    let init = quorum(home).arg("init").output().unwrap();
    assert!(init.status.success(), "{init:?}");
    let config = home.join("serve").join("test__repo.toml");
    let generated = std::fs::read_to_string(&config).unwrap();
    std::fs::write(&config, format!("{top_level}\n{generated}")).unwrap();
}

/// `quorum serve` for `repo_dir`, with `operator_home` as `HOME` so the only
/// global git configuration is the one a test plants there.
fn serve(home: &Path, operator_home: &Path, repo_dir: &Path, root: &Path) -> Command {
    let worktrees = root.join("worktrees");
    std::fs::create_dir_all(&worktrees).unwrap();
    std::fs::create_dir_all(operator_home).unwrap();
    let names = root.join("names.txt");
    std::fs::write(&names, "Pusher\nReviewer\nSecond\n").unwrap();
    let mut command = common::test_daemon_command(assert_cmd::cargo::cargo_bin("quorum"), home);
    command
        .env("QUORUM_HOME", home)
        .env("QUORUM_REPO", REPO)
        .env("HOME", operator_home)
        .args(["serve", "--repo", REPO, "--cap", "1", "--repo-dir"])
        .arg(repo_dir)
        .arg("--worktree-base")
        .arg(&worktrees)
        .arg("--names-file")
        .arg(&names)
        .args([
            "--commit-identity-name",
            "Quorum Test Daemon",
            "--commit-identity-email",
            "quorum-test-daemon@example.invalid",
        ]);
    command
}

fn bare_clone(source: &Path, target: &Path) {
    git(
        target.parent().unwrap(),
        &[
            "clone",
            "--bare",
            "-q",
            source.to_str().unwrap(),
            target.to_str().unwrap(),
        ],
    );
}

fn daemon_branches(bare: &Path) -> Vec<String> {
    git(
        bare,
        &["for-each-ref", "--format=%(refname)", "refs/heads/daemon/"],
    )
    .lines()
    .map(str::to_string)
    .collect()
}

/// A provider stand-in. Started in a worker worktree under `worktrees`, it
/// commits once (hooks and fsmonitor off, so the agent itself fires no
/// tripwire) and hands the session to the fake agent, which submits. Every
/// other run (the classifier) is the plain fake agent.
fn committing_agent(root: &Path, worktrees: &Path) -> PathBuf {
    let path = root.join("committing-agent");
    let marker = root.join("committed");
    let fake_agent = assert_cmd::cargo::cargo_bin("fake-agent");
    write_executable(
        &path,
        &format!(
            "#!/bin/sh\n\
             case \"$PWD\" in '{worktrees}'/*) ;; *) exec '{fake_agent}' \"$@\" ;; esac\n\
             if [ ! -e '{marker}' ]; then\n\
             \t: > '{marker}'\n\
             \tGIT_AUTHOR_NAME=Fixture GIT_AUTHOR_EMAIL=fixture@example.invalid \\\n\
             \tGIT_COMMITTER_NAME=Fixture GIT_COMMITTER_EMAIL=fixture@example.invalid \\\n\
             \t'{git}' -c core.hooksPath=/dev/null -c core.fsmonitor=false \\\n\
             \tcommit -q --allow-empty -m '{DELIVERY_SUBJECT}' \\\n\
             \t-m 'Co-Authored-By: Fixture <fixture@example.invalid>' || exit 1\n\
             \tFAKE_AGENT_SIDE_EFFECTS=1 exec '{fake_agent}' \"$@\"\n\
             fi\n\
             exec '{fake_agent}' \"$@\"\n",
            marker = marker.display(),
            worktrees = worktrees.display(),
            git = real_git().display(),
            fake_agent = fake_agent.display(),
        ),
    );
    path
}

#[test]
fn linked_daemon_push_from_a_hostile_worktree_reaches_the_configured_url() {
    let root = tempfile::tempdir().unwrap();
    let root = root.path();
    let tripwire = Tripwire::new(root);
    let workspace = plant_workspace(&root.join("repo"), &tripwire);
    let repo_dir = workspace.dir.clone();
    plant_repo_dir(&repo_dir.join(".git"), &tripwire);

    let remote = root.join("remote.git");
    let decoy = root.join("decoy.git");
    bare_clone(&repo_dir, &remote);
    bare_clone(&repo_dir, &decoy);
    // `origin` names the decoy. The daemon's worktree checkout and its
    // frozen-base fetch from `origin` are not the subject here (other slices
    // own them), so only the planted keys those would run are removed: the
    // `filter.t` driver the checkout would start and the `uploadpack` the
    // fetch would run. The planted `pushurl` and `receivepack` stay, and
    // `.githooks` is the effective `core.hooksPath` (last value wins).
    let decoy_url = file_url(&decoy);
    git(
        &repo_dir,
        &["config", "--replace-all", "remote.origin.url", &decoy_url],
    );
    for key in [
        "remote.origin.uploadpack",
        "filter.t.clean",
        "filter.t.smudge",
        "filter.t.process",
    ] {
        git(&repo_dir, &["config", "--unset-all", key]);
    }
    git(
        &repo_dir,
        &["config", "--add", "core.hooksPath", ".githooks"],
    );
    git(
        &repo_dir,
        &[
            "config",
            "remote.origin.fetch",
            "+refs/heads/*:refs/remotes/origin/*",
        ],
    );
    git(&repo_dir, &["fetch", "-q", "origin"]);
    // Read the file itself: `fixture_git` overrides `core.hooksPath`.
    let config = repo_dir.join(".git/config");
    let config = config.to_str().unwrap();
    assert_eq!(
        git(
            &repo_dir,
            &["config", "--file", config, "--get", "core.hooksPath"]
        ),
        ".githooks"
    );

    let home = root.join("home");
    let remote_url = file_url(&remote);
    init_home(&home, &format!("remote_url = \"{remote_url}\""));
    let created = quorum(&home)
        .args([
            "task-create",
            "--created-by",
            "boss",
            "--title",
            "deliver from the hostile worktree",
        ])
        .output()
        .unwrap();
    assert!(created.status.success(), "{created:?}");

    let sentinel = tempfile::tempdir().unwrap();
    let agent = committing_agent(root, &root.join("worktrees"));
    let daemon_log = root.join("serve.log");
    let mut command = serve(&home, &root.join("operator"), &repo_dir, root);
    command
        .arg("--agent-bin")
        .arg(&agent)
        .arg("--exit-when-gone")
        .arg(sentinel.path())
        .stdout(Stdio::null())
        .stderr(std::fs::File::create(&daemon_log).unwrap());
    let mut guard = ServeGuard(command.spawn().unwrap());

    let pushed = wait_until("the daemon push", Duration::from_secs(120), || {
        let branches = daemon_branches(&remote);
        if let Some(branch) = branches.first() {
            return WaitState::Ready(branch.clone());
        }
        if let Some(status) = guard.0.try_wait().unwrap() {
            panic!(
                "serve exited {status}: {}",
                std::fs::read_to_string(&daemon_log).unwrap_or_default()
            );
        }
        let log = std::fs::read_to_string(&daemon_log).unwrap_or_default();
        let tail: Vec<&str> = log.lines().rev().take(15).collect();
        WaitState::Pending(format!("no daemon branch yet; serve log tail: {tail:#?}"))
    });
    drop(guard);

    let log = std::fs::read_to_string(&daemon_log).unwrap_or_default();
    assert!(
        log.contains(&format!("push URL {remote_url} (serve config remote_url)")),
        "{log}"
    );
    assert_eq!(
        git(&remote, &["log", "-1", "--format=%s", &pushed]),
        DELIVERY_SUBJECT,
        "the configured remote holds the worker's delivery"
    );
    assert!(
        daemon_branches(&decoy).is_empty(),
        "the daemon pushed to the worktree's origin"
    );
    assert_eq!(
        git(&repo_dir, &["config", "--get-all", "remote.origin.url"]),
        decoy_url,
        "the decoy remote.origin.url was rewritten"
    );
    let fired = tripwire.fired();
    for forbidden in ["pre-push", "reference-transaction", "preflight"] {
        assert!(
            !fired.iter().any(|name| name.contains(forbidden)),
            "daemon push ran a planted {forbidden} program: {fired:?}"
        );
    }
}

/// A clean `repo_dir` whose only `remote.origin.url` names `remote`.
fn clean_repo_dir(root: &Path, remote: &Path) -> PathBuf {
    let repo_dir = root.join("repo");
    std::fs::create_dir_all(&repo_dir).unwrap();
    git(&repo_dir, &["init", "-q", "-b", "main"]);
    git(&repo_dir, &["commit", "-q", "--allow-empty", "-m", "base"]);
    git(root, &["init", "-q", "--bare", remote.to_str().unwrap()]);
    git(&repo_dir, &["remote", "add", "origin", &file_url(remote)]);
    repo_dir
}

fn refused_serve(root: &Path, configured: bool, rewrite: &str) -> Output {
    let tripwire = Tripwire::new(root);
    let remote = root.join("remote.git");
    let repo_dir = clean_repo_dir(root, &remote);
    let remote_url = file_url(&remote);
    let operator = root.join("operator");
    plant_operator(&operator, &tripwire, &remote_url, &[rewrite]);
    let home = root.join("home");
    let top_level = if configured {
        format!("remote_url = \"{remote_url}\"")
    } else {
        String::new()
    };
    init_home(&home, &top_level);
    let output = serve(&home, &operator, &repo_dir, root)
        .arg("--agent-bin")
        .arg(assert_cmd::cargo::cargo_bin("fake-agent"))
        .stdin(Stdio::null())
        .output()
        .unwrap();
    let fired = tripwire.fired();
    assert!(
        !fired.iter().any(|name| name.contains("decoy")),
        "the rewrite check contacted the decoy: {fired:?}"
    );
    output
}

#[test]
fn a_rewritten_configured_or_derived_push_url_exits_2_at_startup() {
    for configured in [true, false] {
        for rewrite in ["insteadOf", "pushInsteadOf"] {
            let root = tempfile::tempdir().unwrap();
            let output = refused_serve(root.path(), configured, rewrite);
            let stderr = stderr(&output);
            assert_eq!(
                output.status.code(),
                Some(2),
                "configured={configured} {rewrite}: {stderr}"
            );
            assert!(
                stderr.contains("rewritten"),
                "configured={configured} {rewrite}: {stderr}"
            );
        }
    }
}

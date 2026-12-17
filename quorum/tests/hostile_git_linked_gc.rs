//! Startup worktree GC in linked-worktree mode (sandboxed-workspace plan,
//! slice 2, "Startup GC"; REMOVE row R13).
//!
//! `repo_dir` is the planted workspace (`plant_workspace` plus
//! `plant_repo_dir`): its shared config defines the `filter.t` driver,
//! `info/attributes` applies it to every path, and the orphaned linked
//! worktree under `worktree_base` carries its own `.gitattributes` plus
//! uncommitted and untracked files, so any `git add` there would run the
//! planted clean filter. A real `quorum serve` starts, finds the worktree
//! registered but unallocated, and must retire it: the directory moves under
//! `worktree_base/.retired/` with its contents intact, `git worktree prune`
//! drops the registration, and no planted program fires.

mod common;
#[path = "support/hostile_git.rs"]
mod hostile_git;

use common::{wait_until, WaitState};
use hostile_git::*;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::Duration;

const REPO: &str = "test/repo";
const ORPHAN: &str = "orphan-t7";
const DIRTY: &str = "uncommitted work that only this directory holds\n";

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

/// The retired copies of [`ORPHAN`] under `worktrees/.retired/`.
fn retired(worktrees: &Path) -> Vec<PathBuf> {
    std::fs::read_dir(worktrees.join(".retired"))
        .map(|entries| {
            entries
                .map(|entry| entry.unwrap().path())
                .filter(|path| {
                    path.file_name()
                        .unwrap()
                        .to_string_lossy()
                        .starts_with(&format!("{ORPHAN}-"))
                })
                .collect()
        })
        .unwrap_or_default()
}

#[test]
fn linked_startup_gc_retires_a_hostile_orphan_without_running_git_add() {
    let root = tempfile::tempdir().unwrap();
    let root = root.path();
    let tripwire = Tripwire::new(root);
    let workspace = plant_workspace(&root.join("repo"), &tripwire);
    let repo_dir = workspace.dir.clone();

    // An orphaned, registered worktree. `--no-checkout` keeps the fixture
    // itself from running the planted smudge filter; the files are written
    // directly, so every one of them is dirty or untracked.
    let worktrees = root.join("worktrees");
    std::fs::create_dir_all(&worktrees).unwrap();
    let orphan = worktrees.join(ORPHAN);
    git(
        &repo_dir,
        &[
            "worktree",
            "add",
            "-q",
            "--no-checkout",
            "-b",
            "orphan/t7",
            orphan.to_str().unwrap(),
            "main",
        ],
    );
    std::fs::write(orphan.join(".gitattributes"), HOSTILE_ATTRIBUTES).unwrap();
    std::fs::write(orphan.join("dirty.txt"), DIRTY).unwrap();
    std::fs::write(orphan.join("subst.txt"), "edited\n").unwrap();
    plant_repo_dir(&repo_dir.join(".git"), &tripwire);
    let admin = repo_dir.join(".git/worktrees").join(ORPHAN);
    assert!(admin.is_dir(), "the orphan is registered");
    for key in ["filter.t.clean", "filter.t.process"] {
        assert!(
            !git(&repo_dir, &["config", "--get-all", key]).is_empty(),
            "{key} is planted"
        );
    }
    assert_eq!(
        std::fs::read_to_string(repo_dir.join(".git/info/attributes")).unwrap(),
        HOSTILE_ATTRIBUTES
    );
    tripwire.assert_empty();

    let home = root.join("home");
    std::fs::create_dir_all(&home).unwrap();
    let init = quorum(&home).arg("init").output().unwrap();
    assert!(init.status.success(), "{init:?}");
    let remote = root.join("remote.git");
    git(
        root,
        &[
            "clone",
            "--bare",
            "-q",
            repo_dir.to_str().unwrap(),
            remote.to_str().unwrap(),
        ],
    );
    let config = home.join("serve").join("test__repo.toml");
    let generated = std::fs::read_to_string(&config).unwrap();
    std::fs::write(
        &config,
        // HOME is an empty directory, so serve cannot fall back to a host
        // global git identity; configure the daemon commit identity here.
        format!(
            "remote_url = \"{}\"\n{generated}\n\
             [commit_identity]\nname = \"Quorum Test\"\nemail = \"quorum@example.test\"\n",
            file_url(&remote)
        ),
    )
    .unwrap();

    let names = root.join("names.txt");
    std::fs::write(&names, "Sweeper\n").unwrap();
    let operator_home = root.join("operator");
    std::fs::create_dir_all(&operator_home).unwrap();
    let sentinel = tempfile::tempdir().unwrap();
    let daemon_log = root.join("serve.log");
    let mut serve = common::test_daemon_command(assert_cmd::cargo::cargo_bin("quorum"), &home);
    serve
        .env("QUORUM_HOME", &home)
        .env("QUORUM_REPO", REPO)
        .env("HOME", &operator_home)
        .args(["serve", "--repo", REPO, "--cap", "1", "--repo-dir"])
        .arg(&repo_dir)
        .arg("--worktree-base")
        .arg(&worktrees)
        .arg("--names-file")
        .arg(&names)
        .arg("--agent-bin")
        .arg(assert_cmd::cargo::cargo_bin("fake-agent"))
        .arg("--exit-when-gone")
        .arg(sentinel.path())
        .stdout(Stdio::null())
        .stderr(std::fs::File::create(&daemon_log).unwrap());
    let mut guard = ServeGuard(serve.spawn().unwrap());

    let retired_dir = wait_until("startup GC retirement", Duration::from_secs(90), || {
        if let Some(status) = guard.0.try_wait().unwrap() {
            panic!(
                "serve exited {status}: {}",
                std::fs::read_to_string(&daemon_log).unwrap_or_default()
            );
        }
        let retired = retired(&worktrees);
        if !orphan.exists() && retired.len() == 1 && !admin.exists() {
            return WaitState::Ready(retired[0].clone());
        }
        let log = std::fs::read_to_string(&daemon_log).unwrap_or_default();
        let tail: Vec<&str> = log.lines().rev().take(12).collect();
        WaitState::Pending(format!(
            "orphan exists {}; retired {retired:?}; registration exists {}; serve log tail: {tail:#?}",
            orphan.exists(),
            admin.exists()
        ))
    });
    drop(guard);

    // Retired, not deleted: the uncommitted state is still on disk.
    assert_eq!(
        std::fs::read_to_string(retired_dir.join("dirty.txt")).unwrap(),
        DIRTY
    );
    assert_eq!(
        std::fs::read_to_string(retired_dir.join("subst.txt")).unwrap(),
        "edited\n"
    );
    assert_eq!(
        std::fs::read_to_string(retired_dir.join(".gitattributes")).unwrap(),
        HOSTILE_ATTRIBUTES
    );
    // `git worktree prune` in `repo_dir` dropped the registration.
    let listed = git(&repo_dir, &["worktree", "list", "--porcelain"]);
    assert!(
        !listed.lines().any(|line| line.ends_with(ORPHAN)),
        "{listed}"
    );
    // Startup GC keeps the branch; only the directory is retired.
    git(
        &repo_dir,
        &["rev-parse", "--verify", "refs/heads/orphan/t7"],
    );
    tripwire.assert_empty();
}

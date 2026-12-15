//! Planner archive in linked-worktree mode (sandboxed-workspace plan, slice 2,
//! "Planner archive (linked mode)").
//!
//! `repo_dir` is the planted operator checkout: its `HEAD` is the hand-made
//! `gpgsig` commit, its config sets `gpg.program` (and every other hostile
//! key), and the `gpg` tripwire is first on the daemon's `PATH`. A real
//! `quorum serve` builds the planner view of that commit for a seeded
//! decomposition; the provider binary copies the view it was started in. The
//! build must run no planted program, and `$Format:%G?$` must stay literal.
//! The tripwire also covers the daemon's frozen-base fetch in `repo_dir`,
//! which runs through the shared `git_command` and so must fire none of the
//! planted hooks (`reference-transaction` among them).

mod common;
#[path = "support/hostile_git.rs"]
mod hostile_git;

use common::{wait_until, WaitState};
use hostile_git::*;
use std::path::Path;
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

fn db_path(home: &Path) -> std::path::PathBuf {
    home.join("repos/test__repo/quorum.db")
}

/// A provider stand-in: copy the directory it was started in (the planner
/// view) once, then hand the session to the fake agent.
fn capturing_agent(root: &Path, capture: &Path) -> std::path::PathBuf {
    let path = root.join("capturing-agent");
    let fake_agent = assert_cmd::cargo::cargo_bin("fake-agent");
    write_executable(
        &path,
        &format!(
            "#!/bin/sh\n\
             if [ ! -e '{capture}' ]; then\n\
             \tcp -R \"$PWD\" '{capture}.tmp' && mv '{capture}.tmp' '{capture}'\n\
             fi\n\
             exec '{fake_agent}' \"$@\"\n",
            capture = capture.display(),
            fake_agent = fake_agent.display(),
        ),
    );
    path
}

/// Instruction/config links the fixture points at a sentinel secret. A planner
/// run refuses a view holding them before its provider starts (a separate
/// guard), so the view could never be observed.
const INSTRUCTION_LINKS: &[&str] = &["CLAUDE.md", "AGENTS.md", ".mcp.json"];

/// Make `main` (and so `HEAD`) a child of the planted signed commit with its
/// own hand-made `gpgsig` header, over the planted tree minus
/// [`INSTRUCTION_LINKS`]. Everything the archive could act on stays: the
/// hostile `.gitattributes`, `$Format:%G?$`, `export-ignore`, and `eol=crlf`.
fn signed_head_without_instruction_links(dir: &Path, planted: &str) -> String {
    let listing = git(dir, &["ls-tree", planted]);
    let kept: String = listing
        .lines()
        .filter(|line| {
            let name = line.split('\t').nth(1).unwrap();
            !INSTRUCTION_LINKS.contains(&name)
        })
        .map(|line| format!("{line}\n"))
        .collect();
    assert_eq!(kept.lines().count() + 3, listing.lines().count());
    let tree = git_stdin(dir, &["mktree"], kept.as_bytes());
    let commit = format!(
        "tree {tree}\n\
         parent {planted}\n\
         author Fixture <fixture@example.invalid> 1700000001 +0000\n\
         committer Fixture <fixture@example.invalid> 1700000001 +0000\n\
         gpgsig -----BEGIN PGP SIGNATURE-----\n \n iQEzBAABCAAdFiEEhostile\n -----END PGP SIGNATURE-----\n\
         \n\
         hostile signed planner base\n"
    );
    let head = git_stdin(
        dir,
        &["hash-object", "-t", "commit", "-w", "--stdin"],
        commit.as_bytes(),
    );
    git(dir, &["update-ref", "refs/heads/main", &head]);
    head
}

#[test]
fn linked_planner_archive_of_a_signed_head_runs_no_planted_program() {
    let root = tempfile::tempdir().unwrap();
    let root = root.path();
    let tripwire = Tripwire::new(root);
    let workspace = plant_workspace(&root.join("repo"), &tripwire);
    plant_repo_dir(&workspace.dir.join(".git"), &tripwire);
    let head = signed_head_without_instruction_links(&workspace.dir, &workspace.head);
    assert_eq!(git(&workspace.dir, &["rev-parse", "HEAD"]), head);
    let planted_gpg = git(&workspace.dir, &["config", "--get", "gpg.program"]);
    assert!(planted_gpg.contains("gpg-program"), "{planted_gpg}");
    // The daemon binds the frozen base by fetching `origin/main` from
    // `repo_dir`. That fetch is not the subject here (the push/fetch URL
    // slice owns it), so `origin` is the checkout itself and the planted
    // transport overrides are removed; every other planted key stays.
    let origin = workspace.dir.to_str().unwrap();
    git(
        &workspace.dir,
        &["config", "--replace-all", "remote.origin.url", origin],
    );
    for key in [
        "remote.origin.pushurl",
        "remote.origin.uploadpack",
        "remote.origin.receivepack",
    ] {
        git(&workspace.dir, &["config", "--unset-all", key]);
    }

    let home = root.join("home");
    std::fs::create_dir_all(&home).unwrap();
    let init = quorum(&home).arg("init").output().unwrap();
    assert!(init.status.success(), "{init:?}");
    let created = quorum(&home)
        .args([
            "task-create",
            "--created-by",
            "boss",
            "--title",
            "plan the hostile repository",
        ])
        .output()
        .unwrap();
    assert!(created.status.success(), "{created:?}");
    {
        let conn = quorum_core::db::open(&db_path(&home)).unwrap();
        conn.execute("UPDATE tasks SET status='planning' WHERE id=1", [])
            .unwrap();
        // A freshly frozen graph: the daemon binds `origin/main` (the signed
        // commit) as the frozen base, then builds the planner view of it.
        conn.execute(
            "INSERT INTO task_decompositions(
                 source_task_id,state,planned_source_revision,freeze_active,
                 created_at,updated_at)
             VALUES (1,'draining',1,1,1,1)",
            [],
        )
        .unwrap();
    }

    let names = root.join("names.txt");
    std::fs::write(&names, "Archivist\n").unwrap();
    let worktrees = root.join("worktrees");
    std::fs::create_dir_all(&worktrees).unwrap();
    let sentinel = tempfile::tempdir().unwrap();
    let capture = root.join("captured-view");
    let agent = capturing_agent(root, &capture);
    let path = std::env::join_paths(
        std::iter::once(workspace.gpg_dir.clone())
            .chain(std::env::split_paths(&std::env::var_os("PATH").unwrap())),
    )
    .unwrap();
    let daemon_log = root.join("serve.log");
    let mut serve = common::test_daemon_command(assert_cmd::cargo::cargo_bin("quorum"), &home);
    serve
        .env("QUORUM_HOME", &home)
        .env("QUORUM_REPO", REPO)
        .env("PATH", path)
        .args(["serve", "--repo", REPO, "--cap", "1", "--repo-dir"])
        .arg(&workspace.dir)
        .arg("--worktree-base")
        .arg(&worktrees)
        .arg("--names-file")
        .arg(&names)
        .arg("--agent-bin")
        .arg(&agent)
        .arg("--exit-when-gone")
        .arg(sentinel.path())
        .stdout(Stdio::null())
        .stderr(std::fs::File::create(&daemon_log).unwrap());
    let mut guard = ServeGuard(serve.spawn().unwrap());

    wait_until("the planner view capture", Duration::from_secs(90), || {
        if capture.exists() {
            return WaitState::Ready(());
        }
        if let Some(status) = guard.0.try_wait().unwrap() {
            panic!(
                "serve exited {status}: {}",
                std::fs::read_to_string(&daemon_log).unwrap_or_default()
            );
        }
        let conn = quorum_core::db::open(&db_path(&home)).unwrap();
        let failed: Option<String> = conn
            .query_row(
                "SELECT reason_code||': '||summary FROM decomposition_attempts
                 WHERE reason_code IN ('frozen-view','planner-prompt')",
                [],
                |row| row.get(0),
            )
            .ok();
        if let Some(failed) = failed {
            panic!("planner view was not built: {failed}");
        }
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
        let log = std::fs::read_to_string(&daemon_log).unwrap_or_default();
        let tail: Vec<&str> = log.lines().rev().take(12).collect();
        WaitState::Pending(format!(
            "no capture yet; graph {graph:?}; attempts {attempts:#?}; serve log tail: {tail:#?}"
        ))
    });
    drop(guard);
    let frozen: String = quorum_core::db::open(&db_path(&home))
        .unwrap()
        .query_row(
            "SELECT frozen_base_sha FROM task_decompositions WHERE source_task_id=1",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(frozen, head, "the view is not of the signed commit");

    // The view is the signed commit's tree, verbatim.
    assert_eq!(
        std::fs::read_to_string(capture.join("subst.txt")).unwrap(),
        "commit $Format:%H$ sig $Format:%G?$\n",
        "planner view expanded export-subst"
    );
    assert!(
        capture.join("ignored.txt").exists(),
        "export-ignore applied"
    );
    assert_eq!(
        std::fs::read_to_string(capture.join("crlf.txt")).unwrap(),
        "line one\nline two\n",
        "eol=crlf applied"
    );
    tripwire.assert_empty();
}

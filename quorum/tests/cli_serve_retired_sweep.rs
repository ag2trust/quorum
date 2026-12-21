//! Linked-mode `.retired/` is swept while `quorum serve` keeps running.
//!
//! A worker that dies mid-task is torn down and its worktree retired into
//! `<worktree_base>/.retired/<name>-<unix millis>`. With the retention
//! shortened through `QUORUM_TEST_RETIRED_SWEEP_SECS`, the same daemon process
//! (never restarted) must delete that retired tree, while an entry whose name
//! carries no retirement time is left alone and reported.

mod common;

use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::mpsc;
use std::time::{Duration, Instant};

/// Kill-on-drop guard for a serve child process.
struct ServeGuard {
    child: std::process::Child,
}

impl Drop for ServeGuard {
    fn drop(&mut self) {
        if self.child.try_wait().ok().flatten().is_none() {
            unsafe {
                libc::kill(self.child.id() as libc::pid_t, libc::SIGKILL);
            }
            let _ = self.child.wait();
        }
    }
}

fn cargo_bin(name: &str) -> PathBuf {
    assert_cmd::cargo::cargo_bin(name)
}

fn git(dir: &Path, args: &[&str]) {
    let status = Command::new("git")
        .arg("-C")
        .arg(dir)
        .args(args)
        .env("GIT_AUTHOR_NAME", "Test")
        .env("GIT_AUTHOR_EMAIL", "test@test.com")
        .env("GIT_COMMITTER_NAME", "Test")
        .env("GIT_COMMITTER_EMAIL", "test@test.com")
        .status()
        .unwrap();
    assert!(status.success(), "git {args:?} failed");
}

fn init_git_repo(dir: &Path) {
    git(dir, &["init", "-q", "-b", "main"]);
    git(dir, &["commit", "-q", "--allow-empty", "-m", "init"]);
    let url = format!("file://{}", dir.display());
    git(dir, &["remote", "add", "origin", &url]);
    git(dir, &["fetch", "-q", "origin"]);
}

fn retired_entries(wt_base: &Path, prefix: &str) -> Vec<PathBuf> {
    let Ok(entries) = std::fs::read_dir(wt_base.join(".retired")) else {
        return Vec::new();
    };
    let mut paths: Vec<PathBuf> = entries
        .map(|entry| entry.unwrap().path())
        .filter(|path| {
            path.file_name()
                .unwrap()
                .to_string_lossy()
                .starts_with(prefix)
        })
        .collect();
    paths.sort();
    paths
}

#[test]
fn torn_down_worktree_is_swept_from_retired_without_a_restart() {
    let home = tempfile::tempdir().unwrap();
    let repo_dir = tempfile::tempdir().unwrap();
    let wt_base = tempfile::tempdir().unwrap();
    init_git_repo(repo_dir.path());
    let names_file = home.path().join("names.txt");
    {
        let mut f = std::fs::File::create(&names_file).unwrap();
        for i in 0..20 {
            writeln!(f, "Agent{i}").unwrap();
        }
    }
    // A retired entry without a retirement time: never removed, only reported.
    let stray = wt_base.path().join(".retired").join("stray");
    std::fs::create_dir_all(&stray).unwrap();
    std::fs::write(stray.join("keep"), b"keep").unwrap();

    let status = Command::new(cargo_bin("quorum"))
        .env("QUORUM_HOME", home.path())
        .env("QUORUM_REPO", "test/repo")
        .arg("init")
        .status()
        .unwrap();
    assert!(status.success());
    // Keep the worktree disk out of CRITICAL, so the sweep exercised here is
    // the periodic retention path, not the zero-retention disk-pressure one.
    let config = home.path().join("serve").join("test__repo.toml");
    let scaffold = std::fs::read_to_string(&config).unwrap();
    std::fs::write(
        &config,
        format!("disk_warn_free_gib = 2\ndisk_critical_free_gib = 1\n{scaffold}"),
    )
    .unwrap();

    let mut task = Command::new(cargo_bin("quorum"))
        .env("QUORUM_HOME", home.path())
        .env("QUORUM_REPO", "test/repo")
        .args([
            "task-create",
            "--title",
            "Retired sweep test",
            "--created-by",
            "TestCreator",
            "--body-stdin",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    // Marker recognized by fake_agent: emit assistant then exit(1).
    task.stdin
        .take()
        .unwrap()
        .write_all(b"DIE_MID_TURN please crash me")
        .unwrap();
    let out = task.wait_with_output().unwrap();
    assert!(
        out.status.success(),
        "task-create failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );

    let sentinel = tempfile::tempdir().unwrap();
    let mut child = common::test_daemon_command(cargo_bin("quorum"), home.path())
        .env("QUORUM_HOME", home.path())
        .env("QUORUM_REPO", "test/repo")
        .env("QUORUM_TEST_RETIRED_SWEEP_SECS", "1")
        .args([
            "serve",
            "--repo",
            "test/repo",
            "--cap",
            "1",
            "--repo-dir",
            &repo_dir.path().to_string_lossy(),
            "--worktree-base",
            &wt_base.path().to_string_lossy(),
            "--names-file",
            &names_file.to_string_lossy(),
            "--agent-bin",
            &cargo_bin("fake-agent").to_string_lossy(),
            "--exit-when-gone",
            &sentinel.path().to_string_lossy(),
        ])
        .stderr(Stdio::piped())
        .stdout(Stdio::null())
        .spawn()
        .unwrap();
    let stderr = child.stderr.take().unwrap();
    let mut guard = ServeGuard { child };
    let (tx, rx) = mpsc::channel::<String>();
    std::thread::spawn(move || {
        for line in BufReader::new(stderr).lines().map_while(Result::ok) {
            if tx.send(line).is_err() {
                break;
            }
        }
    });

    let mut lines = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(60);
    let mut worktree: Option<PathBuf> = None;
    let mut retired: Option<PathBuf> = None;
    let mut swept = false;
    while Instant::now() < deadline {
        common::drain_pending_lines(&rx, &mut lines);
        if worktree.is_none() {
            worktree = lines.iter().find_map(|line| {
                line.split("worktree provisioned at ")
                    .nth(1)
                    .map(|path| PathBuf::from(path.trim()))
            });
        }
        if let (Some(wt), None) = (worktree.as_ref(), retired.as_ref()) {
            let name = wt.file_name().unwrap().to_string_lossy().into_owned();
            retired = retired_entries(wt_base.path(), &format!("{name}-"))
                .into_iter()
                .next();
        }
        if let Some(path) = retired.as_ref() {
            let removed = format!("retired sweep removed {}", path.display());
            if std::fs::symlink_metadata(path).is_err()
                && lines.iter().any(|line| line.contains(&removed))
            {
                swept = true;
                break;
            }
        }
        assert!(
            guard.child.try_wait().unwrap().is_none(),
            "serve exited; lines: {lines:?}"
        );
        std::thread::sleep(Duration::from_millis(50));
    }
    common::drain_pending_lines(&rx, &mut lines);
    // The sweep happened in the same, still running, daemon process.
    common::record_process_state(&mut guard.child, &mut lines, "after sweep");
    let alive = guard.child.try_wait().unwrap().is_none();
    unsafe {
        libc::kill(guard.child.id() as libc::pid_t, libc::SIGINT);
    }
    let _ = guard.child.wait();
    common::drain_pending_lines(&rx, &mut lines);

    let retired = retired.unwrap_or_else(|| panic!("no worktree was retired; lines: {lines:?}"));
    assert!(
        swept,
        "{} was never swept; lines: {lines:?}",
        retired.display()
    );
    assert!(alive, "the daemon must still be running; lines: {lines:?}");
    let removed = format!("retired sweep removed {} (retention 1s)", retired.display());
    assert!(
        lines.iter().any(|line| line.contains(&removed)),
        "missing `{removed}`; lines: {lines:?}"
    );
    // The stray entry is reported, never removed, and did not abort the sweep.
    assert_eq!(std::fs::read(stray.join("keep")).unwrap(), b"keep");
    assert!(
        lines
            .iter()
            .any(|line| line.contains("retired sweep kept") && line.contains("stray")),
        "the stray entry must be reported; lines: {lines:?}"
    );
}

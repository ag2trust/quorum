//! Integration tests for `quorum serve`.

mod common;

use std::io::{BufRead, BufReader, Write};
use std::process::{Command, Stdio};
use std::time::Duration;

fn cargo_bin() -> std::path::PathBuf {
    assert_cmd::cargo::cargo_bin("quorum")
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
    // Create origin/main ref so `serve` can provision worktrees from it
    Command::new("git")
        .args(["-C", &d, "remote", "add", "origin", &format!("file://{d}")])
        .status()
        .unwrap();
    Command::new("git")
        .args(["-C", &d, "fetch", "origin"])
        .status()
        .unwrap();
}

#[test]
fn serve_boots_and_stops_on_sigint() {
    let home = tempfile::tempdir().unwrap();
    let repo_dir = tempfile::tempdir().unwrap();
    let wt_base = tempfile::tempdir().unwrap();

    init_git_repo(repo_dir.path());
    let names_file = write_names_file(home.path());

    let init_status = Command::new(cargo_bin())
        .env("QUORUM_HOME", home.path())
        .env("QUORUM_REPO", "test/repo")
        .arg("init")
        .status()
        .unwrap();
    assert!(init_status.success(), "init failed");

    let sentinel = tempfile::tempdir().unwrap();
    let sentinel_path = sentinel.path().to_string_lossy().to_string();

    let mut child = common::test_daemon_command(cargo_bin(), home.path())
        .env("QUORUM_HOME", home.path())
        .env("QUORUM_REPO", "test/repo")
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
            "--exit-when-gone",
            &sentinel_path,
        ])
        .stderr(Stdio::piped())
        .stdout(Stdio::null())
        .spawn()
        .unwrap();

    let stderr = child.stderr.take().unwrap();
    let mut reader = BufReader::new(stderr);

    let mut banner_found = false;
    // 15s matches the banner-wait ceiling used by other serve smoke tests
    // (cli_serve_config, cli_serve_mailbox). 5s was fragile on CI runners
    // whose cold-cache disk + parallel test-binary contention pushes the
    // debug-build boot past the debug-build startup budget on GitHub Actions.
    let banner_budget = common::timing::budget(Duration::from_secs(15));
    let deadline = common::timing::deadline(Duration::from_secs(15));
    loop {
        if std::time::Instant::now() > deadline {
            child.kill().ok();
            panic!("serve did not print 'serving' banner within {banner_budget:?}");
        }
        let mut line = String::new();
        match reader.read_line(&mut line) {
            Ok(0) => break,
            Ok(_) => {
                if line.contains("serving") {
                    banner_found = true;
                    break;
                }
            }
            Err(_) => break,
        }
    }
    assert!(banner_found, "serve did not print 'serving' banner");

    unsafe {
        libc::kill(child.id() as libc::pid_t, libc::SIGINT);
    }

    let drain = std::thread::spawn(move || {
        let mut sink = String::new();
        loop {
            match reader.read_line(&mut sink) {
                Ok(0) | Err(_) => break,
                Ok(_) => {}
            }
        }
    });

    let shutdown_started = std::time::Instant::now();
    let shutdown_budget = common::timing::budget(Duration::from_secs(10));
    let deadline = common::timing::deadline(Duration::from_secs(10));
    loop {
        match child.try_wait().unwrap() {
            Some(status) => {
                drain.join().ok();
                assert!(status.success(), "serve exited with non-zero: {status}");
                return;
            }
            None => {
                if std::time::Instant::now() > deadline {
                    child.kill().ok();
                    drain.join().ok();
                    panic!(
                        "serve did not exit within {shutdown_budget:?} after SIGINT; \\
                         elapsed={:?}",
                        shutdown_started.elapsed()
                    );
                }
                std::thread::sleep(Duration::from_millis(50));
            }
        }
    }
}

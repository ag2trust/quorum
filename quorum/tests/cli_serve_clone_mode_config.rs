//! `quorum serve` workspace keys and the hidden `--incomplete-clone-mode`
//! gate (sandboxed-workspace plan §7): the gate refuses clone mode without
//! the flag (exit 2), a rejected `remote_url` is exit 2, a `worktree_base`
//! enclosed by a git repository refuses startup with exit 2, and a tampered
//! private repository refuses startup with exit 3.

use std::io::{BufRead, BufReader};
use std::process::{Command, Output, Stdio};
use std::time::{Duration, Instant};

const ROUTING_POLICY: &str = r#"
[model_profiles.primary]
runner = "codex"
model = "gpt-5.6-sol"
effort = "high"
[routing.classifier]
primary = 100
[routing.planner]
primary = 100
[routing.collector]
primary = 100
[routing.worker.1]
primary = 100
[routing.worker.2]
primary = 100
[routing.worker.3]
primary = 100
[routing.worker.4]
primary = 100
[routing.worker.5]
primary = 100
[routing.reviewer.1]
primary = 100
[routing.reviewer.2]
primary = 100
[routing.reviewer.3]
primary = 100
[routing.reviewer.4]
primary = 100
[routing.reviewer.5]
primary = 100
"#;

struct Fixture {
    home: tempfile::TempDir,
    repo_dir: tempfile::TempDir,
    wt_base: tempfile::TempDir,
}

impl Fixture {
    fn new() -> Self {
        Fixture {
            home: tempfile::tempdir().unwrap(),
            repo_dir: tempfile::tempdir().unwrap(),
            wt_base: tempfile::tempdir().unwrap(),
        }
    }

    fn private_repo(&self) -> std::path::PathBuf {
        self.home.path().join("private").join("repository.git")
    }

    /// Top-level workspace keys are written before the routing tables;
    /// `tables` (e.g. `[workspace_limits]`) after them.
    fn config(&self, top: &str, tables: &str) -> std::path::PathBuf {
        let path = self.home.path().join("serve.toml");
        std::fs::write(
            &path,
            format!(
                "repo = \"test/repo\"\nrepo_dir = \"{}\"\nworktree_base = \"{}\"\n\
                 [commit_identity]\nname = \"Quorum Test\"\nemail = \"quorum@example.test\"\n\
                 {ROUTING_POLICY}\n{tables}\n",
                self.repo_dir.path().display(),
                self.wt_base.path().display(),
            )
            .replacen("repo = ", &format!("{top}\nrepo = "), 1),
        )
        .unwrap();
        path
    }

    fn command(&self, config: &std::path::Path, extra: &[&str]) -> Command {
        let mut command = Command::new(assert_cmd::cargo::cargo_bin("quorum"));
        command
            .env("QUORUM_HOME", self.home.path())
            .env_remove("QUORUM_REPO")
            .arg("serve")
            .arg("--config")
            .arg(config)
            .args(extra);
        command
    }

    fn run(&self, config: &std::path::Path, extra: &[&str]) -> Output {
        self.command(config, extra).output().unwrap()
    }
}

fn stderr(output: &Output) -> String {
    String::from_utf8_lossy(&output.stderr).into_owned()
}

/// A valid private repository pre-created the way the daemon creates it.
fn create_private_repo(fixture: &Fixture) -> std::path::PathBuf {
    let path = fixture.private_repo();
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    let state = fixture.home.path().join("hardened-state");
    std::fs::create_dir_all(&state).unwrap();
    let hardened = quorum_core::git::HardenedGit::startup(
        "git",
        &state,
        quorum_core::git::WorkspaceMode::Clone,
    )
    .unwrap();
    quorum_core::private_repo::PrivateRepo::create(
        &hardened,
        &path,
        quorum_core::git::ObjectFormat::Sha1,
    )
    .unwrap();
    path
}

#[test]
fn clone_mode_without_gate_flag_exits_2_and_flag_is_hidden() {
    let fixture = Fixture::new();
    let config = fixture.config(
        &format!(
            "workspace_mode = \"clone\"\nprivate_repo = \"{}\"\nremote_url = \"https://example.test/o/r.git\"",
            fixture.private_repo().display()
        ),
        "",
    );
    let output = fixture.run(&config, &[]);
    assert_eq!(output.status.code(), Some(2), "{output:?}");
    assert!(
        stderr(&output).contains("is not available yet"),
        "{output:?}"
    );
    assert!(
        !fixture.private_repo().exists(),
        "the gate must refuse before any private repository is created"
    );

    let help = Command::new(assert_cmd::cargo::cargo_bin("quorum"))
        .args(["serve", "--help"])
        .output()
        .unwrap();
    assert!(help.status.success(), "{help:?}");
    assert!(
        !String::from_utf8_lossy(&help.stdout).contains("incomplete-clone-mode"),
        "the gate flag must be hidden from help"
    );
}

#[test]
fn workspace_keys_reject_bad_values_with_exit_2() {
    let fixture = Fixture::new();
    for (top, tables, needle) in [
        ("workspace_mode = \"sandbox\"", "", "workspace_mode must be"),
        (
            "git_transport_config = \"none\"",
            "",
            "git_transport_config must be",
        ),
        (
            "private_repo = \"relative/repo.git\"",
            "",
            "private_repo must be an absolute path",
        ),
        ("", "[workspace_limits]\nmax_bundle = 1", "unknown field"),
        (
            "",
            "[workspace_limits]\nmax_objects = 0",
            "max_objects must be greater than 0",
        ),
        (
            "",
            "[workspace_limits]\nmax_export_bytes = 0",
            "max_export_bytes must be greater than 0",
        ),
        (
            "",
            "[workspace_limits]\ngit_fsck_ignore = [\"bad id\"]",
            "git_fsck_ignore",
        ),
    ] {
        let config = fixture.config(top, tables);
        let output = fixture.run(&config, &["--incomplete-clone-mode"]);
        assert_eq!(output.status.code(), Some(2), "{top} {tables}: {output:?}");
        assert!(stderr(&output).contains(needle), "{needle}: {output:?}");
    }
}

#[test]
fn rejected_remote_urls_exit_2_under_the_gate() {
    let fixture = Fixture::new();
    for url in [
        "ext::sh -c touch% /tmp/pwned",
        "fd::17",
        "-oProxyCommand=x",
        "",
    ] {
        let config = fixture.config(
            &format!(
                "workspace_mode = \"clone\"\nprivate_repo = \"{}\"\nremote_url = \"{url}\"",
                fixture.private_repo().display()
            ),
            "",
        );
        let output = fixture.run(&config, &["--incomplete-clone-mode"]);
        assert_eq!(output.status.code(), Some(2), "{url:?}: {output:?}");
        assert!(
            stderr(&output).contains("remote_url"),
            "{url:?}: {output:?}"
        );
        assert!(!fixture.private_repo().exists(), "{url:?}");
    }

    // Derivation (no remote_url) from a repo_dir with no .git is exit 2.
    let config = fixture.config(
        &format!(
            "workspace_mode = \"clone\"\nprivate_repo = \"{}\"",
            fixture.private_repo().display()
        ),
        "",
    );
    let output = fixture.run(&config, &["--incomplete-clone-mode"]);
    assert_eq!(output.status.code(), Some(2), "{output:?}");
    assert!(
        stderr(&output).contains("set remote_url explicitly"),
        "{output:?}"
    );
}

#[test]
fn enclosing_repository_refuses_startup_with_exit_2() {
    let fixture = Fixture::new();
    // A scratch repository, with a decoy `remote.origin.url`, encloses the
    // configured worktree_base: startup must refuse before running any git
    // command against it or touching the private repository.
    let scratch = tempfile::tempdir().unwrap();
    let init = Command::new("git")
        .args(["init", "--quiet"])
        .arg(scratch.path())
        .output()
        .unwrap();
    assert!(init.status.success(), "{init:?}");
    let remote = Command::new("git")
        .arg("-C")
        .arg(scratch.path())
        .args([
            "remote",
            "add",
            "origin",
            "https://example.test/decoy/decoy.git",
        ])
        .output()
        .unwrap();
    assert!(remote.status.success(), "{remote:?}");
    let scratch_canon = scratch.path().canonicalize().unwrap();
    let worktree_base = scratch_canon.join("worktrees");
    std::fs::create_dir_all(&worktree_base).unwrap();

    let config = fixture.home.path().join("serve.toml");
    std::fs::write(
        &config,
        format!(
            "repo = \"test/repo\"\nworkspace_mode = \"clone\"\nprivate_repo = \"{}\"\n\
             remote_url = \"https://example.test/o/r.git\"\nrepo_dir = \"{}\"\n\
             worktree_base = \"{}\"\n\
             [commit_identity]\nname = \"Quorum Test\"\nemail = \"quorum@example.test\"\n\
             {ROUTING_POLICY}\n",
            fixture.private_repo().display(),
            fixture.repo_dir.path().display(),
            worktree_base.display(),
        ),
    )
    .unwrap();

    let output = fixture.run(&config, &["--incomplete-clone-mode"]);
    assert_eq!(output.status.code(), Some(2), "{output:?}");
    let expected_git = scratch_canon.join(".git");
    assert!(
        stderr(&output).contains(&expected_git.display().to_string()),
        "{:?}",
        stderr(&output)
    );
    assert!(
        !fixture.private_repo().exists(),
        "the enclosing-repository check must refuse before any private repository is created"
    );

    // The test-only seam bypasses the refusal; startup proceeds past it and
    // on to creating and verifying the private repository, so the daemon
    // keeps running instead of exiting. Poll stderr with a deadline, as
    // `absent_private_repo_is_created_and_verified` does, rather than
    // waiting for the long-running process to exit on its own.
    std::fs::create_dir_all(fixture.private_repo().parent().unwrap()).unwrap();
    let mut child = fixture
        .command(
            &config,
            &["--incomplete-clone-mode", "--skip-enclosing-repo-check"],
        )
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut reader = BufReader::new(child.stderr.take().unwrap());
    let deadline = Instant::now() + Duration::from_secs(30);
    let mut lines = Vec::new();
    let mut verified = false;
    while Instant::now() < deadline {
        let mut line = String::new();
        match reader.read_line(&mut line) {
            Ok(0) | Err(_) => break,
            Ok(_) => {
                assert!(
                    !line.contains("is inside a git repository"),
                    "the seam must bypass the enclosing-repository refusal: {line}"
                );
                verified = line.contains("verified private repository");
                lines.push(line);
                if verified {
                    break;
                }
            }
        }
    }
    let _ = child.kill();
    let _ = child.wait();
    assert!(
        verified,
        "the seam must let startup proceed past the enclosing-repository check: {lines:?}"
    );
}

#[test]
fn enclosing_repository_refuses_startup_with_relative_nonexistent_worktree_base() {
    // Reproduces the pre-first-run state: `worktree_base` is relative and
    // does not exist yet, several levels below the process's cwd, which
    // itself sits inside a scratch repository several levels further up.
    // A `canonicalize()`-then-fallback-to-the-raw-path implementation walks
    // only the short relative component chain and never reaches the real
    // (cwd-relative) `.git` several hops above; resolving to an absolute
    // path first is required to find it.
    let fixture = Fixture::new();
    let scratch = tempfile::tempdir().unwrap();
    let init = Command::new("git")
        .args(["init", "--quiet"])
        .arg(scratch.path())
        .output()
        .unwrap();
    assert!(init.status.success(), "{init:?}");
    let remote = Command::new("git")
        .arg("-C")
        .arg(scratch.path())
        .args([
            "remote",
            "add",
            "origin",
            "https://example.test/decoy/decoy.git",
        ])
        .output()
        .unwrap();
    assert!(remote.status.success(), "{remote:?}");
    let scratch_canon = scratch.path().canonicalize().unwrap();
    let cwd = scratch_canon.join("run");
    std::fs::create_dir_all(&cwd).unwrap();

    let config = fixture.home.path().join("serve.toml");
    std::fs::write(
        &config,
        format!(
            "repo = \"test/repo\"\nworkspace_mode = \"clone\"\nprivate_repo = \"{}\"\n\
             remote_url = \"https://example.test/o/r.git\"\nrepo_dir = \"{}\"\n\
             worktree_base = \"deep/within/clone\"\n\
             [commit_identity]\nname = \"Quorum Test\"\nemail = \"quorum@example.test\"\n\
             {ROUTING_POLICY}\n",
            fixture.private_repo().display(),
            fixture.repo_dir.path().display(),
        ),
    )
    .unwrap();

    let output = fixture
        .command(&config, &["--incomplete-clone-mode"])
        .current_dir(&cwd)
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(2), "{output:?}");
    let expected_git = scratch_canon.join(".git");
    assert!(
        stderr(&output).contains(&expected_git.display().to_string()),
        "{:?}",
        stderr(&output)
    );
    assert!(
        !fixture.private_repo().exists(),
        "the enclosing-repository check must refuse before any private repository is created"
    );
}

#[test]
fn tampered_private_repo_states_exit_3_at_startup() {
    type Plant = fn(&std::path::Path);
    let plants: [(&str, Plant); 5] = [
        ("hooks", |repo| {
            std::fs::create_dir(repo.join("hooks")).unwrap();
            std::fs::write(repo.join("hooks/post-checkout"), "#!/bin/sh\n").unwrap();
        }),
        ("info/attributes", |repo| {
            std::fs::create_dir_all(repo.join("info")).unwrap();
            std::fs::write(repo.join("info/attributes"), "* filter=x\n").unwrap();
        }),
        ("objects/info/alternates", |repo| {
            std::fs::create_dir_all(repo.join("objects/info")).unwrap();
            std::fs::write(repo.join("objects/info/alternates"), "/tmp\n").unwrap();
        }),
        ("shallow", |repo| {
            std::fs::write(repo.join("shallow"), "").unwrap();
        }),
        ("unknown config key", |repo| {
            let mut config = std::fs::read_to_string(repo.join("config")).unwrap();
            config.push_str("[core]\n\tfsmonitor = /tmp/x\n");
            std::fs::write(repo.join("config"), config).unwrap();
        }),
    ];
    for (name, plant) in plants {
        let fixture = Fixture::new();
        let repo = create_private_repo(&fixture);
        plant(&repo);
        let config = fixture.config(
            &format!(
                "workspace_mode = \"clone\"\nprivate_repo = \"{}\"\nremote_url = \"https://example.test/o/r.git\"",
                repo.display()
            ),
            "",
        );
        let output = fixture.run(&config, &["--incomplete-clone-mode"]);
        assert_eq!(output.status.code(), Some(3), "{name}: {output:?}");
        assert!(
            stderr(&output).contains("private repository"),
            "{name}: {output:?}"
        );
    }

    // Overlap: a private repository inside worktree_base.
    let fixture = Fixture::new();
    let inside = fixture.wt_base.path().join("repository.git");
    let config = fixture.config(
        &format!(
            "workspace_mode = \"clone\"\nprivate_repo = \"{}\"\nremote_url = \"https://example.test/o/r.git\"",
            inside.display()
        ),
        "",
    );
    let output = fixture.run(&config, &["--incomplete-clone-mode"]);
    assert_eq!(output.status.code(), Some(3), "overlap: {output:?}");
    assert!(
        stderr(&output).contains("overlaps worktree_base"),
        "{output:?}"
    );
}

/// Under the gate, an absent private repository is created and verified, and
/// startup proceeds past the check with every new key set.
#[test]
fn absent_private_repo_is_created_and_verified() {
    let fixture = Fixture::new();
    let config = fixture.config(
        &format!(
            "workspace_mode = \"clone\"\nprivate_repo = \"{}\"\n\
             remote_url = \"https://example.test/o/r.git\"\ngit_transport_config = \"hermetic\"",
            fixture.private_repo().display()
        ),
        "[workspace_limits]\nmax_objects = 10\nmax_inflated_bytes = 20\n\
         max_export_bytes = 30\ngit_fsck_ignore = [\"missingEmail\"]",
    );
    std::fs::create_dir_all(fixture.private_repo().parent().unwrap()).unwrap();
    let mut child = fixture
        .command(&config, &["--incomplete-clone-mode"])
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut reader = BufReader::new(child.stderr.take().unwrap());
    let deadline = Instant::now() + Duration::from_secs(30);
    let mut lines = Vec::new();
    let mut verified = false;
    while Instant::now() < deadline {
        let mut line = String::new();
        match reader.read_line(&mut line) {
            Ok(0) | Err(_) => break,
            Ok(_) => {
                verified = line.contains("verified private repository");
                lines.push(line);
                if verified {
                    break;
                }
            }
        }
    }
    let _ = child.kill();
    let _ = child.wait();
    assert!(
        verified,
        "startup must verify the private repository: {lines:?}"
    );
    let all = lines.concat();
    assert!(all.contains("created private repository"), "{all}");
    assert!(fixture.private_repo().join("config").is_file());
    assert!(!fixture.private_repo().join("hooks").exists());
}

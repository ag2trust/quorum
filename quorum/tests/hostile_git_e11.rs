//! EMPTY-DIR row E11 (sandboxed-workspace plan §4): `validate_target_branch`
//! runs `git check-ref-format --branch` under the local profile from the
//! process empty directory, so a hostile repository in the process cwd or a
//! hostile parent environment is never discovered or consulted.
//!
//! This binary holds exactly one test because it plants variables and the
//! working directory of its own process, which every thread shares.

#[path = "support/hostile_git.rs"]
mod hostile_git;

use hostile_git::*;
use quorum_core::git::process_empty_dir;
use quorum_core::tasks::validate_target_branch;
use std::path::Path;
use std::process::Command;

/// Branch a planted HEAD reflog names as the previous checkout, so `@{-1}`
/// resolves to it wherever the planted repository is discovered or named.
const TRAP_BRANCH: &str = "planted-previous";

fn plant_previous_branch(git_dir: &Path, head: &str) {
    use std::io::Write;
    let logs = git_dir.join("logs");
    std::fs::create_dir_all(&logs).unwrap();
    let zero = "0".repeat(40);
    let mut log = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(logs.join("HEAD"))
        .unwrap();
    writeln!(
        log,
        "{zero} {head} Fixture <fixture@example.invalid> 1700000000 +0000\t\
         checkout: moving from {TRAP_BRANCH} to main"
    )
    .unwrap();
}

/// What the legacy inherited-cwd, inherited-env spawn printed for `@{-1}`.
fn legacy_previous_branch(cwd: &Path, env: &[(String, std::ffi::OsString)]) -> String {
    let output = Command::new(real_git())
        .current_dir(cwd)
        .envs(env.iter().map(|(k, v)| (k, v)))
        .args(["-c", "core.fsmonitor=false", "check-ref-format", "--branch"])
        .arg("@{-1}")
        .output()
        .unwrap();
    assert!(output.status.success(), "legacy probe: {}", stderr(&output));
    String::from_utf8(output.stdout).unwrap().trim().to_string()
}

#[test]
fn validate_target_branch_ignores_a_planted_cwd_repository_and_parent_environment() {
    let real = real_git();
    let root = tempfile::tempdir().unwrap();
    let root = root.path();
    let tripwire = Tripwire::new(root);
    let workspace = plant_workspace(&root.join("workspace"), &tripwire);
    plant_repo_dir(&workspace.dir.join(".git"), &tripwire);
    plant_previous_branch(&workspace.dir.join(".git"), &workspace.head);
    let home = root.join("home");
    plant_operator(&home, &tripwire, &file_url(&workspace.dir), &["insteadOf"]);
    let planted = plant_parent_env(root, &tripwire);
    plant_previous_branch(&root.join("attacker.git"), &workspace.head);

    // The plant is live: the legacy spawn resolves `@{-1}` through the cwd
    // repository and through the planted GIT_DIR.
    assert_eq!(legacy_previous_branch(&workspace.dir, &[]), TRAP_BRANCH);
    assert_eq!(legacy_previous_branch(root, &planted), TRAP_BRANCH);

    // A wrapper git first on PATH records each child's cwd, argv, and env.
    let dumps = root.join("dumps");
    std::fs::create_dir_all(&dumps).unwrap();
    let wrapper = root.join("wrapper/git");
    write_executable(
        &wrapper,
        &format!(
            "#!/bin/sh\nd='{}'/$$\nmkdir \"$d\"\npwd -P > \"$d/cwd\"\n\
             printf '%s\\n' \"$@\" > \"$d/argv\"\n/usr/bin/env > \"$d/env\"\n\
             exec '{}' \"$@\"\n",
            dumps.display(),
            real.display()
        ),
    );
    let path = std::env::join_paths([
        wrapper.parent().unwrap().to_path_buf(),
        workspace.gpg_dir.clone(),
        real.parent().unwrap().to_path_buf(),
        "/usr/bin".into(),
        "/bin".into(),
    ])
    .unwrap();
    std::env::set_var("PATH", &path);
    std::env::set_var("HOME", &home);
    for (key, value) in &planted {
        std::env::set_var(key, value);
    }
    std::env::set_current_dir(&workspace.dir).unwrap();

    for branch in ["main", "develop", "feature/x-1", TRAP_BRANCH] {
        validate_target_branch(branch).unwrap_or_else(|e| panic!("{branch:?}: {e}"));
    }
    for branch in [
        "@{-1}",
        "HEAD",
        "a..b",
        "main.lock",
        "-main",
        "@",
        "origin/main",
        "refs/heads/main",
        "",
    ] {
        assert!(
            validate_target_branch(branch).is_err(),
            "must reject {branch:?}"
        );
    }

    let empty = process_empty_dir().unwrap();
    let cwd = std::fs::canonicalize(empty.path()).unwrap();
    let git_dir_arg = format!("--git-dir={}", empty.git_dir().display());
    let ceiling = format!("GIT_CEILING_DIRECTORIES={}", empty.state_dir().display());
    let mut check_ref_format_runs = 0;
    for dump in std::fs::read_dir(&dumps).unwrap() {
        let dump = dump.unwrap().path();
        let read = |name: &str| std::fs::read_to_string(dump.join(name)).unwrap();
        assert_eq!(Path::new(read("cwd").trim()), cwd, "cwd of {dump:?}");
        let argv = read("argv");
        let env = read("env");
        let keys: Vec<&str> = env.lines().filter_map(|l| l.split('=').next()).collect();
        for (key, _) in &planted {
            assert!(!keys.contains(&key.as_str()), "{key} leaked: {env}");
        }
        assert!(env.lines().any(|l| l == ceiling), "{env}");
        assert!(
            env.lines()
                .any(|l| l == format!("HOME={}", empty.path().display())),
            "{env}"
        );
        if argv.lines().any(|a| a == "check-ref-format") {
            check_ref_format_runs += 1;
            assert!(argv.lines().any(|a| a == git_dir_arg), "{argv}");
        }
    }
    // Every case that reached git: the four accepts plus the four rejects
    // the pre-checks leave to git.
    assert_eq!(check_ref_format_runs, 8);
    assert!(std::fs::symlink_metadata(empty.git_dir()).is_err());
    empty.verify().unwrap();
    tripwire.assert_empty();
}

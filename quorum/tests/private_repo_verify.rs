//! Private repository create, startup verification, `resolve`, and
//! `is_ancestor` (sandboxed-workspace plan §7, "Tampered state").
//!
//! Every tampered state is its own test asserting the exit-3 error class.

#[path = "support/hostile_git.rs"]
mod hostile_git;

use hostile_git::*;
use quorum_core::error::QuorumError;
use quorum_core::git::{HardenedGit, ObjectFormat, WorkspaceMode};
use quorum_core::private_repo::{PrivateRepo, VerifyPaths};
use std::ffi::OsString;
use std::path::{Path, PathBuf};
use tempfile::TempDir;

struct Fixture {
    root: TempDir,
    tripwire: Tripwire,
    hardened: HardenedGit,
}

impl Fixture {
    fn new() -> Self {
        let root = tempfile::tempdir().unwrap();
        let tripwire = Tripwire::new(root.path());
        let state = root.path().join("state");
        let home = root.path().join("home");
        std::fs::create_dir_all(&state).unwrap();
        std::fs::create_dir_all(&home).unwrap();
        let path = std::env::join_paths([
            real_git().parent().unwrap().to_path_buf(),
            PathBuf::from("/usr/bin"),
            PathBuf::from("/bin"),
        ])
        .unwrap();
        let env: Vec<(OsString, OsString)> = vec![
            ("PATH".into(), path),
            ("HOME".into(), home.into()),
            ("GH_TOKEN".into(), SENTINEL_SECRET.into()),
        ];
        let hardened =
            HardenedGit::startup_with_env(real_git(), &state, WorkspaceMode::Clone, env).unwrap();
        Fixture {
            root,
            tripwire,
            hardened,
        }
    }

    fn path(&self) -> &Path {
        self.root.path()
    }

    fn repo_path(&self) -> PathBuf {
        self.path().join("state/repository.git")
    }

    fn create(&self) -> PrivateRepo {
        self.create_with(ObjectFormat::Sha1)
    }

    fn create_with(&self, format: ObjectFormat) -> PrivateRepo {
        PrivateRepo::create(&self.hardened, self.repo_path(), format).unwrap()
    }

    fn paths(&self) -> VerifyPaths {
        VerifyPaths {
            repo_dir: self.path().join("checkout"),
            worktree_base: self.path().join("worktrees"),
            log_dir: self.path().join("logs"),
            staging_dir: self.path().join("worktrees/.staging"),
        }
    }

    fn append_config(&self, text: &str) {
        use std::io::Write;
        let mut file = std::fs::OpenOptions::new()
            .append(true)
            .open(self.repo_path().join("config"))
            .unwrap();
        file.write_all(text.as_bytes()).unwrap();
    }
}

/// Assert the exit-3 class and that the message names `needle`.
fn assert_refused(result: quorum_core::error::Result<()>, needle: &str) {
    let error = result.expect_err("verify must refuse tampered state");
    assert_eq!(error.exit_code(), 3, "{error}");
    assert!(matches!(error, QuorumError::Io(_)), "{error:?}");
    assert!(
        error.to_string().contains(needle),
        "{needle:?} not in {error}"
    );
}

/// Create, plant `rel` inside the private repository, and assert refusal.
fn assert_planted_file_refused(rel: &str) {
    let fx = Fixture::new();
    let repo = fx.create();
    let path = fx.repo_path().join(rel);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(&path, "planted\n").unwrap();
    assert_refused(repo.verify(&fx.paths()), rel);
    fx.tripwire.assert_empty();
}

#[test]
fn fresh_repository_verifies() {
    let fx = Fixture::new();
    let repo = fx.create();
    assert_eq!(repo.path(), fx.repo_path());
    repo.verify(&fx.paths()).unwrap();
    // `git init --bare` with an empty template leaves no hooks or info files.
    assert!(!fx.repo_path().join("hooks").exists());
    assert!(!fx.repo_path().join("info").exists());
    let bare = git(
        fx.path(),
        &[
            "--git-dir",
            fx.repo_path().to_str().unwrap(),
            "config",
            "core.bare",
        ],
    );
    assert_eq!(bare, "true");
    // A reopened handle verifies the same repository.
    PrivateRepo::open(&fx.hardened, fx.repo_path(), ObjectFormat::Sha1)
        .verify(&fx.paths())
        .unwrap();
}

#[test]
fn fresh_sha256_repository_verifies() {
    let fx = Fixture::new();
    let repo = fx.create_with(ObjectFormat::Sha256);
    repo.verify(&fx.paths()).unwrap();
    let format = git(
        fx.path(),
        &[
            "--git-dir",
            fx.repo_path().to_str().unwrap(),
            "config",
            "extensions.objectformat",
        ],
    );
    assert_eq!(format, "sha256");
    // The handle's format must match the repository's.
    assert_refused(
        PrivateRepo::open(&fx.hardened, fx.repo_path(), ObjectFormat::Sha1).verify(&fx.paths()),
        "not allowlisted",
    );
}

#[test]
fn create_refuses_existing_path() {
    let fx = Fixture::new();
    std::fs::create_dir_all(fx.repo_path()).unwrap();
    let error = PrivateRepo::create(&fx.hardened, fx.repo_path(), ObjectFormat::Sha1)
        .expect_err("existing path must be refused");
    assert_eq!(error.exit_code(), 3);
    assert!(error.to_string().contains("already exists"), "{error}");
}

#[test]
fn platform_keys_written_by_git_init_are_accepted() {
    let fx = Fixture::new();
    let repo = fx.create();
    // git accepts `extensions.objectformat` only in a version-1 repository.
    git(
        fx.path(),
        &[
            "--git-dir",
            fx.repo_path().to_str().unwrap(),
            "config",
            "core.repositoryformatversion",
            "1",
        ],
    );
    fx.append_config(
        "[core]\n\tignorecase = true\n\tprecomposeunicode = true\n\tsymlinks = false\n\
         [extensions]\n\tobjectformat = sha1\n",
    );
    repo.verify(&fx.paths()).unwrap();
}

#[test]
fn refuses_unknown_config_key() {
    let fx = Fixture::new();
    let repo = fx.create();
    let fsmonitor = fx.tripwire.command("config-fsmonitor");
    fx.append_config(&format!(
        "[core]\n\tfsmonitor = \"{}\"\n",
        fsmonitor.display()
    ));
    assert_refused(repo.verify(&fx.paths()), "core.fsmonitor");
    fx.tripwire.assert_empty();
}

#[test]
fn refuses_include_path_without_following_it() {
    let fx = Fixture::new();
    let repo = fx.create();
    let include = fx.path().join("planted.gitconfig");
    std::fs::write(&include, "[gc]\n\tauto = 0\n").unwrap();
    fx.append_config(&format!("[include]\n\tpath = \"{}\"\n", include.display()));
    assert_refused(repo.verify(&fx.paths()), "include.path");
}

#[test]
fn refuses_changed_quorum_config_value() {
    let fx = Fixture::new();
    let repo = fx.create();
    git(
        fx.path(),
        &[
            "--git-dir",
            fx.repo_path().to_str().unwrap(),
            "config",
            "gc.auto",
            "1",
        ],
    );
    assert_refused(repo.verify(&fx.paths()), "gc.auto");
}

#[test]
fn refuses_hook_file() {
    let fx = Fixture::new();
    let repo = fx.create();
    fx.tripwire
        .install(&fx.repo_path().join("hooks/pre-receive"), "private-hook");
    assert_refused(repo.verify(&fx.paths()), "hooks");
    fx.tripwire.assert_empty();
}

#[test]
fn refuses_info_attributes() {
    assert_planted_file_refused("info/attributes");
}

#[test]
fn refuses_info_exclude() {
    assert_planted_file_refused("info/exclude");
}

#[test]
fn refuses_info_grafts() {
    assert_planted_file_refused("info/grafts");
}

#[test]
fn refuses_shallow() {
    assert_planted_file_refused("shallow");
}

#[test]
fn refuses_objects_info_alternates() {
    assert_planted_file_refused("objects/info/alternates");
}

#[test]
fn refuses_objects_info_http_alternates() {
    assert_planted_file_refused("objects/info/http-alternates");
}

#[test]
fn refuses_dangling_symlink_entry() {
    let fx = Fixture::new();
    let repo = fx.create();
    std::os::unix::fs::symlink(fx.path().join("missing"), fx.repo_path().join("shallow")).unwrap();
    assert_refused(repo.verify(&fx.paths()), "shallow");
}

#[test]
fn refuses_private_repository_inside_repo_dir() {
    let fx = Fixture::new();
    let repo = fx.create();
    let mut paths = fx.paths();
    paths.repo_dir = fx.path().join("state");
    assert_refused(repo.verify(&paths), "overlaps repo_dir");
}

#[test]
fn refuses_worktree_base_inside_private_repository() {
    let fx = Fixture::new();
    let repo = fx.create();
    let mut paths = fx.paths();
    paths.worktree_base = fx.repo_path().join("worktrees");
    assert_refused(repo.verify(&paths), "overlaps worktree_base");
}

#[test]
fn refuses_overlap_through_symlink() {
    let fx = Fixture::new();
    let repo = fx.create();
    let link = fx.path().join("link-to-state");
    std::os::unix::fs::symlink(fx.path().join("state"), &link).unwrap();
    let mut paths = fx.paths();
    paths.staging_dir = link.join("repository.git/staging");
    assert_refused(repo.verify(&paths), "overlaps staging directory");
}

#[test]
fn refuses_staging_on_another_device() {
    let fx = Fixture::new();
    let repo = fx.create();
    let paths = fx.paths();
    let staging = paths.staging_dir.clone();
    let probe = move |path: &Path| -> quorum_core::error::Result<u64> {
        Ok(if path == staging { 2 } else { 1 })
    };
    assert_refused(
        repo.verify_with_device_probe(&paths, &probe),
        "staging directory",
    );
    // The same probe reporting one device passes.
    repo.verify_with_device_probe(&paths, &|_: &Path| Ok(1))
        .unwrap();
}

/// A history `a -> b` on `main` and `a -> c` on `side`, pushed into the
/// private repository under `refs/remotes/origin/*`.
fn fixture_history(fx: &Fixture) -> (String, String, String) {
    let work = fx.path().join("work");
    std::fs::create_dir_all(&work).unwrap();
    git(&work, &["init", "-q", "-b", "main"]);
    git(&work, &["commit", "-q", "--allow-empty", "-m", "a"]);
    let a = git(&work, &["rev-parse", "HEAD"]);
    git(&work, &["commit", "-q", "--allow-empty", "-m", "b"]);
    let b = git(&work, &["rev-parse", "HEAD"]);
    git(&work, &["checkout", "-q", "-b", "side", &a]);
    git(&work, &["commit", "-q", "--allow-empty", "-m", "c"]);
    let c = git(&work, &["rev-parse", "HEAD"]);
    git(
        &work,
        &[
            "push",
            "-q",
            fx.repo_path().to_str().unwrap(),
            "refs/heads/*:refs/remotes/origin/*",
        ],
    );
    (a, b, c)
}

#[test]
fn resolve_and_is_ancestor_on_fixture_history() {
    let fx = Fixture::new();
    let repo = fx.create();
    let (a, b, c) = fixture_history(&fx);
    repo.verify(&fx.paths()).unwrap();

    assert_eq!(
        repo.resolve("refs/remotes/origin/main").unwrap(),
        Some(b.clone())
    );
    assert_eq!(
        repo.resolve("refs/remotes/origin/side").unwrap(),
        Some(c.clone())
    );
    assert_eq!(repo.resolve(&a).unwrap(), Some(a.clone()));
    assert_eq!(repo.resolve("refs/remotes/origin/missing").unwrap(), None);
    assert_eq!(repo.resolve(&"0".repeat(40)).unwrap(), None);
    // Option-looking data stays data after --end-of-options.
    assert_eq!(repo.resolve("--git-dir=/").unwrap(), None);
    assert_eq!(repo.resolve("").unwrap_err().exit_code(), 2);

    assert!(repo.is_ancestor(&a, &b).unwrap());
    assert!(repo.is_ancestor(&a, &c).unwrap());
    assert!(repo.is_ancestor(&b, &b).unwrap());
    assert!(!repo.is_ancestor(&b, &a).unwrap());
    assert!(!repo.is_ancestor(&b, &c).unwrap());
    assert!(repo
        .is_ancestor("refs/remotes/origin/main~1", "refs/remotes/origin/side")
        .unwrap());
    let missing = repo.is_ancestor(&"0".repeat(40), &b).unwrap_err();
    assert_eq!(missing.exit_code(), 3, "{missing}");
    fx.tripwire.assert_empty();
}

#[test]
fn resolve_and_is_ancestor_ignore_planted_hooks_and_config() {
    let fx = Fixture::new();
    let repo = fx.create();
    let (a, b, _) = fixture_history(&fx);
    // Hostile state that verify would refuse; the hardened profile must still
    // run none of it if a caller reaches git anyway.
    plant_hooks(&fx.repo_path().join("hooks"), &fx.tripwire, "private");
    let fsmonitor = fx.tripwire.command("private-fsmonitor");
    fx.append_config(&format!(
        "[core]\n\tfsmonitor = \"{}\"\n",
        fsmonitor.display()
    ));
    assert_eq!(
        repo.resolve("refs/remotes/origin/main").unwrap(),
        Some(b.clone())
    );
    assert!(repo.is_ancestor(&a, &b).unwrap());
    fx.tripwire.assert_empty();
}

#[test]
fn one_handle_is_shared_across_threads() {
    let fx = Fixture::new();
    let repo = std::sync::Arc::new(fx.create());
    let (a, b, _) = fixture_history(&fx);
    let handles: Vec<_> = (0..8)
        .map(|_| {
            let repo = repo.clone();
            let (a, b) = (a.clone(), b.clone());
            std::thread::spawn(move || {
                assert!(repo.is_ancestor(&a, &b).unwrap());
                assert_eq!(repo.resolve("refs/remotes/origin/main").unwrap(), Some(b));
            })
        })
        .collect();
    for handle in handles {
        handle.join().unwrap();
    }
}

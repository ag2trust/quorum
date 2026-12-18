//! Clone-mode planner deliverable-path classification against the frozen tree
//! in the private repository (sandboxed-workspace plan §6, audit row M28).

#[path = "support/hostile_git.rs"]
mod hostile_git;

use hostile_git::*;
use quorum_core::decomposition::{
    classify_frozen_writable_deliverable_path_blocking,
    classify_writable_deliverable_path_blocking, WritableDeliverablePath,
};
use quorum_core::git::{HardenedGit, ObjectFormat, WorkspaceMode};
use quorum_core::private_repo::PrivateRepo;
use std::ffi::OsString;
use std::path::{Path, PathBuf};
use tempfile::TempDir;

use WritableDeliverablePath::{Escaping, Permitted};

struct Fixture {
    root: TempDir,
    tripwire: Tripwire,
    repo: PrivateRepo,
    frozen: String,
}

impl Fixture {
    /// A private repository whose frozen commit holds:
    ///
    /// ```text
    /// docs          120000 -> /etc
    /// vendor/lib    160000 (gitlink)
    /// src/main.rs   100644
    /// notes/README  100644
    /// tool.sh       100755
    /// *             120000 -> /etc   (pathspec wildcard as a name)
    /// :link         120000 -> /etc   (pathspec magic prefix as a name)
    /// docsx/        tree             (shares the `docs` prefix)
    /// ```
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
        let repo = PrivateRepo::create(&hardened, state.join("repository.git"), ObjectFormat::Sha1)
            .unwrap();
        let frozen = plant_frozen_commit(repo.path());
        Fixture {
            root,
            tripwire,
            repo,
            frozen,
        }
    }

    /// `repo_dir`: a checkout whose working tree disagrees with the frozen
    /// tree and whose `.git` carries the hostile configuration.
    fn repo_dir(&self) -> PathBuf {
        let dir = self.root.path().join("repo");
        std::fs::create_dir_all(&dir).unwrap();
        git(&dir, &["init", "-q", "-b", "main"]);
        plant_repo_dir(&dir.join(".git"), &self.tripwire);
        dir
    }

    fn classify(&self, repo_root: &Path, path: &str) -> WritableDeliverablePath {
        classify_frozen_writable_deliverable_path_blocking(
            repo_root,
            &self.repo,
            &self.frozen,
            path,
        )
    }
}

fn mktree(repo: &Path, entries: &[(&str, &str, &str, &str)]) -> String {
    let mut input = Vec::new();
    for (mode, kind, oid, name) in entries {
        input.extend_from_slice(format!("{mode} {kind} {oid}\t{name}").as_bytes());
        input.push(0);
    }
    git_stdin(repo, &["mktree", "-z"], &input)
}

fn plant_frozen_commit(repo: &Path) -> String {
    let blob = |content: &[u8]| git_stdin(repo, &["hash-object", "-w", "--stdin"], content);
    let etc = blob(b"/etc");
    let file = blob(b"content\n");
    let submodule = "1111111111111111111111111111111111111111";
    let vendor = mktree(repo, &[("160000", "commit", submodule, "lib")]);
    let src = mktree(repo, &[("100644", "blob", &file, "main.rs")]);
    let notes = mktree(repo, &[("100644", "blob", &file, "README")]);
    let root = mktree(
        repo,
        &[
            ("120000", "blob", &etc, "docs"),
            ("040000", "tree", &notes, "docsx"),
            ("160000", "commit", submodule, "gitlink"),
            ("040000", "tree", &vendor, "vendor"),
            ("040000", "tree", &src, "src"),
            ("040000", "tree", &notes, "notes"),
            ("100755", "blob", &file, "tool.sh"),
            ("120000", "blob", &etc, "*"),
            ("120000", "blob", &etc, ":link"),
        ],
    );
    git(repo, &["commit-tree", &root, "-m", "frozen"])
}

#[test]
fn frozen_symlink_component_refuses_the_deliverable() {
    let fx = Fixture::new();
    let repo_dir = fx.repo_dir();
    assert_eq!(fx.classify(&repo_dir, "docs/new.md"), Escaping);
    assert_eq!(fx.classify(&repo_dir, "./docs/new/deep.md"), Escaping);
    assert_eq!(fx.classify(&repo_dir, "docs"), Escaping);
    let absolute = repo_dir.join("docs/new.md");
    assert_eq!(fx.classify(&repo_dir, absolute.to_str().unwrap()), Escaping);
    // A name sharing the prefix is a separate entry.
    assert_eq!(fx.classify(&repo_dir, "docsx/new.md"), Permitted);
    fx.tripwire.assert_empty();
}

#[test]
fn frozen_gitlink_component_refuses_the_deliverable() {
    let fx = Fixture::new();
    let repo_dir = fx.repo_dir();
    assert_eq!(fx.classify(&repo_dir, "vendor/lib/new.rs"), Escaping);
    assert_eq!(fx.classify(&repo_dir, "vendor/lib"), Escaping);
    assert_eq!(fx.classify(&repo_dir, "gitlink"), Escaping);
    assert_eq!(fx.classify(&repo_dir, "vendor/other.rs"), Permitted);
    fx.tripwire.assert_empty();
}

#[test]
fn pathspec_metacharacters_in_names_match_literally() {
    let fx = Fixture::new();
    let repo_dir = fx.repo_dir();
    assert_eq!(fx.classify(&repo_dir, "*/new.md"), Escaping);
    assert_eq!(fx.classify(&repo_dir, ":link/new.md"), Escaping);
    // `*` does not match `src`, and `:link` is not read as magic for `link`.
    assert_eq!(fx.classify(&repo_dir, "s*/new.rs"), Permitted);
    assert_eq!(fx.classify(&repo_dir, "link/new.md"), Permitted);
    fx.tripwire.assert_empty();
}

#[test]
fn frozen_regular_and_new_paths_are_permitted() {
    let fx = Fixture::new();
    let repo_dir = fx.repo_dir();
    for path in [
        "src/main.rs",
        "src/new/deep.rs",
        "notes/new.md",
        "tool.sh",
        "brand-new/dir/file.md",
        "src",
    ] {
        assert_eq!(fx.classify(&repo_dir, path), Permitted, "{path}");
    }
    // A regular file used as a directory cannot be written through.
    assert_eq!(fx.classify(&repo_dir, "src/main.rs/child"), Escaping);
    assert_eq!(fx.classify(&repo_dir, "tool.sh/child"), Escaping);
    fx.tripwire.assert_empty();
}

#[test]
fn lexical_escapes_and_git_failures_fail_closed() {
    let fx = Fixture::new();
    let repo_dir = fx.repo_dir();
    assert_eq!(fx.classify(&repo_dir, "../outside.md"), Escaping);
    assert_eq!(fx.classify(&repo_dir, "src/../../outside.md"), Escaping);
    assert_eq!(fx.classify(&repo_dir, "/etc/passwd"), Escaping);
    let missing = "2222222222222222222222222222222222222222";
    assert_eq!(
        classify_frozen_writable_deliverable_path_blocking(
            &repo_dir,
            &fx.repo,
            missing,
            "src/main.rs"
        ),
        Escaping
    );
    assert_eq!(
        classify_frozen_writable_deliverable_path_blocking(&repo_dir, &fx.repo, "HEAD", "x.md"),
        Escaping
    );
    fx.tripwire.assert_empty();
}

/// A symlink planted in `repo_dir`'s working tree is not consulted in clone
/// mode; the same plant does redirect the linked-mode working-tree check.
#[test]
fn planted_working_tree_symlink_has_no_effect_in_clone_mode() {
    let fx = Fixture::new();
    let repo_dir = fx.repo_dir();
    std::os::unix::fs::symlink("/etc", repo_dir.join("notes")).unwrap();
    std::os::unix::fs::symlink("/etc", repo_dir.join("src")).unwrap();
    // `docs` is an ordinary directory in the working tree.
    std::fs::create_dir_all(repo_dir.join("docs")).unwrap();

    // Control: the plant is effective against the working-tree check.
    assert_eq!(
        classify_writable_deliverable_path_blocking(&repo_dir, "notes/new.md"),
        Escaping
    );
    assert_eq!(
        classify_writable_deliverable_path_blocking(&repo_dir, "docs/new.md"),
        Permitted
    );

    // Clone mode follows the frozen tree only.
    assert_eq!(fx.classify(&repo_dir, "notes/new.md"), Permitted);
    assert_eq!(fx.classify(&repo_dir, "src/main.rs"), Permitted);
    assert_eq!(fx.classify(&repo_dir, "docs/new.md"), Escaping);
    fx.tripwire.assert_empty();
}

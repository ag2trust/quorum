//! Private repository `fetch_branch` and `fetch_pr_head` (sandboxed-workspace
//! plan §7, "fsck" and "Planted operator and checkout").

#[path = "support/hostile_git.rs"]
mod hostile_git;

use hostile_git::*;
use quorum_core::git::{HardenedGit, ObjectFormat, TransportConfig, WorkspaceMode};
use quorum_core::private_repo::{validate_remote_url, FetchSource, PrivateRepo, RemoteUrl};
use std::ffi::OsString;
use std::path::{Path, PathBuf};
use tempfile::TempDir;

const CONFIGS: [TransportConfig; 2] = [TransportConfig::Inherit, TransportConfig::Hermetic];

struct Fixture {
    root: TempDir,
    tripwire: Tripwire,
    home: PathBuf,
}

impl Fixture {
    fn new() -> Self {
        let root = tempfile::tempdir().unwrap();
        let tripwire = Tripwire::new(root.path());
        let home = root.path().join("home");
        std::fs::create_dir_all(&home).unwrap();
        Fixture {
            root,
            tripwire,
            home,
        }
    }

    fn path(&self) -> &Path {
        self.root.path()
    }

    /// Startup with the test `HOME`, so `inherit` reads a planted operator
    /// `.gitconfig` there.
    fn hardened(&self) -> HardenedGit {
        let state = self.path().join("state");
        std::fs::create_dir_all(&state).unwrap();
        let path = std::env::join_paths([
            real_git().parent().unwrap().to_path_buf(),
            PathBuf::from("/usr/bin"),
            PathBuf::from("/bin"),
        ])
        .unwrap();
        let env: Vec<(OsString, OsString)> = vec![
            ("PATH".into(), path),
            ("HOME".into(), self.home.clone().into()),
            ("GH_TOKEN".into(), SENTINEL_SECRET.into()),
        ];
        HardenedGit::startup_with_env(real_git(), state, WorkspaceMode::Clone, env).unwrap()
    }

    fn private_repo(&self, hardened: &HardenedGit) -> PrivateRepo {
        PrivateRepo::create(
            hardened,
            self.path().join("state/repository.git"),
            ObjectFormat::Sha1,
        )
        .unwrap()
    }

    /// A non-bare source repository at `<root>/<name>` with one commit on
    /// `main`.
    fn source(&self, name: &str) -> (PathBuf, String) {
        let dir = self.path().join(name);
        std::fs::create_dir_all(&dir).unwrap();
        git(&dir, &["init", "-q", "-b", "main"]);
        std::fs::write(dir.join("file.txt"), "content\n").unwrap();
        git(&dir, &["add", "file.txt"]);
        git(&dir, &["commit", "-q", "-m", "source"]);
        let head = git(&dir, &["rev-parse", "HEAD"]);
        (dir, head)
    }
}

fn url(path: &Path) -> RemoteUrl {
    validate_remote_url(&file_url(path)).unwrap()
}

/// A child of `main` whose tree holds a `.git` entry (fsck `hasDotgit`),
/// published as `refs/pull/7/head`.
fn plant_fsck_invalid_pr(source: &Path) -> String {
    let blob = git_stdin(source, &["hash-object", "-w", "--stdin"], b"payload\n");
    // Raw tree bytes written with `--literally`, so no git version's
    // object-creation checks can refuse the planted entry.
    let mut raw = b"100644 .git\0".to_vec();
    raw.extend(
        (0..blob.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&blob[i..i + 2], 16).unwrap()),
    );
    let tree = git_stdin(
        source,
        &["hash-object", "-t", "tree", "--literally", "-w", "--stdin"],
        &raw,
    );
    let parent = git(source, &["rev-parse", "main"]);
    let commit = git(source, &["commit-tree", &tree, "-p", &parent, "-m", "bad"]);
    git(source, &["update-ref", "refs/pull/7/head", &commit]);
    // Control: the source's own fsck flags the tree.
    let output = fixture_git(source)
        .args(["fsck", "--strict", "--no-dangling"])
        .output()
        .unwrap();
    assert!(
        !output.status.success() && stderr(&output).contains("hasDotgit"),
        "planted tree is not fsck-invalid: {}",
        stderr(&output)
    );
    commit
}

#[test]
fn fetch_pr_head_refuses_an_fsck_invalid_tree_and_creates_no_ref() {
    for config in CONFIGS {
        let fixture = Fixture::new();
        let (source, _) = fixture.source("source");
        plant_fsck_invalid_pr(&source);
        let hardened = fixture.hardened();
        let repo = fixture.private_repo(&hardened);

        // An unknown message ID never weakens fsck: the fetch still fails.
        for ignore in [vec![], vec!["noSuchMessage".to_string()]] {
            let fetch = FetchSource::new(&hardened, &repo, &url(&source), config, &ignore).unwrap();
            let error = repo.fetch_pr_head(&fetch, 7).unwrap_err();
            assert_eq!(error.exit_code(), 3, "{config:?} {ignore:?}: {error}");
            if ignore.is_empty() {
                assert!(
                    error.to_string().contains("hasDotgit"),
                    "{config:?}: {error}"
                );
            }
            assert_eq!(
                repo.resolve("refs/quorum/pr/7").unwrap(),
                None,
                "{config:?}"
            );
        }
        let refs = git(repo.path(), &["for-each-ref"]);
        assert_eq!(refs, "", "{config:?}: a rejected fetch created refs");
        fixture.tripwire.assert_empty();
    }
}

#[test]
fn fetch_pr_head_with_the_message_id_ignored_succeeds() {
    for config in CONFIGS {
        let fixture = Fixture::new();
        let (source, _) = fixture.source("source");
        let commit = plant_fsck_invalid_pr(&source);
        let hardened = fixture.hardened();
        let repo = fixture.private_repo(&hardened);
        let fetch = FetchSource::new(
            &hardened,
            &repo,
            &url(&source),
            config,
            &["hasDotgit".to_string()],
        )
        .unwrap();
        assert_eq!(repo.fetch_pr_head(&fetch, 7).unwrap(), commit, "{config:?}");
        assert_eq!(
            repo.resolve("refs/quorum/pr/7").unwrap().as_deref(),
            Some(commit.as_str())
        );
        // The fetch wrote only the destination ref and no FETCH_HEAD.
        let refs = git(repo.path(), &["for-each-ref", "--format=%(refname)"]);
        assert_eq!(refs, "refs/quorum/pr/7", "{config:?}");
        assert!(!repo.path().join("FETCH_HEAD").exists(), "{config:?}");
        fixture.tripwire.assert_empty();
    }
}

#[test]
fn fetch_source_refuses_an_invalid_fsck_ignore_entry() {
    let fixture = Fixture::new();
    let (source, _) = fixture.source("source");
    let hardened = fixture.hardened();
    let repo = fixture.private_repo(&hardened);
    for bad in ["skipList", "a=b", "", "x.y"] {
        let error = FetchSource::new(
            &hardened,
            &repo,
            &url(&source),
            TransportConfig::Hermetic,
            &[bad.to_string()],
        )
        .unwrap_err();
        assert_eq!(error.exit_code(), 2, "{bad:?}: {error}");
    }
}

#[test]
fn fetch_branch_under_planted_operator_and_checkout_leaves_tripwire_empty() {
    for config in CONFIGS {
        let fixture = Fixture::new();
        // The operator checkout is the fetch source; its git directory and
        // the operator's global configuration are both hostile.
        let (checkout, head) = fixture.source("checkout");
        let remote = url(&checkout);
        plant_repo_dir(&checkout.join(".git"), &fixture.tripwire);
        plant_operator(&fixture.home, &fixture.tripwire, remote.as_str(), &[]);
        let hardened = fixture.hardened();
        let repo = fixture.private_repo(&hardened);

        let fetch = FetchSource::new(&hardened, &repo, &remote, config, &[]).unwrap();
        assert_eq!(fetch.remote_url(), remote.as_str());
        assert_eq!(
            repo.fetch_branch(&fetch, "main").unwrap(),
            head,
            "{config:?}"
        );
        assert_eq!(
            repo.resolve("refs/remotes/origin/main").unwrap().as_deref(),
            Some(head.as_str()),
            "{config:?}"
        );
        // A second fetch of an unchanged branch is a clean no-op.
        assert_eq!(
            repo.fetch_branch(&fetch, "main").unwrap(),
            head,
            "{config:?}"
        );
        // A missing branch is an error and creates no ref.
        let error = repo.fetch_branch(&fetch, "missing").unwrap_err();
        assert_eq!(error.exit_code(), 3, "{config:?}: {error}");
        assert_eq!(
            repo.resolve("refs/remotes/origin/missing").unwrap(),
            None,
            "{config:?}"
        );
        fixture.tripwire.assert_empty();
    }
}

#[test]
fn planted_operator_rewrite_is_live_under_inherit_only() {
    // Control for the test above: the planted operator configuration is
    // read under inherit (its insteadOf is refused) and ignored under
    // hermetic (the fetch proceeds).
    let fixture = Fixture::new();
    let (checkout, head) = fixture.source("checkout");
    let remote = url(&checkout);
    plant_operator(
        &fixture.home,
        &fixture.tripwire,
        remote.as_str(),
        &["insteadOf"],
    );
    let hardened = fixture.hardened();
    let repo = fixture.private_repo(&hardened);
    let error =
        FetchSource::new(&hardened, &repo, &remote, TransportConfig::Inherit, &[]).unwrap_err();
    assert_eq!(error.exit_code(), 2, "{error}");
    let fetch =
        FetchSource::new(&hardened, &repo, &remote, TransportConfig::Hermetic, &[]).unwrap();
    assert_eq!(repo.fetch_branch(&fetch, "main").unwrap(), head);
    fixture.tripwire.assert_empty();
}

#[test]
fn fetch_refuses_bad_names_and_a_source_for_another_repository() {
    let fixture = Fixture::new();
    let (source, _) = fixture.source("source");
    let hardened = fixture.hardened();
    let repo = fixture.private_repo(&hardened);
    let fetch = FetchSource::new(
        &hardened,
        &repo,
        &url(&source),
        TransportConfig::Hermetic,
        &[],
    )
    .unwrap();
    for branch in ["", "a..b", "-x/../y", "main:refs/heads/evil", "a b"] {
        let error = repo.fetch_branch(&fetch, branch).unwrap_err();
        assert_eq!(error.exit_code(), 2, "{branch:?}: {error}");
    }
    assert_eq!(repo.fetch_pr_head(&fetch, 0).unwrap_err().exit_code(), 2);

    let other = PrivateRepo::create(
        &hardened,
        fixture.path().join("other.git"),
        ObjectFormat::Sha1,
    )
    .unwrap();
    let error = other.fetch_branch(&fetch, "main").unwrap_err();
    assert_eq!(error.exit_code(), 3, "{error}");
    assert_eq!(other.resolve("refs/remotes/origin/main").unwrap(), None);
}

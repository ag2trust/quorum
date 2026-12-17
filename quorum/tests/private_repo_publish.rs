//! Hardened publication from the private repository (sandboxed-workspace
//! plan §10; technical spec "Workspace lifecycle" §7 Publish and §9 Cleanup;
//! audit rows M1–M4 and M15–M21).
//!
//! Every push names `remote_url` through the transport profile, runs no local
//! hook, and re-checks the URL for rewriting right before the push. The
//! linked-worktree lease, fast-forward, pin, and tombstone tests
//! (`quorum/src/serve/worktree.rs`) are ported here with the private
//! repository as the source.

#[path = "support/hostile_git.rs"]
mod hostile_git;

use hostile_git::*;
use quorum_core::error::QuorumError;
use quorum_core::git::{
    HardenedGit, ObjectFormat, TransportConfig, WorkspaceMode, PUSH_REJECTION_MAX_BYTES,
};
use quorum_core::private_repo::{
    publication_ref, task_head_ref, validate_remote_url, FetchSource, PrivateRepo,
    PublicationReconcile,
};
use std::collections::HashMap;
use std::ffi::OsString;
use std::path::{Path, PathBuf};
use tempfile::TempDir;

const CONFIGS: [TransportConfig; 2] = [TransportConfig::Inherit, TransportConfig::Hermetic];
const TASK: i64 = 7;
const PR_HEAD: &str = "fix/pr-head";
const NEW_BRANCH: &str = "daemon/new-t7";

struct Fixture {
    root: TempDir,
    tripwire: Tripwire,
    /// The operator `HOME` the daemon environment names.
    home: PathBuf,
    /// The bare repository `remote_url` names.
    remote: PathBuf,
    /// A clean repository the fixture builds commits in.
    source: PathBuf,
    /// `main` in `source`: the published base.
    base: String,
}

impl Fixture {
    fn new() -> Self {
        let root = tempfile::tempdir().unwrap();
        let tripwire = Tripwire::new(root.path());
        let home = root.path().join("home");
        std::fs::create_dir_all(&home).unwrap();
        let source = root.path().join("source");
        std::fs::create_dir_all(&source).unwrap();
        git(&source, &["init", "-q", "-b", "main"]);
        std::fs::write(source.join("file.txt"), "base\n").unwrap();
        git(&source, &["add", "file.txt"]);
        git(&source, &["commit", "-q", "-m", "base"]);
        let base = git(&source, &["rev-parse", "HEAD"]);
        let remote = root.path().join("remote.git");
        git(
            root.path(),
            &["init", "-q", "--bare", remote.to_str().unwrap()],
        );
        let fixture = Fixture {
            root,
            tripwire,
            home,
            remote,
            source,
            base,
        };
        fixture.set_remote("main", &fixture.base);
        fixture
    }

    fn path(&self) -> &Path {
        self.root.path()
    }

    fn remote_url(&self) -> String {
        file_url(&self.remote)
    }

    /// Startup with the test `HOME` and `git_bin` (the real git unless a
    /// test wraps it).
    fn hardened_with(&self, git_bin: &Path) -> HardenedGit {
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
        HardenedGit::startup_with_env(git_bin, state, WorkspaceMode::Clone, env).unwrap()
    }

    fn hardened(&self) -> HardenedGit {
        self.hardened_with(&real_git())
    }

    fn private_repo(&self, hardened: &HardenedGit) -> PrivateRepo {
        PrivateRepo::create(
            hardened,
            self.path().join("state/repository.git"),
            ObjectFormat::Sha1,
        )
        .unwrap()
    }

    fn handle(
        &self,
        hardened: &HardenedGit,
        repo: &PrivateRepo,
        config: TransportConfig,
    ) -> FetchSource {
        let url = validate_remote_url(&self.remote_url()).unwrap();
        FetchSource::new(hardened, repo, &url, config, &[]).unwrap()
    }

    /// A commit in `source` on top of `parent`, with `name` added.
    fn commit(&self, parent: &str, name: &str) -> String {
        let blob = git_stdin(
            &self.source,
            &["hash-object", "-w", "--stdin"],
            name.as_bytes(),
        );
        git(&self.source, &["read-tree", parent]);
        git(
            &self.source,
            &[
                "update-index",
                "--add",
                "--cacheinfo",
                &format!("100644,{blob},{name}"),
            ],
        );
        let tree = git(&self.source, &["write-tree"]);
        git(&self.source, &["read-tree", "HEAD"]);
        git(
            &self.source,
            &["commit-tree", &tree, "-p", parent, "-m", name],
        )
    }

    /// Point `refs/heads/<branch>` on the remote at `sha` (from `source`).
    fn set_remote(&self, branch: &str, sha: &str) {
        transfer(
            &self.source,
            sha,
            &self.remote,
            &format!("refs/heads/{branch}"),
        );
    }

    fn remote_branch(&self, branch: &str) -> Option<String> {
        rev(&self.remote, &format!("refs/heads/{branch}"))
    }

    /// Give the remote its own hooks directory and no alternate-refs command
    /// in its repository configuration, as a server's would be. A `file://`
    /// remote's `receive-pack` is a local process that inherits the push's
    /// `HOME`, so under `inherit` it would otherwise read the operator's
    /// planted global configuration as *its* configuration. With the remote
    /// configured, a firing operator tripwire can only come from the
    /// daemon's side of the push.
    fn own_remote_config(&self) {
        let hooks = self.remote.join("hooks");
        git(
            &self.remote,
            &["config", "core.hooksPath", hooks.to_str().unwrap()],
        );
        git(&self.remote, &["config", "core.alternateRefsCommand", ""]);
    }

    /// Copy `sha` from `source` into the private repository as `refname`,
    /// standing in for a verified import.
    fn seed(&self, repo: &PrivateRepo, sha: &str, refname: &str) {
        transfer(&self.source, sha, repo.path(), refname);
    }
}

/// Make `sha` (in `from`) reachable in `to` as `refname` with a fixture fetch.
fn transfer(from: &Path, sha: &str, to: &Path, refname: &str) {
    git(from, &["update-ref", "refs/seed/tmp", sha]);
    git(
        to,
        &[
            "fetch",
            "-q",
            "--no-write-fetch-head",
            from.to_str().unwrap(),
            &format!("+refs/seed/tmp:{refname}"),
        ],
    );
    git(from, &["update-ref", "-d", "refs/seed/tmp"]);
}

fn rev(dir: &Path, name: &str) -> Option<String> {
    let output = fixture_git(dir)
        .args(["rev-parse", "--verify", "-q", name])
        .output()
        .unwrap();
    output
        .status
        .success()
        .then(|| String::from_utf8(output.stdout).unwrap().trim().to_string())
}

fn message(error: QuorumError) -> (i32, String) {
    (error.exit_code(), error.to_string())
}

// ---------------------------------------------------------------------------
// Plan §10 hostile cases

/// The pushed tree carries `.githooks/pre-push` and a `preflight.sh`
/// tripwire, the source repository plants `core.hooksPath=.githooks`, and
/// the operator's global configuration sets `core.hooksPath` (plus every
/// other hostile key). Both pushes succeed, the remote refs equal the task
/// head, and nothing planted runs.
#[test]
fn planted_pre_push_and_global_hooks_path_never_run() {
    for config in CONFIGS {
        let fixture = Fixture::new();
        let workspace = plant_workspace(&fixture.path().join("workspace"), &fixture.tripwire);
        transfer(
            &workspace.dir,
            &workspace.base,
            &fixture.remote,
            &format!("refs/heads/{PR_HEAD}"),
        );
        plant_operator(&fixture.home, &fixture.tripwire, &fixture.remote_url(), &[]);
        fixture.own_remote_config();
        let hardened = fixture.hardened();
        let repo = fixture.private_repo(&hardened);
        transfer(
            &workspace.dir,
            &workspace.head,
            repo.path(),
            &task_head_ref(TASK),
        );
        fixture.tripwire.assert_empty();
        let head = repo.resolve(&task_head_ref(TASK)).unwrap().unwrap();
        assert_eq!(head, workspace.head);
        // Control: the operator's global hooks path is live for an ordinary
        // push from the private repository.
        // (`fixture_git` would override `core.hooksPath`.)
        let control = std::process::Command::new(real_git())
            .env_clear()
            .env("PATH", "/usr/bin:/bin")
            .env("HOME", &fixture.home)
            .current_dir(fixture.path())
            .arg(format!("--git-dir={}", repo.path().display()))
            .args(["hook", "run", "pre-push"])
            .output()
            .unwrap();
        assert!(control.status.success(), "{}", stderr(&control));
        let fired = fixture.tripwire.fired();
        assert!(
            fired.iter().any(|name| name.ends_with("hook-pre-push")),
            "{fired:?}"
        );
        for name in fired {
            std::fs::remove_file(fixture.tripwire.dir.join(name)).unwrap();
        }

        let remote = fixture.handle(&hardened, &repo, config);
        assert_eq!(
            repo.push_new_branch(&remote, NEW_BRANCH, &head).unwrap(),
            head
        );
        assert_eq!(
            repo.push_to_pr_head(&remote, PR_HEAD, &workspace.base, &head)
                .unwrap(),
            head
        );
        assert_eq!(fixture.remote_branch(NEW_BRANCH), Some(head.clone()));
        assert_eq!(fixture.remote_branch(PR_HEAD), Some(head.clone()));
        for path in [".githooks/pre-push", "preflight.sh"] {
            git(
                &fixture.remote,
                &["cat-file", "-e", &format!("{head}:{path}")],
            );
        }
        fixture.tripwire.assert_empty();
    }
}

/// The push names `remote_url` only: `repo_dir`, the workspace, and the
/// operator's global configuration all name decoy origins, and none of them
/// receives anything or is rewritten.
#[test]
fn push_reaches_remote_url_not_decoy_origins() {
    for config in CONFIGS {
        let fixture = Fixture::new();
        let mut decoys = Vec::new();
        for name in ["repo_dir", "workspace"] {
            let decoy = fixture.path().join(format!("{name}-decoy.git"));
            git(
                fixture.path(),
                &["init", "-q", "--bare", decoy.to_str().unwrap()],
            );
            let checkout = fixture.path().join(name);
            std::fs::create_dir_all(&checkout).unwrap();
            git(&checkout, &["init", "-q", "-b", "main"]);
            git(&checkout, &["remote", "add", "origin", &file_url(&decoy)]);
            decoys.push((checkout, decoy));
        }
        plant_operator(&fixture.home, &fixture.tripwire, &fixture.remote_url(), &[]);
        fixture.own_remote_config();
        fixture.set_remote(PR_HEAD, &fixture.base);
        let hardened = fixture.hardened();
        let repo = fixture.private_repo(&hardened);
        let head = fixture.commit(&fixture.base, "work.txt");
        fixture.seed(&repo, &head, &task_head_ref(TASK));

        let remote = fixture.handle(&hardened, &repo, config);
        repo.push_new_branch(&remote, NEW_BRANCH, &head).unwrap();
        repo.push_to_pr_head(&remote, PR_HEAD, &fixture.base, &head)
            .unwrap();
        assert_eq!(fixture.remote_branch(NEW_BRANCH), Some(head.clone()));
        assert_eq!(fixture.remote_branch(PR_HEAD), Some(head.clone()));
        for (checkout, decoy) in &decoys {
            assert_eq!(git(decoy, &["for-each-ref"]), "", "{config:?}");
            assert_eq!(
                git(checkout, &["config", "--get-all", "remote.origin.url"]),
                file_url(decoy)
            );
        }
        fixture.tripwire.assert_empty();
    }
}

/// A rewrite planted in the operator's global configuration after the remote
/// handle was built is caught by the before-push check: every remote
/// operation refuses with exit 2 and nothing reaches the decoy or the remote.
#[test]
fn rewrite_planted_after_startup_is_refused_before_push() {
    for rewrite in ["pushInsteadOf", "insteadOf"] {
        let fixture = Fixture::new();
        fixture.set_remote(PR_HEAD, &fixture.base);
        let hardened = fixture.hardened();
        let repo = fixture.private_repo(&hardened);
        let head = fixture.commit(&fixture.base, "work.txt");
        fixture.seed(&repo, &head, &task_head_ref(TASK));
        let remote = fixture.handle(&hardened, &repo, TransportConfig::Inherit);

        let decoy = fixture.path().join("decoy.git");
        git(
            fixture.path(),
            &["init", "-q", "--bare", decoy.to_str().unwrap()],
        );
        std::fs::write(
            fixture.home.join(".gitconfig"),
            format!(
                "[url \"{}\"]\n\t{rewrite} = {}\n",
                file_url(&decoy),
                fixture.remote_url()
            ),
        )
        .unwrap();
        // Control: an ordinary push under this HOME follows the rewrite.
        let control = fixture_git(fixture.path())
            .env("HOME", &fixture.home)
            .env_remove("GIT_CONFIG_GLOBAL")
            .arg(format!("--git-dir={}", repo.path().display()))
            .args(["push", "-q", &fixture.remote_url()])
            .arg(format!("{head}:refs/heads/control"))
            .output()
            .unwrap();
        assert!(control.status.success(), "{}", stderr(&control));
        assert_eq!(rev(&decoy, "refs/heads/control"), Some(head.clone()));
        assert_eq!(fixture.remote_branch("control"), None, "{rewrite}");

        let errors = [
            repo.push_new_branch(&remote, NEW_BRANCH, &head)
                .unwrap_err(),
            repo.push_to_pr_head(&remote, PR_HEAD, &fixture.base, &head)
                .unwrap_err(),
            repo.delete_branch_with_tombstone(
                &remote,
                TASK,
                PR_HEAD,
                &fixture.base,
                "refs/quorum/cleanup/1/7/1",
            )
            .unwrap_err(),
            repo.retire_cleanup_tombstone(&remote, "refs/quorum/cleanup/1/7/1", &fixture.base)
                .unwrap_err(),
        ];
        for error in errors {
            let (code, text) = message(error);
            assert_eq!(code, 2, "{rewrite}: {text}");
            assert!(text.contains("rewritten"), "{rewrite}: {text}");
        }
        assert_eq!(fixture.remote_branch(NEW_BRANCH), None, "{rewrite}");
        assert_eq!(
            fixture.remote_branch(PR_HEAD),
            Some(fixture.base.clone()),
            "{rewrite}"
        );
        let decoy_refs = git(&decoy, &["for-each-ref", "--format=%(refname)"]);
        assert_eq!(decoy_refs, "refs/heads/control", "{rewrite}");
        assert_eq!(repo.resolve("refs/quorum/cleanup/1/7/1").unwrap(), None);
    }
}

/// Under `hermetic` no operator configuration is read: the planted global
/// `credential.helper`, hooks path, and `insteadOf`/`pushInsteadOf` rewrites
/// to a tripwire transport are all inert, and the push lands on
/// `remote_url`. Under `inherit` the same plant is live (the rewrite is
/// refused at construction).
#[test]
fn hermetic_ignores_planted_global_credential_helper() {
    let fixture = Fixture::new();
    plant_operator(
        &fixture.home,
        &fixture.tripwire,
        &fixture.remote_url(),
        &["insteadOf", "pushInsteadOf"],
    );
    fixture.set_remote(PR_HEAD, &fixture.base);
    let hardened = fixture.hardened();
    let repo = fixture.private_repo(&hardened);
    let head = fixture.commit(&fixture.base, "work.txt");
    fixture.seed(&repo, &head, &task_head_ref(TASK));
    let url = validate_remote_url(&fixture.remote_url()).unwrap();
    let error =
        FetchSource::new(&hardened, &repo, &url, TransportConfig::Inherit, &[]).unwrap_err();
    assert_eq!(error.exit_code(), 2, "{error}");

    let remote = fixture.handle(&hardened, &repo, TransportConfig::Hermetic);
    repo.push_new_branch(&remote, NEW_BRANCH, &head).unwrap();
    repo.push_to_pr_head(&remote, PR_HEAD, &fixture.base, &head)
        .unwrap();
    assert_eq!(fixture.remote_branch(NEW_BRANCH), Some(head.clone()));
    assert_eq!(fixture.remote_branch(PR_HEAD), Some(head));
    let fired = fixture.tripwire.fired();
    assert!(
        !fired.iter().any(|name| name.contains("credential")),
        "{fired:?}"
    );
    fixture.tripwire.assert_empty();
}

/// The remote's own `pre-receive` runs (it is the remote's policy) and
/// rejects. The API returns git's and the remote's rejection text, bounded,
/// with no local hook section.
#[test]
fn remote_pre_receive_rejection_text_is_returned_without_a_hook_section() {
    for config in CONFIGS {
        let fixture = Fixture::new();
        fixture.set_remote(PR_HEAD, &fixture.base);
        let hardened = fixture.hardened();
        let repo = fixture.private_repo(&hardened);
        let head = fixture.commit(&fixture.base, "work.txt");
        fixture.seed(&repo, &head, &task_head_ref(TASK));
        let remote = fixture.handle(&hardened, &repo, config);
        write_executable(
            &fixture.remote.join("hooks/pre-receive"),
            "#!/bin/sh\necho 'REMOTE: FAIL known remote marker' >&2\nexit 1\n",
        );
        let errors = [
            repo.push_new_branch(&remote, NEW_BRANCH, &head)
                .unwrap_err(),
            repo.push_to_pr_head(&remote, PR_HEAD, &fixture.base, &head)
                .unwrap_err(),
        ];
        for error in errors {
            let (code, text) = message(error);
            assert_eq!(code, 3, "{config:?}: {text}");
            assert!(text.contains("rejected:\nstderr:\n"), "{text}");
            assert!(text.contains("REMOTE: FAIL known remote marker"), "{text}");
            assert!(text.contains("failed to push some refs"), "{text}");
            assert!(!text.contains("hook-stdout"), "{text}");
            assert!(!text.contains("PREFLIGHT"), "{text}");
        }
        assert_eq!(fixture.remote_branch(NEW_BRANCH), None);
        assert_eq!(fixture.remote_branch(PR_HEAD), Some(fixture.base.clone()));

        write_executable(
            &fixture.remote.join("hooks/pre-receive"),
            "#!/bin/sh\necho 'REMOTE: FAIL remote headline' >&2\ni=0\n\
             while [ \"$i\" -lt 4096 ]; do printf x >&2; i=$((i + 1)); done\n\
             echo >&2\necho 'REMOTE: FAIL remote tail' >&2\nexit 1\n",
        );
        let (_, text) = message(
            repo.push_new_branch(&remote, NEW_BRANCH, &head)
                .unwrap_err(),
        );
        assert!(
            text.len() <= PUSH_REJECTION_MAX_BYTES + "io: ".len(),
            "{}",
            text.len()
        );
        assert!(text.contains("REMOTE: FAIL remote headline"), "{text}");
        assert!(text.contains("<middle truncated>"), "{text}");
        assert!(text.contains("failed to push some refs"), "{text}");
        fixture.tripwire.assert_empty();
    }
}

// ---------------------------------------------------------------------------
// Ported lease and fast-forward tests (`push_to_pr_head`, `push_new_branch`)

/// A fixture with the remote PR head at `base`, the private repository
/// holding `head` (a child of `base`) as the task head, and a hermetic
/// remote handle.
struct Published {
    fixture: Fixture,
    repo: PrivateRepo,
    remote: FetchSource,
    head: String,
}

fn published_with(git_bin: Option<PathBuf>, fixture: Fixture) -> Published {
    fixture.set_remote(PR_HEAD, &fixture.base);
    let hardened = match git_bin {
        Some(bin) => fixture.hardened_with(&bin),
        None => fixture.hardened(),
    };
    let repo = fixture.private_repo(&hardened);
    let head = fixture.commit(&fixture.base, "work.txt");
    fixture.seed(&repo, &head, &task_head_ref(TASK));
    let remote = fixture.handle(&hardened, &repo, TransportConfig::Hermetic);
    Published {
        fixture,
        repo,
        remote,
        head,
    }
}

fn published() -> Published {
    published_with(None, Fixture::new())
}

#[test]
fn push_to_pr_head_rejects_a_stale_authoritative_sha() {
    let p = published();
    let moved = p.fixture.commit(&p.fixture.base, "moved.txt");
    p.fixture.set_remote(PR_HEAD, &moved);
    let (code, text) = message(
        p.repo
            .push_to_pr_head(&p.remote, PR_HEAD, &p.fixture.base, &p.head)
            .unwrap_err(),
    );
    assert_eq!(code, 3, "{text}");
    assert!(
        text.contains("PR head changed before daemon push"),
        "{text}"
    );
    assert_eq!(p.fixture.remote_branch(PR_HEAD), Some(moved));
}

#[test]
fn push_to_pr_head_rejects_rewritten_published_lineage_before_push() {
    let p = published();
    let published_tip = p.fixture.commit(&p.fixture.base, "published.txt");
    p.fixture.set_remote(PR_HEAD, &published_tip);
    // `head` is a sibling of the published tip: a rebased/rebuilt lineage.
    let (_, text) = message(
        p.repo
            .push_to_pr_head(&p.remote, PR_HEAD, &published_tip, &p.head)
            .unwrap_err(),
    );
    assert!(text.contains("rewrites published PR head"), "{text}");
    assert!(
        text.contains("merge the base branch instead of rebasing"),
        "{text}"
    );
    assert_eq!(p.fixture.remote_branch(PR_HEAD), Some(published_tip));
}

#[test]
fn push_uses_the_durable_source_when_the_task_head_moves_after_intent() {
    let p = published();
    let later = p.fixture.commit(&p.head, "later.txt");
    p.fixture.seed(&p.repo, &later, &task_head_ref(TASK));
    assert_eq!(
        p.repo
            .push_to_pr_head(&p.remote, PR_HEAD, &p.fixture.base, &p.head)
            .unwrap(),
        p.head
    );
    assert_eq!(p.fixture.remote_branch(PR_HEAD), Some(p.head.clone()));
}

/// A crash-window replay publishes the exact pinned intent after the task
/// refs are gone; the pin is retired only at that source.
#[test]
fn publication_pin_replays_exact_source_after_task_ref_deletion() {
    let p = published();
    p.repo.pin_publication_source(TASK, &p.head).unwrap();
    p.fixture
        .seed(&p.repo, &p.fixture.base, "refs/quorum/tasks/7/base");
    p.repo.delete_task_refs(TASK).unwrap();
    assert_eq!(p.repo.resolve(&task_head_ref(TASK)).unwrap(), None);
    assert_eq!(p.repo.resolve("refs/quorum/tasks/7/base").unwrap(), None);

    assert_eq!(
        p.repo
            .push_to_pr_head(&p.remote, PR_HEAD, &p.fixture.base, &p.head)
            .unwrap(),
        p.head
    );
    assert_eq!(p.fixture.remote_branch(PR_HEAD), Some(p.head.clone()));

    // A mismatched retirement leaves the pin intact.
    let error = p
        .repo
        .retire_publication_source(TASK, &p.fixture.base)
        .unwrap_err();
    assert_eq!(error.exit_code(), 3, "{error}");
    assert_eq!(
        p.repo.resolve(&publication_ref(TASK)).unwrap(),
        Some(p.head.clone())
    );
    p.repo.retire_publication_source(TASK, &p.head).unwrap();
    assert_eq!(p.repo.resolve(&publication_ref(TASK)).unwrap(), None);
}

#[test]
fn pin_refuses_a_source_that_is_not_an_exact_local_commit() {
    let p = published();
    let absent = p.fixture.commit(&p.fixture.base, "absent.txt");
    let tree = git(
        &p.fixture.source,
        &["rev-parse", &format!("{}^{{tree}}", p.head)],
    );
    for bad in [absent.as_str(), tree.as_str()] {
        let error = p.repo.pin_publication_source(TASK, bad).unwrap_err();
        assert_eq!(error.exit_code(), 3, "{error}");
    }
    for bad in ["HEAD", "not-a-sha", &p.head[..12]] {
        let error = p.repo.pin_publication_source(TASK, bad).unwrap_err();
        assert_eq!(error.exit_code(), 2, "{bad}: {error}");
    }
    assert_eq!(
        p.repo
            .pin_publication_source(0, &p.head)
            .unwrap_err()
            .exit_code(),
        2
    );
    assert_eq!(p.repo.resolve(&publication_ref(TASK)).unwrap(), None);
}

#[test]
fn publication_ref_reconciliation_restores_intents_and_retires_orphans() {
    let p = published();
    let expected_sha = p.head.clone();
    let other_sha = p.fixture.base.clone();
    p.repo.pin_publication_source(1, &expected_sha).unwrap();
    p.fixture
        .seed(&p.repo, &other_sha, "refs/quorum/tasks/2/base");
    p.repo.pin_publication_source(2, &other_sha).unwrap();
    p.repo.pin_publication_source(3, &other_sha).unwrap();
    // Task 30's pin must not be listed as task 3's.
    p.repo.pin_publication_source(30, &other_sha).unwrap();

    let expected = HashMap::from([
        (1, Some(expected_sha.clone())),
        (2, Some(expected_sha.clone())),
        (3, None),
        (4, Some(expected_sha.clone())),
    ]);
    assert_eq!(
        p.repo.reconcile_publication_sources(&expected).unwrap(),
        PublicationReconcile {
            kept: 1,
            restored: 2,
            retired: 1,
        }
    );
    for task in [1, 2, 4] {
        assert_eq!(
            p.repo.resolve(&publication_ref(task)).unwrap(),
            Some(expected_sha.clone())
        );
    }
    assert_eq!(p.repo.resolve(&publication_ref(3)).unwrap(), None);
    assert_eq!(
        p.repo.resolve(&publication_ref(30)).unwrap(),
        Some(other_sha)
    );

    // An intent naming an unavailable commit fails loudly.
    let absent = p.fixture.commit(&p.fixture.base, "absent.txt");
    let error = p
        .repo
        .reconcile_publication_sources(&HashMap::from([(5, Some(absent))]))
        .unwrap_err();
    assert!(error.to_string().contains("unavailable commit"), "{error}");
    assert_eq!(p.repo.resolve(&publication_ref(5)).unwrap(), None);
    // Replay is a no-op.
    assert_eq!(
        p.repo.reconcile_publication_sources(&expected).unwrap(),
        PublicationReconcile {
            kept: 3,
            restored: 0,
            retired: 0,
        }
    );
}

/// A git wrapper that, on the first `push`, has a rival force `rival_sha`
/// onto `refs/heads/<branch>` of the remote before the daemon's push runs.
fn racing_git(fixture: &Fixture, branch: &str, rival_sha: &str) -> PathBuf {
    let wrapper = fixture.path().join("bin/git");
    write_executable(
        &wrapper,
        &format!(
            "#!/bin/sh\n\
             case \" $* \" in *\" push \"*)\n\
             \x20 if [ ! -e '{marker}' ]; then\n\
             \x20   : > '{marker}'\n\
             \x20   '{real}' --git-dir='{rival}/.git' push -q --force '{remote}' \
             '{rival_sha}:refs/heads/{branch}' >/dev/null 2>&1 || exit 97\n\
             \x20 fi ;;\n\
             esac\n\
             exec '{real}' \"$@\"\n",
            marker = fixture.path().join("raced").display(),
            real = real_git().display(),
            rival = fixture.source.display(),
            remote = fixture.remote_url(),
        ),
    );
    wrapper
}

#[test]
fn force_with_lease_rejects_a_writer_racing_between_fetch_and_push() {
    let fixture = Fixture::new();
    let rival = fixture.commit(&fixture.base, "rival.txt");
    let wrapper = racing_git(&fixture, PR_HEAD, &rival);
    let p = published_with(Some(wrapper), fixture);
    let error = p
        .repo
        .push_to_pr_head(&p.remote, PR_HEAD, &p.fixture.base, &p.head)
        .unwrap_err();
    assert!(error.to_string().contains("rejected"), "{error}");
    assert!(p.fixture.path().join("raced").exists());
    assert_eq!(p.fixture.remote_branch(PR_HEAD), Some(rival));
}

#[test]
fn zero_lease_rejects_a_writer_racing_to_create_the_branch() {
    let fixture = Fixture::new();
    let rival = fixture.commit(&fixture.base, "rival.txt");
    let wrapper = racing_git(&fixture, NEW_BRANCH, &rival);
    let p = published_with(Some(wrapper), fixture);
    let error = p
        .repo
        .push_new_branch(&p.remote, NEW_BRANCH, &p.head)
        .unwrap_err();
    assert!(error.to_string().contains("rejected"), "{error}");
    assert!(p.fixture.path().join("raced").exists());
    assert_eq!(p.fixture.remote_branch(NEW_BRANCH), Some(rival));
}

#[test]
fn initial_push_replays_after_a_crash_and_refuses_an_ambiguous_branch() {
    let p = published();
    for _ in 0..2 {
        assert_eq!(
            p.repo
                .push_new_branch(&p.remote, NEW_BRANCH, &p.head)
                .unwrap(),
            p.head
        );
    }
    assert_eq!(p.fixture.remote_branch(NEW_BRANCH), Some(p.head.clone()));
    let error = p
        .repo
        .push_new_branch(&p.remote, PR_HEAD, &p.head)
        .unwrap_err();
    assert!(error.to_string().contains("already exists"), "{error}");
    assert_eq!(
        p.fixture.remote_branch(PR_HEAD),
        Some(p.fixture.base.clone())
    );
    // A ref whose name merely ends in the branch name is not the branch.
    let tail = format!("x/refs/heads/{}", "daemon/tail-t7");
    p.fixture.set_remote(&tail, &p.fixture.base);
    assert_eq!(
        p.repo
            .push_new_branch(&p.remote, "daemon/tail-t7", &p.head)
            .unwrap(),
        p.head
    );
    assert_eq!(
        p.fixture.remote_branch("daemon/tail-t7"),
        Some(p.head.clone())
    );
}

#[test]
fn publication_refuses_bad_input_before_any_transport() {
    let p = published();
    for branch in ["", "a..b", "x:y", "a b", "-x"] {
        let full = p.repo.push_new_branch(&p.remote, branch, &p.head);
        if branch == "-x" {
            // `refs/heads/-x` is a valid ref name; it is data, not an option.
            assert_eq!(full.unwrap(), p.head);
            assert_eq!(p.fixture.remote_branch("-x"), Some(p.head.clone()));
            continue;
        }
        assert_eq!(full.unwrap_err().exit_code(), 2, "{branch:?}");
    }
    assert_eq!(
        p.repo
            .push_to_pr_head(&p.remote, PR_HEAD, "stale", &p.head)
            .unwrap_err()
            .exit_code(),
        2
    );
    // A source absent from the private repository never reaches the remote.
    let absent = p.fixture.commit(&p.fixture.base, "absent.txt");
    let error = p
        .repo
        .push_new_branch(&p.remote, NEW_BRANCH, &absent)
        .unwrap_err();
    assert_eq!(error.exit_code(), 3, "{error}");
    assert!(error.to_string().contains("not an exact commit"), "{error}");
    assert_eq!(p.fixture.remote_branch(NEW_BRANCH), None);

    // A handle built for another private repository is refused.
    let hardened = p.fixture.hardened();
    let other = PrivateRepo::create(
        &hardened,
        p.fixture.path().join("other.git"),
        ObjectFormat::Sha1,
    )
    .unwrap();
    p.fixture.seed(&other, &p.head, &task_head_ref(TASK));
    let error = other
        .push_new_branch(&p.remote, NEW_BRANCH, &p.head)
        .unwrap_err();
    assert_eq!(error.exit_code(), 3, "{error}");
    assert_eq!(p.fixture.remote_branch(NEW_BRANCH), None);
}

// ---------------------------------------------------------------------------
// Task refs and cleanup tombstones (M17–M21)

#[test]
fn discover_task_head_requires_descent_from_provenance() {
    let p = published();
    assert_eq!(
        p.repo.discover_task_head(TASK, &p.fixture.base).unwrap(),
        Some(p.head.clone())
    );
    assert_eq!(p.repo.discover_task_head(8, &p.fixture.base).unwrap(), None);
    let unrelated = p.fixture.commit(&p.fixture.base, "unrelated.txt");
    p.fixture
        .seed(&p.repo, &unrelated, "refs/quorum/tasks/8/base");
    let error = p.repo.discover_task_head(TASK, &unrelated).unwrap_err();
    assert!(error.to_string().contains("not a descendant"), "{error}");
}

#[test]
fn resolve_ref_sha_names_a_commit_or_fails() {
    let p = published();
    assert_eq!(
        p.repo.resolve_ref_sha(&task_head_ref(TASK)).unwrap(),
        p.head
    );
    assert_eq!(
        p.repo
            .resolve_ref_sha("refs/remotes/origin/main")
            .unwrap_err()
            .exit_code(),
        3
    );
    for bad in ["origin/main", "HEAD", "refs/heads/a..b"] {
        assert_eq!(p.repo.resolve_ref_sha(bad).unwrap_err().exit_code(), 2);
    }
}

#[test]
fn delete_task_refs_is_scoped_and_idempotent() {
    let p = published();
    p.fixture
        .seed(&p.repo, &p.fixture.base, "refs/quorum/tasks/7/base");
    p.fixture
        .seed(&p.repo, &p.head, "refs/quorum/tasks/70/head");
    p.repo.pin_publication_source(TASK, &p.head).unwrap();
    p.repo.delete_task_refs(TASK).unwrap();
    p.repo.delete_task_refs(TASK).unwrap();
    let refs = git(p.repo.path(), &["for-each-ref", "--format=%(refname)"]);
    assert_eq!(
        refs,
        format!("{}\nrefs/quorum/tasks/70/head", publication_ref(TASK))
    );
}

#[test]
fn remote_and_local_tombstone_delete_is_cas_safe_and_replay_safe() {
    let p = published();
    let (fixture, repo, remote) = (&p.fixture, &p.repo, &p.remote);
    let expected = p.head.clone();
    fixture.set_remote("daemon/remote", &expected);
    let tombstone = "refs/quorum/cleanup/4/5/6";
    repo.delete_branch_with_tombstone(remote, TASK, "daemon/remote", &expected, tombstone)
        .unwrap();
    assert_eq!(fixture.remote_branch("daemon/remote"), None);
    assert_eq!(
        fixture.remote_branch("quorum-cleanup/4/5/6"),
        Some(expected.clone())
    );
    assert_eq!(repo.resolve(tombstone).unwrap(), Some(expected.clone()));
    assert_eq!(repo.resolve(&task_head_ref(TASK)).unwrap(), None);

    // A crash before DB settlement may be followed by same-name recreation
    // on both sides. The durable tombstones make the replay inert.
    fixture.set_remote("daemon/remote", &expected);
    fixture.seed(repo, &fixture.base, &task_head_ref(TASK));
    repo.delete_branch_with_tombstone(remote, TASK, "daemon/remote", &expected, tombstone)
        .unwrap();
    assert_eq!(
        fixture.remote_branch("daemon/remote"),
        Some(expected.clone())
    );
    assert_eq!(
        repo.resolve(&task_head_ref(TASK)).unwrap(),
        Some(fixture.base.clone())
    );

    repo.retire_cleanup_tombstone(remote, tombstone, &expected)
        .unwrap();
    assert_eq!(fixture.remote_branch("quorum-cleanup/4/5/6"), None);
    assert_eq!(repo.resolve(tombstone).unwrap(), None);
    // Retirement replays cleanly.
    repo.retire_cleanup_tombstone(remote, tombstone, &expected)
        .unwrap();

    // A moved remote branch defeats a new deletion and is left intact.
    fixture.set_remote("daemon/remote", &fixture.base);
    let error = repo
        .delete_branch_with_tombstone(
            remote,
            TASK,
            "daemon/remote",
            &expected,
            "refs/quorum/cleanup/4/5/7",
        )
        .unwrap_err();
    assert!(
        error.to_string().contains("remote branch SHA mismatch"),
        "{error}"
    );
    assert_eq!(
        fixture.remote_branch("daemon/remote"),
        Some(fixture.base.clone())
    );
    assert_eq!(fixture.remote_branch("quorum-cleanup/4/5/7"), None);

    // A moved task head defeats the local transaction.
    let error = repo
        .delete_branch_with_tombstone(
            remote,
            TASK,
            "daemon/absent",
            &expected,
            "refs/quorum/cleanup/4/5/8",
        )
        .unwrap_err();
    assert!(
        error.to_string().contains("task head SHA mismatch"),
        "{error}"
    );
    assert_eq!(repo.resolve("refs/quorum/cleanup/4/5/8").unwrap(), None);
    assert_eq!(
        repo.resolve(&task_head_ref(TASK)).unwrap(),
        Some(fixture.base.clone())
    );

    // A mismatched settled tombstone is refused and left intact.
    fixture.set_remote("quorum-cleanup/4/5/9", &fixture.base);
    let error = repo
        .retire_cleanup_tombstone(remote, "refs/quorum/cleanup/4/5/9", &expected)
        .unwrap_err();
    assert!(error.to_string().contains("mismatch"), "{error}");
    assert_eq!(
        fixture.remote_branch("quorum-cleanup/4/5/9"),
        Some(fixture.base.clone())
    );

    for bad in [
        "refs/heads/x",
        "refs/quorum/cleanupx/1",
        "refs/quorum/cleanup/../x",
    ] {
        let error = repo
            .delete_branch_with_tombstone(remote, TASK, "daemon/remote", &expected, bad)
            .unwrap_err();
        assert_eq!(error.exit_code(), 2, "{bad}: {error}");
    }
}

#[test]
fn absent_branch_and_task_head_get_tombstones_before_recreation() {
    let p = published();
    let (fixture, repo, remote) = (&p.fixture, &p.repo, &p.remote);
    let expected = p.head.clone();
    repo.delete_task_refs(TASK).unwrap();
    let tombstone = "refs/quorum/cleanup/9/8/7";
    repo.delete_branch_with_tombstone(remote, TASK, "daemon/absent", &expected, tombstone)
        .unwrap();
    assert_eq!(repo.resolve(tombstone).unwrap(), Some(expected.clone()));
    assert_eq!(
        fixture.remote_branch("quorum-cleanup/9/8/7"),
        Some(expected.clone())
    );
    fixture.seed(repo, &expected, &task_head_ref(TASK));
    fixture.set_remote("daemon/absent", &expected);
    repo.delete_branch_with_tombstone(remote, TASK, "daemon/absent", &expected, tombstone)
        .unwrap();
    assert_eq!(
        repo.resolve(&task_head_ref(TASK)).unwrap(),
        Some(expected.clone())
    );
    assert_eq!(fixture.remote_branch("daemon/absent"), Some(expected));
}

//! `Workspace::seed` (sandboxed-workspace technical spec, "Workspace
//! lifecycle" §2 "Seed" and the seed-variant table; implementation plan §9
//! "Seeded workspace", "Hostile repository content", and "Rename").
//!
//! Every test runs real git against a real private repository and a real
//! filesystem. The base commit is hostile: filter, diff, and merge
//! attributes, `.githooks/post-checkout`, an executable `preflight.sh`, and
//! symlinks to `$HOME` and to the database file.

#[path = "support/hostile_git.rs"]
mod hostile_git;

use hostile_git::*;
use quorum_core::error::QuorumError;
use quorum_core::git::{HardenedGit, ObjectFormat, WorkspaceMode};
use quorum_core::private_repo::workspace::{
    base_ref, Identity, SeedTarget, SeedVariant, Workspace, STAGING_DIR_NAME,
};
use quorum_core::private_repo::PrivateRepo;
use std::ffi::OsString;
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::path::{Path, PathBuf};
use tempfile::TempDir;

const BRANCH: &str = "quorum/task-7";
const TASK: i64 = 7;

struct Scene {
    root: TempDir,
    format: ObjectFormat,
    hardened: HardenedGit,
    repo: PrivateRepo,
    worktree_base: PathBuf,
    src: PathBuf,
    home: PathBuf,
    db: PathBuf,
    tripwire: Tripwire,
    identity: Identity,
    /// The hostile base commit (`A`).
    base: String,
    /// `refs/remotes/origin/main`: a child of `A` (`B`).
    upstream: String,
    /// `refs/quorum/tasks/7/head` and `refs/quorum/pr/12`: another child of
    /// `A` (`C`).
    imported: String,
    /// `refs/quorum/continuation/7`: the merge of `C` and `B` (`M`).
    merge: String,
    /// `refs/remotes/origin/feature`: a third child of `A` (`D`).
    feature: String,
    /// `refs/quorum-recover/7/snapshot`: a child of `C` with uncommitted
    /// changes (`S`).
    snapshot: String,
}

impl Scene {
    /// With `planted`, the daemon's environment carries `plant_parent_env`
    /// and its `HOME` holds `plant_operator`'s global configuration
    /// (`core.hooksPath` with `post-index-change`, global filter drivers).
    fn new(format: ObjectFormat, planted: bool) -> Self {
        let root = tempfile::tempdir().unwrap();
        let state = root.path().join("state");
        let home = root.path().join("home");
        let worktree_base = root.path().join("worktrees");
        let src = root.path().join("src");
        for dir in [&state, &home, &worktree_base, &src] {
            std::fs::create_dir_all(dir).unwrap();
        }
        std::fs::set_permissions(&home, std::fs::Permissions::from_mode(0o750)).unwrap();
        let db = state.join("quorum.db");
        std::fs::write(&db, SENTINEL_SECRET).unwrap();
        std::fs::set_permissions(&db, std::fs::Permissions::from_mode(0o600)).unwrap();
        let tripwire = Tripwire::new(root.path());

        git(
            &src,
            &[
                "init",
                "-q",
                "-b",
                "main",
                &format!("--object-format={}", format_name(format)),
            ],
        );
        std::fs::write(src.join(".gitattributes"), HOSTILE_ATTRIBUTES).unwrap();
        tripwire.install(
            &src.join(".githooks/post-checkout"),
            "base-githooks-post-checkout",
        );
        tripwire.install(
            &src.join(".githooks/post-index-change"),
            "base-githooks-post-index-change",
        );
        tripwire.install(&src.join("preflight.sh"), "base-preflight");
        std::os::unix::fs::symlink(&home, src.join("home-link")).unwrap();
        std::os::unix::fs::symlink(&db, src.join("db-link")).unwrap();
        std::fs::write(src.join("notes.txt"), "base notes\n").unwrap();
        let base = commit_all(&src, "hostile base");

        std::fs::write(src.join("upstream.txt"), "upstream\n").unwrap();
        let upstream = commit_all(&src, "upstream");

        git(&src, &["checkout", "-q", "-b", "work", &base]);
        std::fs::write(src.join("work.txt"), "work\n").unwrap();
        let imported = commit_all(&src, "imported");

        git(&src, &["checkout", "-q", "-b", "merge", &imported]);
        git(&src, &["merge", "-q", "--no-edit", "main"]);
        let merge = git(&src, &["rev-parse", "HEAD"]);

        git(&src, &["checkout", "-q", "-b", "snap", &imported]);
        std::fs::write(src.join("notes.txt"), "uncommitted notes\n").unwrap();
        std::fs::write(src.join("new.txt"), "untracked\n").unwrap();
        std::fs::remove_file(src.join("work.txt")).unwrap();
        let snapshot = commit_all(&src, "recover snapshot");

        git(&src, &["checkout", "-q", "-b", "feature", &base]);
        std::fs::write(src.join("feature.txt"), "feature\n").unwrap();
        let feature = commit_all(&src, "feature");
        git(&src, &["checkout", "-q", "main"]);

        let path = std::env::join_paths([
            real_git().parent().unwrap().to_path_buf(),
            PathBuf::from("/usr/bin"),
            PathBuf::from("/bin"),
        ])
        .unwrap();
        let mut env: Vec<(OsString, OsString)> =
            vec![("PATH".into(), path), ("HOME".into(), home.clone().into())];
        let repo_path = state.join("repository.git");
        if planted {
            plant_operator(&home, &tripwire, &file_url(&repo_path), &[]);
            env.extend(
                plant_parent_env(root.path(), &tripwire)
                    .into_iter()
                    .map(|(key, value)| (key.into(), value)),
            );
        }
        let hardened =
            HardenedGit::startup_with_env(real_git(), &state, WorkspaceMode::Clone, env).unwrap();
        let repo = PrivateRepo::create(&hardened, &repo_path, format).unwrap();
        git(
            &src,
            &[
                "push",
                "-q",
                repo_path.to_str().unwrap(),
                "main:refs/remotes/origin/main",
                "feature:refs/remotes/origin/feature",
                "work:refs/quorum/tasks/7/head",
                "work:refs/quorum/pr/12",
                "merge:refs/quorum/continuation/7",
                "snap:refs/quorum-recover/7/snapshot",
            ],
        );
        Scene {
            root,
            format,
            hardened,
            repo,
            worktree_base,
            src,
            home,
            db,
            tripwire,
            identity: Identity {
                name: "Quorum \"Operator\"".into(),
                email: "operator@example.invalid".into(),
            },
            base,
            upstream,
            imported,
            merge,
            feature,
            snapshot,
        }
    }

    fn seed(&self, name: &str, variant: &SeedVariant) -> Result<Workspace, QuorumError> {
        let target = SeedTarget {
            worktree_base: &self.worktree_base,
            name,
            branch: BRANCH,
            base: "main",
            identity: &self.identity,
        };
        Workspace::seed(&self.hardened, &self.repo, &target, variant)
    }

    fn first_run(&self) -> SeedVariant {
        SeedVariant::FirstRun {
            task_id: TASK,
            base_sha: self.base.clone(),
        }
    }

    fn staging_entries(&self) -> Vec<String> {
        match std::fs::read_dir(self.worktree_base.join(STAGING_DIR_NAME)) {
            Ok(entries) => entries
                .map(|entry| entry.unwrap().file_name().into_string().unwrap())
                .collect(),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Vec::new(),
            Err(error) => panic!("read staging: {error}"),
        }
    }

    fn private_ref(&self, name: &str) -> Option<String> {
        let output = fixture_git(self.repo.path())
            .args(["rev-parse", "--verify", "--quiet", name])
            .output()
            .unwrap();
        output
            .status
            .success()
            .then(|| String::from_utf8(output.stdout).unwrap().trim().to_string())
    }
}

fn commit_all(dir: &Path, message: &str) -> String {
    git(dir, &["add", "-A"]);
    git(dir, &["commit", "-q", "-m", message]);
    git(dir, &["rev-parse", "HEAD"])
}

fn mode(path: &Path) -> u32 {
    std::fs::metadata(path).unwrap().permissions().mode() & 0o7777
}

/// Every regular file under `dir`, recursively, without following symlinks.
fn files_under(dir: &Path, out: &mut Vec<PathBuf>) {
    for entry in std::fs::read_dir(dir).unwrap() {
        let entry = entry.unwrap();
        let kind = entry.file_type().unwrap();
        if kind.is_dir() {
            files_under(&entry.path(), out);
        } else if kind.is_file() {
            out.push(entry.path());
        }
    }
}

/// No remote, no `hooks/`, only the identity in the config (plus the
/// object-format extension of a SHA-256 repository), and no hardlinked
/// object file.
fn assert_self_contained(scene: &Scene, ws: &Path) {
    let git_dir = ws.join(".git");
    assert!(
        std::fs::symlink_metadata(git_dir.join("hooks")).is_err(),
        "the workspace has a hooks directory"
    );
    let config = git(
        &scene.src,
        &[
            "config",
            "--file",
            git_dir.join("config").to_str().unwrap(),
            "--list",
        ],
    );
    let mut expected = Vec::new();
    if scene.format == ObjectFormat::Sha256 {
        expected.push("core.repositoryformatversion=1".to_string());
        expected.push("extensions.objectformat=sha256".to_string());
    }
    expected.push(format!("user.name={}", scene.identity.name));
    expected.push(format!("user.email={}", scene.identity.email));
    assert_eq!(config.lines().collect::<Vec<_>>(), expected);
    assert_eq!(git(ws, &["remote"]), "");
    assert_eq!(git(ws, &["config", "user.name"]), scene.identity.name);

    let mut objects = Vec::new();
    files_under(&git_dir.join("objects"), &mut objects);
    assert!(!objects.is_empty(), "the workspace has no object files");
    for object in &objects {
        assert_eq!(
            std::fs::symlink_metadata(object).unwrap().nlink(),
            1,
            "{} is hardlinked",
            object.display()
        );
    }
}

/// Every recorded exclude SHA must exist in the workspace, or the export
/// step's `--not <exclude…>` cannot run.
fn assert_excludes_present(ws: &Path, workspace: &Workspace) {
    for sha in &workspace.exclude {
        git(ws, &["cat-file", "-e", &format!("{sha}^{{commit}}")]);
    }
}

#[test]
fn first_run_seed_is_self_contained_and_checks_hostile_content_out_verbatim() {
    for format in [ObjectFormat::Sha1, ObjectFormat::Sha256] {
        let scene = Scene::new(format, true);
        let home_mode = mode(&scene.home);
        let db_mode = mode(&scene.db);

        let workspace = scene.seed("task-7", &scene.first_run()).unwrap();
        let ws = scene.worktree_base.join("task-7");
        assert_eq!(workspace.path, ws);
        assert!(scene.staging_entries().is_empty(), "staging entry left");
        scene.tripwire.assert_empty();

        assert_self_contained(&scene, &ws);
        assert_eq!(
            git(&ws, &["symbolic-ref", "HEAD"]),
            format!("refs/heads/{BRANCH}")
        );
        assert_eq!(git(&ws, &["rev-parse", "HEAD"]), scene.base);
        assert_eq!(
            git(&ws, &["rev-parse", "refs/remotes/origin/main"]),
            scene.upstream
        );
        assert_eq!(scene.private_ref(&base_ref(TASK)), Some(scene.base.clone()));

        // Verbatim: the work tree matches the base commit exactly.
        assert_eq!(git(&ws, &["status", "--porcelain"]), "");
        assert_eq!(
            std::fs::read_to_string(ws.join(".gitattributes")).unwrap(),
            HOSTILE_ATTRIBUTES
        );
        for path in [
            "preflight.sh",
            ".githooks/post-checkout",
            ".githooks/post-index-change",
        ] {
            assert_eq!(
                std::fs::read(ws.join(path)).unwrap(),
                std::fs::read(scene.src.join(path)).unwrap(),
                "{path}"
            );
            assert_ne!(mode(&ws.join(path)) & 0o111, 0, "{path} is not executable");
        }
        assert_eq!(
            std::fs::read_link(ws.join("home-link")).unwrap(),
            scene.home
        );
        assert_eq!(std::fs::read_link(ws.join("db-link")).unwrap(), scene.db);
        assert_eq!(
            std::fs::read_to_string(ws.join("notes.txt")).unwrap(),
            "base notes\n"
        );

        // Nothing followed the symlinks.
        assert_eq!(mode(&scene.home), home_mode);
        assert_eq!(mode(&scene.db), db_mode);
        assert_eq!(std::fs::read_to_string(&scene.db).unwrap(), SENTINEL_SECRET);
        scene.tripwire.assert_empty();
    }
}

/// The seeding checkout honors the tree's own `eol` and
/// `working-tree-encoding` attributes (technical spec: `GIT_ATTR_SOURCE` is
/// not applied to the seeding checkout), while the hostile
/// `* filter=t diff=t merge=t` attributes still run nothing under
/// `plant_operator`'s global filter drivers and hooks.
#[test]
fn the_seeding_checkout_applies_eol_and_encoding_attributes_and_runs_nothing() {
    for format in [ObjectFormat::Sha1, ObjectFormat::Sha256] {
        let scene = Scene::new(format, true);
        let src = &scene.src;
        git(src, &["checkout", "-q", "-b", "eol", &scene.base]);
        std::fs::write(
            src.join(".gitattributes"),
            format!(
                "{HOSTILE_ATTRIBUTES}crlf.txt text eol=crlf\n\
                 utf16.txt text working-tree-encoding=UTF-16LE-BOM\n"
            ),
        )
        .unwrap();
        std::fs::write(src.join("crlf.txt"), "one\r\ntwo\r\n").unwrap();
        let mut utf16 = vec![0xFF, 0xFE];
        for unit in "héllo\n".encode_utf16() {
            utf16.extend(unit.to_le_bytes());
        }
        std::fs::write(src.join("utf16.txt"), &utf16).unwrap();
        let eol = commit_all(src, "eol and encoding attributes");
        git(src, &["checkout", "-q", "main"]);
        // The blobs are normalized: LF line endings, UTF-8 content.
        assert_eq!(
            git(src, &["cat-file", "blob", &format!("{eol}:crlf.txt")]),
            "one\ntwo"
        );
        assert_eq!(
            git(src, &["cat-file", "blob", &format!("{eol}:utf16.txt")]),
            "héllo"
        );
        git(
            src,
            &[
                "push",
                "-q",
                scene.repo.path().to_str().unwrap(),
                "eol:refs/quorum/continuation/eol",
            ],
        );

        let workspace = scene
            .seed(
                "task-eol",
                &SeedVariant::ContinuationMerge {
                    merge_ref: "refs/quorum/continuation/eol".into(),
                },
            )
            .unwrap();
        let ws = &workspace.path;
        assert_eq!(workspace.head, eol);
        scene.tripwire.assert_empty();
        assert_self_contained(&scene, ws);

        assert_eq!(
            std::fs::read(ws.join("crlf.txt")).unwrap(),
            b"one\r\ntwo\r\n"
        );
        assert_eq!(std::fs::read(ws.join("utf16.txt")).unwrap(), utf16);
        assert_eq!(
            std::fs::read_to_string(ws.join("notes.txt")).unwrap(),
            "base notes\n"
        );
        assert_eq!(git(ws, &["status", "--porcelain"]), "");
        scene.tripwire.assert_empty();
    }
}

#[test]
fn recorded_exclude_sets_match_the_seed_variant_table() {
    let scene = Scene::new(ObjectFormat::Sha1, false);
    let (a, b, c) = (&scene.base, &scene.upstream, &scene.imported);

    // First worker run: start base; exclude base, upstream tip.
    let first = scene.seed("first", &scene.first_run()).unwrap();
    assert_eq!(first.head, *a);
    assert_eq!(first.seeded_base_sha.as_deref(), Some(a.as_str()));
    assert_eq!(first.seeded_upstream_sha, *b);
    assert_eq!(first.start, vec![a.clone()]);
    assert_eq!(first.exclude, vec![a.clone(), b.clone()]);
    assert_excludes_present(&first.path, &first);

    // Rework or retry, workspace missing: start imported head; exclude
    // imported head, new upstream tip.
    let rework = scene
        .seed("rework", &SeedVariant::ReworkMissing { task_id: TASK })
        .unwrap();
    assert_eq!(rework.head, *c);
    assert_eq!(rework.seeded_base_sha, None);
    assert_eq!(rework.seeded_upstream_sha, *b);
    assert_eq!(rework.start, vec![c.clone()]);
    assert_eq!(rework.exclude, vec![c.clone(), b.clone()]);
    assert_excludes_present(&rework.path, &rework);
    assert_self_contained(&scene, &rework.path);

    // Rework or retry, workspace reused: nothing seeded; exclude imported
    // head and the upstream tip the workspace was seeded with.
    let reused = Workspace::reused(&rework.path, BRANCH, c, b).unwrap();
    assert_eq!(reused.start, vec![c.clone()]);
    assert_eq!(reused.exclude, vec![c.clone(), b.clone()]);

    // Continuation worker, clean base merge: start the merge; exclude the
    // merge, upstream tip.
    let merge = scene
        .seed(
            "merge",
            &SeedVariant::ContinuationMerge {
                merge_ref: "refs/quorum/continuation/7".into(),
            },
        )
        .unwrap();
    assert_eq!(merge.head, scene.merge);
    assert_eq!(merge.start, vec![scene.merge.clone()]);
    assert_eq!(merge.exclude, vec![scene.merge.clone(), b.clone()]);
    assert_excludes_present(&merge.path, &merge);

    // Conflicting continuation against the base: <theirs> is the upstream
    // tip. Start ours and theirs; exclude ours, theirs, upstream tip.
    let conflict = scene
        .seed(
            "conflict",
            &SeedVariant::Conflict {
                ours_ref: "refs/quorum/pr/12".into(),
                theirs_ref: "refs/remotes/origin/main".into(),
                theirs_branch: "main".into(),
            },
        )
        .unwrap();
    assert_eq!(conflict.head, *c);
    assert_eq!(conflict.start, vec![c.clone(), b.clone()]);
    assert_eq!(conflict.exclude, vec![c.clone(), b.clone()]);
    assert_eq!(
        git(&conflict.path, &["rev-parse", "refs/remotes/origin/main"]),
        *b
    );
    assert_excludes_present(&conflict.path, &conflict);

    // Sync judgment against another branch: <theirs> under its own name, the
    // upstream tip as origin/<base>.
    let judgment = scene
        .seed(
            "judgment",
            &SeedVariant::Conflict {
                ours_ref: "refs/quorum/pr/12".into(),
                theirs_ref: "refs/remotes/origin/feature".into(),
                theirs_branch: "feature".into(),
            },
        )
        .unwrap();
    assert_eq!(judgment.start, vec![c.clone(), scene.feature.clone()]);
    assert_eq!(
        judgment.exclude,
        vec![c.clone(), scene.feature.clone(), b.clone()]
    );
    assert_eq!(
        git(
            &judgment.path,
            &["rev-parse", "refs/remotes/origin/feature"]
        ),
        scene.feature
    );
    assert_eq!(
        git(&judgment.path, &["rev-parse", "refs/remotes/origin/main"]),
        *b
    );
    assert_excludes_present(&judgment.path, &judgment);

    // Resume from a recover ref: the branch is the snapshot's parent, the
    // work tree is the snapshot, the index is the parent.
    let recover = scene
        .seed(
            "recover",
            &SeedVariant::Recover {
                recover_ref: "refs/quorum-recover/7/snapshot".into(),
            },
        )
        .unwrap();
    assert_eq!(recover.head, *c);
    assert_eq!(recover.start, vec![c.clone()]);
    assert_eq!(recover.exclude, vec![c.clone(), b.clone()]);
    assert_eq!(git(&recover.path, &["rev-parse", "HEAD"]), *c);
    assert_eq!(git(&recover.path, &["diff", "--cached", "--name-only"]), "");
    // Raw output: `git()` trims the leading status column.
    let output = fixture_git(&recover.path)
        .args(["status", "--porcelain"])
        .output()
        .unwrap();
    assert!(output.status.success(), "{}", stderr(&output));
    let mut status: Vec<String> = String::from_utf8(output.stdout)
        .unwrap()
        .lines()
        .map(str::to_string)
        .collect();
    status.sort();
    assert_eq!(status, vec![" D work.txt", " M notes.txt", "?? new.txt"]);
    assert_eq!(
        std::fs::read_to_string(recover.path.join("notes.txt")).unwrap(),
        "uncommitted notes\n"
    );
    assert_ne!(scene.snapshot, *c);
    assert_excludes_present(&recover.path, &recover);
    assert_self_contained(&scene, &recover.path);

    assert!(scene.staging_entries().is_empty(), "staging entry left");
    scene.tripwire.assert_empty();
}

#[test]
fn the_first_seed_base_ref_is_create_only() {
    let scene = Scene::new(ObjectFormat::Sha1, false);
    scene.seed("one", &scene.first_run()).unwrap();
    // A retried first seed with the same base reuses the ref.
    scene.seed("two", &scene.first_run()).unwrap();
    assert_eq!(scene.private_ref(&base_ref(TASK)), Some(scene.base.clone()));

    // A different base never moves it, and nothing reaches the target.
    let error = scene
        .seed(
            "three",
            &SeedVariant::FirstRun {
                task_id: TASK,
                base_sha: scene.upstream.clone(),
            },
        )
        .unwrap_err();
    assert_eq!(error.exit_code(), 3, "{error}");
    assert!(error.to_string().contains("already names"), "{error}");
    assert_eq!(scene.private_ref(&base_ref(TASK)), Some(scene.base.clone()));
    assert!(std::fs::symlink_metadata(scene.worktree_base.join("three")).is_err());
    assert!(scene.staging_entries().is_empty(), "staging entry left");
}

#[test]
fn an_existing_target_makes_the_no_replace_rename_fail_and_stays_intact() {
    let scene = Scene::new(ObjectFormat::Sha1, false);

    // A run-created empty directory at the target name.
    let target = scene.worktree_base.join("task-7");
    std::fs::create_dir(&target).unwrap();
    let inode = std::fs::metadata(&target).unwrap().ino();
    let error = scene.seed("task-7", &scene.first_run()).unwrap_err();
    assert_eq!(error.exit_code(), 3, "{error}");
    assert!(
        error
            .to_string()
            .contains("already exists; refusing to replace it"),
        "{error}"
    );
    let meta = std::fs::symlink_metadata(&target).unwrap();
    assert!(meta.file_type().is_dir());
    assert_eq!(meta.ino(), inode);
    assert_eq!(std::fs::read_dir(&target).unwrap().count(), 0);
    assert!(scene.staging_entries().is_empty(), "staging entry left");

    // A symlink at the target is neither replaced nor followed.
    let sentinel = scene.root.path().join("sentinel-dir");
    std::fs::create_dir(&sentinel).unwrap();
    let link = scene.worktree_base.join("linked");
    std::os::unix::fs::symlink(&sentinel, &link).unwrap();
    let error = scene.seed("linked", &scene.first_run()).unwrap_err();
    assert!(error.to_string().contains("already exists"), "{error}");
    assert_eq!(std::fs::read_link(&link).unwrap(), sentinel);
    assert_eq!(std::fs::read_dir(&sentinel).unwrap().count(), 0);
    assert!(scene.staging_entries().is_empty(), "staging entry left");
    scene.tripwire.assert_empty();
}

#[test]
fn a_failed_seed_never_becomes_visible_at_the_target() {
    let scene = Scene::new(ObjectFormat::Sha1, false);
    // No refs/quorum/tasks/99/head in the private repository.
    let error = scene
        .seed("task-99", &SeedVariant::ReworkMissing { task_id: 99 })
        .unwrap_err();
    assert_eq!(error.exit_code(), 3, "{error}");
    assert!(std::fs::symlink_metadata(scene.worktree_base.join("task-99")).is_err());
    assert!(scene.staging_entries().is_empty(), "staging entry left");
}

#[test]
fn invalid_targets_are_refused_before_anything_is_created() {
    let scene = Scene::new(ObjectFormat::Sha1, false);
    for name in ["", ".staging", ".retired", "a/b", "..", "nul\0"] {
        let error = scene.seed(name, &scene.first_run()).unwrap_err();
        assert_eq!(error.exit_code(), 2, "{name:?}: {error}");
    }
    let error = scene
        .seed(
            "ok",
            &SeedVariant::FirstRun {
                task_id: TASK,
                base_sha: "not-a-sha".into(),
            },
        )
        .unwrap_err();
    assert_eq!(error.exit_code(), 2, "{error}");
    assert_eq!(std::fs::read_dir(&scene.worktree_base).unwrap().count(), 0);
    assert_eq!(scene.private_ref(&base_ref(TASK)), None);
}

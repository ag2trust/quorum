//! `PrivateRepo::review_materials` (sandboxed-workspace plan §13, "Review
//! materials"): diff/log materials match plain git on a fixture, planted
//! textconv/diff configuration never runs, oversized diffs end with a
//! `TRUNCATED` trailer, and `remerge.patch` reads the merge's sanitized
//! attribute tree.

#[path = "support/hostile_git.rs"]
mod hostile_git;

use hostile_git::*;
use quorum_core::error::QuorumError;
use quorum_core::git::{HardenedGit, ObjectFormat, WorkspaceMode};
use quorum_core::private_repo::{PrivateRepo, ReviewLimits, ReviewMaterials};
use std::ffi::OsString;
use std::path::{Path, PathBuf};
use tempfile::TempDir;

struct Fixture {
    root: TempDir,
    tripwire: Tripwire,
    repo: PrivateRepo,
    work: PathBuf,
}

impl Fixture {
    /// A private repository plus a scratch work repository whose commits
    /// [`Fixture::sync`] fetches into it. The daemon `HOME` holds a global
    /// `.gitconfig` with every hostile key, including a `diff.t.textconv`
    /// tripwire and `diff.external`.
    fn new() -> Self {
        let root = tempfile::tempdir().unwrap();
        let tripwire = Tripwire::new(root.path());
        let state = root.path().join("state");
        let home = root.path().join("home");
        std::fs::create_dir_all(&state).unwrap();
        plant_operator(&home, &tripwire, "https://example.invalid/r.git", &[]);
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
        let work = root.path().join("work");
        std::fs::create_dir_all(&work).unwrap();
        git(&work, &["init", "-q", "-b", "main"]);
        Fixture {
            root,
            tripwire,
            repo,
            work,
        }
    }

    fn write(&self, path: &str, content: &str) {
        let path = self.work.join(path);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, content).unwrap();
    }

    fn commit(&self, message: &str) -> String {
        git(&self.work, &["add", "-A"]);
        git(&self.work, &["commit", "-q", "-m", message]);
        git(&self.work, &["rev-parse", "HEAD"])
    }

    fn sync(&self) {
        let work = self.work.to_str().unwrap();
        git(
            self.repo.path(),
            &["fetch", "-q", work, "+refs/heads/*:refs/heads/*"],
        );
    }

    /// A fresh inputs directory.
    fn inputs(&self, name: &str) -> PathBuf {
        let dir = self.root.path().join(name);
        std::fs::create_dir(&dir).unwrap();
        dir
    }

    fn materials(
        &self,
        base: &str,
        head: &str,
        merge: Option<&str>,
        limits: &ReviewLimits,
    ) -> (PathBuf, ReviewMaterials) {
        let dir = self.inputs("inputs");
        let materials = self
            .repo
            .review_materials(base, head, merge, &dir, limits)
            .unwrap();
        (dir, materials)
    }

    /// Plain fixture git in the private repository.
    fn plain(&self, args: &[&str]) -> Vec<u8> {
        let output = fixture_git(self.repo.path()).args(args).output().unwrap();
        assert!(output.status.success(), "{}", stderr(&output));
        output.stdout
    }
}

fn read(dir: &Path, name: &str) -> Vec<u8> {
    std::fs::read(dir.join(name)).unwrap()
}

fn read_json(dir: &Path, name: &str) -> serde_json::Value {
    serde_json::from_slice(&read(dir, name)).unwrap()
}

#[test]
fn materials_match_plain_git_and_run_no_planted_command() {
    let fx = Fixture::new();
    // `* filter=t diff=t merge=t` in the tree; the global config defines
    // `diff.t.textconv`, `diff.t.command`, `diff.external`, and filter `t`.
    fx.write(".gitattributes", HOSTILE_ATTRIBUTES);
    fx.write("keep.txt", "one\ntwo\nthree\n");
    fx.write(
        "old-name.txt",
        "a fairly long line so the rename is detected\nsecond\n",
    );
    fx.write("gone.txt", "bye\n");
    let base = fx.commit("base");
    fx.write("keep.txt", "one\n2\nthree\n");
    std::fs::rename(fx.work.join("old-name.txt"), fx.work.join("new-name.txt")).unwrap();
    std::fs::remove_file(fx.work.join("gone.txt")).unwrap();
    fx.commit("edit and rename");
    fx.write("sub/added.txt", "new file\n");
    let head = fx.commit("add");
    fx.sync();

    let (dir, materials) = fx.materials("main~2", "main", None, &ReviewLimits::default());
    assert_eq!(materials.base_sha, base);
    assert_eq!(materials.head_sha, head);
    assert_eq!(materials.merge_sha, None);
    assert!(!materials.truncated);
    assert!(!dir.join("remerge.patch").exists());

    let range = format!("{base}...{head}");
    let diff = read(&dir, "diff.patch");
    assert_eq!(diff, fx.plain(&["diff", "-M", &range]));
    let diff = String::from_utf8(diff).unwrap();
    assert!(diff.contains("rename from old-name.txt"), "{diff}");
    assert!(diff.contains("+2"), "{diff}");
    assert_eq!(
        read(&dir, "diffstat.txt"),
        fx.plain(&["diff", "--stat=200", &range])
    );

    let files = read_json(&dir, "files.json");
    assert_eq!(files["truncated"], false);
    let listed: Vec<String> = files["files"]
        .as_array()
        .unwrap()
        .iter()
        .map(|file| {
            let status = file["status"].as_str().unwrap();
            match file.get("old_path") {
                Some(old) => format!(
                    "{status}\t{}\t{}",
                    old.as_str().unwrap(),
                    file["path"].as_str().unwrap()
                ),
                None => format!("{status}\t{}", file["path"].as_str().unwrap()),
            }
        })
        .collect();
    let expected = String::from_utf8(fx.plain(&["diff", "--name-status", "-M", &range])).unwrap();
    assert_eq!(listed, expected.lines().collect::<Vec<_>>());

    let log = read_json(&dir, "log.json");
    assert_eq!(log["truncated"], false);
    let commits = log["commits"].as_array().unwrap();
    let shas: Vec<&str> = commits.iter().map(|c| c["sha"].as_str().unwrap()).collect();
    let expected =
        String::from_utf8(fx.plain(&["log", "--format=%H", &format!("{base}..{head}")])).unwrap();
    assert_eq!(shas, expected.lines().collect::<Vec<_>>());
    assert_eq!(commits[0]["subject"], "add");
    assert_eq!(commits[0]["author"], "Fixture");
    // git's strict-ISO spelling of +0000 varies by release (`+00:00`, `Z`).
    let date = String::from_utf8(fx.plain(&["log", "-1", "--format=%aI", &head])).unwrap();
    assert_eq!(commits[0]["date"], date.trim());
    assert!(date.starts_with("2023-11-14T22:13:20"), "{date}");
    assert_eq!(commits[1]["parents"][0], base.as_str());

    fx.tripwire.assert_empty();
}

#[test]
fn log_is_cut_at_max_commits() {
    let fx = Fixture::new();
    fx.write("f", "0\n");
    let base = fx.commit("c0");
    for i in 1..=3 {
        fx.write("f", &format!("{i}\n"));
        fx.commit(&format!("c{i}"));
    }
    fx.sync();
    let limits = ReviewLimits {
        max_commits: 2,
        ..ReviewLimits::default()
    };
    let (dir, materials) = fx.materials(&base, "main", None, &limits);
    let log = read_json(&dir, "log.json");
    assert_eq!(log["truncated"], true);
    assert_eq!(log["commits"].as_array().unwrap().len(), 2);
    assert_eq!(log["commits"][0]["subject"], "c3");
    assert!(materials.truncated);
}

#[test]
fn oversized_diff_keeps_whole_patches_and_lists_omitted_paths() {
    let fx = Fixture::new();
    fx.write("a.txt", "a\n");
    fx.write("b.txt", "b\n");
    fx.write("c.txt", "c\n");
    let base = fx.commit("base");
    fx.write("a.txt", "small change\n");
    fx.write("b.txt", &"a large change line\n".repeat(5_000));
    fx.write("c.txt", "another small change\n");
    let head = fx.commit("big");
    fx.sync();

    let full = fx.plain(&["diff", "-M", &format!("{base}...{head}")]);
    let full = String::from_utf8(full).unwrap();
    let b_start = full.find("diff --git a/b.txt").unwrap();
    let limits = ReviewLimits {
        max_diff_bytes: b_start + 1_000,
        ..ReviewLimits::default()
    };
    let (dir, materials) = fx.materials(&base, &head, None, &limits);
    assert!(materials.truncated);
    let diff = String::from_utf8(read(&dir, "diff.patch")).unwrap();
    let (kept, trailer) = diff.split_at(diff.find("TRUNCATED: ").expect("trailer"));
    assert_eq!(kept, &full[..b_start], "only a.txt's whole patch is kept");
    assert_eq!(
        trailer,
        format!(
            "TRUNCATED: diff.patch exceeded {} bytes; omitted paths:\nb.txt\nc.txt\n",
            limits.max_diff_bytes
        )
    );
    // The other materials are complete.
    assert_eq!(
        read_json(&dir, "files.json")["files"]
            .as_array()
            .unwrap()
            .len(),
        3
    );
}

#[test]
fn typechange_before_an_oversized_patch_still_lists_the_omitted_path() {
    let fx = Fixture::new();
    fx.write("a", "regular file\n");
    fx.write("y.txt", "y\n");
    let base = fx.commit("base");
    // a: regular file -> symlink, which `git diff` prints as two patches.
    std::fs::remove_file(fx.work.join("a")).unwrap();
    std::os::unix::fs::symlink("y.txt", fx.work.join("a")).unwrap();
    fx.write("y.txt", &"a large change line\n".repeat(5_000));
    let head = fx.commit("typechange and big");
    fx.sync();

    let range = format!("{base}...{head}");
    let listing = String::from_utf8(fx.plain(&["diff", "--name-status", "-M", &range])).unwrap();
    assert_eq!(listing, "T\ta\nM\ty.txt\n");
    let full = String::from_utf8(fx.plain(&["diff", "-M", &range])).unwrap();
    assert_eq!(full.matches("diff --git a/a b/a\n").count(), 2, "{full}");
    let y_start = full.find("diff --git a/y.txt").unwrap();
    let limits = ReviewLimits {
        max_diff_bytes: y_start + 1_000,
        ..ReviewLimits::default()
    };
    let (dir, materials) = fx.materials(&base, &head, None, &limits);
    assert!(materials.truncated);
    let diff = String::from_utf8(read(&dir, "diff.patch")).unwrap();
    let (kept, trailer) = diff.split_at(diff.find("TRUNCATED: ").expect("trailer"));
    assert_eq!(kept, &full[..y_start], "both patches of a are kept");
    assert_eq!(
        trailer,
        format!(
            "TRUNCATED: diff.patch exceeded {} bytes; omitted paths:\ny.txt\n",
            limits.max_diff_bytes
        )
    );
}

/// A union-merged file and a hand-resolved conflict, merged in a work tree so
/// `u.txt merge=union` applies, standing in for a daemon-made merge.
fn union_merge(fx: &Fixture) -> (String, String) {
    fx.write(".gitattributes", "u.txt merge=union\n");
    fx.write("u.txt", "one\n");
    fx.write("c.txt", "x\n");
    let base = fx.commit("base");
    git(&fx.work, &["checkout", "-q", "-b", "side"]);
    fx.write("u.txt", "one\nside\n");
    fx.write("c.txt", "side\n");
    fx.commit("side");
    git(&fx.work, &["checkout", "-q", "main"]);
    fx.write("u.txt", "one\nmain\n");
    fx.write("c.txt", "main\n");
    fx.commit("main");
    let output = fixture_git(&fx.work)
        .args(["merge", "-q", "--no-edit", "side"])
        .output()
        .unwrap();
    assert!(!output.status.success(), "c.txt must conflict");
    assert_eq!(
        std::fs::read_to_string(fx.work.join("u.txt")).unwrap(),
        "one\nmain\nside\n",
        "u.txt merged cleanly through merge=union"
    );
    fx.write("c.txt", "resolved\n");
    git(&fx.work, &["add", "c.txt"]);
    git(&fx.work, &["commit", "-q", "--no-edit"]);
    let merge = git(&fx.work, &["rev-parse", "HEAD"]);
    fx.sync();
    (base, merge)
}

#[test]
fn remerge_patch_uses_the_merge_sanitized_attribute_tree() {
    let fx = Fixture::new();
    let (base, merge) = union_merge(&fx);
    let (dir, materials) = fx.materials(&base, &merge, Some(&merge), &ReviewLimits::default());
    assert_eq!(materials.merge_sha.as_deref(), Some(merge.as_str()));
    assert_eq!(materials.attr_bound_exceeded, None);

    let remerge = String::from_utf8(read(&dir, "remerge.patch")).unwrap();
    assert!(remerge.starts_with(&format!("commit {merge}")), "{remerge}");
    assert!(
        remerge.contains("remerge CONFLICT (content): Merge conflict in c.txt"),
        "{remerge}"
    );
    assert!(remerge.contains("+resolved"), "{remerge}");
    assert!(
        !remerge.contains("u.txt"),
        "no hunk for the union file: {remerge}"
    );

    // With the empty tree as the attribute source, u.txt shows a spurious
    // conflict.
    let empty = fixture_git(fx.repo.path())
        .env("GIT_ATTR_SOURCE", ObjectFormat::Sha1.empty_tree())
        .args(["show", "--remerge-diff", &merge])
        .output()
        .unwrap();
    let empty = String::from_utf8(empty.stdout).unwrap();
    assert!(
        empty.contains("remerge CONFLICT (content): Merge conflict in u.txt"),
        "{empty}"
    );
    fx.tripwire.assert_empty();
}

#[test]
fn hostile_attributes_on_the_merge_run_nothing() {
    let fx = Fixture::new();
    fx.write(".gitattributes", HOSTILE_ATTRIBUTES);
    fx.write("f.txt", "base\n");
    let base = fx.commit("base");
    git(&fx.work, &["checkout", "-q", "-b", "side"]);
    fx.write("g.txt", "side\n");
    fx.commit("side");
    git(&fx.work, &["checkout", "-q", "main"]);
    fx.write("f.txt", "main\n");
    fx.commit("main");
    git(&fx.work, &["merge", "-q", "--no-edit", "side"]);
    fx.sync();
    let (dir, materials) = fx.materials(&base, "main", Some("main"), &ReviewLimits::default());
    assert!(materials.merge_sha.is_some());
    assert!(dir.join("remerge.patch").is_file());
    fx.tripwire.assert_empty();
}

#[test]
fn bad_merge_and_missing_revisions_are_bad_input() {
    let fx = Fixture::new();
    fx.write("f", "1\n");
    let base = fx.commit("one");
    fx.write("f", "2\n");
    let head = fx.commit("two");
    fx.sync();
    let dir = fx.inputs("in");
    let limits = ReviewLimits::default();
    for (base, head, merge) in [
        (base.as_str(), head.as_str(), Some(head.as_str())),
        (base.as_str(), "refs/heads/none", None),
        ("", head.as_str(), None),
    ] {
        let error = fx
            .repo
            .review_materials(base, head, merge, &dir, &limits)
            .unwrap_err();
        assert!(matches!(error, QuorumError::BadInput(_)), "{error:?}");
    }
}

#[test]
fn merge_not_reachable_from_head_is_refused() {
    let fx = Fixture::new();
    let (base, merge) = union_merge(&fx);
    let dir = fx.inputs("in");
    let error = fx
        .repo
        .review_materials(&base, &base, Some(&merge), &dir, &ReviewLimits::default())
        .unwrap_err();
    assert!(matches!(error, QuorumError::BadInput(_)), "{error:?}");
}

#[test]
fn writes_never_follow_symlinks() {
    let fx = Fixture::new();
    fx.write("f", "1\n");
    let base = fx.commit("one");
    fx.write("f", "2\n");
    let head = fx.commit("two");
    fx.sync();
    let limits = ReviewLimits::default();

    // A planted symlink in the inputs directory is refused, not followed.
    let victim = fx.root.path().join("victim");
    std::fs::write(&victim, "untouched").unwrap();
    let dir = fx.inputs("planted");
    std::os::unix::fs::symlink(&victim, dir.join("diff.patch")).unwrap();
    assert!(fx
        .repo
        .review_materials(&base, &head, None, &dir, &limits)
        .is_err());
    assert_eq!(std::fs::read_to_string(&victim).unwrap(), "untouched");

    // The inputs directory itself may not be a symlink.
    let target = fx.inputs("target");
    let link = fx.root.path().join("link");
    std::os::unix::fs::symlink(&target, &link).unwrap();
    assert!(fx
        .repo
        .review_materials(&base, &head, None, &link, &limits)
        .is_err());
    assert_eq!(std::fs::read_dir(&target).unwrap().count(), 0);
}

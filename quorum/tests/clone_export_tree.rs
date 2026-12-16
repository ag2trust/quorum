//! `Workspace::export_tree` and its Rust no-follow tar extractor
//! (sandboxed-workspace technical spec, "Read-only roles get no `.git`",
//! "Extraction", "Bounds"; implementation plan §13, "No `.git`", "Hostile
//! export", "Extractor", "Export bounds").
//!
//! Every export test runs real git against a real private repository and a
//! real filesystem. The hostile commit comes from the shared fixture's
//! `plant_workspace`: a hand-made `gpgsig` commit whose tree carries
//! `export-subst` (`$Format:%G?$`), `export-ignore`, and `eol=crlf`
//! attributes and absolute symlinks to a sentinel secret, with the `gpg`
//! tripwire first on the daemon's `PATH`.
//!
//! The case-folding collision runs natively when the test volume folds case
//! (macOS default). Elsewhere it uses the documented `ExportSeam::fold_case`
//! seam, which makes the extractor resolve a name to the entry a
//! case-insensitive filesystem would find before the production
//! `openat(O_NOFOLLOW)`/`mkdirat` refusal runs.

#[path = "support/hostile_git.rs"]
mod hostile_git;

use hostile_git::*;
use quorum_core::error::{ExportFailure, QuorumError};
use quorum_core::git::{HardenedGit, ObjectFormat, WorkspaceMode};
use quorum_core::private_repo::workspace::export::{extract_into, ExportSeam, EXPORT_TIMEOUT};
use quorum_core::private_repo::workspace::{Workspace, STAGING_DIR_NAME};
use quorum_core::private_repo::PrivateRepo;
use std::collections::BTreeMap;
use std::ffi::OsString;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};
use tempfile::TempDir;

const MAX: u64 = 256 << 20;
const NAME: &str = "planner-7";

struct Scene {
    root: TempDir,
    state: PathBuf,
    env: Vec<(OsString, OsString)>,
    repo: PrivateRepo,
    worktree_base: PathBuf,
    tripwire: Tripwire,
    /// The planted hand-made `gpgsig` commit.
    head: String,
    /// The planted fixture's sentinel secret, the target of its symlinks.
    secret: PathBuf,
}

impl Scene {
    fn new() -> Self {
        let root = tempfile::tempdir().unwrap();
        let state = root.path().join("state");
        let worktree_base = root.path().join("worktrees");
        for dir in [&state, &worktree_base] {
            std::fs::create_dir_all(dir).unwrap();
        }
        let tripwire = Tripwire::new(root.path());
        let planted = plant_workspace(&root.path().join("planted"), &tripwire);
        let path = std::env::join_paths([
            planted.gpg_dir.clone(),
            real_git().parent().unwrap().to_path_buf(),
            PathBuf::from("/usr/bin"),
            PathBuf::from("/bin"),
        ])
        .unwrap();
        let env: Vec<(OsString, OsString)> =
            vec![("PATH".into(), path), ("HOME".into(), root.path().into())];
        let hardened =
            HardenedGit::startup_with_env(real_git(), &state, WorkspaceMode::Clone, env.clone())
                .unwrap();
        let repo_path = state.join("repository.git");
        let repo = PrivateRepo::create(&hardened, &repo_path, ObjectFormat::Sha1).unwrap();
        // Copy the planted objects without running git in the planted
        // repository, whose hooks and configuration are hostile.
        copy_tree(
            &planted.dir.join(".git/objects"),
            &repo_path.join("objects"),
        );
        git(
            &repo_path,
            &["update-ref", "refs/heads/main", &planted.head],
        );
        Scene {
            secret: root.path().join("sentinel-secret"),
            root,
            state,
            env,
            repo,
            worktree_base,
            tripwire,
            head: planted.head,
        }
    }

    fn repo_path(&self) -> &Path {
        self.repo.path()
    }

    fn export(&self, sha: &str, max: u64) -> Result<PathBuf, QuorumError> {
        Workspace::export_tree(&self.repo, &self.worktree_base, NAME, sha, max)
    }

    fn blob(&self, data: &[u8]) -> String {
        git_stdin(self.repo_path(), &["hash-object", "-w", "--stdin"], data)
    }

    /// `entries` are `ls-tree` lines (`<mode> <type> <oid>\t<name>`).
    fn tree(&self, entries: &[String]) -> String {
        let listing: String = entries.iter().map(|line| format!("{line}\n")).collect();
        git_stdin(self.repo_path(), &["mktree"], listing.as_bytes())
    }

    fn commit(&self, tree: &str) -> String {
        git(
            self.repo_path(),
            &["commit-tree", tree, "-m", "export fixture"],
        )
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

    fn target(&self) -> PathBuf {
        self.worktree_base.join(NAME)
    }
}

fn copy_tree(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let dest = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_tree(&entry.path(), &dest);
        } else if !dest.exists() {
            std::fs::copy(entry.path(), &dest).unwrap();
        }
    }
}

fn blob_bytes(repo: &Path, oid: &str) -> Vec<u8> {
    let output = fixture_git(repo)
        .args(["cat-file", "blob", oid])
        .output()
        .unwrap();
    assert!(output.status.success(), "{}", stderr(&output));
    output.stdout
}

fn export_failure(result: Result<PathBuf, QuorumError>) -> (ExportFailure, String) {
    match result {
        Err(QuorumError::Export { failure, detail }) => (failure, detail),
        other => panic!("expected an export failure, got {other:?}"),
    }
}

#[derive(Debug, PartialEq, Eq)]
enum Found {
    Directory,
    File { executable: bool, content: Vec<u8> },
    Symlink(Vec<u8>),
}

/// Every entry under `dir`, keyed by relative path, without following
/// symlinks.
fn walk(dir: &Path, prefix: &str, out: &mut BTreeMap<String, Found>) {
    for entry in std::fs::read_dir(dir).unwrap() {
        let entry = entry.unwrap();
        let name = entry.file_name().into_string().unwrap();
        let rel = if prefix.is_empty() {
            name
        } else {
            format!("{prefix}/{name}")
        };
        let kind = entry.file_type().unwrap();
        let path = entry.path();
        if kind.is_symlink() {
            let target = std::fs::read_link(&path).unwrap();
            out.insert(rel, Found::Symlink(target.as_os_str().as_bytes().to_vec()));
        } else if kind.is_dir() {
            walk(&path, &rel, out);
            out.insert(rel, Found::Directory);
        } else if kind.is_file() {
            let executable = std::fs::symlink_metadata(&path)
                .unwrap()
                .permissions()
                .mode()
                & 0o111
                != 0;
            out.insert(
                rel,
                Found::File {
                    executable,
                    content: std::fs::read(&path).unwrap(),
                },
            );
        } else {
            panic!("unexpected entry type at {}", path.display());
        }
    }
}

/// The exported directory equals `ls-tree -r -t` of `sha`: the same paths,
/// the same blob bytes and executable bits, symlinks as symlinks with the
/// committed target, and nothing else (no `.git`, refs, or objects).
fn assert_matches_tree(repo: &Path, sha: &str, out: &Path) {
    let listing = git(repo, &["ls-tree", "-r", "-t", "--full-tree", sha]);
    let mut expected = BTreeMap::new();
    for line in listing.lines() {
        let (meta, path) = line.split_once('\t').unwrap();
        let mut meta = meta.split(' ');
        let (mode, oid) = (meta.next().unwrap(), meta.nth(1).unwrap());
        let found = match mode {
            "040000" => Found::Directory,
            "100644" | "100755" => Found::File {
                executable: mode == "100755",
                content: blob_bytes(repo, oid),
            },
            "120000" => Found::Symlink(blob_bytes(repo, oid)),
            other => panic!("unexpected mode {other} in the fixture tree"),
        };
        expected.insert(path.to_string(), found);
    }
    let mut actual = BTreeMap::new();
    walk(out, "", &mut actual);
    assert_eq!(actual, expected);
    for (path, _) in actual {
        assert!(
            !path
                .split('/')
                .any(|part| part.eq_ignore_ascii_case(".git")),
            "exported tree holds {path}"
        );
    }
}

#[test]
fn exported_tree_is_the_commit_verbatim_with_no_git_and_runs_no_program() {
    let scene = Scene::new();
    let out = scene.export(&scene.head, MAX).unwrap();
    assert_eq!(out, scene.target());
    scene.tripwire.assert_empty();
    assert!(std::fs::symlink_metadata(out.join(".git")).is_err());
    assert_matches_tree(scene.repo_path(), &scene.head, &out);
    // `export-subst` stayed literal (no `gpg` ran for `%G?`),
    // `export-ignore` did not drop its file, and `eol=crlf` kept LF.
    assert_eq!(
        std::fs::read_to_string(out.join("subst.txt")).unwrap(),
        "commit $Format:%H$ sig $Format:%G?$\n"
    );
    assert_eq!(
        std::fs::read_to_string(out.join("ignored.txt")).unwrap(),
        "export-ignore file\n"
    );
    assert_eq!(
        std::fs::read(out.join("crlf.txt")).unwrap(),
        b"line one\nline two\n"
    );
    for link in ["CLAUDE.md", "AGENTS.md", ".mcp.json"] {
        let meta = std::fs::symlink_metadata(out.join(link)).unwrap();
        assert!(meta.file_type().is_symlink(), "{link} is not a symlink");
        assert_eq!(std::fs::read_link(out.join(link)).unwrap(), scene.secret);
    }
    assert_eq!(
        std::fs::read_to_string(&scene.secret).unwrap(),
        SENTINEL_SECRET
    );
    assert!(scene.staging_entries().is_empty());
}

#[test]
fn symlinks_with_absolute_and_parent_targets_are_created_and_never_followed() {
    let scene = Scene::new();
    let victim = scene.root.path().join("victim.txt");
    std::fs::write(&victim, "victim\n").unwrap();
    let victim_dir = scene.root.path().join("victim-dir");
    std::fs::create_dir_all(&victim_dir).unwrap();
    std::fs::write(victim_dir.join("kept"), "kept\n").unwrap();
    let abs_target = victim_dir.to_str().unwrap().to_string();
    // `<worktree_base>/<name>/up` -> `../../victim.txt` names the victim.
    let up = scene.blob(b"../../victim.txt");
    let deep_up = scene.blob(b"../../../victim.txt");
    let abs = scene.blob(abs_target.as_bytes());
    let note = scene.blob(b"note\n");
    let deep = scene.tree(&[format!("120000 blob {deep_up}\tup")]);
    let tree = scene.tree(&[
        format!("120000 blob {abs}\tabs"),
        format!("120000 blob {up}\tup"),
        format!("040000 tree {deep}\tdeep"),
        format!("100644 blob {note}\tnote"),
    ]);
    let commit = scene.commit(&tree);

    let out = scene.export(&commit, MAX).unwrap();
    assert_matches_tree(scene.repo_path(), &commit, &out);
    assert_eq!(
        std::fs::read_link(out.join("abs")).unwrap(),
        PathBuf::from(&abs_target)
    );
    assert_eq!(
        std::fs::read_link(out.join("up")).unwrap(),
        PathBuf::from("../../victim.txt")
    );
    assert_eq!(
        std::fs::read_link(out.join("deep/up")).unwrap(),
        PathBuf::from("../../../victim.txt")
    );
    // The links resolve to the victims, which are unchanged.
    assert_eq!(std::fs::read_to_string(out.join("up")).unwrap(), "victim\n");
    assert_eq!(std::fs::read_to_string(&victim).unwrap(), "victim\n");
    let kept: Vec<_> = std::fs::read_dir(&victim_dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .collect();
    assert_eq!(kept, vec![OsString::from("kept")]);
    assert_eq!(
        std::fs::read_to_string(victim_dir.join("kept")).unwrap(),
        "kept\n"
    );
    scene.tripwire.assert_empty();
}

/// Whether `dir`'s filesystem folds case.
fn folds_case(dir: &Path) -> bool {
    let probe = dir.join("case-probe-X");
    std::fs::write(&probe, "").unwrap();
    let folds = std::fs::symlink_metadata(dir.join("case-probe-x")).is_ok();
    std::fs::remove_file(&probe).unwrap();
    folds
}

#[test]
fn case_folding_collision_through_a_symlink_is_refused_and_the_sentinel_stays_empty() {
    let scene = Scene::new();
    let sentinel = scene.root.path().join("sentinel-dir");
    std::fs::create_dir_all(&sentinel).unwrap();
    let link = scene.blob(sentinel.to_str().unwrap().as_bytes());
    let pwn = scene.blob(b"pwned\n");
    let inner = scene.tree(&[format!("100644 blob {pwn}\tpwn")]);
    let tree = scene.tree(&[
        format!("120000 blob {link}\tA"),
        format!("040000 tree {inner}\ta"),
    ]);
    let commit = scene.commit(&tree);
    let native = folds_case(&scene.worktree_base);

    let seam = ExportSeam {
        fold_case: !native,
        ..ExportSeam::default()
    };
    let (failure, detail) = export_failure(Workspace::export_tree_with(
        &scene.repo,
        &scene.worktree_base,
        NAME,
        &commit,
        MAX,
        seam,
    ));
    assert_eq!(failure, ExportFailure::UnsafePath, "{detail}");
    assert!(!failure.retryable());
    assert!(detail.contains("\"a"), "{detail}");
    assert_eq!(std::fs::read_dir(&sentinel).unwrap().count(), 0);
    assert!(scene.staging_entries().is_empty());
    assert!(std::fs::symlink_metadata(scene.target()).is_err());

    if !native {
        // Control: on this case-sensitive volume the two names are distinct
        // entries, the export succeeds, and nothing reaches the sentinel.
        let out = scene.export(&commit, MAX).unwrap();
        assert_matches_tree(scene.repo_path(), &commit, &out);
        assert_eq!(std::fs::read_dir(&sentinel).unwrap().count(), 0);
    }
    scene.tripwire.assert_empty();
}

#[test]
fn oversized_archive_fails_export_too_large_and_leaves_no_staging_entry() {
    let scene = Scene::new();
    let (failure, detail) = export_failure(scene.export(&scene.head, 4096));
    assert_eq!(failure, ExportFailure::TooLarge, "{detail}");
    assert!(!failure.retryable());
    assert!(scene.staging_entries().is_empty());
    assert!(std::fs::symlink_metadata(scene.target()).is_err());

    // A pre-existing target is left alone.
    std::fs::create_dir_all(scene.target()).unwrap();
    std::fs::write(scene.target().join("marker"), "operator\n").unwrap();
    let (failure, _) = export_failure(scene.export(&scene.head, 4096));
    assert_eq!(failure, ExportFailure::TooLarge);
    assert_eq!(
        std::fs::read_to_string(scene.target().join("marker")).unwrap(),
        "operator\n"
    );
    assert_eq!(std::fs::read_dir(scene.target()).unwrap().count(), 1);
    assert!(scene.staging_entries().is_empty());
    scene.tripwire.assert_empty();
}

#[test]
fn export_timeout_is_retryable_and_leaves_no_staging_entry() {
    assert_eq!(EXPORT_TIMEOUT, Duration::from_secs(30));
    assert_eq!(ExportSeam::default().timeout, EXPORT_TIMEOUT);
    let scene = Scene::new();
    // A git whose `archive` never finishes; every other command is real.
    let slow_git = scene.root.path().join("slow-git");
    write_executable(
        &slow_git,
        &format!(
            "#!/bin/sh\n\
             for arg in \"$@\"; do\n\
             \t[ \"$arg\" = archive ] && exec /bin/sleep 60\n\
             done\n\
             exec '{}' \"$@\"\n",
            real_git().display()
        ),
    );
    let hardened = HardenedGit::startup_with_env(
        &slow_git,
        &scene.state,
        WorkspaceMode::Clone,
        scene.env.clone(),
    )
    .unwrap();
    let repo = PrivateRepo::open(&hardened, scene.repo_path(), ObjectFormat::Sha1);
    std::fs::create_dir_all(scene.target()).unwrap();
    std::fs::write(scene.target().join("marker"), "operator\n").unwrap();

    let started = Instant::now();
    let (failure, detail) = export_failure(Workspace::export_tree_with(
        &repo,
        &scene.worktree_base,
        NAME,
        &scene.head,
        MAX,
        ExportSeam {
            timeout: Duration::from_secs(1),
            ..ExportSeam::default()
        },
    ));
    assert_eq!(failure, ExportFailure::Timeout, "{detail}");
    assert!(failure.retryable());
    assert!(
        started.elapsed() < Duration::from_secs(20),
        "the timeout did not stop the export: {:?}",
        started.elapsed()
    );
    assert!(scene.staging_entries().is_empty());
    assert_eq!(
        std::fs::read_to_string(scene.target().join("marker")).unwrap(),
        "operator\n"
    );
    assert_eq!(std::fs::read_dir(scene.target()).unwrap().count(), 1);
    scene.tripwire.assert_empty();
}

#[test]
fn a_pre_existing_target_is_never_replaced() {
    let scene = Scene::new();
    std::fs::create_dir_all(scene.target()).unwrap();
    std::fs::write(scene.target().join("marker"), "operator\n").unwrap();
    match scene.export(&scene.head, MAX) {
        Err(QuorumError::Io(message)) => {
            assert!(message.contains("refusing to replace"), "{message}")
        }
        other => panic!("expected a refused rename, got {other:?}"),
    }
    assert_eq!(std::fs::read_dir(scene.target()).unwrap().count(), 1);
    assert!(scene.staging_entries().is_empty());

    // An empty directory is not replaced either.
    std::fs::remove_file(scene.target().join("marker")).unwrap();
    assert!(matches!(
        scene.export(&scene.head, MAX),
        Err(QuorumError::Io(_))
    ));
    assert_eq!(std::fs::read_dir(scene.target()).unwrap().count(), 0);
    assert!(scene.staging_entries().is_empty());
}

#[test]
fn a_non_commit_or_bad_input_is_refused_without_staging() {
    let scene = Scene::new();
    let tree = git(
        scene.repo_path(),
        &["rev-parse", &format!("{}^{{tree}}", scene.head)],
    );
    assert!(matches!(scene.export(&tree, MAX), Err(QuorumError::Io(_))));
    assert!(scene.staging_entries().is_empty());
    for name in ["", ".staging", "a/b"] {
        let result =
            Workspace::export_tree(&scene.repo, &scene.worktree_base, name, &scene.head, MAX);
        assert_eq!(result.unwrap_err().exit_code(), 2, "{name:?}");
    }
    assert_eq!(scene.export("not-a-sha", MAX).unwrap_err().exit_code(), 2);
    assert_eq!(scene.export(&scene.head, 0).unwrap_err().exit_code(), 2);
    assert!(scene.staging_entries().is_empty());
}

// ---- hand-built tar streams -------------------------------------------------

fn header(path: &str, typeflag: u8, size: usize, link: &str) -> [u8; 512] {
    let mut h = [0u8; 512];
    h[..path.len()].copy_from_slice(path.as_bytes());
    h[100..108].copy_from_slice(b"0000644\0");
    h[108..116].copy_from_slice(b"0000000\0");
    h[116..124].copy_from_slice(b"0000000\0");
    h[124..136].copy_from_slice(format!("{size:011o}\0").as_bytes());
    h[136..148].copy_from_slice(b"00000000000\0");
    h[156] = typeflag;
    h[157..157 + link.len()].copy_from_slice(link.as_bytes());
    h[257..263].copy_from_slice(b"ustar\0");
    h[263..265].copy_from_slice(b"00");
    h[148..156].copy_from_slice(b"        ");
    let sum: u32 = h.iter().map(|&b| u32::from(b)).sum();
    h[148..156].copy_from_slice(format!("{sum:06o}\0 ").as_bytes());
    h
}

fn entry(path: &str, typeflag: u8, data: &[u8], link: &str) -> Vec<u8> {
    let mut out = header(path, typeflag, data.len(), link).to_vec();
    out.extend_from_slice(data);
    out.resize(out.len().div_ceil(512) * 512, 0);
    out
}

fn file(path: &str, data: &[u8]) -> Vec<u8> {
    entry(path, b'0', data, "")
}

/// A pax extended header naming `path` for the next entry.
fn pax_path(path: &str) -> Vec<u8> {
    let body = format!(" path={path}\n");
    let mut len = body.len() + 1;
    while format!("{len}{body}").len() != len {
        len += 1;
    }
    entry("pax", b'x', format!("{len}{body}").as_bytes(), "")
}

fn stream(entries: &[Vec<u8>]) -> Vec<u8> {
    let mut out: Vec<u8> = entries.concat();
    out.extend_from_slice(&[0u8; 1024]);
    out
}

fn names(dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    names.sort();
    names
}

#[test]
fn hand_built_streams_are_refused_entry_by_entry() {
    let root = tempfile::tempdir().unwrap();
    let sentinel = root.path().join("sentinel");
    std::fs::create_dir_all(&sentinel).unwrap();
    let sentinel_str = sentinel.to_str().unwrap();
    let ok = || file("ok.txt", b"ok\n");
    let cases: Vec<(&str, Vec<Vec<u8>>, &str, &str)> = vec![
        (
            "absolute",
            vec![ok(), file("/abs.txt", b"x")],
            "/abs.txt",
            "absolute path",
        ),
        (
            "dotdot",
            vec![ok(), file("a/../escape.txt", b"x")],
            "a/../escape.txt",
            "`..`",
        ),
        (
            "bare dotdot",
            vec![ok(), file("../escape.txt", b"x")],
            "../escape.txt",
            "`..`",
        ),
        (
            "git dir",
            vec![ok(), entry(".git/", b'5', b"", "")],
            ".git/",
            "`.git`",
        ),
        (
            "git file",
            vec![ok(), file("sub/.git", b"gitdir: /x")],
            "sub/.git",
            "`.git`",
        ),
        (
            "git case",
            vec![ok(), file(".GIT/config", b"x")],
            ".GIT/config",
            "`.git`",
        ),
        (
            "pax path",
            vec![ok(), pax_path("../pax-escape"), file("innocent", b"x")],
            "../pax-escape",
            "`..`",
        ),
        (
            "hardlink",
            vec![ok(), entry("hl", b'1', b"", "ok.txt")],
            "hl",
            "hardlink",
        ),
        (
            "char device",
            vec![ok(), entry("cdev", b'3', b"", "")],
            "cdev",
            "device",
        ),
        (
            "block device",
            vec![ok(), entry("bdev", b'4', b"", "")],
            "bdev",
            "device",
        ),
        (
            "fifo",
            vec![ok(), entry("fifo", b'6', b"", "")],
            "fifo",
            "FIFO",
        ),
        (
            "gnu long name",
            vec![ok(), entry("././@LongLink", b'L', b"x", "")],
            "././@LongLink",
            "unsupported",
        ),
        (
            "through a symlink",
            vec![
                ok(),
                entry("link", b'2', b"", sentinel_str),
                file("link/pwn", b"pwned\n"),
            ],
            "link/pwn",
            "parent is a symlink",
        ),
        (
            "onto a symlink",
            vec![
                ok(),
                entry("link", b'2', b"", sentinel_str),
                file("link", b"pwned\n"),
            ],
            "link",
            "existing entry",
        ),
        (
            "duplicate",
            vec![ok(), file("ok.txt", b"again\n")],
            "ok.txt",
            "existing entry",
        ),
    ];
    for (label, entries, path, why) in cases {
        let out = root.path().join(label.replace(' ', "-"));
        std::fs::create_dir(&out).unwrap();
        let result = extract_into(&out, &stream(&entries)[..], MAX, false);
        let detail = match result {
            Err(QuorumError::Export {
                failure: ExportFailure::UnsafePath,
                detail,
            }) => detail,
            other => panic!("{label}: expected export-unsafe-path, got {other:?}"),
        };
        assert!(detail.contains(&format!("{path:?}")), "{label}: {detail}");
        assert!(detail.contains(why), "{label}: {detail}");
        // Everything before the refused entry was extracted; nothing after.
        let mut expected = vec!["ok.txt".to_string()];
        if label.contains("symlink") {
            expected.push("link".into());
        }
        expected.sort();
        assert_eq!(names(&out), expected, "{label}");
        assert_eq!(
            std::fs::read_to_string(out.join("ok.txt")).unwrap(),
            "ok\n",
            "{label}"
        );
        assert_eq!(std::fs::read_dir(&sentinel).unwrap().count(), 0, "{label}");
    }
}

#[test]
fn hand_built_stream_extracts_and_bounds_its_bytes() {
    let root = tempfile::tempdir().unwrap();
    let long = format!("{}/{}", "d".repeat(90), "f".repeat(90));
    let bytes = stream(&[
        entry("d/", b'5', b"", ""),
        file("d/x.txt", b"x\n"),
        entry("d/l", b'2', b"", "../../outside"),
        entry(&format!("{}/", "d".repeat(90)), b'5', b"", ""),
        pax_path(&long),
        file("placeholder", b"long\n"),
    ]);
    let out = root.path().join("ok");
    std::fs::create_dir(&out).unwrap();
    extract_into(&out, &bytes[..], MAX, false).unwrap();
    assert_eq!(std::fs::read_to_string(out.join("d/x.txt")).unwrap(), "x\n");
    assert_eq!(
        std::fs::read_link(out.join("d/l")).unwrap(),
        PathBuf::from("../../outside")
    );
    assert_eq!(std::fs::read_to_string(out.join(&long)).unwrap(), "long\n");
    assert!(!out.join("placeholder").exists());

    // The bound covers the whole stream, padding included.
    let small = root.path().join("small");
    std::fs::create_dir(&small).unwrap();
    let bound = bytes.len() as u64 - 1;
    match extract_into(&small, &bytes[..], bound, false) {
        Err(QuorumError::Export {
            failure: ExportFailure::TooLarge,
            ..
        }) => {}
        other => panic!("expected export-too-large, got {other:?}"),
    }
    let exact = root.path().join("exact");
    std::fs::create_dir(&exact).unwrap();
    extract_into(&exact, &bytes[..], bytes.len() as u64, false).unwrap();

    // A truncated stream is an infrastructure error, not a refusal.
    let cut = root.path().join("cut");
    std::fs::create_dir(&cut).unwrap();
    assert!(matches!(
        extract_into(&cut, &bytes[..bytes.len() - 1024], MAX, false),
        Err(QuorumError::Io(_))
    ));
}

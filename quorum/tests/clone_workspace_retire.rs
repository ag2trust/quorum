//! `Workspace::retire` and the reconciliation enumeration `Workspace::list`
//! (sandboxed-workspace technical spec, "Workspace lifecycle" §9 "Cleanup"
//! and "Recovery, preservation, and startup reconciliation"; implementation
//! plan §9 "Retirement").
//!
//! Every test runs on a real filesystem. The retired workspace is the shared
//! fixture's hostile repository (`plant_workspace`): planted hooks,
//! `core.fsmonitor`, filter drivers, and symlinks to a sentinel secret, so any
//! git command run in it fires a tripwire. The run then adds a FIFO and a
//! symlink to a sentinel directory, and removes write permission from every
//! file and directory of its workspace, the workspace root included.

#[path = "support/hostile_git.rs"]
mod hostile_git;

use hostile_git::*;
use quorum_core::private_repo::workspace::{
    EntryKind, Workspace, RETIRED_DIR_NAME, STAGING_DIR_NAME,
};
use std::collections::BTreeMap;
use std::ffi::OsString;
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::mpsc;
use std::time::Duration;
use tempfile::TempDir;

const NAME: &str = "task-7";
const RETIRED_AT: u64 = 1_765_000_000;
/// Retirement is one rename; anything near this bound means it blocked.
const RETIRE_BOUND: Duration = Duration::from_secs(30);

struct Scene {
    root: TempDir,
    worktree_base: PathBuf,
    tripwire: Tripwire,
    /// The fixture's sentinel secret the workspace's symlinks point at.
    sentinel: PathBuf,
    /// A sentinel directory with one file, also linked from the workspace.
    sentinel_dir: PathBuf,
}

impl Scene {
    fn new() -> Self {
        let root = tempfile::tempdir().unwrap();
        let worktree_base = root.path().join("worktrees");
        std::fs::create_dir(&worktree_base).unwrap();
        let tripwire = Tripwire::new(root.path());
        let sentinel_dir = root.path().join("sentinel-dir");
        std::fs::create_dir(&sentinel_dir).unwrap();
        std::fs::write(sentinel_dir.join("secret"), SENTINEL_SECRET).unwrap();
        std::fs::set_permissions(&sentinel_dir, std::fs::Permissions::from_mode(0o750)).unwrap();
        // `plant_workspace` rewrites the same secret here and links to it.
        let sentinel = root.path().join("runs/sentinel-secret");
        std::fs::create_dir(root.path().join("runs")).unwrap();
        std::fs::write(&sentinel, SENTINEL_SECRET).unwrap();
        std::fs::set_permissions(&sentinel, std::fs::Permissions::from_mode(0o600)).unwrap();
        Scene {
            sentinel,
            root,
            worktree_base,
            tripwire,
            sentinel_dir,
        }
    }

    /// The hostile workspace at `<worktree_base>/<name>`, as a run left it:
    /// every file 0444 and every directory, the root included, 0555. The fixture
    /// plants it outside `worktree_base` (it writes helper files beside it)
    /// and it is then moved in.
    fn hostile_workspace(&self, name: &str) -> PathBuf {
        let planted = plant_workspace(&self.root.path().join("runs").join(name), &self.tripwire);
        assert_eq!(
            std::fs::read_to_string(&self.sentinel).unwrap(),
            SENTINEL_SECRET
        );
        let ws = self.worktree_base.join(name);
        std::fs::rename(&planted.dir, &ws).unwrap();
        std::os::unix::fs::symlink(&self.sentinel_dir, ws.join("sentinel-dir-link")).unwrap();
        std::fs::create_dir(ws.join("nested")).unwrap();
        std::os::unix::fs::symlink(&self.sentinel, ws.join("nested/secret-link")).unwrap();
        for fifo in [
            ws.join("pipe"),
            ws.join("nested/pipe"),
            ws.join(".git/pipe"),
        ] {
            mkfifo(&fifo);
        }
        make_read_only(&ws);
        ws
    }

    fn retired_entries(&self) -> Vec<String> {
        match std::fs::read_dir(self.worktree_base.join(RETIRED_DIR_NAME)) {
            Ok(entries) => {
                let mut names: Vec<String> = entries
                    .map(|entry| entry.unwrap().file_name().into_string().unwrap())
                    .collect();
                names.sort();
                names
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Vec::new(),
            Err(error) => panic!("read .retired: {error}"),
        }
    }

    fn listed(&self) -> Vec<(String, EntryKind)> {
        Workspace::list(&self.worktree_base)
            .unwrap()
            .into_iter()
            .map(|entry| {
                assert_eq!(entry.path, self.worktree_base.join(&entry.name));
                (entry.name.into_string().unwrap(), entry.kind)
            })
            .collect()
    }

    /// The sentinels' content, modes, and the sentinel directory's listing.
    fn sentinel_state(&self) -> (String, u32, u32, Vec<OsString>) {
        let mut listing: Vec<OsString> = std::fs::read_dir(&self.sentinel_dir)
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();
        listing.sort();
        (
            std::fs::read_to_string(&self.sentinel).unwrap(),
            mode(&self.sentinel),
            mode(&self.sentinel_dir),
            listing,
        )
    }
}

impl Drop for Scene {
    /// Restore write permission so `TempDir` can delete the tree.
    fn drop(&mut self) {
        make_writable(self.root.path());
    }
}

fn mode(path: &Path) -> u32 {
    std::fs::symlink_metadata(path)
        .unwrap()
        .permissions()
        .mode()
        & 0o7777
}

fn mkfifo(path: &Path) {
    let status = std::process::Command::new("mkfifo")
        .arg(path)
        .status()
        .unwrap();
    assert!(status.success(), "mkfifo {}", path.display());
}

/// Run-side `chmod -R a-w` that never follows a symlink: children first, so
/// the walk can still read each directory.
fn make_read_only(dir: &Path) {
    for entry in std::fs::read_dir(dir).unwrap() {
        let entry = entry.unwrap();
        let kind = entry.file_type().unwrap();
        if kind.is_dir() {
            make_read_only(&entry.path());
            std::fs::set_permissions(entry.path(), std::fs::Permissions::from_mode(0o555)).unwrap();
        } else if kind.is_file() {
            std::fs::set_permissions(entry.path(), std::fs::Permissions::from_mode(0o444)).unwrap();
        }
    }
    std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o555)).unwrap();
}

/// Test cleanup: owner write on every real directory, never through a link.
fn make_writable(dir: &Path) {
    let Ok(meta) = std::fs::symlink_metadata(dir) else {
        return;
    };
    if !meta.file_type().is_dir() {
        return;
    }
    let _ = std::fs::set_permissions(
        dir,
        std::fs::Permissions::from_mode(meta.permissions().mode() | 0o700),
    );
    if let Ok(entries) = std::fs::read_dir(dir) {
        for entry in entries.flatten() {
            if entry.file_type().is_ok_and(|kind| kind.is_dir()) {
                make_writable(&entry.path());
            }
        }
    }
}

/// Relative path → (file type bits and mode, inode) for every entry under
/// `dir`, read with `lstat` and never through a symlink or FIFO.
fn tree_state(dir: &Path) -> BTreeMap<PathBuf, (u32, u64)> {
    fn walk(base: &Path, dir: &Path, out: &mut BTreeMap<PathBuf, (u32, u64)>) {
        for entry in std::fs::read_dir(dir).unwrap() {
            let entry = entry.unwrap();
            let meta = std::fs::symlink_metadata(entry.path()).unwrap();
            out.insert(
                entry.path().strip_prefix(base).unwrap().to_path_buf(),
                (meta.mode(), meta.ino()),
            );
            if meta.file_type().is_dir() {
                walk(base, &entry.path(), out);
            }
        }
    }
    let mut out = BTreeMap::new();
    let meta = std::fs::symlink_metadata(dir).unwrap();
    out.insert(PathBuf::new(), (meta.mode(), meta.ino()));
    walk(dir, dir, &mut out);
    out
}

/// `Workspace::retire` on another thread, failing the test if it does not
/// return within [`RETIRE_BOUND`].
fn retire_bounded(
    worktree_base: &Path,
    name: &str,
    retired_at: u64,
) -> quorum_core::error::Result<PathBuf> {
    let (send, recv) = mpsc::channel();
    let base = worktree_base.to_path_buf();
    let name = name.to_string();
    std::thread::spawn(move || {
        let _ = send.send(Workspace::retire(&base, &name, retired_at));
    });
    recv.recv_timeout(RETIRE_BOUND)
        .expect("Workspace::retire blocked")
}

#[test]
fn a_run_chmodded_hostile_workspace_is_retired_promptly_without_touching_anything() {
    let scene = Scene::new();
    let ws = scene.hostile_workspace(NAME);
    let before = tree_state(&ws);
    let sentinels = scene.sentinel_state();
    assert_eq!(mode(&ws), 0o555);
    assert_eq!(mode(&ws.join(".git")), 0o555);
    assert_eq!(mode(&ws.join("nested")), 0o555);
    assert_eq!(mode(&ws.join("preflight.sh")), 0o444);
    scene.tripwire.assert_empty();

    let retired = retire_bounded(&scene.worktree_base, NAME, RETIRED_AT).unwrap();

    let expected = scene
        .worktree_base
        .join(RETIRED_DIR_NAME)
        .join(format!("{NAME}-{RETIRED_AT}"));
    assert_eq!(retired, expected);
    assert!(
        std::fs::symlink_metadata(&ws).is_err(),
        "workspace still live"
    );
    assert_eq!(
        scene.retired_entries(),
        vec![format!("{NAME}-{RETIRED_AT}")]
    );
    assert_eq!(mode(&scene.worktree_base.join(RETIRED_DIR_NAME)), 0o700);
    // The same inodes with the same modes: moved, not copied, and nothing
    // inside the tree was chmodded, opened, or followed. The root alone gained
    // its owner write bit, which the move to another parent requires.
    let mut expected_tree = before.clone();
    expected_tree.get_mut(Path::new("")).unwrap().0 |= 0o200;
    assert_eq!(tree_state(&retired), expected_tree);
    assert_eq!(mode(&retired), 0o755);
    assert_eq!(
        std::fs::read_link(retired.join("CLAUDE.md")).unwrap(),
        scene.sentinel
    );
    assert_eq!(
        std::fs::read_link(retired.join("sentinel-dir-link")).unwrap(),
        scene.sentinel_dir
    );
    assert_eq!(scene.sentinel_state(), sentinels);
    // No git ran in the hostile tree: its hooks, fsmonitor, and drivers are
    // tripwires.
    scene.tripwire.assert_empty();
    // The retired tree is no longer reconciled as a workspace.
    assert_eq!(scene.listed(), Vec::new());
}

#[test]
fn a_read_only_root_that_cannot_be_retired_keeps_its_mode_in_place() {
    let scene = Scene::new();
    let ws = scene.hostile_workspace(NAME);
    let colliding = scene
        .worktree_base
        .join(RETIRED_DIR_NAME)
        .join(format!("{NAME}-{RETIRED_AT}"));
    std::fs::create_dir_all(&colliding).unwrap();
    let colliding_inode = std::fs::metadata(&colliding).unwrap().ino();
    let before = tree_state(&ws);
    let sentinels = scene.sentinel_state();
    assert_eq!(mode(&ws), 0o555);

    let error = retire_bounded(&scene.worktree_base, NAME, RETIRED_AT).unwrap_err();
    assert_eq!(error.exit_code(), 3, "{error}");
    assert!(
        error
            .to_string()
            .contains("already exists; refusing to replace it"),
        "{error}"
    );

    // The root's owner write bit, set for the move, is put back.
    assert_eq!(mode(&ws), 0o555);
    assert_eq!(tree_state(&ws), before);
    assert_eq!(
        std::fs::metadata(&colliding).unwrap().ino(),
        colliding_inode
    );
    assert_eq!(
        scene.retired_entries(),
        vec![format!("{NAME}-{RETIRED_AT}")]
    );
    assert_eq!(scene.sentinel_state(), sentinels);
    scene.tripwire.assert_empty();
    assert_eq!(
        scene.listed(),
        vec![(NAME.to_string(), EntryKind::Directory)]
    );

    // A free name succeeds.
    let retired = retire_bounded(&scene.worktree_base, NAME, RETIRED_AT + 1).unwrap();
    assert_eq!(mode(&retired), 0o755);
    scene.tripwire.assert_empty();
}

#[test]
fn a_colliding_retired_name_fails_loudly_and_replaces_nothing() {
    let scene = Scene::new();
    let ws = scene.worktree_base.join(NAME);
    std::fs::create_dir(&ws).unwrap();
    std::fs::write(ws.join("work.txt"), "uncommitted\n").unwrap();
    let ws_inode = std::fs::metadata(&ws).unwrap().ino();
    let ws_mode = mode(&ws);

    // An empty directory (which plain rename(2) would replace) and a
    // non-empty one, at the retired name.
    let retired = scene.worktree_base.join(RETIRED_DIR_NAME);
    std::fs::create_dir(&retired).unwrap();
    for (at, marker) in [(RETIRED_AT, false), (RETIRED_AT + 1, true)] {
        let existing = retired.join(format!("{NAME}-{at}"));
        std::fs::create_dir(&existing).unwrap();
        if marker {
            std::fs::write(existing.join("earlier.txt"), "earlier\n").unwrap();
        }
        let inode = std::fs::metadata(&existing).unwrap().ino();

        let error = retire_bounded(&scene.worktree_base, NAME, at).unwrap_err();
        assert_eq!(error.exit_code(), 3, "{error}");
        assert!(
            error
                .to_string()
                .contains("already exists; refusing to replace it"),
            "{error}"
        );
        assert_eq!(std::fs::metadata(&existing).unwrap().ino(), inode);
        let names: Vec<OsString> = std::fs::read_dir(&existing)
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();
        if marker {
            assert_eq!(names, vec![OsString::from("earlier.txt")]);
        } else {
            assert!(names.is_empty());
        }
        assert_eq!(std::fs::metadata(&ws).unwrap().ino(), ws_inode);
        assert_eq!(
            std::fs::read_to_string(ws.join("work.txt")).unwrap(),
            "uncommitted\n"
        );
    }

    // A free name succeeds.
    let moved = retire_bounded(&scene.worktree_base, NAME, RETIRED_AT + 2).unwrap();
    assert_eq!(std::fs::metadata(&moved).unwrap().ino(), ws_inode);
    // A root that already had its owner write bit keeps its exact mode.
    assert_eq!(mode(&moved), ws_mode);
    assert!(std::fs::symlink_metadata(&ws).is_err());
}

#[test]
fn retirement_never_follows_a_symlinked_retired_directory_or_workspace() {
    let scene = Scene::new();
    // `.retired` is a symlink to the sentinel directory: refused, not
    // followed, and nothing moves.
    std::os::unix::fs::symlink(
        &scene.sentinel_dir,
        scene.worktree_base.join(RETIRED_DIR_NAME),
    )
    .unwrap();
    std::fs::create_dir(scene.worktree_base.join(NAME)).unwrap();
    let sentinels = scene.sentinel_state();
    let error = retire_bounded(&scene.worktree_base, NAME, RETIRED_AT).unwrap_err();
    assert_eq!(error.exit_code(), 3, "{error}");
    assert!(error.to_string().contains("must be a directory"), "{error}");
    assert!(scene.worktree_base.join(NAME).is_dir());
    assert_eq!(scene.sentinel_state(), sentinels);

    // A top-level symlink entry is moved as a link; its target is untouched.
    std::fs::remove_file(scene.worktree_base.join(RETIRED_DIR_NAME)).unwrap();
    let link = scene.worktree_base.join("linked");
    std::os::unix::fs::symlink(&scene.sentinel_dir, &link).unwrap();
    let moved = retire_bounded(&scene.worktree_base, "linked", RETIRED_AT).unwrap();
    assert_eq!(std::fs::read_link(&moved).unwrap(), scene.sentinel_dir);
    assert!(std::fs::symlink_metadata(&link).is_err());
    assert_eq!(scene.sentinel_state(), sentinels);
}

#[test]
fn invalid_retire_input_is_refused_before_anything_moves() {
    let scene = Scene::new();
    std::fs::create_dir(scene.worktree_base.join(STAGING_DIR_NAME)).unwrap();
    for name in [
        "",
        ".",
        "..",
        RETIRED_DIR_NAME,
        STAGING_DIR_NAME,
        "a/b",
        "nul\0",
    ] {
        let error = Workspace::retire(&scene.worktree_base, name, RETIRED_AT).unwrap_err();
        assert_eq!(error.exit_code(), 2, "{name:?}: {error}");
    }
    std::fs::create_dir(scene.worktree_base.join(NAME)).unwrap();
    let error = Workspace::retire(Path::new("worktrees"), NAME, RETIRED_AT).unwrap_err();
    assert_eq!(error.exit_code(), 2, "{error}");
    // A missing workspace is a loud failure, not a silent success.
    let error = Workspace::retire(&scene.worktree_base, "missing", RETIRED_AT).unwrap_err();
    assert_eq!(error.exit_code(), 3, "{error}");
    assert!(scene.worktree_base.join(NAME).is_dir());
    assert!(scene.worktree_base.join(STAGING_DIR_NAME).is_dir());
}

#[test]
fn enumeration_skips_retired_and_staging_beside_real_workspaces() {
    let scene = Scene::new();
    let base = &scene.worktree_base;
    for name in ["task-1", "task-2", ".hidden"] {
        std::fs::create_dir(base.join(name)).unwrap();
    }
    std::os::unix::fs::symlink(&scene.sentinel_dir, base.join("linked")).unwrap();
    std::fs::write(base.join("stray"), "not a workspace\n").unwrap();
    mkfifo(&base.join("fifo"));
    // Retired and staging trees that look exactly like workspaces.
    for dir in [
        base.join(RETIRED_DIR_NAME).join("task-0-1700000000"),
        base.join(STAGING_DIR_NAME).join("task-9/.git"),
    ] {
        std::fs::create_dir_all(&dir).unwrap();
    }
    let expected = vec![
        (".hidden".to_string(), EntryKind::Directory),
        ("fifo".to_string(), EntryKind::Other),
        ("linked".to_string(), EntryKind::Symlink),
        ("stray".to_string(), EntryKind::Other),
        ("task-1".to_string(), EntryKind::Directory),
        ("task-2".to_string(), EntryKind::Directory),
    ];
    let listed = list_bounded(base);
    assert_eq!(listed, expected);

    // Retiring a workspace removes it from the enumeration; its retired entry
    // and every staging entry stay out of it.
    retire_bounded(base, "task-1", RETIRED_AT).unwrap();
    let mut after = expected.clone();
    after.retain(|(name, _)| name != "task-1");
    assert_eq!(scene.listed(), after);
    assert_eq!(
        scene.retired_entries(),
        vec![
            "task-0-1700000000".to_string(),
            format!("task-1-{RETIRED_AT}")
        ]
    );

    // Reserved names are skipped whatever their type.
    std::fs::remove_dir_all(base.join(STAGING_DIR_NAME)).unwrap();
    std::os::unix::fs::symlink(&scene.sentinel_dir, base.join(STAGING_DIR_NAME)).unwrap();
    assert_eq!(scene.listed(), after);

    // A missing worktree_base has no workspaces.
    assert_eq!(
        Workspace::list(&scene.root.path().join("absent")).unwrap(),
        Vec::new()
    );
}

/// `Workspace::list` must not open entries either: a FIFO in `worktree_base`
/// would block an open.
fn list_bounded(base: &Path) -> Vec<(String, EntryKind)> {
    let (send, recv) = mpsc::channel();
    let base = base.to_path_buf();
    std::thread::spawn(move || {
        let _ = send.send(Workspace::list(&base));
    });
    recv.recv_timeout(RETIRE_BOUND)
        .expect("Workspace::list blocked")
        .unwrap()
        .into_iter()
        .map(|entry| (entry.name.into_string().unwrap(), entry.kind))
        .collect()
}

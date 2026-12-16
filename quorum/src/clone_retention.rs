//! Clone-mode retention sweep of `<worktree_base>/.retired/` (sandboxed-workspace
//! technical spec, "Workspace lifecycle" §9 "Cleanup"; implementation plan §9).
//!
//! [`quorum_core::private_repo::workspace::Workspace::retire`] renames a
//! superseded workspace to `.retired/<name>-<unix time>`. The sweep deletes each
//! such entry once it is at least `superseded_workspace_retention_secs` old,
//! with [`crate::untrusted_fs::remove_tree`]: no symlink is followed, the
//! run-made read-only directories are reopened writable through no-follow
//! descriptors (never a symlink target), and a FIFO is unlinked, never opened.
//!
//! The sweep runs no git and touches nothing outside `.retired/`: live
//! workspaces and the staging directory are never listed. It is synchronous;
//! the caller runs it before any async runtime exists. Every failure (an entry
//! whose name carries no retirement time, or a removal error) is collected and
//! returned as one exit-3 error after the remaining entries have been swept.

use quorum_core::error::{QuorumError, Result};
use quorum_core::private_repo::workspace::RETIRED_DIR_NAME;
use std::path::{Path, PathBuf};

/// Default `superseded_workspace_retention_secs` (technical spec,
/// "Configuration surface"): seven days.
pub(crate) const DEFAULT_RETENTION_SECS: u64 = 604_800;

/// Outcome of a sweep that had no failure.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct SweepReport {
    /// Retired entries deleted, sorted.
    pub removed: Vec<PathBuf>,
    /// Retired entries still within retention.
    pub kept: usize,
}

/// Delete every `<worktree_base>/.retired/<name>-<retired_at>` entry with
/// `now - retired_at >= retention_secs`. A missing `.retired` is an empty sweep.
/// A `.retired` that is not a real directory, an entry name without a trailing
/// `-<unix seconds>`, or any removal failure is an error naming every failure.
pub(crate) fn sweep_retired(
    worktree_base: &Path,
    now: u64,
    retention_secs: u64,
) -> Result<SweepReport> {
    let retired = worktree_base.join(RETIRED_DIR_NAME);
    match std::fs::symlink_metadata(&retired) {
        Ok(meta) if meta.file_type().is_dir() => {}
        Ok(_) => {
            return Err(QuorumError::Io(format!(
                "retention sweep: {} is not a real directory",
                retired.display()
            )))
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Ok(SweepReport::default())
        }
        Err(error) => {
            return Err(QuorumError::Io(format!(
                "retention sweep: inspect {}: {error}",
                retired.display()
            )))
        }
    }
    let entries = std::fs::read_dir(&retired).map_err(|error| {
        QuorumError::Io(format!(
            "retention sweep: list {}: {error}",
            retired.display()
        ))
    })?;
    let mut paths = Vec::new();
    for entry in entries {
        let entry = entry.map_err(|error| {
            QuorumError::Io(format!(
                "retention sweep: list {}: {error}",
                retired.display()
            ))
        })?;
        paths.push(entry.path());
    }
    paths.sort();

    let mut report = SweepReport::default();
    let mut failures = Vec::new();
    for path in paths {
        let Some(retired_at) = retired_at(&path) else {
            failures.push(format!(
                "{}: name has no trailing -<unix seconds> retirement time",
                path.display()
            ));
            continue;
        };
        if now.saturating_sub(retired_at) < retention_secs {
            report.kept += 1;
            continue;
        }
        match crate::untrusted_fs::remove_tree(&path) {
            Ok(()) => report.removed.push(path),
            Err(error) => failures.push(format!("remove {}: {error}", path.display())),
        }
    }
    if failures.is_empty() {
        Ok(report)
    } else {
        Err(QuorumError::Io(format!(
            "retention sweep of {} failed ({} removed): {}",
            retired.display(),
            report.removed.len(),
            failures.join("; ")
        )))
    }
}

/// The `<retired_at>` of a `<name>-<retired_at>` entry.
fn retired_at(path: &Path) -> Option<u64> {
    let name = path.file_name()?.to_str()?;
    let (stem, digits) = name.rsplit_once('-')?;
    if stem.is_empty() || digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    digits.parse().ok()
}

// The shared adversarial fixture builds the hostile retired workspace.
#[cfg(test)]
#[allow(clippy::duplicate_mod)]
#[path = "../tests/support/hostile_git.rs"]
mod hostile_git;

#[cfg(test)]
mod tests {
    use super::hostile_git::{plant_workspace, Tripwire, SENTINEL_SECRET};
    use super::*;
    use quorum_core::private_repo::workspace::{Workspace, STAGING_DIR_NAME};
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt as _;
    use std::os::unix::fs::{symlink, PermissionsExt as _};
    use std::sync::mpsc;
    use std::time::Duration;

    const RETIRED_AT: u64 = 1_765_000_000;
    const RETENTION: u64 = 3_600;
    /// The sweep never opens an entry; anything near this bound means it blocked.
    const SWEEP_BOUND: Duration = Duration::from_secs(30);

    struct Scene {
        root: tempfile::TempDir,
        worktree_base: PathBuf,
        tripwire: Tripwire,
        sentinel: PathBuf,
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
            set_mode(&sentinel_dir, 0o550);
            // `plant_workspace` writes the same secret here and links to it.
            std::fs::create_dir(root.path().join("runs")).unwrap();
            let sentinel = root.path().join("runs/sentinel-secret");
            std::fs::write(&sentinel, SENTINEL_SECRET).unwrap();
            set_mode(&sentinel, 0o640);
            Scene {
                root,
                worktree_base,
                tripwire,
                sentinel,
                sentinel_dir,
            }
        }

        /// The fixture's hostile repository at `<worktree_base>/<name>`, as a
        /// run left it: extra symlinks to the sentinels, FIFOs, and every file
        /// 0444 and directory 0555; then retired at `retired_at`.
        fn retired_hostile_workspace(&self, name: &str, retired_at: u64) -> PathBuf {
            let planted =
                plant_workspace(&self.root.path().join("runs").join(name), &self.tripwire);
            let ws = self.worktree_base.join(name);
            std::fs::rename(&planted.dir, &ws).unwrap();
            symlink(&self.sentinel_dir, ws.join("sentinel-dir-link")).unwrap();
            std::fs::create_dir(ws.join("nested")).unwrap();
            symlink(&self.sentinel, ws.join("nested/secret-link")).unwrap();
            for fifo in ["pipe", "nested/pipe", ".git/pipe"] {
                mkfifo(&ws.join(fifo));
            }
            make_read_only(&ws);
            Workspace::retire(&self.worktree_base, name, retired_at).unwrap()
        }

        fn sentinel_state(&self) -> (Vec<u8>, u32, Vec<u8>, u32) {
            (
                std::fs::read(&self.sentinel).unwrap(),
                mode(&self.sentinel),
                std::fs::read(self.sentinel_dir.join("secret")).unwrap(),
                mode(&self.sentinel_dir),
            )
        }

        /// Run the sweep on another thread and fail if it does not finish in
        /// [`SWEEP_BOUND`].
        fn sweep(&self, now: u64) -> Result<SweepReport> {
            let base = self.worktree_base.clone();
            let (tx, rx) = mpsc::channel();
            std::thread::spawn(move || {
                let _ = tx.send(sweep_retired(&base, now, RETENTION));
            });
            rx.recv_timeout(SWEEP_BOUND)
                .expect("the retention sweep blocked")
        }
    }

    impl Drop for Scene {
        fn drop(&mut self) {
            make_writable(self.root.path());
        }
    }

    fn set_mode(path: &Path, mode: u32) {
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap();
    }

    fn mode(path: &Path) -> u32 {
        std::fs::symlink_metadata(path)
            .unwrap()
            .permissions()
            .mode()
            & 0o7777
    }

    fn mkfifo(path: &Path) {
        let c_path = CString::new(path.as_os_str().as_bytes()).unwrap();
        assert_eq!(unsafe { libc::mkfifo(c_path.as_ptr(), 0o600) }, 0);
    }

    /// Run-side `chmod -R a-w` that never follows a symlink.
    fn make_read_only(dir: &Path) {
        for entry in std::fs::read_dir(dir).unwrap() {
            let entry = entry.unwrap();
            let kind = entry.file_type().unwrap();
            if kind.is_dir() {
                make_read_only(&entry.path());
            } else if kind.is_file() {
                set_mode(&entry.path(), 0o444);
            }
        }
        set_mode(dir, 0o555);
    }

    /// Test cleanup: owner rwx on every real directory, never through a link.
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

    fn names(dir: &Path) -> Vec<String> {
        let mut names: Vec<String> = std::fs::read_dir(dir)
            .unwrap()
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .collect();
        names.sort();
        names
    }

    #[test]
    fn sweeps_a_hostile_retired_tree_without_touching_sentinels_or_running_git() {
        let scene = Scene::new();
        let before = scene.sentinel_state();
        let due = scene.retired_hostile_workspace("task-7", RETIRED_AT);
        let fresh = scene.retired_hostile_workspace("task-8", RETIRED_AT + RETENTION);
        // A live workspace and a staging entry, which the sweep never lists.
        let live = scene.worktree_base.join("task-9");
        std::fs::create_dir(&live).unwrap();
        std::fs::write(live.join("file"), b"live").unwrap();
        let staging = scene.worktree_base.join(STAGING_DIR_NAME).join("seed-1");
        std::fs::create_dir_all(&staging).unwrap();

        let report = scene.sweep(RETIRED_AT + RETENTION).unwrap();

        assert_eq!(
            report,
            SweepReport {
                removed: vec![due.clone()],
                kept: 1
            }
        );
        assert!(std::fs::symlink_metadata(&due).is_err());
        assert!(std::fs::symlink_metadata(fresh.join(".git")).is_ok());
        assert_eq!(std::fs::read(live.join("file")).unwrap(), b"live");
        assert!(staging.is_dir());
        assert_eq!(
            names(&scene.worktree_base),
            vec![".retired", ".staging", "task-9"]
        );
        assert_eq!(scene.sentinel_state(), before);
        assert_eq!(names(&scene.sentinel_dir), vec!["secret"]);
        scene.tripwire.assert_empty();

        // Once due, the second tree goes too.
        let report = scene.sweep(RETIRED_AT + 2 * RETENTION).unwrap();
        assert_eq!(report.removed, vec![fresh]);
        assert!(names(&scene.worktree_base.join(RETIRED_DIR_NAME)).is_empty());
        assert_eq!(scene.sentinel_state(), before);
        scene.tripwire.assert_empty();
    }

    #[test]
    fn a_missing_retired_directory_is_an_empty_sweep() {
        let scene = Scene::new();
        assert_eq!(scene.sweep(RETIRED_AT).unwrap(), SweepReport::default());
    }

    #[test]
    fn failures_are_reported_after_sweeping_the_rest() {
        let scene = Scene::new();
        let retired = scene.worktree_base.join(RETIRED_DIR_NAME);
        std::fs::create_dir(&retired).unwrap();
        let due = retired.join(format!("task-1-{RETIRED_AT}"));
        std::fs::create_dir(&due).unwrap();
        // A symlink entry: remove_tree refuses it and its target survives.
        let link = retired.join(format!("task-2-{RETIRED_AT}"));
        symlink(&scene.sentinel_dir, &link).unwrap();
        // A name without a retirement time is never removed.
        let unnamed = retired.join("stray");
        std::fs::create_dir(&unnamed).unwrap();
        let before = scene.sentinel_state();

        let message = scene.sweep(RETIRED_AT + RETENTION).unwrap_err().to_string();

        assert!(message.contains("task-2-"), "{message}");
        assert!(message.contains("symbolic link"), "{message}");
        assert!(message.contains("stray"), "{message}");
        assert!(message.contains("(1 removed)"), "{message}");
        assert!(std::fs::symlink_metadata(&due).is_err());
        assert!(std::fs::symlink_metadata(&link).is_ok());
        assert!(unnamed.is_dir());
        assert_eq!(scene.sentinel_state(), before);
    }

    #[test]
    fn a_retired_path_that_is_not_a_directory_is_refused() {
        let scene = Scene::new();
        symlink(
            &scene.sentinel_dir,
            scene.worktree_base.join(RETIRED_DIR_NAME),
        )
        .unwrap();
        let message = scene.sweep(RETIRED_AT).unwrap_err().to_string();
        assert!(message.contains("not a real directory"), "{message}");
        assert_eq!(names(&scene.sentinel_dir), vec!["secret"]);
    }

    #[test]
    fn retired_at_parses_only_a_trailing_unix_time() {
        assert_eq!(
            retired_at(Path::new("/r/task-7-1765000000")),
            Some(1_765_000_000)
        );
        assert_eq!(retired_at(Path::new("/r/a-b-12")), Some(12));
        for bad in [
            "/r/stray",
            "/r/task-",
            "/r/-12",
            "/r/task-12x",
            "/r/task-+12",
        ] {
            assert_eq!(retired_at(Path::new(bad)), None, "{bad}");
        }
    }
}

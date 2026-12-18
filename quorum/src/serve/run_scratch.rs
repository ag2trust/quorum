//! Per-daemon parent directory for managed-run scratch directories.
//!
//! Several daemons may share one system temp dir. Each daemon keeps its run
//! scratch under its own parent, derived from its DB path the same way the
//! agent endpoint locator is (`agent_endpoint::locator`), but with a distinct
//! `quorum-runs-` prefix so it never touches the locator's socket directory.
//!
//! `run_serve` prepares the parent right after acquiring `daemon_lock` and
//! before anything can launch a managed run: it creates the parent owner-only
//! (0700), refuses a symlink, non-directory, or foreign-owned path, removes
//! every leftover entry inside it (a previous daemon for this DB crashed or was
//! killed), and registers it process-wide for run-dir creation.

use quorum_core::error::{QuorumError, Result};
use std::collections::hash_map::DefaultHasher;
use std::fs;
use std::hash::{Hash, Hasher};
use std::os::unix::fs::{DirBuilderExt, MetadataExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::OnceLock;

const DIR_MODE: u32 = 0o700;

/// The run-scratch parent for `db_path` under the system temp dir.
pub fn parent_dir(db_path: &Path) -> PathBuf {
    parent_dir_in(&std::env::temp_dir(), db_path)
}

fn parent_dir_in(base: &Path, db_path: &Path) -> PathBuf {
    let mut hasher = DefaultHasher::new();
    db_path.hash(&mut hasher);
    base.join(format!("quorum-runs-{:016x}", hasher.finish()))
}

/// Create `parent` owner-only, or accept an existing owner-controlled
/// directory and restrict it to 0700. A symlink, non-directory, or
/// foreign-owned path is refused: nothing falls back to a shared directory.
pub fn prepare_parent(parent: &Path) -> Result<()> {
    let refuse = |detail: &str| {
        QuorumError::Io(format!(
            "run scratch parent {} {detail}; refusing to use it",
            parent.display()
        ))
    };
    match fs::DirBuilder::new().mode(DIR_MODE).create(parent) {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {}
        Err(error) => return Err(refuse(&format!("could not be created: {error}"))),
    }
    let metadata = fs::symlink_metadata(parent)
        .map_err(|e| refuse(&format!("could not be inspected: {e}")))?;
    if metadata.file_type().is_symlink() {
        return Err(refuse("is a symlink"));
    }
    if !metadata.file_type().is_dir() {
        return Err(refuse("is not a directory"));
    }
    if metadata.uid() != unsafe { libc::geteuid() } {
        return Err(refuse("is not owned by the daemon user"));
    }
    if metadata.mode() & 0o777 != DIR_MODE {
        fs::set_permissions(parent, fs::Permissions::from_mode(DIR_MODE))
            .map_err(|e| refuse(&format!("could not be restricted to 0700: {e}")))?;
    }
    Ok(())
}

/// Remove every entry inside `parent`, never `parent` itself and nothing
/// outside it. Symlinks are unlinked, not followed. Returns one description
/// per entry that could not be removed (or a single one if `parent` could not
/// be listed); an empty result means the parent is clean.
pub fn sweep(parent: &Path) -> Vec<String> {
    let entries = match fs::read_dir(parent) {
        Ok(entries) => entries,
        Err(error) => return vec![format!("failed to list {}: {error}", parent.display())],
    };
    let mut failures = Vec::new();
    for entry in entries {
        let path = match entry {
            Ok(entry) => entry.path(),
            Err(error) => {
                failures.push(format!("failed to read {}: {error}", parent.display()));
                continue;
            }
        };
        if let Err(error) = remove_entry(&path) {
            failures.push(format!("failed to remove {}: {error}", path.display()));
        }
    }
    failures
}

fn remove_entry(path: &Path) -> std::io::Result<()> {
    let metadata = fs::symlink_metadata(path)?;
    if !metadata.file_type().is_dir() {
        return fs::remove_file(path);
    }
    // `remove_dir_all` does not follow symlinks. A run may leave read-only
    // directories behind (e.g. a Go module cache); make the tree owner-writable
    // and retry once.
    match fs::remove_dir_all(path) {
        Err(error) if error.kind() == std::io::ErrorKind::PermissionDenied => {
            make_dirs_owner_writable(path);
            fs::remove_dir_all(path)
        }
        result => result,
    }
}

/// Best-effort: grant the owner rwx on every real directory under `dir`
/// (inclusive), without following symlinks.
fn make_dirs_owner_writable(dir: &Path) {
    let Ok(metadata) = fs::symlink_metadata(dir) else {
        return;
    };
    if !metadata.file_type().is_dir() {
        return;
    }
    let _ = fs::set_permissions(dir, fs::Permissions::from_mode(metadata.mode() | 0o700));
    if let Ok(entries) = fs::read_dir(dir) {
        for entry in entries.flatten() {
            make_dirs_owner_writable(&entry.path());
        }
    }
}

/// A set-once slot for the run-scratch parent.
struct Registry(OnceLock<PathBuf>);

impl Registry {
    const fn new() -> Self {
        Self(OnceLock::new())
    }

    /// Re-registering the same path is a no-op; a different path is refused.
    fn register(&self, parent: PathBuf) -> Result<()> {
        let registered = self.0.get_or_init(|| parent.clone());
        if *registered != parent {
            return Err(QuorumError::Io(format!(
                "run scratch parent already registered as {}, refusing {}",
                registered.display(),
                parent.display()
            )));
        }
        Ok(())
    }

    #[cfg_attr(
        not(test),
        expect(dead_code, reason = "consumed by ManagedRunEnv run-dir creation")
    )]
    fn get(&self) -> Option<&Path> {
        self.0.get().map(PathBuf::as_path)
    }
}

static RUN_PARENT: Registry = Registry::new();

/// Record `parent` as this process's run-scratch parent.
pub fn register(parent: PathBuf) -> Result<()> {
    RUN_PARENT.register(parent)
}

/// The registered run-scratch parent, or `None` outside `quorum serve`.
#[cfg_attr(
    not(test),
    expect(dead_code, reason = "consumed by ManagedRunEnv run-dir creation")
)]
pub fn run_parent() -> Option<&'static Path> {
    RUN_PARENT.get()
}

/// Derive, validate, sweep, and register the run-scratch parent for `db_path`.
/// Validation failure is an error; sweep failures are returned for the caller
/// to report loudly.
pub fn init(db_path: &Path) -> Result<(PathBuf, Vec<String>)> {
    let parent = parent_dir(db_path);
    prepare_parent(&parent)?;
    let failures = sweep(&parent);
    register(parent.clone())?;
    Ok((parent, failures))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mode_of(path: &Path) -> u32 {
        fs::symlink_metadata(path).unwrap().mode() & 0o777
    }

    fn leftover_run(parent: &Path, name: &str) -> PathBuf {
        let run = parent.join(name);
        let nested = run.join("tmp").join("deep");
        fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(&nested)
            .unwrap();
        fs::write(nested.join("file"), b"data").unwrap();
        fs::write(run.join("top"), b"data").unwrap();
        run
    }

    #[test]
    fn parent_is_pure_distinct_per_db_and_from_locator() {
        let a = Path::new("/srv/one/quorum.db");
        let b = Path::new("/srv/two/quorum.db");
        assert_eq!(parent_dir(a), parent_dir(a));
        assert_ne!(parent_dir(a), parent_dir(b));
        assert_eq!(parent_dir(a).parent(), Some(std::env::temp_dir().as_path()));
        let name = parent_dir(a)
            .file_name()
            .unwrap()
            .to_str()
            .unwrap()
            .to_owned();
        assert!(name.starts_with("quorum-runs-"), "{name}");
        let locator = super::super::agent_endpoint::locator(a);
        let locator_dir = locator.parent().unwrap();
        assert_ne!(parent_dir(a), locator_dir);
        assert!(!locator.starts_with(parent_dir(a)));
        assert!(!parent_dir(a).starts_with(locator_dir));
        // Same hash as the locator, distinct prefix.
        let locator_name = locator_dir.file_name().unwrap().to_str().unwrap();
        assert_eq!(
            name.trim_start_matches("quorum-runs-"),
            locator_name.trim_start_matches("quorum-agent-")
        );
    }

    #[test]
    fn prepare_creates_owner_only_and_restricts_existing() {
        let base = tempfile::tempdir().unwrap();
        let parent = parent_dir_in(base.path(), Path::new("/db/a"));
        prepare_parent(&parent).unwrap();
        assert!(fs::symlink_metadata(&parent).unwrap().is_dir());
        assert_eq!(mode_of(&parent), 0o700);

        fs::set_permissions(&parent, fs::Permissions::from_mode(0o755)).unwrap();
        prepare_parent(&parent).unwrap();
        assert_eq!(mode_of(&parent), 0o700);
    }

    #[test]
    fn prepare_refuses_symlink_and_target_is_not_swept() {
        let base = tempfile::tempdir().unwrap();
        let target = base.path().join("target");
        let victim = leftover_run(&target, "victim");
        let parent = parent_dir_in(base.path(), Path::new("/db/a"));
        std::os::unix::fs::symlink(&target, &parent).unwrap();

        let error = prepare_parent(&parent).unwrap_err().to_string();
        assert!(error.contains("symlink"), "{error}");
        assert!(victim.join("top").exists());
        assert!(fs::symlink_metadata(&parent)
            .unwrap()
            .file_type()
            .is_symlink());
    }

    #[test]
    fn prepare_refuses_non_directory() {
        let base = tempfile::tempdir().unwrap();
        let parent = parent_dir_in(base.path(), Path::new("/db/a"));
        fs::write(&parent, b"not a dir").unwrap();
        let error = prepare_parent(&parent).unwrap_err().to_string();
        assert!(error.contains("not a directory"), "{error}");
        assert_eq!(fs::read(&parent).unwrap(), b"not a dir");
    }

    #[test]
    fn sweep_removes_only_this_parents_leftovers() {
        let base = tempfile::tempdir().unwrap();
        let mine = parent_dir_in(base.path(), Path::new("/db/a"));
        let other = parent_dir_in(base.path(), Path::new("/db/b"));
        prepare_parent(&mine).unwrap();
        prepare_parent(&other).unwrap();
        leftover_run(&mine, "run-1");
        let read_only = leftover_run(&mine, "run-2");
        fs::set_permissions(read_only.join("tmp"), fs::Permissions::from_mode(0o500)).unwrap();
        fs::write(mine.join("stray-file"), b"x").unwrap();
        let outside = base.path().join("outside");
        let outside_run = leftover_run(&outside, "keep");
        std::os::unix::fs::symlink(&outside, mine.join("link")).unwrap();
        let foreign = leftover_run(&other, "live-run");

        let failures = sweep(&mine);
        assert!(failures.is_empty(), "{failures:?}");
        assert_eq!(fs::read_dir(&mine).unwrap().count(), 0);
        assert_eq!(mode_of(&mine), 0o700);
        assert!(foreign.join("tmp/deep/file").exists());
        assert!(outside_run.join("tmp/deep/file").exists());
    }

    #[test]
    fn sweep_reports_unlistable_parent() {
        let base = tempfile::tempdir().unwrap();
        let failures = sweep(&base.path().join("missing"));
        assert_eq!(failures.len(), 1, "{failures:?}");
    }

    #[test]
    fn registration_is_unset_until_registered_then_fixed() {
        let registry = Registry::new();
        assert_eq!(registry.get(), None);
        let parent = PathBuf::from("/tmp/quorum-runs-registration-test");
        registry.register(parent.clone()).unwrap();
        registry.register(parent.clone()).unwrap();
        assert_eq!(registry.get(), Some(parent.as_path()));
        assert!(registry.register(parent.join("other")).is_err());
        assert_eq!(registry.get(), Some(parent.as_path()));
    }

    #[test]
    fn nothing_registers_outside_serve() {
        // No test in this binary runs `run_serve` or `init`.
        assert_eq!(run_parent(), None);
    }
}

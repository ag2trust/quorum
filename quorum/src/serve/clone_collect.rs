//! Collect a clone-mode run's delivery bundle from its outbox into daemon
//! staging (plan slice 11's daemon-side counterpart to [`super::export`]).
//!
//! The run can write everything under `<state dir>/runs/<run_id>/`, so the
//! bundle is reached only through daemon-held descriptors and
//! [`crate::untrusted_fs`]: the daemon opens the `runs/` directory it created
//! with `O_DIRECTORY | O_NOFOLLOW`, then
//! [`crate::untrusted_fs::copy_capped_to_private`] resolves
//! `<run_id>/outbox/delivery.bundle` beneath it one `O_NOFOLLOW` component at
//! a time (the last one `O_NONBLOCK`, so a FIFO cannot block), accepts only a
//! single-link regular file within the cap, and copies it into
//! `<state dir>/imports/` through an `O_EXCL` `0600` temp file that is
//! `fsync`ed and renamed. A refused or over-cap source leaves nothing in
//! `imports/`.
//!
//! Outcome details name the refusal; they never carry file contents.

// The clone-mode lifecycle consumes this boundary in a later slice; until
// then only tests call it.
#![allow(dead_code)]

use super::export::{BUNDLE_FILE_NAME, RUNS_DIR_NAME};
use std::io;
use std::os::fd::AsFd as _;
use std::os::unix::fs::{DirBuilderExt as _, OpenOptionsExt as _, PermissionsExt as _};
use std::path::{Component, Path, PathBuf};

/// Directory under the state dir where collected bundles are staged.
pub(crate) const IMPORTS_DIR_NAME: &str = "imports";
/// The outbox directory's name inside a run directory.
const OUTBOX_DIR_NAME: &str = "outbox";
/// Rule code for a symlinked, linked, or non-regular bundle path.
pub(crate) const UNSAFE_FILE_RULE: &str = "unsafe-file";
/// Rule code for a bundle over the size cap.
pub(crate) const OVERSIZED_BUNDLE_RULE: &str = "oversized-bundle";

/// The result of [`collect_delivery`].
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum CollectOutcome {
    /// The bundle was copied to this private path under `imports/`.
    Staged(PathBuf),
    /// The run left no bundle.
    Missing,
    /// A symbolic link at the bundle or an outbox component, a hard link, a
    /// FIFO, or another non-regular file.
    UnsafeFile(String),
    /// The bundle is larger than the cap.
    Oversized(String),
    /// A daemon-side I/O failure (for example `ENOSPC`).
    Infrastructure(String),
}

impl CollectOutcome {
    /// The rule code of a refusal, if this outcome is one.
    pub(crate) fn rule_code(&self) -> Option<&'static str> {
        match self {
            Self::UnsafeFile(_) => Some(UNSAFE_FILE_RULE),
            Self::Oversized(_) => Some(OVERSIZED_BUNDLE_RULE),
            _ => None,
        }
    }
}

/// Copy `<state_dir>/runs/<run_id>/outbox/delivery.bundle` to
/// `<state_dir>/imports/<run_id>.bundle` if it is a safe regular file of at
/// most `max_bundle_bytes` bytes.
pub(crate) fn collect_delivery(
    state_dir: &Path,
    run_id: &str,
    max_bundle_bytes: u64,
) -> CollectOutcome {
    if !is_plain_name(run_id) {
        return CollectOutcome::Infrastructure(format!("invalid run id {run_id:?}"));
    }
    let runs_path = state_dir.join(RUNS_DIR_NAME);
    let runs = match open_dir_nofollow(&runs_path) {
        Ok(dir) => dir,
        Err(e) => {
            return CollectOutcome::Infrastructure(format!(
                "cannot open {}: {e}",
                runs_path.display()
            ))
        }
    };
    let imports = state_dir.join(IMPORTS_DIR_NAME);
    if let Err(e) = ensure_private_dir(&imports) {
        return CollectOutcome::Infrastructure(format!(
            "cannot prepare {}: {e}",
            imports.display()
        ));
    }
    let rel = Path::new(run_id)
        .join(OUTBOX_DIR_NAME)
        .join(BUNDLE_FILE_NAME);
    let dest = imports.join(format!("{run_id}.bundle"));
    match crate::untrusted_fs::copy_capped_to_private(runs.as_fd(), &rel, max_bundle_bytes, &dest)
    {
        Ok(_) => CollectOutcome::Staged(dest),
        Err(e) => classify(e),
    }
}

/// Map an `untrusted_fs` error to an outcome. Its refusals are
/// `InvalidData`; a cap refusal names the `-byte cap`.
fn classify(e: io::Error) -> CollectOutcome {
    match e.kind() {
        io::ErrorKind::NotFound => CollectOutcome::Missing,
        io::ErrorKind::InvalidData if e.to_string().contains("-byte cap") => {
            CollectOutcome::Oversized(e.to_string())
        }
        // A symbolic link, hard link, or non-regular file; or a path
        // component that is not a directory (`ENOTDIR`), or a link the
        // kernel refused (`ELOOP`) before it could be described.
        io::ErrorKind::InvalidData | io::ErrorKind::NotADirectory => {
            CollectOutcome::UnsafeFile(e.to_string())
        }
        _ if e.raw_os_error() == Some(libc::ELOOP) => CollectOutcome::UnsafeFile(e.to_string()),
        _ => CollectOutcome::Infrastructure(e.to_string()),
    }
}

/// One non-empty path component that is not `.` or `..`.
fn is_plain_name(name: &str) -> bool {
    let mut components = Path::new(name).components();
    matches!(components.next(), Some(Component::Normal(_)))
        && components.next().is_none()
        && !name.contains('/')
}

fn open_dir_nofollow(path: &Path) -> io::Result<std::fs::File> {
    std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC)
        .open(path)
}

/// Create `path` with mode `0700` if absent; it must be a real directory.
fn ensure_private_dir(path: &Path) -> io::Result<()> {
    match std::fs::DirBuilder::new().mode(0o700).create(path) {
        Ok(()) => std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700))?,
        Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {}
        Err(e) => return Err(e),
    }
    if !std::fs::symlink_metadata(path)?.file_type().is_dir() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "is not a real directory",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::ffi::OsStrExt as _;
    use std::os::unix::fs::symlink;
    use std::time::{Duration, Instant};

    const CAP: u64 = 1024;
    const DB_BYTES: &[u8] = b"SQLite format 3\0secret-database-bytes";

    struct State {
        dir: tempfile::TempDir,
    }

    impl State {
        fn new() -> Self {
            let dir = tempfile::tempdir().unwrap();
            std::fs::create_dir(dir.path().join(RUNS_DIR_NAME)).unwrap();
            State { dir }
        }

        fn path(&self) -> &Path {
            self.dir.path()
        }

        /// Create `runs/<run_id>/outbox/` and return the outbox path.
        fn outbox(&self, run_id: &str) -> PathBuf {
            let outbox = self
                .path()
                .join(RUNS_DIR_NAME)
                .join(run_id)
                .join(OUTBOX_DIR_NAME);
            std::fs::create_dir_all(&outbox).unwrap();
            outbox
        }

        fn db(&self) -> PathBuf {
            let db = self.path().join("quorum.db");
            std::fs::write(&db, DB_BYTES).unwrap();
            db
        }

        /// Every file under `imports/` (empty if the directory is absent).
        fn imports(&self) -> Vec<(PathBuf, Vec<u8>)> {
            let Ok(entries) = std::fs::read_dir(self.path().join(IMPORTS_DIR_NAME)) else {
                return Vec::new();
            };
            entries
                .map(|e| {
                    let path = e.unwrap().path();
                    let bytes = std::fs::read(&path).unwrap();
                    (path, bytes)
                })
                .collect()
        }
    }

    fn assert_unsafe(outcome: &CollectOutcome) {
        assert!(
            matches!(outcome, CollectOutcome::UnsafeFile(_)),
            "expected UnsafeFile, got {outcome:?}"
        );
        assert_eq!(outcome.rule_code(), Some(UNSAFE_FILE_RULE));
    }

    #[test]
    fn regular_bundle_is_staged_byte_identical_and_private() {
        let state = State::new();
        let bytes: Vec<u8> = (0..=255u8).cycle().take(1000).collect();
        std::fs::write(state.outbox("r1").join(BUNDLE_FILE_NAME), &bytes).unwrap();

        let outcome = collect_delivery(state.path(), "r1", CAP);

        let expected = state.path().join(IMPORTS_DIR_NAME).join("r1.bundle");
        assert_eq!(outcome, CollectOutcome::Staged(expected.clone()));
        assert_eq!(std::fs::read(&expected).unwrap(), bytes);
        let mode = std::fs::metadata(&expected).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o600);
        assert_eq!(state.imports().len(), 1, "no temp file is left behind");
    }

    #[test]
    fn bundle_symlinked_to_db_is_unsafe_and_db_bytes_never_staged() {
        let state = State::new();
        let db = state.db();
        symlink(&db, state.outbox("r1").join(BUNDLE_FILE_NAME)).unwrap();

        let outcome = collect_delivery(state.path(), "r1", CAP);

        assert_unsafe(&outcome);
        for (path, bytes) in state.imports() {
            assert!(
                !bytes.windows(DB_BYTES.len()).any(|w| w == DB_BYTES),
                "{} holds the DB bytes",
                path.display()
            );
        }
        let CollectOutcome::UnsafeFile(detail) = outcome else {
            unreachable!()
        };
        assert!(!detail.as_bytes().windows(6).any(|w| w == b"secret"));
    }

    #[test]
    fn outbox_symlinked_to_another_runs_valid_outbox_is_unsafe() {
        let state = State::new();
        let other = state.outbox("other");
        std::fs::write(other.join(BUNDLE_FILE_NAME), b"other run's bundle").unwrap();
        let run_dir = state.path().join(RUNS_DIR_NAME).join("r1");
        std::fs::create_dir(&run_dir).unwrap();
        symlink(&other, run_dir.join(OUTBOX_DIR_NAME)).unwrap();

        let outcome = collect_delivery(state.path(), "r1", CAP);

        assert_unsafe(&outcome);
        assert!(state.imports().is_empty());
    }

    #[test]
    fn run_dir_symlinked_to_another_run_is_unsafe() {
        let state = State::new();
        let other = state.outbox("other");
        std::fs::write(other.join(BUNDLE_FILE_NAME), b"other run's bundle").unwrap();
        symlink(
            state.path().join(RUNS_DIR_NAME).join("other"),
            state.path().join(RUNS_DIR_NAME).join("r1"),
        )
        .unwrap();

        assert_unsafe(&collect_delivery(state.path(), "r1", CAP));
        assert!(state.imports().is_empty());
    }

    #[test]
    fn fifo_bundle_is_unsafe_promptly() {
        let state = State::new();
        let fifo = state.outbox("r1").join(BUNDLE_FILE_NAME);
        let c_path = std::ffi::CString::new(fifo.as_os_str().as_bytes()).unwrap();
        assert_eq!(unsafe { libc::mkfifo(c_path.as_ptr(), 0o600) }, 0);

        let (tx, rx) = std::sync::mpsc::channel();
        let state_path = state.path().to_path_buf();
        let started = Instant::now();
        std::thread::spawn(move || {
            let _ = tx.send(collect_delivery(&state_path, "r1", CAP));
        });
        let outcome = rx
            .recv_timeout(Duration::from_secs(5))
            .expect("collecting a FIFO must not block");

        assert!(started.elapsed() < Duration::from_secs(5));
        assert_unsafe(&outcome);
        assert!(state.imports().is_empty());
    }

    #[test]
    fn hard_linked_bundle_is_unsafe() {
        let state = State::new();
        let db = state.db();
        std::fs::hard_link(&db, state.outbox("r1").join(BUNDLE_FILE_NAME)).unwrap();

        assert_unsafe(&collect_delivery(state.path(), "r1", CAP));
        assert!(state.imports().is_empty());
    }

    #[test]
    fn directory_at_bundle_path_is_unsafe() {
        let state = State::new();
        std::fs::create_dir(state.outbox("r1").join(BUNDLE_FILE_NAME)).unwrap();

        assert_unsafe(&collect_delivery(state.path(), "r1", CAP));
        assert!(state.imports().is_empty());
    }

    #[test]
    fn outbox_that_is_a_file_is_unsafe() {
        let state = State::new();
        let run_dir = state.path().join(RUNS_DIR_NAME).join("r1");
        std::fs::create_dir(&run_dir).unwrap();
        std::fs::write(run_dir.join(OUTBOX_DIR_NAME), b"x").unwrap();

        assert_unsafe(&collect_delivery(state.path(), "r1", CAP));
    }

    #[test]
    fn over_cap_bundle_is_oversized_and_nothing_staged() {
        let state = State::new();
        let file = std::fs::File::create(state.outbox("r1").join(BUNDLE_FILE_NAME)).unwrap();
        // Sparse: the size, not the allocated blocks, is what is refused.
        file.set_len(CAP + 1).unwrap();

        let outcome = collect_delivery(state.path(), "r1", CAP);

        assert!(
            matches!(outcome, CollectOutcome::Oversized(_)),
            "expected Oversized, got {outcome:?}"
        );
        assert_eq!(outcome.rule_code(), Some(OVERSIZED_BUNDLE_RULE));
        let staged: u64 = state.imports().iter().map(|(_, b)| b.len() as u64).sum();
        assert!(staged <= CAP);
        assert!(state.imports().is_empty());
    }

    #[test]
    fn bundle_exactly_at_cap_is_staged() {
        let state = State::new();
        let bytes = vec![7u8; CAP as usize];
        std::fs::write(state.outbox("r1").join(BUNDLE_FILE_NAME), &bytes).unwrap();

        let outcome = collect_delivery(state.path(), "r1", CAP);

        let CollectOutcome::Staged(path) = outcome else {
            panic!("expected Staged, got {outcome:?}")
        };
        assert_eq!(std::fs::read(path).unwrap(), bytes);
    }

    #[test]
    fn absent_bundle_or_run_is_missing() {
        let state = State::new();
        state.outbox("r1");
        assert_eq!(
            collect_delivery(state.path(), "r1", CAP),
            CollectOutcome::Missing
        );
        assert_eq!(
            collect_delivery(state.path(), "never-ran", CAP),
            CollectOutcome::Missing
        );
        assert!(state.imports().is_empty());
    }

    #[test]
    fn symlinked_runs_dir_is_infrastructure() {
        let state = State::new();
        let elsewhere = tempfile::tempdir().unwrap();
        std::fs::remove_dir(state.path().join(RUNS_DIR_NAME)).unwrap();
        symlink(elsewhere.path(), state.path().join(RUNS_DIR_NAME)).unwrap();

        assert!(matches!(
            collect_delivery(state.path(), "r1", CAP),
            CollectOutcome::Infrastructure(_)
        ));
    }

    #[test]
    fn run_id_that_is_not_one_plain_name_is_refused() {
        let state = State::new();
        for run_id in ["", ".", "..", "a/b", "/abs", "../x"] {
            assert!(
                matches!(
                    collect_delivery(state.path(), run_id, CAP),
                    CollectOutcome::Infrastructure(_)
                ),
                "{run_id:?}"
            );
        }
    }
}

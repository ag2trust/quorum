//! Quarantined indexing of a bundle pack (technical spec, "Bundle
//! verification rules" D and H; rules 9 and 16).
//!
//! [`PrivateRepo::index_quarantined`] creates a fresh
//! `<private_repo>/objects/quorum-quarantine/<run_id>/pack/` and, under the
//! manager mutex, runs
//!
//! ```text
//! git --git-dir=<private_repo> index-pack --strict --fix-thin --stdin \
//!     --max-input-size=<max_bundle_bytes>
//! ```
//!
//! with the quarantine environment ([`LocalGit::quarantine_command`]) and the
//! import resource bounds ([`GitCommand::run_import`]). The pack's objects,
//! and the external bases `--fix-thin` appends, exist only in the quarantine:
//! the private repository's object set is unchanged. Every outcome but
//! [`IndexOutcome::Indexed`] removes the quarantine.
//!
//! [`PrivateRepo::remove_leftover_quarantines`] deletes every
//! `objects/quorum-quarantine/*` entry; startup verification calls it first.
//! Promotion, provenance, membership, and history checks are later slices.

use std::io::ErrorKind;
use std::os::unix::fs::DirBuilderExt;
use std::os::unix::process::ExitStatusExt;
use std::path::{Path, PathBuf};
use std::sync::MutexGuard;

use super::{PrivateRepo, LOCAL_TIMEOUT};
use crate::error::{QuorumError, Result};
use crate::git::{validate_sha, GitCommand, ImportLimits, ImportRun, LocalGit, ObjectFormat};

/// The quarantine root, relative to the private repository.
pub const QUARANTINE_ROOT: &str = "objects/quorum-quarantine";
/// Output bound for `index-pack` (it prints one `pack\t<checksum>` line).
const INDEX_OUTPUT_LIMIT: usize = 64 * 1024;
/// Bound on the git stderr carried in an outcome's detail.
const DETAIL_LIMIT: usize = 4096;
/// Longest accepted run id.
const RUN_ID_MAX: usize = 128;

/// The spec's import limits for `max_bundle_bytes` under the local timeout.
pub fn default_import_limits(max_bundle_bytes: u64) -> ImportLimits {
    ImportLimits::new(max_bundle_bytes, LOCAL_TIMEOUT)
}

/// One import quarantine, `objects/quorum-quarantine/<run_id>`. It has no
/// `Drop`: a quarantine left behind by a crash is removed at startup.
#[derive(Debug)]
pub struct Quarantine {
    git: Box<LocalGit>,
    dir: PathBuf,
}

impl Quarantine {
    /// `objects/quorum-quarantine/<run_id>`: the quarantine's
    /// `GIT_OBJECT_DIRECTORY`.
    pub fn path(&self) -> &Path {
        &self.dir
    }

    /// `git <sub>` under the hardened local profile with the quarantine
    /// environment, for the later checks. Run it under the manager mutex.
    pub fn command(&self, sub: &'static str) -> Result<GitCommand> {
        self.git.quarantine_command(sub, &self.dir)
    }

    /// Delete the quarantine directory.
    pub fn remove(self) -> Result<()> {
        remove_dir(&self.dir)
    }
}

/// The pack `index-pack` wrote into the quarantine.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IndexedPack {
    pub pack: PathBuf,
    pub idx: PathBuf,
    /// The reverse index, when git wrote one (`pack.writeReverseIndex`).
    pub rev: Option<PathBuf>,
    /// The pack checksum `index-pack` printed; the files are
    /// `pack-<checksum>.*`.
    pub checksum: String,
}

/// How quarantined indexing ended.
#[derive(Debug)]
pub enum IndexOutcome {
    /// The pack passed `--strict` and is indexed in `quarantine`.
    Indexed {
        quarantine: Quarantine,
        pack: IndexedPack,
    },
    /// `index-pack` refused the pack (rule code `fsck-failed`): a strict
    /// fsck error or any other malformed-pack exit.
    FsckFailed { detail: String },
    /// The process was killed by a signal, an rlimit, or the timeout, or ran
    /// out of memory or file size (rule code `resource`).
    Resource { detail: String },
    /// Not the bundle's fault: a spawn failure, `ENOSPC`/`EDQUOT`, or a
    /// quarantine filesystem error.
    Infrastructure { detail: String },
}

impl IndexOutcome {
    /// The bundle-verification rule code of a rejection; `None` for
    /// [`IndexOutcome::Indexed`] and [`IndexOutcome::Infrastructure`].
    pub fn rule_code(&self) -> Option<&'static str> {
        match self {
            IndexOutcome::FsckFailed { .. } => Some("fsck-failed"),
            IndexOutcome::Resource { .. } => Some("resource"),
            IndexOutcome::Indexed { .. } | IndexOutcome::Infrastructure { .. } => None,
        }
    }
}

/// A run id names one directory: 1–128 ASCII letters, digits, `-`, or `_`.
pub fn validate_run_id(run_id: &str) -> Result<()> {
    if run_id.is_empty()
        || run_id.len() > RUN_ID_MAX
        || !run_id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
    {
        return Err(QuorumError::BadInput(format!(
            "invalid quarantine run id {run_id:?}"
        )));
    }
    Ok(())
}

impl PrivateRepo {
    /// Index `pack` (the pack bytes of a pre-scanned bundle) into a fresh
    /// quarantine for `run_id`, under the manager mutex. `Err` only for an
    /// invalid `run_id`; every other failure is an [`IndexOutcome`].
    pub fn index_quarantined(
        &self,
        run_id: &str,
        pack: std::fs::File,
        max_bundle_bytes: u64,
        limits: &ImportLimits,
    ) -> Result<IndexOutcome> {
        validate_run_id(run_id)?;
        let guard = self.guard();
        let outcome = self.index_quarantined_locked(&guard, run_id, pack, max_bundle_bytes, limits);
        drop(guard);
        Ok(outcome)
    }

    /// [`PrivateRepo::index_quarantined`] under a held manager mutex, for an
    /// import that keeps the mutex across its later checks.
    pub(super) fn index_quarantined_locked(
        &self,
        _guard: &MutexGuard<'_, ()>,
        run_id: &str,
        pack: std::fs::File,
        max_bundle_bytes: u64,
        limits: &ImportLimits,
    ) -> IndexOutcome {
        let infra = |detail: String| IndexOutcome::Infrastructure { detail };
        let root = self.path().join(QUARANTINE_ROOT);
        if let Err(error) = ensure_quarantine_root(self.path(), &root) {
            return infra(error.to_string());
        }
        let dir = root.join(run_id);
        if let Err(error) = create_dir(&dir) {
            // Never remove a directory this call did not create.
            return infra(error.to_string());
        }
        let quarantine = Quarantine {
            git: Box::new(self.git.clone()),
            dir,
        };
        let run = create_dir(&quarantine.dir.join("pack")).and_then(|()| {
            quarantine
                .command("index-pack")?
                .args(["--strict", "--fix-thin", "--stdin"])
                .arg(format!("--max-input-size={max_bundle_bytes}"))
                .run_import(pack, limits, INDEX_OUTPUT_LIMIT)
        });
        let outcome = match run {
            Ok(run) => classify(&run, &quarantine.dir, self.object_format()),
            Err(error) => Classified::Infrastructure(error.to_string()),
        };
        let rejected = match outcome {
            Classified::Indexed(pack) => return IndexOutcome::Indexed { quarantine, pack },
            Classified::FsckFailed(detail) => IndexOutcome::FsckFailed { detail },
            Classified::Resource(detail) => IndexOutcome::Resource { detail },
            Classified::Infrastructure(detail) => IndexOutcome::Infrastructure { detail },
        };
        match quarantine.remove() {
            Ok(()) => rejected,
            Err(error) => infra(format!("{rejected:?}; then {error}")),
        }
    }

    /// Delete every `objects/quorum-quarantine/*` entry, under the manager
    /// mutex, without following symlinks. Returns the number removed. A
    /// symlinked or non-directory `objects` or quarantine root is refused as
    /// tampered state (exit 3).
    pub fn remove_leftover_quarantines(&self) -> Result<usize> {
        let guard = self.guard();
        let root = self.path().join(QUARANTINE_ROOT);
        let removed = (|| {
            for dir in [self.path().join("objects"), root.clone()] {
                match std::fs::symlink_metadata(&dir) {
                    Ok(meta) if meta.file_type().is_dir() => {}
                    Ok(_) => {
                        return Err(QuorumError::Io(format!(
                            "{} must be a directory, not a file or symlink; refusing \
                             tampered state",
                            dir.display()
                        )))
                    }
                    Err(error) if error.kind() == ErrorKind::NotFound => return Ok(0),
                    Err(error) => return Err(io("inspect", &dir, error)),
                }
            }
            let mut removed = 0;
            for entry in std::fs::read_dir(&root).map_err(|error| io("read", &root, error))? {
                let entry = entry.map_err(|error| io("read", &root, error))?;
                let path = entry.path();
                let kind = entry
                    .file_type()
                    .map_err(|error| io("inspect", &path, error))?;
                if kind.is_dir() {
                    remove_dir(&path)?;
                } else {
                    std::fs::remove_file(&path).map_err(|error| io("remove", &path, error))?;
                }
                removed += 1;
            }
            Ok(removed)
        })();
        drop(guard);
        removed
    }
}

/// An outcome before the quarantine is kept or removed.
enum Classified {
    Indexed(IndexedPack),
    FsckFailed(String),
    Resource(String),
    Infrastructure(String),
}

/// Classify a finished `index-pack`. Only the last non-empty stderr line,
/// git's own terminating `die()`, can make a failure `resource` or
/// infrastructure. Earlier lines may quote bundle content (a `.gitmodules`
/// URL with an embedded newline is echoed in fsck `error:` output), so a
/// forged `fatal: ...` line there must not change the outcome.
fn classify(run: &ImportRun, quarantine: &Path, format: ObjectFormat) -> Classified {
    let stderr = bounded(&run.stderr);
    if let Some(reason) = &run.killed {
        return Classified::Resource(format!("{reason}; {stderr}"));
    }
    if let Some(signal) = run.status.signal() {
        return Classified::Resource(format!(
            "git index-pack killed by signal {signal}; {stderr}"
        ));
    }
    if run.status.success() {
        return match indexed_pack(&run.stdout, quarantine, format) {
            Ok(pack) => Classified::Indexed(pack),
            Err(error) => Classified::Infrastructure(error.to_string()),
        };
    }
    let text = String::from_utf8_lossy(&run.stderr);
    let last = text
        .lines()
        .map(str::trim_end)
        .rfind(|line| !line.is_empty())
        .unwrap_or("");
    let fatal = |needles: &[&str]| {
        last.starts_with("fatal: ") && needles.iter().any(|needle| last.ends_with(needle))
    };
    if fatal(&["No space left on device", "Disk quota exceeded"]) {
        return Classified::Infrastructure(stderr);
    }
    let out_of_memory =
        last.starts_with("fatal: Out of memory") || last.starts_with("fatal: mmap failed");
    if out_of_memory || fatal(&["Cannot allocate memory", "File too large"]) {
        return Classified::Resource(stderr);
    }
    Classified::FsckFailed(format!("{}; {stderr}", run.status))
}

/// Parse `pack\t<checksum>` and locate the files `index-pack` wrote.
fn indexed_pack(stdout: &[u8], quarantine: &Path, format: ObjectFormat) -> Result<IndexedPack> {
    let unexpected = || {
        QuorumError::Io(format!(
            "index-pack printed unexpected output {:?}",
            String::from_utf8_lossy(stdout)
        ))
    };
    let text = std::str::from_utf8(stdout).map_err(|_| unexpected())?;
    let checksum = text
        .strip_prefix("pack\t")
        .and_then(|rest| rest.strip_suffix('\n'))
        .ok_or_else(unexpected)?;
    let hex_len = match format {
        ObjectFormat::Sha1 => 40,
        ObjectFormat::Sha256 => 64,
    };
    if checksum.len() != hex_len || validate_sha(checksum).is_err() {
        return Err(unexpected());
    }
    let base = quarantine.join("pack").join(format!("pack-{checksum}"));
    let file = |ext: &str| base.with_extension(ext);
    let is_file = |path: &Path| {
        std::fs::symlink_metadata(path)
            .map(|meta| meta.file_type().is_file())
            .unwrap_or(false)
    };
    let (pack, idx, rev) = (file("pack"), file("idx"), file("rev"));
    for path in [&pack, &idx] {
        if !is_file(path) {
            return Err(QuorumError::Io(format!(
                "index-pack reported success but {} is missing",
                path.display()
            )));
        }
    }
    let rev = is_file(&rev).then_some(rev);
    Ok(IndexedPack {
        pack,
        idx,
        rev,
        checksum: checksum.to_string(),
    })
}

/// Create `objects/quorum-quarantine` (mode 0700) or accept an existing real
/// directory; a symlink or non-directory is refused.
fn ensure_quarantine_root(repo: &Path, root: &Path) -> Result<()> {
    let objects = repo.join("objects");
    for (dir, create) in [(&objects, false), (&root.to_path_buf(), true)] {
        if create {
            match std::fs::DirBuilder::new().mode(0o700).create(dir) {
                Ok(()) => {}
                Err(error) if error.kind() == ErrorKind::AlreadyExists => {}
                Err(error) => return Err(io("create", dir, error)),
            }
        }
        let meta = std::fs::symlink_metadata(dir).map_err(|error| io("inspect", dir, error))?;
        if !meta.file_type().is_dir() {
            return Err(QuorumError::Io(format!(
                "{} must be a directory, not a file or symlink",
                dir.display()
            )));
        }
    }
    Ok(())
}

/// Create one directory, mode 0700; an existing entry is refused.
fn create_dir(path: &Path) -> Result<()> {
    std::fs::DirBuilder::new()
        .mode(0o700)
        .create(path)
        .map_err(|error| io("create", path, error))
}

/// Remove a directory tree without following symlinks.
fn remove_dir(path: &Path) -> Result<()> {
    std::fs::remove_dir_all(path).map_err(|error| io("remove", path, error))
}

fn io(what: &str, path: &Path, error: std::io::Error) -> QuorumError {
    QuorumError::Io(format!("{what} {}: {error}", path.display()))
}

/// Trimmed, lossy, and at most [`DETAIL_LIMIT`] bytes of git output.
fn bounded(bytes: &[u8]) -> String {
    let text = String::from_utf8_lossy(bytes);
    let text = text.trim();
    if text.len() <= DETAIL_LIMIT {
        return text.to_string();
    }
    let mut end = DETAIL_LIMIT;
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}…", &text[..end])
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::process::ExitStatusExt;
    use std::process::ExitStatus;

    fn run(code: i32, stdout: &[u8], stderr: &str, killed: Option<&str>) -> ImportRun {
        ImportRun {
            status: ExitStatus::from_raw(code),
            stdout: stdout.to_vec(),
            stderr: stderr.as_bytes().to_vec(),
            killed: killed.map(str::to_string),
        }
    }

    fn kind(classified: Classified) -> &'static str {
        match classified {
            Classified::Indexed(_) => "indexed",
            Classified::FsckFailed(_) => "fsck-failed",
            Classified::Resource(_) => "resource",
            Classified::Infrastructure(_) => "infrastructure",
        }
    }

    #[test]
    fn classification_of_failed_runs() {
        let dir = Path::new("/nonexistent/q");
        let exit = |code: i32| code << 8;
        let cases = [
            (run(9, b"", "", None), "resource"),
            (run(exit(128), b"", "", Some("timed out")), "resource"),
            (
                run(exit(128), b"", "fatal: Out of memory, malloc failed (tried to allocate 1 bytes)", None),
                "resource",
            ),
            (
                run(exit(128), b"", "fatal: unable to write file: File too large", None),
                "resource",
            ),
            (
                run(exit(128), b"", "fatal: unable to write file: No space left on device", None),
                "infrastructure",
            ),
            (
                run(exit(128), b"", "fatal: write error: Disk quota exceeded", None),
                "infrastructure",
            ),
            (
                run(
                    exit(128),
                    b"",
                    "error: object 1234: gitmodulesUrl: disallowed submodule url: x: No space left on device\n\
                     fatal: fsck error in packed object",
                    None,
                ),
                "fsck-failed",
            ),
            // A .gitmodules URL with an embedded newline forges whole
            // `fatal:` lines inside the quoted fsck error; only git's
            // terminating die (the last non-empty line) classifies.
            (
                run(
                    exit(128),
                    b"",
                    "error: object 1234: gitmodulesUrl: disallowed submodule url: x\n\
                     fatal: unable to write file: No space left on device\n\
                     fatal: fsck error in packed object\n\n",
                    None,
                ),
                "fsck-failed",
            ),
            (
                run(
                    exit(128),
                    b"",
                    "error: object 1234: gitmodulesUrl: disallowed submodule url: x\n\
                     fatal: Out of memory, malloc failed (tried to allocate 1 bytes)\n\
                     fatal: write error: Disk quota exceeded\n\
                     fatal: unable to write file: File too large\n\
                     fatal: fsck error in packed object",
                    None,
                ),
                "fsck-failed",
            ),
            // Trailing blank lines do not hide git's real terminating die.
            (
                run(exit(128), b"", "error: x\nfatal: write error: No space left on device\n\n", None),
                "infrastructure",
            ),
            (
                run(exit(128), b"", "fatal: pack has 1 unresolved delta", None),
                "fsck-failed",
            ),
            // Success whose output names no pack files is not an index.
            (run(0, b"pack\tnot-a-sha\n", "", None), "infrastructure"),
            (
                run(0, format!("pack\t{}\n", "a".repeat(40)).as_bytes(), "", None),
                "infrastructure",
            ),
        ];
        for (run, expected) in cases {
            assert_eq!(
                kind(classify(&run, dir, ObjectFormat::Sha1)),
                expected,
                "{run:?}"
            );
        }
    }

    #[test]
    fn run_ids_name_one_directory() {
        for good in ["1", "run-42", "a_B-9", &"x".repeat(RUN_ID_MAX)] {
            validate_run_id(good).unwrap();
        }
        for bad in [
            "",
            ".",
            "..",
            "a/b",
            "a b",
            "a:b",
            &"x".repeat(RUN_ID_MAX + 1),
        ] {
            assert!(validate_run_id(bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn details_are_bounded_on_a_char_boundary() {
        let long = "é".repeat(DETAIL_LIMIT);
        let detail = bounded(long.as_bytes());
        assert!(detail.len() <= DETAIL_LIMIT + "…".len());
        assert!(detail.ends_with('…'));
    }
}

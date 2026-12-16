//! Read-only workspace export (technical spec, "Read-only roles get no
//! `.git`", "Extraction", "Bounds"; implementation plan §13).
//!
//! [`Workspace::export_tree`] builds a read-only role's workspace: the tree of
//! one frozen commit of the private repository, with no `.git`, refs, or
//! objects. `git archive --worktree-attributes --format=tar` runs through the
//! hardened local profile ([`LocalGit::command`]: no repository-external
//! configuration, the empty tree as the attribute source, every signature
//! program `false`), so the tree is exported verbatim: no `export-ignore`,
//! `export-subst`, or `eol` attribute applies and no program runs.
//!
//! The stream goes into a Rust tar extractor, never the system `tar`. It
//! works relative to a descriptor of `<worktree_base>/.staging/<name>`:
//!
//! - every parent component is opened with `openat(O_NOFOLLOW | O_DIRECTORY)`,
//!   and every directory, file, and symlink is created with `mkdirat`,
//!   `openat(O_CREAT | O_EXCL | O_NOFOLLOW)`, or `symlinkat`, so nothing is
//!   written through a symlink and symlink targets are never resolved;
//! - an entry is refused, with [`ExportFailure::UnsafePath`] naming its path,
//!   for an absolute path, a `.`, `..`, or `.git` (any case) component, a
//!   parent that is a symlink, not a directory, or missing, a name that
//!   already exists (which is how a case-folding collision such as an `A`
//!   symlink plus an `a/pwn` file surfaces on a case-insensitive filesystem),
//!   or an entry type other than file, directory, or symlink (hardlinks,
//!   devices, FIFOs, and every other type), and for a malformed header.
//!
//! The archive stream is bounded by the caller's `max_export_bytes`
//! ([`ExportFailure::TooLarge`]) and the process by [`EXPORT_TIMEOUT`]
//! ([`ExportFailure::Timeout`], the one retryable class). `git archive` runs
//! in its own process group, which is killed on every exit path. The result
//! is handed over with the no-replace rename; any failure deletes the staging
//! entry, and a pre-existing target is never replaced.

use std::collections::HashMap;
use std::ffi::CString;
use std::io::{ErrorKind, Read};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt};
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{mpsc, Arc};
use std::time::Duration;

use super::{ensure_reserved_dir, rename_noreplace, Workspace, STAGING_DIR_NAME};
use crate::error::{ExportFailure, QuorumError, Result};
use crate::git::{validate_sha, GitCommand};
use crate::private_repo::{PrivateRepo, OUTPUT_LIMIT};

/// Timeout of one export process (the planner view's bound).
pub const EXPORT_TIMEOUT: Duration = Duration::from_secs(30);

/// Test seam for [`Workspace::export_tree_with`]. Production callers use
/// [`Workspace::export_tree`], which is [`ExportSeam::default`].
#[doc(hidden)]
#[derive(Clone, Copy, Debug)]
pub struct ExportSeam {
    /// The process timeout; [`EXPORT_TIMEOUT`] in production.
    pub timeout: Duration,
    /// Emulate a case-insensitive, case-preserving filesystem on one that is
    /// case-sensitive: a component that equals an entry the extractor already
    /// created in the same directory, ignoring ASCII case, is replaced by that
    /// entry's name before the real `openat`/`mkdirat`/`symlinkat` runs, as a
    /// case-folding filesystem's lookup would. The refusal itself is the
    /// production code path. `false` in production.
    pub fold_case: bool,
}

impl Default for ExportSeam {
    fn default() -> Self {
        ExportSeam {
            timeout: EXPORT_TIMEOUT,
            fold_case: false,
        }
    }
}

impl Workspace {
    /// Export the tree of commit `sha` of `repo` into
    /// `<worktree_base>/.staging/<name>` and rename it, without replacing
    /// anything, to `<worktree_base>/<name>`; returns that path (see the
    /// module documentation). Invalid input is exit 2. An oversized stream,
    /// a refused entry, and a timeout are [`QuorumError::Export`]; every
    /// other failure, including an existing target or a `sha` that is not a
    /// commit, is [`QuorumError::Io`]. No failure leaves a staging entry.
    pub fn export_tree(
        repo: &PrivateRepo,
        worktree_base: &Path,
        name: &str,
        sha: &str,
        max_export_bytes: u64,
    ) -> Result<PathBuf> {
        Self::export_tree_with(
            repo,
            worktree_base,
            name,
            sha,
            max_export_bytes,
            ExportSeam::default(),
        )
    }

    /// [`Workspace::export_tree`] with a test seam.
    #[doc(hidden)]
    pub fn export_tree_with(
        repo: &PrivateRepo,
        worktree_base: &Path,
        name: &str,
        sha: &str,
        max_export_bytes: u64,
        seam: ExportSeam,
    ) -> Result<PathBuf> {
        if name.is_empty() || name.starts_with('.') || name.contains(['/', '\0']) {
            return Err(QuorumError::BadInput(format!(
                "invalid workspace name {name:?}"
            )));
        }
        for (what, path) in [
            ("worktree_base", worktree_base),
            ("private repository path", repo.path()),
        ] {
            if !path.is_absolute() {
                return Err(QuorumError::BadInput(format!(
                    "{what} {} must be absolute",
                    path.display()
                )));
            }
        }
        validate_sha(sha)?;
        if max_export_bytes == 0 {
            return Err(QuorumError::BadInput(
                "max_export_bytes must be positive".into(),
            ));
        }
        let staging = worktree_base.join(STAGING_DIR_NAME);
        ensure_reserved_dir(&staging)?;
        let stage = staging.join(name);
        std::fs::DirBuilder::new()
            .mode(0o755)
            .create(&stage)
            .map_err(|error| {
                QuorumError::Io(format!("create staging entry {}: {error}", stage.display()))
            })?;
        let destination = worktree_base.join(name);
        let exported = export_into(repo, sha, &stage, max_export_bytes, seam).and_then(|()| {
            rename_noreplace(&stage, &destination).map_err(|error| {
                let what = if error.kind() == ErrorKind::AlreadyExists {
                    "already exists; refusing to replace it".to_string()
                } else {
                    error.to_string()
                };
                QuorumError::Io(format!(
                    "rename exported tree {} to {}: target {what}",
                    stage.display(),
                    destination.display()
                ))
            })
        });
        match exported {
            Ok(()) => Ok(destination),
            Err(error) => match std::fs::remove_dir_all(&stage) {
                Ok(()) => Err(error),
                Err(cleanup) => Err(QuorumError::Io(format!(
                    "{error}; removing staging entry {} also failed: {cleanup}",
                    stage.display()
                ))),
            },
        }
    }
}

/// Extract a tar stream into the existing directory `dir` with the export
/// extractor and bound (test seam for hand-built streams).
#[doc(hidden)]
pub fn extract_into(dir: &Path, reader: impl Read, max_bytes: u64, fold_case: bool) -> Result<()> {
    let root = open_root(dir)?;
    extract(reader, root.as_raw_fd(), max_bytes, fold_case).map_err(ExtractError::into_error)
}

/// Check that `sha` is a commit, then stream its archive into `stage`, all
/// under the manager mutex.
fn export_into(
    repo: &PrivateRepo,
    sha: &str,
    stage: &Path,
    max_bytes: u64,
    seam: ExportSeam,
) -> Result<()> {
    let root = open_root(stage)?;
    let guard = repo.guard();
    match repo.resolve_locked(&guard, &format!("{sha}^{{commit}}"))? {
        Some(commit) if commit == sha => {}
        _ => {
            return Err(QuorumError::Io(format!(
                "export: {sha} is not a commit in the private repository"
            )))
        }
    }
    // `archive` always carries `--worktree-attributes` (`repo_command`).
    let command = repo.git.command("archive").arg("--format=tar").sha(sha)?;
    let streamed = stream(command, root.as_raw_fd(), max_bytes, seam);
    drop(guard);
    streamed
}

/// Open the extraction root without following a symlink.
fn open_root(dir: &Path) -> Result<std::fs::File> {
    std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC)
        .open(dir)
        .map_err(|error| QuorumError::Io(format!("open export root {}: {error}", dir.display())))
}

/// Run `command` in its own process group with stdout feeding the extractor.
/// A watchdog kills the group at `seam.timeout`; the group is killed again
/// before the leader is reaped, so no child outlives the export.
fn stream(command: GitCommand, root: RawFd, max_bytes: u64, seam: ExportSeam) -> Result<()> {
    let mut command = command.into_command();
    command
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .process_group(0);
    let mut child = command
        .spawn()
        .map_err(|error| QuorumError::Io(format!("spawn git archive: {error}")))?;
    let pgid = child.id() as libc::pid_t;
    let kill_group = move || {
        // SAFETY: the leader is unreaped until after the last call, so `pgid`
        // still names its group.
        unsafe { libc::kill(-pgid, libc::SIGKILL) };
    };
    let stderr = child.stderr.take().map(|pipe| {
        std::thread::spawn(move || {
            let mut buf = Vec::new();
            let _ = pipe.take(OUTPUT_LIMIT as u64).read_to_end(&mut buf);
            buf
        })
    });
    let stdout = child.stdout.take();
    let timed_out = Arc::new(AtomicBool::new(false));
    let (stop, stopped) = mpsc::channel::<()>();
    let watchdog = {
        let timed_out = timed_out.clone();
        std::thread::spawn(move || {
            if let Err(mpsc::RecvTimeoutError::Timeout) = stopped.recv_timeout(seam.timeout) {
                timed_out.store(true, Ordering::SeqCst);
                kill_group();
            }
        })
    };
    let extracted = match stdout {
        Some(stdout) => extract(stdout, root, max_bytes, seam.fold_case),
        None => Err(ExtractError::Io("git archive has no stdout pipe".into())),
    };
    if matches!(
        extracted,
        Err(ExtractError::Unsafe(_) | ExtractError::TooLarge(_))
    ) {
        kill_group();
    }
    // Wait for the leader to exit, bounded by the watchdog, without reaping
    // it.
    let mut wait_error = None;
    while !timed_out.load(Ordering::SeqCst) {
        match exited_unreaped(pgid) {
            Ok(true) => break,
            Ok(false) => std::thread::sleep(Duration::from_millis(5)),
            Err(error) => {
                wait_error = Some(error);
                break;
            }
        }
    }
    drop(stop);
    let _ = watchdog.join();
    kill_group();
    let status = child.wait();
    let stderr = stderr
        .and_then(|reader| reader.join().ok())
        .unwrap_or_default();

    if timed_out.load(Ordering::SeqCst) {
        return Err(QuorumError::Export {
            failure: ExportFailure::Timeout,
            detail: format!(
                "git archive timed out after {}s",
                seam.timeout.as_secs_f64()
            ),
        });
    }
    match extracted {
        Err(error @ (ExtractError::Unsafe(_) | ExtractError::TooLarge(_))) => {
            return Err(error.into_error())
        }
        Err(error) => {
            if let Ok(status) = &status {
                if !status.success() {
                    return Err(git_failed(status, &stderr));
                }
            }
            return Err(error.into_error());
        }
        Ok(()) => {}
    }
    if let Some(error) = wait_error {
        return Err(QuorumError::Io(format!("wait git archive: {error}")));
    }
    let status = status.map_err(|error| QuorumError::Io(format!("wait git archive: {error}")))?;
    if !status.success() {
        return Err(git_failed(&status, &stderr));
    }
    Ok(())
}

fn git_failed(status: &std::process::ExitStatus, stderr: &[u8]) -> QuorumError {
    QuorumError::Io(format!(
        "git archive failed ({status}): {}",
        String::from_utf8_lossy(stderr).trim()
    ))
}

/// Whether `pid` has exited, without reaping it.
fn exited_unreaped(pid: libc::pid_t) -> std::io::Result<bool> {
    // SAFETY: a zeroed siginfo_t is a valid out-parameter for waitid.
    let mut info: libc::siginfo_t = unsafe { std::mem::zeroed() };
    // SAFETY: `info` outlives the call, which writes only into it.
    let rc = unsafe {
        libc::waitid(
            libc::P_PID,
            pid as libc::id_t,
            &mut info,
            libc::WEXITED | libc::WNOHANG | libc::WNOWAIT,
        )
    };
    if rc != 0 {
        return Err(std::io::Error::last_os_error());
    }
    // SAFETY: waitid filled (or left zeroed) the struct; si_pid reads it.
    Ok(unsafe { info.si_pid() } != 0)
}

const BLOCK: usize = 512;
/// Bound on one pax extended header's body.
const PAX_LIMIT: u64 = 1 << 20;

#[derive(Debug)]
enum ExtractError {
    /// A refused entry or malformed header; the message names the path.
    Unsafe(String),
    /// The stream exceeded the byte bound.
    TooLarge(u64),
    /// The stream ended before the end-of-archive marker.
    Truncated,
    /// Reading the stream or writing the tree failed.
    Io(String),
}

impl ExtractError {
    fn into_error(self) -> QuorumError {
        match self {
            ExtractError::Unsafe(detail) => QuorumError::Export {
                failure: ExportFailure::UnsafePath,
                detail,
            },
            ExtractError::TooLarge(max) => QuorumError::Export {
                failure: ExportFailure::TooLarge,
                detail: format!("archive stream exceeded {max} bytes"),
            },
            ExtractError::Truncated => {
                QuorumError::Io("export archive ended before its end-of-archive marker".into())
            }
            ExtractError::Io(detail) => QuorumError::Io(format!("export: {detail}")),
        }
    }
}

/// A reader that fails once more than `max` bytes have been read.
struct Bounded<R> {
    inner: R,
    read: u64,
    max: u64,
    exceeded: bool,
}

impl<R: Read> Read for Bounded<R> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        if self.exceeded {
            return Err(std::io::Error::other("export byte bound exceeded"));
        }
        // One byte past the bound is enough to detect it.
        let allow = (self.max - self.read).saturating_add(1);
        let cap = usize::try_from(allow).map_or(buf.len(), |allow| allow.min(buf.len()));
        let n = self.inner.read(&mut buf[..cap])?;
        self.read += n as u64;
        if self.read > self.max {
            self.exceeded = true;
            return Err(std::io::Error::other("export byte bound exceeded"));
        }
        Ok(n)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    File { executable: bool },
    Directory,
    Symlink,
}

/// Overrides from pax extended headers for the next entry.
#[derive(Default)]
struct Pax {
    path: Option<Vec<u8>>,
    linkpath: Option<Vec<u8>>,
    size: Option<u64>,
}

/// (actual parent path, lowercased name) to the actual name created there.
type FoldTable = HashMap<(Vec<u8>, Vec<u8>), Vec<u8>>;

struct Extractor<R> {
    src: Bounded<R>,
    root: RawFd,
    /// The [`ExportSeam::fold_case`] table: (actual parent path, lowercased
    /// name) to the actual name created there.
    fold: Option<FoldTable>,
}

fn extract<R: Read>(
    reader: R,
    root: RawFd,
    max_bytes: u64,
    fold_case: bool,
) -> std::result::Result<(), ExtractError> {
    let mut extractor = Extractor {
        src: Bounded {
            inner: reader,
            read: 0,
            max: max_bytes,
            exceeded: false,
        },
        root,
        fold: fold_case.then(HashMap::new),
    };
    extractor.run()
}

fn shown(path: &[u8]) -> String {
    format!("{:?}", String::from_utf8_lossy(path))
}

fn unsafe_entry(path: &[u8], why: &str) -> ExtractError {
    ExtractError::Unsafe(format!("refused archive entry {}: {why}", shown(path)))
}

/// Bytes up to the first NUL.
fn field(bytes: &[u8]) -> &[u8] {
    let end = bytes.iter().position(|&b| b == 0).unwrap_or(bytes.len());
    &bytes[..end]
}

/// A tar octal number field.
fn octal(bytes: &[u8]) -> std::result::Result<u64, ExtractError> {
    let malformed = || ExtractError::Unsafe("malformed tar header: bad number field".into());
    if bytes.first().is_some_and(|b| b & 0x80 != 0) {
        return Err(malformed());
    }
    let digits = field(bytes);
    let digits = digits
        .iter()
        .position(|&b| b != b' ')
        .map_or(&[][..], |start| &digits[start..]);
    let end = digits
        .iter()
        .position(|&b| b == b' ')
        .unwrap_or(digits.len());
    if digits[end..].iter().any(|&b| b != b' ') {
        return Err(malformed());
    }
    let mut value: u64 = 0;
    for &b in &digits[..end] {
        if !(b'0'..=b'7').contains(&b) {
            return Err(malformed());
        }
        value = value
            .checked_mul(8)
            .and_then(|v| v.checked_add(u64::from(b - b'0')))
            .ok_or_else(malformed)?;
    }
    Ok(value)
}

fn padding(size: u64) -> u64 {
    (BLOCK as u64 - size % BLOCK as u64) % BLOCK as u64
}

/// The components of a safe relative entry path.
fn components(path: &[u8]) -> std::result::Result<Vec<&[u8]>, ExtractError> {
    if path.contains(&0) {
        return Err(unsafe_entry(path, "path contains NUL"));
    }
    if path.first() == Some(&b'/') {
        return Err(unsafe_entry(path, "absolute path"));
    }
    let parts: Vec<&[u8]> = path
        .split(|&b| b == b'/')
        .filter(|part| !part.is_empty())
        .collect();
    if parts.is_empty() {
        return Err(unsafe_entry(path, "empty path"));
    }
    for part in &parts {
        if *part == b"." || *part == b".." {
            return Err(unsafe_entry(path, "`.` or `..` component"));
        }
        if part.eq_ignore_ascii_case(b".git") {
            return Err(unsafe_entry(path, "`.git` component"));
        }
    }
    Ok(parts)
}

fn cstring(bytes: &[u8]) -> CString {
    CString::new(bytes).expect("entry names and targets are checked for NUL")
}

impl<R: Read> Extractor<R> {
    fn map_read(&self, error: std::io::Error) -> ExtractError {
        if self.src.exceeded {
            ExtractError::TooLarge(self.src.max)
        } else if error.kind() == ErrorKind::UnexpectedEof {
            ExtractError::Truncated
        } else {
            ExtractError::Io(format!("read archive stream: {error}"))
        }
    }

    fn read_exact(&mut self, buf: &mut [u8]) -> std::result::Result<(), ExtractError> {
        self.src
            .read_exact(buf)
            .map_err(|error| self.map_read(error))
    }

    /// Copy exactly `size` bytes, then the block padding, into `sink`.
    fn copy(
        &mut self,
        size: u64,
        sink: &mut impl std::io::Write,
    ) -> std::result::Result<(), ExtractError> {
        let copied = std::io::copy(&mut (&mut self.src).take(size), sink).map_err(|error| {
            if self.src.exceeded {
                ExtractError::TooLarge(self.src.max)
            } else {
                ExtractError::Io(format!("copy archive entry: {error}"))
            }
        })?;
        if copied != size {
            return Err(ExtractError::Truncated);
        }
        let pad = padding(size);
        let skipped = std::io::copy(&mut (&mut self.src).take(pad), &mut std::io::sink())
            .map_err(|error| self.map_read(error))?;
        if skipped != pad {
            return Err(ExtractError::Truncated);
        }
        Ok(())
    }

    fn run(&mut self) -> std::result::Result<(), ExtractError> {
        let mut pax = Pax::default();
        loop {
            let mut header = [0u8; BLOCK];
            self.read_exact(&mut header)?;
            if header.iter().all(|&b| b == 0) {
                return self.finish(&pax);
            }
            let stored = octal(&header[148..156])?;
            let computed: u64 = header
                .iter()
                .enumerate()
                .map(|(i, &b)| u64::from(if (148..156).contains(&i) { b' ' } else { b }))
                .sum();
            if stored != computed {
                return Err(ExtractError::Unsafe(
                    "malformed tar header: checksum mismatch".into(),
                ));
            }
            let typeflag = header[156];
            let size = match pax.size.take() {
                Some(size) => size,
                None => octal(&header[124..136])?,
            };
            match typeflag {
                b'x' => {
                    let body = self.pax_body(size)?;
                    parse_pax(&body, &mut pax)?;
                    continue;
                }
                b'g' => {
                    self.copy(size, &mut std::io::sink())?;
                    continue;
                }
                _ => {}
            }
            let path = match pax.path.take() {
                Some(path) => path,
                None => ustar_path(&header),
            };
            let link = match pax.linkpath.take() {
                Some(link) => link,
                None => field(&header[157..257]).to_vec(),
            };
            let kind = match typeflag {
                b'0' | 0 => Kind::File {
                    executable: octal(&header[100..108])? & 0o111 != 0,
                },
                b'5' => Kind::Directory,
                b'2' => Kind::Symlink,
                b'1' => return Err(unsafe_entry(&path, "hardlink entry")),
                b'3' | b'4' => return Err(unsafe_entry(&path, "device entry")),
                b'6' => return Err(unsafe_entry(&path, "FIFO entry")),
                other => {
                    return Err(unsafe_entry(
                        &path,
                        &format!("unsupported entry type {:?}", other as char),
                    ))
                }
            };
            let parts = components(&path)?;
            if !matches!(kind, Kind::File { .. }) && size != 0 {
                return Err(unsafe_entry(&path, "non-file entry carries data"));
            }
            self.create(&path, &parts, kind, &link, size)?;
        }
    }

    /// After the first zero block: a second zero block, then padding to the
    /// end of the stream, which still counts toward the bound.
    fn finish(&mut self, pax: &Pax) -> std::result::Result<(), ExtractError> {
        if pax.path.is_some() || pax.linkpath.is_some() || pax.size.is_some() {
            return Err(ExtractError::Unsafe(
                "malformed tar stream: extended header with no entry".into(),
            ));
        }
        let mut second = [0u8; BLOCK];
        self.read_exact(&mut second)?;
        if second.iter().any(|&b| b != 0) {
            return Err(ExtractError::Unsafe(
                "malformed tar stream: incomplete end-of-archive marker".into(),
            ));
        }
        std::io::copy(&mut self.src, &mut std::io::sink()).map_err(|error| self.map_read(error))?;
        Ok(())
    }

    fn pax_body(&mut self, size: u64) -> std::result::Result<Vec<u8>, ExtractError> {
        if size > PAX_LIMIT {
            return Err(ExtractError::Unsafe(format!(
                "malformed tar stream: pax header of {size} bytes"
            )));
        }
        let mut body = Vec::with_capacity(size as usize);
        self.copy(size, &mut body)?;
        Ok(body)
    }

    /// The component names to use on disk: the entry's own, or under the
    /// [`ExportSeam::fold_case`] seam, the case-insensitive match created
    /// earlier in the same directory.
    fn resolve(&self, parts: &[&[u8]]) -> Vec<Vec<u8>> {
        let mut out: Vec<Vec<u8>> = Vec::with_capacity(parts.len());
        for part in parts {
            let actual = self
                .fold
                .as_ref()
                .and_then(|fold| fold.get(&(out.join(&b'/'), part.to_ascii_lowercase())))
                .cloned()
                .unwrap_or_else(|| part.to_vec());
            out.push(actual);
        }
        out
    }

    fn create(
        &mut self,
        path: &[u8],
        parts: &[&[u8]],
        kind: Kind,
        link: &[u8],
        size: u64,
    ) -> std::result::Result<(), ExtractError> {
        let resolved = self.resolve(parts);
        let (name, parents) = resolved.split_last().expect("components are non-empty");
        let mut dir: Option<OwnedFd> = None;
        for parent in parents {
            let at = dir.as_ref().map_or(self.root, |fd| fd.as_raw_fd());
            let parent = cstring(parent);
            // SAFETY: `parent` is NUL-terminated and outlives the call.
            let fd = unsafe {
                libc::openat(
                    at,
                    parent.as_ptr(),
                    libc::O_RDONLY | libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC,
                )
            };
            if fd < 0 {
                let error = std::io::Error::last_os_error();
                return Err(match error.raw_os_error() {
                    Some(libc::ELOOP | libc::ENOTDIR | libc::ENOENT) => {
                        unsafe_entry(path, "a parent is a symlink, not a directory, or missing")
                    }
                    _ => ExtractError::Io(format!("open parent of {}: {error}", shown(path))),
                });
            }
            // SAFETY: `fd` is a fresh descriptor owned by nothing else.
            dir = Some(unsafe { OwnedFd::from_raw_fd(fd) });
        }
        let at = dir.as_ref().map_or(self.root, |fd| fd.as_raw_fd());
        let cname = cstring(name);
        let collision = |error: std::io::Error| match error.raw_os_error() {
            Some(libc::EEXIST | libc::ELOOP | libc::ENOTDIR) => {
                unsafe_entry(path, "collides with an existing entry")
            }
            _ => ExtractError::Io(format!("create {}: {error}", shown(path))),
        };
        match kind {
            Kind::Directory => {
                // SAFETY: `cname` is NUL-terminated and outlives the call.
                if unsafe { libc::mkdirat(at, cname.as_ptr(), 0o755) } != 0 {
                    return Err(collision(std::io::Error::last_os_error()));
                }
            }
            Kind::Symlink => {
                if link.is_empty() || link.contains(&0) {
                    return Err(unsafe_entry(path, "empty or NUL symlink target"));
                }
                let target = cstring(link);
                // SAFETY: both strings are NUL-terminated and outlive the call.
                if unsafe { libc::symlinkat(target.as_ptr(), at, cname.as_ptr()) } != 0 {
                    return Err(collision(std::io::Error::last_os_error()));
                }
            }
            Kind::File { executable } => {
                let mode: libc::c_uint = if executable { 0o755 } else { 0o644 };
                // SAFETY: `cname` is NUL-terminated and outlives the call.
                let fd = unsafe {
                    libc::openat(
                        at,
                        cname.as_ptr(),
                        libc::O_WRONLY
                            | libc::O_CREAT
                            | libc::O_EXCL
                            | libc::O_NOFOLLOW
                            | libc::O_CLOEXEC,
                        mode,
                    )
                };
                if fd < 0 {
                    return Err(collision(std::io::Error::last_os_error()));
                }
                // SAFETY: `fd` is a fresh descriptor owned by nothing else.
                let mut file = std::fs::File::from(unsafe { OwnedFd::from_raw_fd(fd) });
                self.copy(size, &mut file)?;
            }
        }
        if let Some(fold) = self.fold.as_mut() {
            fold.insert(
                (parents.join(&b'/'), name.to_ascii_lowercase()),
                name.clone(),
            );
        }
        Ok(())
    }
}

/// `prefix/name` of a POSIX ustar header, or `name` alone.
fn ustar_path(header: &[u8; BLOCK]) -> Vec<u8> {
    let name = field(&header[0..100]);
    let prefix = field(&header[345..500]);
    if &header[257..263] == b"ustar\0" && !prefix.is_empty() {
        let mut path = prefix.to_vec();
        path.push(b'/');
        path.extend_from_slice(name);
        path
    } else {
        name.to_vec()
    }
}

/// Parse `<len> <key>=<value>\n` records; `path`, `linkpath`, and `size`
/// apply to the next entry, other keys are ignored.
fn parse_pax(body: &[u8], pax: &mut Pax) -> std::result::Result<(), ExtractError> {
    let malformed = || ExtractError::Unsafe("malformed tar stream: bad pax record".into());
    let mut rest = body;
    while !rest.is_empty() {
        let space = rest.iter().position(|&b| b == b' ').ok_or_else(malformed)?;
        let len: usize = std::str::from_utf8(&rest[..space])
            .ok()
            .and_then(|len| len.parse().ok())
            .ok_or_else(malformed)?;
        if len <= space + 1 || len > rest.len() || rest[len - 1] != b'\n' {
            return Err(malformed());
        }
        let record = &rest[space + 1..len - 1];
        let eq = record
            .iter()
            .position(|&b| b == b'=')
            .ok_or_else(malformed)?;
        let (key, value) = (&record[..eq], &record[eq + 1..]);
        match key {
            b"path" => pax.path = Some(value.to_vec()),
            b"linkpath" => pax.linkpath = Some(value.to_vec()),
            b"size" => {
                pax.size = Some(
                    std::str::from_utf8(value)
                        .ok()
                        .and_then(|size| size.parse().ok())
                        .ok_or_else(malformed)?,
                )
            }
            _ => {}
        }
        rest = &rest[len..];
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn octal_fields() {
        assert_eq!(octal(b"0000644\0").unwrap(), 0o644);
        assert_eq!(octal(b"  123 \0").unwrap(), 0o123);
        assert_eq!(octal(b"\0\0\0").unwrap(), 0);
        assert!(octal(b"0009\0").is_err());
        assert!(octal(&[0x80, 0, 0, 1]).is_err());
    }

    #[test]
    fn path_components() {
        assert_eq!(components(b"a/b/").unwrap(), vec![&b"a"[..], b"b"]);
        for bad in [
            &b"/etc/passwd"[..],
            b"a/../b",
            b"..",
            b"./a",
            b".git/config",
            b"sub/.GIT",
            b"",
            b"/",
        ] {
            assert!(
                matches!(components(bad), Err(ExtractError::Unsafe(_))),
                "{bad:?}"
            );
        }
    }

    #[test]
    fn pax_records() {
        let mut pax = Pax::default();
        parse_pax(b"13 path=a/bc\n11 size=42\n15 comment=xyz\n", &mut pax).unwrap();
        assert_eq!(pax.path.as_deref(), Some(&b"a/bc"[..]));
        assert_eq!(pax.size, Some(42));
        assert!(parse_pax(b"99 path=x\n", &mut Pax::default()).is_err());
        assert!(parse_pax(b"9 pathx\n", &mut Pax::default()).is_err());
    }

    #[test]
    fn bounded_reader_detects_the_byte_past_the_bound() {
        let mut exact = Bounded {
            inner: &[0u8; 8][..],
            read: 0,
            max: 8,
            exceeded: false,
        };
        let mut sink = Vec::new();
        assert!(exact.read_to_end(&mut sink).is_ok());
        let mut over = Bounded {
            inner: &[0u8; 9][..],
            read: 0,
            max: 8,
            exceeded: false,
        };
        assert!(over.read_to_end(&mut Vec::new()).is_err());
        assert!(over.exceeded);
    }
}

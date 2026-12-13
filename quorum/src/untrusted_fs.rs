//! Read, copy, and remove paths that a run can write.
//!
//! A run controls everything beneath its workspace, session directory, outbox,
//! and provider invocation home. It can replace any entry there with a
//! symbolic link, a hard link to a file outside, a FIFO, a sparse or growing
//! file, or a directory whose permissions it has stripped. The daemon reaches
//! such paths only through this module:
//!
//! - [`open_regular_beneath`] resolves a relative path beneath a directory
//!   descriptor the daemon already holds, one component at a time, with
//!   `O_NOFOLLOW`. It accepts only a regular file with one link and a size
//!   within the caller's cap, and the cap is enforced again on the bytes read.
//! - [`copy_capped_to_private`] copies such a file into daemon storage through
//!   an `O_EXCL` temp file with mode `0600` that is `fsync`ed and renamed into
//!   place, so a refused or over-cap source leaves nothing behind.
//! - [`remove_tree`] restores owner permissions on real directories through
//!   no-follow descriptors, never through a symbolic link, and then removes
//!   the tree without following links.
//!
//! Errors are `std::io::Error`s whose messages name the refusal; they never
//! carry file contents.

use std::ffi::{CStr, CString};
use std::fs::File;
use std::io::{self, Read as _, Write};
use std::mem::MaybeUninit;
use std::os::fd::{AsRawFd as _, BorrowedFd, FromRawFd as _, OwnedFd, RawFd};
use std::os::unix::ffi::OsStrExt as _;
use std::path::{Component, Path};
use std::sync::atomic::{AtomicU64, Ordering};

/// Owner `rwx`, restored on real directories before removal.
const OWNER_RWX: libc::mode_t = 0o700;

/// Directory nesting below a removal root whose permissions are restored.
/// Each level holds one descriptor. Deeper directories are left to
/// `remove_dir_all`, which fails loudly if one is not removable.
const MAX_RESTORE_DEPTH: usize = 256;

/// A regular file opened beneath a trusted root by [`open_regular_beneath`],
/// readable up to its cap.
#[derive(Debug)]
pub(crate) struct UntrustedFile {
    file: File,
    cap: u64,
}

/// Open `rel` beneath the directory `root` as a regular file of at most `cap`
/// bytes, never following a symbolic link.
///
/// `rel` must be a non-empty relative path of plain names: an absolute path,
/// `.`, or `..` component is refused. Each directory component is opened with
/// `openat(O_DIRECTORY | O_NOFOLLOW)` beneath the previous one, and the final
/// component with `O_NOFOLLOW | O_NONBLOCK`, so a FIFO cannot block the
/// caller. The opened descriptor must be a regular file with exactly one link
/// (a hard link to a file outside the root is refused) whose size is at most
/// `cap` (catching a sparse file).
#[allow(dead_code)] // adopted by the HARDEN call sites in later slices
pub(crate) fn open_regular_beneath(
    root: BorrowedFd<'_>,
    rel: &Path,
    cap: u64,
) -> io::Result<UntrustedFile> {
    let names = plain_components(rel)?;
    let Some((last, dirs)) = names.split_last() else {
        return Err(refusal(
            io::ErrorKind::InvalidInput,
            rel,
            "must not be empty",
        ));
    };
    let mut held: Option<OwnedFd> = None;
    for name in dirs {
        let parent = held.as_ref().map_or(root.as_raw_fd(), |fd| fd.as_raw_fd());
        let fd = openat(
            parent,
            name,
            libc::O_RDONLY | libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC,
        )
        .map_err(|e| open_failure(parent, name, rel, e))?;
        held = Some(fd);
    }
    let parent = held.as_ref().map_or(root.as_raw_fd(), |fd| fd.as_raw_fd());
    let fd = openat(
        parent,
        last,
        libc::O_RDONLY | libc::O_NOFOLLOW | libc::O_NONBLOCK | libc::O_NOCTTY | libc::O_CLOEXEC,
    )
    .map_err(|e| open_failure(parent, last, rel, e))?;
    drop(held);
    let st = fstat(fd.as_raw_fd())?;
    if file_type(&st) != libc::S_IFREG {
        return Err(refusal(
            io::ErrorKind::InvalidData,
            rel,
            "is not a regular file",
        ));
    }
    if st.st_nlink != 1 {
        return Err(refusal(
            io::ErrorKind::InvalidData,
            rel,
            &format!("has {} hard links; exactly one is required", st.st_nlink),
        ));
    }
    let size = u64::try_from(st.st_size).unwrap_or(u64::MAX);
    if size > cap {
        return Err(refusal(
            io::ErrorKind::InvalidData,
            rel,
            &format!("is larger than the {cap}-byte cap"),
        ));
    }
    Ok(UntrustedFile {
        file: File::from(fd),
        cap,
    })
}

/// Copy `rel` beneath `root`, opened by [`open_regular_beneath`] with `cap`,
/// to `dest` with mode `0600`. Returns the number of bytes copied.
#[allow(dead_code)] // adopted by the HARDEN call sites in later slices
pub(crate) fn copy_capped_to_private(
    root: BorrowedFd<'_>,
    rel: &Path,
    cap: u64,
    dest: &Path,
) -> io::Result<u64> {
    open_regular_beneath(root, rel, cap)?.copy_to_private(dest)
}

impl UntrustedFile {
    /// Read the whole file, refusing it if it has grown past the cap.
    #[allow(dead_code)] // adopted by the HARDEN call sites in later slices
    pub(crate) fn read_to_vec(self) -> io::Result<Vec<u8>> {
        let mut contents = Vec::new();
        self.copy_capped(&mut contents)?;
        Ok(contents)
    }

    /// Copy the file to `dest` with mode `0600`: write a temp file created
    /// with `O_EXCL` in `dest`'s directory, `fsync` it, rename it over
    /// `dest`, and `fsync` the directory. If the source cannot be read or
    /// grows past the cap, the temp file is removed and `dest` is untouched.
    pub(crate) fn copy_to_private(self, dest: &Path) -> io::Result<u64> {
        let (dir, temp_path, mut temp) = create_private_temp(dest)?;
        let written = self
            .copy_capped(&mut temp)
            .and_then(|n| temp.sync_all().map(|()| n))
            .and_then(|n| std::fs::rename(&temp_path, dest).map(|()| n));
        drop(temp);
        let written = match written {
            Ok(n) => n,
            Err(e) => {
                // Best effort: the copy's own error is the one to report.
                let _ = std::fs::remove_file(&temp_path);
                return Err(e);
            }
        };
        File::open(dir)?.sync_all()?;
        Ok(written)
    }

    /// Copy at most `cap` bytes to `out`; one byte more means the file grew
    /// after its size was checked, which is refused rather than truncated.
    fn copy_capped(self, out: &mut impl Write) -> io::Result<u64> {
        let copied = io::copy(&mut (&self.file).take(self.cap.saturating_add(1)), out)?;
        if copied > self.cap {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("grew past the {}-byte cap while being read", self.cap),
            ));
        }
        Ok(copied)
    }
}

/// Create `.<name>.<pid>.<n>.tmp` beside `dest` with `O_EXCL` and mode
/// exactly `0600`. Returns the directory, the temp path, and the file.
fn create_private_temp(dest: &Path) -> io::Result<(&Path, std::path::PathBuf, File)> {
    use std::os::unix::fs::{OpenOptionsExt as _, PermissionsExt as _};
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let name = dest.file_name().ok_or_else(|| {
        refusal(
            io::ErrorKind::InvalidInput,
            dest,
            "destination must name a file",
        )
    })?;
    let dir = match dest.parent() {
        Some(dir) if !dir.as_os_str().is_empty() => dir,
        _ => Path::new("."),
    };
    let mut attempts = 0;
    loop {
        let mut temp_name = std::ffi::OsString::from(".");
        temp_name.push(name);
        temp_name.push(format!(
            ".{}.{}.tmp",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let temp_path = dir.join(temp_name);
        match std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC)
            .open(&temp_path)
        {
            Ok(file) => {
                // The umask can only have removed bits; make the mode exact.
                if let Err(e) = file.set_permissions(std::fs::Permissions::from_mode(0o600)) {
                    drop(file);
                    let _ = std::fs::remove_file(&temp_path);
                    return Err(e);
                }
                return Ok((dir, temp_path, file));
            }
            // A leftover of an earlier process that had this pid.
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists && attempts < 16 => {
                attempts += 1;
            }
            Err(e) => return Err(e),
        }
    }
}

/// Remove the directory tree at `root` without following any symbolic link.
///
/// A symbolic link or non-directory at `root` is refused. Every real
/// directory in the tree first has owner `rwx` restored, so directories a run
/// made read-only can be emptied; the mode change is made with
/// `AT_SYMLINK_NOFOLLOW` after an `fstatat` shows a directory, and a
/// directory is entered only through `openat(O_NOFOLLOW | O_DIRECTORY)`, so
/// nothing a link points at is ever changed. The tree is then removed with
/// `std::fs::remove_dir_all`, which unlinks symbolic links rather than
/// following them.
#[allow(dead_code)] // adopted by workspace retirement in a later slice
pub(crate) fn remove_tree(root: &Path) -> io::Result<()> {
    let c_root = CString::new(root.as_os_str().as_bytes()).map_err(|_| {
        refusal(
            io::ErrorKind::InvalidInput,
            root,
            "must not contain a NUL byte",
        )
    })?;
    let in_context = |e: io::Error| io::Error::new(e.kind(), format!("{}: {e}", root.display()));
    match fstatat_nofollow(libc::AT_FDCWD, &c_root).map_err(in_context)? {
        None => {
            return Err(refusal(io::ErrorKind::NotFound, root, "does not exist"));
        }
        Some(st) if file_type(&st) == libc::S_IFLNK => return Err(in_context(symlink_refused())),
        Some(st) if file_type(&st) != libc::S_IFDIR => {
            return Err(refusal(
                io::ErrorKind::InvalidInput,
                root,
                "is not a directory",
            ));
        }
        Some(_) => {}
    }
    let dir = open_real_dir(libc::AT_FDCWD, &c_root)
        .map_err(in_context)?
        .ok_or_else(|| {
            refusal(
                io::ErrorKind::InvalidData,
                root,
                "was replaced while being opened",
            )
        })?;
    restore_dir_modes(&dir, 1)?;
    drop(dir);
    std::fs::remove_dir_all(root)
}

/// Restore owner `rwx` on every real directory beneath `dir`.
fn restore_dir_modes(dir: &OwnedFd, depth: usize) -> io::Result<()> {
    if depth > MAX_RESTORE_DEPTH {
        return Ok(());
    }
    for name in list_names(dir)? {
        match open_real_dir(dir.as_raw_fd(), &name) {
            Ok(Some(child)) => restore_dir_modes(&child, depth + 1)?,
            // Not a directory, or no longer present: removal unlinks it.
            Ok(None) => {}
            Err(e) if e.kind() == io::ErrorKind::InvalidData => {}
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

/// Open `name` under `parent` only if `fstatat(AT_SYMLINK_NOFOLLOW)` shows a
/// real directory, restoring owner `rwx` first, then require the opened inode
/// to be the one checked. `None` when absent or not a directory; a symbolic
/// link or a directory swapped for one is an `InvalidData` refusal.
fn open_real_dir(parent: RawFd, name: &CStr) -> io::Result<Option<OwnedFd>> {
    let Some(st) = fstatat_nofollow(parent, name)? else {
        return Ok(None);
    };
    match file_type(&st) {
        libc::S_IFDIR => {}
        libc::S_IFLNK => return Err(symlink_refused()),
        _ => return Ok(None),
    }
    if st.st_mode & OWNER_RWX != OWNER_RWX {
        let mode = (st.st_mode & 0o7777) | OWNER_RWX;
        // AT_SYMLINK_NOFOLLOW: a directory swapped for a symbolic link after
        // the stat above is refused rather than having its target changed.
        if unsafe { libc::fchmodat(parent, name.as_ptr(), mode, libc::AT_SYMLINK_NOFOLLOW) } != 0 {
            let e = io::Error::last_os_error();
            return Err(match e.raw_os_error() {
                // Equal on Linux, distinct elsewhere.
                Some(code) if code == libc::ENOTSUP || code == libc::EOPNOTSUPP => {
                    symlink_refused()
                }
                _ => e,
            });
        }
    }
    let fd = openat(
        parent,
        name,
        libc::O_RDONLY | libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC,
    )
    .map_err(|e| match e.raw_os_error() {
        Some(libc::ELOOP) | Some(libc::ENOTDIR) => symlink_refused(),
        _ => e,
    })?;
    let opened = fstat(fd.as_raw_fd())?;
    if opened.st_dev != st.st_dev || opened.st_ino != st.st_ino {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "directory was replaced while being opened",
        ));
    }
    Ok(Some(fd))
}

fn symlink_refused() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "is a symbolic link; refused")
}

/// The components of `rel` as C names, refusing anything but plain names.
fn plain_components(rel: &Path) -> io::Result<Vec<CString>> {
    rel.components()
        .map(|component| match component {
            Component::Normal(name) => CString::new(name.as_bytes()).map_err(|_| {
                refusal(
                    io::ErrorKind::InvalidInput,
                    rel,
                    "must not contain a NUL byte",
                )
            }),
            _ => Err(refusal(
                io::ErrorKind::InvalidInput,
                rel,
                "must be a relative path with no root, `.`, or `..` component",
            )),
        })
        .collect()
}

/// Describe a failed `openat` of `name`: a symbolic link is named as such
/// (the errno for `O_NOFOLLOW` on a link differs across systems).
fn open_failure(parent: RawFd, name: &CStr, rel: &Path, error: io::Error) -> io::Error {
    if let Ok(Some(st)) = fstatat_nofollow(parent, name) {
        if file_type(&st) == libc::S_IFLNK {
            return refusal(
                io::ErrorKind::InvalidData,
                rel,
                &format!(
                    "component `{}` is a symbolic link; refused",
                    name.to_string_lossy()
                ),
            );
        }
    }
    io::Error::new(
        error.kind(),
        format!(
            "{}: cannot open component `{}`: {error}",
            rel.display(),
            name.to_string_lossy()
        ),
    )
}

fn refusal(kind: io::ErrorKind, path: &Path, reason: &str) -> io::Error {
    io::Error::new(kind, format!("{}: {reason}", path.display()))
}

fn file_type(st: &libc::stat) -> libc::mode_t {
    st.st_mode & libc::S_IFMT
}

fn openat(parent: RawFd, name: &CStr, flags: libc::c_int) -> io::Result<OwnedFd> {
    let fd = unsafe { libc::openat(parent, name.as_ptr(), flags) };
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(unsafe { OwnedFd::from_raw_fd(fd) })
}

fn fstat(fd: RawFd) -> io::Result<libc::stat> {
    let mut st = MaybeUninit::<libc::stat>::uninit();
    if unsafe { libc::fstat(fd, st.as_mut_ptr()) } != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(unsafe { st.assume_init() })
}

fn fstatat_nofollow(dir: RawFd, name: &CStr) -> io::Result<Option<libc::stat>> {
    let mut st = MaybeUninit::<libc::stat>::uninit();
    if unsafe {
        libc::fstatat(
            dir,
            name.as_ptr(),
            st.as_mut_ptr(),
            libc::AT_SYMLINK_NOFOLLOW,
        )
    } != 0
    {
        let e = io::Error::last_os_error();
        if e.raw_os_error() == Some(libc::ENOENT) {
            return Ok(None);
        }
        return Err(e);
    }
    Ok(Some(unsafe { st.assume_init() }))
}

/// Entry names of an open directory, excluding `.` and `..`.
fn list_names(dir: &OwnedFd) -> io::Result<Vec<CString>> {
    let dup = unsafe { libc::fcntl(dir.as_raw_fd(), libc::F_DUPFD_CLOEXEC, 0) };
    if dup < 0 {
        return Err(io::Error::last_os_error());
    }
    let dirp = unsafe { libc::fdopendir(dup) };
    if dirp.is_null() {
        let e = io::Error::last_os_error();
        unsafe { libc::close(dup) };
        return Err(e);
    }
    unsafe { libc::rewinddir(dirp) };
    let mut names = Vec::new();
    loop {
        // A NULL return ends the listing. A read error that hides an entry
        // surfaces as `remove_dir_all` failing on that entry.
        let entry = unsafe { libc::readdir(dirp) };
        if entry.is_null() {
            break;
        }
        let name = unsafe { CStr::from_ptr((*entry).d_name.as_ptr()) };
        let bytes = name.to_bytes();
        if bytes == b"." || bytes == b".." {
            continue;
        }
        names.push(name.to_owned());
    }
    unsafe { libc::closedir(dirp) };
    Ok(names)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::fd::AsFd as _;
    use std::os::unix::fs::{symlink, MetadataExt as _, PermissionsExt as _};
    use std::time::Duration;

    const SENTINEL: &[u8] = b"outside-sentinel-5e1d";
    const CAP: u64 = 64;

    struct Fixture {
        root: tempfile::TempDir,
        outside: tempfile::TempDir,
        sentinel: std::path::PathBuf,
    }

    fn fixture() -> Fixture {
        let root = tempfile::tempdir().unwrap();
        let outside = tempfile::tempdir().unwrap();
        let sentinel = outside.path().join("sentinel");
        std::fs::write(&sentinel, SENTINEL).unwrap();
        Fixture {
            root,
            outside,
            sentinel,
        }
    }

    impl Fixture {
        fn root_fd(&self) -> File {
            File::open(self.root.path()).unwrap()
        }

        fn read(&self, rel: &str, cap: u64) -> io::Result<Vec<u8>> {
            open_regular_beneath(self.root_fd().as_fd(), Path::new(rel), cap)?.read_to_vec()
        }

        fn refusal(&self, rel: &str, cap: u64) -> String {
            let error = self.read(rel, cap).expect_err("the path should be refused");
            let message = error.to_string();
            assert!(
                !message.contains(std::str::from_utf8(SENTINEL).unwrap()),
                "{message}"
            );
            message
        }
    }

    fn mkfifo(path: &Path) {
        let c_path = CString::new(path.as_os_str().as_bytes()).unwrap();
        assert_eq!(unsafe { libc::mkfifo(c_path.as_ptr(), 0o600) }, 0);
    }

    fn set_mode(path: &Path, mode: u32) {
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap();
    }

    fn mode_of(path: &Path) -> u32 {
        std::fs::metadata(path).unwrap().mode() & 0o7777
    }

    fn names_in(dir: &Path) -> Vec<String> {
        let mut names: Vec<String> = std::fs::read_dir(dir)
            .unwrap()
            .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        names.sort();
        names
    }

    #[test]
    fn reads_a_regular_file_beneath_the_root_up_to_the_cap() {
        let fx = fixture();
        std::fs::create_dir_all(fx.root.path().join("a/b")).unwrap();
        std::fs::write(fx.root.path().join("a/b/file"), b"nested").unwrap();
        assert_eq!(fx.read("a/b/file", CAP).unwrap(), b"nested");

        let at_cap = vec![b'x'; CAP as usize];
        std::fs::write(fx.root.path().join("at-cap"), &at_cap).unwrap();
        assert_eq!(fx.read("at-cap", CAP).unwrap(), at_cap);
        std::fs::write(fx.root.path().join("empty"), b"").unwrap();
        assert_eq!(fx.read("empty", CAP).unwrap(), b"");
    }

    #[test]
    fn a_final_symlink_is_refused() {
        let fx = fixture();
        symlink(&fx.sentinel, fx.root.path().join("link")).unwrap();
        assert!(fx.refusal("link", CAP).contains("symbolic link"));
        // A relative link that stays inside the root is refused too.
        std::fs::write(fx.root.path().join("inside"), b"inside").unwrap();
        symlink("inside", fx.root.path().join("rel-link")).unwrap();
        assert!(fx.refusal("rel-link", CAP).contains("symbolic link"));
    }

    #[test]
    fn an_intermediate_symlinked_directory_is_refused() {
        let fx = fixture();
        symlink(fx.outside.path(), fx.root.path().join("dir")).unwrap();
        let message = fx.refusal("dir/sentinel", CAP);
        assert!(message.contains("`dir` is a symbolic link"), "{message}");

        std::fs::create_dir(fx.root.path().join("real")).unwrap();
        symlink(fx.outside.path(), fx.root.path().join("real/deeper")).unwrap();
        let message = fx.refusal("real/deeper/sentinel", CAP);
        assert!(message.contains("`deeper` is a symbolic link"), "{message}");
    }

    #[test]
    fn parent_root_and_dot_components_are_refused() {
        let fx = fixture();
        std::fs::create_dir(fx.root.path().join("a")).unwrap();
        let outside = fx.outside.path().file_name().unwrap().to_string_lossy();
        let sentinel = fx.sentinel.to_string_lossy();
        for rel in [
            format!("../{outside}/sentinel"),
            format!("a/../../{outside}/sentinel"),
            "a/..".to_string(),
            sentinel.into_owned(),
            "./a".to_string(),
        ] {
            let error = fx.read(&rel, CAP).expect_err(&rel);
            assert_eq!(error.kind(), io::ErrorKind::InvalidInput, "{rel}");
            assert!(
                error.to_string().contains("relative path"),
                "{rel}: {error}"
            );
        }
        let error = fx.read("", CAP).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
        assert!(error.to_string().contains("empty"), "{error}");
    }

    #[test]
    fn a_fifo_is_refused_promptly_without_blocking() {
        let fx = fixture();
        mkfifo(&fx.root.path().join("fifo"));
        let root = fx.root.path().to_path_buf();
        let dest = fx.outside.path().join("copied");
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let root_fd = File::open(&root).unwrap();
            let read = open_regular_beneath(root_fd.as_fd(), Path::new("fifo"), CAP)
                .and_then(UntrustedFile::read_to_vec);
            let copy = copy_capped_to_private(root_fd.as_fd(), Path::new("fifo"), CAP, &dest);
            let _ = tx.send((read.map(drop), copy.map(drop)));
        });
        let (read, copy) = rx
            .recv_timeout(Duration::from_secs(10))
            .expect("opening a FIFO with no writer must not block");
        for result in [read, copy] {
            let message = result.expect_err("a FIFO is refused").to_string();
            assert!(message.contains("not a regular file"), "{message}");
        }
        assert_eq!(names_in(fx.outside.path()), vec!["sentinel"]);
    }

    #[test]
    fn a_hardlink_to_an_outside_file_is_refused() {
        let fx = fixture();
        std::fs::hard_link(&fx.sentinel, fx.root.path().join("hard")).unwrap();
        assert_eq!(
            std::fs::metadata(fx.root.path().join("hard"))
                .unwrap()
                .nlink(),
            2
        );
        let message = fx.refusal("hard", CAP);
        assert!(message.contains("2 hard links"), "{message}");
    }

    #[test]
    fn a_sparse_file_over_the_cap_is_refused_by_its_size() {
        let fx = fixture();
        let sparse = File::create(fx.root.path().join("sparse")).unwrap();
        sparse.set_len(1 << 40).unwrap();
        drop(sparse);
        let message = fx.refusal("sparse", CAP);
        assert!(message.contains("larger than the 64-byte cap"), "{message}");

        let one_over = File::create(fx.root.path().join("one-over")).unwrap();
        one_over.set_len(CAP + 1).unwrap();
        drop(one_over);
        assert!(fx.refusal("one-over", CAP).contains("larger than"));
    }

    #[test]
    fn a_file_growing_past_the_cap_while_read_or_copied_is_refused() {
        let fx = fixture();
        let path = fx.root.path().join("growing");
        std::fs::write(&path, b"small").unwrap();
        let grow = || {
            let mut appender = std::fs::OpenOptions::new()
                .append(true)
                .open(&path)
                .unwrap();
            appender.write_all(&[b'g'; CAP as usize]).unwrap();
        };

        let opened = open_regular_beneath(fx.root_fd().as_fd(), Path::new("growing"), CAP).unwrap();
        grow();
        let message = opened.read_to_vec().unwrap_err().to_string();
        assert!(message.contains("grew past the 64-byte cap"), "{message}");

        std::fs::write(&path, b"small").unwrap();
        let dest_dir = tempfile::tempdir().unwrap();
        let dest = dest_dir.path().join("copy");
        let opened = open_regular_beneath(fx.root_fd().as_fd(), Path::new("growing"), CAP).unwrap();
        grow();
        let message = opened.copy_to_private(&dest).unwrap_err().to_string();
        assert!(message.contains("grew past"), "{message}");
        assert!(
            names_in(dest_dir.path()).is_empty(),
            "no destination and no temp file may remain"
        );
    }

    #[test]
    fn a_directory_where_a_file_is_expected_is_refused() {
        let fx = fixture();
        std::fs::create_dir(fx.root.path().join("dir")).unwrap();
        assert!(fx.refusal("dir", CAP).contains("not a regular file"));
        // A file where a directory is expected cannot be traversed.
        std::fs::write(fx.root.path().join("file"), b"x").unwrap();
        assert!(fx.refusal("file/child", CAP).contains("cannot open"));
    }

    #[test]
    fn copy_writes_a_private_file_and_replaces_the_destination() {
        let fx = fixture();
        std::fs::write(fx.root.path().join("auth"), b"token-state").unwrap();
        set_mode(&fx.root.path().join("auth"), 0o644);
        let dest_dir = tempfile::tempdir().unwrap();
        let dest = dest_dir.path().join("auth");
        std::fs::write(&dest, b"previous contents that are longer").unwrap();
        set_mode(&dest, 0o644);

        let copied =
            copy_capped_to_private(fx.root_fd().as_fd(), Path::new("auth"), CAP, &dest).unwrap();
        assert_eq!(copied, 11);
        assert_eq!(std::fs::read(&dest).unwrap(), b"token-state");
        assert_eq!(mode_of(&dest), 0o600);
        assert_eq!(names_in(dest_dir.path()), vec!["auth"]);
    }

    #[test]
    fn a_refused_or_over_cap_source_leaves_no_destination() {
        let fx = fixture();
        symlink(&fx.sentinel, fx.root.path().join("link")).unwrap();
        std::fs::write(fx.root.path().join("big"), vec![b'b'; CAP as usize + 1]).unwrap();
        std::fs::hard_link(&fx.sentinel, fx.root.path().join("hard")).unwrap();
        let dest_dir = tempfile::tempdir().unwrap();
        let dest = dest_dir.path().join("copy");
        for rel in ["link", "big", "hard", "missing", "../escape"] {
            copy_capped_to_private(fx.root_fd().as_fd(), Path::new(rel), CAP, &dest)
                .expect_err(rel);
            assert!(names_in(dest_dir.path()).is_empty(), "{rel}");
        }
        assert_eq!(std::fs::read(&fx.sentinel).unwrap(), SENTINEL);
    }

    #[test]
    fn remove_tree_leaves_an_outside_sentinel_behind_a_symlink_intact() {
        let fx = fixture();
        let tree = fx.root.path().join("tree");
        std::fs::create_dir_all(tree.join("sub")).unwrap();
        std::fs::write(tree.join("sub/file"), b"run output").unwrap();
        symlink(&fx.sentinel, tree.join("to-file")).unwrap();
        symlink(fx.outside.path(), tree.join("sub/to-dir")).unwrap();

        remove_tree(&tree).unwrap();
        assert!(!tree.exists());
        assert_eq!(std::fs::read(&fx.sentinel).unwrap(), SENTINEL);
        assert_eq!(names_in(fx.outside.path()), vec!["sentinel"]);
    }

    #[test]
    fn remove_tree_removes_directories_the_run_made_read_only() {
        let fx = fixture();
        let tree = fx.root.path().join("tree");
        std::fs::create_dir_all(tree.join("a/b/c")).unwrap();
        std::fs::create_dir_all(tree.join("closed/inner")).unwrap();
        std::fs::write(tree.join("a/b/c/file"), b"x").unwrap();
        std::fs::write(tree.join("closed/inner/file"), b"y").unwrap();
        for dir in ["a/b/c", "a/b", "a", "closed/inner"] {
            set_mode(&tree.join(dir), 0o500);
        }
        set_mode(&tree.join("closed"), 0o000);
        set_mode(&tree, 0o500);

        remove_tree(&tree).unwrap();
        assert!(!tree.exists());
    }

    #[test]
    fn remove_tree_never_changes_the_mode_of_a_symlink_target() {
        let fx = fixture();
        let sentinel_dir = fx.outside.path().join("dir");
        std::fs::create_dir(&sentinel_dir).unwrap();
        set_mode(&fx.sentinel, 0o400);
        set_mode(&sentinel_dir, 0o500);
        let tree = fx.root.path().join("tree");
        std::fs::create_dir_all(tree.join("ro")).unwrap();
        symlink(&fx.sentinel, tree.join("ro/to-file")).unwrap();
        symlink(&sentinel_dir, tree.join("ro/to-dir")).unwrap();
        set_mode(&tree.join("ro"), 0o500);

        remove_tree(&tree).unwrap();
        assert!(!tree.exists());
        assert_eq!(mode_of(&fx.sentinel), 0o400);
        assert_eq!(mode_of(&sentinel_dir), 0o500);
        assert_eq!(std::fs::read(&fx.sentinel).unwrap(), SENTINEL);
        set_mode(&sentinel_dir, 0o700);
    }

    #[test]
    fn remove_tree_refuses_a_symlink_or_non_directory_root() {
        let fx = fixture();
        let target = fx.outside.path().join("target");
        std::fs::create_dir(&target).unwrap();
        std::fs::write(target.join("kept"), b"kept").unwrap();
        set_mode(&target, 0o500);
        let link = fx.root.path().join("link");
        symlink(&target, &link).unwrap();

        let message = remove_tree(&link).unwrap_err().to_string();
        assert!(message.contains("symbolic link"), "{message}");
        assert!(std::fs::symlink_metadata(&link).is_ok());
        assert_eq!(std::fs::read(target.join("kept")).unwrap(), b"kept");
        assert_eq!(mode_of(&target), 0o500);
        set_mode(&target, 0o700);

        let file = fx.root.path().join("file");
        std::fs::write(&file, b"f").unwrap();
        assert!(remove_tree(&file)
            .unwrap_err()
            .to_string()
            .contains("not a directory"));
        assert!(file.exists());
        let missing = remove_tree(&fx.root.path().join("missing")).unwrap_err();
        assert_eq!(missing.kind(), io::ErrorKind::NotFound);
    }
}

//! Review materials for read-only roles (technical spec, "Review and planning
//! materials").
//!
//! [`PrivateRepo::review_materials`] writes, into a per-run inputs directory:
//!
//! | File | Command (local profile) |
//! |---|---|
//! | `diff.patch` | `diff -M <base>...<head>` |
//! | `diffstat.txt` | `diff --stat=200 <base>...<head>` |
//! | `files.json` | `diff --name-status -z -M <base>...<head>` |
//! | `log.json` | `log --format=%H%x00%P%x00%an%x00%aI%x00%s -z <base>..<head>` |
//! | `remerge.patch` | `show --remerge-diff <merge>`, only for a daemon-made merge |
//!
//! Every command runs through the hardened [`LocalGit`] profile, which adds
//! `--no-ext-diff --no-textconv --no-color` to diff-producing subcommands and
//! reads no global or system configuration. Every command but
//! `show --remerge-diff` reads attributes from the empty tree;
//! `show --remerge-diff` reads the sanitized attribute tree of the merge's
//! first parent ([`AttrTree::sanitized`]), the tree `merge-tree` uses, so a
//! merge that came out clean through `merge=union` shows no spurious
//! conflict. Each process runs under rule 16's process group, timeout, and
//! Linux rlimits ([`GitCommand::run_import`]).
//!
//! Oversized output is cut at a bound and ends with a `TRUNCATED` trailer;
//! `diff.patch` keeps whole per-file patches in diff order and lists the
//! omitted paths. Files are created with `openat(O_CREAT | O_EXCL |
//! O_NOFOLLOW)` relative to an `O_NOFOLLOW | O_DIRECTORY` descriptor of the
//! inputs directory, so no write follows a symlink or replaces an entry.

use std::ffi::CString;
use std::fs::File;
use std::io::Write;
use std::os::fd::{AsRawFd, FromRawFd};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::sync::MutexGuard;

use serde_json::json;

use super::import::{DEFAULT_MAX_BUNDLE_BYTES, DEFAULT_MAX_COMMITS};
use super::{check_rev, PrivateRepo, LOCAL_TIMEOUT};
use crate::error::{QuorumError, Result};
use crate::git::{self, AttrTree, GitCommand, LocalGit};

/// Default `max_review_diff_bytes`.
pub const DEFAULT_MAX_REVIEW_DIFF_BYTES: usize = 4 << 20;
/// Bound of `diffstat.txt`.
pub const DIFFSTAT_LIMIT: usize = 256 << 10;
/// Bound of the `--name-status` listing behind `files.json`.
pub const FILES_LIMIT: usize = 1 << 20;
/// Bound of `remerge.patch`.
pub const REMERGE_LIMIT: usize = 1 << 20;
/// Bound of the raw `log` output behind `log.json`.
const LOG_OUTPUT_LIMIT: usize = 4 << 20;
/// Bound of the omitted-path list in a `diff.patch` trailer.
const TRAILER_LIST_LIMIT: usize = 64 << 10;

pub const DIFF_FILE: &str = "diff.patch";
pub const DIFFSTAT_FILE: &str = "diffstat.txt";
pub const FILES_FILE: &str = "files.json";
pub const LOG_FILE: &str = "log.json";
pub const REMERGE_FILE: &str = "remerge.patch";

/// Bounds of one [`PrivateRepo::review_materials`] call.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReviewLimits {
    /// `max_review_diff_bytes`: the bound of `diff.patch` before its trailer.
    pub max_diff_bytes: usize,
    /// Most commits `log.json` lists.
    pub max_commits: u64,
    /// Process group, timeout, and Linux rlimits of each git process.
    pub rlimits: git::ImportLimits,
}

impl Default for ReviewLimits {
    fn default() -> Self {
        ReviewLimits {
            max_diff_bytes: DEFAULT_MAX_REVIEW_DIFF_BYTES,
            max_commits: DEFAULT_MAX_COMMITS,
            rlimits: git::ImportLimits::new(DEFAULT_MAX_BUNDLE_BYTES, LOCAL_TIMEOUT),
        }
    }
}

/// What [`PrivateRepo::review_materials`] wrote.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReviewMaterials {
    pub dir: PathBuf,
    pub base_sha: String,
    pub head_sha: String,
    /// The daemon-made merge whose `remerge.patch` was written.
    pub merge_sha: Option<String>,
    /// Whether any file was cut at its bound.
    pub truncated: bool,
    /// Set when the merge's attribute tree exceeded its input bound and the
    /// empty tree was used ([`AttrTree::bound_exceeded`]); the caller records
    /// it as an event.
    pub attr_bound_exceeded: Option<String>,
}

/// One `--name-status` entry.
#[derive(Clone, Debug, PartialEq, Eq)]
struct FileChange {
    status: String,
    path: Vec<u8>,
    old_path: Option<Vec<u8>>,
}

impl PrivateRepo {
    /// Write the review materials for `<base>..<head>` into `inputs_dir`, an
    /// existing directory (not a symlink) that holds none of the file names.
    /// With `merge`, a daemon-made merge commit reachable from `head`, also
    /// write its `remerge.patch`. Revisions are data after
    /// `--end-of-options`; each must name a commit, and `merge` must have at
    /// least two parents. Bad input maps to exit 2, other errors to exit 3.
    pub fn review_materials(
        &self,
        base: &str,
        head: &str,
        merge: Option<&str>,
        inputs_dir: &Path,
        limits: &ReviewLimits,
    ) -> Result<ReviewMaterials> {
        check_rev(base)?;
        check_rev(head)?;
        if let Some(merge) = merge {
            check_rev(merge)?;
        }
        let dir = open_inputs_dir(inputs_dir)?;
        let guard = self.guard();
        let base_sha = self.commit_locked(&guard, base)?;
        let head_sha = self.commit_locked(&guard, head)?;
        let merge_parent = match merge {
            Some(merge) => {
                let merge_sha = self.commit_locked(&guard, merge)?;
                let first = self.resolve_locked(&guard, &format!("{merge_sha}^1^{{commit}}"))?;
                let second = self.resolve_locked(&guard, &format!("{merge_sha}^2^{{commit}}"))?;
                let (Some(first), Some(_)) = (first, second) else {
                    return Err(QuorumError::BadInput(format!(
                        "{merge_sha} is not a merge commit"
                    )));
                };
                if !self.ancestor_locked(&guard, &merge_sha, &head_sha)? {
                    return Err(QuorumError::BadInput(format!(
                        "merge {merge_sha} is not reachable from {head_sha}"
                    )));
                }
                Some((merge_sha, first))
            }
            None => None,
        };
        let symmetric = format!("{base_sha}...{head_sha}");
        let mut truncated = false;

        // files.json, and the path order diff.patch's trailer refers to.
        let (listing, files_cut) = run_capped(
            self.git
                .command("diff")
                .args(["--name-status", "-z", "-M"])
                .data(&symmetric),
            FILES_LIMIT,
            limits,
        )?;
        let files = parse_name_status(&listing, files_cut)?;
        truncated |= files_cut;
        let json_files: Vec<_> = files
            .iter()
            .map(|file| {
                let mut entry = json!({
                    "status": file.status,
                    "path": String::from_utf8_lossy(&file.path),
                });
                if let Some(old) = &file.old_path {
                    entry["old_path"] = String::from_utf8_lossy(old).into();
                }
                entry
            })
            .collect();
        write_json(
            &dir,
            FILES_FILE,
            &json!({ "files": json_files, "truncated": files_cut }),
        )?;

        // diff.patch: whole per-file patches until the bound.
        let (patch, diff_cut) = run_capped(
            self.git.command("diff").arg("-M").data(&symmetric),
            limits.max_diff_bytes,
            limits,
        )?;
        let patch = if diff_cut {
            truncated = true;
            truncate_patch(&patch, &files, files_cut, limits.max_diff_bytes)
        } else {
            patch
        };
        write_file(&dir, DIFF_FILE, &patch)?;

        // diffstat.txt
        let (mut stat, stat_cut) = run_capped(
            self.git.command("diff").arg("--stat=200").data(&symmetric),
            DIFFSTAT_LIMIT,
            limits,
        )?;
        if stat_cut {
            truncated = true;
            cut_to_line(&mut stat);
            stat.extend_from_slice(
                format!("TRUNCATED: {DIFFSTAT_FILE} exceeded {DIFFSTAT_LIMIT} bytes\n").as_bytes(),
            );
        }
        write_file(&dir, DIFFSTAT_FILE, &stat)?;

        // log.json
        let (log, log_cut) = run_capped(
            self.git
                .command("log")
                .args(["--format=%H%x00%P%x00%an%x00%aI%x00%s", "-z"])
                .arg(format!(
                    "--max-count={}",
                    limits.max_commits.saturating_add(1)
                ))
                .data(format!("{base_sha}..{head_sha}")),
            LOG_OUTPUT_LIMIT,
            limits,
        )?;
        let (commits, log_truncated) = parse_log(&log, log_cut, limits.max_commits)?;
        truncated |= log_truncated;
        write_json(
            &dir,
            LOG_FILE,
            &json!({ "commits": commits, "truncated": log_truncated }),
        )?;

        // remerge.patch
        let mut attr_bound_exceeded = None;
        let merge_sha = match merge_parent {
            Some((merge_sha, first_parent)) => {
                let attrs = sanitized_locked(&guard, &self.git, &first_parent)?;
                attr_bound_exceeded = attrs.bound_exceeded().map(str::to_string);
                let (mut remerge, remerge_cut) = run_capped(
                    self.git.remerge_diff(&attrs).sha(&merge_sha)?,
                    REMERGE_LIMIT,
                    limits,
                )?;
                if remerge_cut {
                    truncated = true;
                    cut_to_line(&mut remerge);
                    remerge.extend_from_slice(
                        format!("TRUNCATED: {REMERGE_FILE} exceeded {REMERGE_LIMIT} bytes\n")
                            .as_bytes(),
                    );
                }
                write_file(&dir, REMERGE_FILE, &remerge)?;
                Some(merge_sha)
            }
            None => None,
        };
        drop(guard);
        Ok(ReviewMaterials {
            dir: inputs_dir.to_path_buf(),
            base_sha,
            head_sha,
            merge_sha,
            truncated,
            attr_bound_exceeded,
        })
    }

    /// The commit `rev` names; an unknown revision or a non-commit is bad
    /// input.
    fn commit_locked(&self, guard: &MutexGuard<'_, ()>, rev: &str) -> Result<String> {
        self.resolve_locked(guard, &format!("{rev}^{{commit}}"))?
            .ok_or_else(|| QuorumError::BadInput(format!("{rev:?} names no commit")))
    }

    fn ancestor_locked(
        &self,
        guard: &MutexGuard<'_, ()>,
        ancestor: &str,
        descendant: &str,
    ) -> Result<bool> {
        let output = self.run(
            guard,
            self.git
                .command("merge-base")
                .arg("--is-ancestor")
                .sha(ancestor)?
                .sha(descendant)?,
        )?;
        match output.status.code() {
            Some(0) => Ok(true),
            Some(1) => Ok(false),
            _ => Err(super::failed("merge-base --is-ancestor", &output)),
        }
    }
}

/// [`AttrTree::sanitized`] under the held manager mutex: it writes objects.
fn sanitized_locked(_guard: &MutexGuard<'_, ()>, git: &LocalGit, ours: &str) -> Result<AttrTree> {
    AttrTree::sanitized(git, ours)
}

/// Run `command` under rule 16 with stdout cut at `cap` bytes. Returns the
/// output and whether it was cut. A timeout or a failed exit is an error.
fn run_capped(command: GitCommand, cap: usize, limits: &ReviewLimits) -> Result<(Vec<u8>, bool)> {
    let stdin = File::open("/dev/null")
        .map_err(|error| QuorumError::Io(format!("open /dev/null: {error}")))?;
    // Each pipe is bounded to `cap`; an overflowing pipe is cut to exactly
    // `cap` bytes and the process group killed.
    let run = command.run_import(stdin, &limits.rlimits, cap)?;
    match &run.killed {
        Some(reason)
            if reason.contains("byte limit")
                && run.stdout.len() == cap
                && run.stderr.len() < cap =>
        {
            Ok((run.stdout, true))
        }
        Some(reason) => Err(QuorumError::Io(reason.clone())),
        None if run.status.success() => Ok((run.stdout, false)),
        None => Err(QuorumError::Io(format!(
            "private repository git failed ({}): {}",
            run.status,
            String::from_utf8_lossy(&run.stderr).trim()
        ))),
    }
}

/// Parse `diff --name-status -z`. A cut listing drops its partial last
/// record.
fn parse_name_status(listing: &[u8], cut: bool) -> Result<Vec<FileChange>> {
    let mut fields: Vec<&[u8]> = listing.split(|byte| *byte == 0).collect();
    // A complete listing ends with NUL, leaving one empty trailing field; a
    // cut listing's last field may be partial.
    fields.pop();
    let mut files = Vec::new();
    let mut i = 0;
    while i < fields.len() {
        let status = std::str::from_utf8(fields[i])
            .ok()
            .filter(|status| {
                !status.is_empty() && status.bytes().all(|byte| byte.is_ascii_alphanumeric())
            })
            .ok_or_else(|| {
                QuorumError::Io(format!(
                    "diff --name-status printed an unexpected status {:?}",
                    String::from_utf8_lossy(fields[i])
                ))
            })?;
        let paths = if status.starts_with(['R', 'C']) { 2 } else { 1 };
        if i + paths >= fields.len() {
            if cut {
                break;
            }
            return Err(QuorumError::Io(
                "diff --name-status printed a truncated record".into(),
            ));
        }
        let (path, old_path) = if paths == 2 {
            (fields[i + 2].to_vec(), Some(fields[i + 1].to_vec()))
        } else {
            (fields[i + 1].to_vec(), None)
        };
        files.push(FileChange {
            status: status.to_string(),
            path,
            old_path,
        });
        i += paths + 1;
    }
    Ok(files)
}

/// Keep the whole per-file patches of a cut `diff.patch` and append the
/// `TRUNCATED` trailer listing the paths of every dropped patch. Patches are
/// in the same order as `files` (same range and options).
fn truncate_patch(patch: &[u8], files: &[FileChange], files_cut: bool, bound: usize) -> Vec<u8> {
    const HEADER: &[u8] = b"diff --git ";
    // Every patch starts with a header at the start of a line; content lines
    // carry a ' ', '+', or '-' prefix, and header paths are quoted.
    let mut starts: Vec<usize> = Vec::new();
    if patch.starts_with(HEADER) {
        starts.push(0);
    }
    starts.extend(
        patch
            .windows(HEADER.len() + 1)
            .enumerate()
            .filter(|(_, window)| window[0] == b'\n' && &window[1..] == HEADER)
            .map(|(at, _)| at + 1),
    );
    // The last patch may be partial; drop it. A typechange (status `T`, e.g.
    // file <-> symlink) prints two patches, a deletion then a creation; an
    // entry is kept only when all of its patches are whole.
    let whole = starts.len().saturating_sub(1);
    let mut kept = 0;
    let mut kept_headers = 0;
    for file in files {
        let headers = patch_headers(file);
        if kept_headers + headers > whole {
            break;
        }
        kept += 1;
        kept_headers += headers;
    }
    let keep_bytes = if kept_headers == 0 {
        0
    } else {
        starts[kept_headers]
    };
    let mut out = patch[..keep_bytes].to_vec();
    out.extend_from_slice(
        format!("TRUNCATED: {DIFF_FILE} exceeded {bound} bytes; omitted paths:\n").as_bytes(),
    );
    let mut listed = 0;
    let omitted = &files[kept..];
    for (index, file) in omitted.iter().enumerate() {
        let line = display_path(&file.path);
        if listed + line.len() > TRAILER_LIST_LIMIT {
            out.extend_from_slice(
                format!("... and {} more paths\n", omitted.len() - index).as_bytes(),
            );
            break;
        }
        listed += line.len();
        out.extend_from_slice(line.as_bytes());
    }
    if files_cut {
        out.extend_from_slice(b"... and further paths (file list truncated)\n");
    }
    out
}

/// How many `diff --git` headers `git diff` prints for one `--name-status`
/// entry: two for a typechange, which diff splits into a deletion and a
/// creation, one otherwise.
fn patch_headers(file: &FileChange) -> usize {
    if file.status.starts_with('T') {
        2
    } else {
        1
    }
}

/// One path per line: verbatim, or quoted when it holds a control character.
fn display_path(path: &[u8]) -> String {
    let text = String::from_utf8_lossy(path);
    if text.chars().any(char::is_control) {
        format!("{text:?}\n")
    } else {
        format!("{text}\n")
    }
}

/// Drop a partial last line.
fn cut_to_line(bytes: &mut Vec<u8>) {
    let end = bytes
        .iter()
        .rposition(|byte| *byte == b'\n')
        .map_or(0, |at| at + 1);
    bytes.truncate(end);
}

/// Parse `log --format=%H%x00%P%x00%an%x00%aI%x00%s -z`: five NUL-terminated
/// fields per commit. Returns at most `max_commits` commits and whether any
/// were left out.
fn parse_log(log: &[u8], cut: bool, max_commits: u64) -> Result<(Vec<serde_json::Value>, bool)> {
    let mut fields: Vec<&[u8]> = log.split(|byte| *byte == 0).collect();
    fields.pop();
    let (records, remainder) = fields.as_chunks::<5>();
    if !cut && !remainder.is_empty() {
        return Err(QuorumError::Io("git log printed a truncated record".into()));
    }
    let mut commits = Vec::new();
    for record in records {
        if commits.len() as u64 >= max_commits {
            return Ok((commits, true));
        }
        let text = |field: &[u8]| String::from_utf8_lossy(field).into_owned();
        let sha = text(record[0]);
        git::validate_sha(&sha)?;
        let parents: Vec<String> = text(record[1])
            .split(' ')
            .filter(|parent| !parent.is_empty())
            .map(str::to_string)
            .collect();
        commits.push(json!({
            "sha": sha,
            "parents": parents,
            "author": text(record[2]),
            "date": text(record[3]),
            "subject": text(record[4]),
        }));
    }
    Ok((commits, cut))
}

/// The inputs directory, opened without following a final symlink.
fn open_inputs_dir(path: &Path) -> Result<File> {
    std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC)
        .open(path)
        .map_err(|error| {
            QuorumError::Io(format!(
                "open inputs directory {} (must be a directory, not a symlink): {error}",
                path.display()
            ))
        })
}

fn write_json(dir: &File, name: &str, value: &serde_json::Value) -> Result<()> {
    let mut bytes = serde_json::to_vec(value)
        .map_err(|error| QuorumError::Io(format!("encode {name}: {error}")))?;
    bytes.push(b'\n');
    write_file(dir, name, &bytes)
}

/// Create `name` inside `dir` with `O_CREAT | O_EXCL | O_NOFOLLOW`: an
/// existing entry, including a symlink, is refused and never followed.
fn write_file(dir: &File, name: &str, bytes: &[u8]) -> Result<()> {
    let c_name = CString::new(Path::new(name).as_os_str().as_bytes())
        .map_err(|_| QuorumError::Io(format!("invalid file name {name:?}")))?;
    // SAFETY: `dir` is an open descriptor and `c_name` a NUL-terminated
    // string; the returned descriptor is owned by the `File` below.
    let fd = unsafe {
        libc::openat(
            dir.as_raw_fd(),
            c_name.as_ptr(),
            libc::O_WRONLY | libc::O_CREAT | libc::O_EXCL | libc::O_NOFOLLOW | libc::O_CLOEXEC,
            0o644 as libc::c_uint,
        )
    };
    if fd < 0 {
        return Err(QuorumError::Io(format!(
            "create {name} in the inputs directory: {}",
            std::io::Error::last_os_error()
        )));
    }
    // SAFETY: `fd` is a fresh descriptor nothing else owns.
    let mut file = unsafe { File::from_raw_fd(fd) };
    file.write_all(bytes)
        .and_then(|()| file.flush())
        .map_err(|error| QuorumError::Io(format!("write {name}: {error}")))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn change(status: &str, path: &str) -> FileChange {
        FileChange {
            status: status.into(),
            path: path.into(),
            old_path: None,
        }
    }

    #[test]
    fn name_status_parses_renames_and_drops_a_cut_record() {
        let listing = b"M\0a\0R100\0old\0new\0A\0par";
        let files = parse_name_status(listing, true).unwrap();
        assert_eq!(files.len(), 2);
        assert_eq!(files[1].path, b"new");
        assert_eq!(files[1].old_path.as_deref(), Some(&b"old"[..]));
        assert!(parse_name_status(b"M\0a\0R100\0old\0", false).is_err());
    }

    #[test]
    fn truncate_patch_keeps_whole_patches_and_lists_the_rest() {
        let patch = b"diff --git a/a b/a\n+diff --git x\ndiff --git a/b b/b\n+partial";
        let files = [change("M", "a"), change("M", "b"), change("A", "c")];
        let out = String::from_utf8(truncate_patch(patch, &files, false, 10)).unwrap();
        assert!(
            out.starts_with("diff --git a/a b/a\n+diff --git x\nTRUNCATED:"),
            "{out}"
        );
        assert!(out.ends_with("omitted paths:\nb\nc\n"), "{out}");
    }

    #[test]
    fn truncate_patch_counts_both_patches_of_a_typechange() {
        // [T a, M y] cut inside y: a's deletion and creation are whole.
        let patch = b"diff --git a/a b/a\n-x\ndiff --git a/a b/a\n+y\ndiff --git a/y b/y\n+par";
        let files = [change("T", "a"), change("M", "y")];
        let out = String::from_utf8(truncate_patch(patch, &files, false, 10)).unwrap();
        assert!(
            out.starts_with("diff --git a/a b/a\n-x\ndiff --git a/a b/a\n+y\nTRUNCATED:"),
            "{out}"
        );
        assert!(out.ends_with("omitted paths:\ny\n"), "{out}");

        // Cut inside a's creation: the half-kept typechange is omitted.
        let patch = b"diff --git a/a b/a\n-x\ndiff --git a/a b/a\n+par";
        let out = String::from_utf8(truncate_patch(patch, &files, false, 10)).unwrap();
        assert!(out.starts_with("TRUNCATED:"), "{out}");
        assert!(out.ends_with("omitted paths:\na\ny\n"), "{out}");
    }
}

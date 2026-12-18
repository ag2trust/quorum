//! Startup verification of the private repository (technical spec, "Private
//! repository"; plan §7). Each refusal is [`QuorumError::Io`], exit 3: a
//! tampered or misplaced private repository is daemon state corruption, not a
//! usage error.
//!
//! - **Overlap.** The private repository must not contain, or lie inside,
//!   `repo_dir`, `worktree_base`, `log_dir`, or the staging directory.
//! - **Staging device.** The staging directory must be on the private
//!   repository's filesystem.
//! - **Absent entries.** `hooks/`, `info/attributes`, `info/exclude`,
//!   `info/grafts`, `shallow`, `objects/info/alternates`, and
//!   `objects/info/http-alternates` must not exist (a dangling symlink counts).
//! - **Config allowlist.** `config` may hold only the keys the daemon writes,
//!   with exactly the values it writes, plus the keys `git init` itself writes
//!   on some platforms. Any other key, including `include.path`, is refused.

use std::collections::HashSet;
use std::io::ErrorKind;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};

use super::QUORUM_CONFIG;
use crate::error::{QuorumError, Result};
use crate::git::ObjectFormat;

/// Entries, relative to the private repository, that must be absent.
pub const ABSENT_ENTRIES: &[&str] = &[
    "hooks",
    "info/attributes",
    "info/exclude",
    "info/grafts",
    "shallow",
    "objects/info/alternates",
    "objects/info/http-alternates",
];

/// Boolean keys `git init` writes on some platforms.
const PLATFORM_BOOL_KEYS: &[&str] = &[
    "core.filemode",
    "core.ignorecase",
    "core.precomposeunicode",
    "core.symlinks",
];

/// Paths the private repository must not overlap.
#[derive(Clone, Debug)]
pub struct VerifyPaths {
    pub repo_dir: PathBuf,
    pub worktree_base: PathBuf,
    pub log_dir: PathBuf,
    pub staging_dir: PathBuf,
}

fn refuse(repo: &Path, what: impl std::fmt::Display) -> QuorumError {
    QuorumError::Io(format!("private repository {}: {what}", repo.display()))
}

/// Refuse a private repository that contains or lies inside another managed
/// path. Paths are compared after resolving symlinks in their longest
/// existing prefix.
pub(super) fn check_overlap(repo: &Path, paths: &VerifyPaths) -> Result<()> {
    let private = normalize(repo)?;
    for (name, other) in [
        ("repo_dir", &paths.repo_dir),
        ("worktree_base", &paths.worktree_base),
        ("log_dir", &paths.log_dir),
        ("staging directory", &paths.staging_dir),
    ] {
        let other_norm = normalize(other)?;
        if private.starts_with(&other_norm) || other_norm.starts_with(&private) {
            return Err(refuse(repo, format!("overlaps {name} {}", other.display())));
        }
    }
    Ok(())
}

/// Refuse a staging directory on another filesystem than the private
/// repository.
pub(super) fn check_staging_device(
    repo: &Path,
    paths: &VerifyPaths,
    device_of: &dyn Fn(&Path) -> Result<u64>,
) -> Result<()> {
    let private = device_of(repo)?;
    let staging = device_of(&paths.staging_dir)?;
    if private != staging {
        return Err(refuse(
            repo,
            format!(
                "staging directory {} is on device {staging}, not the private repository's \
                 device {private}",
                paths.staging_dir.display()
            ),
        ));
    }
    Ok(())
}

/// Device id of `path`, or of its nearest existing ancestor when `path` does
/// not exist yet (the daemon creates it there).
pub(super) fn device_of(path: &Path) -> Result<u64> {
    let mut current = path;
    loop {
        match std::fs::metadata(current) {
            Ok(meta) => return Ok(meta.dev()),
            Err(error) if error.kind() == ErrorKind::NotFound => {
                current = match current.parent() {
                    Some(parent) if !parent.as_os_str().is_empty() => parent,
                    Some(_) => Path::new("."),
                    None => {
                        return Err(QuorumError::Io(format!(
                            "no existing ancestor of {}",
                            path.display()
                        )))
                    }
                };
            }
            Err(error) => {
                return Err(QuorumError::Io(format!(
                    "inspect {}: {error}",
                    current.display()
                )))
            }
        }
    }
}

/// Refuse any entry of [`ABSENT_ENTRIES`] that exists.
pub(super) fn check_absent_entries(repo: &Path) -> Result<()> {
    let meta = std::fs::metadata(repo)
        .map_err(|error| refuse(repo, format!("cannot inspect: {error}")))?;
    if !meta.is_dir() {
        return Err(refuse(repo, "is not a directory"));
    }
    for entry in ABSENT_ENTRIES {
        match std::fs::symlink_metadata(repo.join(entry)) {
            Ok(_) => {
                return Err(refuse(
                    repo,
                    format!("{entry} must be absent; refusing tampered state"),
                ))
            }
            Err(error) if error.kind() == ErrorKind::NotFound => {}
            Err(error) => return Err(refuse(repo, format!("inspect {entry}: {error}"))),
        }
    }
    Ok(())
}

/// Check `git config --local --no-includes -z --list` output against the
/// allowlist.
pub(super) fn check_config(repo: &Path, format: ObjectFormat, listing: &[u8]) -> Result<()> {
    let mut seen = HashSet::new();
    for entry in listing.split(|b| *b == 0).filter(|e| !e.is_empty()) {
        let entry = std::str::from_utf8(entry)
            .map_err(|_| refuse(repo, "config holds a non-UTF-8 entry"))?;
        // `-z` prints `key\nvalue`; a key with no value has no newline.
        let (key, value) = entry.split_once('\n').unwrap_or((entry, ""));
        if !seen.insert(key.to_string()) {
            return Err(refuse(
                repo,
                format!("config key {key} is set more than once"),
            ));
        }
        if !allowed(key, value, format) {
            return Err(refuse(
                repo,
                format!("config key {key} = {value:?} is not allowlisted; refusing tampered state"),
            ));
        }
    }
    for (key, _) in QUORUM_CONFIG {
        if !seen.contains(*key) {
            return Err(refuse(repo, format!("config key {key} is missing")));
        }
    }
    let format_key = seen.contains("extensions.objectformat");
    if format == ObjectFormat::Sha256 && !format_key {
        return Err(refuse(
            repo,
            "config lacks extensions.objectformat = sha256",
        ));
    }
    Ok(())
}

fn allowed(key: &str, value: &str, format: ObjectFormat) -> bool {
    if let Some((_, expected)) = QUORUM_CONFIG.iter().find(|(k, _)| *k == key) {
        return value == *expected;
    }
    if PLATFORM_BOOL_KEYS.contains(&key) {
        return matches!(value, "true" | "false");
    }
    match (key, format) {
        ("core.repositoryformatversion", ObjectFormat::Sha1) => matches!(value, "0" | "1"),
        ("core.repositoryformatversion", ObjectFormat::Sha256) => value == "1",
        ("extensions.objectformat", ObjectFormat::Sha1) => value == "sha1",
        ("extensions.objectformat", ObjectFormat::Sha256) => value == "sha256",
        _ => false,
    }
}

/// Resolve symlinks in the longest existing prefix of `path` and append the
/// rest. A `..` in the nonexistent remainder is refused: it cannot be resolved
/// without the filesystem.
fn normalize(path: &Path) -> Result<PathBuf> {
    let mut existing = path;
    let mut rest = Vec::new();
    loop {
        match std::fs::canonicalize(existing) {
            Ok(mut resolved) => {
                for component in rest.iter().rev() {
                    resolved.push(component);
                }
                return Ok(resolved);
            }
            Err(error) if error.kind() == ErrorKind::NotFound => {
                let name = existing.file_name().ok_or_else(|| {
                    QuorumError::Io(format!("cannot resolve path {}", path.display()))
                })?;
                rest.push(name.to_owned());
                existing = match existing.parent() {
                    Some(parent) if !parent.as_os_str().is_empty() => parent,
                    Some(_) => Path::new("."),
                    None => {
                        return Err(QuorumError::Io(format!(
                            "cannot resolve path {}",
                            path.display()
                        )))
                    }
                };
            }
            Err(error) => {
                return Err(QuorumError::Io(format!(
                    "resolve {}: {error}",
                    path.display()
                )))
            }
        }
    }
}

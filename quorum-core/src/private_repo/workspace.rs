//! Clone-mode workspace seeding (technical spec, "Workspace lifecycle" §2
//! "Seed" and the seed-variant table; implementation plan §9).
//!
//! [`Workspace::seed`] builds a writing role's workspace in the staging
//! directory, `<worktree_base>/.staging`, and hands it over with one
//! no-replace rename to `<worktree_base>/<name>`:
//!
//! 1. `git init --bare --template=<empty dir>` creates `<staging>/<name>/.git`
//!    with no hooks directory.
//! 2. Under the private repository's manager mutex, a first run writes
//!    `refs/quorum/tasks/<id>/base` (create-only), then a `file://` fetch
//!    copies the variant's refs. The pack protocol copies objects, so no
//!    object file is hardlinked to the private repository.
//! 3. `HEAD` names `refs/heads/<branch>`, and `read-tree --reset -u` checks
//!    out the seeded commit (for a recover ref, the snapshot tree, after
//!    which the index is reset to the snapshot's parent). For that step only,
//!    the configuration names the staging work tree (`core.worktree`), since
//!    every command names its repository with `--git-dir` alone.
//! 4. The configuration is rewritten to hold only the operator identity (plus
//!    the object-format extension a SHA-256 repository cannot be read
//!    without). The workspace has no remote.
//! 5. A no-replace rename (`renameat2(RENAME_NOREPLACE)` on Linux,
//!    `renamex_np(RENAME_EXCL)` on macOS) makes the workspace visible at the
//!    target. A pre-existing target entry, even an empty directory a run
//!    created, fails the seed and is left untouched.
//!
//! Every git process runs through the hardened local profile: no hooks,
//! filters, drivers, fsmonitor, or signature programs, and no global or
//! system configuration. Every command but the file-writing `read-tree -u`
//! runs with the empty tree as its attribute source. That checkout runs
//! without `GIT_ATTR_SOURCE` ([`LocalGit::checkout_command`]), so the tree's
//! own `eol` and `working-tree-encoding` attributes apply, as a work-tree
//! checkout would apply them. No configuration it reads defines a filter or
//! driver, so an attribute can select only built-in behavior. The daemon never
//! chmods a seeded tree; it may hold symlinks from hostile content.
//!
//! A failed seed deletes its staging entry (`remove_dir_all` removes symlinks
//! without following them). [`Workspace`] records the seeded SHAs and the
//! variant's start and exclude sets; persisting them is the caller's job.
//!
//! [`Workspace::retire`] moves a superseded workspace, with one no-replace
//! rename, to `<worktree_base>/.retired/<name>-<unix time>` (technical spec,
//! "Workspace lifecycle" §9 "Cleanup"); the retention sweep deletes it later.
//! Retirement runs no git, follows no symlink, and opens nothing inside the
//! tree. Its one permission change is the workspace root's owner write bit,
//! set through a descriptor opened with `O_NOFOLLOW | O_DIRECTORY` (the
//! technical spec's removal pattern) when a run has removed it: moving a
//! directory to another parent rewrites its `..` entry, which the kernel
//! permits only with write permission on that directory. Nothing inside the
//! tree is chmodded, and nothing is chmodded through a path.
//! [`Workspace::list`] is the reconciliation enumeration: the direct children
//! of `worktree_base`, without `.retired` and `.staging`.
//!
//! [`Workspace::export_tree`] ([`export`]) builds a read-only role's
//! workspace instead: the exported tree of one frozen commit, with no `.git`,
//! extracted by a Rust no-follow tar extractor in staging and handed over
//! with the same no-replace rename.

use std::ffi::{CString, OsStr, OsString};
use std::io::{ErrorKind, Write};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::process::Output;
use std::time::Duration;

pub mod export;

use super::{PrivateRepo, LOCAL_TIMEOUT, OUTPUT_LIMIT};
use crate::error::{QuorumError, Result};
use crate::git::{
    validate_ref_name, validate_sha, GitCommand, HardenedGit, LocalGit, ObjectFormat,
};

/// Staging directory name inside `worktree_base` (`main.rs`
/// `CLONE_STAGING_DIR_NAME`): the no-replace rename stays on one filesystem.
pub const STAGING_DIR_NAME: &str = ".staging";

/// Directory inside `worktree_base` that holds retired workspaces until the
/// retention sweep deletes them. Reconciliation never lists it or its
/// contents as workspaces.
pub const RETIRED_DIR_NAME: &str = ".retired";

/// Timeout for the seeding fetch and checkout, which scale with the
/// repository.
const SEED_TIMEOUT: Duration = Duration::from_secs(300);

/// Options on the seeding fetch: no tags, no `FETCH_HEAD`, no maintenance, no
/// submodules, and an all-or-nothing ref update.
const FETCH_OPTIONS: &[&str] = &[
    "--quiet",
    "--no-tags",
    "--no-write-fetch-head",
    "--no-auto-maintenance",
    "--no-recurse-submodules",
    "--atomic",
];

/// The operator identity, the only configuration a workspace holds.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Identity {
    pub name: String,
    pub email: String,
}

/// Where a workspace goes and what it is called.
#[derive(Clone, Debug)]
pub struct SeedTarget<'a> {
    /// Absolute `worktree_base`; it must exist.
    pub worktree_base: &'a Path,
    /// The workspace directory name: one path component that does not start
    /// with `.` (`.staging` and `.retired` are reserved).
    pub name: &'a str,
    /// The task branch, seeded as `refs/heads/<branch>`.
    pub branch: &'a str,
    /// The base branch, seeded as `refs/remotes/origin/<base>` from the
    /// private repository's ref of the same name.
    pub base: &'a str,
    pub identity: &'a Identity,
}

/// The seed-variant table rows that produce a clone. Every ref named here is
/// a full ref name in the private repository; a fetch can name only refs,
/// since the private repository allows no unadvertised object in a want.
///
/// A reused rework workspace is not seeded; see [`Workspace::reused`].
/// Read-only roles get an exported tree, not a clone.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SeedVariant {
    /// First worker run: the verified base tip, also written (create-only) to
    /// `refs/quorum/tasks/<id>/base`. Start: base. Exclude: base, upstream
    /// tip.
    FirstRun { task_id: i64, base_sha: String },
    /// Rework or retry with the workspace missing:
    /// `refs/quorum/tasks/<id>/head`. Start: imported head. Exclude: imported
    /// head, new upstream tip.
    ReworkMissing { task_id: i64 },
    /// Continuation worker after a clean base merge: the daemon-made merge
    /// commit, named by `merge_ref`. Start: the merge. Exclude: the merge,
    /// upstream tip.
    ContinuationMerge { merge_ref: String },
    /// Continuation worker or sync judgment with a conflict: `<ours>` on the
    /// branch and `<theirs>` as `refs/remotes/origin/<theirs_branch>`. Start:
    /// both. Exclude: `<ours>`, `<theirs>`, upstream tip. When
    /// `theirs_branch` is the base branch, `<theirs>` is the upstream tip the
    /// workspace receives.
    Conflict {
        ours_ref: String,
        theirs_ref: String,
        theirs_branch: String,
    },
    /// Resume from a recover ref: the branch is the snapshot's parent, the
    /// snapshot tree is checked out, and the index is the parent's, which
    /// reproduces the uncommitted changes. Start: the parent. Exclude: the
    /// parent, upstream tip.
    Recover { recover_ref: String },
}

/// A seeded (or reused) workspace and the SHAs recorded for it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Workspace {
    pub path: PathBuf,
    pub branch: String,
    /// `refs/heads/<branch>` as seeded.
    pub head: String,
    /// The first seed's base (`seeded_base_sha`); first runs only.
    pub seeded_base_sha: Option<String>,
    /// The `origin/<base>` tip the workspace holds (`seeded_upstream_sha`).
    pub seeded_upstream_sha: String,
    /// Commits the delivered tip must descend from.
    pub start: Vec<String>,
    /// The export declaration's exclude set, without duplicates.
    pub exclude: Vec<String>,
}

impl Workspace {
    /// Seed `variant` into `<worktree_base>/.staging/<name>` and rename it,
    /// without replacing anything, to `<worktree_base>/<name>` (see the
    /// module documentation). Invalid input is exit 2; every other failure,
    /// including an existing target, is exit 3 and leaves no staging entry.
    pub fn seed(
        hardened: &HardenedGit,
        repo: &PrivateRepo,
        target: &SeedTarget<'_>,
        variant: &SeedVariant,
    ) -> Result<Workspace> {
        validate_target(target)?;
        validate_variant(variant)?;
        if !repo.path().is_absolute() {
            return Err(QuorumError::BadInput(format!(
                "private repository path {} must be absolute",
                repo.path().display()
            )));
        }
        let staging = target.worktree_base.join(STAGING_DIR_NAME);
        ensure_reserved_dir(&staging)?;
        let stage = staging.join(target.name);
        std::fs::DirBuilder::new()
            .mode(0o755)
            .create(&stage)
            .map_err(|error| {
                QuorumError::Io(format!("create staging entry {}: {error}", stage.display()))
            })?;
        let destination = target.worktree_base.join(target.name);
        let seeded = build(hardened, repo, target, variant, &stage).and_then(|mut workspace| {
            rename_noreplace(&stage, &destination).map_err(|error| {
                let what = if error.kind() == ErrorKind::AlreadyExists {
                    "already exists; refusing to replace it".to_string()
                } else {
                    error.to_string()
                };
                QuorumError::Io(format!(
                    "rename seeded workspace {} to {}: target {what}",
                    stage.display(),
                    destination.display()
                ))
            })?;
            workspace.path = destination;
            Ok(workspace)
        });
        match seeded {
            Ok(workspace) => Ok(workspace),
            Err(error) => match std::fs::remove_dir_all(&stage) {
                Ok(()) => Err(error),
                Err(cleanup) => Err(QuorumError::Io(format!(
                    "{error}; removing staging entry {} also failed: {cleanup}",
                    stage.display()
                ))),
            },
        }
    }

    /// The record of a rework or retry run that reuses its workspace: the
    /// daemon does not touch it. Start: imported head. Exclude: imported
    /// head, `seeded_upstream_sha` (the upstream tip the workspace actually
    /// holds).
    pub fn reused(
        path: impl Into<PathBuf>,
        branch: &str,
        imported_head: &str,
        seeded_upstream_sha: &str,
    ) -> Result<Workspace> {
        validate_ref_name(&branch_ref(branch))?;
        validate_sha(imported_head)?;
        validate_sha(seeded_upstream_sha)?;
        Ok(Workspace {
            path: path.into(),
            branch: branch.to_string(),
            head: imported_head.to_string(),
            seeded_base_sha: None,
            seeded_upstream_sha: seeded_upstream_sha.to_string(),
            start: vec![imported_head.to_string()],
            exclude: dedup([imported_head, seeded_upstream_sha]),
        })
    }
}

/// The type of a `worktree_base` entry, read without following a symlink.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EntryKind {
    Directory,
    /// Reconciliation unlinks a top-level symlink; it never follows one.
    Symlink,
    Other,
}

/// A direct child of `worktree_base` that reconciliation treats as a
/// workspace (see [`Workspace::list`]).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WorkspaceEntry {
    pub name: OsString,
    pub path: PathBuf,
    pub kind: EntryKind,
}

impl Workspace {
    /// Move `<worktree_base>/<name>` out of the live namespace to
    /// `<worktree_base>/.retired/<name>-<retired_at>` (`retired_at` in unix
    /// seconds) with a no-replace rename, creating `.retired` (mode 0700) if
    /// needed. Returns the retired path.
    ///
    /// Retirement runs no git, never follows a symlink (the rename moves a
    /// symlink itself), and never opens or reads an entry inside the tree (so
    /// a FIFO cannot block it). Moving a directory to another parent rewrites
    /// its `..` entry, which the kernel permits only with write permission on
    /// that directory, so when a run has removed the root's owner write bit,
    /// retirement sets that one bit with `fchmod` on a descriptor of the root
    /// opened with `O_NOFOLLOW | O_DIRECTORY | O_NONBLOCK`. The retired root
    /// keeps the bit (the retention sweep needs it); nothing inside the tree
    /// is chmodded. Invalid input is exit 2. Every other failure is exit 3 and
    /// leaves the workspace where it was, with its root's mode put back: an
    /// existing retired entry of the same name, a `.retired` that is not a
    /// real directory, and a root the daemon cannot `fchmod`.
    pub fn retire(
        worktree_base: &Path,
        name: impl AsRef<OsStr>,
        retired_at: u64,
    ) -> Result<PathBuf> {
        let name = name.as_ref();
        validate_entry_name(name)?;
        if !worktree_base.is_absolute() {
            return Err(QuorumError::BadInput(format!(
                "worktree_base {} must be absolute",
                worktree_base.display()
            )));
        }
        let retired = worktree_base.join(RETIRED_DIR_NAME);
        ensure_reserved_dir(&retired)?;
        let source = worktree_base.join(name);
        let mut retired_name = name.to_os_string();
        retired_name.push(format!("-{retired_at}"));
        let destination = retired.join(retired_name);
        let opened_root = make_root_movable(&source)?;
        if let Err(error) = rename_noreplace(&source, &destination) {
            let what = if error.kind() == ErrorKind::AlreadyExists {
                "target already exists; refusing to replace it".to_string()
            } else {
                error.to_string()
            };
            let mut message = format!(
                "retire workspace {} to {}: {what}",
                source.display(),
                destination.display()
            );
            if let Some((root, mode)) = opened_root {
                if let Err(restore) = root.set_permissions(std::fs::Permissions::from_mode(mode)) {
                    message.push_str(&format!(
                        "; restoring mode {mode:o} on the workspace root also failed: {restore}"
                    ));
                }
            }
            return Err(QuorumError::Io(message));
        }
        Ok(destination)
    }

    /// The direct children of `worktree_base` that reconciliation compares
    /// with durable allocations, sorted by name. `.retired` and `.staging`
    /// (whatever their type) are never listed, so neither they nor anything
    /// inside them is ever reconciled as a workspace. Entries are typed
    /// without following symlinks and are never opened. A missing
    /// `worktree_base` has no workspaces.
    pub fn list(worktree_base: &Path) -> Result<Vec<WorkspaceEntry>> {
        let io = |what: &str, error: std::io::Error| {
            QuorumError::Io(format!("{what} {}: {error}", worktree_base.display()))
        };
        let entries = match std::fs::read_dir(worktree_base) {
            Ok(entries) => entries,
            Err(error) if error.kind() == ErrorKind::NotFound => return Ok(Vec::new()),
            Err(error) => return Err(io("list worktree_base", error)),
        };
        let mut out = Vec::new();
        for entry in entries {
            let entry = entry.map_err(|error| io("list worktree_base", error))?;
            let name = entry.file_name();
            if name == RETIRED_DIR_NAME || name == STAGING_DIR_NAME {
                continue;
            }
            // `DirEntry::file_type` does not follow a symlink.
            let file_type = entry
                .file_type()
                .map_err(|error| io("inspect an entry of", error))?;
            let kind = if file_type.is_symlink() {
                EntryKind::Symlink
            } else if file_type.is_dir() {
                EntryKind::Directory
            } else {
                EntryKind::Other
            };
            out.push(WorkspaceEntry {
                path: entry.path(),
                name,
                kind,
            });
        }
        out.sort_by(|a, b| a.name.cmp(&b.name));
        Ok(out)
    }
}

/// Give a workspace root that is a real directory its owner write bit, so
/// [`rename_noreplace`] can move it to another parent. The root is opened
/// with `O_NOFOLLOW | O_DIRECTORY | O_NONBLOCK` and changed only through that
/// descriptor (`File::set_permissions` is `fchmod`), so a symlink, FIFO, or
/// other non-directory root is never opened or followed and is left to the
/// rename, which moves the entry itself. Returns the descriptor and the
/// root's previous mode when it changed the mode, so a failed rename can put
/// it back.
fn make_root_movable(root: &Path) -> Result<Option<(std::fs::File, u32)>> {
    let opened = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_NONBLOCK | libc::O_CLOEXEC)
        .open(root);
    let file = match opened {
        Ok(file) => file,
        // A symlink (`ELOOP`) or non-directory root: nothing to change. A
        // missing root fails loudly at the rename.
        Err(error)
            if matches!(
                error.raw_os_error(),
                Some(libc::ELOOP | libc::ENOTDIR | libc::ENOENT)
            ) =>
        {
            return Ok(None)
        }
        Err(error) => {
            return Err(QuorumError::Io(format!(
                "open workspace root {}: {error}",
                root.display()
            )))
        }
    };
    let io = |what: &str, error: std::io::Error| {
        QuorumError::Io(format!("{what} workspace root {}: {error}", root.display()))
    };
    let mode = file
        .metadata()
        .map_err(|error| io("inspect", error))?
        .permissions()
        .mode()
        & 0o7777;
    if mode & 0o200 != 0 {
        return Ok(None);
    }
    file.set_permissions(std::fs::Permissions::from_mode(mode | 0o200))
        .map_err(|error| io("restore the owner write bit on", error))?;
    Ok(Some((file, mode)))
}

/// A `worktree_base` entry name [`Workspace::retire`] accepts: one path
/// component that is neither reserved nor `.`/`..`.
fn validate_entry_name(name: &OsStr) -> Result<()> {
    let bytes = name.as_bytes();
    if bytes.is_empty()
        || name == "."
        || name == ".."
        || name == RETIRED_DIR_NAME
        || name == STAGING_DIR_NAME
        || bytes.contains(&b'/')
        || bytes.contains(&0)
    {
        return Err(QuorumError::BadInput(format!(
            "invalid workspace name {name:?}"
        )));
    }
    Ok(())
}

/// Everything before the rename. `path` in the result is the staging entry.
fn build(
    hardened: &HardenedGit,
    repo: &PrivateRepo,
    target: &SeedTarget<'_>,
    variant: &SeedVariant,
    stage: &Path,
) -> Result<Workspace> {
    let format = repo.object_format();
    let git_dir = stage.join(".git");
    let git = hardened.local(&git_dir, format);
    let mut template = std::ffi::OsString::from("--template=");
    template.push(hardened.empty_dir());
    run_checked(
        "init",
        git.command("init")
            .args(["--bare", "--quiet"])
            .arg(template)
            .arg(match format {
                ObjectFormat::Sha1 => "--object-format=sha1",
                ObjectFormat::Sha256 => "--object-format=sha256",
            }),
        LOCAL_TIMEOUT,
    )?;

    let branch = branch_ref(target.branch);
    let upstream = format!("refs/remotes/origin/{}", target.base);
    let (source, theirs) = match variant {
        SeedVariant::FirstRun { task_id, .. } => (base_ref(*task_id), None),
        SeedVariant::ReworkMissing { task_id } => (super::task_head_ref(*task_id), None),
        SeedVariant::ContinuationMerge { merge_ref } => (merge_ref.clone(), None),
        SeedVariant::Conflict {
            ours_ref,
            theirs_ref,
            theirs_branch,
        } => (
            ours_ref.clone(),
            Some((
                theirs_ref.clone(),
                format!("refs/remotes/origin/{theirs_branch}"),
            )),
        ),
        SeedVariant::Recover { recover_ref } => (recover_ref.clone(), None),
    };
    let mut refspecs = vec![format!("{source}:{branch}")];
    match &theirs {
        Some((theirs_ref, dest)) if *dest == upstream => {
            refspecs.push(format!("{theirs_ref}:{dest}"));
        }
        Some((theirs_ref, dest)) => {
            refspecs.push(format!("{theirs_ref}:{dest}"));
            refspecs.push(format!("{upstream}:{upstream}"));
        }
        None => refspecs.push(format!("{upstream}:{upstream}")),
    }
    let mut url = std::ffi::OsString::from("file://");
    url.push(repo.path());

    let guard = repo.guard();
    if let SeedVariant::FirstRun { task_id, base_sha } = variant {
        write_base_ref(repo, &guard, &base_ref(*task_id), base_sha)?;
    }
    let mut fetch = git.command("fetch").args(FETCH_OPTIONS).data(url);
    for refspec in &refspecs {
        fetch = fetch.data(refspec);
    }
    let fetched = run_checked("fetch", fetch, SEED_TIMEOUT);
    drop(guard);
    fetched?;

    run_checked(
        "symbolic-ref",
        git.command("symbolic-ref").data("HEAD").ref_name(&branch)?,
        LOCAL_TIMEOUT,
    )?;
    let fetched_head = resolve_commit(&git, &branch)?;
    let upstream_sha = resolve_commit(&git, &upstream)?;
    let mut index = None;
    let (head, start, exclude) = match variant {
        SeedVariant::FirstRun { base_sha, .. } => {
            if fetched_head != *base_sha {
                return Err(QuorumError::Io(format!(
                    "seeded branch is {fetched_head}, not the base {base_sha}"
                )));
            }
            (
                fetched_head.clone(),
                vec![fetched_head.clone()],
                dedup([fetched_head.as_str(), &upstream_sha]),
            )
        }
        SeedVariant::ReworkMissing { .. } | SeedVariant::ContinuationMerge { .. } => (
            fetched_head.clone(),
            vec![fetched_head.clone()],
            dedup([fetched_head.as_str(), &upstream_sha]),
        ),
        SeedVariant::Conflict { .. } => {
            let (_, dest) = theirs.as_ref().expect("conflict variant names theirs");
            let theirs_sha = resolve_commit(&git, dest)?;
            (
                fetched_head.clone(),
                vec![fetched_head.clone(), theirs_sha.clone()],
                dedup([fetched_head.as_str(), &theirs_sha, &upstream_sha]),
            )
        }
        SeedVariant::Recover { .. } => {
            let parent = resolve_commit(&git, &format!("{fetched_head}^1"))?;
            run_checked(
                "update-ref",
                git.command("update-ref")
                    .arg("--no-deref")
                    .ref_name(&branch)?
                    .sha(&parent)?
                    .sha(&fetched_head)?,
                LOCAL_TIMEOUT,
            )?;
            index = Some(parent.clone());
            (
                parent.clone(),
                vec![parent.clone()],
                dedup([parent.as_str(), &upstream_sha]),
            )
        }
    };
    // A recover seed checks out the snapshot tree, then resets the index to
    // the parent (`index`); every other variant checks out the branch.
    let checkout = if index.is_some() {
        &fetched_head
    } else {
        &head
    };

    write_config(&git_dir, format, Some(stage), None)?;
    run_checked(
        "read-tree",
        git.checkout_command("read-tree")
            .args(["--reset", "-u"])
            .sha(checkout)?,
        SEED_TIMEOUT,
    )?;
    if let Some(parent) = index {
        run_checked(
            "read-tree",
            git.command("read-tree").sha(&parent)?,
            SEED_TIMEOUT,
        )?;
    }
    write_config(&git_dir, format, None, Some(target.identity))?;
    if std::fs::symlink_metadata(git_dir.join("hooks")).is_ok() {
        return Err(QuorumError::Io(format!(
            "seeded workspace {} has a hooks directory",
            stage.display()
        )));
    }
    Ok(Workspace {
        path: stage.to_path_buf(),
        branch: target.branch.to_string(),
        head,
        seeded_base_sha: matches!(variant, SeedVariant::FirstRun { .. })
            .then(|| fetched_head.clone()),
        seeded_upstream_sha: upstream_sha,
        start,
        exclude,
    })
}

/// `refs/quorum/tasks/<task_id>/base`.
pub fn base_ref(task_id: i64) -> String {
    format!("refs/quorum/tasks/{task_id}/base")
}

fn branch_ref(branch: &str) -> String {
    format!("refs/heads/{branch}")
}

/// Create `base_ref` at `base_sha` in the private repository, or accept it
/// already naming `base_sha` (a retried first seed). Any other value is
/// refused: the first seed's base never moves.
fn write_base_ref(
    repo: &PrivateRepo,
    guard: &std::sync::MutexGuard<'_, ()>,
    base_ref: &str,
    base_sha: &str,
) -> Result<()> {
    match repo.resolve_locked(guard, &format!("{base_sha}^{{commit}}"))? {
        Some(commit) if commit == base_sha => {}
        _ => {
            return Err(QuorumError::Io(format!(
                "base {base_sha} is not a commit in the private repository"
            )))
        }
    }
    match repo.resolve_locked(guard, base_ref)? {
        Some(existing) if existing == base_sha => return Ok(()),
        Some(existing) => {
            return Err(QuorumError::Io(format!(
                "{base_ref} already names {existing}, not {base_sha}"
            )))
        }
        None => {}
    }
    let zero = "0".repeat(base_sha.len());
    let command = repo
        .git
        .command("update-ref")
        .arg("--no-deref")
        .ref_name(base_ref)?
        .sha(base_sha)?
        .sha(&zero)?;
    repo.run_checked(guard, "update-ref", command)?;
    Ok(())
}

/// The commit `rev` names in the workspace repository; a missing one is an
/// error.
fn resolve_commit(git: &LocalGit, rev: &str) -> Result<String> {
    let output = run(
        git.command("rev-parse")
            .args(["--verify", "--quiet"])
            .data(format!("{rev}^{{commit}}")),
        LOCAL_TIMEOUT,
    )?;
    if !output.status.success() {
        return Err(QuorumError::Io(format!(
            "seeded workspace has no commit {rev:?}"
        )));
    }
    let oid = String::from_utf8_lossy(&output.stdout).trim().to_string();
    let expected_len = match git.object_format() {
        ObjectFormat::Sha1 => 40,
        ObjectFormat::Sha256 => 64,
    };
    if oid.len() != expected_len || validate_sha(&oid).is_err() {
        return Err(QuorumError::Io(format!(
            "rev-parse printed an unexpected object id {oid:?}"
        )));
    }
    Ok(oid)
}

/// Replace the workspace configuration. `worktree` adds the checkout-only
/// keys; `identity` writes the identity. A SHA-256 repository always carries
/// its object-format extension.
fn write_config(
    git_dir: &Path,
    format: ObjectFormat,
    worktree: Option<&Path>,
    identity: Option<&Identity>,
) -> Result<()> {
    let mut text = String::new();
    if format == ObjectFormat::Sha256 || worktree.is_some() {
        // Git applies `core.bare` and `core.worktree` only from a config
        // that names a format version.
        text.push_str("[core]\n");
        text.push_str(match format {
            ObjectFormat::Sha1 => "\trepositoryformatversion = 0\n",
            ObjectFormat::Sha256 => "\trepositoryformatversion = 1\n",
        });
        if let Some(worktree) = worktree {
            let worktree = worktree.to_str().ok_or_else(|| {
                QuorumError::BadInput(format!("workspace path {worktree:?} is not UTF-8"))
            })?;
            text.push_str("\tbare = false\n");
            text.push_str(&format!("\tworktree = {}\n", config_value(worktree)?));
        }
    }
    if format == ObjectFormat::Sha256 {
        text.push_str("[extensions]\n\tobjectformat = sha256\n");
    }
    if let Some(identity) = identity {
        text.push_str(&format!(
            "[user]\n\tname = {}\n\temail = {}\n",
            config_value(&identity.name)?,
            config_value(&identity.email)?
        ));
    }
    let path = git_dir.join("config");
    let io = |what: &str, error: std::io::Error| {
        QuorumError::Io(format!("{what} {}: {error}", path.display()))
    };
    std::fs::remove_file(&path).map_err(|error| io("remove", error))?;
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&path)
        .map_err(|error| io("create", error))?;
    file.write_all(text.as_bytes())
        .map_err(|error| io("write", error))
}

/// A double-quoted git config value. A line break or NUL cannot be stored.
fn config_value(value: &str) -> Result<String> {
    if value.contains(['\n', '\r', '\0']) {
        return Err(QuorumError::BadInput(format!(
            "config value {value:?} contains a line break or NUL"
        )));
    }
    Ok(format!(
        "\"{}\"",
        value.replace('\\', "\\\\").replace('"', "\\\"")
    ))
}

fn validate_target(target: &SeedTarget<'_>) -> Result<()> {
    let name = target.name;
    if name.is_empty() || name.starts_with('.') || name.contains(['/', '\0']) {
        return Err(QuorumError::BadInput(format!(
            "invalid workspace name {name:?}"
        )));
    }
    if !target.worktree_base.is_absolute() {
        return Err(QuorumError::BadInput(format!(
            "worktree_base {} must be absolute",
            target.worktree_base.display()
        )));
    }
    validate_ref_name(&branch_ref(target.branch))?;
    validate_ref_name(&format!("refs/remotes/origin/{}", target.base))?;
    for value in [&target.identity.name, &target.identity.email] {
        if value.is_empty() {
            return Err(QuorumError::BadInput("empty workspace identity".into()));
        }
        config_value(value)?;
    }
    Ok(())
}

fn validate_variant(variant: &SeedVariant) -> Result<()> {
    match variant {
        SeedVariant::FirstRun { base_sha, .. } => validate_sha(base_sha),
        SeedVariant::ReworkMissing { .. } => Ok(()),
        SeedVariant::ContinuationMerge { merge_ref } => validate_ref_name(merge_ref),
        SeedVariant::Conflict {
            ours_ref,
            theirs_ref,
            theirs_branch,
        } => {
            validate_ref_name(ours_ref)?;
            validate_ref_name(theirs_ref)?;
            validate_ref_name(&format!("refs/remotes/origin/{theirs_branch}"))
        }
        SeedVariant::Recover { recover_ref } => validate_ref_name(recover_ref),
    }
}

/// Create a reserved directory (`.staging` or `.retired`, mode 0700) or
/// accept an existing real directory; a symlink or other entry is refused
/// without being followed.
fn ensure_reserved_dir(dir: &Path) -> Result<()> {
    match std::fs::DirBuilder::new().mode(0o700).create(dir) {
        Ok(()) => return Ok(()),
        Err(error) if error.kind() == ErrorKind::AlreadyExists => {}
        Err(error) => {
            return Err(QuorumError::Io(format!(
                "create directory {}: {error}",
                dir.display()
            )))
        }
    }
    let meta = std::fs::symlink_metadata(dir).map_err(|error| {
        QuorumError::Io(format!("inspect directory {}: {error}", dir.display()))
    })?;
    if !meta.file_type().is_dir() {
        return Err(QuorumError::Io(format!(
            "{} must be a directory, not a file or symlink",
            dir.display()
        )));
    }
    Ok(())
}

/// Rename `from` to `to`, failing with `AlreadyExists` instead of replacing
/// an existing `to` (plain `rename(2)` replaces an empty directory).
#[cfg(target_os = "linux")]
fn rename_noreplace(from: &Path, to: &Path) -> std::io::Result<()> {
    let from = CString::new(from.as_os_str().as_bytes())?;
    let to = CString::new(to.as_os_str().as_bytes())?;
    // SAFETY: both paths are NUL-terminated and outlive the call; the syscall
    // reads them and writes no memory.
    let rc = unsafe {
        libc::syscall(
            libc::SYS_renameat2,
            libc::AT_FDCWD,
            from.as_ptr(),
            libc::AT_FDCWD,
            to.as_ptr(),
            libc::RENAME_NOREPLACE,
        )
    };
    if rc == 0 {
        Ok(())
    } else {
        Err(std::io::Error::last_os_error())
    }
}

#[cfg(target_os = "macos")]
fn rename_noreplace(from: &Path, to: &Path) -> std::io::Result<()> {
    let from = CString::new(from.as_os_str().as_bytes())?;
    let to = CString::new(to.as_os_str().as_bytes())?;
    // SAFETY: both paths are NUL-terminated and outlive the call.
    let rc = unsafe { libc::renamex_np(from.as_ptr(), to.as_ptr(), libc::RENAME_EXCL) };
    if rc == 0 {
        Ok(())
    } else {
        Err(std::io::Error::last_os_error())
    }
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn rename_noreplace(_from: &Path, _to: &Path) -> std::io::Result<()> {
    Err(std::io::Error::new(
        ErrorKind::Unsupported,
        "no-replace rename is unavailable on this platform",
    ))
}

fn dedup<'a>(shas: impl IntoIterator<Item = &'a str>) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    for sha in shas {
        if !out.iter().any(|seen| seen == sha) {
            out.push(sha.to_string());
        }
    }
    out
}

fn run(command: GitCommand, timeout: Duration) -> Result<Output> {
    command.output_bounded(None, OUTPUT_LIMIT, timeout)
}

fn run_checked(what: &str, command: GitCommand, timeout: Duration) -> Result<Output> {
    let output = run(command, timeout)?;
    if !output.status.success() {
        return Err(QuorumError::Io(format!(
            "workspace seeding git {what} failed ({}): {}",
            output.status,
            String::from_utf8_lossy(&output.stderr).trim()
        )));
    }
    Ok(output)
}

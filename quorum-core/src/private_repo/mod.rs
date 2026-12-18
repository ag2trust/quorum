//! The daemon-private repository used by clone workspace mode.
//!
//! See `docs/2026-11-12-sandboxed-workspace-technical-spec.md` ("Private
//! repository") and §7 of
//! `docs/2026-11-12-sandboxed-workspace-implementation-plan.md`. This module
//! carries `remote_url` validation and derivation ([`url`]), and
//! [`PrivateRepo`]: create, startup verification ([`verify`]), `resolve`, and
//! `is_ancestor`, `tree_entry`, `read_objects`, the hardened transport fetches ([`fetch`]),
//! quarantined, resource-bounded pack indexing ([`quarantine`]), the
//! provenance, membership, and history checks over a quarantine
//! ([`import_checks`]), and the verified import that sequences them through
//! ordered promotion and the task head ref update ([`import`]), and clone-mode
//! workspace seeding in staging with a no-replace handover ([`workspace`]),
//! the review materials for read-only roles ([`review_materials`]), and
//! hardened publication: pins, leased pushes to `remote_url`, cleanup
//! tombstones, and task-ref deletion ([`publish`]).
//!
//! Every local git process on the private repository runs through the
//! hardened [`LocalGit`] profile (cleared environment, `--git-dir` only, no
//! repository or global configuration beyond the repository itself, the
//! empty hooks directory); fetches run through the transport profile. Every
//! command runs under the repository's manager mutex.

pub mod fetch;
pub mod import;
pub mod import_checks;
pub mod publish;
pub mod quarantine;
pub mod review_materials;
pub mod url;
pub mod verify;
pub mod workspace;

use std::io::ErrorKind;
use std::os::unix::fs::DirBuilderExt;
use std::path::Path;
use std::process::Output;
use std::sync::{Mutex, MutexGuard};
use std::time::Duration;

use crate::error::{QuorumError, Result};
use crate::git::{validate_sha, GitCommand, HardenedGit, LocalGit, ObjectFormat};

pub use fetch::FetchSource;
pub use import::{task_head_ref, Expectation, ImportLimits, ImportOutcome};
pub use import_checks::{CheckInputs, Checked, Received};
pub use publish::{publication_ref, PublicationReconcile};
pub use quarantine::{IndexOutcome, IndexedPack, Quarantine};
pub use review_materials::{ReviewLimits, ReviewMaterials};
pub use url::{derive_remote_url, validate_remote_url, RemoteScheme, RemoteUrl};
pub use verify::VerifyPaths;

/// Timeout for one local command on the private repository (`run_git`'s local
/// timeout).
const LOCAL_TIMEOUT: Duration = Duration::from_secs(30);
/// Output bound for the small commands in this module.
const OUTPUT_LIMIT: usize = 64 * 1024;

/// Subcommands [`PrivateRepo::read_objects`] admits: each only reads objects.
pub const READ_ONLY_SUBCOMMANDS: &[&str] = &["cat-file", "diff-tree", "ls-tree", "rev-parse"];

/// Configuration the daemon writes after `git init`, as `git config --list`
/// reports it (section and key lowercased). [`verify`] requires exactly these
/// values.
pub(crate) const QUORUM_CONFIG: &[(&str, &str)] = &[
    ("core.bare", "true"),
    ("core.logallrefupdates", "false"),
    ("gc.auto", "0"),
    ("receive.denycurrentbranch", "refuse"),
    ("uploadpack.allowanysha1inwant", "false"),
    ("uploadpack.allowreachablesha1inwant", "false"),
];

/// The bare repository the daemon alone creates and uses. Owns the manager
/// mutex: every git command on the repository runs while holding it.
#[derive(Debug)]
pub struct PrivateRepo {
    git: LocalGit,
    lock: Mutex<()>,
}

impl PrivateRepo {
    /// A handle on an existing private repository at `path`. Performs no I/O;
    /// call [`PrivateRepo::verify`] before the first command.
    pub fn open(hardened: &HardenedGit, path: impl AsRef<Path>, format: ObjectFormat) -> Self {
        PrivateRepo {
            git: hardened.local(path.as_ref(), format),
            lock: Mutex::new(()),
        }
    }

    /// Create the private repository at `path`, which must not exist: `git
    /// init --bare` with the empty template directory under the hardened local
    /// profile, then the daemon-written configuration ([`QUORUM_CONFIG`]).
    /// The parent directory must exist. Errors map to exit 3.
    pub fn create(
        hardened: &HardenedGit,
        path: impl AsRef<Path>,
        format: ObjectFormat,
    ) -> Result<Self> {
        let path = path.as_ref();
        // A non-recursive create refuses an existing entry, including a
        // symlink, without following it.
        std::fs::DirBuilder::new()
            .mode(0o700)
            .create(path)
            .map_err(|error| {
                let what = if error.kind() == ErrorKind::AlreadyExists {
                    "already exists".to_string()
                } else {
                    error.to_string()
                };
                QuorumError::Io(format!(
                    "create private repository {}: {what}",
                    path.display()
                ))
            })?;
        let repo = Self::open(hardened, path, format);
        let mut template = std::ffi::OsString::from("--template=");
        template.push(hardened.empty_dir());
        let object_format = match format {
            ObjectFormat::Sha1 => "--object-format=sha1",
            ObjectFormat::Sha256 => "--object-format=sha256",
        };
        let guard = repo.guard();
        repo.run_checked(
            &guard,
            "init",
            repo.git
                .command("init")
                .args(["--bare", "--quiet"])
                .arg(template)
                .arg(object_format),
        )?;
        for (key, value) in QUORUM_CONFIG {
            repo.run_checked(
                &guard,
                "config",
                repo.git.command("config").args(["--local", key, value]),
            )?;
        }
        drop(guard);
        Ok(repo)
    }

    pub fn path(&self) -> &Path {
        self.git.git_dir()
    }

    pub fn object_format(&self) -> ObjectFormat {
        self.git.object_format()
    }

    /// Startup verification; see [`verify`]. Leftover import quarantines are
    /// deleted first ([`PrivateRepo::remove_leftover_quarantines`]). Errors
    /// map to exit 3.
    pub fn verify(&self, paths: &VerifyPaths) -> Result<()> {
        self.verify_with_device_probe(paths, &verify::device_of)
    }

    /// [`PrivateRepo::verify`] with an injected device-id probe, so a test can
    /// simulate a staging directory on another filesystem.
    #[doc(hidden)]
    pub fn verify_with_device_probe(
        &self,
        paths: &VerifyPaths,
        device_of: &dyn Fn(&Path) -> Result<u64>,
    ) -> Result<()> {
        self.remove_leftover_quarantines()?;
        verify::check_overlap(self.path(), paths)?;
        verify::check_staging_device(self.path(), paths, device_of)?;
        verify::check_absent_entries(self.path())?;
        let guard = self.guard();
        let output = self.run_checked(
            &guard,
            "config --list",
            self.git
                .command("config")
                .args(["--local", "--no-includes", "-z", "--list"]),
        )?;
        drop(guard);
        verify::check_config(self.path(), self.object_format(), &output.stdout)
    }

    /// Resolve `rev` to the object id it names, or `None` if it names no
    /// object in the repository. `rev` is data after `--end-of-options`.
    pub fn resolve(&self, rev: &str) -> Result<Option<String>> {
        check_rev(rev)?;
        let guard = self.guard();
        let oid = self.resolve_locked(&guard, &format!("{rev}^{{object}}"))?;
        drop(guard);
        Ok(oid)
    }

    /// `rev-parse --verify --quiet <rev>` under a held manager mutex: the
    /// object id, or `None` if `rev` names no object.
    fn resolve_locked(&self, guard: &MutexGuard<'_, ()>, rev: &str) -> Result<Option<String>> {
        let output = self.run(
            guard,
            self.git
                .command("rev-parse")
                .args(["--verify", "--quiet"])
                .data(rev),
        )?;
        match output.status.code() {
            Some(0) => {}
            Some(1) => return Ok(None),
            _ => return Err(failed("rev-parse", &output)),
        }
        let oid = String::from_utf8_lossy(&output.stdout).trim().to_string();
        let expected_len = match self.object_format() {
            ObjectFormat::Sha1 => 40,
            ObjectFormat::Sha256 => 64,
        };
        if oid.len() != expected_len || validate_sha(&oid).is_err() {
            return Err(QuorumError::Io(format!(
                "rev-parse printed an unexpected object id {oid:?}"
            )));
        }
        Ok(Some(oid))
    }

    /// Whether `ancestor` is an ancestor of (or equal to) `descendant`. Both
    /// are data after `--end-of-options`; a missing object is an error.
    pub fn is_ancestor(&self, ancestor: &str, descendant: &str) -> Result<bool> {
        check_rev(ancestor)?;
        check_rev(descendant)?;
        let guard = self.guard();
        let output = self.run(
            &guard,
            self.git
                .command("merge-base")
                .arg("--is-ancestor")
                .data(ancestor)
                .data(descendant),
        )?;
        drop(guard);
        match output.status.code() {
            Some(0) => Ok(true),
            Some(1) => Ok(false),
            _ => Err(failed("merge-base --is-ancestor", &output)),
        }
    }

    /// The entry named exactly `name` directly inside the tree of `treeish`
    /// (a full object name of a commit or tree), or `None` if the tree has no
    /// such entry. One `ls-tree` per call; `name` is a single path component
    /// passed as a `:(literal)` pathspec, so no pathspec magic or wildcard
    /// applies to it. A missing `treeish` is an error.
    pub fn tree_entry(&self, treeish: &str, name: &str) -> Result<Option<TreeEntry>> {
        if name.is_empty()
            || name == "."
            || name == ".."
            || name.contains('/')
            || name.contains('\0')
        {
            return Err(QuorumError::BadInput(format!(
                "invalid tree entry name {name:?}"
            )));
        }
        let command = self
            .git
            .command("ls-tree")
            .arg("-z")
            .sha(treeish)?
            .data(format!(":(literal){name}"));
        let guard = self.guard();
        let output = self.run_checked(&guard, "ls-tree", command)?;
        drop(guard);
        for record in output.stdout.split(|byte| *byte == 0) {
            if record.is_empty() {
                continue;
            }
            let entry = parse_ls_tree_record(record).ok_or_else(|| {
                QuorumError::Io(format!(
                    "ls-tree printed an unexpected record {:?}",
                    String::from_utf8_lossy(record)
                ))
            })?;
            if entry.0 == name.as_bytes() {
                return Ok(Some(entry.1));
            }
        }
        Ok(None)
    }

    /// Run the object read `git <sub> <options> --end-of-options <data>` on
    /// the hardened local profile under the manager mutex, with `stdin`, each
    /// output pipe bounded to `limit` bytes, and the whole run to `timeout`.
    /// `sub` must be one of [`READ_ONLY_SUBCOMMANDS`]; `options` are
    /// daemon-owned. A non-zero exit is returned in the output for the caller
    /// to classify; an overflow (`-byte limit`) or a timeout is an `Err`. For
    /// daemon-side detection that runs the same reads in another scope (LFS
    /// detection).
    pub fn read_objects(
        &self,
        sub: &'static str,
        options: &[&str],
        data: &[&str],
        stdin: Option<Vec<u8>>,
        limit: usize,
        timeout: Duration,
    ) -> Result<Output> {
        if !READ_ONLY_SUBCOMMANDS.contains(&sub) {
            return Err(QuorumError::Io(format!(
                "git {sub} is not a private-repository object read"
            )));
        }
        let command = data
            .iter()
            .fold(self.git.command(sub).args(options), GitCommand::data);
        let guard = self.guard();
        let output = command.output_bounded(stdin, limit, timeout);
        drop(guard);
        output
    }

    /// Acquire the manager mutex. A poisoned lock guards no data, so it is
    /// taken over rather than propagated.
    fn guard(&self) -> MutexGuard<'_, ()> {
        self.lock
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Run `command`; the guard argument proves the manager mutex is held.
    fn run(&self, _guard: &MutexGuard<'_, ()>, command: GitCommand) -> Result<Output> {
        command.output_bounded(None, OUTPUT_LIMIT, LOCAL_TIMEOUT)
    }

    /// [`PrivateRepo::run`], refusing a non-zero exit.
    fn run_checked(
        &self,
        guard: &MutexGuard<'_, ()>,
        what: &str,
        command: GitCommand,
    ) -> Result<Output> {
        let output = self.run(guard, command)?;
        if !output.status.success() {
            return Err(failed(what, &output));
        }
        Ok(output)
    }
}

/// One tree entry as `ls-tree` reports it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TreeEntry {
    /// The octal mode, e.g. `040000`, `100644`, `120000`, `160000`.
    pub mode: String,
    pub oid: String,
}

impl TreeEntry {
    pub const TREE: &'static str = "040000";
    pub const SYMLINK: &'static str = "120000";
    pub const GITLINK: &'static str = "160000";

    pub fn is_regular_file(&self) -> bool {
        self.mode == "100644" || self.mode == "100755"
    }
}

/// `<mode> SP <type> SP <oid> TAB <name>` (one `ls-tree -z` record).
fn parse_ls_tree_record(record: &[u8]) -> Option<(&[u8], TreeEntry)> {
    let tab = record.iter().position(|byte| *byte == b'\t')?;
    let (meta, name) = (&record[..tab], &record[tab + 1..]);
    let meta = std::str::from_utf8(meta).ok()?;
    let mut fields = meta.split(' ');
    let (mode, _kind, oid) = (fields.next()?, fields.next()?, fields.next()?);
    if fields.next().is_some()
        || mode.len() != 6
        || !mode.bytes().all(|byte| (b'0'..=b'7').contains(&byte))
        || validate_sha(oid).is_err()
    {
        return None;
    }
    Some((
        name,
        TreeEntry {
            mode: mode.to_string(),
            oid: oid.to_string(),
        },
    ))
}

/// Refuse a revision git cannot receive as one argument.
fn check_rev(rev: &str) -> Result<()> {
    if rev.is_empty() || rev.contains('\0') {
        return Err(QuorumError::BadInput(format!("invalid revision {rev:?}")));
    }
    Ok(())
}

fn failed(what: &str, output: &Output) -> QuorumError {
    QuorumError::Io(format!(
        "private repository git {what} failed ({}): {}",
        output.status,
        String::from_utf8_lossy(&output.stderr).trim()
    ))
}

//! Verified import of a staged delivery bundle (technical spec, "Import and
//! verify" and "Bundle verification rules" 4–16, plus "Promotion").
//!
//! [`PrivateRepo::import_bundle`] holds the manager mutex from the first read
//! of the staged copy until the staged copy is deleted, so imports are
//! serialized and no other command on the private repository interleaves:
//!
//! 1. the staged copy's size against `max_bundle_bytes` (`oversized-bundle`);
//! 2. [`parse_header`] and then [`prescan`], in Rust, before any git process
//!    starts (rules 4–8);
//! 3. quarantined `index-pack --strict --fix-thin` (rules 9 and 16);
//! 4. provenance, membership, and history checks over the quarantine
//!    (rules 10–15);
//! 5. promotion: the quarantined `.pack` is renamed into `objects/pack/`,
//!    then its `.rev` if present, then its `.idx` last, so a reader never
//!    sees an index without its pack;
//! 6. `update-ref refs/quorum/tasks/<id>/head <tip> <expected-old>`, where
//!    the expected old value is the ref as read under the same mutex hold
//!    (the null object id when the ref does not exist);
//! 7. the quarantine is removed and the staged copy deleted.
//!
//! A rejection removes the quarantine, moves no ref, and deletes the staged
//! copy: a rejected bundle never adds an object or a ref to the private
//! repository. An infrastructure failure (a spawn failure, `ENOSPC`, a
//! filesystem error) also removes the quarantine and moves no ref, but keeps
//! the staged copy for a retry.
//!
//! Import is idempotent. Every import of a staged copy runs every check
//! again; the promotion is then keyed by the pack checksum `index-pack`
//! printed, which names the files `pack-<checksum>.*` and fixes their bytes:
//!
//! - a pack already promoted (every quarantined file present under its name
//!   in `objects/pack/`) is not promoted again;
//! - a partial promotion (a `.pack`, and possibly its `.rev`, without its
//!   `.idx`, as a crash between renames leaves) is redone in the same order,
//!   each rename replacing a file of identical content, `.idx` still last;
//! - a head ref that already names the tip is not updated again; otherwise
//!   `update-ref` runs with the expected-old value read under this hold.
//!
//! So a replay after a crash at any step yields exactly one promoted pack
//! and one ref move. Startup verification removes the leftover quarantine
//! ([`PrivateRepo::remove_leftover_quarantines`]); an orphaned `.pack` is
//! invisible to readers, which find packs through their `.idx`.

use std::fs::File;
use std::io::{BufReader, ErrorKind, Seek, SeekFrom};
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::sync::MutexGuard;

use super::import_checks::CheckInputs;
use super::quarantine::{default_import_limits, validate_run_id, IndexOutcome, IndexedPack};
use super::PrivateRepo;
use crate::bundle::{parse_header, Rejection, RuleCode, ScanError};
use crate::error::{QuorumError, Result};
use crate::git::{self, validate_ref_name, validate_sha, ObjectFormat};
use crate::pack::{prescan, PrescanLimits};

/// Default `max_bundle_bytes` (technical spec, rule 3).
pub const DEFAULT_MAX_BUNDLE_BYTES: u64 = 256 << 20;
/// Default `max_commits` (technical spec, rule 15).
pub const DEFAULT_MAX_COMMITS: u64 = 2_000;

/// Every cap one import enforces.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ImportLimits {
    /// Largest accepted staged copy, and `index-pack --max-input-size`.
    pub max_bundle_bytes: u64,
    /// Largest declared pack entry count (pre-scan).
    pub max_objects: u64,
    /// Largest declared total inflated size (pre-scan).
    pub max_inflated_bytes: u64,
    /// Largest declared object or delta result (pre-scan) and largest
    /// received blob (history).
    pub max_blob_bytes: u64,
    /// Most commits the range may hold.
    pub max_commits: u64,
    /// Process group, timeout, and Linux rlimits of each import git process.
    pub rlimits: git::ImportLimits,
}

impl ImportLimits {
    /// The spec defaults for `max_bundle_bytes`.
    pub fn new(max_bundle_bytes: u64) -> Self {
        let prescan = PrescanLimits::default();
        ImportLimits {
            max_bundle_bytes,
            max_objects: prescan.max_objects,
            max_inflated_bytes: prescan.max_inflated_bytes,
            max_blob_bytes: prescan.max_blob_bytes,
            max_commits: DEFAULT_MAX_COMMITS,
            rlimits: default_import_limits(max_bundle_bytes),
        }
    }

    fn prescan(&self) -> PrescanLimits {
        PrescanLimits {
            max_objects: self.max_objects,
            max_blob_bytes: self.max_blob_bytes,
            max_inflated_bytes: self.max_inflated_bytes,
        }
    }
}

impl Default for ImportLimits {
    fn default() -> Self {
        ImportLimits::new(DEFAULT_MAX_BUNDLE_BYTES)
    }
}

/// The daemon's own record of what one run's delivery must be.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Expectation {
    pub task_id: i64,
    /// Names the import quarantine.
    pub run_id: String,
    /// The task branch; the bundle's single ref must be `refs/heads/<branch>`.
    pub branch: String,
    /// Commits the tip must descend from (the seed-variant table).
    pub starts: Vec<String>,
    /// The export declaration's exclude set.
    pub exclude: Vec<String>,
    pub limits: ImportLimits,
}

/// How an import ended.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ImportOutcome {
    /// Promoted; `refs/quorum/tasks/<id>/head` now names `tip`.
    Imported { tip: String },
    /// The bundle broke a rule; charged to the run. Its rule code and a
    /// detail bounded to [`crate::bundle::MAX_DETAIL_BYTES`].
    Rejected(Rejection),
    /// Not the bundle's fault; the staged copy is kept for a retry.
    Infrastructure { detail: String },
}

impl ImportOutcome {
    /// The rule code of a rejection.
    pub fn rule_code(&self) -> Option<RuleCode> {
        match self {
            ImportOutcome::Rejected(rejection) => Some(rejection.code),
            _ => None,
        }
    }

    fn describe(&self) -> String {
        match self {
            ImportOutcome::Imported { tip } => format!("imported {tip}"),
            ImportOutcome::Rejected(rejection) => format!("rejected ({rejection})"),
            ImportOutcome::Infrastructure { detail } => detail.clone(),
        }
    }
}

/// A test-only crash injection point for [`PrivateRepo::import_bundle_with_fail_point`].
#[doc(hidden)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FailPoint {
    /// Stop as a crash would after the `.pack` (and `.rev`) renames and
    /// before the `.idx` rename: the quarantine and the staged copy stay,
    /// no ref moves, and the outcome is [`ImportOutcome::Infrastructure`].
    CrashBeforeIdx,
}

/// The detail of the outcome a fired [`FailPoint`] returns.
const CRASHED: &str = "fail point: simulated crash before the .idx rename";

/// `refs/quorum/tasks/<task_id>/head`.
pub fn task_head_ref(task_id: i64) -> String {
    format!("refs/quorum/tasks/{task_id}/head")
}

fn rejected(code: RuleCode, detail: impl Into<String>) -> ImportOutcome {
    ImportOutcome::Rejected(Rejection::new(code, detail))
}

fn infra(detail: impl Into<String>) -> ImportOutcome {
    ImportOutcome::Infrastructure {
        detail: detail.into(),
    }
}

fn scanned(error: ScanError) -> ImportOutcome {
    match error {
        ScanError::Rejected(rejection) => ImportOutcome::Rejected(rejection),
        ScanError::Io(error) => infra(format!("read staged copy: {error}")),
    }
}

impl PrivateRepo {
    /// Verify `staged_copy` against `expectation` and, if every rule holds,
    /// promote its pack and move the task's head ref (see the module
    /// documentation). `Err` only for an invalid `expectation` (a daemon
    /// bug; the staged copy is untouched); every other result is an
    /// [`ImportOutcome`].
    pub fn import_bundle(
        &self,
        staged_copy: &Path,
        expectation: &Expectation,
    ) -> Result<ImportOutcome> {
        self.import_bundle_with_fail_point(staged_copy, expectation, None)
    }

    /// [`PrivateRepo::import_bundle`] with an optional injected crash, for
    /// crash-consistency tests only.
    #[doc(hidden)]
    pub fn import_bundle_with_fail_point(
        &self,
        staged_copy: &Path,
        expectation: &Expectation,
        fail_point: Option<FailPoint>,
    ) -> Result<ImportOutcome> {
        let head_ref = validate_expectation(expectation, self.object_format())?;
        let guard = self.guard();
        let outcome = self.import_locked(&guard, staged_copy, expectation, &head_ref, fail_point);
        let outcome = match outcome {
            ImportOutcome::Infrastructure { .. } => outcome,
            ImportOutcome::Imported { .. } | ImportOutcome::Rejected(_) => {
                match std::fs::remove_file(staged_copy) {
                    Ok(()) => outcome,
                    Err(error) => infra(format!(
                        "{}; then delete staged copy {}: {error}",
                        outcome.describe(),
                        staged_copy.display()
                    )),
                }
            }
        };
        drop(guard);
        Ok(outcome)
    }

    /// Steps 1–7 but the staged-copy deletion, under a held manager mutex.
    /// Every path out of a created quarantine removes it, except a fired
    /// [`FailPoint`], which leaves it as a crash would.
    fn import_locked(
        &self,
        guard: &MutexGuard<'_, ()>,
        staged_copy: &Path,
        expectation: &Expectation,
        head_ref: &str,
        fail_point: Option<FailPoint>,
    ) -> ImportOutcome {
        let format = self.object_format();
        let limits = &expectation.limits;

        // 1. Size.
        let file = match open_staged(staged_copy) {
            Ok(file) => file,
            Err(error) => return infra(error.to_string()),
        };
        let size = match file.metadata() {
            Ok(meta) => meta.len(),
            Err(error) => return infra(format!("inspect staged copy: {error}")),
        };
        if size > limits.max_bundle_bytes {
            return rejected(
                RuleCode::OversizedBundle,
                format!("{size} bytes, limit {}", limits.max_bundle_bytes),
            );
        }

        // 2. Header and pack pre-scan, before any git process.
        let mut reader = BufReader::new(&file);
        let header = match parse_header(&mut reader, format, &expectation.branch) {
            Ok(header) => header,
            Err(error) => return scanned(error),
        };
        let report = match prescan(&mut reader, format, &limits.prescan()) {
            Ok(report) => report,
            Err(error) => return scanned(error),
        };
        drop(reader);
        if let Err(error) = (&file).seek(SeekFrom::Start(header.pack_offset)) {
            return infra(format!("seek staged copy: {error}"));
        }

        // The expected old value of the head ref, read under this hold.
        let old = match self.resolve_locked(guard, head_ref) {
            Ok(Some(old)) => old,
            Ok(None) => "0".repeat(hex_len(format)),
            Err(error) => return infra(error.to_string()),
        };

        // 3. Quarantined indexing; every outcome but Indexed has removed
        // the quarantine.
        let (quarantine, pack) = match self.index_quarantined_locked(
            guard,
            &expectation.run_id,
            file,
            limits.max_bundle_bytes,
            &limits.rlimits,
        ) {
            IndexOutcome::Indexed { quarantine, pack } => (quarantine, pack),
            IndexOutcome::FsckFailed { detail } => return rejected(RuleCode::FsckFailed, detail),
            IndexOutcome::Resource { detail } => return rejected(RuleCode::Resource, detail),
            IndexOutcome::Infrastructure { detail } => return infra(detail),
        };

        // 4. Provenance, membership, history; 5–6. promotion and ref.
        let inputs = CheckInputs {
            header: &header,
            prescan: &report,
            pack: &pack,
            starts: &expectation.starts,
            exclude: &expectation.exclude,
            max_commits: limits.max_commits,
            max_blob_bytes: limits.max_blob_bytes,
        };
        let outcome = match self.check_import_locked(guard, &quarantine, &inputs) {
            Ok(Ok(())) => {
                match self.promote_locked(guard, &pack, head_ref, &header.tip, &old, fail_point) {
                    Some(outcome) => outcome,
                    // A crash: the quarantine (which has no `Drop`) stays.
                    None => return infra(CRASHED),
                }
            }
            Ok(Err(rejection)) => ImportOutcome::Rejected(rejection),
            Err(error) => infra(error.to_string()),
        };

        // 7. The quarantine goes on every path.
        match quarantine.remove() {
            Ok(()) => outcome,
            Err(error) => infra(format!("{}; then {error}", outcome.describe())),
        }
    }

    /// Promotion and the expected-old ref update, each skipped when a
    /// replay finds it already done (see the module documentation). `None`
    /// when `fail_point` fired.
    fn promote_locked(
        &self,
        guard: &MutexGuard<'_, ()>,
        pack: &IndexedPack,
        head_ref: &str,
        tip: &str,
        old: &str,
        fail_point: Option<FailPoint>,
    ) -> Option<ImportOutcome> {
        Some(match self.promote_pack(pack, fail_point)? {
            Err(outcome) => outcome,
            Ok(()) if old == tip => ImportOutcome::Imported {
                tip: tip.to_string(),
            },
            Ok(()) => self.update_head_locked(guard, head_ref, tip, old),
        })
    }

    /// Rename the quarantined pack files into `objects/pack/` unless the
    /// pack is already promoted. `None` when `fail_point` fired; `Err` with
    /// an infrastructure outcome.
    fn promote_pack(
        &self,
        pack: &IndexedPack,
        fail_point: Option<FailPoint>,
    ) -> Option<std::result::Result<(), ImportOutcome>> {
        let dest = self.path().join("objects").join("pack");
        match std::fs::symlink_metadata(&dest) {
            Ok(meta) if meta.file_type().is_dir() => {}
            Ok(_) => {
                return Some(Err(infra(format!(
                    "{} must be a directory, not a file or symlink",
                    dest.display()
                ))))
            }
            Err(error) => return Some(Err(infra(format!("inspect {}: {error}", dest.display())))),
        }
        let moves = match promotion_moves(pack, &dest) {
            Ok(moves) => moves,
            Err(error) => return Some(Err(infra(error.to_string()))),
        };
        if already_promoted(&moves) {
            return Some(Ok(()));
        }
        let last = moves.len() - 1;
        for (i, (from, to)) in moves.into_iter().enumerate() {
            if i == last && fail_point == Some(FailPoint::CrashBeforeIdx) {
                return None;
            }
            if let Err(error) = std::fs::rename(&from, &to) {
                return Some(Err(infra(format!(
                    "promote {} to {}: {error}",
                    from.display(),
                    to.display()
                ))));
            }
        }
        Some(Ok(()))
    }

    /// `update-ref --no-deref <head_ref> <tip> <old>`.
    fn update_head_locked(
        &self,
        guard: &MutexGuard<'_, ()>,
        head_ref: &str,
        tip: &str,
        old: &str,
    ) -> ImportOutcome {
        let command = self
            .git
            .command("update-ref")
            .arg("--no-deref")
            .ref_name(head_ref)
            .and_then(|command| command.sha(tip))
            .and_then(|command| command.sha(old));
        match command.and_then(|command| self.run_checked(guard, "update-ref", command)) {
            Ok(_) => ImportOutcome::Imported {
                tip: tip.to_string(),
            },
            Err(error) => infra(error.to_string()),
        }
    }
}

/// Whether every promotion target already exists as a regular file: the pack
/// with this checksum was promoted by an earlier import. A `.pack` without
/// its `.idx` is a partial promotion and is redone.
fn already_promoted(moves: &[(PathBuf, PathBuf)]) -> bool {
    moves.iter().all(|(_, to)| {
        std::fs::symlink_metadata(to)
            .map(|meta| meta.file_type().is_file())
            .unwrap_or(false)
    })
}

/// The promotion renames, in order: the `.pack`, then the `.rev` if
/// present, then the `.idx` last.
pub(crate) fn promotion_moves(pack: &IndexedPack, dest: &Path) -> Result<Vec<(PathBuf, PathBuf)>> {
    let mut files = vec![&pack.pack];
    files.extend(pack.rev.as_ref());
    files.push(&pack.idx);
    files
        .into_iter()
        .map(|from| {
            let name = from.file_name().ok_or_else(|| {
                QuorumError::Io(format!(
                    "quarantined pack file {} has no name",
                    from.display()
                ))
            })?;
            Ok((from.clone(), dest.join(name)))
        })
        .collect()
}

/// Open the staged copy without following a final symlink; it must be a
/// regular file.
fn open_staged(path: &Path) -> Result<File> {
    let file = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW)
        .open(path)
        .map_err(|error| {
            let what = if error.kind() == ErrorKind::NotFound {
                "missing".to_string()
            } else {
                error.to_string()
            };
            QuorumError::Io(format!("open staged copy {}: {what}", path.display()))
        })?;
    let meta = file
        .metadata()
        .map_err(|error| QuorumError::Io(format!("inspect {}: {error}", path.display())))?;
    if !meta.file_type().is_file() {
        return Err(QuorumError::Io(format!(
            "staged copy {} is not a regular file",
            path.display()
        )));
    }
    Ok(file)
}

/// Refuse an expectation the daemon could not have recorded; returns the
/// task's head ref.
fn validate_expectation(expectation: &Expectation, format: ObjectFormat) -> Result<String> {
    validate_run_id(&expectation.run_id)?;
    if expectation.task_id <= 0 {
        return Err(QuorumError::BadInput(format!(
            "invalid task id {}",
            expectation.task_id
        )));
    }
    if expectation.branch.contains(['\n', '\0']) {
        return Err(QuorumError::BadInput(format!(
            "invalid task branch {:?}",
            expectation.branch
        )));
    }
    validate_ref_name(&format!("refs/heads/{}", expectation.branch))?;
    for (what, shas) in [
        ("start", &expectation.starts),
        ("exclude", &expectation.exclude),
    ] {
        if shas.is_empty() {
            return Err(QuorumError::BadInput(format!("the {what} set is empty")));
        }
        for sha in shas {
            validate_sha(sha)?;
            if sha.len() != hex_len(format) {
                return Err(QuorumError::BadInput(format!(
                    "{what} {sha} is not a {format:?} object id"
                )));
            }
        }
    }
    let head_ref = task_head_ref(expectation.task_id);
    validate_ref_name(&head_ref)?;
    Ok(head_ref)
}

fn hex_len(format: ObjectFormat) -> usize {
    match format {
        ObjectFormat::Sha1 => 40,
        ObjectFormat::Sha256 => 64,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn expectation() -> Expectation {
        Expectation {
            task_id: 7,
            run_id: "run-1".into(),
            branch: "quorum/task-7".into(),
            starts: vec!["a".repeat(40)],
            exclude: vec!["b".repeat(40)],
            limits: ImportLimits::default(),
        }
    }

    #[test]
    fn promotion_moves_pack_then_rev_then_idx() {
        let q = Path::new("/r/objects/quorum-quarantine/run/pack");
        let dest = Path::new("/r/objects/pack");
        let mut pack = IndexedPack {
            pack: q.join("pack-1.pack"),
            idx: q.join("pack-1.idx"),
            rev: Some(q.join("pack-1.rev")),
            checksum: "1".into(),
        };
        let names = |moves: Vec<(PathBuf, PathBuf)>| -> Vec<String> {
            moves
                .into_iter()
                .map(|(from, to)| {
                    assert_eq!(from.parent(), Some(q));
                    assert_eq!(to.parent(), Some(dest));
                    assert_eq!(from.file_name(), to.file_name());
                    to.file_name().unwrap().to_string_lossy().into_owned()
                })
                .collect()
        };
        assert_eq!(
            names(promotion_moves(&pack, dest).unwrap()),
            ["pack-1.pack", "pack-1.rev", "pack-1.idx"]
        );
        pack.rev = None;
        assert_eq!(
            names(promotion_moves(&pack, dest).unwrap()),
            ["pack-1.pack", "pack-1.idx"]
        );
    }

    #[test]
    fn invalid_expectations_are_refused() {
        validate_expectation(&expectation(), ObjectFormat::Sha1).unwrap();
        assert_eq!(
            validate_expectation(&expectation(), ObjectFormat::Sha1).unwrap(),
            "refs/quorum/tasks/7/head"
        );
        type Mutation = Box<dyn Fn(&mut Expectation)>;
        let cases: Vec<Mutation> = vec![
            Box::new(|e| e.task_id = 0),
            Box::new(|e| e.task_id = -1),
            Box::new(|e| e.run_id = "../x".into()),
            Box::new(|e| e.branch = String::new()),
            Box::new(|e| e.branch = "a..b".into()),
            Box::new(|e| e.branch = "a\nb".into()),
            Box::new(|e| e.starts.clear()),
            Box::new(|e| e.exclude.clear()),
            Box::new(|e| e.starts = vec!["xyz".into()]),
            Box::new(|e| e.exclude = vec!["c".repeat(64)]),
        ];
        for (i, mutate) in cases.iter().enumerate() {
            let mut bad = expectation();
            mutate(&mut bad);
            assert!(
                validate_expectation(&bad, ObjectFormat::Sha1).is_err(),
                "case {i}: {bad:?}"
            );
        }
    }
}

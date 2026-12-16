//! Provenance, object-membership, and history checks over an import
//! quarantine (technical spec, "Bundle verification rules" E–G; rules 10–15).
//!
//! Every check runs git through [`Quarantine::command`], so objects the
//! bundle's pack carried resolve from the quarantine and everything else
//! resolves from the private repository through the alternate; nothing is
//! written. Each check returns `Ok(Ok(()))` on success, `Ok(Err(rejection))`
//! with the rule code of the first failed rule, or `Err` for an
//! infrastructure failure (a spawn failure, an unexpected git exit, the
//! timeout, or an output bound).
//!
//! - Provenance ([`PrivateRepo::check_provenance`], rules 10–11): every
//!   prerequisite is a present commit that is an ancestor of, or equal to,
//!   one of the exclude SHAs, and the tip resolves to a commit. Every failure
//!   is `bad-prerequisite` with one fixed detail, so a run cannot probe which
//!   SHAs the private repository holds. Presence and type come from one
//!   `cat-file --batch-check`, the batch form of `cat-file -e`.
//! - Membership ([`PrivateRepo::check_membership`], rules 12–13): every
//!   external `REF_DELTA` base is in the tree of a prerequisite
//!   (`foreign-delta-base`), and every object of
//!   `rev-list --objects --no-object-names <tip> --not <exclude…>` was received
//!   in the pack (`foreign-object`). "Received" ([`Received`]) is the pack
//!   index minus the bases `--fix-thin` appended: `index-pack` appends them
//!   after the last entry of the original pack, so they are exactly the index
//!   entries at or past the original pack's trailer offset.
//! - History ([`PrivateRepo::check_history`], rules 14–15): descent from every
//!   start (`unrelated-history`; `merge-not-completed` when the tip descends
//!   from some starts but not all, as when a conflicting continuation drops
//!   `<theirs>`), a tip different from every start and a range holding at
//!   least one commit (`no-new-commits`), no new root (`new-root`), at most
//!   `max_commits` commits (`too-many-commits`), and every received blob at
//!   most `max_blob_bytes` (`oversized-blob`).
//!
//! [`PrivateRepo::check_import`] runs all three in rule order under one hold
//! of the manager mutex.

use std::collections::BTreeSet;
use std::process::Output;
use std::sync::MutexGuard;

use super::{failed, parse_ls_tree_record, PrivateRepo, TreeEntry, LOCAL_TIMEOUT, OUTPUT_LIMIT};
use crate::bundle::{BundleHeader, Rejection, RuleCode};
use crate::error::{QuorumError, Result};
use crate::git::{validate_sha, GitCommand, ObjectFormat};
use crate::pack::PrescanReport;

use super::quarantine::{IndexedPack, Quarantine};

/// Output bound for the listing commands (`show-index`, `rev-list --objects`,
/// `ls-tree -r`, `cat-file --batch-check`). A pre-scanned pack holds at most
/// `max_objects` entries, so a legitimate listing stays far below it.
const LISTING_LIMIT: usize = 64 * 1024 * 1024;
/// Largest pack index read into memory for `show-index`.
const IDX_LIMIT: u64 = 64 * 1024 * 1024;
/// The one `bad-prerequisite` detail: identical for every provenance failure.
const BAD_PREREQUISITE: &str = "a prerequisite or the tip is not a commit of the seeded history";

/// A check's verdict: success, or the rejection of the first failed rule.
pub type Checked = std::result::Result<(), Rejection>;

/// What the checks compare the quarantined pack against: the bundle's parsed
/// header and pre-scan, the indexed pack, and the daemon's own record of the
/// workspace's seed (the seed-variant table's start and exclude sets).
#[derive(Clone, Copy, Debug)]
pub struct CheckInputs<'a> {
    pub header: &'a BundleHeader,
    pub prescan: &'a PrescanReport,
    pub pack: &'a IndexedPack,
    /// Commits the tip must descend from (rule 14).
    pub starts: &'a [String],
    /// The export declaration's exclude set.
    pub exclude: &'a [String],
    pub max_commits: u64,
    pub max_blob_bytes: u64,
}

/// The quarantined pack's index split by origin.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Received {
    /// Objects the bundle's pack carried.
    pub objects: BTreeSet<String>,
    /// External `REF_DELTA` bases `index-pack --fix-thin` appended from the
    /// private repository. Never counted as received.
    pub appended: BTreeSet<String>,
}

type Guard<'a> = MutexGuard<'a, ()>;

impl PrivateRepo {
    /// Rules 10–15 in order, under one hold of the manager mutex.
    pub fn check_import(
        &self,
        quarantine: &Quarantine,
        inputs: &CheckInputs<'_>,
    ) -> Result<Checked> {
        self.check_import_locked(&self.guard(), quarantine, inputs)
    }

    /// [`PrivateRepo::check_import`] under a held manager mutex, for an
    /// import that keeps the mutex from indexing through promotion.
    pub(super) fn check_import_locked(
        &self,
        guard: &Guard<'_>,
        quarantine: &Quarantine,
        inputs: &CheckInputs<'_>,
    ) -> Result<Checked> {
        if let Err(rejection) = provenance(guard, quarantine, inputs)? {
            return Ok(Err(rejection));
        }
        let format = self.object_format();
        let received = received(guard, quarantine, format, inputs)?;
        if let Err(rejection) = membership(guard, quarantine, format, inputs, &received)? {
            return Ok(Err(rejection));
        }
        history(guard, quarantine, inputs, &received)
    }

    /// Rules 10–11 (`bad-prerequisite`).
    pub fn check_provenance(
        &self,
        quarantine: &Quarantine,
        inputs: &CheckInputs<'_>,
    ) -> Result<Checked> {
        provenance(&self.guard(), quarantine, inputs)
    }

    /// The quarantined pack's index split into received objects and appended
    /// external bases.
    pub fn received_objects(
        &self,
        quarantine: &Quarantine,
        inputs: &CheckInputs<'_>,
    ) -> Result<Received> {
        received(&self.guard(), quarantine, self.object_format(), inputs)
    }

    /// Rules 12–13 (`foreign-delta-base`, `foreign-object`). Run after
    /// provenance: the prerequisites must already be validated.
    pub fn check_membership(
        &self,
        quarantine: &Quarantine,
        inputs: &CheckInputs<'_>,
        received: &Received,
    ) -> Result<Checked> {
        membership(
            &self.guard(),
            quarantine,
            self.object_format(),
            inputs,
            received,
        )
    }

    /// Rules 14–15 (`unrelated-history`, `merge-not-completed`,
    /// `no-new-commits`, `new-root`, `too-many-commits`, `oversized-blob`).
    pub fn check_history(
        &self,
        quarantine: &Quarantine,
        inputs: &CheckInputs<'_>,
        received: &Received,
    ) -> Result<Checked> {
        history(&self.guard(), quarantine, inputs, received)
    }
}

fn reject(code: RuleCode, detail: impl Into<String>) -> Result<Checked> {
    Ok(Err(Rejection::new(code, detail)))
}

/// Rules 10–11.
fn provenance(_guard: &Guard<'_>, q: &Quarantine, inputs: &CheckInputs<'_>) -> Result<Checked> {
    let exclude = shas(inputs.exclude, "exclude")?;
    let header = inputs.header;
    let mut names: Vec<&str> = header.prerequisites.iter().map(String::as_str).collect();
    names.push(&header.tip);
    for name in &names {
        validate_sha(name)?;
    }
    // Presence and type of every prerequisite and the tip, in one process.
    for (_, kind) in batch_check(q, &names)? {
        if kind.as_ref().map(|(kind, _)| kind.as_str()) != Some("commit") {
            return reject(RuleCode::BadPrerequisite, BAD_PREREQUISITE);
        }
    }
    for prerequisite in &header.prerequisites {
        let mut seeded = false;
        for sha in exclude {
            if is_ancestor(q, prerequisite, sha)? {
                seeded = true;
                break;
            }
        }
        if !seeded {
            return reject(RuleCode::BadPrerequisite, BAD_PREREQUISITE);
        }
    }
    Ok(Ok(()))
}

/// Split the quarantined pack's index (`show-index`) at the original pack's
/// trailer offset: entries before it were received, entries at or past it
/// were appended by `--fix-thin`. Every appended object must be a recorded
/// `REF_DELTA` base, or the split is not what `index-pack` wrote.
fn received(
    _guard: &Guard<'_>,
    q: &Quarantine,
    format: ObjectFormat,
    inputs: &CheckInputs<'_>,
) -> Result<Received> {
    let idx = &inputs.pack.idx;
    let size = std::fs::symlink_metadata(idx)
        .map_err(|error| QuorumError::Io(format!("inspect {}: {error}", idx.display())))?
        .len();
    if size > IDX_LIMIT {
        return Err(QuorumError::Io(format!(
            "pack index {} is {size} bytes, over the {IDX_LIMIT}-byte limit",
            idx.display()
        )));
    }
    let bytes = std::fs::read(idx)
        .map_err(|error| QuorumError::Io(format!("read {}: {error}", idx.display())))?;
    let output = run_checked(q.command("show-index")?, Some(bytes), "show-index")?;
    let trailer = inputs
        .prescan
        .pack_bytes
        .checked_sub(hex_len(format) as u64 / 2)
        .ok_or_else(|| QuorumError::Io("pre-scanned pack is shorter than its trailer".into()))?;
    let mut received = Received::default();
    for line in lines(&output, "show-index")? {
        let mut fields = line.split(' ');
        let (offset, oid) = match (fields.next(), fields.next()) {
            (Some(offset), Some(oid)) => (offset.parse::<u64>().ok(), oid),
            _ => (None, ""),
        };
        let Some(offset) = offset.filter(|_| is_oid(oid, format)) else {
            return Err(unexpected("show-index", line));
        };
        if offset < trailer {
            received.objects.insert(oid.to_string());
        } else if inputs
            .prescan
            .ref_delta_bases
            .binary_search_by(|b| b.as_str().cmp(oid))
            .is_ok()
        {
            received.appended.insert(oid.to_string());
        } else {
            return Err(QuorumError::Io(format!(
                "pack index entry {oid} past the received pack is not a recorded REF_DELTA base"
            )));
        }
    }
    Ok(received)
}

/// Rules 12–13.
fn membership(
    _guard: &Guard<'_>,
    q: &Quarantine,
    format: ObjectFormat,
    inputs: &CheckInputs<'_>,
    received: &Received,
) -> Result<Checked> {
    let exclude = shas(inputs.exclude, "exclude")?;
    let tip = &inputs.header.tip;
    validate_sha(tip)?;

    // Rule 12: external bases only come from a prerequisite's tree.
    let external: Vec<&String> = inputs
        .prescan
        .ref_delta_bases
        .iter()
        .filter(|base| !received.objects.contains(*base))
        .collect();
    if !external.is_empty() {
        let allowed = prerequisite_objects(q, format, &inputs.header.prerequisites)?;
        if let Some(base) = external.iter().find(|base| !allowed.contains(**base)) {
            return reject(
                RuleCode::ForeignDeltaBase,
                format!("REF_DELTA base {base} is not in a prerequisite's tree"),
            );
        }
    }

    // Rule 13: everything the range reaches was carried by the pack.
    let command = range(
        q.command("rev-list")?
            .args(["--objects", "--no-object-names"]),
        tip,
        exclude,
    )?;
    let output = run_checked(command, None, "rev-list --objects")?;
    for oid in lines(&output, "rev-list --objects")? {
        if !is_oid(oid, format) {
            return Err(unexpected("rev-list --objects", oid));
        }
        if !received.objects.contains(oid) {
            return reject(
                RuleCode::ForeignObject,
                format!("object {oid} was not received in the bundle"),
            );
        }
    }
    Ok(Ok(()))
}

/// Every object of each prerequisite: the commit, its root tree, and
/// everything `ls-tree -r -t` lists (gitlinks name no object here).
fn prerequisite_objects(
    q: &Quarantine,
    format: ObjectFormat,
    prerequisites: &[String],
) -> Result<BTreeSet<String>> {
    let mut objects = BTreeSet::new();
    for prerequisite in prerequisites {
        let command = q
            .command("rev-parse")?
            .arg("--verify")
            .data(format!("{prerequisite}^{{tree}}"));
        let output = run_checked(command, None, "rev-parse")?;
        let root = String::from_utf8_lossy(&output.stdout).trim().to_string();
        if !is_oid(&root, format) {
            return Err(unexpected("rev-parse", &root));
        }
        let command = q
            .command("ls-tree")?
            .args(["-r", "-t", "-z"])
            .sha(prerequisite)?;
        let output = run_checked(command, None, "ls-tree")?;
        for record in output.stdout.split(|byte| *byte == 0) {
            if record.is_empty() {
                continue;
            }
            let (_, entry) = parse_ls_tree_record(record)
                .ok_or_else(|| unexpected("ls-tree", &String::from_utf8_lossy(record)))?;
            if entry.mode != TreeEntry::GITLINK {
                objects.insert(entry.oid);
            }
        }
        objects.insert(prerequisite.clone());
        objects.insert(root);
    }
    Ok(objects)
}

/// Rules 14–15.
fn history(
    _guard: &Guard<'_>,
    q: &Quarantine,
    inputs: &CheckInputs<'_>,
    received: &Received,
) -> Result<Checked> {
    let starts = shas(inputs.starts, "start")?;
    let exclude = shas(inputs.exclude, "exclude")?;
    let tip = &inputs.header.tip;
    validate_sha(tip)?;

    // Rule 14.
    let mut descends = 0;
    for start in starts {
        if is_ancestor(q, start, tip)? {
            descends += 1;
        }
    }
    if descends == 0 {
        return reject(
            RuleCode::UnrelatedHistory,
            "the tip does not descend from the start commit",
        );
    }
    if descends < starts.len() {
        return reject(
            RuleCode::MergeNotCompleted,
            "the tip does not descend from every start commit",
        );
    }
    if starts.iter().any(|start| start == tip) {
        return reject(RuleCode::NoNewCommits, "the tip equals a start commit");
    }

    // Rule 15.
    let command = range(
        q.command("rev-list")?
            .args(["--max-parents=0", "--max-count=1"]),
        tip,
        exclude,
    )?;
    let output = run_checked(command, None, "rev-list --max-parents=0")?;
    if let Some(root) = lines(&output, "rev-list --max-parents=0")?.next() {
        return reject(RuleCode::NewRoot, format!("commit {root} is a new root"));
    }
    let output = run_checked(
        range(q.command("rev-list")?.arg("--count"), tip, exclude)?,
        None,
        "rev-list --count",
    )?;
    let text = String::from_utf8_lossy(&output.stdout);
    let count: u64 = text
        .trim()
        .parse()
        .map_err(|_| unexpected("rev-list --count", text.trim()))?;
    if count == 0 {
        return reject(
            RuleCode::NoNewCommits,
            "the tip adds no commit outside the exclude set",
        );
    }
    if count > inputs.max_commits {
        return reject(
            RuleCode::TooManyCommits,
            format!("{count} commits, limit {}", inputs.max_commits),
        );
    }
    let objects: Vec<&str> = received.objects.iter().map(String::as_str).collect();
    for (oid, kind) in batch_check(q, &objects)? {
        let Some((kind, size)) = kind else {
            return Err(QuorumError::Io(format!(
                "received object {oid} is missing from the quarantine"
            )));
        };
        if kind == "blob" && size > inputs.max_blob_bytes {
            return reject(
                RuleCode::OversizedBlob,
                format!(
                    "blob {oid} is {size} bytes, limit {}",
                    inputs.max_blob_bytes
                ),
            );
        }
    }
    Ok(Ok(()))
}

/// `<tip> ^<exclude>…` as data on `command`.
fn range(command: GitCommand, tip: &str, exclude: &[String]) -> Result<GitCommand> {
    let mut command = command.sha(tip)?;
    for sha in exclude {
        validate_sha(sha)?;
        command = command.data(format!("^{sha}"));
    }
    Ok(command)
}

/// Whether `ancestor` is an ancestor of, or equal to, `descendant`.
fn is_ancestor(q: &Quarantine, ancestor: &str, descendant: &str) -> Result<bool> {
    let command = q
        .command("merge-base")?
        .arg("--is-ancestor")
        .sha(ancestor)?
        .sha(descendant)?;
    let output = command.output_bounded(None, OUTPUT_LIMIT, LOCAL_TIMEOUT)?;
    match output.status.code() {
        Some(0) => Ok(true),
        Some(1) => Ok(false),
        _ => Err(failed("merge-base --is-ancestor", &output)),
    }
}

/// `cat-file --batch-check` of `oids`, in order: each object's type and size,
/// or `None` when it is missing.
#[allow(clippy::type_complexity)]
fn batch_check<'o>(
    q: &Quarantine,
    oids: &[&'o str],
) -> Result<Vec<(&'o str, Option<(String, u64)>)>> {
    if oids.is_empty() {
        return Ok(Vec::new());
    }
    let mut stdin = Vec::new();
    for oid in oids {
        validate_sha(oid)?;
        stdin.extend_from_slice(oid.as_bytes());
        stdin.push(b'\n');
    }
    let command = q
        .command("cat-file")?
        .arg("--batch-check=%(objectname) %(objecttype) %(objectsize)");
    let output = run_checked(command, Some(stdin), "cat-file --batch-check")?;
    let mut results = Vec::with_capacity(oids.len());
    let mut lines = lines(&output, "cat-file --batch-check")?;
    for oid in oids {
        let line = lines
            .next()
            .ok_or_else(|| unexpected("cat-file --batch-check", "<missing line>"))?;
        let fields: Vec<&str> = line.split(' ').collect();
        let kind = match fields.as_slice() {
            [name, "missing"] if name == oid => None,
            [name, kind, size] if name == oid => Some((
                kind.to_string(),
                size.parse::<u64>()
                    .map_err(|_| unexpected("cat-file --batch-check", line))?,
            )),
            _ => return Err(unexpected("cat-file --batch-check", line)),
        };
        results.push((*oid, kind));
    }
    if let Some(extra) = lines.next() {
        return Err(unexpected("cat-file --batch-check", extra));
    }
    Ok(results)
}

/// Run `command` with the listing output bound, refusing a non-zero exit.
fn run_checked(command: GitCommand, stdin: Option<Vec<u8>>, what: &str) -> Result<Output> {
    let output = command.output_bounded(stdin, LISTING_LIMIT, LOCAL_TIMEOUT)?;
    if !output.status.success() {
        return Err(failed(what, &output));
    }
    Ok(output)
}

/// The non-empty lines of `output`, which must be UTF-8.
fn lines<'o>(output: &'o Output, what: &str) -> Result<impl Iterator<Item = &'o str>> {
    let text = std::str::from_utf8(&output.stdout)
        .map_err(|_| QuorumError::Io(format!("git {what} printed non-UTF-8 output")))?;
    Ok(text.lines().filter(|line| !line.is_empty()))
}

/// Validated daemon-recorded SHAs; the set must not be empty.
fn shas<'s>(shas: &'s [String], what: &str) -> Result<&'s [String]> {
    if shas.is_empty() {
        return Err(QuorumError::BadInput(format!("the {what} set is empty")));
    }
    for sha in shas {
        validate_sha(sha)?;
    }
    Ok(shas)
}

fn hex_len(format: ObjectFormat) -> usize {
    match format {
        ObjectFormat::Sha1 => 40,
        ObjectFormat::Sha256 => 64,
    }
}

fn is_oid(oid: &str, format: ObjectFormat) -> bool {
    oid.len() == hex_len(format) && validate_sha(oid).is_ok()
}

fn unexpected(what: &str, line: &str) -> QuorumError {
    let mut line = line.to_string();
    if line.len() > 256 {
        let mut end = 256;
        while !line.is_char_boundary(end) {
            end -= 1;
        }
        line.truncate(end);
    }
    QuorumError::Io(format!("git {what} printed unexpected output {line:?}"))
}

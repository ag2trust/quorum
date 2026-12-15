//! Atomic storage authority for bounded, one-level task decomposition.
//!
//! Provider execution and semantic proposal validation live above this module.
//! These functions defensively enforce the invariants that must survive races:
//! one planning freeze, at most `max_active_graphs` counted graphs, source
//! revision stability, complete all-at-once
//! materialization, bounded attempt ledgers, and top-down cancellation.

use crate::db::{begin_immediate, map_sql_err};
use crate::error::{QuorumError, Result};
use rusqlite::{params, Connection, ErrorCode, OptionalExtension, Transaction};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::path::{Component, Path, PathBuf};

pub const MAX_PROPOSAL_ATTEMPTS: i64 = 2;
pub const MAX_PROVIDER_FAILURES: i64 = 2;
pub const MAX_OPERATOR_RETRIES: i64 = 2;
pub const MIN_CHILDREN: usize = 2;
pub const MAX_CHILDREN: usize = 8;
/// Upper bound on one durable decomposition attempt or recovery summary. The
/// planner's retry feedback (`MAX_REJECTION_SUMMARY_BYTES`) is derived from
/// this bound so a complete child rejection is never dropped at persistence.
pub const ATTEMPT_SUMMARY_MAX_BYTES: usize = 8 * 1024;
/// Lifecycle event emitted on `task#<source>` when a planner blocker holds a
/// graph. The body names the blocker category and a bounded summary.
pub const PLANNER_BLOCKER_HOLD_EVENT: &str = "decomposition_planner_blocker";
/// The one planner blocker category an operator `task-retry` may resume. An
/// external constraint (a base that has since moved, or work named by the
/// source that is not merged yet) can clear without editing the source, so a
/// retry replans against a freshly bound base within [`MAX_OPERATOR_RETRIES`].
/// Every other blocker category stays terminal.
pub const RETRYABLE_PLANNER_BLOCKER: &str = "external_constraint";
const MAX_CLEANUP_ARTIFACT_BYTES: usize = 4096;

type MaterializationSource = (i64, i64, i64, i64, String, Option<String>, Option<String>);

/// The explicit file-level contract attached to one generated child.  This is
/// deliberately a small manifest rather than an inference from task prose: a
/// later boundary check can inspect only [`Self::writable_paths`] and leave
/// contextual references out of its write authority.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(transparent)]
pub struct ChildDeliverables(pub Vec<ChildDeliverable>);

impl ChildDeliverables {
    /// Paths the child was explicitly asked to modify.
    pub fn writable_paths(&self) -> impl Iterator<Item = &str> {
        self.0.iter().filter_map(ChildDeliverable::writable_path)
    }

    /// Paths named solely as contextual, read-only references.
    pub fn reference_paths(&self) -> impl Iterator<Item = &str> {
        self.0.iter().filter_map(ChildDeliverable::reference_path)
    }
}

/// One declared child-deliverable path and its authority class.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ChildDeliverable {
    /// A path the generated child is expected to write.
    Write { path: String },
    /// A path supplied only for context; it grants no write authority.
    ReadOnlyReference { path: String },
}

impl ChildDeliverable {
    pub fn writable_path(&self) -> Option<&str> {
        match self {
            Self::Write { path } => Some(path),
            Self::ReadOnlyReference { .. } => None,
        }
    }

    pub fn reference_path(&self) -> Option<&str> {
        match self {
            Self::Write { .. } => None,
            Self::ReadOnlyReference { path } => Some(path),
        }
    }
}

/// Deterministic repository-containment result for a requested write.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WritableDeliverablePath {
    /// The requested write resolves within the managed repository.
    Permitted,
    /// The requested write traverses or resolves outside the managed repository.
    Escaping,
}

/// Reject paths that are already outside the configured repository without
/// touching the filesystem. This gate must run before canonicalization so an
/// absolute planner-controlled NFS/autofs/FUSE path cannot trigger I/O.
pub fn writable_deliverable_is_lexically_external(repo_root: &Path, declared_path: &str) -> bool {
    let path = Path::new(declared_path);
    if path
        .components()
        .any(|component| matches!(component, Component::ParentDir))
    {
        return true;
    }
    let Ok(absolute_repo) = std::path::absolute(repo_root) else {
        return true;
    };
    let absolute_repo = lexical_normalize(&absolute_repo);
    let candidate = if path.is_absolute() {
        lexical_normalize(path)
    } else {
        lexical_normalize(&absolute_repo.join(path))
    };
    !candidate.starts_with(&absolute_repo)
}

fn lexical_normalize(path: &Path) -> PathBuf {
    let mut normalized = PathBuf::new();
    for component in path.components() {
        match component {
            Component::CurDir => {}
            Component::ParentDir => {
                normalized.pop();
            }
            _ => normalized.push(component.as_os_str()),
        }
    }
    normalized
}

/// Classify one requested write against the managed repository boundary.
///
/// Parent traversal is rejected before filesystem resolution. For paths whose
/// final components do not exist yet, the nearest existing ancestor is
/// canonicalized and the remaining components are reapplied. This detects an
/// in-repository symlink that redirects a future file into a sibling or other
/// external directory without requiring the deliverable itself to exist.
/// Filesystem inspection failures are fail-closed. This function performs
/// blocking filesystem I/O for lexically in-repository paths; async callers
/// must isolate it on a blocking thread behind a timeout.
pub fn classify_writable_deliverable_path_blocking(
    repo_root: &Path,
    declared_path: &str,
) -> WritableDeliverablePath {
    let path = Path::new(declared_path);
    if writable_deliverable_is_lexically_external(repo_root, declared_path) {
        return WritableDeliverablePath::Escaping;
    }

    let Ok(canonical_repo) = std::fs::canonicalize(repo_root) else {
        return WritableDeliverablePath::Escaping;
    };
    let candidate = if path.is_absolute() {
        path.to_path_buf()
    } else {
        canonical_repo.join(path)
    };
    let Some(resolved) = resolve_with_nearest_existing_ancestor(&candidate) else {
        return WritableDeliverablePath::Escaping;
    };
    if resolved.starts_with(&canonical_repo) {
        WritableDeliverablePath::Permitted
    } else {
        WritableDeliverablePath::Escaping
    }
}

/// Clone-mode counterpart of [`classify_writable_deliverable_path_blocking`].
///
/// In clone mode `repo_dir`'s working tree is stale and agent-writable, so the
/// path is classified against the frozen commit's tree in the daemon's private
/// repository instead: after the same lexical check against `repo_root`, each
/// path component is looked up with one `ls-tree`. A symlink (`120000`) or
/// gitlink (`160000`) component is refused, as is a regular file used as a
/// directory or any other mode. The first missing component makes the rest a
/// new path, which is permitted. Git failures are fail-closed. Nothing on the
/// filesystem under `repo_root` is consulted. Runs blocking git processes;
/// async callers must isolate it on a blocking thread behind a timeout.
pub fn classify_frozen_writable_deliverable_path_blocking(
    repo_root: &Path,
    private_repo: &crate::private_repo::PrivateRepo,
    frozen_commit: &str,
    declared_path: &str,
) -> WritableDeliverablePath {
    use crate::private_repo::TreeEntry;

    if writable_deliverable_is_lexically_external(repo_root, declared_path) {
        return WritableDeliverablePath::Escaping;
    }
    let Some(components) = frozen_tree_components(repo_root, declared_path) else {
        return WritableDeliverablePath::Escaping;
    };
    let mut tree = frozen_commit.to_owned();
    for (index, component) in components.iter().enumerate() {
        let is_last = index + 1 == components.len();
        match private_repo.tree_entry(&tree, component) {
            Ok(None) => return WritableDeliverablePath::Permitted,
            Ok(Some(entry)) if entry.mode == TreeEntry::TREE => tree = entry.oid,
            Ok(Some(entry)) if is_last && entry.is_regular_file() => {
                return WritableDeliverablePath::Permitted
            }
            // Symlink, gitlink, a file used as a directory, or an unknown mode.
            Ok(Some(_)) | Err(_) => return WritableDeliverablePath::Escaping,
        }
    }
    WritableDeliverablePath::Permitted
}

/// The in-repository components of a lexically internal deliverable path:
/// relative paths as written, absolute paths with the absolute `repo_root`
/// prefix removed. `None` for anything other than normal UTF-8 components.
fn frozen_tree_components(repo_root: &Path, declared_path: &str) -> Option<Vec<String>> {
    let path = Path::new(declared_path);
    let relative = if path.is_absolute() {
        let root = lexical_normalize(&std::path::absolute(repo_root).ok()?);
        lexical_normalize(path)
            .strip_prefix(&root)
            .ok()?
            .to_path_buf()
    } else {
        lexical_normalize(path)
    };
    relative
        .components()
        .map(|component| match component {
            Component::Normal(name) => name.to_str().map(str::to_owned),
            _ => None,
        })
        .collect()
}

fn resolve_with_nearest_existing_ancestor(path: &Path) -> Option<PathBuf> {
    resolve_with_nearest_existing_ancestor_inner(path, 0)
}

fn resolve_with_nearest_existing_ancestor_inner(
    path: &Path,
    symlink_depth: usize,
) -> Option<PathBuf> {
    const MAX_SYMLINK_DEPTH: usize = 40;
    let mut ancestor = path.to_path_buf();
    let mut missing = Vec::new();
    loop {
        match std::fs::canonicalize(&ancestor) {
            Ok(mut resolved) => {
                for component in missing.iter().rev() {
                    resolved.push(component);
                }
                return Some(resolved);
            }
            Err(_) => match std::fs::symlink_metadata(&ancestor) {
                Ok(metadata) if metadata.file_type().is_symlink() => {
                    if symlink_depth >= MAX_SYMLINK_DEPTH {
                        return None;
                    }
                    let target = std::fs::read_link(&ancestor).ok()?;
                    let target = if target.is_absolute() {
                        target
                    } else {
                        ancestor.parent()?.join(target)
                    };
                    let mut resolved =
                        resolve_with_nearest_existing_ancestor_inner(&target, symlink_depth + 1)?;
                    for component in missing.iter().rev() {
                        resolved.push(component);
                    }
                    return Some(resolved);
                }
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                    missing.push(ancestor.file_name()?.to_os_string());
                    if !ancestor.pop() {
                        return None;
                    }
                }
                _ => return None,
            },
        }
    }
}

/// Graphs counted against `max_active_graphs`: materialized (`active`/`blocked`,
/// or the `active=1` sentinel) or currently holding planning authority
/// (`freeze_active=1`). A blocked graph counts. Unqualified columns so it binds
/// to the innermost `task_decompositions` scope it is embedded in.
pub const COUNTED_GRAPH_PREDICATE: &str =
    "(state IN ('active','blocked') OR active=1 OR freeze_active=1)";

/// Bind a validated `max_active_graphs` as an SQL integer. A limit that does
/// not fit is a caller bug, not a lost race.
fn graph_limit(max_active_graphs: usize) -> Result<i64> {
    i64::try_from(max_active_graphs)
        .map_err(|_| QuorumError::Usage("max_active_graphs is out of range".into()))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BeginPlanning<'a> {
    pub source_task_id: i64,
    pub expected_revision: i64,
    pub provider: &'a str,
    pub model: &'a str,
    pub frozen_base_sha: &'a str,
    pub now: i64,
    /// Admission limit: planning starts only while fewer graphs are counted.
    pub max_active_graphs: usize,
}

#[derive(Debug, Clone)]
pub struct BeginRoutedPlanning<'a> {
    pub source_task_id: i64,
    pub expected_revision: i64,
    pub assignment: &'a crate::role_assignments::AssignmentRequest,
    pub pool: &'a crate::role_assignments::ValidatedPool,
    pub seed: u64,
    pub now: i64,
    /// Admission limit: planning starts only while fewer graphs are counted.
    pub max_active_graphs: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlannedChild {
    pub local_key: String,
    pub title: String,
    pub body: String,
    pub labels: Option<String>,
    /// Complete, independently-produced classifier refs. The core rechecks the
    /// dispatch-bearing fields instead of trusting a planner validation flag.
    pub classification_refs: String,
    pub prerequisite_keys: Vec<String>,
    pub source_dependency_ids: Vec<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CleanupIntent {
    pub task_id: i64,
    pub artifact_kind: String,
    pub artifact_ref: String,
}

/// Result of attempting the externally-authorized source cancellation path.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SourceCancellation {
    /// The task has never been a decomposition source; ordinary task cancellation applies.
    NotGraphSource,
    /// The graph was cancelled and all unfinished execution authority was revoked.
    Cancelled,
    /// The request was stale, unauthorized, or an idempotent replay.
    Rejected,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GraphBlocker<'a> {
    pub task_id: i64,
    pub reviewer: &'a str,
    pub run_id: &'a str,
    pub category: &'a str,
    pub violated_boundary: &'a str,
    pub evidence: &'a [String],
    pub now: i64,
}

pub const GRAPH_BLOCKER_CATEGORY_BOUNDARY_VIOLATION: &str = "boundary-violation";

/// Operator-selected authority for adopting one already-merged continuation
/// as the delivery of a failed generated child. The IDs are deliberately
/// exact inputs: no title, label, note, or shared-PR discovery is permitted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExplicitRecoveryAdoption<'a> {
    pub original_child_id: i64,
    pub recovery_task_id: i64,
    pub authorized_by: &'a str,
    pub now: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct RecoveryDelivery {
    graph_id: i64,
    decomposition_source_id: i64,
    source_revision: i64,
    pr_number: i64,
    merged_head_sha: String,
    merge_commit_sha: String,
    legacy_prepublication: bool,
    modern_generated_child_failure: bool,
    repair_only: bool,
    original_publication_branch: Option<String>,
    original_publication_sha: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct StartupReconcileResult {
    pub healthy: usize,
    pub reset: usize,
    pub held: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PlanningRetryOutcome {
    Retried { graph_id: i64, generation: i64 },
    RetryCapExhausted { retry_count: i64 },
    NotEligible,
}

/// Reconcile durable decomposition state before generic daemon recovery.
/// Provider retries created before the frozen-base reset fix may retain a SHA
/// in `draining`; clear only that impossible retry state so the guarded bind
/// can capture a fresh base. Incomplete materialized graphs with no delivery
/// evidence reset safely; once evidence exists, inconsistency is held for
/// owner intervention. A reset graph re-enters planning through the counted
/// `max_active_graphs` admission guard of [`reacquire_freeze`].
///
/// Several materialized graphs may be counted at once. Each `active`/`blocked`
/// graph is evaluated independently by its own `graph_id`, in `id ASC` order,
/// each in its own short transaction: one graph's reset or hold never touches
/// another graph's members or source.
pub fn reconcile_startup_graphs(
    conn: &mut Connection,
    max_active_graphs: usize,
    now: i64,
) -> Result<StartupReconcileResult> {
    let tx = begin_immediate(conn)?;
    tx.execute(
        "UPDATE task_decompositions SET frozen_base_sha=NULL,updated_at=?1
         WHERE state='draining' AND active=0 AND freeze_active=1
           AND provider_failures>0 AND frozen_base_sha IS NOT NULL",
        [now],
    )?;
    tx.commit().map_err(map_sql_err)?;

    let graph_ids = {
        let mut stmt = conn.prepare(
            "SELECT id FROM task_decompositions WHERE state IN ('active','blocked') ORDER BY id",
        )?;
        let graph_ids = stmt
            .query_map([], |row| row.get::<_, i64>(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        graph_ids
    };
    let mut result = StartupReconcileResult::default();
    for graph_id in graph_ids {
        let consistent: bool = conn.query_row(
            "SELECT EXISTS(
                SELECT 1 FROM task_decompositions d JOIN tasks source ON source.id=d.source_task_id
                WHERE d.id=?1 AND d.active=1 AND d.accepted_plan_revision IS NOT NULL
                  AND source.status='decomposed'
                  AND (SELECT count(*) FROM task_graph_members m
                       WHERE m.graph_id=d.id AND m.active=1
                         AND m.plan_revision=d.accepted_plan_revision) BETWEEN 2 AND 8
                  AND NOT EXISTS(
                      SELECT 1 FROM task_graph_members m LEFT JOIN tasks child ON child.id=m.task_id
                      WHERE m.graph_id=d.id AND m.active=1 AND
                        (m.plan_revision!=d.accepted_plan_revision OR child.id IS NULL)
                  )
            )",
            [graph_id],
            |row| row.get(0),
        )?;
        if consistent {
            result.healthy += 1;
            continue;
        }
        if recovery_reset(
            conn,
            graph_id,
            "startup found an inconsistent task graph",
            now,
        )? {
            reacquire_freeze(conn, graph_id, max_active_graphs, now)?;
            result.reset += 1;
            continue;
        }
        let tx = begin_immediate(conn)?;
        let source_id: Option<i64> = tx
            .query_row(
                "SELECT source_task_id FROM task_decompositions
                 WHERE id=?1 AND state IN ('active','blocked')",
                [graph_id],
                |row| row.get(0),
            )
            .optional()?;
        if let Some(source_id) = source_id {
            tx.execute(
                "UPDATE task_decompositions SET state='held',active=0,freeze_active=0,
                 hold_code='inconsistent-graph-with-delivery-evidence',
                 hold_summary='startup found inconsistent graph after delivery evidence',updated_at=?2
                 WHERE id=?1",
                params![graph_id, now],
            )?;
            tx.execute(
                "UPDATE tasks SET status='failed',assignee=NULL,reviewer=NULL,updated_at=?2
                 WHERE id=?1 AND status!='done'",
                params![source_id, now],
            )?;
            result.held += 1;
        }
        tx.commit().map_err(map_sql_err)?;
    }
    Ok(result)
}

fn is_unique_constraint(error: &rusqlite::Error) -> bool {
    matches!(error, rusqlite::Error::SqliteFailure(f, _) if f.code == ErrorCode::ConstraintViolation)
}

#[derive(Debug)]
struct PlanningRetryCandidate {
    graph_id: i64,
    hold_code: String,
    retry_count: i64,
}

fn planning_attempt_history_is_consistent(
    conn: &Connection,
    graph_id: i64,
    source_revision: i64,
    retry_count: i64,
    proposal_attempts: i64,
    provider_failures: i64,
    hold_code: &str,
) -> Result<bool> {
    let generation_count = (retry_count + 1) as usize;
    let mut attempts_by_generation = vec![[0_i64; 2]; generation_count];
    // A planner blocker holds its graph immediately, so each generation has at
    // most one, recorded after every budget-bearing attempt of that generation.
    let mut blocker_by_generation: Vec<Option<(i64, String)>> = vec![None; generation_count];
    let mut last_budget_attempt_id = vec![0_i64; generation_count];
    let mut expected_ordinal = [1_i64; 3];
    let mut last_generation = [-1_i64; 3];
    // Retry eligibility replays only budget-bearing attempts and planner
    // blockers. Observational rows (including Arbiter verdicts) never consume
    // either retry budget.
    let mut stmt = conn.prepare(
        "SELECT id,source_revision,kind,ordinal,retry_generation,reason_code
         FROM decomposition_attempts
         WHERE graph_id=?1 AND kind IN ('proposal','provider','blocker')
         ORDER BY kind,ordinal",
    )?;
    let mut rows = stmt.query([graph_id])?;
    while let Some(row) = rows.next()? {
        let attempt_id: i64 = row.get(0)?;
        let attempt_source_revision: i64 = row.get(1)?;
        let kind: String = row.get(2)?;
        let ordinal: i64 = row.get(3)?;
        let generation: i64 = row.get(4)?;
        let reason_code: String = row.get(5)?;
        let kind_index = match kind.as_str() {
            "proposal" => 0,
            "provider" => 1,
            "blocker" => 2,
            _ => return Ok(false),
        };
        if attempt_source_revision != source_revision
            || ordinal != expected_ordinal[kind_index]
            || generation < last_generation[kind_index]
            || generation < 0
            || generation > retry_count
        {
            return Ok(false);
        }
        expected_ordinal[kind_index] += 1;
        last_generation[kind_index] = generation;
        if kind_index == 2 {
            let blocker = &mut blocker_by_generation[generation as usize];
            if blocker.is_some() {
                return Ok(false);
            }
            *blocker = Some((attempt_id, reason_code));
            continue;
        }
        let count = &mut attempts_by_generation[generation as usize][kind_index];
        *count += 1;
        // A single generation can accumulate at most its own kind's cap before
        // exhaustion or reset, so bound the per-generation count by the same
        // constant the cumulative check below uses. A literal here would drift
        // silently when a cap changes.
        let per_generation_cap = [MAX_PROPOSAL_ATTEMPTS, MAX_PROVIDER_FAILURES][kind_index];
        if *count > per_generation_cap {
            return Ok(false);
        }
        let last_id = &mut last_budget_attempt_id[generation as usize];
        *last_id = (*last_id).max(attempt_id);
    }

    let mut replayed = [0_i64; 2];
    for (generation, attempts) in attempts_by_generation.into_iter().enumerate() {
        replayed[0] += attempts[0];
        replayed[1] += attempts[1];
        if replayed[0] > MAX_PROPOSAL_ATTEMPTS || replayed[1] > MAX_PROVIDER_FAILURES {
            return Ok(false);
        }
        let blocker = &blocker_by_generation[generation];
        // A blocker is recorded only while both budgets remain, and it ends
        // its generation: no budget-bearing attempt may follow it.
        if let Some((blocker_id, _)) = blocker {
            if *blocker_id < last_budget_attempt_id[generation]
                || replayed[0] >= MAX_PROPOSAL_ATTEMPTS
                || replayed[1] >= MAX_PROVIDER_FAILURES
            {
                return Ok(false);
            }
        }
        if generation + 1 < generation_count {
            match blocker {
                // A retried blocker consumed neither budget, so nothing resets.
                Some((_, reason_code)) if reason_code == RETRYABLE_PLANNER_BLOCKER => {}
                Some(_) => return Ok(false),
                None => match (
                    replayed[0] == MAX_PROPOSAL_ATTEMPTS,
                    replayed[1] == MAX_PROVIDER_FAILURES,
                ) {
                    (true, false) => replayed[0] = 0,
                    (false, true) => replayed[1] = 0,
                    _ => return Ok(false),
                },
            }
        }
    }

    let final_blocker = blocker_by_generation[generation_count - 1].as_ref();
    Ok(replayed == [proposal_attempts, provider_failures]
        && match hold_code {
            "proposal-attempts-exhausted" => {
                final_blocker.is_none()
                    && replayed[0] == MAX_PROPOSAL_ATTEMPTS
                    && replayed[1] < MAX_PROVIDER_FAILURES
            }
            "provider-attempts-exhausted" => {
                final_blocker.is_none()
                    && replayed[1] == MAX_PROVIDER_FAILURES
                    && replayed[0] < MAX_PROPOSAL_ATTEMPTS
            }
            RETRYABLE_PLANNER_BLOCKER => {
                final_blocker.is_some_and(|(_, reason_code)| reason_code == hold_code)
            }
            _ => false,
        })
}

fn planning_retry_candidate(
    conn: &Connection,
    source_task_id: i64,
    now: i64,
) -> Result<Option<PlanningRetryCandidate>> {
    let candidate: Option<(i64, String, i64, i64, i64, i64)> = conn
        .query_row(
            "SELECT d.id,d.hold_code,d.operator_retry_count,d.planned_source_revision,
                    d.proposal_attempts,d.provider_failures
             FROM task_decompositions d
             JOIN tasks t ON t.id=d.source_task_id
             WHERE d.source_task_id=?1
               AND d.state='held' AND d.active=0 AND d.freeze_active=0
               AND d.hold_code IN ('provider-attempts-exhausted',
                                   'proposal-attempts-exhausted',?4)
               AND d.operator_retry_count BETWEEN 0 AND ?2
               -- A pre-fix provider cap-hold reached in preclassifying or
               -- validating kept its unmaterialized proposal; the retry
               -- UPDATE discards it. Materialization stays rejected below.
               AND (d.accepted_proposal_json IS NULL
                    OR d.hold_code='provider-attempts-exhausted')
               AND d.accepted_plan_revision IS NULL
               AND t.status='failed' AND t.assignee IS NULL AND t.reviewer IS NULL
               AND t.revision=d.planned_source_revision
               AND t.review_only=0 AND t.continue_pr IS NULL
               AND t.completion_provenance IS NULL
               AND (t.refs IS NULL OR (
                    json_valid(t.refs)
                    AND json_type(t.refs,'$.pr') IS NULL
                    AND json_type(t.refs,'$.daemon_publication') IS NULL
                    AND json_type(t.refs,'$.recovery_delivery') IS NULL))
               AND NOT EXISTS (SELECT 1 FROM task_graph_members m WHERE m.graph_id=d.id)
               AND NOT EXISTS (SELECT 1 FROM decomposition_cleanup c WHERE c.graph_id=d.id)
               AND NOT EXISTS (SELECT 1 FROM agent_runs r WHERE r.task_id=t.id)
               AND NOT EXISTS (SELECT 1 FROM journal j WHERE j.task_id=t.id)
               AND NOT EXISTS (SELECT 1 FROM task_branches b WHERE b.task_id=t.id)
               AND NOT EXISTS (SELECT 1 FROM pr_targets p WHERE p.task_id=t.id)
               AND NOT EXISTS (SELECT 1 FROM approvals a WHERE a.task_id=t.id)
               AND NOT EXISTS (SELECT 1 FROM reviewer_provision_reservations r
                               WHERE r.task_id=t.id)
               AND NOT EXISTS (SELECT 1 FROM claims c
                               WHERE c.target=('task#' || t.id)
                                 AND c.active=1 AND c.expires_at>?3)",
            params![
                source_task_id,
                MAX_OPERATOR_RETRIES,
                now,
                RETRYABLE_PLANNER_BLOCKER
            ],
            |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                    row.get(5)?,
                ))
            },
        )
        .optional()?;
    let Some((
        graph_id,
        hold_code,
        retry_count,
        source_revision,
        proposal_attempts,
        provider_failures,
    )) = candidate
    else {
        return Ok(None);
    };
    if !planning_attempt_history_is_consistent(
        conn,
        graph_id,
        source_revision,
        retry_count,
        proposal_attempts,
        provider_failures,
        &hold_code,
    )? {
        return Ok(None);
    }
    Ok(Some(PlanningRetryCandidate {
        graph_id,
        hold_code,
        retry_count,
    }))
}

pub(crate) fn exhausted_planning_retry_is_eligible(
    conn: &Connection,
    source_task_id: i64,
    now: i64,
) -> Result<bool> {
    Ok(planning_retry_candidate(conn, source_task_id, now)?
        .is_some_and(|candidate| candidate.retry_count < MAX_OPERATOR_RETRIES))
}

/// Explicitly resume an exhausted, pre-materialization planning aggregate, or
/// one held by a [`RETRYABLE_PLANNER_BLOCKER`] planner blocker.
///
/// Every eligibility and negative-evidence check is made under one immediate
/// transaction. A stale or racing caller is a clean negative; attempt history
/// is retained and only an exhausted current budget is reset (a blocker
/// consumed neither budget). Either way the graph re-enters the provider
/// backoff re-drain path with its frozen base and planner session cleared, so
/// the next attempt binds a fresh base. Dependents parked because the source
/// failed are restored to `open` in the same transaction.
pub fn retry_exhausted_planning(
    conn: &mut Connection,
    source_task_id: i64,
    by: &str,
    now: i64,
) -> Result<PlanningRetryOutcome> {
    let tx = begin_immediate(conn)?;
    let Some(candidate) = planning_retry_candidate(&tx, source_task_id, now)? else {
        tx.commit().map_err(map_sql_err)?;
        return Ok(PlanningRetryOutcome::NotEligible);
    };
    let PlanningRetryCandidate {
        graph_id,
        hold_code,
        retry_count,
    } = candidate;
    if retry_count >= MAX_OPERATOR_RETRIES {
        tx.commit().map_err(map_sql_err)?;
        return Ok(PlanningRetryOutcome::RetryCapExhausted { retry_count });
    }

    let generation = retry_count + 1;
    crate::agents::touch(&tx, by, now)?;
    let changed = tx.execute(
        "UPDATE task_decompositions
         SET state='provider-backoff',freeze_active=0,
             proposal_attempts=CASE WHEN hold_code='proposal-attempts-exhausted'
                                    THEN 0 ELSE proposal_attempts END,
             provider_failures=CASE WHEN hold_code='provider-attempts-exhausted'
                                    THEN 0 ELSE provider_failures END,
             operator_retry_count=?2,planner_session_id=NULL,frozen_base_sha=NULL,
             accepted_proposal_json=NULL,accepted_classifications_json=NULL,
             hold_code=NULL,hold_summary=NULL,updated_at=?3
         WHERE id=?1 AND state='held' AND active=0 AND freeze_active=0
           AND accepted_plan_revision IS NULL
           AND hold_code=?4 AND operator_retry_count=?5",
        params![graph_id, generation, now, hold_code, retry_count],
    )?;
    if changed != 1 {
        tx.commit().map_err(map_sql_err)?;
        return Ok(PlanningRetryOutcome::NotEligible);
    }
    let source_changed = tx.execute(
        "UPDATE tasks SET status='planning',assignee=NULL,reviewer=NULL,updated_at=?2
         WHERE id=?1 AND status='failed' AND assignee IS NULL AND reviewer IS NULL
           AND revision=(SELECT planned_source_revision FROM task_decompositions WHERE id=?3)",
        params![source_task_id, now, graph_id],
    )?;
    if source_changed != 1 {
        return Ok(PlanningRetryOutcome::NotEligible);
    }
    // The source is non-terminal again, so dependents the cascade parked on
    // its failure wait as open-but-unready and dispatch once it is `done`.
    crate::tasks::resume_dependents_parked_on(&tx, source_task_id, by, now)?;
    crate::events::emit(
        &tx,
        "decomposition_planning_retry",
        &format!("task#{source_task_id}"),
        &format!("planning retry generation {generation} requested by {by}"),
        now,
    )?;
    tx.commit().map_err(map_sql_err)?;
    Ok(PlanningRetryOutcome::Retried {
        graph_id,
        generation,
    })
}

/// Admission guard shared by both planning entry points, evaluated inside the
/// caller's `BEGIN IMMEDIATE`: the source is an eligible open revision, no
/// reviewer provisioning is reserved, no other graph holds planning authority
/// (the coordinator's single planning slot), and fewer than `?3` graphs are
/// counted. A false result is a clean `Ok(None)`.
fn planning_admissible(
    tx: &Transaction<'_>,
    source_task_id: i64,
    expected_revision: i64,
    max_active_graphs: usize,
) -> Result<bool> {
    let branch_sync_ref = crate::tasks::BRANCH_SYNC_REF_PRESENT_SQL;
    Ok(tx.query_row(
        &format!(
            "SELECT EXISTS(SELECT 1 FROM tasks
         WHERE id=?1 AND status='open' AND revision=?2 AND assignee IS NULL
           AND review_only=0 AND continue_pr IS NULL AND terminal_leaf=0
           AND NOT {branch_sync_ref}
           AND NOT EXISTS (SELECT 1 FROM reviewer_provision_reservations)
           AND NOT EXISTS (SELECT 1 FROM task_decompositions WHERE freeze_active=1)
           AND (SELECT COUNT(*) FROM task_decompositions
                WHERE {COUNTED_GRAPH_PREDICATE}) < ?3)"
        ),
        params![
            source_task_id,
            expected_revision,
            graph_limit(max_active_graphs)?
        ],
        |row| row.get(0),
    )?)
}

/// Acquire planning authority and move one stable source revision to
/// `planning`, admitted only while fewer than `max_active_graphs` graphs are
/// counted. `Ok(None)` is the expected result of a stale/racing request.
pub fn begin_planning(conn: &mut Connection, input: &BeginPlanning<'_>) -> Result<Option<i64>> {
    let tx = begin_immediate(conn)?;
    let branch_sync_ref = crate::tasks::BRANCH_SYNC_REF_PRESENT_SQL;
    let eligible = planning_admissible(
        &tx,
        input.source_task_id,
        input.expected_revision,
        input.max_active_graphs,
    )?;
    if !eligible {
        return Ok(None);
    }
    let inserted = tx.execute(
        "INSERT INTO task_decompositions(
             source_task_id,state,active,freeze_active,planned_source_revision,
             planner_provider,planner_model,frozen_base_sha,created_at,updated_at)
         VALUES (?1,'freeze-requested',0,1,?2,?3,?4,NULL,?5,?5)",
        params![
            input.source_task_id,
            input.expected_revision,
            input.provider,
            input.model,
            input.now
        ],
    );
    if matches!(&inserted, Err(error) if is_unique_constraint(error)) {
        return Ok(None);
    }
    inserted.map_err(map_sql_err)?;
    let graph_id = tx.last_insert_rowid();
    let changed = tx.execute(
        &format!(
            "UPDATE tasks SET status='planning', updated_at=?3
         WHERE id=?1 AND status='open' AND revision=?2 AND assignee IS NULL
           AND review_only=0 AND continue_pr IS NULL AND terminal_leaf=0
           AND NOT {branch_sync_ref}"
        ),
        params![input.source_task_id, input.expected_revision, input.now],
    )?;
    if changed != 1 {
        return Ok(None);
    }
    tx.commit().map_err(map_sql_err)?;
    Ok(Some(graph_id))
}

/// Atomically win planning authority, consume one planner allocation turn, and bind the
/// resulting immutable assignment to the new aggregate. A stale/lost planning request
/// returns `Ok(None)` before touching routing state.
pub fn begin_routed_planning(
    conn: &mut Connection,
    input: &BeginRoutedPlanning<'_>,
) -> Result<Option<(i64, crate::role_assignments::RoleAssignment)>> {
    let expected_key = format!(
        "planner:task:{}:revision:{}",
        input.source_task_id, input.expected_revision
    );
    if input.assignment.role != "planner"
        || input.assignment.task_id != Some(input.source_task_id)
        || input.assignment.pr_number.is_some()
        || input.assignment.review_stage.is_some()
        || input.assignment.responsibility_key != expected_key
    {
        return Err(QuorumError::Usage(
            "planner assignment does not match source responsibility".into(),
        ));
    }
    let tx = begin_immediate(conn)?;
    let branch_sync_ref = crate::tasks::BRANCH_SYNC_REF_PRESENT_SQL;
    let eligible = planning_admissible(
        &tx,
        input.source_task_id,
        input.expected_revision,
        input.max_active_graphs,
    )?;
    if !eligible {
        return Ok(None);
    }
    let assignment = crate::role_assignments::assign_or_get_tx(
        &tx,
        input.assignment,
        input.pool,
        input.seed,
        input.now,
    )?;
    let inserted = insert_routed_planning_evidence(&tx, input, &assignment);
    if matches!(&inserted, Err(QuorumError::Db(error)) if is_unique_constraint(error)) {
        return Ok(None);
    }
    inserted?;
    let graph_id = tx.last_insert_rowid();
    let changed = tx.execute(
        &format!(
            "UPDATE tasks SET status='planning',updated_at=?3
         WHERE id=?1 AND status='open' AND revision=?2 AND assignee IS NULL
           AND review_only=0 AND continue_pr IS NULL AND terminal_leaf=0
           AND NOT {branch_sync_ref}"
        ),
        params![input.source_task_id, input.expected_revision, input.now],
    )?;
    if changed != 1 {
        return Ok(None);
    }
    tx.commit().map_err(map_sql_err)?;
    Ok(Some((graph_id, assignment)))
}

const ROUTED_PLANNING_INSERT: &str = "INSERT INTO task_decompositions(
        source_task_id,state,active,freeze_active,planned_source_revision,
        planner_provider,planner_model,planner_assignment_id,frozen_base_sha,
        created_at,updated_at)
    SELECT :source_task_id,'freeze-requested',0,1,:source_revision,
        :planner_provider,:planner_model,:quorum_assignment_id,NULL,:now,:now
    /* quorum-role-assignment-guard */";

fn insert_routed_planning_evidence(
    tx: &Transaction<'_>,
    input: &BeginRoutedPlanning<'_>,
    assignment: &crate::role_assignments::RoleAssignment,
) -> Result<()> {
    let responsibility = format!(
        "planner:task:{}:revision:{}",
        input.source_task_id, input.expected_revision
    );
    let context = crate::role_assignments::EvidenceAssignmentContext {
        role_assignment_id: Some(assignment.id),
        task_id: Some(input.source_task_id),
        responsibility_key: &responsibility,
        role: "planner",
        provider: &assignment.provider,
        runner: &assignment.runner,
        model: &assignment.model,
        effort: &assignment.effort,
    };
    crate::role_assignments::guarded_evidence_insert(
        tx,
        "planner aggregate",
        &context,
        ROUTED_PLANNING_INSERT,
        &[
            (":source_task_id", &input.source_task_id),
            (":source_revision", &input.expected_revision),
            (":planner_provider", &assignment.provider),
            (":planner_model", &assignment.model),
            (":now", &input.now),
        ],
    )
}

/// Link a planning aggregate to the durable routing assignment that selected its
/// executable profile. The guarded join prevents a caller from attaching another task,
/// revision, or role's assignment. Rebinding to a different assignment fails closed.
pub fn bind_planner_assignment(
    conn: &mut Connection,
    graph_id: i64,
    assignment_id: i64,
    now: i64,
) -> Result<bool> {
    let tx = begin_immediate(conn)?;
    let valid: bool = tx.query_row(
        "SELECT EXISTS(
             SELECT 1 FROM task_decompositions d
             JOIN role_assignments a ON a.id=?2
             WHERE d.id=?1 AND a.role='planner'
               AND a.task_id=d.source_task_id
               AND a.responsibility_key=(
                   'planner:task:' || d.source_task_id || ':revision:' || d.planned_source_revision)
               AND a.provider=d.planner_provider AND a.model=d.planner_model
               AND (d.planner_assignment_id IS NULL OR d.planner_assignment_id=a.id)
         )",
        params![graph_id, assignment_id],
        |row| row.get(0),
    )?;
    if !valid {
        return Ok(false);
    }
    let changed = tx.execute(
        "UPDATE task_decompositions SET planner_assignment_id=?2,updated_at=?3
         WHERE id=?1 AND (planner_assignment_id IS NULL OR planner_assignment_id=?2)",
        params![graph_id, assignment_id, now],
    )?;
    tx.commit().map_err(map_sql_err)?;
    Ok(changed == 1)
}

pub fn bind_frozen_base_and_enter_planning(
    conn: &mut Connection,
    graph_id: i64,
    sha: &str,
    now: i64,
) -> Result<bool> {
    if !matches!(sha.len(), 40 | 64) || !sha.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return Err(QuorumError::Usage("invalid frozen base SHA".into()));
    }
    let tx = begin_immediate(conn)?;
    // There is no drain precondition: unrelated work may be started while a
    // graph plans. `sha` is the base-branch head the daemon read (outside this
    // transaction) when planning starts; the planner reads that commit through
    // the read-only snapshot archive, so the base never moves during one
    // planning attempt. Binding is once per attempt (`frozen_base_sha IS NULL`),
    // and a zero-row update is an expected lost race (invariant #3).
    let changed = tx.execute(
        "UPDATE task_decompositions SET state='planning',frozen_base_sha=?2,updated_at=?3
         WHERE id=?1 AND state='draining' AND freeze_active=1 AND active=0
           AND frozen_base_sha IS NULL",
        params![graph_id, sha, now],
    )?;
    tx.commit().map_err(map_sql_err)?;
    Ok(changed == 1)
}

/// Bounded, NUL-free lifecycle text for a planner blocker hold. The summary
/// already carries the planner's evidence and required decision; the whole
/// body is capped at [`ATTEMPT_SUMMARY_MAX_BYTES`] on a UTF-8 char boundary.
fn planner_blocker_event_body(category: &str, summary: &str) -> String {
    let body = format!("planner blocker {category}: {summary}").replace('\0', "\u{FFFD}");
    crate::tasks::truncate_utf8(&body, ATTEMPT_SUMMARY_MAX_BYTES)
}

/// Record one bounded planning result. A valid blocker holds immediately and
/// consumes neither retry budget. Returns the new ordinal for retry attempts.
pub fn record_attempt(
    conn: &mut Connection,
    graph_id: i64,
    kind: &str,
    reason_code: &str,
    summary: &str,
    now: i64,
) -> Result<Option<i64>> {
    if summary.len() > ATTEMPT_SUMMARY_MAX_BYTES
        || reason_code.is_empty()
        || reason_code.len() > 128
    {
        return Err(QuorumError::Usage(
            "invalid bounded decomposition attempt".into(),
        ));
    }
    if !matches!(kind, "proposal" | "provider" | "blocker") {
        return Err(QuorumError::Usage(
            "invalid decomposition attempt kind".into(),
        ));
    }
    let tx = begin_immediate(conn)?;
    let row: Option<(i64, i64, i64, i64, i64)> = tx
        .query_row(
            "SELECT source_task_id,planned_source_revision,proposal_attempts,provider_failures,
                    operator_retry_count
             FROM task_decompositions WHERE id=?1 AND active=0
               AND state NOT IN ('held','completed','cancelled')",
            [graph_id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
        )
        .optional()?;
    let Some((source_id, source_revision, proposals, providers, retry_generation)) = row else {
        return Ok(None);
    };
    if kind == "blocker" {
        tx.execute(
            "UPDATE task_decompositions SET state='held',freeze_active=0,
                 hold_code=?2,hold_summary=?3,updated_at=?4 WHERE id=?1",
            params![graph_id, reason_code, summary, now],
        )?;
        tx.execute(
            "UPDATE tasks SET status='failed',updated_at=?2
             WHERE id=?1 AND status='planning'",
            params![source_id, now],
        )?;
        let ordinal: i64 = tx.query_row(
            "SELECT COALESCE(MAX(ordinal),0)+1 FROM decomposition_attempts
             WHERE graph_id=?1 AND source_revision=?2 AND kind='blocker'",
            params![graph_id, source_revision],
            |row| row.get(0),
        )?;
        tx.execute(
            "INSERT INTO decomposition_attempts(graph_id,source_revision,kind,ordinal,
                 retry_generation,reason_code,summary,created_at)
             VALUES (?1,?2,'blocker',?3,?4,?5,?6,?7)",
            params![
                graph_id,
                source_revision,
                ordinal,
                retry_generation,
                reason_code,
                summary,
                now
            ],
        )?;
        crate::events::emit(
            &tx,
            PLANNER_BLOCKER_HOLD_EVENT,
            &format!("task#{source_id}"),
            &planner_blocker_event_body(reason_code, summary),
            now,
        )?;
        tx.commit().map_err(map_sql_err)?;
        return Ok(Some(ordinal));
    }
    let (current, cap, column) = if kind == "proposal" {
        (proposals, MAX_PROPOSAL_ATTEMPTS, "proposal_attempts")
    } else {
        (providers, MAX_PROVIDER_FAILURES, "provider_failures")
    };
    if current >= cap {
        return Ok(None);
    }
    let ordinal: i64 = tx.query_row(
        "SELECT COALESCE(MAX(ordinal),0)+1 FROM decomposition_attempts
         WHERE graph_id=?1 AND source_revision=?2 AND kind=?3",
        params![graph_id, source_revision, kind],
        |row| row.get(0),
    )?;
    tx.execute(
        "INSERT INTO decomposition_attempts(graph_id,source_revision,kind,ordinal,
             retry_generation,reason_code,summary,created_at)
         VALUES (?1,?2,?3,?4,?5,?6,?7,?8)",
        params![
            graph_id,
            source_revision,
            kind,
            ordinal,
            retry_generation,
            reason_code,
            summary,
            now
        ],
    )?;
    let sql = format!("UPDATE task_decompositions SET {column}=?2,updated_at=?3 WHERE id=?1");
    let next_count = current + 1;
    tx.execute(&sql, params![graph_id, next_count, now])?;
    if next_count == cap {
        // An exhaustion reached in preclassifying/validating discards the
        // unmaterialized proposal and its classification with the hold, like
        // the proposal-exhausted rejection path, so the hold stays retryable.
        tx.execute(
            "UPDATE task_decompositions SET state='held',freeze_active=0,
                 accepted_proposal_json=NULL,accepted_classifications_json=NULL,
                 hold_code=?2,hold_summary=?3,updated_at=?4 WHERE id=?1",
            params![graph_id, format!("{kind}-attempts-exhausted"), summary, now],
        )?;
        tx.execute(
            "UPDATE tasks SET status='failed',updated_at=?2
             WHERE id=?1 AND status='planning'",
            params![source_id, now],
        )?;
    } else if kind == "provider" {
        tx.execute(
            "UPDATE task_decompositions SET state='provider-backoff',freeze_active=0,
                 frozen_base_sha=NULL,updated_at=?2 WHERE id=?1",
            params![graph_id, now],
        )?;
    }
    tx.commit().map_err(map_sql_err)?;
    Ok(Some(ordinal))
}

/// Reject a durable proposal from one of its post-planner validation phases.
///
/// The attempt evidence and retry/hold transition are committed together so a
/// rejected proposal can never become runnable or lose its actionable reason
/// across a crash. `Ok(false)` is a clean loss of graph or source authority.
/// Per-attempt eligibility + fewest-L rank a proposal rejection persists into
/// `decomposition_attempts`. `structural()` is the "not eligible, no plan
/// context" default the non-classified rejection sites pass in.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct AttemptEligibility {
    pub eligible: bool,
    pub oversized_count: Option<i64>,
    pub max_oversized_cx: Option<i64>,
    pub total_children: Option<i64>,
}

impl AttemptEligibility {
    /// A rejection that does not meet the size-only criterion (structural /
    /// DAG / provider / invalid JSON) and has no computed plan metrics. Stored
    /// as `eligible=0` with NULL rank fields so the fewest-L fallback can
    /// distinguish "unknown" from a real zero-oversized eligible plan.
    pub fn structural() -> Self {
        Self {
            eligible: false,
            oversized_count: None,
            max_oversized_cx: None,
            total_children: None,
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub fn reject_frozen_proposal(
    conn: &mut Connection,
    graph_id: i64,
    expected_phase: &str,
    reason_code: &str,
    summary: &str,
    eligibility: AttemptEligibility,
    plan_snapshot: Option<&[PlannedChild]>,
    max_active_graphs: usize,
    now: i64,
) -> Result<bool> {
    if !matches!(expected_phase, "validating" | "preclassifying") {
        return Err(QuorumError::Usage(
            "invalid proposal rejection phase".into(),
        ));
    }
    if summary.len() > ATTEMPT_SUMMARY_MAX_BYTES
        || reason_code.is_empty()
        || reason_code.len() > 128
    {
        return Err(QuorumError::Usage(
            "invalid bounded decomposition attempt".into(),
        ));
    }
    // The snapshot is stored only alongside an eligible size-only rejection; a
    // structural rejection has no classified pair to materialize from. Reject a
    // mismatched pairing loudly rather than silently drop the snapshot.
    if plan_snapshot.is_some() && !eligibility.eligible {
        return Err(QuorumError::Usage(
            "plan snapshot recorded on ineligible attempt".into(),
        ));
    }
    let plan_snapshot_json = match plan_snapshot {
        Some(children) => Some(
            serde_json::to_string(children)
                .map_err(|error| QuorumError::Io(format!("plan snapshot serialize: {error}")))?,
        ),
        None => None,
    };

    let tx = begin_immediate(conn)?;
    let row: Option<(i64, i64, i64, i64, Option<String>)> = tx
        .query_row(
            "SELECT d.source_task_id,d.planned_source_revision,d.proposal_attempts,
                    d.operator_retry_count,d.planner_session_id
             FROM task_decompositions d JOIN tasks t ON t.id=d.source_task_id
             WHERE d.id=?1 AND d.state=?2 AND d.freeze_active=1 AND d.active=0
               AND t.status='planning' AND t.revision=d.planned_source_revision",
            params![graph_id, expected_phase],
            |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                ))
            },
        )
        .optional()?;
    let Some((source_id, source_revision, attempts, retry_generation, submission_id)) = row else {
        return Ok(false);
    };
    if attempts >= MAX_PROPOSAL_ATTEMPTS {
        return Ok(false);
    }

    let ordinal: i64 = tx.query_row(
        "SELECT COALESCE(MAX(ordinal),0)+1 FROM decomposition_attempts
         WHERE graph_id=?1 AND source_revision=?2 AND kind='proposal'",
        params![graph_id, source_revision],
        |row| row.get(0),
    )?;
    let next_count = attempts + 1;
    tx.execute(
        "INSERT INTO decomposition_attempts(graph_id,source_revision,kind,ordinal,
             retry_generation,reason_code,summary,created_at,
             eligible,oversized_count,max_oversized_cx,total_children,submission_id,
             plan_snapshot_json)
         VALUES (?1,?2,'proposal',?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13)",
        params![
            graph_id,
            source_revision,
            ordinal,
            retry_generation,
            reason_code,
            summary,
            now,
            i64::from(eligibility.eligible),
            eligibility.oversized_count,
            eligibility.max_oversized_cx,
            eligibility.total_children,
            submission_id,
            plan_snapshot_json,
        ],
    )?;
    if next_count == MAX_PROPOSAL_ATTEMPTS {
        // Terminal-leaf fallback: prefer materializing the best eligible attempt
        // over parking the graph forever. The current attempt was inserted
        // above, so it is included in the candidate pool automatically. Bump
        // `proposal_attempts` first so the durable rejection count reflects
        // every rejection whether the fallback lands or the park path fires.
        tx.execute(
            "UPDATE task_decompositions SET proposal_attempts=?2,updated_at=?3
             WHERE id=?1",
            params![graph_id, next_count, now],
        )?;
        if try_terminal_leaf_fallback(
            &tx,
            graph_id,
            source_revision,
            source_id,
            max_active_graphs,
            now,
        )? {
            tx.commit().map_err(map_sql_err)?;
            return Ok(true);
        }
        tx.execute(
            "UPDATE task_decompositions SET state='held',freeze_active=0,
                 proposal_attempts=?2,accepted_proposal_json=NULL,
                 accepted_classifications_json=NULL,
                 planner_session_id=NULL,hold_code='proposal-attempts-exhausted',
                 hold_summary=?3,updated_at=?4
             WHERE id=?1",
            params![graph_id, next_count, summary, now],
        )?;
        tx.execute(
            "UPDATE tasks SET status='failed',updated_at=?2
             WHERE id=?1 AND status='planning'",
            params![source_id, now],
        )?;
    } else {
        tx.execute(
            "UPDATE task_decompositions SET state='planning',proposal_attempts=?2,
                 accepted_proposal_json=NULL,accepted_classifications_json=NULL,
                 planner_session_id=NULL,updated_at=?3
             WHERE id=?1",
            params![graph_id, next_count, now],
        )?;
    }
    tx.commit().map_err(map_sql_err)?;
    Ok(true)
}

/// Kind for the terminal-leaf fallback audit event. Emitted inside the same
/// rejection transaction that materializes the fallback plan so a reader can
/// never see the size-relaxed materialization without its provenance.
pub const TERMINAL_LEAF_FALLBACK_EVENT: &str = "decomposition_terminal_leaf_fallback";

/// Pick the best eligible past attempt for this graph/source_revision and
/// materialize its stored plan as terminal leaves inside the caller's
/// transaction. Returns `Ok(true)` when the fallback landed and the caller
/// should commit without parking; `Ok(false)` when no eligible attempt with a
/// materializable snapshot exists (park exactly as before).
///
/// Selection order (task #230): min oversized_count → min max_oversized_cx →
/// min total_children → most recent generation → most recent ordinal. Only the
/// top-ranked candidate is attempted: a stored snapshot is written from a
/// classifier pair that already survived preclassification, so a later
/// materialization failure is a lifecycle-invariant break, not a routine loss.
fn try_terminal_leaf_fallback(
    tx: &Transaction<'_>,
    graph_id: i64,
    source_revision: i64,
    source_id: i64,
    max_active_graphs: usize,
    now: i64,
) -> Result<bool> {
    let candidate: Option<(i64, i64, i64, i64, i64, String)> = tx
        .query_row(
            "SELECT ordinal,retry_generation,
                    COALESCE(oversized_count,0),
                    COALESCE(max_oversized_cx,0),
                    COALESCE(total_children,0),
                    plan_snapshot_json
             FROM decomposition_attempts
             WHERE graph_id=?1 AND source_revision=?2 AND kind='proposal'
               AND eligible=1 AND plan_snapshot_json IS NOT NULL
             ORDER BY oversized_count ASC, max_oversized_cx ASC, total_children ASC,
                      retry_generation DESC, ordinal DESC
             LIMIT 1",
            params![graph_id, source_revision],
            |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                    row.get(5)?,
                ))
            },
        )
        .optional()?;
    let Some((
        ordinal,
        retry_generation,
        oversized_count,
        max_oversized_cx,
        total_children,
        snapshot_json,
    )) = candidate
    else {
        return Ok(false);
    };
    let children: Vec<PlannedChild> = serde_json::from_str(&snapshot_json).map_err(|error| {
        QuorumError::Io(format!("stored plan snapshot did not deserialize: {error}"))
    })?;
    validate_planned_children(&children)?;
    let materialized = materialize_terminal_children_in_tx(
        tx,
        graph_id,
        source_revision,
        &children,
        max_active_graphs,
        now,
    )?;
    if materialized.is_none() {
        return Ok(false);
    }
    let body = serde_json::json!({
        "graph_id": graph_id,
        "source_task_id": source_id,
        "source_revision": source_revision,
        "attempt_ordinal": ordinal,
        "retry_generation": retry_generation,
        "oversized_count": oversized_count,
        "max_oversized_cx": max_oversized_cx,
        "total_children": total_children,
        "reason": "size-relaxed terminal-leaf fallback after proposal-budget exhaustion",
    })
    .to_string();
    crate::events::emit(
        tx,
        TERMINAL_LEAF_FALLBACK_EVENT,
        &format!("task#{source_id}"),
        &body,
        now,
    )?;
    // Surface the fallback in `quorum status` ALERTS and the dashboard's
    // needs_attention alert pane by persisting an owner-scoped alert message.
    // The source moves to `decomposed` and the graph goes `active`, so neither
    // planning_holds, blocked_tasks, nor merge_waits would carry this signal
    // otherwise. Bounded body; TTL matches the ordinary alert lifetime.
    let alert_body = format!(
        "task #{source_id}: decomposition proposal budget exhausted; \
         terminal-leaf fallback materialized {total_children} children \
         from attempt {ordinal} (generation {retry_generation}, \
         oversized_count={oversized_count}, max_oversized_cx={max_oversized_cx})"
    );
    tx.execute(
        "INSERT INTO messages(ts, author, topic, kind, body, refs, expires_at, recipient)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
        params![
            now,
            "system",
            crate::feed::DEFAULT_TOPIC,
            "alert",
            &alert_body,
            format!("task#{source_id}"),
            now + crate::feed::DEFAULT_MESSAGE_TTL_SECS,
            "owner",
        ],
    )?;
    Ok(true)
}

/// Reacquire planning authority before retrying a provider failure or resuming
/// a recovery-reset aggregate. The guarded write admits the graph only while no
/// other graph holds planning authority and fewer than `max_active_graphs`
/// other graphs are counted, all under the `BEGIN IMMEDIATE` write lock.
/// `Ok(false)` is a normal loss.
pub fn reacquire_freeze(
    conn: &mut Connection,
    graph_id: i64,
    max_active_graphs: usize,
    now: i64,
) -> Result<bool> {
    let limit = graph_limit(max_active_graphs)?;
    let tx = begin_immediate(conn)?;
    let changed = tx
        .query_row(
            &format!(
                "UPDATE task_decompositions SET state='freeze-requested',freeze_active=1,updated_at=?2
         WHERE id=?1 AND state IN ('provider-backoff','freeze-requested')
           AND active=0 AND freeze_active=0
           AND NOT EXISTS (SELECT 1 FROM reviewer_provision_reservations)
           AND NOT EXISTS (
               SELECT 1 FROM task_decompositions other
               WHERE other.id!=?1 AND other.freeze_active=1
           )
           AND (SELECT COUNT(*) FROM task_decompositions other
                WHERE other.id!=?1 AND {COUNTED_GRAPH_PREDICATE}) < ?3
         RETURNING id"
            ),
            params![graph_id, now, limit],
            |row| row.get::<_, i64>(0),
        )
        .optional()?;
    tx.commit().map_err(map_sql_err)?;
    Ok(changed.is_some())
}

/// Advance a freeze-owning aggregate through its daemon phases. This is a
/// guarded state write, not an orchestration policy decision.
pub fn set_frozen_phase(
    conn: &mut Connection,
    graph_id: i64,
    expected: &str,
    next: &str,
    planner_session_id: Option<&str>,
    now: i64,
) -> Result<bool> {
    let tx = begin_immediate(conn)?;
    let changed = set_frozen_phase_tx(&tx, graph_id, expected, next, planner_session_id, now)?;
    tx.commit().map_err(map_sql_err)?;
    Ok(changed)
}

/// The guarded phase write itself, inside a caller-owned transaction, so one
/// caller may serialize it with the authority record that depends on it.
fn set_frozen_phase_tx(
    tx: &Transaction<'_>,
    graph_id: i64,
    expected: &str,
    next: &str,
    planner_session_id: Option<&str>,
    now: i64,
) -> Result<bool> {
    const PHASES: &[&str] = &[
        "freeze-requested",
        "draining",
        "planning",
        "validating",
        "preclassifying",
    ];
    if !PHASES.contains(&expected) || !PHASES.contains(&next) {
        return Err(QuorumError::Usage("invalid frozen planning phase".into()));
    }
    let changed = tx.execute(
        "UPDATE task_decompositions SET state=?3,planner_session_id=?4,updated_at=?5
         WHERE id=?1 AND state=?2 AND freeze_active=1 AND active=0",
        params![graph_id, expected, next, planner_session_id, now],
    )?;
    Ok(changed == 1)
}

/// Record one planner attempt's run identity on its graph and issue that run's
/// `planner` capability in a single `BEGIN IMMEDIATE` transaction, before the
/// provider spawns.
///
/// `capabilities::resolve_planner_context` admits a `SubmitPlan` only when the
/// capability's run id is also the graph's `planner_session_id`. Writing both
/// records in one transaction is what makes that pairing atomic: a lost race
/// leaves neither, so a capability can never exist without the live planner
/// session that authorizes it.
///
/// Returns `false` for that expected lost race (invariant #3) — the graph left
/// `planning`, lost its freeze, or is not the named source's graph. The caller
/// must not spawn.
pub fn issue_planner_run(
    conn: &mut Connection,
    graph_id: i64,
    source_task_id: i64,
    run_id: &str,
    agent: &str,
    now: i64,
) -> Result<bool> {
    if run_id.is_empty()
        || run_id.contains('\0')
        || agent.is_empty()
        || agent.contains('\0')
        || source_task_id <= 0
    {
        return Err(QuorumError::BadInput(
            "invalid planner capability identity".into(),
        ));
    }
    let tx = begin_immediate(conn)?;
    // The phase write alone does not prove the caller named this graph's own
    // source task, and the capability carries that task id: a mismatch would
    // issue authority the planner resolver could never honor.
    let owns_source: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM task_decompositions
         WHERE id=?1 AND source_task_id=?2 AND state='planning'
           AND freeze_active=1 AND active=0)",
        params![graph_id, source_task_id],
        |row| row.get(0),
    )?;
    if !owns_source {
        return Ok(false);
    }
    if !set_frozen_phase_tx(&tx, graph_id, "planning", "planning", Some(run_id), now)? {
        return Ok(false);
    }
    crate::capabilities::issue_tx(&tx, run_id, source_task_id, agent, "planner", now)?;
    tx.commit().map_err(map_sql_err)?;
    Ok(true)
}

/// Reject a durable accepted proposal and atomically return its freeze-owning
/// aggregate to planning. A later planner turn must never inherit the rejected
/// JSON after a restart.
pub fn reset_accepted_proposal_to_planning(
    conn: &mut Connection,
    graph_id: i64,
    expected: &str,
    now: i64,
) -> Result<bool> {
    if !matches!(expected, "validating" | "preclassifying") {
        return Err(QuorumError::Usage(
            "accepted proposal may only be reset from validation phases".into(),
        ));
    }
    let tx = begin_immediate(conn)?;
    let changed = tx.execute(
        "UPDATE task_decompositions
         SET state='planning',planner_session_id=NULL,accepted_proposal_json=NULL,
             accepted_classifications_json=NULL,updated_at=?3
         WHERE id=?1 AND state=?2 AND freeze_active=1 AND active=0",
        params![graph_id, expected, now],
    )?;
    tx.commit().map_err(map_sql_err)?;
    Ok(changed == 1)
}

/// Durably accept one bounded provider proposal before leaving planning. The
/// graph enters `preclassifying` (the closed-book classifier runs before the
/// Arbiter), which makes preclassifying and validating restart-resumable
/// without charging a semantic rejection budget. Any classification from an
/// earlier proposal is discarded with it.
pub fn accept_proposal(
    conn: &mut Connection,
    graph_id: i64,
    proposal_json: &str,
    now: i64,
) -> Result<bool> {
    if proposal_json.is_empty()
        || proposal_json.len() > 65_536
        || serde_json::from_str::<serde_json::Value>(proposal_json).is_err()
    {
        return Err(QuorumError::Usage(
            "invalid bounded accepted decomposition proposal".into(),
        ));
    }
    let tx = begin_immediate(conn)?;
    let changed = tx.execute(
        "UPDATE task_decompositions
         SET state='preclassifying',accepted_proposal_json=?2,
             accepted_classifications_json=NULL,updated_at=?3
         WHERE id=?1 AND state='planning' AND freeze_active=1 AND active=0",
        params![graph_id, proposal_json, now],
    )?;
    tx.commit().map_err(map_sql_err)?;
    Ok(changed == 1)
}

/// Durably accept the classifier's complete verdict batch for the accepted
/// proposal and advance `preclassifying` -> `validating`, where the Arbiter
/// gates the classified proposal. The batch is persisted next to the proposal
/// so the later materialization (and a restart inside `validating`) consumes
/// exactly the classification that was reviewed rather than re-running a
/// non-deterministic classifier. Guarded on `preclassifying` with a present
/// proposal: a zero-row bind is a clean lost race (invariant #3).
pub fn accept_classifications(
    conn: &mut Connection,
    graph_id: i64,
    classifications_json: &str,
    now: i64,
) -> Result<bool> {
    if classifications_json.is_empty()
        || classifications_json.len() > 65_536
        || serde_json::from_str::<serde_json::Value>(classifications_json).is_err()
    {
        return Err(QuorumError::Usage(
            "invalid bounded accepted decomposition classification".into(),
        ));
    }
    let tx = begin_immediate(conn)?;
    let changed = tx.execute(
        "UPDATE task_decompositions
         SET state='validating',accepted_classifications_json=?2,updated_at=?3
         WHERE id=?1 AND state='preclassifying' AND freeze_active=1 AND active=0
           AND accepted_proposal_json IS NOT NULL",
        params![graph_id, classifications_json, now],
    )?;
    tx.commit().map_err(map_sql_err)?;
    Ok(changed == 1)
}

/// A generated child may materialize only when it is ready, not a duplicate,
/// and not `XL`. Materialized children are terminal leaves, so `L` children
/// are intentionally not subject to the root size-dispatch policy.
fn classification_is_child_dispatchable(raw: &str) -> bool {
    let owned = Some(raw.to_owned());
    if !crate::tasks::classification_is_complete(&owned) {
        return false;
    }
    let Ok(value) = serde_json::from_str::<serde_json::Value>(raw) else {
        return false;
    };
    let size = value.get("cx_size").and_then(|v| v.as_str());
    let cx_est = value.get("cx_est").and_then(|v| v.as_i64());
    let ready = value.get("cx_ready").and_then(|v| v.as_bool());
    let duplicate = value
        .get("cx_dup_of")
        .and_then(|v| v.as_array())
        .is_some_and(|values| !values.is_empty());
    let size_ok = matches!(size, Some("S" | "M" | "L")) && cx_est.is_some();
    size_ok && ready == Some(true) && !duplicate
}

/// Atomically create every stored-plan child as a terminal implementation leaf.
/// The returned IDs follow proposal order. No child row can survive a failed
/// validation or insert.
pub fn materialize_terminal_children(
    conn: &mut Connection,
    graph_id: i64,
    expected_source_revision: i64,
    children: &[PlannedChild],
    max_active_graphs: usize,
    now: i64,
) -> Result<Option<Vec<i64>>> {
    validate_planned_children(children)?;
    let tx = begin_immediate(conn)?;
    let ids = match materialize_terminal_children_in_tx(
        &tx,
        graph_id,
        expected_source_revision,
        children,
        max_active_graphs,
        now,
    )? {
        Some(ids) => ids,
        None => return Ok(None),
    };
    tx.commit().map_err(map_sql_err)?;
    Ok(Some(ids))
}

/// Structural validation on a planned-child slice, shared by both the
/// standalone materialization and the in-tx best-attempt fallback so a stored
/// snapshot cannot bypass the classifier/DAG gates by side-loading through the
/// exhaustion path.
fn validate_planned_children(children: &[PlannedChild]) -> Result<()> {
    if !(MIN_CHILDREN..=MAX_CHILDREN).contains(&children.len()) {
        return Err(QuorumError::Usage(
            "a decomposition requires 2 to 8 children".into(),
        ));
    }
    let keys: HashSet<&str> = children
        .iter()
        .map(|child| child.local_key.as_str())
        .collect();
    if keys.len() != children.len()
        || children.iter().any(|child| {
            child.local_key.is_empty()
                || child.title.trim().is_empty()
                || !classification_is_child_dispatchable(&child.classification_refs)
                || child
                    .prerequisite_keys
                    .iter()
                    .any(|key| key == &child.local_key || !keys.contains(key.as_str()))
        })
    {
        return Err(QuorumError::Usage(
            "invalid or unclassified decomposition children".into(),
        ));
    }
    // Kahn traversal rejects cycles before the write transaction.
    let mut remaining: HashMap<&str, usize> = children
        .iter()
        .map(|child| (child.local_key.as_str(), child.prerequisite_keys.len()))
        .collect();
    let mut completed = HashSet::new();
    loop {
        let ready: Vec<&str> = remaining
            .iter()
            .filter(|(key, degree)| **degree == 0 && !completed.contains(**key))
            .map(|(key, _)| *key)
            .collect();
        if ready.is_empty() {
            break;
        }
        for key in ready {
            completed.insert(key);
            for child in children {
                if child.prerequisite_keys.iter().any(|dep| dep == key) {
                    *remaining.get_mut(child.local_key.as_str()).unwrap() -= 1;
                }
            }
        }
    }
    if completed.len() != children.len() {
        return Err(QuorumError::Usage(
            "decomposition graph contains a cycle".into(),
        ));
    }
    Ok(())
}

/// The guarded materialization body inside a caller-owned transaction, so the
/// exhaustion-path terminal-leaf fallback can serialize it with the same
/// bounded rejection write that today parks the graph. The caller must have
/// already run [`validate_planned_children`] and must commit on `Ok(Some(_))`.
fn materialize_terminal_children_in_tx(
    tx: &Transaction<'_>,
    graph_id: i64,
    expected_source_revision: i64,
    children: &[PlannedChild],
    max_active_graphs: usize,
    now: i64,
) -> Result<Option<Vec<i64>>> {
    let aggregate: Option<MaterializationSource> = tx
        .query_row(
            "SELECT d.source_task_id,d.planned_source_revision,d.plan_revision,
                    t.priority,t.created_by,t.depends_on,t.target_branch
             FROM task_decompositions d JOIN tasks t ON t.id=d.source_task_id
             WHERE d.id=?1 AND d.state IN ('planning','validating','preclassifying')
               AND d.freeze_active=1 AND d.active=0 AND t.status='planning'
               AND t.revision=?2",
            params![graph_id, expected_source_revision],
            |r| {
                Ok((
                    r.get(0)?,
                    r.get(1)?,
                    r.get(2)?,
                    r.get(3)?,
                    r.get(4)?,
                    r.get(5)?,
                    r.get(6)?,
                ))
            },
        )
        .optional()?;
    let Some((
        source_id,
        planned_revision,
        plan_revision,
        priority,
        creator,
        source_depends_on,
        source_target_branch,
    )) = aggregate
    else {
        return Ok(None);
    };
    if planned_revision != expected_source_revision {
        return Ok(None);
    }
    let existing_active: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM task_graph_members WHERE graph_id=?1 AND active=1)",
        [graph_id],
        |r| r.get(0),
    )?;
    if existing_active {
        return Ok(None);
    }
    // Counted-limit admission runs before any child insert. The exhaustion
    // fallback shares the caller's rejection transaction and commits it on a
    // refusal (to park the graph), so a refusal discovered only after the
    // inserts would commit orphan children and members. Under the held write
    // lock this read and the guarded activation UPDATE below see the same
    // counted set; the UPDATE remains the authority.
    let admitted: bool = tx.query_row(
        &format!(
            "SELECT (SELECT COUNT(*) FROM task_decompositions other
                     WHERE other.id!=?1 AND {COUNTED_GRAPH_PREDICATE}) < ?2"
        ),
        params![graph_id, graph_limit(max_active_graphs)?],
        |r| r.get(0),
    )?;
    if !admitted {
        return Ok(None);
    }
    let source_dependencies: HashSet<i64> = source_depends_on
        .as_deref()
        .map(serde_json::from_str::<Vec<i64>>)
        .transpose()
        .map_err(|_| QuorumError::Usage("source task has invalid dependencies".into()))?
        .unwrap_or_default()
        .into_iter()
        .collect();
    for dependency in children
        .iter()
        .flat_map(|child| child.source_dependency_ids.iter())
    {
        if !source_dependencies.contains(dependency) {
            return Err(QuorumError::Usage(
                "generated task dependency is not a source dependency".into(),
            ));
        }
        let done: bool = tx.query_row(
            &format!(
                "SELECT EXISTS(SELECT 1 FROM tasks d WHERE d.id=?1 AND {})",
                crate::tasks::DEP_SATISFIED_PREDICATE
            ),
            [dependency],
            |r| r.get(0),
        )?;
        if !done {
            return Err(QuorumError::Usage(
                "generated source dependency is not done".into(),
            ));
        }
    }

    let mut ids = Vec::with_capacity(children.len());
    let mut by_key = HashMap::new();
    for child in children {
        tx.execute(
            "INSERT INTO tasks(title,body,status,priority,labels,created_by,created_at,
                 updated_at,refs,depends_on,target_branch,terminal_leaf)
             VALUES (?1,?2,'open',?3,?4,?5,?6,?6,?7,'[]',?8,1)",
            params![
                child.title,
                child.body,
                priority,
                child.labels,
                creator,
                now,
                child.classification_refs,
                source_target_branch.as_deref(),
            ],
        )?;
        let id = tx.last_insert_rowid();
        tx.execute(
            "INSERT INTO task_graph_members(graph_id,task_id,local_key,plan_revision,active)
             VALUES (?1,?2,?3,?4,1)",
            params![graph_id, id, child.local_key, plan_revision],
        )?;
        ids.push(id);
        by_key.insert(child.local_key.as_str(), id);
    }
    for (child, id) in children.iter().zip(ids.iter()) {
        let mut dependencies = child.source_dependency_ids.clone();
        dependencies.extend(
            child
                .prerequisite_keys
                .iter()
                .map(|key| by_key[key.as_str()]),
        );
        dependencies.sort_unstable();
        dependencies.dedup();
        for dependency in &dependencies {
            let exists: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM tasks WHERE id=?1)",
                [dependency],
                |r| r.get(0),
            )?;
            if !exists || *dependency == source_id || *dependency == *id {
                return Err(QuorumError::Usage(
                    "invalid generated task dependency".into(),
                ));
            }
        }
        tx.execute(
            "UPDATE tasks SET depends_on=?2 WHERE id=?1",
            params![id, serde_json::to_string(&dependencies).unwrap()],
        )?;
    }
    // Activation converts this graph's planning authority into `active`, so it
    // is already counted: the guard counts only the *other* counted graphs and
    // never double-counts this one. The aggregate read and admission check
    // above ran under this same write lock, so zero rows here would mean the
    // children were inserted without authority: fail loudly so every caller
    // rolls the whole transaction back instead of committing orphans.
    let activated = tx
        .query_row(
            &format!(
                "UPDATE task_decompositions SET state='active',active=1,freeze_active=0,
             accepted_plan_revision=plan_revision,accepted_proposal_json=NULL,
             accepted_classifications_json=NULL,updated_at=?2
         WHERE id=?1 AND active=0 AND freeze_active=1
           AND (SELECT COUNT(*) FROM task_decompositions other
                WHERE other.id!=?1 AND {COUNTED_GRAPH_PREDICATE}) < ?3
         RETURNING id"
            ),
            params![graph_id, now, graph_limit(max_active_graphs)?],
            |row| row.get::<_, i64>(0),
        )
        .optional()?;
    if activated.is_none() {
        return Err(QuorumError::Io(
            "graph activation refused after admission under the write lock".into(),
        ));
    }
    tx.execute(
        "UPDATE tasks SET status='decomposed',updated_at=?2
         WHERE id=?1 AND status='planning'",
        params![source_id, now],
    )?;
    Ok(Some(ids))
}

/// Backwards-compatible name for stored-plan materialization. All generated
/// children are terminal leaves; callers that accept a plan should prefer
/// [`materialize_terminal_children`] to make that lifecycle boundary explicit.
pub fn materialize_graph(
    conn: &mut Connection,
    graph_id: i64,
    expected_source_revision: i64,
    children: &[PlannedChild],
    max_active_graphs: usize,
    now: i64,
) -> Result<Option<Vec<i64>>> {
    materialize_terminal_children(
        conn,
        graph_id,
        expected_source_revision,
        children,
        max_active_graphs,
        now,
    )
}

/// Classify a refused activation after the fact. Returns `true` when the
/// graph still holds planning authority (so authority was not lost) but at
/// least `max_active_graphs` other graphs are counted: the activation guard
/// refused it because the limit was lowered below the counted set. This is a
/// diagnostic read used to pick the hold reason code; the guarded activation
/// write remains the authority.
pub fn activation_limit_reached(
    conn: &Connection,
    graph_id: i64,
    max_active_graphs: usize,
) -> Result<bool> {
    Ok(conn.query_row(
        &format!(
            "SELECT EXISTS(SELECT 1 FROM task_decompositions
             WHERE id=?1 AND active=0 AND freeze_active=1
               AND state IN ('planning','validating','preclassifying')
               AND (SELECT COUNT(*) FROM task_decompositions other
                    WHERE other.id!=?1 AND {COUNTED_GRAPH_PREDICATE}) >= ?2)"
        ),
        params![graph_id, graph_limit(max_active_graphs)?],
        |row| row.get(0),
    )?)
}

/// Cancel a source graph and revoke all unfinished generated execution
/// authority in one transaction. External cleanup happens from durable intents.
pub fn cancel_graph(
    conn: &mut Connection,
    source_task_id: i64,
    intents: &[CleanupIntent],
    now: i64,
) -> Result<bool> {
    let tx = begin_immediate(conn)?;
    let graph_id: Option<i64> = tx
        .query_row(
            "SELECT id FROM task_decompositions WHERE source_task_id=?1
             AND state NOT IN ('completed','cancelled')",
            [source_task_id],
            |r| r.get(0),
        )
        .optional()?;
    let Some(graph_id) = graph_id else {
        return Ok(false);
    };
    cancel_graph_in_tx(&tx, graph_id, source_task_id, intents, now)?;
    tx.commit().map_err(map_sql_err)?;
    Ok(true)
}

/// Cancel a materialized graph through its source task using external creator
/// or current-assignee authority. Identity, revision, artifact ownership, and
/// revocation are all checked while holding the same immediate write transaction.
pub fn cancel_source_graph(
    conn: &mut Connection,
    caller: &str,
    source_task_id: i64,
    expected_revision: Option<i64>,
    now: i64,
) -> Result<SourceCancellation> {
    if caller.contains('\0') {
        return Err(QuorumError::BadInput(
            "embedded NUL in source cancellation caller".into(),
        ));
    }
    let tx = begin_immediate(conn)?;
    let source: Option<(i64, String, String, Option<String>, i64)> = tx
        .query_row(
            "SELECT d.id,d.state,t.created_by,t.assignee,t.revision
             FROM task_decompositions d JOIN tasks t ON t.id=d.source_task_id
             WHERE d.source_task_id=?1",
            [source_task_id],
            |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                ))
            },
        )
        .optional()?;
    let Some((graph_id, state, creator, assignee, revision)) = source else {
        tx.commit()?;
        return Ok(SourceCancellation::NotGraphSource);
    };
    let Some(expected_revision) = expected_revision else {
        return Err(QuorumError::Usage(
            "decomposed source cancellation requires --expected-revision".into(),
        ));
    };
    // Cancellation is the universal terminal escape hatch for any non-terminal
    // graph state (planning/backoff/held/active/blocked/…). Only refuse on
    // authority mismatch, stale revision, or an already-terminal graph.
    if (creator != caller && assignee.as_deref() != Some(caller))
        || revision != expected_revision
        || matches!(state.as_str(), "completed" | "cancelled")
    {
        tx.commit()?;
        return Ok(SourceCancellation::Rejected);
    }

    crate::agents::touch(&tx, caller, now)?;
    let intents = graph_cleanup_intents(&tx, graph_id)?;
    cancel_graph_in_tx(&tx, graph_id, source_task_id, &intents, now)?;
    crate::events::emit(
        &tx,
        "task_cancelled",
        &format!("task#{source_task_id}"),
        &format!("cancelled by {caller}"),
        now,
    )?;
    tx.commit().map_err(map_sql_err)?;
    Ok(SourceCancellation::Cancelled)
}

fn graph_cleanup_intents(tx: &Transaction<'_>, graph_id: i64) -> Result<Vec<CleanupIntent>> {
    let mut intents = Vec::new();
    let mut stmt = tx.prepare(
        "SELECT m.task_id,b.worktree,b.branch,p.pr_number,p.head_ref,p.head_sha,p.is_fork,
                b.provenance_sha,
                CASE WHEN json_valid(t.refs)
                     THEN json_extract(t.refs,'$.daemon_publication.branch') END,
                CASE WHEN json_valid(t.refs)
                     THEN json_extract(t.refs,'$.daemon_publication.local_sha') END,
                b.id,b.allocated_by,b.allocated_at
         FROM task_graph_members m
         JOIN tasks t ON t.id=m.task_id AND t.status!='done'
         LEFT JOIN task_branches b ON b.task_id=m.task_id
         LEFT JOIN pr_targets p ON p.task_id=m.task_id
              AND json_valid(t.refs)
              AND CAST(json_extract(t.refs,'$.pr') AS TEXT)=CAST(p.pr_number AS TEXT)
         WHERE m.graph_id=?1 ORDER BY m.task_id",
    )?;
    let rows = stmt.query_map([graph_id], |row| {
        Ok((
            row.get::<_, i64>(0)?,
            row.get::<_, Option<String>>(1)?,
            row.get::<_, Option<String>>(2)?,
            row.get::<_, Option<i64>>(3)?,
            row.get::<_, Option<String>>(4)?,
            row.get::<_, Option<String>>(5)?,
            row.get::<_, Option<i64>>(6)?,
            row.get::<_, Option<String>>(7)?,
            row.get::<_, Option<String>>(8)?,
            row.get::<_, Option<String>>(9)?,
            row.get::<_, Option<i64>>(10)?,
            row.get::<_, Option<String>>(11)?,
            row.get::<_, Option<i64>>(12)?,
        ))
    })?;
    for row in rows {
        let (
            task_id,
            worktree,
            branch,
            pr,
            head_ref,
            head_sha,
            is_fork,
            provenance_sha,
            publication_branch,
            publication_sha,
            allocation_id,
            allocated_by,
            allocated_at,
        ) = row?;
        if let (Some(path), Some(name)) = (&worktree, &branch) {
            intents.push(CleanupIntent {
                task_id,
                artifact_kind: "worktree".into(),
                artifact_ref: serde_json::json!({"branch": name, "path": path}).to_string(),
            });
        }
        let definitive_sha = branch.as_ref().and_then(|name| {
            if publication_branch.as_ref() == Some(name) {
                publication_sha.as_ref()
            } else if is_fork == Some(0) && head_ref.as_ref() == Some(name) {
                head_sha.as_ref()
            } else {
                None
            }
        });
        if let (Some(name), Some(expected_sha)) = (&branch, definitive_sha) {
            intents.push(CleanupIntent {
                task_id,
                artifact_kind: "branch".into(),
                artifact_ref: serde_json::json!({
                    "expected_sha": expected_sha,
                    "name": name,
                })
                .to_string(),
            });
        } else if let (
            Some(name),
            Some(path),
            Some(provenance_sha),
            Some(allocation_id),
            Some(allocated_by),
            Some(allocated_at),
        ) = (
            &branch,
            &worktree,
            &provenance_sha,
            allocation_id,
            allocated_by,
            allocated_at,
        ) {
            intents.push(CleanupIntent {
                task_id,
                artifact_kind: "branch-discovery".into(),
                artifact_ref: serde_json::json!({
                    "allocated_at": allocated_at,
                    "allocated_by": allocated_by,
                    "allocation_id": allocation_id,
                    "name": name,
                    "path": path,
                    "provenance_sha": provenance_sha,
                })
                .to_string(),
            });
        }
        if let (Some(pr_number), Some(head_ref), Some(head_sha)) = (pr, head_ref, head_sha) {
            intents.push(CleanupIntent {
                task_id,
                artifact_kind: "proposed-change".into(),
                artifact_ref: serde_json::json!({
                    "head_ref": head_ref,
                    "head_sha": head_sha,
                    "pr_number": pr_number,
                })
                .to_string(),
            });
        }
    }
    drop(stmt);

    let mut stmt = tx.prepare(
        "SELECT j.task_id,j.agent,j.session_id,j.pid
         FROM journal j JOIN task_graph_members m ON m.task_id=j.task_id
         WHERE m.graph_id=?1 AND j.pid IS NOT NULL ORDER BY j.task_id,j.agent",
    )?;
    let rows = stmt.query_map([graph_id], |row| {
        Ok((
            row.get::<_, i64>(0)?,
            row.get::<_, String>(1)?,
            row.get::<_, String>(2)?,
            row.get::<_, i64>(3)?,
        ))
    })?;
    for row in rows {
        let (task_id, agent, session_id, pid) = row?;
        intents.push(CleanupIntent {
            task_id,
            artifact_kind: "process".into(),
            artifact_ref: serde_json::json!({
                "agent": agent,
                "session_id": session_id,
                "pid": pid,
            })
            .to_string(),
        });
    }
    Ok(intents)
}

fn cancel_graph_in_tx(
    tx: &Transaction<'_>,
    graph_id: i64,
    source_task_id: i64,
    intents: &[CleanupIntent],
    now: i64,
) -> Result<()> {
    let cancelled_members = cancel_unfinished_members(tx, graph_id, now)?;
    for intent in intents {
        validate_cleanup_intent(intent)?;
        let member: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM task_graph_members
             WHERE graph_id=?1 AND task_id=?2)",
            params![graph_id, intent.task_id],
            |r| r.get(0),
        )?;
        if !member {
            return Err(QuorumError::Usage(
                "cleanup intent is outside the graph".into(),
            ));
        }
        tx.execute(
            "INSERT OR IGNORE INTO decomposition_cleanup(
                 graph_id,task_id,artifact_kind,artifact_ref,updated_at)
             VALUES (?1,?2,?3,?4,?5)",
            params![
                graph_id,
                intent.task_id,
                intent.artifact_kind,
                intent.artifact_ref,
                now
            ],
        )?;
    }
    tx.execute(
        "UPDATE task_graph_members SET active=0 WHERE graph_id=?1",
        [graph_id],
    )?;
    tx.execute(
        "UPDATE task_decompositions
             SET state='cancelled',active=0,freeze_active=0,
                 frozen_base_sha=NULL,hold_code=NULL,hold_summary=NULL,
                 planner_assignment_id=NULL,updated_at=?2
         WHERE id=?1",
        params![graph_id, now],
    )?;
    let source_cancelled = tx.execute(
        "UPDATE tasks SET status='cancelled',assignee=NULL,updated_at=?2
         WHERE id=?1 AND status!='done'",
        params![source_task_id, now],
    )?;
    // Task #473: every real cancellation writer must refresh the durable
    // park refs of dependents so status inference and the durable reason
    // stay coherent. `tasks::update` covers the ordinary path; graph and
    // member cancellations reach `cancelled` via this path with no
    // intervening call to that helper, so run convergence here per newly
    // cancelled id. Bounded by CONVERGE_LIMIT per id.
    for id in &cancelled_members {
        crate::tasks::converge_parked_dependents_of_cancelled(tx, *id, now)?;
    }
    if source_cancelled > 0 {
        crate::tasks::converge_parked_dependents_of_cancelled(tx, source_task_id, now)?;
    }
    Ok(())
}

fn validate_cleanup_intent(intent: &CleanupIntent) -> Result<()> {
    fn valid_sha(value: &str) -> bool {
        matches!(value.len(), 40 | 64) && value.bytes().all(|byte| byte.is_ascii_hexdigit())
    }
    if intent.artifact_ref.contains('\0')
        || intent.artifact_ref.len() > MAX_CLEANUP_ARTIFACT_BYTES
        || !matches!(
            intent.artifact_kind.as_str(),
            "process" | "proposed-change" | "worktree" | "branch" | "branch-discovery"
        )
    {
        return Err(QuorumError::Usage("invalid cleanup intent".into()));
    }
    let value: serde_json::Value = serde_json::from_str(&intent.artifact_ref)
        .map_err(|_| QuorumError::Usage("invalid cleanup intent JSON".into()))?;
    let Some(object) = value.as_object() else {
        return Err(QuorumError::Usage(
            "cleanup intent must be a JSON object".into(),
        ));
    };
    let valid = match intent.artifact_kind.as_str() {
        "process" => {
            object.len() == 3
                && object.get("agent").and_then(|v| v.as_str()).is_some()
                && object.get("session_id").and_then(|v| v.as_str()).is_some()
                && object
                    .get("pid")
                    .and_then(|v| v.as_i64())
                    .is_some_and(|v| v > 0)
        }
        "proposed-change" => {
            object.len() == 3
                && object
                    .get("pr_number")
                    .and_then(|v| v.as_i64())
                    .is_some_and(|v| v > 0)
                && object.get("head_ref").and_then(|v| v.as_str()).is_some()
                && object.get("head_sha").and_then(|v| v.as_str()).is_some()
        }
        "worktree" => {
            object.len() == 2
                && object.get("path").and_then(|v| v.as_str()).is_some()
                && object.get("branch").and_then(|v| v.as_str()).is_some()
        }
        "branch" => {
            object.len() == 2
                && object.get("name").and_then(|v| v.as_str()).is_some()
                && object
                    .get("expected_sha")
                    .and_then(|v| v.as_str())
                    .is_some_and(valid_sha)
        }
        "branch-discovery" => {
            object.len() == 6
                && object
                    .get("allocation_id")
                    .and_then(|v| v.as_i64())
                    .is_some_and(|v| v > 0)
                && object.get("name").and_then(|v| v.as_str()).is_some()
                && object.get("path").and_then(|v| v.as_str()).is_some()
                && object
                    .get("allocated_by")
                    .and_then(|v| v.as_str())
                    .is_some()
                && object
                    .get("allocated_at")
                    .and_then(|v| v.as_i64())
                    .is_some()
                && object
                    .get("provenance_sha")
                    .and_then(|v| v.as_str())
                    .is_some_and(valid_sha)
        }
        _ => false,
    };
    if !valid
        || object
            .values()
            .filter_map(|value| value.as_str())
            .any(|value| value.is_empty() || value.contains('\0'))
    {
        return Err(QuorumError::Usage(
            "cleanup intent has invalid fields".into(),
        ));
    }
    Ok(())
}

fn cancel_unfinished_members(tx: &Transaction<'_>, graph_id: i64, now: i64) -> Result<Vec<i64>> {
    tx.execute(
        "UPDATE claims SET active=0 WHERE active=1 AND target IN (
             SELECT 'task#' || task_id FROM task_graph_members WHERE graph_id=?1)",
        [graph_id],
    )?;
    tx.execute(
        "UPDATE run_capabilities SET revoked_at=?2 WHERE revoked_at IS NULL AND task_id IN (
             SELECT task_id FROM task_graph_members WHERE graph_id=?1)",
        params![graph_id, now],
    )?;
    let cancelled_ids: Vec<i64> = {
        let mut stmt = tx.prepare(
            "UPDATE tasks SET status='cancelled',assignee=NULL,updated_at=?2,
                 refs=CASE WHEN json_valid(refs)
                                AND json_type(refs, '$.merge_checks') IS NOT NULL
                           THEN json_remove(refs, '$.merge_checks') ELSE refs END
             WHERE status!='done' AND id IN (
                 SELECT task_id FROM task_graph_members WHERE graph_id=?1)
             RETURNING id",
        )?;
        let rows = stmt
            .query_map(params![graph_id, now], |r| r.get::<_, i64>(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        rows
    };
    Ok(cancelled_ids)
}

/// Record a reviewer-confirmed decomposition defect and revoke only the
/// affected review authority. Only the graph that owns the affected child is
/// blocked (it is resolved through that child's membership row); other
/// counted graphs keep their own dispatch and completion authority. The
/// blocked graph stays counted against `max_active_graphs`.
pub fn block_graph(conn: &mut Connection, blocker: &GraphBlocker<'_>) -> Result<bool> {
    if [
        blocker.reviewer,
        blocker.run_id,
        blocker.category,
        blocker.violated_boundary,
    ]
    .iter()
    .any(|text| text.contains('\0'))
        || blocker.evidence.iter().any(|item| item.contains('\0'))
    {
        return Err(QuorumError::BadInput(
            "embedded NUL in graph-blocker input".into(),
        ));
    }
    if blocker.category != GRAPH_BLOCKER_CATEGORY_BOUNDARY_VIOLATION
        || blocker.violated_boundary.trim().is_empty()
        || blocker.violated_boundary.len() > 1024
        || blocker.evidence.is_empty()
        || blocker.evidence.len() > 8
        || blocker
            .evidence
            .iter()
            .any(|item| item.trim().is_empty() || item.len() > 1024)
    {
        return Err(QuorumError::Usage(
            "invalid bounded graph-blocker evidence".into(),
        ));
    }
    let summary = serde_json::json!({
        "affected_task": blocker.task_id,
        "violated_boundary": blocker.violated_boundary,
        "evidence": blocker.evidence,
    })
    .to_string();
    if summary.len() > 8192 {
        return Err(QuorumError::Usage(
            "graph-blocker evidence exceeds bounded storage".into(),
        ));
    }

    let tx = begin_immediate(conn)?;
    let graph: Option<(i64, i64, i64, i64)> = tx
        .query_row(
            "SELECT d.id,d.planned_source_revision,review_run.id,d.operator_retry_count
             FROM task_graph_members m
             JOIN task_decompositions d ON d.id=m.graph_id
             JOIN tasks child ON child.id=m.task_id
             JOIN tasks source ON source.id=d.source_task_id
             JOIN run_capabilities capability
               ON capability.run_id=?3 AND capability.task_id=m.task_id
              AND capability.agent=?2 AND capability.role='reviewer'
              AND capability.revoked_at IS NULL
             JOIN agent_runs review_run
               ON review_run.task_id=m.task_id AND review_run.agent_name=?2
              AND review_run.role='reviewer' AND review_run.ended_at IS NULL
             WHERE m.task_id=?1 AND m.active=1 AND d.state='active' AND d.active=1
               AND source.status='decomposed' AND child.status='in-review'
               AND child.reviewer=?2
               AND capability.rowid=(
                   SELECT current_capability.rowid FROM run_capabilities current_capability
                   WHERE current_capability.task_id=m.task_id
                     AND current_capability.role='reviewer'
                   ORDER BY current_capability.created_at DESC,current_capability.rowid DESC
                   LIMIT 1
               )
               AND review_run.id=(
                   SELECT MAX(current_run.id) FROM agent_runs current_run
                   WHERE current_run.task_id=m.task_id AND current_run.role='reviewer'
               )",
            params![blocker.task_id, blocker.reviewer, blocker.run_id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        )
        .optional()?;
    let Some((graph_id, source_revision, agent_run_id, retry_generation)) = graph else {
        tx.commit().map_err(map_sql_err)?;
        return Ok(false);
    };
    let ordinal: i64 = tx.query_row(
        "SELECT COALESCE(MAX(ordinal),0)+1 FROM decomposition_attempts
         WHERE graph_id=?1 AND source_revision=?2 AND kind='blocker'",
        params![graph_id, source_revision],
        |row| row.get(0),
    )?;
    tx.execute(
        "INSERT INTO decomposition_attempts(graph_id,source_revision,kind,ordinal,
             retry_generation,reason_code,summary,created_at)
         VALUES (?1,?2,'blocker',?3,?4,?5,?6,?7)",
        params![
            graph_id,
            source_revision,
            ordinal,
            retry_generation,
            blocker.category,
            summary,
            blocker.now
        ],
    )?;
    tx.execute(
        "UPDATE tasks SET status='failed',assignee=NULL,reviewer=NULL,updated_at=?2
         WHERE id=?1 AND status='in-review' AND reviewer=?3",
        params![blocker.task_id, blocker.now, blocker.reviewer],
    )?;
    tx.execute(
        "UPDATE claims SET active=0 WHERE target=?1 AND active=1",
        [format!("task#{}", blocker.task_id)],
    )?;
    let revoked = tx.execute(
        "UPDATE run_capabilities SET revoked_at=?2
         WHERE run_id=?1 AND task_id=?3 AND agent=?4 AND role='reviewer'
           AND revoked_at IS NULL",
        params![
            blocker.run_id,
            blocker.now,
            blocker.task_id,
            blocker.reviewer
        ],
    )?;
    if revoked != 1 {
        return Err(QuorumError::Io(
            "reviewer capability changed during graph-blocker transaction".into(),
        ));
    }
    let closed_run = tx.execute(
        "UPDATE agent_runs SET ended_at=?2,end_reason='graph-blocker'
         WHERE id=?1 AND ended_at IS NULL",
        params![agent_run_id, blocker.now],
    )?;
    if closed_run != 1 {
        return Err(QuorumError::Io(
            "reviewer run changed during graph-blocker transaction".into(),
        ));
    }
    tx.execute(
        "UPDATE task_decompositions SET state='blocked',hold_code=?2,
             hold_summary=?3,updated_at=?4 WHERE id=?1 AND state='active' AND active=1",
        params![graph_id, blocker.category, summary, blocker.now],
    )?;
    crate::events::emit(
        &tx,
        "task_graph_blocked",
        &format!("task#{}", blocker.task_id),
        &format!("graph blocked by {}", blocker.reviewer),
        blocker.now,
    )?;
    tx.commit().map_err(map_sql_err)?;
    Ok(true)
}

/// SQL predicate for the final assigned recovery worker. `submitted` and
/// `awaiting_merge` are graceful cleanup outcomes, so each needs the durable
/// lifecycle handoff that made the cleanup truthful. The automatic path still
/// requires live events; the explicit operator path intentionally relies on
/// the same evidence after its event TTL has elapsed.
fn final_recovery_worker_evidence_predicate(
    require_live_events: bool,
    require_handoff_and_merge: bool,
) -> String {
    let handoff_live = if require_live_events {
        " AND handoff.expires_at>?3"
    } else {
        ""
    };
    let merging_live = if require_live_events {
        " AND merging.expires_at>?3"
    } else {
        ""
    };
    let handoff_and_merge = if require_handoff_and_merge {
        format!(
            " AND EXISTS (
                    SELECT 1 FROM events handoff
                    JOIN events merging ON merging.subject=handoff.subject
                                      AND merging.kind='task_merging'
                                      AND merging.seq>handoff.seq
                    WHERE handoff.subject='task#' || recovery.id
                      AND handoff.kind='task_in_review'
                      AND handoff.body='by ' || worker.agent_name
                      AND handoff.ts BETWEEN worker.spawned_at AND worker.ended_at{handoff_live}
                      {merging_live}
                )"
        )
    } else {
        String::new()
    };

    format!(
        "AND (
              (worker.end_reason='completed'
               AND worker.ended_at<=recovery_target.resolved_at)
              OR worker.end_reason='merged'
              OR (
                  worker.end_reason='submitted'
                  AND EXISTS (
                      SELECT 1 FROM events handoff
                      WHERE handoff.subject='task#' || recovery.id
                        AND handoff.kind='task_in_review'
                        AND handoff.body='by ' || worker.agent_name
                        AND handoff.ts BETWEEN worker.spawned_at AND worker.ended_at
                        AND handoff.ts<=recovery_target.resolved_at{handoff_live}
                  )
              )
              OR (
                  worker.end_reason='awaiting_merge'
                  AND EXISTS (
                      SELECT 1 FROM events handoff
                      JOIN events merging ON merging.subject=handoff.subject
                                        AND merging.kind='task_merging'
                                        AND merging.seq>handoff.seq
                      WHERE handoff.subject='task#' || recovery.id
                        AND handoff.kind='task_in_review'
                        AND handoff.body='by ' || worker.agent_name
                        AND handoff.ts BETWEEN worker.spawned_at AND worker.ended_at
                        AND handoff.ts<=recovery_target.resolved_at
                        AND merging.ts BETWEEN worker.spawned_at AND worker.ended_at{handoff_live}
                        {merging_live}
                  )
              )
            ){handoff_and_merge}"
    )
}

/// Adopt the exact managed delivery of a continuation task for one failed
/// generated child.
///
/// This is intentionally an evidence-heavy, incident-recovery primitive.  It
/// does not infer relationships from titles, notes, labels, or a shared PR
/// alone.  The original graph membership, explicit source-task provenance,
/// daemon publication handoff, managed review, merge transition, and exact PR
/// head all have to agree inside one `BEGIN IMMEDIATE` transaction. A blocked
/// graph still accepts a managed recovery delivery; blocking stops new
/// execution authority without discarding recovery evidence. A stale,
/// incomplete, or replayed request is a clean negative.
pub fn adopt_recovery_delivery(
    conn: &mut Connection,
    original_child_id: i64,
    recovery_task_id: i64,
    now: i64,
) -> Result<bool> {
    let tx = begin_immediate(conn)?;
    let automatic_final_worker_evidence = final_recovery_worker_evidence_predicate(true, true);
    let delivery: Option<RecoveryDelivery> = tx
        .query_row(
            &format!(
                "SELECT graph.id,graph.source_task_id,graph.planned_source_revision,
                    recovery_target.pr_number,recovery_target.head_sha,
                    json_extract(recovery.refs,'$.merge_commit_sha')
             FROM task_graph_members member
             JOIN task_decompositions graph ON graph.id=member.graph_id
             JOIN tasks source ON source.id=graph.source_task_id
             JOIN tasks original ON original.id=member.task_id
             JOIN tasks recovery ON recovery.id=?2
             JOIN pr_targets original_target ON original_target.task_id=original.id
             JOIN pr_targets recovery_target ON recovery_target.task_id=recovery.id
             JOIN r2_sampling_decisions sampling
               ON sampling.pr_number=recovery_target.pr_number
              AND sampling.head_sha=recovery_target.head_sha
              AND sampling.task_id=recovery.id
             WHERE original.id=?1 AND original.id!=recovery.id
               AND original.status='failed'
               AND member.active=1 AND member.plan_revision=graph.accepted_plan_revision
               AND graph.state IN ('active','blocked') AND graph.active=1
               AND source.status='decomposed'
               AND NOT EXISTS (
                    SELECT 1 FROM task_graph_members sibling
                    JOIN tasks sibling_task ON sibling_task.id=sibling.task_id
                    WHERE sibling.graph_id=graph.id AND sibling.active=1
                      AND sibling.task_id!=original.id
                      AND sibling_task.status!='done'
               )
               AND json_valid(original.refs)
               AND (
                    (json_type(original.refs,'$.pr')='integer'
                     AND json_extract(original.refs,'$.pr')=original_target.pr_number)
                    OR
                    (json_type(original.refs,'$.pr')='text'
                     AND json_extract(original.refs,'$.pr')=CAST(original_target.pr_number AS TEXT))
               )
               AND (
                    json_type(original.refs,'$.merge_commit_sha') IS NULL
                    OR (
                        json_type(original.refs,'$.merge_commit_sha')='text'
                        AND instr(json_extract(original.refs,'$.merge_commit_sha'),char(0))=0
                        AND length(json_extract(original.refs,'$.merge_commit_sha')) IN (40,64)
                        AND json_extract(original.refs,'$.merge_commit_sha')
                            NOT GLOB '*[^0-9A-Fa-f]*'
                        AND json_extract(original.refs,'$.merge_commit_sha')=
                            json_extract(recovery.refs,'$.merge_commit_sha')
                    )
               )
               AND original_target.pr_number=recovery_target.pr_number
               AND original_target.head_ref!=''
               AND length(original_target.head_sha) IN (40,64)
               AND original_target.head_sha NOT GLOB '*[^0-9A-Fa-f]*'
               AND recovery.status='done' AND recovery.review_only=0
               AND recovery.continue_pr=recovery_target.pr_number
               AND json_valid(recovery.refs)
               AND (
                    (json_type(recovery.refs,'$.pr')='integer'
                     AND json_extract(recovery.refs,'$.pr')=recovery_target.pr_number)
                    OR
                    (json_type(recovery.refs,'$.pr')='text'
                     AND json_extract(recovery.refs,'$.pr')=CAST(recovery_target.pr_number AS TEXT))
               )
               AND json_type(recovery.refs,'$.source_task')='integer'
               AND json_extract(recovery.refs,'$.source_task')=original.id
               AND json_type(recovery.refs,'$.daemon_publication') IS NULL
               AND json_type(recovery.refs,'$.merge_commit_sha')='text'
               AND instr(json_extract(recovery.refs,'$.merge_commit_sha'),char(0))=0
               AND length(json_extract(recovery.refs,'$.merge_commit_sha')) IN (40,64)
               AND json_extract(recovery.refs,'$.merge_commit_sha')
                   NOT GLOB '*[^0-9A-Fa-f]*'
               AND (
                    (json_type(original.refs,'$.repo') IS NULL
                     AND json_type(recovery.refs,'$.repo') IS NULL)
                    OR
                    (json_type(original.refs,'$.repo')='text'
                     AND json_type(recovery.refs,'$.repo')='text'
                     AND json_extract(original.refs,'$.repo')=
                         json_extract(recovery.refs,'$.repo'))
               )
               AND recovery_target.head_ref!=''
               AND length(recovery_target.head_sha) IN (40,64)
               AND recovery_target.head_sha NOT GLOB '*[^0-9A-Fa-f]*'
               AND EXISTS (
                    SELECT 1 FROM agent_runs worker
                    JOIN role_assignments assignment
                      ON assignment.id=worker.role_assignment_id
                    WHERE worker.task_id=recovery.id AND worker.role='worker'
                      AND worker.sub_role IS NULL AND worker.ended_at IS NOT NULL
                      AND worker.id=(
                           SELECT MAX(latest_worker.id) FROM agent_runs latest_worker
                           WHERE latest_worker.task_id=recovery.id
                             AND latest_worker.role='worker'
                             AND latest_worker.sub_role IS NULL
                      )
                      AND assignment.task_id=recovery.id
                      AND assignment.role='worker'
                      AND assignment.pr_number IS NULL
                      {automatic_final_worker_evidence}
               )
               AND EXISTS (
                    SELECT 1 FROM agent_runs reviewer
                    JOIN role_assignments assignment
                      ON assignment.id=reviewer.role_assignment_id
                    WHERE reviewer.task_id=recovery.id AND reviewer.role='reviewer'
                      AND reviewer.ended_at IS NOT NULL
                      AND reviewer.end_reason='verdict:approved'
                      AND reviewer.review_pr=recovery_target.pr_number
                      AND reviewer.review_head_sha=recovery_target.head_sha
                      AND assignment.task_id=recovery.id
                      AND assignment.pr_number=recovery_target.pr_number
                      AND assignment.role='reviewer'
                      AND ((sampling.required=0 AND reviewer.sub_role IS NULL
                            AND assignment.review_stage='r1')
                           OR (sampling.required=1 AND reviewer.sub_role='r2'
                            AND assignment.review_stage='r2'))
               )
               AND EXISTS (
                    SELECT 1 FROM events merging
                    JOIN events done ON done.subject=merging.subject
                                    AND done.kind='task_done'
                                    AND done.expires_at>?3
                                    AND done.seq>merging.seq
                    WHERE merging.subject='task#' || recovery.id
                      AND merging.kind='task_merging'
                      AND merging.expires_at>?3
            )",
            ),
            params![original_child_id, recovery_task_id, now],
            |row| {
                Ok(RecoveryDelivery {
                    graph_id: row.get(0)?,
                    decomposition_source_id: row.get(1)?,
                    source_revision: row.get(2)?,
                    pr_number: row.get(3)?,
                    merged_head_sha: row.get(4)?,
                    merge_commit_sha: row.get(5)?,
                    legacy_prepublication: false,
                    modern_generated_child_failure: false,
                    repair_only: false,
                    original_publication_branch: None,
                    original_publication_sha: None,
                })
            },
        )
        .optional()?;
    let Some(delivery) = delivery else {
        tx.commit().map_err(map_sql_err)?;
        return Ok(false);
    };

    finalize_recovery_delivery(
        &tx,
        original_child_id,
        recovery_task_id,
        &delivery,
        None,
        now,
    )?;
    tx.commit().map_err(map_sql_err)?;
    Ok(true)
}

/// Explicitly authorize the exact durable delivery of a completed managed
/// continuation for a failed member of an active decomposition, a
/// boundary-violation-blocked decomposition when that block names this child,
/// or a modern generated-child-failed block that names this child. The latter
/// restores graph authority when siblings still need to finish.
///
/// This is the operator recovery path for a known pair, not a discovery
/// mechanism and not general task equivalence. It substitutes durable daemon
/// evidence for the automatic path's short-lived events: the final managed
/// worker run must be completed before the persisted final PR target, merged,
/// or have the durable lifecycle handoff for its graceful cleanup outcome; an approved managed
/// reviewer must be bound to that exact target head, and daemon-owned merged
/// completion provenance must close the chain. Conflicting `source_task`
/// metadata is rejected; absent metadata grants no authority beyond this
/// explicit call. Every predicate and the final lifecycle transition are
/// serialized by one `BEGIN IMMEDIATE` transaction.
pub fn adopt_explicit_recovery_delivery(
    conn: &mut Connection,
    input: &ExplicitRecoveryAdoption<'_>,
) -> Result<bool> {
    let authorized_by = input.authorized_by.trim();
    if input.original_child_id <= 0 || input.recovery_task_id <= 0 {
        return Err(QuorumError::Usage(
            "recovery task IDs must be positive".into(),
        ));
    }
    if authorized_by.is_empty() || authorized_by.len() > 128 {
        return Err(QuorumError::Usage(
            "recovery operator identity must be 1-128 bytes".into(),
        ));
    }
    if authorized_by.contains('\0') {
        return Err(QuorumError::BadInput(
            "recovery operator identity contains NUL".into(),
        ));
    }

    let tx = begin_immediate(conn)?;
    let explicit_final_worker_evidence = final_recovery_worker_evidence_predicate(false, false);
    let delivery: Option<RecoveryDelivery> = tx
        .query_row(
            &format!(
                "SELECT graph.id,graph.source_task_id,graph.planned_source_revision,
                    recovery_target.pr_number,recovery_target.head_sha,
                    json_extract(recovery.refs,'$.merge_commit_sha'),
                    original.status='open',
                    json_extract(original.refs,'$.daemon_publication.branch'),
                    json_extract(original.refs,'$.daemon_publication.local_sha'),
                    CASE WHEN graph.state='blocked'
                              AND graph.hold_code='generated-child-failed'
                              AND json_valid(graph.hold_summary)
                         THEN json_type(graph.hold_summary,'$.affected_task')='integer'
                              AND json_extract(graph.hold_summary,'$.affected_task')=original.id
                         ELSE 0 END,
                    original.status='done'
             FROM task_graph_members member
             JOIN task_decompositions graph ON graph.id=member.graph_id
             JOIN tasks source ON source.id=graph.source_task_id
             JOIN tasks original ON original.id=member.task_id
             JOIN tasks recovery ON recovery.id=?2
             LEFT JOIN pr_targets original_target ON original_target.task_id=original.id
             JOIN pr_targets recovery_target ON recovery_target.task_id=recovery.id
             JOIN r2_sampling_decisions sampling
               ON sampling.pr_number=recovery_target.pr_number
              AND sampling.head_sha=recovery_target.head_sha
              AND sampling.task_id=recovery.id
             WHERE original.id=?1 AND original.id!=recovery.id
               AND member.active=1 AND member.plan_revision=graph.accepted_plan_revision
               AND graph.active=1
               AND (
                    (
                        original.status='failed'
                        AND (
                            graph.state='active'
                            OR (
                                graph.state='blocked'
                                AND graph.hold_code=?4
                                AND json_valid(graph.hold_summary)
                                AND json_type(graph.hold_summary,'$.affected_task')='integer'
                                AND json_extract(graph.hold_summary,'$.affected_task')=original.id
                            )
                            OR (
                                CASE WHEN graph.state='blocked'
                                          AND graph.hold_code='generated-child-failed'
                                          AND json_valid(graph.hold_summary)
                                     THEN json_type(graph.hold_summary,'$.affected_task')='integer'
                                          AND json_extract(graph.hold_summary,'$.affected_task')=original.id
                                     ELSE 0 END
                            )
                        )
                        AND json_valid(original.refs)
                        AND (
                            (json_type(original.refs,'$.pr')='integer'
                             AND json_extract(original.refs,'$.pr')=original_target.pr_number)
                            OR
                            (json_type(original.refs,'$.pr')='text'
                             AND json_extract(original.refs,'$.pr')=CAST(original_target.pr_number AS TEXT))
                        )
                        AND (
                            json_type(original.refs,'$.merge_commit_sha') IS NULL
                            OR (
                                json_type(original.refs,'$.merge_commit_sha')='text'
                                AND instr(
                                    json_extract(original.refs,'$.merge_commit_sha'),char(0)
                                )=0
                                AND length(json_extract(original.refs,'$.merge_commit_sha'))
                                    IN (40,64)
                                AND json_extract(original.refs,'$.merge_commit_sha')
                                    NOT GLOB '*[^0-9A-Fa-f]*'
                                AND json_extract(original.refs,'$.merge_commit_sha')=
                                    json_extract(recovery.refs,'$.merge_commit_sha')
                            )
                        )
                        AND original_target.pr_number=recovery_target.pr_number
                        AND original_target.head_ref!=''
                        AND original_target.head_ref=recovery_target.head_ref
                        AND length(original_target.head_sha) IN (40,64)
                        AND original_target.head_sha NOT GLOB '*[^0-9A-Fa-f]*'
                    )
                    OR (
                        original.status='open'
                        AND original.assignee IS NULL AND original.reviewer IS NULL
                        AND original.completion_provenance IS NULL
                        AND graph.state='blocked'
                        AND graph.hold_code='generated-child-failed'
                        AND NOT json_valid(graph.hold_summary)
                        AND substr(graph.hold_summary,1,length(
                            'generated child task #' || original.id ||
                            ' failed: daemon-owned publication failed: daemon push to new branch refs/heads/' ||
                            json_extract(original.refs,'$.daemon_publication.branch') ||
                            ' rejected:'
                        ))=(
                            'generated child task #' || original.id ||
                            ' failed: daemon-owned publication failed: daemon push to new branch refs/heads/' ||
                            json_extract(original.refs,'$.daemon_publication.branch') ||
                            ' rejected:'
                        )
                        AND json_valid(original.refs)
                        AND json_type(original.refs,'$.pr') IS NULL
                        AND json_type(original.refs,'$.daemon_publication')='object'
                        AND json_type(original.refs,'$.daemon_publication.stage')='text'
                        AND json_extract(original.refs,'$.daemon_publication.stage')='intent'
                        AND json_type(original.refs,'$.daemon_publication.branch')='text'
                        AND instr(
                            json_extract(original.refs,'$.daemon_publication.branch'), char(0)
                        )=0
                        AND length(json_extract(original.refs,'$.daemon_publication.branch'))
                            BETWEEN length('daemon/-t' || original.id) + 1 AND 512
                        AND substr(
                            json_extract(original.refs,'$.daemon_publication.branch'),
                            1, length('daemon/')
                        )='daemon/'
                        AND substr(
                            json_extract(original.refs,'$.daemon_publication.branch'),
                            -length('-t' || original.id)
                        )='-t' || original.id
                        AND substr(
                            json_extract(original.refs,'$.daemon_publication.branch'),
                            length('daemon/') + 1,
                            length(json_extract(original.refs,'$.daemon_publication.branch'))
                              - length('daemon/') - length('-t' || original.id)
                        ) NOT GLOB '*[^a-z0-9-]*'
                        AND json_type(original.refs,'$.daemon_publication.local_sha')='text'
                        AND instr(
                            json_extract(original.refs,'$.daemon_publication.local_sha'), char(0)
                        )=0
                        AND length(json_extract(original.refs,'$.daemon_publication.local_sha'))
                            IN (40,64)
                        AND json_extract(original.refs,'$.daemon_publication.local_sha')
                            NOT GLOB '*[^0-9A-Fa-f]*'
                        AND (json_type(original.refs,'$.daemon_publication.pr') IS NULL
                             OR json_type(original.refs,'$.daemon_publication.pr')='null')
                        AND (json_type(original.refs,'$.daemon_publication.expected_remote_sha') IS NULL
                             OR json_type(original.refs,'$.daemon_publication.expected_remote_sha')='null')
                        AND (json_type(original.refs,'$.daemon_publication.target_branch') IS NULL
                             OR json_type(original.refs,'$.daemon_publication.target_branch')='null')
                        AND NOT EXISTS (
                            SELECT 1 FROM pr_targets stale_original_target
                            WHERE stale_original_target.task_id=original.id
                        )
                        AND source.target_branch IS NOT NULL
                        AND source.target_branch!=''
                        AND recovery.target_branch=source.target_branch
                        AND recovery.created_at>original.updated_at
                    )
                    OR (
                        original.status='done'
                        AND original.assignee IS NULL AND original.reviewer IS NULL
                        AND original.completion_provenance=?3
                        AND json_valid(original.refs)
                        AND json_type(original.refs,'$.merge_commit_sha') IS NULL
                        AND json_type(original.refs,'$.recovery_delivery')='object'
                        AND json_type(original.refs,'$.recovery_delivery.source_task')='integer'
                        AND json_extract(original.refs,'$.recovery_delivery.source_task')=original.id
                        AND json_type(original.refs,'$.recovery_delivery.recovery_task')='integer'
                        AND json_extract(original.refs,'$.recovery_delivery.recovery_task')=recovery.id
                        AND json_type(original.refs,'$.recovery_delivery.pr')='integer'
                        AND json_extract(original.refs,'$.recovery_delivery.pr')=
                            recovery_target.pr_number
                        AND json_type(
                            original.refs,'$.recovery_delivery.merged_head_sha'
                        )='text'
                        AND instr(json_extract(
                            original.refs,'$.recovery_delivery.merged_head_sha'
                        ),char(0))=0
                        AND length(json_extract(
                            original.refs,'$.recovery_delivery.merged_head_sha'
                        )) IN (40,64)
                        AND json_extract(original.refs,'$.recovery_delivery.merged_head_sha')
                            NOT GLOB '*[^0-9A-Fa-f]*'
                        AND json_extract(original.refs,'$.recovery_delivery.merged_head_sha')=
                            recovery_target.head_sha
                        AND (
                            json_type(
                                original.refs,'$.recovery_delivery.merge_commit_sha'
                            ) IS NULL
                            OR (
                                json_type(
                                    original.refs,'$.recovery_delivery.merge_commit_sha'
                                )='text'
                                AND instr(json_extract(
                                    original.refs,'$.recovery_delivery.merge_commit_sha'
                                ),char(0))=0
                                AND length(json_extract(
                                    original.refs,'$.recovery_delivery.merge_commit_sha'
                                )) IN (40,64)
                                AND json_extract(
                                    original.refs,'$.recovery_delivery.merge_commit_sha'
                                ) NOT GLOB '*[^0-9A-Fa-f]*'
                                AND json_extract(
                                    original.refs,'$.recovery_delivery.merge_commit_sha'
                                )=json_extract(recovery.refs,'$.merge_commit_sha')
                            )
                        )
                    )
               )
               AND source.status='decomposed'
               AND (
                    original.status='done'
                    OR (original.status='failed' AND graph.state='active')
                    OR (
                        NOT EXISTS (
                            SELECT 1 FROM task_graph_members sibling
                            JOIN tasks sibling_task ON sibling_task.id=sibling.task_id
                            WHERE sibling.graph_id=graph.id AND sibling.active=1
                              AND sibling.task_id!=original.id
                              AND sibling_task.status!='done'
                        )
                        OR (
                            CASE WHEN graph.state='blocked'
                                      AND graph.hold_code='generated-child-failed'
                                      AND json_valid(graph.hold_summary)
                                 THEN json_type(graph.hold_summary,'$.affected_task')='integer'
                                      AND json_extract(graph.hold_summary,'$.affected_task')=original.id
                                 ELSE 0 END
                        )
                    )
               )
               AND recovery.status='done' AND recovery.review_only=0
               AND recovery.completion_provenance=?3
               AND recovery.continue_pr=recovery_target.pr_number
               AND json_valid(recovery.refs)
               AND (
                    (json_type(recovery.refs,'$.pr')='integer'
                     AND json_extract(recovery.refs,'$.pr')=recovery_target.pr_number)
                    OR
                    (json_type(recovery.refs,'$.pr')='text'
                     AND json_extract(recovery.refs,'$.pr')=CAST(recovery_target.pr_number AS TEXT))
               )
               AND (
                    json_type(recovery.refs,'$.source_task') IS NULL
                    OR (
                        json_type(recovery.refs,'$.source_task')='integer'
                        AND json_extract(recovery.refs,'$.source_task')=original.id
                    )
               )
               AND json_type(recovery.refs,'$.daemon_publication') IS NULL
               AND json_type(recovery.refs,'$.merge_commit_sha')='text'
               AND instr(json_extract(recovery.refs,'$.merge_commit_sha'),char(0))=0
               AND length(json_extract(recovery.refs,'$.merge_commit_sha')) IN (40,64)
               AND json_extract(recovery.refs,'$.merge_commit_sha')
                   NOT GLOB '*[^0-9A-Fa-f]*'
               AND (
                    (json_type(original.refs,'$.repo') IS NULL
                     AND json_type(recovery.refs,'$.repo') IS NULL)
                    OR
                    (json_type(original.refs,'$.repo')='text'
                     AND json_type(recovery.refs,'$.repo')='text'
                     AND json_extract(original.refs,'$.repo')=
                         json_extract(recovery.refs,'$.repo'))
               )
               AND recovery_target.head_ref!=''
               AND length(recovery_target.head_sha) IN (40,64)
               AND recovery_target.head_sha NOT GLOB '*[^0-9A-Fa-f]*'
               AND EXISTS (
                    SELECT 1 FROM agent_runs worker
                    JOIN role_assignments assignment
                      ON assignment.id=worker.role_assignment_id
                    WHERE worker.task_id=recovery.id AND worker.role='worker'
                      AND worker.sub_role IS NULL AND worker.ended_at IS NOT NULL
                      AND worker.id=(
                           SELECT MAX(latest_worker.id) FROM agent_runs latest_worker
                           WHERE latest_worker.task_id=recovery.id
                             AND latest_worker.role='worker'
                             AND latest_worker.sub_role IS NULL
                      )
                      AND assignment.task_id=recovery.id
                      AND assignment.role='worker'
                      AND assignment.pr_number IS NULL
                      {explicit_final_worker_evidence}
               )
               AND EXISTS (
                    SELECT 1 FROM agent_runs reviewer
                    JOIN role_assignments assignment
                      ON assignment.id=reviewer.role_assignment_id
                    WHERE reviewer.task_id=recovery.id AND reviewer.role='reviewer'
                      AND reviewer.ended_at IS NOT NULL
                      AND reviewer.end_reason='verdict:approved'
                      AND reviewer.spawned_at>=recovery_target.resolved_at
                      AND reviewer.ended_at<=recovery.updated_at
                      AND reviewer.id=(
                           SELECT MAX(latest_reviewer.id) FROM agent_runs latest_reviewer
                           WHERE latest_reviewer.task_id=recovery.id
                             AND latest_reviewer.role='reviewer'
                      )
                      AND reviewer.review_pr=recovery_target.pr_number
                      AND reviewer.review_head_sha=recovery_target.head_sha
                      AND assignment.task_id=recovery.id
                      AND assignment.pr_number=recovery_target.pr_number
                      AND assignment.role='reviewer'
                      AND ((sampling.required=0 AND reviewer.sub_role IS NULL
                            AND assignment.review_stage='r1')
                           OR (sampling.required=1 AND reviewer.sub_role='r2'
                            AND assignment.review_stage='r2'))
               )",
            ),
            params![
                input.original_child_id,
                input.recovery_task_id,
                crate::tasks::COMPLETION_PROVENANCE_MERGED,
                GRAPH_BLOCKER_CATEGORY_BOUNDARY_VIOLATION
            ],
            |row| {
                Ok(RecoveryDelivery {
                    graph_id: row.get(0)?,
                    decomposition_source_id: row.get(1)?,
                    source_revision: row.get(2)?,
                    pr_number: row.get(3)?,
                    merged_head_sha: row.get(4)?,
                    merge_commit_sha: row.get(5)?,
                    legacy_prepublication: row.get(6)?,
                    original_publication_branch: row.get(7)?,
                    original_publication_sha: row.get(8)?,
                    modern_generated_child_failure: row.get(9)?,
                    repair_only: row.get(10)?,
                })
            },
        )
        .optional()?;
    let Some(delivery) = delivery else {
        tx.commit().map_err(map_sql_err)?;
        return Ok(false);
    };

    if delivery.repair_only {
        repair_recovery_merge_provenance(
            &tx,
            input.original_child_id,
            input.recovery_task_id,
            &delivery,
        )?;
        tx.commit().map_err(map_sql_err)?;
        return Ok(true);
    }

    let ordinal: i64 = tx.query_row(
        "SELECT COALESCE(MAX(ordinal),0)+1 FROM decomposition_attempts
         WHERE graph_id=?1 AND source_revision=?2 AND kind='recovery'",
        params![delivery.graph_id, delivery.source_revision],
        |row| row.get(0),
    )?;
    let summary = serde_json::json!({
        "authority": "explicit-operator",
        "authorized_by": authorized_by,
        "decomposition_source": delivery.decomposition_source_id,
        "original_child": input.original_child_id,
        "recovery_task": input.recovery_task_id,
        "pr": delivery.pr_number,
        "merged_head_sha": delivery.merged_head_sha,
        "merge_commit_sha": delivery.merge_commit_sha,
        "legacy_prepublication": delivery.legacy_prepublication,
        "modern_generated_child_failure": delivery.modern_generated_child_failure,
        "original_publication_branch": delivery.original_publication_branch,
        "original_publication_sha": delivery.original_publication_sha,
    })
    .to_string();
    tx.execute(
        "INSERT INTO decomposition_attempts(graph_id,source_revision,kind,ordinal,
             retry_generation,reason_code,summary,created_at)
         VALUES (?1,?2,'recovery',?3,
                 (SELECT operator_retry_count FROM task_decompositions WHERE id=?1),
                 'explicit-delivery-adoption',?4,?5)",
        params![
            delivery.graph_id,
            delivery.source_revision,
            ordinal,
            summary,
            input.now
        ],
    )?;

    finalize_recovery_delivery(
        &tx,
        input.original_child_id,
        input.recovery_task_id,
        &delivery,
        Some(authorized_by),
        input.now,
    )?;
    tx.commit().map_err(map_sql_err)?;
    Ok(true)
}

fn finalize_recovery_delivery(
    tx: &Transaction<'_>,
    original_child_id: i64,
    recovery_task_id: i64,
    delivery: &RecoveryDelivery,
    explicit_authority: Option<&str>,
    now: i64,
) -> Result<()> {
    let mut recovery_provenance = serde_json::json!({
        "source_task": original_child_id,
        "recovery_task": recovery_task_id,
        "pr": delivery.pr_number,
        "merged_head_sha": delivery.merged_head_sha,
        "merge_commit_sha": delivery.merge_commit_sha,
        "adopted_at": now,
    });
    if let Some(authorized_by) = explicit_authority {
        recovery_provenance["authority"] = serde_json::json!("explicit-operator");
        recovery_provenance["authorized_by"] = serde_json::json!(authorized_by);
        recovery_provenance["decomposition_source"] =
            serde_json::json!(delivery.decomposition_source_id);
        recovery_provenance["legacy_prepublication"] =
            serde_json::json!(delivery.legacy_prepublication);
        recovery_provenance["modern_generated_child_failure"] =
            serde_json::json!(delivery.modern_generated_child_failure);
        if let Some(branch) = &delivery.original_publication_branch {
            recovery_provenance["original_publication_branch"] = serde_json::json!(branch);
        }
        if let Some(sha) = &delivery.original_publication_sha {
            recovery_provenance["original_publication_sha"] = serde_json::json!(sha);
        }
    }
    let recovery_provenance = recovery_provenance.to_string();

    let changed = tx.execute(
        "UPDATE tasks
         SET status='done',assignee=NULL,updated_at=?2,
             completion_provenance=?3,
             refs=json_set(
                 json_remove(refs,
                     '$.daemon_parked',
                     '$.daemon_parked_reason',
                     '$.daemon_resume_status',
                     '$.daemon_parked_by',
                     '$.daemon_publication'),
                 '$.merge_commit_sha',
                 ?5,
                 '$.recovery_delivery',
                 json(?4))
         WHERE id=?1
           AND ((?6=0 AND status='failed') OR (?6=1 AND status='open'))",
        params![
            original_child_id,
            now,
            crate::tasks::COMPLETION_PROVENANCE_MERGED,
            recovery_provenance,
            delivery.merge_commit_sha,
            delivery.legacy_prepublication
        ],
    )?;
    if changed != 1 {
        return Err(QuorumError::Io(
            "recovery child changed during adoption transaction".into(),
        ));
    }
    crate::events::emit(
        tx,
        "task_done",
        &format!("task#{original_child_id}"),
        &format!(
            "adopted recovery task #{recovery_task_id} for PR #{} at {}",
            delivery.pr_number, delivery.merged_head_sha
        ),
        now,
    )?;
    if explicit_authority.is_some() {
        complete_graph_after_explicit_recovery(
            tx,
            original_child_id,
            now,
            delivery.legacy_prepublication,
            delivery.modern_generated_child_failure,
        )?;
    } else {
        complete_graph_if_final_child(tx, original_child_id, now)?;
    }
    Ok(())
}

/// Repair the one omitted top-level merge SHA left by a pre-provenance
/// recovery adoption. The query that selected this candidate holds the write
/// transaction and has already revalidated the exact recovery-delivery pair;
/// this guarded update intentionally avoids lifecycle, graph, and audit rows.
fn repair_recovery_merge_provenance(
    tx: &Transaction<'_>,
    original_child_id: i64,
    recovery_task_id: i64,
    delivery: &RecoveryDelivery,
) -> Result<()> {
    let changed = tx.execute(
        "UPDATE tasks
         SET refs=json_set(refs,'$.merge_commit_sha',?5)
         WHERE id=?1
           AND status='done' AND assignee IS NULL AND reviewer IS NULL
           AND completion_provenance=?2
           AND json_valid(refs)
           AND json_type(refs,'$.merge_commit_sha') IS NULL
           AND json_type(refs,'$.recovery_delivery.source_task')='integer'
           AND json_extract(refs,'$.recovery_delivery.source_task')=?1
           AND json_type(refs,'$.recovery_delivery.recovery_task')='integer'
           AND json_extract(refs,'$.recovery_delivery.recovery_task')=?3
           AND json_type(refs,'$.recovery_delivery.pr')='integer'
           AND json_extract(refs,'$.recovery_delivery.pr')=?4
           AND json_type(refs,'$.recovery_delivery.merged_head_sha')='text'
           AND json_extract(refs,'$.recovery_delivery.merged_head_sha')=?6
           AND (
                json_type(refs,'$.recovery_delivery.merge_commit_sha') IS NULL
                OR json_extract(refs,'$.recovery_delivery.merge_commit_sha')=?5
           )",
        params![
            original_child_id,
            crate::tasks::COMPLETION_PROVENANCE_MERGED,
            recovery_task_id,
            delivery.pr_number,
            delivery.merge_commit_sha,
            delivery.merged_head_sha,
        ],
    )?;
    if changed != 1 {
        return Err(QuorumError::Io(
            "recovery child changed during provenance repair transaction".into(),
        ));
    }
    Ok(())
}

/// Fold graph completion into the transaction that marks a generated child
/// done. This is deliberately transaction-scoped for the final-child race.
pub(crate) fn complete_graph_if_final_child(
    tx: &Transaction<'_>,
    task_id: i64,
    now: i64,
) -> Result<bool> {
    complete_graph_if_final_child_with_boundary_recovery(tx, task_id, now, false)
}

/// Manual resolution of the child named by a structured generated-child hold
/// restores the graph while other children remain pending. The hold's named
/// child is part of the predicate, so a close of any other child leaves the
/// graph blocked. This keeps the manual close transactional with the same
/// durable graph reconciliation as the task state change.
pub(crate) fn complete_graph_after_manual_close(
    tx: &Transaction<'_>,
    task_id: i64,
    now: i64,
) -> Result<bool> {
    complete_graph_if_final_child_with_explicit_recovery(tx, task_id, now, false, false, true)
}

/// SQL predicate: some member task of the graph whose id is the SQL expression
/// `graph_id` is not yet terminal. Manual close refuses to close the source of a
/// held, inactive graph while this holds, and the held-graph cancellation below
/// re-checks it under the same write transaction.
pub(crate) fn graph_has_unfinished_members_sql(graph_id: &str) -> String {
    format!(
        "EXISTS(SELECT 1 FROM task_graph_members m JOIN tasks child ON child.id=m.task_id
                WHERE m.graph_id={graph_id} AND child.status NOT IN ('done','cancelled'))"
    )
}

/// A held (inactive, unfrozen) graph whose source was manually closed has no
/// remaining lifecycle path: planning retry requires a failed source. Terminate
/// it as `cancelled` inside the caller's transaction. Unlike
/// [`cancel_graph_in_tx`], the hold code and summary are kept as historical
/// evidence. The guarded UPDATE makes a graph that is no longer held/inactive a
/// clean no-op. Returns the cancelled graph ids.
pub(crate) fn cancel_held_graph_after_source_manual_close(
    tx: &Transaction<'_>,
    source_task_id: i64,
    now: i64,
) -> Result<Vec<i64>> {
    let cancelled: Vec<i64> = {
        let mut stmt = tx.prepare(&format!(
            "UPDATE task_decompositions SET state='cancelled',updated_at=?2
             WHERE source_task_id=?1 AND state='held' AND active=0
               AND freeze_active=0 AND NOT {}
             RETURNING id",
            graph_has_unfinished_members_sql("task_decompositions.id")
        ))?;
        let rows = stmt
            .query_map(params![source_task_id, now], |r| r.get::<_, i64>(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        rows
    };
    for graph_id in &cancelled {
        crate::events::emit(
            tx,
            "task_graph_cancelled",
            &format!("task#{source_task_id}"),
            &format!("held graph #{graph_id} cancelled after manual source close"),
            now,
        )?;
    }
    Ok(cancelled)
}

/// The explicit operator recovery path may complete a blocked graph when the
/// persisted boundary blocker names the adopted child. For a modern structured
/// generated-child-failed hold naming that child, it instead reactivates the
/// graph while siblings remain. Ordinary child completion cannot clear a block;
/// manual close has its own narrowly authorized path for that structured hold.
fn complete_graph_after_explicit_recovery(
    tx: &Transaction<'_>,
    task_id: i64,
    now: i64,
    allow_legacy_publication_recovery: bool,
    allow_modern_generated_child_recovery: bool,
) -> Result<bool> {
    complete_graph_if_final_child_with_explicit_recovery(
        tx,
        task_id,
        now,
        true,
        allow_legacy_publication_recovery,
        allow_modern_generated_child_recovery,
    )
}

fn complete_graph_if_final_child_with_boundary_recovery(
    tx: &Transaction<'_>,
    task_id: i64,
    now: i64,
    allow_boundary_recovery: bool,
) -> Result<bool> {
    complete_graph_if_final_child_with_explicit_recovery(
        tx,
        task_id,
        now,
        allow_boundary_recovery,
        false,
        false,
    )
}

fn complete_graph_if_final_child_with_explicit_recovery(
    tx: &Transaction<'_>,
    task_id: i64,
    now: i64,
    allow_boundary_recovery: bool,
    allow_legacy_publication_recovery: bool,
    allow_modern_generated_child_recovery: bool,
) -> Result<bool> {
    let graph: Option<(i64, i64, String)> = tx
        .query_row(
            "SELECT d.id,d.source_task_id,d.state
             FROM task_graph_members m
             JOIN task_decompositions d ON d.id=m.graph_id
             WHERE m.task_id=?1 AND m.active=1 AND d.active=1
               AND (
                    d.state='active'
                    OR (
                        ?2=1 AND d.state='blocked'
                        AND d.hold_code=?3
                        AND json_valid(d.hold_summary)
                        AND json_type(d.hold_summary,'$.affected_task')='integer'
                        AND json_extract(d.hold_summary,'$.affected_task')=m.task_id
                    )
                    OR (
                        ?4=1 AND d.state='blocked'
                        AND d.hold_code='generated-child-failed'
                        AND NOT json_valid(d.hold_summary)
                        AND substr(d.hold_summary,1,length(
                            'generated child task #' || m.task_id ||
                            ' failed: daemon-owned publication failed:'
                        ))=(
                            'generated child task #' || m.task_id ||
                            ' failed: daemon-owned publication failed:'
                        )
                    )
                    OR (
                        CASE WHEN ?5=1 AND d.state='blocked'
                                  AND d.hold_code='generated-child-failed'
                                  AND json_valid(d.hold_summary)
                             THEN json_type(d.hold_summary,'$.affected_task')='integer'
                                  AND json_extract(d.hold_summary,'$.affected_task')=m.task_id
                             ELSE 0 END
                    )
               )",
            params![
                task_id,
                allow_boundary_recovery,
                GRAPH_BLOCKER_CATEGORY_BOUNDARY_VIOLATION,
                allow_legacy_publication_recovery,
                allow_modern_generated_child_recovery
            ],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .optional()?;
    let Some((graph_id, source_id, graph_state)) = graph else {
        return Ok(false);
    };
    let unfinished: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM task_graph_members m
         JOIN tasks child ON child.id=m.task_id
         WHERE m.graph_id=?1 AND m.active=1 AND child.status!='done')",
        [graph_id],
        |row| row.get(0),
    )?;
    if unfinished {
        if !allow_modern_generated_child_recovery || graph_state != "blocked" {
            return Ok(false);
        }
        let graph_reactivated = tx.execute(
            "UPDATE task_decompositions
             SET state='active',hold_code=NULL,hold_summary=NULL,updated_at=?2
             WHERE id=?1 AND active=1 AND state='blocked'
               AND hold_code='generated-child-failed'
               AND CASE WHEN json_valid(hold_summary)
                        THEN json_type(hold_summary,'$.affected_task')='integer'
                             AND json_extract(hold_summary,'$.affected_task')=?3
                        ELSE 0 END",
            params![graph_id, now, task_id],
        )?;
        if graph_reactivated != 1 {
            return Err(QuorumError::Io(
                "generated-child recovery graph changed during resolution transaction".into(),
            ));
        }
        crate::events::emit(
            tx,
            "task_graph_unblocked",
            &format!("task#{task_id}"),
            "structured generated-child resolution restored graph authority",
            now,
        )?;
        return Ok(true);
    }
    let graph_changed = tx.execute(
        "UPDATE task_decompositions
         SET state='completed',active=0,freeze_active=0,hold_code=NULL,hold_summary=NULL,
             updated_at=?2
         WHERE id=?1 AND active=1
           AND (
                state='active'
                OR (
                    ?3=1 AND state='blocked'
                    AND hold_code=?4
                    AND json_valid(hold_summary)
                    AND json_type(hold_summary,'$.affected_task')='integer'
                    AND json_extract(hold_summary,'$.affected_task')=?5
                )
                OR (
                    ?6=1 AND state='blocked'
                    AND hold_code='generated-child-failed'
                    AND NOT json_valid(hold_summary)
                    AND substr(hold_summary,1,length(
                        'generated child task #' || ?5 ||
                        ' failed: daemon-owned publication failed:'
                    ))=(
                        'generated child task #' || ?5 ||
                        ' failed: daemon-owned publication failed:'
                    )
                )
                OR (
                    CASE WHEN ?7=1 AND state='blocked'
                              AND hold_code='generated-child-failed'
                              AND json_valid(hold_summary)
                         THEN json_type(hold_summary,'$.affected_task')='integer'
                              AND json_extract(hold_summary,'$.affected_task')=?5
                         ELSE 0 END
                )
           )",
        params![
            graph_id,
            now,
            allow_boundary_recovery,
            GRAPH_BLOCKER_CATEGORY_BOUNDARY_VIOLATION,
            task_id,
            allow_legacy_publication_recovery,
            allow_modern_generated_child_recovery
        ],
    )?;
    if graph_changed != 1 {
        return Ok(false);
    }
    let source_changed = tx.execute(
        "UPDATE tasks SET status='done',assignee=NULL,updated_at=?2
         WHERE id=?1 AND status='decomposed'",
        params![source_id, now],
    )?;
    if source_changed != 1 {
        return Err(QuorumError::Io(
            "active graph lost decomposed source completion authority".into(),
        ));
    }
    crate::events::emit(
        tx,
        "task_graph_completed",
        &format!("task#{source_id}"),
        "all generated children are done",
        now,
    )?;
    Ok(true)
}

/// Fold a terminal generated-child hard failure into its active graph aggregate.
///
/// Callers own the surrounding `BEGIN IMMEDIATE` transaction so the child
/// failure, graph blocker, event, and owner alert become visible together. A
/// staged retry/remediation keeps the graph active because the failed child
/// still has daemon-owned continuation authority, and a retryable daemon park
/// keeps it active by owner policy (see `RETRYABLE_DAEMON_PARK_CHILD_SQL`).
pub(crate) fn block_graph_if_child_failed(
    conn: &Connection,
    task_id: i64,
    reason: &str,
    now: i64,
) -> Result<bool> {
    if reason.contains('\0') {
        return Err(QuorumError::BadInput(
            "embedded NUL in graph child failure reason".into(),
        ));
    }
    // Owner policy: only a hard child failure holds the graph. A retryable
    // daemon park (needs-info/blocked reaction, recovery budget, publication,
    // dependency-base wait, ...) leaves the graph active so independent
    // siblings keep dispatching; the parked child still keeps the graph from
    // completing and still blocks its own dependents.
    let graph: Option<(i64, Option<String>)> = conn
        .query_row(
            &format!(
                "SELECT d.id,child.refs
             FROM task_graph_members m
             JOIN task_decompositions d ON d.id=m.graph_id
             JOIN tasks child ON child.id=m.task_id
             WHERE m.task_id=?1 AND m.active=1
               AND d.state='active' AND d.active=1
               AND child.status='failed'
               AND NOT {}",
                crate::tasks::RETRYABLE_DAEMON_PARK_CHILD_SQL
            ),
            [task_id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    let Some((graph_id, refs)) = graph else {
        return Ok(false);
    };

    if let Some(refs) = refs {
        let refs: serde_json::Value = serde_json::from_str(&refs)
            .map_err(|error| QuorumError::Io(format!("invalid persisted refs JSON: {error}")))?;
        let runner_retry_requested = crate::runner_state::retry_requested(&refs);
        let daemon_rework_retry_requested = refs
            .get(crate::tasks::PARKED_REWORK_RETRY_REF)
            .and_then(serde_json::Value::as_bool)
            == Some(true);
        let ci_remediation_requested = refs
            .get(crate::tasks::CI_REMEDIATION_REQUESTED_REF)
            .and_then(serde_json::Value::as_bool)
            == Some(true);
        if runner_retry_requested || daemon_rework_retry_requested || ci_remediation_requested {
            return Ok(false);
        }
    }

    let summary = serde_json::json!({
        "affected_task": task_id,
        "reason": reason,
    })
    .to_string();
    if summary.len() > 8192 {
        return Err(QuorumError::Usage(
            "generated child failure reason exceeds bounded storage".into(),
        ));
    }
    let event_summary = format!("generated child task #{task_id} failed: {reason}");
    let graph_changed = conn.execute(
        "UPDATE task_decompositions
         SET state='blocked',hold_code='generated-child-failed',hold_summary=?2,updated_at=?3
         WHERE id=?1 AND state='active' AND active=1",
        params![graph_id, summary, now],
    )?;
    if graph_changed != 1 {
        return Ok(false);
    }
    crate::events::emit(
        conn,
        "task_graph_blocked",
        &format!("task#{task_id}"),
        &event_summary,
        now,
    )?;
    crate::tasks::alert_owner_of_park(
        conn,
        task_id,
        &format!("task graph blocked after generated child failed: {reason}"),
        now,
    )?;
    Ok(true)
}

/// Fail-safe recovery reset. It is refused once any member has durable delivery
/// evidence. History stays attached to the same aggregate and plan revision.
pub fn recovery_reset(
    conn: &mut Connection,
    graph_id: i64,
    summary: &str,
    now: i64,
) -> Result<bool> {
    if summary.is_empty() || summary.len() > ATTEMPT_SUMMARY_MAX_BYTES {
        return Err(QuorumError::Usage(
            "invalid bounded recovery summary".into(),
        ));
    }
    let tx = begin_immediate(conn)?;
    let row: Option<(i64, i64, i64, i64)> = tx
        .query_row(
            "SELECT source_task_id,planned_source_revision,plan_revision,operator_retry_count
         FROM task_decompositions WHERE id=?1 AND state NOT IN ('completed','cancelled')",
            [graph_id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )
        .optional()?;
    let Some((source_id, source_revision, plan_revision, retry_generation)) = row else {
        return Ok(false);
    };
    let evidence: bool = tx.query_row(
        "SELECT EXISTS(
           SELECT 1 FROM task_graph_members m JOIN tasks t ON t.id=m.task_id
           WHERE m.graph_id=?1 AND (t.status NOT IN ('open','cancelled') OR t.assignee IS NOT NULL)
           UNION ALL SELECT 1 FROM task_graph_members m JOIN agent_runs r ON r.task_id=m.task_id
           WHERE m.graph_id=?1
           UNION ALL SELECT 1 FROM task_graph_members m JOIN pr_targets p ON p.task_id=m.task_id
           WHERE m.graph_id=?1)",
        [graph_id],
        |r| r.get(0),
    )?;
    if evidence {
        return Ok(false);
    }
    let cancelled_members = cancel_unfinished_members(&tx, graph_id, now)?;
    for id in &cancelled_members {
        crate::tasks::converge_parked_dependents_of_cancelled(&tx, *id, now)?;
    }
    tx.execute(
        "UPDATE task_graph_members SET active=0 WHERE graph_id=?1",
        [graph_id],
    )?;
    tx.execute(
        "INSERT INTO decomposition_attempts(graph_id,source_revision,kind,ordinal,
             retry_generation,reason_code,summary,created_at)
         VALUES (?1,?2,'recovery',?3,?4,'inconsistent-graph',?5,?6)",
        params![
            graph_id,
            source_revision,
            plan_revision,
            retry_generation,
            summary,
            now
        ],
    )?;
    tx.execute(
        "UPDATE task_decompositions SET state='freeze-requested',active=0,freeze_active=0,
             accepted_plan_revision=NULL,plan_revision=plan_revision+1,updated_at=?2 WHERE id=?1",
        params![graph_id, now],
    )?;
    tx.execute(
        "UPDATE tasks SET status='planning',assignee=NULL,updated_at=?2 WHERE id=?1",
        params![source_id, now],
    )?;
    tx.commit().map_err(map_sql_err)?;
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn child_deliverables_keep_writes_distinct_from_context_references() {
        let deliverables: ChildDeliverables = serde_json::from_str(
            r#"[
                {"kind":"write","path":"quorum-core/src/decomposition.rs"},
                {"kind":"read_only_reference","path":"docs/decomposition.md"}
            ]"#,
        )
        .unwrap();

        assert_eq!(
            deliverables.writable_paths().collect::<Vec<_>>(),
            ["quorum-core/src/decomposition.rs"]
        );
        assert_eq!(
            deliverables.reference_paths().collect::<Vec<_>>(),
            ["docs/decomposition.md"]
        );
    }

    #[test]
    fn writable_deliverable_classifier_rejects_external_and_traversing_paths() {
        let root = tempfile::tempdir().unwrap();
        let repo = root.path().join("repo");
        let sibling = root.path().join("sibling");
        std::fs::create_dir_all(repo.join("src")).unwrap();
        std::fs::create_dir(&sibling).unwrap();

        for path in [
            "../sibling/output.rs".to_string(),
            "src/../../sibling/output.rs".to_string(),
            sibling.join("output.rs").to_string_lossy().into_owned(),
        ] {
            assert!(
                writable_deliverable_is_lexically_external(&repo, &path),
                "{path}"
            );
            assert_eq!(
                classify_writable_deliverable_path_blocking(&repo, &path),
                WritableDeliverablePath::Escaping,
                "{path}"
            );
        }

        for path in [
            "src/output.rs".to_string(),
            "new/nested/output.rs".to_string(),
            repo.join("src/output.rs").to_string_lossy().into_owned(),
        ] {
            assert!(
                !writable_deliverable_is_lexically_external(&repo, &path),
                "{path}"
            );
            assert_eq!(
                classify_writable_deliverable_path_blocking(&repo, &path),
                WritableDeliverablePath::Permitted,
                "{path}"
            );
        }
    }

    #[cfg(unix)]
    #[test]
    fn writable_deliverable_classifier_resolves_symlink_escapes() {
        let root = tempfile::tempdir().unwrap();
        let repo = root.path().join("repo");
        let sibling = root.path().join("sibling");
        let absent_external = root.path().join("absent-external");
        std::fs::create_dir(&repo).unwrap();
        std::fs::create_dir(&sibling).unwrap();
        std::os::unix::fs::symlink(&sibling, repo.join("external-link")).unwrap();
        std::os::unix::fs::symlink(&absent_external, repo.join("dangling-external-link")).unwrap();
        std::os::unix::fs::symlink(repo.join("absent-internal"), repo.join("internal-link"))
            .unwrap();

        assert_eq!(
            classify_writable_deliverable_path_blocking(&repo, "external-link/new/output.rs"),
            WritableDeliverablePath::Escaping
        );
        assert_eq!(
            classify_writable_deliverable_path_blocking(
                &repo,
                "dangling-external-link/new/output.rs",
            ),
            WritableDeliverablePath::Escaping
        );
        assert_eq!(
            classify_writable_deliverable_path_blocking(&repo, "internal-link/new/output.rs"),
            WritableDeliverablePath::Permitted
        );
    }

    fn setup() -> Connection {
        let conn = Connection::open_in_memory().unwrap();
        crate::db::migrate(&conn).unwrap();
        conn.execute(
            "INSERT INTO tasks(title,status,created_by,created_at,updated_at)
             VALUES ('large','open','owner',1,1)",
            [],
        )
        .unwrap();
        conn
    }

    fn file_setup() -> (tempfile::TempDir, Connection) {
        let dir = tempfile::tempdir().unwrap();
        let conn = crate::db::open(&dir.path().join("decomposition.db")).unwrap();
        conn.execute(
            "INSERT INTO tasks(title,status,created_by,created_at,updated_at)
             VALUES ('large','open','owner',1,1)",
            [],
        )
        .unwrap();
        (dir, conn)
    }

    fn begin(conn: &mut Connection) -> i64 {
        let graph = begin_planning(
            conn,
            &BeginPlanning {
                max_active_graphs: 1,
                source_task_id: 1,
                expected_revision: 1,
                provider: "codex",
                model: "sol",
                frozen_base_sha: "abc",
                now: 2,
            },
        )
        .unwrap()
        .unwrap();
        assert!(
            set_frozen_phase(conn, graph, "freeze-requested", "preclassifying", None, 2).unwrap()
        );
        graph
    }

    /// Issuance is what makes a planner run addressable by the endpoint: the
    /// capability and the graph's live planner session are written together, so
    /// `resolve_planner_context` can accept a `SubmitPlan` only from the run the
    /// daemon actually spawned.
    #[test]
    fn planner_run_issuance_binds_the_capability_to_the_live_planner_session() {
        let mut conn = setup();
        let graph = begin_planning(
            &mut conn,
            &BeginPlanning {
                max_active_graphs: 1,
                source_task_id: 1,
                expected_revision: 1,
                provider: "codex",
                model: "sol",
                frozen_base_sha: "abc",
                now: 2,
            },
        )
        .unwrap()
        .unwrap();
        assert!(
            set_frozen_phase(&mut conn, graph, "freeze-requested", "planning", None, 3).unwrap()
        );

        assert!(
            issue_planner_run(&mut conn, graph, 1, "run-a", "decomposition-planner-1", 4).unwrap()
        );
        let context = crate::capabilities::resolve_planner_context(&conn, "run-a").unwrap();
        assert_eq!((context.graph_id, context.task_id), (graph, 1));
        assert_eq!(
            conn.query_row(
                "SELECT planner_session_id FROM task_decompositions WHERE id=?1",
                [graph],
                |row| row.get::<_, String>(0),
            )
            .unwrap(),
            "run-a"
        );

        // A second attempt replaces the live session, so the previous run's
        // capability can no longer resolve even before it is revoked.
        assert!(
            issue_planner_run(&mut conn, graph, 1, "run-b", "decomposition-planner-1", 5).unwrap()
        );
        assert!(crate::capabilities::resolve_planner_context(&conn, "run-a").is_err());
        assert!(crate::capabilities::resolve_planner_context(&conn, "run-b").is_ok());

        // Naming another task's id would issue authority the resolver could
        // never honor, and a graph that left planning is an expected lost race:
        // neither writes anything.
        assert!(
            !issue_planner_run(&mut conn, graph, 2, "run-c", "decomposition-planner-1", 6).unwrap()
        );
        assert!(
            set_frozen_phase(&mut conn, graph, "planning", "validating", Some("run-b"), 7).unwrap()
        );
        assert!(
            !issue_planner_run(&mut conn, graph, 1, "run-d", "decomposition-planner-1", 8).unwrap()
        );
        for refused in ["run-c", "run-d"] {
            assert_eq!(
                conn.query_row(
                    "SELECT count(*) FROM run_capabilities WHERE run_id=?1",
                    [refused],
                    |row| row.get::<_, i64>(0),
                )
                .unwrap(),
                0,
                "{refused} was issued without a live planner session"
            );
        }
    }

    fn exhaust_planning(conn: &mut Connection, graph: i64, kind: &str, start: i64) {
        for index in 0..MAX_PROVIDER_FAILURES {
            if index > 0 {
                assert!(reacquire_freeze(conn, graph, 1, start + index * 3).unwrap());
                assert!(set_frozen_phase(
                    conn,
                    graph,
                    "freeze-requested",
                    "planning",
                    None,
                    start + index * 3 + 1,
                )
                .unwrap());
            }
            assert!(record_attempt(
                conn,
                graph,
                kind,
                "test-failure",
                &format!("{kind} failure {}", index + 1),
                start + index * 3 + 2,
            )
            .unwrap()
            .is_some());
        }
    }

    fn exhausted_provider() -> (Connection, i64) {
        let mut conn = setup();
        let graph = begin(&mut conn);
        exhaust_planning(&mut conn, graph, "provider", 10);
        (conn, graph)
    }

    fn assert_exhausted_retry_rejected(mut conn: Connection, graph: i64) {
        let before: (String, i64, i64, Option<String>, String, i64) = conn
            .query_row(
                "SELECT d.state,d.provider_failures,d.operator_retry_count,d.hold_code,
                        t.status,
                        (SELECT count(*) FROM events
                         WHERE kind='decomposition_planning_retry')
                 FROM task_decompositions d JOIN tasks t ON t.id=d.source_task_id
                 WHERE d.id=?1",
                [graph],
                |row| {
                    Ok((
                        row.get(0)?,
                        row.get(1)?,
                        row.get(2)?,
                        row.get(3)?,
                        row.get(4)?,
                        row.get(5)?,
                    ))
                },
            )
            .unwrap();
        assert_eq!(
            retry_exhausted_planning(&mut conn, 1, "operator", 90).unwrap(),
            PlanningRetryOutcome::NotEligible
        );
        let after: (String, i64, i64, Option<String>, String, i64) = conn
            .query_row(
                "SELECT d.state,d.provider_failures,d.operator_retry_count,d.hold_code,
                        t.status,
                        (SELECT count(*) FROM events
                         WHERE kind='decomposition_planning_retry')
                 FROM task_decompositions d JOIN tasks t ON t.id=d.source_task_id
                 WHERE d.id=?1",
                [graph],
                |row| {
                    Ok((
                        row.get(0)?,
                        row.get(1)?,
                        row.get(2)?,
                        row.get(3)?,
                        row.get(4)?,
                        row.get(5)?,
                    ))
                },
            )
            .unwrap();
        assert_eq!(
            before, after,
            "rejection must not partially mutate authority"
        );
    }

    fn planner_pool() -> crate::role_assignments::ValidatedPool {
        crate::role_assignments::ValidatedPool {
            pool_key: "planner".into(),
            policy_generation: "g1".into(),
            profiles: vec![crate::role_assignments::WeightedProfile {
                profile: crate::role_assignments::ModelProfile {
                    id: "planner-sol".into(),
                    provider: "codex".into(),
                    runner: "codex".into(),
                    model: "sol".into(),
                    effort: "high".into(),
                },
                percent: 100,
            }],
        }
    }

    fn planner_request() -> crate::role_assignments::AssignmentRequest {
        crate::role_assignments::AssignmentRequest {
            responsibility_key: "planner:task:1:revision:1".into(),
            task_id: Some(1),
            pr_number: None,
            role: "planner".into(),
            review_stage: None,
            complexity: None,
        }
    }

    /// Source 1 as a materialized `active` graph plus an eligible open source 2.
    fn active_graph_and_second_source() -> (tempfile::TempDir, Connection, i64) {
        let (dir, mut conn) = file_setup();
        let graph = begin(&mut conn);
        materialize_graph(
            &mut conn,
            graph,
            1,
            &[child("a", &[]), child("b", &[])],
            1,
            4,
        )
        .unwrap()
        .unwrap();
        conn.execute(
            "INSERT INTO tasks(title,status,created_by,created_at,updated_at)
             VALUES ('second large','open','owner',1,1)",
            [],
        )
        .unwrap();
        let source2: i64 = conn
            .query_row(
                "SELECT max(id) FROM tasks WHERE title='second large'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        (dir, conn, source2)
    }

    fn counted_graphs(conn: &Connection) -> i64 {
        conn.query_row(
            &format!("SELECT count(*) FROM task_decompositions WHERE {COUNTED_GRAPH_PREDICATE}"),
            [],
            |r| r.get(0),
        )
        .unwrap()
    }

    fn error_rows(conn: &Connection) -> i64 {
        conn.query_row("SELECT count(*) FROM errors", [], |r| r.get(0))
            .unwrap()
    }

    fn source_status(conn: &Connection, task: i64) -> String {
        conn.query_row("SELECT status FROM tasks WHERE id=?1", [task], |r| r.get(0))
            .unwrap()
    }

    fn begin_second(conn: &mut Connection, source: i64, limit: usize) -> Option<i64> {
        begin_planning(
            conn,
            &BeginPlanning {
                max_active_graphs: limit,
                source_task_id: source,
                expected_revision: 1,
                provider: "codex",
                model: "sol",
                frozen_base_sha: "abc",
                now: 5,
            },
        )
        .unwrap()
    }

    #[test]
    fn routed_planning_admits_second_source_only_below_max_active_graphs() {
        let (_dir, mut conn, source2) = active_graph_and_second_source();
        let request = crate::role_assignments::AssignmentRequest {
            responsibility_key: format!("planner:task:{source2}:revision:1"),
            task_id: Some(source2),
            ..planner_request()
        };
        let pool = planner_pool();
        let routed = |conn: &mut Connection, limit: usize| {
            begin_routed_planning(
                conn,
                &BeginRoutedPlanning {
                    max_active_graphs: limit,
                    source_task_id: source2,
                    expected_revision: 1,
                    assignment: &request,
                    pool: &pool,
                    seed: 7,
                    now: 5,
                },
            )
            .unwrap()
        };

        // One active graph fills a limit of 1: a clean negative that touches
        // neither the source, the aggregate table, routing, nor `errors`.
        assert!(routed(&mut conn, 1).is_none());
        assert_eq!(source_status(&conn, source2), "open");
        assert_eq!(counted_graphs(&conn), 1);
        let assignments: i64 = conn
            .query_row("SELECT count(*) FROM role_assignments", [], |r| r.get(0))
            .unwrap();
        assert_eq!(
            assignments, 0,
            "a refused admission consumes no routing turn"
        );
        assert_eq!(error_rows(&conn), 0);

        // The same source enters planning once the limit admits a second graph.
        let (graph, _) = routed(&mut conn, 2).expect("limit 2 admits the second source");
        assert_eq!(source_status(&conn, source2), "planning");
        assert_eq!(counted_graphs(&conn), 2);
        let freeze: i64 = conn
            .query_row(
                "SELECT freeze_active FROM task_decompositions WHERE id=?1",
                [graph],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(freeze, 1);
        assert_eq!(error_rows(&conn), 0);
    }

    #[test]
    fn blocked_graph_counts_toward_max_active_graphs() {
        let (_dir, mut conn, source2) = active_graph_and_second_source();
        // Both blocked encodings count: the daemon's `active=1` blocked graph
        // and a text-only `blocked` row.
        for active in [1, 0] {
            conn.execute(
                "UPDATE task_decompositions SET state='blocked',active=?1 WHERE source_task_id=1",
                [active],
            )
            .unwrap();
            assert_eq!(counted_graphs(&conn), 1);
            assert!(begin_second(&mut conn, source2, 1).is_none());
            assert_eq!(source_status(&conn, source2), "open");
        }
        assert!(begin_second(&mut conn, source2, 2).is_some());
        assert_eq!(error_rows(&conn), 0);
    }

    #[test]
    fn planning_authority_is_single_even_below_the_limit() {
        let (_dir, mut conn) = file_setup();
        let first = begin_second(&mut conn, 1, 5).expect("first source plans");
        conn.execute(
            "INSERT INTO tasks(title,status,created_by,created_at,updated_at)
             VALUES ('second','open','owner',1,1)",
            [],
        )
        .unwrap();
        // The coordinator has one planning slot: a second planning graph is
        // refused even though the counted limit has room.
        assert!(begin_second(&mut conn, 2, 5).is_none());
        assert_eq!(source_status(&conn, 2), "open");
        let holders: i64 = conn
            .query_row(
                "SELECT count(*) FROM task_decompositions WHERE freeze_active=1",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(holders, 1);
        // The same holds for a provider-backoff graph reacquiring authority.
        conn.execute(
            "INSERT INTO task_decompositions(source_task_id,state,active,freeze_active,
                 planned_source_revision,created_at,updated_at)
             VALUES (2,'provider-backoff',0,0,1,1,1)",
            [],
        )
        .unwrap();
        let backoff = conn.last_insert_rowid();
        assert!(!reacquire_freeze(&mut conn, backoff, 5, 6).unwrap());
        conn.execute(
            "UPDATE task_decompositions SET state='cancelled',freeze_active=0 WHERE id=?1",
            [first],
        )
        .unwrap();
        assert!(reacquire_freeze(&mut conn, backoff, 5, 6).unwrap());
        assert_eq!(error_rows(&conn), 0);
    }

    #[test]
    fn reacquire_freeze_is_admitted_only_below_max_active_graphs() {
        let (_dir, mut conn, source2) = active_graph_and_second_source();
        conn.execute(
            "INSERT INTO task_decompositions(source_task_id,state,active,freeze_active,
                 planned_source_revision,created_at,updated_at)
             VALUES (?1,'provider-backoff',0,0,1,1,1)",
            [source2],
        )
        .unwrap();
        let backoff = conn.last_insert_rowid();
        assert!(!reacquire_freeze(&mut conn, backoff, 1, 6).unwrap());
        let state: (String, i64) = conn
            .query_row(
                "SELECT state,freeze_active FROM task_decompositions WHERE id=?1",
                [backoff],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!(state, ("provider-backoff".into(), 0));
        assert!(reacquire_freeze(&mut conn, backoff, 2, 6).unwrap());
        assert_eq!(counted_graphs(&conn), 2);
        assert_eq!(error_rows(&conn), 0);
    }

    #[test]
    fn activation_does_not_double_count_and_refuses_above_the_limit() {
        let (_dir, mut conn, source2) = active_graph_and_second_source();
        let planning = begin_second(&mut conn, source2, 2).expect("admitted under limit 2");
        assert!(set_frozen_phase(
            &mut conn,
            planning,
            "freeze-requested",
            "preclassifying",
            None,
            5
        )
        .unwrap());
        let tasks_before: i64 = conn
            .query_row("SELECT count(*) FROM tasks", [], |r| r.get(0))
            .unwrap();

        // A limit lowered below the counted set refuses activation cleanly and
        // rolls back every child insert.
        let children = [child("c", &[]), child("d", &[])];
        assert!(materialize_graph(&mut conn, planning, 1, &children, 1, 6)
            .unwrap()
            .is_none());
        let tasks_after: i64 = conn
            .query_row("SELECT count(*) FROM tasks", [], |r| r.get(0))
            .unwrap();
        assert_eq!(
            tasks_after, tasks_before,
            "a refused activation leaves no child"
        );
        assert_eq!(source_status(&conn, source2), "planning");

        // At the limit that admitted it, activation converts the graph's own
        // planning authority into `active` without counting itself twice.
        assert_eq!(counted_graphs(&conn), 2);
        assert!(materialize_graph(&mut conn, planning, 1, &children, 2, 6)
            .unwrap()
            .is_some());
        assert_eq!(counted_graphs(&conn), 2);
        let active: i64 = conn
            .query_row(
                "SELECT count(*) FROM task_decompositions WHERE state='active' AND active=1",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(active, 2);
        assert_eq!(source_status(&conn, source2), "decomposed");
        assert_eq!(error_rows(&conn), 0);
    }

    #[test]
    fn routed_planning_binds_assignment_in_authority_transaction() {
        let (_dir, mut conn) = file_setup();
        let request = planner_request();
        let pool = planner_pool();
        let (graph, assignment) = begin_routed_planning(
            &mut conn,
            &BeginRoutedPlanning {
                max_active_graphs: 1,
                source_task_id: 1,
                expected_revision: 1,
                assignment: &request,
                pool: &pool,
                seed: 7,
                now: 2,
            },
        )
        .unwrap()
        .unwrap();
        let stored: (i64, String, String) = conn
            .query_row(
                "SELECT planner_assignment_id,planner_provider,planner_model
                 FROM task_decompositions WHERE id=?1",
                [graph],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .unwrap();
        assert_eq!(stored, (assignment.id, "codex".into(), "sol".into()));
    }

    #[test]
    fn planning_authority_rejects_review_only_continuation_and_terminal_leaf_sources_cleanly() {
        for (review_only, continue_pr, terminal_leaf) in
            [(1, None, 0), (0, Some(529), 0), (0, None, 1)]
        {
            for routed in [false, true] {
                let (_dir, mut conn) = file_setup();
                conn.execute(
                    "UPDATE tasks SET review_only=?1,continue_pr=?2,terminal_leaf=?3 WHERE id=1",
                    params![review_only, continue_pr, terminal_leaf],
                )
                .unwrap();

                let graph = if routed {
                    let request = planner_request();
                    let pool = planner_pool();
                    begin_routed_planning(
                        &mut conn,
                        &BeginRoutedPlanning {
                            max_active_graphs: 1,
                            source_task_id: 1,
                            expected_revision: 1,
                            assignment: &request,
                            pool: &pool,
                            seed: 7,
                            now: 2,
                        },
                    )
                    .unwrap()
                    .map(|(graph, _)| graph)
                } else {
                    begin_planning(
                        &mut conn,
                        &BeginPlanning {
                            max_active_graphs: 1,
                            source_task_id: 1,
                            expected_revision: 1,
                            provider: "codex",
                            model: "sol",
                            frozen_base_sha: "abc",
                            now: 2,
                        },
                    )
                    .unwrap()
                };

                assert_eq!(graph, None);
                let state: (String, i64, i64) = conn
                    .query_row(
                        "SELECT status,
                                (SELECT count(*) FROM task_decompositions),
                                (SELECT count(*) FROM role_assignments)
                         FROM tasks WHERE id=1",
                        [],
                        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                    )
                    .unwrap();
                assert_eq!(state, ("open".into(), 0, 0));
            }
        }
    }

    #[test]
    fn routed_planning_rejects_wrong_context_assignment_without_partial_mutation() {
        let (_dir, mut conn) = file_setup();
        conn.execute(
            "INSERT INTO role_assignments(
                 id,responsibility_key,task_id,pr_number,role,profile_id,
                 provider,runner,model,effort,pool_key,policy_generation,created_at)
             VALUES (71,'collector:pr:71',71,71,'collector','profile',
                     'codex','codex','sol','high','collector','g1',1)",
            [],
        )
        .unwrap();
        let assignment = crate::role_assignments::get(&conn, 71).unwrap().unwrap();
        let request = planner_request();
        let pool = planner_pool();
        let input = BeginRoutedPlanning {
            max_active_graphs: 1,
            source_task_id: 1,
            expected_revision: 1,
            assignment: &request,
            pool: &pool,
            seed: 7,
            now: 2,
        };
        let result = (|| -> Result<()> {
            let tx = begin_immediate(&mut conn)?;
            tx.execute("UPDATE tasks SET status='planning' WHERE id=1", [])?;
            insert_routed_planning_evidence(&tx, &input, &assignment)?;
            tx.commit().map_err(map_sql_err)?;
            Ok(())
        })();

        assert!(result.is_err());
        let state: (String, i64) = conn
            .query_row(
                "SELECT status,(SELECT count(*) FROM task_decompositions)
                 FROM tasks WHERE id=1",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!(state, ("open".into(), 0));
    }

    #[test]
    fn lost_planning_authority_consumes_no_assignment_or_cursor_turn() {
        let mut conn = setup();
        conn.execute("UPDATE tasks SET status='working' WHERE id=1", [])
            .unwrap();
        let request = planner_request();
        let pool = planner_pool();
        assert!(begin_routed_planning(
            &mut conn,
            &BeginRoutedPlanning {
                max_active_graphs: 1,
                source_task_id: 1,
                expected_revision: 1,
                assignment: &request,
                pool: &pool,
                seed: 7,
                now: 2,
            },
        )
        .unwrap()
        .is_none());
        assert_eq!(
            conn.query_row("SELECT count(*) FROM role_assignments", [], |row| row
                .get::<_, i64>(0))
                .unwrap(),
            0
        );
        assert_eq!(
            conn.query_row("SELECT count(*) FROM routing_cursors", [], |row| row
                .get::<_, i64>(0))
                .unwrap(),
            0
        );
    }

    fn child(key: &str, deps: &[&str]) -> PlannedChild {
        PlannedChild {
            local_key: key.into(), title: key.into(), body: format!("deliver {key}"), labels: None,
            classification_refs: r#"{"cx_est":2,"cx_size":"S","cx_ready":true,"cx_not_ready_reason":null,"cx_by":"test:v2"}"#.into(),
            prerequisite_keys: deps.iter().map(|s| (*s).into()).collect(),
            source_dependency_ids: vec![],
        }
    }

    fn sized_child(key: &str, size: &str, cx_est: i64) -> PlannedChild {
        let mut child = child(key, &[]);
        child.classification_refs = format!(
            r#"{{"cx_est":{cx_est},"cx_size":"{size}","cx_ready":true,"cx_not_ready_reason":null,"cx_by":"test:v2"}}"#
        );
        child
    }

    #[test]
    fn materialize_terminal_children_marks_leaves_and_rejects_xl() {
        let (_dir, mut conn) = file_setup();
        let graph = begin(&mut conn);
        for (size, cx_est) in [("XL", 2), ("XL", 5)] {
            let error = materialize_graph(
                &mut conn,
                graph,
                1,
                &[child("a", &[]), sized_child("b", size, cx_est)],
                1,
                4,
            )
            .unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains("invalid or unclassified decomposition children"),
                "{size}/{cx_est}: {error}"
            );
        }
        assert_eq!(
            conn.query_row(
                "SELECT count(*) FROM task_graph_members WHERE graph_id=?1",
                [graph],
                |row| row.get::<_, i64>(0)
            )
            .unwrap(),
            0
        );
        let ids = materialize_terminal_children(
            &mut conn,
            graph,
            1,
            &[child("a", &[]), sized_child("b", "L", 5)],
            1,
            4,
        )
        .unwrap()
        .unwrap();
        assert_eq!(ids.len(), 2);
        let task = crate::tasks::get(&conn, ids[1]).unwrap().unwrap();
        assert!(task.terminal_leaf);
        assert!(crate::tasks::classification_is_dispatchable(
            &task.refs,
            task.review_only,
            task.continue_pr,
            task.terminal_leaf,
        ));
    }

    #[test]
    fn materialize_graph_inherits_the_source_target_branch() {
        let (_dir, mut main_conn) = file_setup();
        main_conn
            .execute("UPDATE tasks SET target_branch='main' WHERE id=1", [])
            .unwrap();
        let main_graph = begin(&mut main_conn);
        let main_children = materialize_graph(
            &mut main_conn,
            main_graph,
            1,
            &[child("one", &[]), child("two", &[])],
            1,
            4,
        )
        .unwrap()
        .unwrap();
        for child_id in main_children {
            assert_eq!(
                main_conn
                    .query_row(
                        "SELECT target_branch FROM tasks WHERE id=?1",
                        [child_id],
                        |row| row.get::<_, Option<String>>(0),
                    )
                    .unwrap()
                    .as_deref(),
                Some("main")
            );
        }

        let (_dir, mut legacy_conn) = file_setup();
        let legacy_graph = begin(&mut legacy_conn);
        let legacy_children = materialize_graph(
            &mut legacy_conn,
            legacy_graph,
            1,
            &[child("one", &[]), child("two", &[])],
            1,
            4,
        )
        .unwrap()
        .unwrap();
        for child_id in legacy_children {
            assert_eq!(
                legacy_conn
                    .query_row(
                        "SELECT target_branch FROM tasks WHERE id=?1",
                        [child_id],
                        |row| row.get::<_, Option<String>>(0),
                    )
                    .unwrap(),
                None
            );
        }
    }

    #[test]
    fn attempt_summaries_are_bounded_by_the_shared_cap() {
        let (_dir, mut conn) = file_setup();
        let graph = begin(&mut conn);
        let at_cap = "s".repeat(ATTEMPT_SUMMARY_MAX_BYTES);
        assert!(record_attempt(
            &mut conn,
            graph,
            "provider",
            "classifier-provider",
            &at_cap,
            5
        )
        .unwrap()
        .is_some());
        let over = "s".repeat(ATTEMPT_SUMMARY_MAX_BYTES + 1);
        assert!(record_attempt(
            &mut conn,
            graph,
            "provider",
            "classifier-provider",
            &over,
            6
        )
        .is_err());
        let stored: String = conn
            .query_row(
                "SELECT summary FROM decomposition_attempts WHERE graph_id=?1 AND reason_code='classifier-provider'",
                [graph],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(stored.len(), ATTEMPT_SUMMARY_MAX_BYTES);
    }

    fn make_reviewable_graph(conn: &mut Connection) -> (i64, Vec<i64>) {
        let graph = begin(conn);
        let ids = materialize_graph(conn, graph, 1, &[child("a", &[]), child("b", &[])], 1, 4)
            .unwrap()
            .unwrap();
        conn.execute(
            "UPDATE tasks SET status='in-review',reviewer='r',assignee='r' WHERE id=?1",
            [ids[0]],
        )
        .unwrap();
        (graph, ids)
    }

    fn add_reviewer_authority(
        conn: &mut Connection,
        task_id: i64,
        agent: &str,
        run_id: &str,
        role: &str,
        now: i64,
    ) -> i64 {
        let agent_run = crate::agent_runs::insert(
            conn, task_id, agent, "reviewer", "model", "high", "codex", now,
        )
        .unwrap();
        crate::capabilities::issue(conn, run_id, task_id, agent, role, now).unwrap();
        agent_run
    }

    fn graph_mutation_state(conn: &Connection, graph: i64, child: i64) -> (String, String, i64) {
        conn.query_row(
            "SELECT d.state,t.status,
                    (SELECT count(*) FROM decomposition_attempts a WHERE a.graph_id=d.id)
             FROM task_decompositions d JOIN tasks t ON t.id=?2 WHERE d.id=?1",
            params![graph, child],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .unwrap()
    }

    const RECOVERY_PR: i64 = 526;
    const ORIGINAL_HEAD: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    const RECOVERY_HEAD: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
    const RECOVERY_MERGE: &str = "cccccccccccccccccccccccccccccccccccccccc";

    struct RecoveryFixture {
        _dir: tempfile::TempDir,
        db_path: std::path::PathBuf,
        conn: Connection,
        graph: i64,
        original: i64,
        recovery: i64,
        dependent: i64,
        siblings: Vec<i64>,
    }

    type RecoveryEvidenceMutation = Box<dyn FnOnce(&mut RecoveryFixture)>;

    #[derive(Debug, PartialEq, Eq)]
    struct DoneRepairState {
        updated_at: i64,
        graph_state: String,
        graph_active: i64,
        source_status: String,
        done_events: i64,
        graph_events: i64,
        attempts: i64,
        refs: String,
    }

    impl RecoveryFixture {
        fn new() -> Self {
            let (dir, mut conn) = file_setup();
            let db_path = dir.path().join("decomposition.db");
            let graph = begin(&mut conn);
            let children = [
                child("one", &[]),
                child("two", &[]),
                child("three", &[]),
                child("failed", &[]),
            ];
            let ids = materialize_graph(&mut conn, graph, 1, &children, 1, 4)
                .unwrap()
                .unwrap();
            let original = ids[3];
            let siblings = ids[..3].to_vec();
            for (ordinal, sibling) in siblings.iter().enumerate() {
                conn.execute(
                    "UPDATE tasks
                     SET status='done',refs=json_object('pr',?2),
                         completion_provenance=?3
                     WHERE id=?1",
                    params![
                        sibling,
                        RECOVERY_PR - 3 + ordinal as i64,
                        crate::tasks::COMPLETION_PROVENANCE_MERGED
                    ],
                )
                .unwrap();
            }
            conn.execute(
                "UPDATE tasks SET status='failed',refs=?2 WHERE id=?1",
                params![
                    original,
                    serde_json::json!({
                        "daemon_parked": true,
                        "daemon_parked_reason": "publication failed",
                        "daemon_publication": {
                            "branch": "daemon/original",
                            "local_sha": ORIGINAL_HEAD,
                            "pr": RECOVERY_PR,
                            "stage": "intent"
                        },
                        "daemon_resume_status": "rework",
                        "pr": RECOVERY_PR
                    })
                    .to_string()
                ],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO pr_targets(task_id,pr_number,head_ref,head_sha,is_fork,resolved_at)
                 VALUES (?1,?2,'daemon/original',?3,0,8)",
                params![original, RECOVERY_PR, ORIGINAL_HEAD],
            )
            .unwrap();

            conn.execute(
                "INSERT INTO tasks(title,status,labels,created_by,created_at,updated_at,refs,
                     review_only,continue_pr)
                 VALUES ('exact continuation','done','[\"type:recovery\"]','owner',9,40,?1,0,?2)",
                params![
                    serde_json::json!({
                        "pr": RECOVERY_PR,
                        "source_task": original,
                        "merge_commit_sha": RECOVERY_MERGE
                    })
                    .to_string(),
                    RECOVERY_PR
                ],
            )
            .unwrap();
            let recovery = conn.last_insert_rowid();
            conn.execute(
                "INSERT INTO pr_targets(task_id,pr_number,head_ref,head_sha,is_fork,resolved_at)
                 VALUES (?1,?2,'daemon/original',?3,0,25)",
                params![recovery, RECOVERY_PR, RECOVERY_HEAD],
            )
            .unwrap();

            conn.execute(
                "INSERT INTO role_assignments(
                     responsibility_key,task_id,pr_number,role,review_stage,complexity,
                     profile_id,provider,runner,model,effort,pool_key,policy_generation,created_at)
                 VALUES (?1,?2,NULL,'worker',NULL,'M','worker','codex','codex','sol','high',
                         'worker','test',9)",
                params![format!("worker:task:{recovery}:revision:1"), recovery],
            )
            .unwrap();
            let worker_assignment = conn.last_insert_rowid();
            conn.execute(
                "INSERT INTO agent_runs(task_id,agent_name,role,model,effort,provider,
                     role_assignment_id,spawned_at,ended_at,end_reason)
                 VALUES (?1,'worker','worker','sol','high','codex',?2,10,20,'completed')",
                params![recovery, worker_assignment],
            )
            .unwrap();
            crate::events::emit(
                &conn,
                "task_in_review",
                &format!("task#{recovery}"),
                "by worker",
                15,
            )
            .unwrap();

            conn.execute(
                "INSERT INTO role_assignments(
                     responsibility_key,task_id,pr_number,role,review_stage,complexity,
                     profile_id,provider,runner,model,effort,pool_key,policy_generation,created_at)
                 VALUES (?1,?2,?3,'reviewer','r1','M','reviewer','codex','codex','sol','high',
                         'reviewer','test',21)",
                params![
                    format!("reviewer:task:{recovery}:r1"),
                    recovery,
                    RECOVERY_PR
                ],
            )
            .unwrap();
            let reviewer_assignment = conn.last_insert_rowid();
            conn.execute(
                "INSERT INTO agent_runs(task_id,agent_name,role,model,effort,provider,
                     role_assignment_id,spawned_at,ended_at,end_reason,review_cap_run_id,
                     review_pr,review_head_sha)
                 VALUES (?1,'reviewer','reviewer','sol','high','codex',?2,21,40,
                         'verdict:approved','review-cap',?3,?4)",
                params![recovery, reviewer_assignment, RECOVERY_PR, RECOVERY_HEAD],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO r2_sampling_decisions(pr_number,head_sha,task_id,required,created_at)
                 VALUES (?1,?2,?3,0,29)",
                params![RECOVERY_PR, RECOVERY_HEAD, recovery],
            )
            .unwrap();
            crate::events::emit(
                &conn,
                "task_merging",
                &format!("task#{recovery}"),
                "by reviewer",
                30,
            )
            .unwrap();
            crate::events::emit(
                &conn,
                "task_done",
                &format!("task#{recovery}"),
                "by system",
                40,
            )
            .unwrap();

            conn.execute(
                "INSERT INTO tasks(title,status,created_by,created_at,updated_at,refs,depends_on)
                 VALUES ('dependent','open','owner',41,41,'{}','[1]')",
                [],
            )
            .unwrap();
            let dependent = conn.last_insert_rowid();

            Self {
                _dir: dir,
                db_path,
                conn,
                graph,
                original,
                recovery,
                dependent,
                siblings,
            }
        }

        fn adoption(&mut self) -> bool {
            adopt_recovery_delivery(&mut self.conn, self.original, self.recovery, 50).unwrap()
        }

        fn set_recovery_merge_commit_sha(&mut self, merge_commit_sha: Option<&str>) {
            match merge_commit_sha {
                Some(merge_commit_sha) => self
                    .conn
                    .execute(
                        "UPDATE tasks SET refs=json_set(refs,'$.merge_commit_sha',?2)
                         WHERE id=?1",
                        params![self.recovery, merge_commit_sha],
                    )
                    .unwrap(),
                None => self
                    .conn
                    .execute(
                        "UPDATE tasks SET refs=json_remove(refs,'$.merge_commit_sha')
                         WHERE id=?1",
                        [self.recovery],
                    )
                    .unwrap(),
            };
        }

        fn make_explicit_eligible(&mut self) {
            self.conn
                .execute(
                    "UPDATE tasks
                     SET completion_provenance=?2,
                         refs=json_remove(refs,'$.source_task')
                     WHERE id=?1",
                    params![self.recovery, crate::tasks::COMPLETION_PROVENANCE_MERGED],
                )
                .unwrap();
            self.conn
                .execute(
                    "UPDATE pr_targets SET resolved_at=20 WHERE task_id=?1",
                    [self.recovery],
                )
                .unwrap();
        }

        fn store_pr_as_canonical_string(&mut self) {
            self.conn
                .execute(
                    "UPDATE tasks
                     SET refs=json_set(refs,'$.pr',CAST(?2 AS TEXT))
                     WHERE id IN (?1,?3)",
                    params![self.original, RECOVERY_PR, self.recovery],
                )
                .unwrap();
        }

        fn make_explicit_repair_candidate(&mut self) {
            self.make_explicit_eligible();
            let blocked_sibling = self.siblings[0];
            self.conn
                .execute(
                    "UPDATE tasks SET status='failed' WHERE id=?1",
                    [blocked_sibling],
                )
                .unwrap();
            self.conn
                .execute(
                    "UPDATE task_decompositions
                     SET state='blocked',active=1,hold_code='generated-child-failed',
                         hold_summary=?2
                     WHERE id=?1",
                    params![
                        self.graph,
                        serde_json::json!({"affected_task": blocked_sibling}).to_string()
                    ],
                )
                .unwrap();
            self.conn
                .execute(
                    "UPDATE tasks
                     SET status='done',assignee=NULL,reviewer=NULL,
                         completion_provenance=?2,refs=?3
                     WHERE id=?1",
                    params![
                        self.original,
                        crate::tasks::COMPLETION_PROVENANCE_MERGED,
                        serde_json::json!({
                            "pr": RECOVERY_PR,
                            "recovery_delivery": {
                                "source_task": self.original,
                                "recovery_task": self.recovery,
                                "pr": RECOVERY_PR,
                                "merged_head_sha": RECOVERY_HEAD,
                                "adopted_at": 50,
                                "authority": "explicit-operator"
                            }
                        })
                        .to_string()
                    ],
                )
                .unwrap();
            crate::events::emit(
                &self.conn,
                "task_done",
                &format!("task#{}", self.original),
                "historical recovery adoption",
                50,
            )
            .unwrap();
            self.conn
                .execute(
                    "UPDATE tasks SET depends_on=?2 WHERE id=?1",
                    params![
                        self.dependent,
                        serde_json::json!([self.original]).to_string()
                    ],
                )
                .unwrap();
        }

        fn done_repair_state(&self) -> DoneRepairState {
            self.conn
                .query_row(
                    "SELECT child.updated_at,graph.state,graph.active,source.status,
                            (SELECT count(*) FROM events
                             WHERE kind='task_done' AND subject='task#' || child.id),
                            (SELECT count(*) FROM events
                             WHERE kind IN ('task_graph_completed','task_graph_unblocked')
                               AND subject='task#' || source.id),
                            (SELECT count(*) FROM decomposition_attempts
                             WHERE graph_id=graph.id AND kind='recovery'),
                            child.refs
                     FROM tasks child
                     JOIN task_graph_members member ON member.task_id=child.id
                     JOIN task_decompositions graph ON graph.id=member.graph_id
                     JOIN tasks source ON source.id=graph.source_task_id
                     WHERE child.id=?1",
                    [self.original],
                    |row| {
                        Ok(DoneRepairState {
                            updated_at: row.get(0)?,
                            graph_state: row.get(1)?,
                            graph_active: row.get(2)?,
                            source_status: row.get(3)?,
                            done_events: row.get(4)?,
                            graph_events: row.get(5)?,
                            attempts: row.get(6)?,
                            refs: row.get(7)?,
                        })
                    },
                )
                .unwrap()
        }

        /// A structured generated-child hold naming the parked original. Under
        /// the current policy a retryable park no longer creates this hold, but
        /// graphs held by earlier daemons (or by a hard failure) still carry it
        /// and explicit recovery must keep resolving them.
        fn block_on_modern_generated_child_failure(&mut self) {
            let summary = serde_json::json!({
                "affected_task": self.original,
                "reason": "daemon-owned publication failed",
            })
            .to_string();
            assert_eq!(
                self.conn
                    .execute(
                        "UPDATE task_decompositions
                         SET state='blocked',hold_code='generated-child-failed',
                             hold_summary=?2,updated_at=45
                         WHERE id=?1 AND state='active' AND active=1",
                        params![self.graph, summary],
                    )
                    .unwrap(),
                1
            );
        }

        fn make_legacy_prepublication_eligible(&mut self) {
            self.make_explicit_eligible();
            let branch = format!("daemon/pivot-sma1-t{}", self.original);
            self.conn
                .execute(
                    "UPDATE tasks
                     SET status='open',assignee=NULL,reviewer=NULL,
                         completion_provenance=NULL,refs=?2
                     WHERE id=?1",
                    params![
                        self.original,
                        serde_json::json!({
                            "daemon_publication": {
                                "branch": branch,
                                "expected_remote_sha": null,
                                "local_sha": ORIGINAL_HEAD,
                                "pr": null,
                                "stage": "intent",
                                "target_branch": null
                            }
                        })
                        .to_string()
                    ],
                )
                .unwrap();
            self.conn
                .execute("DELETE FROM pr_targets WHERE task_id=?1", [self.original])
                .unwrap();
            self.conn
                .execute(
                    "UPDATE tasks SET target_branch='main' WHERE id IN (?1,?2)",
                    params![1, self.recovery],
                )
                .unwrap();
            let summary = format!(
                "generated child task #{} failed: daemon-owned publication failed: daemon push to new branch refs/heads/{} rejected: error: failed to push some refs",
                self.original, branch
            );
            self.conn
                .execute(
                    "UPDATE task_decompositions
                     SET state='blocked',hold_code='generated-child-failed',hold_summary=?2
                     WHERE id=?1",
                    params![self.graph, summary],
                )
                .unwrap();
        }

        fn rewrite_legacy_prepublication_branch(&mut self, branch: &str) {
            self.conn
                .execute(
                    "UPDATE tasks
                     SET refs=json_set(refs,'$.daemon_publication.branch',?2)
                     WHERE id=?1",
                    params![self.original, branch],
                )
                .unwrap();
            let summary = format!(
                "generated child task #{} failed: daemon-owned publication failed: daemon push to new branch refs/heads/{} rejected: error: failed to push some refs",
                self.original, branch
            );
            self.conn
                .execute(
                    "UPDATE task_decompositions SET hold_summary=?2 WHERE id=?1",
                    params![self.graph, summary],
                )
                .unwrap();
        }

        fn rewrite_legacy_prepublication_local_sha(&mut self, local_sha: &str) {
            self.conn
                .execute(
                    "UPDATE tasks
                     SET refs=json_set(refs,'$.daemon_publication.local_sha',?2)
                     WHERE id=?1",
                    params![self.original, local_sha],
                )
                .unwrap();
        }

        fn add_final_worker_run(&mut self, end_reason: &str, ended_at: i64) {
            self.add_final_worker_run_at(end_reason, 21, ended_at);
        }

        fn add_final_worker_run_at(&mut self, end_reason: &str, spawned_at: i64, ended_at: i64) {
            let assignment: i64 = self
                .conn
                .query_row(
                    "SELECT id FROM role_assignments
                     WHERE task_id=?1 AND role='worker' AND pr_number IS NULL",
                    [self.recovery],
                    |row| row.get(0),
                )
                .unwrap();
            self.conn
                .execute(
                    "INSERT INTO agent_runs(task_id,agent_name,role,model,effort,provider,
                         role_assignment_id,spawned_at,ended_at,end_reason)
                     VALUES (?1,'worker','worker','sol','high','codex',?2,?3,?4,?5)",
                    params![self.recovery, assignment, spawned_at, ended_at, end_reason],
                )
                .unwrap();
        }

        fn set_final_target_resolution(&mut self, resolved_at: i64) {
            self.conn
                .execute(
                    "UPDATE pr_targets SET resolved_at=?2 WHERE task_id=?1",
                    params![self.recovery, resolved_at],
                )
                .unwrap();
            self.conn
                .execute(
                    "UPDATE agent_runs SET spawned_at=?2
                     WHERE task_id=?1 AND role='reviewer'",
                    params![self.recovery, resolved_at],
                )
                .unwrap();
        }

        fn set_worker_handoff(&mut self, ts: i64) {
            self.conn
                .execute(
                    "UPDATE events SET ts=?2
                     WHERE subject='task#' || ?1 AND kind='task_in_review'",
                    params![self.recovery, ts],
                )
                .unwrap();
        }

        fn make_graceful_worker_handoff(&mut self, end_reason: &str, ended_at: i64) {
            self.set_final_target_resolution(25);
            self.add_final_worker_run_at(end_reason, 21, ended_at);
            self.set_worker_handoff(22);
        }

        fn explicit_adoption(&mut self, now: i64) -> bool {
            adopt_explicit_recovery_delivery(
                &mut self.conn,
                &ExplicitRecoveryAdoption {
                    original_child_id: self.original,
                    recovery_task_id: self.recovery,
                    authorized_by: "operator",
                    now,
                },
            )
            .unwrap()
        }
    }

    #[test]
    fn planning_and_materialization_are_atomic_and_single_use() {
        let mut conn = setup();
        let graph = begin(&mut conn);
        assert!(begin_planning(
            &mut conn,
            &BeginPlanning {
                max_active_graphs: 1,
                source_task_id: 1,
                expected_revision: 1,
                provider: "codex",
                model: "sol",
                frozen_base_sha: "abc",
                now: 3,
            }
        )
        .unwrap()
        .is_none());
        let ids = materialize_graph(
            &mut conn,
            graph,
            1,
            &[child("a", &[]), child("b", &["a"])],
            1,
            4,
        )
        .unwrap()
        .unwrap();
        assert_eq!(ids.len(), 2);
        assert!(materialize_graph(
            &mut conn,
            graph,
            1,
            &[child("c", &[]), child("d", &[])],
            1,
            5
        )
        .unwrap()
        .is_none());
        let source: String = conn
            .query_row("SELECT status FROM tasks WHERE id=1", [], |r| r.get(0))
            .unwrap();
        assert_eq!(source, "decomposed");
        let deps: String = conn
            .query_row("SELECT depends_on FROM tasks WHERE id=?1", [ids[1]], |r| {
                r.get(0)
            })
            .unwrap();
        assert_eq!(
            serde_json::from_str::<Vec<i64>>(&deps).unwrap(),
            vec![ids[0]]
        );
    }

    #[test]
    fn frozen_sha_is_bound_only_at_drain_to_planning_handoff() {
        let mut conn = setup();
        let graph = begin_planning(
            &mut conn,
            &BeginPlanning {
                max_active_graphs: 1,
                source_task_id: 1,
                expected_revision: 1,
                provider: "codex",
                model: "sol",
                frozen_base_sha: "must-not-be-stored",
                now: 2,
            },
        )
        .unwrap()
        .unwrap();
        let initially_bound: Option<String> = conn
            .query_row(
                "SELECT frozen_base_sha FROM task_decompositions WHERE id=?1",
                [graph],
                |row| row.get(0),
            )
            .unwrap();
        assert!(initially_bound.is_none());
        set_frozen_phase(&mut conn, graph, "freeze-requested", "draining", None, 3).unwrap();
        let drained_head = "0123456789abcdef0123456789abcdef01234567";
        assert!(bind_frozen_base_and_enter_planning(&mut conn, graph, drained_head, 4).unwrap());
        assert!(!bind_frozen_base_and_enter_planning(&mut conn, graph, drained_head, 5).unwrap());
        let stored: (String, String) = conn
            .query_row(
                "SELECT state,frozen_base_sha FROM task_decompositions WHERE id=?1",
                [graph],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!(stored, ("planning".into(), drained_head.into()));
    }

    #[test]
    fn bind_enters_planning_while_unrelated_work_is_started() {
        let mut conn = setup();
        // Unrelated started work in every non-terminal started status. There
        // is no drain precondition, so none of it holds the bind.
        for status in ["working", "in-review", "rework", "merging"] {
            conn.execute(
                "INSERT INTO tasks(title,status,created_by,created_at,updated_at)
                 VALUES ('other',?1,'owner',1,1)",
                [status],
            )
            .unwrap();
        }
        let graph = begin_planning(
            &mut conn,
            &BeginPlanning {
                max_active_graphs: 1,
                source_task_id: 1,
                expected_revision: 1,
                provider: "codex",
                model: "sol",
                frozen_base_sha: "unused",
                now: 2,
            },
        )
        .unwrap()
        .unwrap();
        let sha = "0123456789abcdef0123456789abcdef01234567";
        // The state guard still holds: bind only from `draining`.
        assert!(!bind_frozen_base_and_enter_planning(&mut conn, graph, sha, 3).unwrap());
        // SHA validation still holds.
        assert!(matches!(
            bind_frozen_base_and_enter_planning(&mut conn, graph, "not-a-sha", 3),
            Err(QuorumError::Usage(_))
        ));
        set_frozen_phase(&mut conn, graph, "freeze-requested", "draining", None, 3).unwrap();
        assert!(bind_frozen_base_and_enter_planning(&mut conn, graph, sha, 4).unwrap());
        let stored: (String, String) = conn
            .query_row(
                "SELECT state,frozen_base_sha FROM task_decompositions WHERE id=?1",
                [graph],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!(stored, ("planning".into(), sha.into()));
        let started: i64 = conn
            .query_row(
                "SELECT count(*) FROM tasks
                 WHERE status IN ('working','in-review','rework','merging')",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(started, 4, "unrelated work kept running");
    }

    #[test]
    fn source_revision_drift_during_no_drain_planning_rejects_the_plan() {
        let mut conn = setup();
        conn.execute(
            "INSERT INTO tasks(title,status,created_by,created_at,updated_at)
             VALUES ('other','in-review','owner',1,1)",
            [],
        )
        .unwrap();
        let graph = begin_planning(
            &mut conn,
            &BeginPlanning {
                max_active_graphs: 1,
                source_task_id: 1,
                expected_revision: 1,
                provider: "codex",
                model: "sol",
                frozen_base_sha: "unused",
                now: 2,
            },
        )
        .unwrap()
        .unwrap();
        set_frozen_phase(&mut conn, graph, "freeze-requested", "draining", None, 3).unwrap();
        let sha = "0123456789abcdef0123456789abcdef01234567";
        assert!(bind_frozen_base_and_enter_planning(&mut conn, graph, sha, 4).unwrap());
        assert!(
            issue_planner_run(&mut conn, graph, 1, "run-a", "decomposition-planner-1", 5).unwrap()
        );
        assert!(crate::capabilities::resolve_planner_context(&conn, "run-a").is_ok());

        // An accepted edit of the source mid-planning drifts its revision.
        let edited = crate::tasks::update(
            &mut conn,
            "owner",
            1,
            &crate::tasks::TaskUpdate {
                body: Some("clarified"),
                expected_revision: Some(1),
                ..Default::default()
            },
            6,
        )
        .unwrap();
        assert_eq!((edited.status.as_str(), edited.revision), ("open", 2));

        // The planning attempt bound to the old revision can no longer submit
        // or be accepted.
        assert!(crate::capabilities::resolve_planner_context(&conn, "run-a").is_err());
        assert!(!matches!(
            accept_proposal(&mut conn, graph, "[]", 7),
            Ok(true)
        ));
        let graphs: i64 = conn
            .query_row("SELECT count(*) FROM task_decompositions", [], |r| r.get(0))
            .unwrap();
        assert_eq!(graphs, 0);
    }

    #[test]
    fn concurrent_retry_and_bind_both_commit_without_a_drain() {
        use std::sync::{Arc, Barrier};
        for iteration in 0..32 {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join(format!("retry-bind-{iteration}.db"));
            let mut conn = crate::db::open(&path).unwrap();
            // Source: sits in planning under the freeze.
            let source = crate::tasks::create(
                &mut conn, "owner", "src", None, 1, None, None, None, None, 1,
            )
            .unwrap();
            // Parked continuation: `failed` with daemon_parked=1, resume=in-review.
            let parked = crate::tasks::create(
                &mut conn, "owner", "parked", None, 1, None, None, None, None, 1,
            )
            .unwrap();
            conn.execute(
                "UPDATE tasks SET status='failed',refs=json_set(
                    json_object(
                        'cx_est',2,'cx_size','S','cx_ready',true,
                        'cx_not_ready_reason',NULL,'cx_by','test:v2'
                    ),
                    '$.daemon_parked', json('true'),
                    '$.daemon_parked_reason','test',
                    '$.daemon_resume_status','in-review'
                 ) WHERE id=?1",
                [parked],
            )
            .unwrap();
            let graph = begin_planning(
                &mut conn,
                &BeginPlanning {
                    max_active_graphs: 1,
                    source_task_id: source,
                    expected_revision: 1,
                    provider: "codex",
                    model: "sol",
                    frozen_base_sha: "unused",
                    now: 2,
                },
            )
            .unwrap()
            .unwrap();
            set_frozen_phase(&mut conn, graph, "freeze-requested", "draining", None, 3).unwrap();
            drop(conn);

            let barrier = Arc::new(Barrier::new(2));

            let retry_path = path.clone();
            let retry_barrier = Arc::clone(&barrier);
            let retry = std::thread::spawn(move || {
                let mut conn = crate::db::open(&retry_path).unwrap();
                retry_barrier.wait();
                crate::tasks::retry_parked(&mut conn, parked, "operator", true, 4)
            });

            let bind_path = path.clone();
            let bind_barrier = Arc::clone(&barrier);
            let bind = std::thread::spawn(move || {
                let mut conn = crate::db::open(&bind_path).unwrap();
                bind_barrier.wait();
                let sha = "0123456789abcdef0123456789abcdef01234567";
                bind_frozen_base_and_enter_planning(&mut conn, graph, sha, 4).unwrap()
            });

            let retry_result = retry.join().unwrap();
            let bind_result = bind.join().unwrap();

            // The freeze guards only its own source, so retry of this
            // unrelated parked task restores it regardless of scheduling
            // (owner decision 2026-11-09). There is no drain precondition, so
            // both writers serialize under BEGIN IMMEDIATE and both commit in
            // either order: the restored in-review task never holds the bind.
            let restored = retry_result
                .unwrap()
                .unwrap_or_else(|| panic!("iteration {iteration}: unrelated retry refused"));
            assert_eq!(restored.status, "in-review", "iteration {iteration}");
            assert!(bind_result, "iteration {iteration}: bind waited on a drain");
            let conn = crate::db::open(&path).unwrap();
            let (state, base): (String, Option<String>) = conn
                .query_row(
                    "SELECT state,frozen_base_sha FROM task_decompositions WHERE id=?1",
                    [graph],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .unwrap();
            assert_eq!(state, "planning", "iteration {iteration}");
            assert_eq!(
                base.as_deref(),
                Some("0123456789abcdef0123456789abcdef01234567"),
                "iteration {iteration}"
            );
            let errors: i64 = conn
                .query_row("SELECT count(*) FROM errors", [], |r| r.get(0))
                .unwrap();
            assert_eq!(errors, 0, "iteration {iteration}");
        }
    }

    #[test]
    fn concurrent_sources_have_one_freeze_winner() {
        use std::sync::{Arc, Barrier};

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("quorum.db");
        let conn = crate::db::open(&path).unwrap();
        conn.execute_batch(
            "INSERT INTO tasks(title,status,created_by,created_at,updated_at)
                 VALUES ('one','open','owner',1,1);
             INSERT INTO tasks(title,status,created_by,created_at,updated_at)
                 VALUES ('two','open','owner',1,1);",
        )
        .unwrap();
        drop(conn);
        let barrier = Arc::new(Barrier::new(2));
        let handles: Vec<_> = (1..=2)
            .map(|source_task_id| {
                let path = path.clone();
                let barrier = Arc::clone(&barrier);
                std::thread::spawn(move || {
                    let mut conn = crate::db::open(&path).unwrap();
                    barrier.wait();
                    begin_planning(
                        &mut conn,
                        &BeginPlanning {
                            max_active_graphs: 1,
                            source_task_id,
                            expected_revision: 1,
                            provider: "codex",
                            model: "sol",
                            frozen_base_sha: "abc",
                            now: 2,
                        },
                    )
                    .unwrap()
                    .is_some()
                })
            })
            .collect();
        let wins = handles
            .into_iter()
            .map(|handle| usize::from(handle.join().unwrap()))
            .sum::<usize>();
        assert_eq!(wins, 1);
        let conn = crate::db::open(&path).unwrap();
        let freezes: i64 = conn
            .query_row(
                "SELECT count(*) FROM task_decompositions WHERE freeze_active=1",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(freezes, 1);
    }

    #[test]
    fn concurrent_reviewer_reservation_and_planning_freeze_have_one_authority() {
        use std::sync::{Arc, Barrier};
        for iteration in 0..32 {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join(format!("review-freeze-{iteration}.db"));
            let mut conn = crate::db::open(&path).unwrap();
            let source = crate::tasks::create(
                &mut conn, "owner", "large", None, 1, None, None, None, None, 1,
            )
            .unwrap();
            let review = crate::tasks::create(
                &mut conn, "owner", "review", None, 1, None, None, None, None, 1,
            )
            .unwrap();
            conn.execute(
                "UPDATE tasks SET status='in-review',refs=json_object(
                    'cx_est',2,'cx_size','S','cx_ready',true,
                    'cx_not_ready_reason',NULL,'cx_by','test:v2') WHERE id=?1",
                [review],
            )
            .unwrap();
            drop(conn);
            let barrier = Arc::new(Barrier::new(2));
            let reserve_path = path.clone();
            let reserve_barrier = Arc::clone(&barrier);
            let reserve = std::thread::spawn(move || {
                let mut conn = crate::db::open(&reserve_path).unwrap();
                reserve_barrier.wait();
                crate::tasks::reserve_reviewer_provision(&mut conn, review, "review-token", "r1", 2)
                    .unwrap()
            });
            let plan_path = path.clone();
            let plan_barrier = Arc::clone(&barrier);
            let plan = std::thread::spawn(move || {
                let mut conn = crate::db::open(&plan_path).unwrap();
                plan_barrier.wait();
                begin_planning(
                    &mut conn,
                    &BeginPlanning {
                        max_active_graphs: 1,
                        source_task_id: source,
                        expected_revision: 1,
                        provider: "codex",
                        model: "sol",
                        frozen_base_sha: "abc",
                        now: 2,
                    },
                )
                .unwrap()
                .is_some()
            });
            let reserved = reserve.join().unwrap();
            let planned = plan.join().unwrap();
            assert_ne!(reserved, planned);
            if reserved {
                let mut conn = crate::db::open(&path).unwrap();
                assert!(crate::tasks::release_reviewer_provision(
                    &mut conn,
                    review,
                    "review-token"
                )
                .unwrap());
                assert!(begin_planning(
                    &mut conn,
                    &BeginPlanning {
                        max_active_graphs: 1,
                        source_task_id: source,
                        expected_revision: 1,
                        provider: "codex",
                        model: "sol",
                        frozen_base_sha: "abc",
                        now: 3,
                    },
                )
                .unwrap()
                .is_some());
            }
        }
    }

    #[test]
    fn invalid_cycle_creates_nothing() {
        let mut conn = setup();
        let graph = begin(&mut conn);
        assert!(materialize_graph(
            &mut conn,
            graph,
            1,
            &[child("a", &["b"]), child("b", &["a"])],
            1,
            4
        )
        .is_err());
        let count: i64 = conn
            .query_row("SELECT count(*) FROM task_graph_members", [], |r| r.get(0))
            .unwrap();
        assert_eq!(count, 0);
    }

    #[test]
    fn materialization_rejects_dependency_outside_source_and_rolls_back() {
        let mut conn = setup();
        conn.execute(
            "INSERT INTO tasks(title,status,created_by,created_at,updated_at)
             VALUES ('unrelated','done','owner',1,1)",
            [],
        )
        .unwrap();
        let graph = begin(&mut conn);
        let mut first = child("a", &[]);
        first.source_dependency_ids = vec![2];

        assert!(materialize_graph(&mut conn, graph, 1, &[first, child("b", &[])], 1, 4).is_err());
        let children: i64 = conn
            .query_row("SELECT count(*) FROM task_graph_members", [], |r| r.get(0))
            .unwrap();
        let tasks: i64 = conn
            .query_row("SELECT count(*) FROM tasks", [], |r| r.get(0))
            .unwrap();
        assert_eq!(children, 0);
        assert_eq!(tasks, 2);
    }

    #[test]
    fn materialization_accepts_done_source_dependency() {
        let mut conn = setup();
        conn.execute(
            "INSERT INTO tasks(title,status,created_by,created_at,updated_at)
             VALUES ('prerequisite','done','owner',1,1)",
            [],
        )
        .unwrap();
        conn.execute("UPDATE tasks SET depends_on='[2]' WHERE id=1", [])
            .unwrap();
        let graph = begin(&mut conn);
        let mut first = child("a", &[]);
        first.source_dependency_ids = vec![2];

        let ids = materialize_graph(&mut conn, graph, 1, &[first, child("b", &[])], 1, 4)
            .unwrap()
            .unwrap();
        let dependencies: String = conn
            .query_row("SELECT depends_on FROM tasks WHERE id=?1", [ids[0]], |r| {
                r.get(0)
            })
            .unwrap();
        assert_eq!(dependencies, "[2]");
    }

    #[test]
    fn materialization_rejects_unfinished_source_dependency() {
        let mut conn = setup();
        conn.execute(
            "INSERT INTO tasks(title,status,created_by,created_at,updated_at)
             VALUES ('prerequisite','open','owner',1,1)",
            [],
        )
        .unwrap();
        conn.execute("UPDATE tasks SET depends_on='[2]' WHERE id=1", [])
            .unwrap();
        let graph = begin(&mut conn);
        let mut first = child("a", &[]);
        first.source_dependency_ids = vec![2];

        assert!(materialize_graph(&mut conn, graph, 1, &[first, child("b", &[])], 1, 4).is_err());
        let children: i64 = conn
            .query_row("SELECT count(*) FROM task_graph_members", [], |r| r.get(0))
            .unwrap();
        assert_eq!(children, 0);
    }

    #[test]
    fn blocker_does_not_consume_retry_budgets() {
        let mut conn = setup();
        let graph = begin(&mut conn);
        assert_eq!(
            record_attempt(
                &mut conn,
                graph,
                "blocker",
                "scope",
                "owner decision required",
                4
            )
            .unwrap(),
            Some(1)
        );
        let state: (String,i64,i64,i64) = conn.query_row(
            "SELECT state,freeze_active,proposal_attempts,provider_failures FROM task_decompositions WHERE id=?1",
            [graph], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?))).unwrap();
        assert_eq!(state, ("held".into(), 0, 0, 0));
    }

    fn planner_blocker_events(conn: &Connection, source: i64) -> Vec<String> {
        let mut stmt = conn
            .prepare("SELECT body FROM events WHERE kind=?1 AND subject=?2 ORDER BY seq")
            .unwrap();
        stmt.query_map(
            params![PLANNER_BLOCKER_HOLD_EVENT, format!("task#{source}")],
            |r| r.get(0),
        )
        .unwrap()
        .collect::<rusqlite::Result<Vec<String>>>()
        .unwrap()
    }

    #[test]
    fn planner_blocker_hold_logs_one_bounded_event_and_surfaces_in_task_get() {
        let mut conn = setup();
        let graph = begin(&mut conn);
        assert!(crate::tasks::get_with_notes(&conn, 1)
            .unwrap()
            .unwrap()
            .planner_hold
            .is_none());
        // Multi-byte summary exactly at the cap: the prefixed event body must
        // be truncated on a char boundary and stay within the shared bound.
        let summary = format!("{}\0", "é".repeat((ATTEMPT_SUMMARY_MAX_BYTES - 1) / 2));
        assert!(summary.len() <= ATTEMPT_SUMMARY_MAX_BYTES);
        assert_eq!(
            record_attempt(
                &mut conn,
                graph,
                "blocker",
                "external_constraint",
                &summary,
                4
            )
            .unwrap(),
            Some(1)
        );
        let events = planner_blocker_events(&conn, 1);
        assert_eq!(events.len(), 1, "exactly one hold event");
        let body = &events[0];
        assert!(body.starts_with("planner blocker external_constraint: éé"));
        assert!(body.len() <= ATTEMPT_SUMMARY_MAX_BYTES, "{}", body.len());
        assert!(!body.contains('\0'));
        let state: (String, String) = conn
            .query_row(
                "SELECT d.state,t.status FROM task_decompositions d
                 JOIN tasks t ON t.id=d.source_task_id WHERE d.id=?1",
                [graph],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!(state.0, "held");
        let hold = crate::tasks::get_with_notes(&conn, 1)
            .unwrap()
            .unwrap()
            .planner_hold
            .expect("planner hold surfaced");
        assert_eq!(hold.graph_id, graph);
        assert_eq!(hold.category, "external_constraint");
        assert_eq!(hold.summary, summary);
        // A replay against the held graph is a clean loss and logs nothing.
        assert_eq!(
            record_attempt(&mut conn, graph, "blocker", "external_constraint", "x", 5).unwrap(),
            None
        );
        assert_eq!(planner_blocker_events(&conn, 1).len(), 1);
    }

    #[test]
    fn exhaustion_hold_is_not_reported_as_planner_blocker() {
        let mut conn = setup();
        let graph = begin(&mut conn);
        for now in [4, 5] {
            record_attempt(
                &mut conn,
                graph,
                "provider",
                "planner-provider",
                "boom",
                now,
            )
            .unwrap();
        }
        let code: String = conn
            .query_row(
                "SELECT hold_code FROM task_decompositions WHERE id=?1 AND state='held'",
                [graph],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(code, "provider-attempts-exhausted");
        assert!(planner_blocker_events(&conn, 1).is_empty());
        assert!(crate::tasks::get_with_notes(&conn, 1)
            .unwrap()
            .unwrap()
            .planner_hold
            .is_none());
    }

    fn accepted_columns(conn: &Connection, graph: i64) -> (String, Option<String>, Option<String>) {
        conn.query_row(
            "SELECT state,accepted_proposal_json,accepted_classifications_json
             FROM task_decompositions WHERE id=?1",
            [graph],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .unwrap()
    }

    fn planning_graph(conn: &mut Connection) -> i64 {
        let graph = begin_planning(
            conn,
            &BeginPlanning {
                max_active_graphs: 1,
                source_task_id: 1,
                expected_revision: 1,
                provider: "codex",
                model: "sol",
                frozen_base_sha: "abc",
                now: 2,
            },
        )
        .unwrap()
        .unwrap();
        assert!(set_frozen_phase(conn, graph, "freeze-requested", "planning", None, 2).unwrap());
        graph
    }

    /// The lifecycle order is planning -> preclassifying (classifier) ->
    /// validating (Arbiter): an accepted proposal never reaches the Arbiter
    /// phase until its classification is durably accepted, and the
    /// classification is discarded with the proposal it belongs to.
    #[test]
    fn accepted_proposal_is_classified_before_it_reaches_the_arbiter_phase() {
        let mut conn = setup();
        let graph = planning_graph(&mut conn);

        assert!(accept_proposal(&mut conn, graph, "[]", 3).unwrap());
        assert_eq!(
            accepted_columns(&conn, graph),
            ("preclassifying".into(), Some("[]".into()), None)
        );
        assert!(
            !accept_proposal(&mut conn, graph, "[]", 4).unwrap(),
            "a proposal is accepted from planning only"
        );

        assert!(accept_classifications(&mut conn, graph, r#"{"tasks":[]}"#, 5).unwrap());
        assert_eq!(
            accepted_columns(&conn, graph),
            (
                "validating".into(),
                Some("[]".into()),
                Some(r#"{"tasks":[]}"#.into())
            )
        );
        assert!(
            !accept_classifications(&mut conn, graph, "[]", 6).unwrap(),
            "the guarded classification write is keyed on preclassifying"
        );
        assert_eq!(
            accepted_columns(&conn, graph).2.as_deref(),
            Some(r#"{"tasks":[]}"#),
            "a second classification cannot replace the reviewed one"
        );

        assert!(reject_frozen_proposal(
            &mut conn,
            graph,
            "validating",
            "arbiter-changes",
            "blocking finding",
            AttemptEligibility::structural(),
            None,
            1,
            7
        )
        .unwrap());
        assert_eq!(
            accepted_columns(&conn, graph),
            ("planning".into(), None, None),
            "an Arbiter rejection discards the proposal and its classification"
        );

        // The next proposal must be classified again before any Arbiter run.
        conn.execute(
            "UPDATE task_decompositions SET accepted_classifications_json='stale' WHERE id=?1",
            [graph],
        )
        .unwrap();
        assert!(accept_proposal(&mut conn, graph, "[1]", 8).unwrap());
        assert_eq!(
            accepted_columns(&conn, graph),
            ("preclassifying".into(), Some("[1]".into()), None),
            "a stale classification never carries into a new proposal"
        );
    }

    #[test]
    fn classification_acceptance_requires_a_durable_proposal() {
        let mut conn = setup();
        let graph = planning_graph(&mut conn);
        assert!(set_frozen_phase(&mut conn, graph, "planning", "preclassifying", None, 3).unwrap());
        assert!(
            !accept_classifications(&mut conn, graph, "[]", 4).unwrap(),
            "preclassifying without an accepted proposal has nothing to classify"
        );
        assert_eq!(
            accepted_columns(&conn, graph),
            ("preclassifying".into(), None, None)
        );
        assert!(accept_classifications(&mut conn, graph, "", 5).is_err());
        assert!(accept_classifications(&mut conn, graph, "not json", 5).is_err());
    }

    #[test]
    fn classifier_rejection_from_preclassifying_never_reaches_validating() {
        let mut conn = setup();
        let graph = planning_graph(&mut conn);
        assert!(accept_proposal(&mut conn, graph, "[]", 3).unwrap());
        assert!(reject_frozen_proposal(
            &mut conn,
            graph,
            "preclassifying",
            "child-preclassification",
            "child a rejected by preclassification: size L",
            AttemptEligibility::structural(),
            None,
            1,
            4
        )
        .unwrap());
        assert_eq!(
            accepted_columns(&conn, graph),
            ("planning".into(), None, None)
        );
        assert!(
            !accept_classifications(&mut conn, graph, "[]", 5).unwrap(),
            "a rejected proposal cannot be advanced into the Arbiter phase"
        );
        assert_eq!(accepted_columns(&conn, graph).0, "planning");
    }

    /// Size-only rejections persist an eligible=1 row with the fewest-L
    /// rank fields; structural/DAG/provider/invalid-JSON rejections persist
    /// eligible=0 with NULL rank fields.
    #[test]
    fn proposal_rejection_persists_per_attempt_eligibility_and_rank() {
        let mut conn = setup();
        let graph = planning_graph(&mut conn);
        conn.execute(
            "UPDATE task_decompositions SET planner_session_id='run-1' WHERE id=?1",
            [graph],
        )
        .unwrap();
        assert!(accept_proposal(&mut conn, graph, "[]", 3).unwrap());

        let eligible = AttemptEligibility {
            eligible: true,
            oversized_count: Some(2),
            max_oversized_cx: Some(4),
            total_children: Some(3),
        };
        assert!(reject_frozen_proposal(
            &mut conn,
            graph,
            "preclassifying",
            "child-preclassification",
            "two L/cx=4 children",
            eligible,
            None,
            1,
            4
        )
        .unwrap());

        let row: (i64, Option<i64>, Option<i64>, Option<i64>, Option<String>) = conn
            .query_row(
                "SELECT eligible,oversized_count,max_oversized_cx,total_children,submission_id
                 FROM decomposition_attempts
                 WHERE graph_id=?1 AND kind='proposal'
                 ORDER BY ordinal DESC LIMIT 1",
                [graph],
                |row| {
                    Ok((
                        row.get(0)?,
                        row.get(1)?,
                        row.get(2)?,
                        row.get(3)?,
                        row.get(4)?,
                    ))
                },
            )
            .unwrap();
        assert_eq!(row, (1, Some(2), Some(4), Some(3), Some("run-1".into())));

        // A structural rejection on the next attempt persists eligible=0 with
        // NULL rank fields (no plan context was known at rejection time).
        assert!(accept_proposal(&mut conn, graph, "[]", 5).unwrap());
        assert!(reject_frozen_proposal(
            &mut conn,
            graph,
            "preclassifying",
            "child-preclassification",
            "invalid classification pairing",
            AttemptEligibility::structural(),
            None,
            1,
            6
        )
        .unwrap());
        let row: (i64, Option<i64>, Option<i64>, Option<i64>) = conn
            .query_row(
                "SELECT eligible,oversized_count,max_oversized_cx,total_children
                 FROM decomposition_attempts
                 WHERE graph_id=?1 AND kind='proposal'
                 ORDER BY ordinal DESC LIMIT 1",
                [graph],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )
            .unwrap();
        assert_eq!(row, (0, None, None, None));
    }

    fn sized_snapshot_child(key: &str, size: &str, cx_est: i64) -> PlannedChild {
        PlannedChild {
            local_key: key.into(),
            title: format!("child {key}"),
            body: format!("deliver {key}"),
            labels: Some("[\"type:implementation\",\"generated:decomposition\"]".into()),
            classification_refs: format!(
                r#"{{"cx_est":{cx_est},"cx_size":"{size}","cx_ready":true,"cx_not_ready_reason":null,"cx_by":"test:v2"}}"#
            ),
            prerequisite_keys: vec![],
            source_dependency_ids: vec![],
        }
    }

    /// The task #230 primary happy-path: N size-only L/cx=4 rejections
    /// (`N = MAX_PROPOSAL_ATTEMPTS`) exhaust the proposal budget, so the
    /// exhaustion transition materializes the current attempt's stored
    /// snapshot as terminal leaves instead of parking the graph. Assert state
    /// (rows/status), NOT log lines.
    #[test]
    fn exhaustion_materializes_best_attempt_when_at_least_one_is_eligible() {
        let (_dir, mut conn) = file_setup();
        let graph = begin(&mut conn);

        let make_snapshot = || {
            vec![
                sized_snapshot_child("a", "L", 4),
                sized_snapshot_child("b", "L", 4),
                sized_snapshot_child("c", "L", 4),
            ]
        };
        let eligibility = AttemptEligibility {
            eligible: true,
            oversized_count: Some(3),
            max_oversized_cx: Some(4),
            total_children: Some(3),
        };

        for ordinal in 1..=MAX_PROPOSAL_ATTEMPTS {
            let phase = if ordinal == 1 {
                "preclassifying"
            } else {
                assert!(set_frozen_phase(
                    &mut conn,
                    graph,
                    "planning",
                    "validating",
                    None,
                    100 + ordinal,
                )
                .unwrap());
                "validating"
            };
            conn.execute(
                "UPDATE task_decompositions SET accepted_proposal_json='[]' WHERE id=?1",
                [graph],
            )
            .unwrap();
            let snapshot = make_snapshot();
            assert!(reject_frozen_proposal(
                &mut conn,
                graph,
                phase,
                "child-preclassification",
                "size-only rejection",
                eligibility,
                Some(&snapshot),
                1,
                200 + ordinal
            )
            .unwrap());
        }

        // Graph is not held/failed; it is active with terminal-leaf children.
        let state: (String, i64, String) = conn
            .query_row(
                "SELECT d.state,d.active,t.status
                 FROM task_decompositions d JOIN tasks t ON t.id=d.source_task_id
                 WHERE d.id=?1",
                [graph],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .unwrap();
        assert_eq!(state, ("active".into(), 1, "decomposed".into()));
        let (child_count, terminal_leaf_count): (i64, i64) = conn
            .query_row(
                "SELECT count(*),
                        (SELECT count(*) FROM tasks t
                         JOIN task_graph_members m ON m.task_id=t.id
                         WHERE m.graph_id=?1 AND m.active=1 AND t.terminal_leaf=1)
                 FROM task_graph_members WHERE graph_id=?1 AND active=1",
                [graph],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!((child_count, terminal_leaf_count), (3, 3));

        // The audit event exists so `quorum log` carries the fallback.
        let audit_count: i64 = conn
            .query_row(
                "SELECT count(*) FROM events
                 WHERE kind=?1 AND subject='task#1' AND body LIKE '%size-relaxed%'",
                [TERMINAL_LEAF_FALLBACK_EVENT],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(audit_count, 1);
        // The owner-scoped alert message surfaces the fallback in
        // `quorum status` ALERTS and the dashboard's `needs_attention` pane;
        // it must appear in the same rejection transaction as the event.
        let (alert_count, alert_body, alert_refs): (i64, String, Option<String>) = conn
            .query_row(
                "SELECT count(*),MAX(body),MAX(refs) FROM messages
                 WHERE kind='alert' AND recipient='owner' AND refs='task#1'",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .unwrap();
        assert_eq!(alert_count, 1);
        assert!(alert_body.contains("terminal-leaf fallback"));
        assert_eq!(alert_refs.as_deref(), Some("task#1"));
    }

    /// Rank correctness: given attempts with distinct scores, the fallback
    /// materializes the one with the lowest `(oversized_count,
    /// max_oversized_cx, total_children)`. The current attempt is worst; a
    /// prior best-scoring attempt wins.
    #[test]
    fn exhaustion_picks_the_lowest_score_across_attempts() {
        let (_dir, mut conn) = file_setup();
        let graph = begin(&mut conn);

        // Attempt 1: oversized_count=1 (best). Snapshot has one L, one M.
        conn.execute(
            "UPDATE task_decompositions SET accepted_proposal_json='[]' WHERE id=?1",
            [graph],
        )
        .unwrap();
        let best = vec![
            sized_snapshot_child("best-a", "M", 2),
            sized_snapshot_child("best-b", "L", 4),
        ];
        assert!(reject_frozen_proposal(
            &mut conn,
            graph,
            "preclassifying",
            "child-preclassification",
            "one L",
            AttemptEligibility {
                eligible: true,
                oversized_count: Some(1),
                max_oversized_cx: Some(4),
                total_children: Some(2),
            },
            Some(&best),
            1,
            10
        )
        .unwrap());

        // Attempt 2: oversized_count=2 (worst). Snapshot has two Ls with
        // max_oversized_cx=5 so a rank-tie mutation would flip it.
        assert!(set_frozen_phase(&mut conn, graph, "planning", "validating", None, 20).unwrap());
        conn.execute(
            "UPDATE task_decompositions SET accepted_proposal_json='[]' WHERE id=?1",
            [graph],
        )
        .unwrap();
        let worst = vec![
            sized_snapshot_child("worst-a", "L", 5),
            sized_snapshot_child("worst-b", "L", 5),
        ];
        assert!(reject_frozen_proposal(
            &mut conn,
            graph,
            "validating",
            "child-preclassification",
            "two Ls",
            AttemptEligibility {
                eligible: true,
                oversized_count: Some(2),
                max_oversized_cx: Some(5),
                total_children: Some(2),
            },
            Some(&worst),
            1,
            21
        )
        .unwrap());

        let members: Vec<String> = {
            let mut stmt = conn
                .prepare(
                    "SELECT local_key FROM task_graph_members
                     WHERE graph_id=?1 AND active=1 ORDER BY local_key",
                )
                .unwrap();
            stmt.query_map([graph], |row| row.get(0))
                .unwrap()
                .collect::<rusqlite::Result<Vec<_>>>()
                .unwrap()
        };
        assert_eq!(
            members,
            vec!["best-a".to_string(), "best-b".to_string()],
            "the lowest-oversized-count attempt is materialized, not the current one"
        );

        let audit_body: String = conn
            .query_row(
                "SELECT body FROM events WHERE kind=?1",
                [TERMINAL_LEAF_FALLBACK_EVENT],
                |row| row.get(0),
            )
            .unwrap();
        assert!(audit_body.contains("\"oversized_count\":1"));
        assert!(audit_body.contains("\"attempt_ordinal\":1"));
    }

    /// Tie-break on `max_oversized_cx`: two attempts both have
    /// `oversized_count=1`, but one is L/cx=5 and one is L/cx=4. The
    /// lower-cx attempt wins.
    #[test]
    fn exhaustion_ties_on_max_oversized_cx() {
        let (_dir, mut conn) = file_setup();
        let graph = begin(&mut conn);

        // Attempt 1: cx=5.
        conn.execute(
            "UPDATE task_decompositions SET accepted_proposal_json='[]' WHERE id=?1",
            [graph],
        )
        .unwrap();
        let higher_cx = vec![
            sized_snapshot_child("cx5-a", "M", 2),
            sized_snapshot_child("cx5-b", "L", 5),
        ];
        assert!(reject_frozen_proposal(
            &mut conn,
            graph,
            "preclassifying",
            "child-preclassification",
            "L cx=5",
            AttemptEligibility {
                eligible: true,
                oversized_count: Some(1),
                max_oversized_cx: Some(5),
                total_children: Some(2),
            },
            Some(&higher_cx),
            1,
            10
        )
        .unwrap());

        // Attempt 2: cx=4 wins the tie.
        assert!(set_frozen_phase(&mut conn, graph, "planning", "validating", None, 20).unwrap());
        conn.execute(
            "UPDATE task_decompositions SET accepted_proposal_json='[]' WHERE id=?1",
            [graph],
        )
        .unwrap();
        let lower_cx = vec![
            sized_snapshot_child("cx4-a", "M", 2),
            sized_snapshot_child("cx4-b", "L", 4),
        ];
        assert!(reject_frozen_proposal(
            &mut conn,
            graph,
            "validating",
            "child-preclassification",
            "L cx=4",
            AttemptEligibility {
                eligible: true,
                oversized_count: Some(1),
                max_oversized_cx: Some(4),
                total_children: Some(2),
            },
            Some(&lower_cx),
            1,
            21
        )
        .unwrap());

        let members: Vec<String> = {
            let mut stmt = conn
                .prepare(
                    "SELECT local_key FROM task_graph_members
                     WHERE graph_id=?1 AND active=1 ORDER BY local_key",
                )
                .unwrap();
            stmt.query_map([graph], |row| row.get(0))
                .unwrap()
                .collect::<rusqlite::Result<Vec<_>>>()
                .unwrap()
        };
        assert_eq!(members, vec!["cx4-a".to_string(), "cx4-b".to_string()]);
    }

    /// Negative: every attempt is ineligible (structural / XL child), so the
    /// exhaustion transition parks the graph and fails the source exactly as
    /// before task #230. The audit event never fires because no fallback ran.
    #[test]
    fn exhaustion_parks_when_no_attempt_is_eligible() {
        let (_dir, mut conn) = file_setup();
        let graph = begin(&mut conn);

        for (index, phase) in ["preclassifying", "validating"].iter().enumerate() {
            let ordinal = (index as i64) + 1;
            if index > 0 {
                assert!(set_frozen_phase(
                    &mut conn,
                    graph,
                    "planning",
                    "validating",
                    None,
                    100 + ordinal,
                )
                .unwrap());
            }
            conn.execute(
                "UPDATE task_decompositions SET accepted_proposal_json='[]' WHERE id=?1",
                [graph],
            )
            .unwrap();
            assert!(reject_frozen_proposal(
                &mut conn,
                graph,
                phase,
                "child-preclassification",
                "XL child or structural failure",
                AttemptEligibility::structural(),
                None,
                1,
                200 + ordinal
            )
            .unwrap());
        }

        let state: (String, i64, Option<String>, String) = conn
            .query_row(
                "SELECT d.state,d.freeze_active,d.hold_code,t.status
                 FROM task_decompositions d JOIN tasks t ON t.id=d.source_task_id
                 WHERE d.id=?1",
                [graph],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )
            .unwrap();
        assert_eq!(
            state,
            (
                "held".into(),
                0,
                Some("proposal-attempts-exhausted".into()),
                "failed".into()
            )
        );
        let member_count: i64 = conn
            .query_row(
                "SELECT count(*) FROM task_graph_members WHERE graph_id=?1",
                [graph],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(member_count, 0);
        let audit_count: i64 = conn
            .query_row(
                "SELECT count(*) FROM events WHERE kind=?1",
                [TERMINAL_LEAF_FALLBACK_EVENT],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(audit_count, 0);
    }

    /// Negative (PR #952 review): the exhaustion fallback shares the rejection
    /// transaction, which commits on a refused activation to park the graph. A
    /// limit lowered below the counted set must refuse *before* any child
    /// insert, so the park commits zero children and zero members and the
    /// graph holds as `proposal-attempts-exhausted` like a no-fallback park.
    #[test]
    fn limit_refused_exhaustion_fallback_parks_without_orphan_children() {
        let (_dir, mut conn, source2) = active_graph_and_second_source();
        let graph = begin_second(&mut conn, source2, 2).expect("admitted under limit 2");
        assert!(set_frozen_phase(
            &mut conn,
            graph,
            "freeze-requested",
            "preclassifying",
            None,
            5
        )
        .unwrap());
        let tasks_before: i64 = conn
            .query_row("SELECT count(*) FROM tasks", [], |r| r.get(0))
            .unwrap();

        for (index, phase) in ["preclassifying", "validating"].iter().enumerate() {
            let ordinal = (index as i64) + 1;
            if index > 0 {
                assert!(set_frozen_phase(
                    &mut conn,
                    graph,
                    "planning",
                    "validating",
                    None,
                    100 + ordinal,
                )
                .unwrap());
            }
            conn.execute(
                "UPDATE task_decompositions SET accepted_proposal_json='[]' WHERE id=?1",
                [graph],
            )
            .unwrap();
            let snapshot = vec![
                sized_snapshot_child("x-a", "L", 4),
                sized_snapshot_child("x-b", "L", 4),
            ];
            // Limit lowered to 1 while the first graph is still active.
            assert!(reject_frozen_proposal(
                &mut conn,
                graph,
                phase,
                "child-preclassification",
                "size-only rejection",
                AttemptEligibility {
                    eligible: true,
                    oversized_count: Some(2),
                    max_oversized_cx: Some(4),
                    total_children: Some(2),
                },
                Some(&snapshot),
                1,
                200 + ordinal
            )
            .unwrap());
        }

        let state: (String, i64, i64, Option<String>) = conn
            .query_row(
                "SELECT state,active,freeze_active,hold_code FROM task_decompositions
                 WHERE id=?1",
                [graph],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )
            .unwrap();
        assert_eq!(
            state,
            (
                "held".into(),
                0,
                0,
                Some("proposal-attempts-exhausted".into())
            )
        );
        assert_eq!(source_status(&conn, source2), "failed");
        let members: i64 = conn
            .query_row(
                "SELECT count(*) FROM task_graph_members WHERE graph_id=?1",
                [graph],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(members, 0, "a refused fallback commits no member rows");
        let tasks_after: i64 = conn
            .query_row("SELECT count(*) FROM tasks", [], |r| r.get(0))
            .unwrap();
        assert_eq!(
            tasks_after, tasks_before,
            "a refused fallback commits no child"
        );
        let audit_count: i64 = conn
            .query_row(
                "SELECT count(*) FROM events WHERE kind=?1",
                [TERMINAL_LEAF_FALLBACK_EVENT],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(audit_count, 0);
        assert_eq!(counted_graphs(&conn), 1);
        assert_eq!(error_rows(&conn), 0);
    }

    /// Replay-safety: once materialization has landed, a repeated rejection
    /// call against the same graph is a clean no-op — no duplicate children,
    /// no second audit row. The guarded `active=0 AND freeze_active=1` update
    /// inside materialize + the `state=?` guard on the outer query bind zero
    /// rows.
    #[test]
    fn exhaustion_fallback_is_idempotent_under_replay() {
        let (_dir, mut conn) = file_setup();
        let graph = begin(&mut conn);

        for (index, phase) in ["preclassifying", "validating"].iter().enumerate() {
            let ordinal = (index as i64) + 1;
            if index > 0 {
                assert!(set_frozen_phase(
                    &mut conn,
                    graph,
                    "planning",
                    "validating",
                    None,
                    100 + ordinal,
                )
                .unwrap());
            }
            conn.execute(
                "UPDATE task_decompositions SET accepted_proposal_json='[]' WHERE id=?1",
                [graph],
            )
            .unwrap();
            let snapshot = vec![
                sized_snapshot_child("r-a", "L", 4),
                sized_snapshot_child("r-b", "L", 4),
            ];
            assert!(reject_frozen_proposal(
                &mut conn,
                graph,
                phase,
                "child-preclassification",
                "size-only rejection",
                AttemptEligibility {
                    eligible: true,
                    oversized_count: Some(2),
                    max_oversized_cx: Some(4),
                    total_children: Some(2),
                },
                Some(&snapshot),
                1,
                200 + ordinal
            )
            .unwrap());
        }

        let child_count_before: i64 = conn
            .query_row(
                "SELECT count(*) FROM task_graph_members WHERE graph_id=?1 AND active=1",
                [graph],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(child_count_before, 2);

        // Replay attempt with the same inputs. The graph is now 'active' with
        // active=1, so the outer state guard binds zero rows and the call is
        // a clean no-op.
        let snapshot = vec![
            sized_snapshot_child("r-a", "L", 4),
            sized_snapshot_child("r-b", "L", 4),
        ];
        assert!(!reject_frozen_proposal(
            &mut conn,
            graph,
            "validating",
            "child-preclassification",
            "replayed",
            AttemptEligibility {
                eligible: true,
                oversized_count: Some(2),
                max_oversized_cx: Some(4),
                total_children: Some(2),
            },
            Some(&snapshot),
            1,
            999
        )
        .unwrap());

        let child_count_after: i64 = conn
            .query_row(
                "SELECT count(*) FROM task_graph_members WHERE graph_id=?1 AND active=1",
                [graph],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(child_count_after, 2);
        let audit_count: i64 = conn
            .query_row(
                "SELECT count(*) FROM events WHERE kind=?1",
                [TERMINAL_LEAF_FALLBACK_EVENT],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(audit_count, 1);
    }

    #[test]
    fn compatibility_reset_and_materialization_clear_accepted_classifications() {
        let mut conn = setup();
        let graph = planning_graph(&mut conn);
        assert!(accept_proposal(&mut conn, graph, "[]", 3).unwrap());
        assert!(accept_classifications(&mut conn, graph, "[]", 4).unwrap());
        assert!(reset_accepted_proposal_to_planning(&mut conn, graph, "validating", 5).unwrap());
        assert_eq!(
            accepted_columns(&conn, graph),
            ("planning".into(), None, None)
        );

        assert!(accept_proposal(&mut conn, graph, "[]", 6).unwrap());
        assert!(accept_classifications(&mut conn, graph, "[]", 7).unwrap());
        let ids = materialize_graph(
            &mut conn,
            graph,
            1,
            &[child("a", &[]), child("b", &[])],
            1,
            8,
        )
        .unwrap()
        .unwrap();
        assert_eq!(ids.len(), 2);
        assert_eq!(
            accepted_columns(&conn, graph),
            ("active".into(), None, None)
        );
    }

    #[test]
    fn frozen_proposal_rejection_atomically_retries_then_holds() {
        let mut conn = setup();
        let graph = begin(&mut conn);
        conn.execute(
            "UPDATE task_decompositions SET accepted_proposal_json='[]' WHERE id=?1",
            [graph],
        )
        .unwrap();

        for ordinal in 1..=MAX_PROPOSAL_ATTEMPTS {
            let phase = if ordinal == 1 {
                "preclassifying"
            } else {
                assert!(set_frozen_phase(
                    &mut conn,
                    graph,
                    "planning",
                    "validating",
                    None,
                    ordinal * 10,
                )
                .unwrap());
                conn.execute(
                    "UPDATE task_decompositions SET accepted_proposal_json='[]' WHERE id=?1",
                    [graph],
                )
                .unwrap();
                "validating"
            };
            let summary = format!("bounded rejection {ordinal}");
            assert!(reject_frozen_proposal(
                &mut conn,
                graph,
                phase,
                "deterministic-validation",
                &summary,
                AttemptEligibility::structural(),
                None,
                1,
                ordinal * 10 + 1
            )
            .unwrap());

            let state: (String, i64, i64, Option<String>, String, i64) = conn
                .query_row(
                    "SELECT d.state,d.freeze_active,d.proposal_attempts,
                            d.accepted_proposal_json,t.status,
                            (SELECT count(*) FROM decomposition_attempts WHERE graph_id=d.id)
                     FROM task_decompositions d JOIN tasks t ON t.id=d.source_task_id
                     WHERE d.id=?1",
                    [graph],
                    |row| {
                        Ok((
                            row.get(0)?,
                            row.get(1)?,
                            row.get(2)?,
                            row.get(3)?,
                            row.get(4)?,
                            row.get(5)?,
                        ))
                    },
                )
                .unwrap();
            if ordinal < MAX_PROPOSAL_ATTEMPTS {
                assert_eq!(
                    state,
                    (
                        "planning".into(),
                        1,
                        ordinal,
                        None,
                        "planning".into(),
                        ordinal
                    )
                );
            } else {
                assert_eq!(
                    state,
                    ("held".into(), 0, ordinal, None, "failed".into(), ordinal)
                );
            }
        }

        let authority: (i64, i64) = conn
            .query_row(
                "SELECT count(*),(SELECT count(*) FROM task_graph_members) FROM tasks",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!(authority, (1, 0));
    }

    #[test]
    fn provider_failure_releases_freeze_and_cap_failure_holds() {
        let mut conn = setup();
        let graph = begin(&mut conn);
        // The first provider failure releases the freeze into backoff without
        // holding the graph.
        assert_eq!(
            record_attempt(
                &mut conn,
                graph,
                "provider",
                "timeout",
                "bounded timeout",
                3
            )
            .unwrap(),
            Some(1)
        );
        let state: (String, i64) = conn
            .query_row(
                "SELECT state,freeze_active FROM task_decompositions WHERE id=?1",
                [graph],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!(state, ("provider-backoff".into(), 0));
        // Drive the remaining budget; the MAX_PROVIDER_FAILURES-th failure holds.
        for ordinal in 2..=MAX_PROVIDER_FAILURES {
            let now = 2 + ordinal * 3;
            assert!(reacquire_freeze(&mut conn, graph, 1, now).unwrap());
            assert!(set_frozen_phase(
                &mut conn,
                graph,
                "freeze-requested",
                "planning",
                None,
                now + 1
            )
            .unwrap());
            assert!(record_attempt(
                &mut conn,
                graph,
                "provider",
                "timeout",
                "later provider failure",
                now + 2
            )
            .unwrap()
            .is_some());
        }
        let held: (String, i64, String) = conn
            .query_row(
                "SELECT d.state,d.provider_failures,t.status
                 FROM task_decompositions d JOIN tasks t ON t.id=d.source_task_id WHERE d.id=?1",
                [graph],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .unwrap();
        assert_eq!(
            held,
            ("held".into(), MAX_PROVIDER_FAILURES, "failed".into())
        );
    }

    #[test]
    fn provider_failures_do_not_consume_the_proposal_budget() {
        let mut conn = setup();
        let graph = begin(&mut conn);

        assert!(record_attempt(
            &mut conn,
            graph,
            "provider",
            "planner-provider",
            "first provider failure",
            3,
        )
        .unwrap()
        .is_some());
        assert!(reacquire_freeze(&mut conn, graph, 1, 4).unwrap());
        assert!(
            set_frozen_phase(&mut conn, graph, "freeze-requested", "planning", None, 5,).unwrap()
        );

        // Only a submitted proposal rejected by a semantic/size gate consumes
        // the proposal budget.
        assert!(accept_proposal(&mut conn, graph, "[]", 6).unwrap());
        assert!(reject_frozen_proposal(
            &mut conn,
            graph,
            "preclassifying",
            "deterministic-validation",
            "proposal exceeds its allowed size",
            AttemptEligibility::structural(),
            None,
            1,
            7
        )
        .unwrap());

        // The remaining provider failures exhaust the provider budget; the
        // MAX_PROVIDER_FAILURES-th holds, leaving the proposal budget untouched.
        for ordinal in 2..=MAX_PROVIDER_FAILURES {
            if ordinal > 2 {
                assert!(reacquire_freeze(&mut conn, graph, 1, 6 + ordinal * 3).unwrap());
                assert!(set_frozen_phase(
                    &mut conn,
                    graph,
                    "freeze-requested",
                    "planning",
                    None,
                    7 + ordinal * 3,
                )
                .unwrap());
            }
            assert!(record_attempt(
                &mut conn,
                graph,
                "provider",
                "planner-provider",
                "later provider failure",
                8 + ordinal * 3,
            )
            .unwrap()
            .is_some());
        }

        let state: (String, i64, i64, String, String, i64, i64) = conn
            .query_row(
                "SELECT d.state,d.proposal_attempts,d.provider_failures,d.hold_code,t.status,
                        (SELECT count(*) FROM decomposition_attempts
                         WHERE graph_id=d.id AND kind='proposal'),
                        (SELECT count(*) FROM decomposition_attempts
                         WHERE graph_id=d.id AND kind='provider')
                 FROM task_decompositions d JOIN tasks t ON t.id=d.source_task_id
                 WHERE d.id=?1",
                [graph],
                |row| {
                    Ok((
                        row.get(0)?,
                        row.get(1)?,
                        row.get(2)?,
                        row.get(3)?,
                        row.get(4)?,
                        row.get(5)?,
                        row.get(6)?,
                    ))
                },
            )
            .unwrap();
        assert_eq!(
            state,
            (
                "held".into(),
                1,
                MAX_PROVIDER_FAILURES,
                "provider-attempts-exhausted".into(),
                "failed".into(),
                1,
                MAX_PROVIDER_FAILURES,
            )
        );
    }

    #[test]
    fn exhausted_provider_retry_preserves_attempts_and_appends_next_generation() {
        let (mut conn, graph) = exhausted_provider();
        assert_eq!(
            retry_exhausted_planning(&mut conn, 1, "operator", 30).unwrap(),
            PlanningRetryOutcome::Retried {
                graph_id: graph,
                generation: 1,
            }
        );
        let restored: (String, i64, i64, i64, Option<String>, String) = conn
            .query_row(
                "SELECT d.state,d.provider_failures,d.proposal_attempts,
                        d.operator_retry_count,d.hold_code,t.status
                 FROM task_decompositions d JOIN tasks t ON t.id=d.source_task_id
                 WHERE d.id=?1",
                [graph],
                |row| {
                    Ok((
                        row.get(0)?,
                        row.get(1)?,
                        row.get(2)?,
                        row.get(3)?,
                        row.get(4)?,
                        row.get(5)?,
                    ))
                },
            )
            .unwrap();
        assert_eq!(
            restored,
            ("provider-backoff".into(), 0, 0, 1, None, "planning".into())
        );
        assert!(reacquire_freeze(&mut conn, graph, 1, 31).unwrap());
        assert!(
            set_frozen_phase(&mut conn, graph, "freeze-requested", "planning", None, 32,).unwrap()
        );
        assert_eq!(
            record_attempt(
                &mut conn,
                graph,
                "provider",
                "test-failure",
                "new generation",
                33,
            )
            .unwrap(),
            Some(MAX_PROVIDER_FAILURES + 1)
        );
        let attempts: Vec<(i64, i64)> = conn
            .prepare(
                "SELECT ordinal,retry_generation FROM decomposition_attempts
                 WHERE graph_id=?1 AND kind='provider' ORDER BY ordinal",
            )
            .unwrap()
            .query_map([graph], |row| Ok((row.get(0)?, row.get(1)?)))
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap();
        let mut expected_attempts: Vec<(i64, i64)> = (1..=MAX_PROVIDER_FAILURES)
            .map(|ordinal| (ordinal, 0))
            .collect();
        expected_attempts.push((MAX_PROVIDER_FAILURES + 1, 1));
        assert_eq!(attempts, expected_attempts);
        let events: i64 = conn
            .query_row(
                "SELECT count(*) FROM events
                 WHERE kind='decomposition_planning_retry' AND subject='task#1'
                   AND body LIKE '%generation 1%operator%'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(events, 1);
    }

    #[test]
    fn retried_planning_reacquires_single_freeze_and_materializes_valid_graph() {
        let (mut conn, graph) = exhausted_provider();
        assert!(matches!(
            retry_exhausted_planning(&mut conn, 1, "operator", 30).unwrap(),
            PlanningRetryOutcome::Retried { .. }
        ));
        let competing_source = crate::tasks::create(
            &mut conn,
            "owner",
            "competing source",
            None,
            0,
            None,
            None,
            None,
            None,
            31,
        )
        .unwrap();
        conn.execute(
            "INSERT INTO task_decompositions(
                 source_task_id,state,freeze_active,planned_source_revision,created_at,updated_at)
             VALUES (?1,'freeze-requested',1,1,31,31)",
            [competing_source],
        )
        .unwrap();
        assert!(!reacquire_freeze(&mut conn, graph, 1, 32).unwrap());
        conn.execute(
            "UPDATE task_decompositions SET state='cancelled',freeze_active=0
             WHERE source_task_id=?1",
            [competing_source],
        )
        .unwrap();
        assert!(reacquire_freeze(&mut conn, graph, 1, 33).unwrap());
        assert!(
            set_frozen_phase(&mut conn, graph, "freeze-requested", "planning", None, 34,).unwrap()
        );
        let proposal = serde_json::json!({"outcome":"plan","tasks":[
            {"key":"a"},{"key":"b","prerequisites":["a"]}
        ]})
        .to_string();
        assert!(accept_proposal(&mut conn, graph, &proposal, 35).unwrap());
        let children = materialize_graph(
            &mut conn,
            graph,
            1,
            &[child("a", &[]), child("b", &["a"])],
            1,
            36,
        )
        .unwrap()
        .unwrap();
        assert_eq!(children.len(), 2);
        let state: (String, i64, String) = conn
            .query_row(
                "SELECT d.state,d.active,t.status
                 FROM task_decompositions d JOIN tasks t ON t.id=d.source_task_id
                 WHERE d.id=?1",
                [graph],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .unwrap();
        assert_eq!(state, ("active".into(), 1, "decomposed".into()));
    }

    #[test]
    fn exhausted_proposal_retry_resets_only_proposal_budget_and_resumes_freeze() {
        let mut conn = setup();
        let graph = begin(&mut conn);
        assert!(record_attempt(
            &mut conn,
            graph,
            "provider",
            "timeout",
            "preserved provider failure",
            3,
        )
        .unwrap()
        .is_some());
        assert!(reacquire_freeze(&mut conn, graph, 1, 4).unwrap());
        assert!(set_frozen_phase(
            &mut conn,
            graph,
            "freeze-requested",
            "preclassifying",
            None,
            5,
        )
        .unwrap());
        for ordinal in 1..=MAX_PROPOSAL_ATTEMPTS {
            if ordinal > 1 {
                assert!(set_frozen_phase(
                    &mut conn,
                    graph,
                    "planning",
                    "validating",
                    None,
                    ordinal * 10,
                )
                .unwrap());
            }
            conn.execute(
                "UPDATE task_decompositions SET accepted_proposal_json='[]' WHERE id=?1",
                [graph],
            )
            .unwrap();
            let phase = if ordinal == 1 {
                "preclassifying"
            } else {
                "validating"
            };
            assert!(reject_frozen_proposal(
                &mut conn,
                graph,
                phase,
                "semantic",
                "proposal rejected",
                AttemptEligibility::structural(),
                None,
                1,
                ordinal * 10 + 1
            )
            .unwrap());
        }
        assert!(matches!(
            retry_exhausted_planning(&mut conn, 1, "operator", 40).unwrap(),
            PlanningRetryOutcome::Retried { generation: 1, .. }
        ));
        let budgets: (i64, i64, String) = conn
            .query_row(
                "SELECT proposal_attempts,provider_failures,state
                 FROM task_decompositions WHERE id=?1",
                [graph],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .unwrap();
        assert_eq!(budgets, (0, 1, "provider-backoff".into()));
        assert!(reacquire_freeze(&mut conn, graph, 1, 41).unwrap());
        assert!(
            set_frozen_phase(&mut conn, graph, "freeze-requested", "validating", None, 42,)
                .unwrap()
        );
        conn.execute(
            "UPDATE task_decompositions SET accepted_proposal_json='[]' WHERE id=?1",
            [graph],
        )
        .unwrap();
        assert!(reject_frozen_proposal(
            &mut conn,
            graph,
            "validating",
            "semantic",
            "new rejection",
            AttemptEligibility::structural(),
            None,
            1,
            43
        )
        .unwrap());
        let latest: (i64, i64) = conn
            .query_row(
                "SELECT ordinal,retry_generation FROM decomposition_attempts
                 WHERE graph_id=?1 AND kind='proposal' ORDER BY ordinal DESC LIMIT 1",
                [graph],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!(latest, (MAX_PROPOSAL_ATTEMPTS + 1, 1));
    }

    #[test]
    fn exhausted_carried_proposal_budget_remains_operator_retryable() {
        let mut conn = setup();
        let graph = begin(&mut conn);
        // Consume the proposal budget up to one below its cap so the operator
        // retry carries a partial proposal count across the provider exhaustion.
        for attempt in 0..MAX_PROPOSAL_ATTEMPTS - 1 {
            let phase = if attempt == 0 {
                "preclassifying"
            } else {
                assert!(
                    set_frozen_phase(&mut conn, graph, "planning", "validating", None, 10,)
                        .unwrap()
                );
                "validating"
            };
            conn.execute(
                "UPDATE task_decompositions SET accepted_proposal_json='[]' WHERE id=?1",
                [graph],
            )
            .unwrap();
            assert!(reject_frozen_proposal(
                &mut conn,
                graph,
                phase,
                "semantic",
                "carried proposal rejection",
                AttemptEligibility::structural(),
                None,
                1,
                11 + attempt
            )
            .unwrap());
        }
        exhaust_planning(&mut conn, graph, "provider", 20);
        assert!(matches!(
            retry_exhausted_planning(&mut conn, 1, "operator", 40).unwrap(),
            PlanningRetryOutcome::Retried { generation: 1, .. }
        ));

        assert!(reacquire_freeze(&mut conn, graph, 1, 41).unwrap());
        assert!(
            set_frozen_phase(&mut conn, graph, "freeze-requested", "validating", None, 42,)
                .unwrap()
        );
        conn.execute(
            "UPDATE task_decompositions SET accepted_proposal_json='[]' WHERE id=?1",
            [graph],
        )
        .unwrap();
        assert!(reject_frozen_proposal(
            &mut conn,
            graph,
            "validating",
            "semantic",
            "exhaust carried proposal budget",
            AttemptEligibility::structural(),
            None,
            1,
            43
        )
        .unwrap());
        let held: (String, i64, i64, i64) = conn
            .query_row(
                "SELECT hold_code,proposal_attempts,provider_failures,
                        (SELECT count(*) FROM decomposition_attempts
                         WHERE graph_id=?1 AND kind='proposal' AND retry_generation=1)
                 FROM task_decompositions WHERE id=?1",
                [graph],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )
            .unwrap();
        assert_eq!(
            held,
            (
                "proposal-attempts-exhausted".into(),
                MAX_PROPOSAL_ATTEMPTS,
                0,
                1
            )
        );
        assert!(matches!(
            retry_exhausted_planning(&mut conn, 1, "operator", 44).unwrap(),
            PlanningRetryOutcome::Retried { generation: 2, .. }
        ));
    }

    #[test]
    fn exhausted_carried_provider_budget_remains_operator_retryable() {
        let mut conn = setup();
        let graph = begin(&mut conn);
        // Consume the provider budget up to one below its cap so the operator
        // retry carries a partial provider count across the proposal exhaustion.
        for ordinal in 1..MAX_PROVIDER_FAILURES {
            let now = 7 + ordinal * 3;
            if ordinal > 1 {
                assert!(reacquire_freeze(&mut conn, graph, 1, now).unwrap());
                assert!(set_frozen_phase(
                    &mut conn,
                    graph,
                    "freeze-requested",
                    "planning",
                    None,
                    now + 1,
                )
                .unwrap());
            }
            assert!(record_attempt(
                &mut conn,
                graph,
                "provider",
                "timeout",
                "carried provider failure",
                now + 2,
            )
            .unwrap()
            .is_some());
        }
        assert!(reacquire_freeze(&mut conn, graph, 1, 16).unwrap());
        assert!(set_frozen_phase(
            &mut conn,
            graph,
            "freeze-requested",
            "preclassifying",
            None,
            17,
        )
        .unwrap());
        for attempt in 0..MAX_PROPOSAL_ATTEMPTS {
            let phase = if attempt == 0 {
                "preclassifying"
            } else {
                assert!(set_frozen_phase(
                    &mut conn,
                    graph,
                    "planning",
                    "validating",
                    None,
                    20 + attempt,
                )
                .unwrap());
                "validating"
            };
            conn.execute(
                "UPDATE task_decompositions SET accepted_proposal_json='[]' WHERE id=?1",
                [graph],
            )
            .unwrap();
            assert!(reject_frozen_proposal(
                &mut conn,
                graph,
                phase,
                "semantic",
                "proposal rejection before carried provider exhaustion",
                AttemptEligibility::structural(),
                None,
                1,
                30 + attempt
            )
            .unwrap());
        }
        assert!(matches!(
            retry_exhausted_planning(&mut conn, 1, "operator", 40).unwrap(),
            PlanningRetryOutcome::Retried { generation: 1, .. }
        ));

        assert!(reacquire_freeze(&mut conn, graph, 1, 41).unwrap());
        assert!(
            set_frozen_phase(&mut conn, graph, "freeze-requested", "planning", None, 42,).unwrap()
        );
        assert!(record_attempt(
            &mut conn,
            graph,
            "provider",
            "timeout",
            "exhaust carried provider budget",
            43,
        )
        .unwrap()
        .is_some());
        let held: (String, i64, i64, i64) = conn
            .query_row(
                "SELECT hold_code,proposal_attempts,provider_failures,
                        (SELECT count(*) FROM decomposition_attempts
                         WHERE graph_id=?1 AND kind='provider' AND retry_generation=1)
                 FROM task_decompositions WHERE id=?1",
                [graph],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )
            .unwrap();
        assert_eq!(
            held,
            (
                "provider-attempts-exhausted".into(),
                0,
                MAX_PROVIDER_FAILURES,
                1
            )
        );
        assert!(matches!(
            retry_exhausted_planning(&mut conn, 1, "operator", 44).unwrap(),
            PlanningRetryOutcome::Retried { generation: 2, .. }
        ));
    }

    #[test]
    fn exhausted_planning_retry_cap_is_bounded_and_clean() {
        let (mut conn, graph) = exhausted_provider();
        for generation in 1..=MAX_OPERATOR_RETRIES {
            assert!(matches!(
                retry_exhausted_planning(&mut conn, 1, "operator", generation * 100).unwrap(),
                PlanningRetryOutcome::Retried { generation: actual, .. } if actual == generation
            ));
            assert!(reacquire_freeze(&mut conn, graph, 1, generation * 100 + 1).unwrap());
            assert!(set_frozen_phase(
                &mut conn,
                graph,
                "freeze-requested",
                "planning",
                None,
                generation * 100 + 2,
            )
            .unwrap());
            exhaust_planning(&mut conn, graph, "provider", generation * 100 + 10);
        }
        let before: (String, i64, i64, i64) = conn
            .query_row(
                "SELECT state,provider_failures,operator_retry_count,
                        (SELECT count(*) FROM events WHERE kind='decomposition_planning_retry')
                 FROM task_decompositions WHERE id=?1",
                [graph],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )
            .unwrap();
        assert_eq!(
            retry_exhausted_planning(&mut conn, 1, "operator", 999).unwrap(),
            PlanningRetryOutcome::RetryCapExhausted {
                retry_count: MAX_OPERATOR_RETRIES,
            }
        );
        let after: (String, i64, i64, i64) = conn
            .query_row(
                "SELECT state,provider_failures,operator_retry_count,
                        (SELECT count(*) FROM events WHERE kind='decomposition_planning_retry')
                 FROM task_decompositions WHERE id=?1",
                [graph],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )
            .unwrap();
        assert_eq!(before, after);
        assert_eq!(after.3, MAX_OPERATOR_RETRIES);
        let attempts: i64 = conn
            .query_row(
                "SELECT count(*) FROM decomposition_attempts
                 WHERE graph_id=?1 AND kind='provider'",
                [graph],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(attempts, MAX_PROVIDER_FAILURES * (MAX_OPERATOR_RETRIES + 1));
    }

    #[test]
    fn exhausted_planning_retry_rejects_corrupt_or_materialized_authority() {
        for mutation in [
            "UPDATE task_decompositions SET hold_code='scope-blocker' WHERE id=?1",
            "UPDATE task_decompositions SET provider_failures=1 WHERE id=?1",
            "UPDATE task_decompositions SET accepted_plan_revision=1 WHERE id=?1",
            "UPDATE task_decompositions SET active=1 WHERE id=?1",
            "UPDATE task_decompositions SET freeze_active=1 WHERE id=?1",
        ] {
            let (conn, graph) = exhausted_provider();
            conn.execute(mutation, [graph]).unwrap();
            assert_exhausted_retry_rejected(conn, graph);
        }

        let (conn, graph) = exhausted_provider();
        conn.execute(
            &format!(
                "DELETE FROM decomposition_attempts WHERE graph_id=?1 AND ordinal={MAX_PROVIDER_FAILURES}"
            ),
            [graph],
        )
        .unwrap();
        assert_exhausted_retry_rejected(conn, graph);

        for mutation in [
            "UPDATE tasks SET revision=2 WHERE id=1",
            "UPDATE tasks SET review_only=1 WHERE id=1",
            "UPDATE tasks SET continue_pr=42 WHERE id=1",
            "UPDATE tasks SET reviewer='reviewer' WHERE id=1",
            "UPDATE tasks SET completion_provenance='merged' WHERE id=1",
            "UPDATE tasks SET refs=json_object('pr',42) WHERE id=1",
            "UPDATE tasks SET refs=json_object('daemon_publication',json_object(\
                 'pr',42,'branch','daemon/source','local_sha','abc',\
                 'expected_remote_sha','def','stage','push')) WHERE id=1",
        ] {
            let (conn, graph) = exhausted_provider();
            conn.execute(mutation, []).unwrap();
            assert_exhausted_retry_rejected(conn, graph);
        }

        let (mut conn, graph) = exhausted_provider();
        let child = crate::tasks::create(
            &mut conn,
            "owner",
            "generated child",
            None,
            0,
            None,
            None,
            None,
            None,
            80,
        )
        .unwrap();
        conn.execute("UPDATE tasks SET status='failed' WHERE id=?1", [child])
            .unwrap();
        conn.execute(
            "INSERT INTO task_graph_members(graph_id,task_id,local_key,plan_revision,active)
             VALUES (?1,?2,'child',1,0)",
            params![graph, child],
        )
        .unwrap();
        assert_exhausted_retry_rejected(conn, graph);

        let (conn, graph) = exhausted_provider();
        conn.execute(
            "INSERT INTO agent_runs(task_id,agent_name,role,model,effort,spawned_at)
             VALUES (1,'worker','worker','model','high',80)",
            [],
        )
        .unwrap();
        assert_exhausted_retry_rejected(conn, graph);

        let (conn, graph) = exhausted_provider();
        conn.execute(
            "INSERT INTO journal(agent,role,task_id,session_id,phase,updated_at)
             VALUES ('worker','worker',1,'session','working',80)",
            [],
        )
        .unwrap();
        assert_exhausted_retry_rejected(conn, graph);

        let (conn, graph) = exhausted_provider();
        conn.execute(
            "INSERT INTO pr_targets(task_id,pr_number,head_ref,head_sha,resolved_at)
             VALUES (1,42,'branch',?1,80)",
            ["a".repeat(40)],
        )
        .unwrap();
        assert_exhausted_retry_rejected(conn, graph);

        let (conn, graph) = exhausted_provider();
        conn.execute(
            "INSERT INTO decomposition_cleanup(
                 graph_id,task_id,artifact_kind,artifact_ref,updated_at)
             VALUES (?1,1,'process','evidence',80)",
            [graph],
        )
        .unwrap();
        assert_exhausted_retry_rejected(conn, graph);
    }

    /// A provider exhaustion reached in the Arbiter (`validating`) phase holds
    /// the graph without its unmaterialized proposal or classification, so
    /// the hold is operator-retryable like a planner-phase exhaustion.
    #[test]
    fn provider_cap_hold_from_validating_discards_accepted_proposal() {
        let mut conn = setup();
        let graph = planning_graph(&mut conn);
        assert!(accept_proposal(&mut conn, graph, "[]", 3).unwrap());
        assert!(accept_classifications(&mut conn, graph, r#"{"tasks":[]}"#, 4).unwrap());
        for index in 0..MAX_PROVIDER_FAILURES {
            let at = 10 + index * 3;
            if index > 0 {
                assert!(reacquire_freeze(&mut conn, graph, 1, at).unwrap());
                assert!(set_frozen_phase(
                    &mut conn,
                    graph,
                    "freeze-requested",
                    "validating",
                    None,
                    at + 1
                )
                .unwrap());
                assert_eq!(
                    accepted_columns(&conn, graph),
                    (
                        "validating".into(),
                        Some("[]".into()),
                        Some(r#"{"tasks":[]}"#.into())
                    ),
                    "a below-cap provider backoff keeps the accepted proposal"
                );
            }
            assert!(record_attempt(
                &mut conn,
                graph,
                "provider",
                "arbiter-provider",
                "arbiter failed",
                at + 2
            )
            .unwrap()
            .is_some());
        }
        assert_eq!(
            accepted_columns(&conn, graph),
            ("held".into(), None, None),
            "the cap-hold discards the proposal and its classification"
        );
        let hold: (String, String) = conn
            .query_row(
                "SELECT d.hold_code,t.status FROM task_decompositions d
                 JOIN tasks t ON t.id=d.source_task_id WHERE d.id=?1",
                [graph],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!(
            hold,
            ("provider-attempts-exhausted".into(), "failed".into())
        );
        assert_eq!(
            retry_exhausted_planning(&mut conn, 1, "operator", 40).unwrap(),
            PlanningRetryOutcome::Retried {
                graph_id: graph,
                generation: 1,
            }
        );
    }

    /// Mark an exhausted-provider hold with the pre-fix shape: the cap-hold
    /// reached in `validating` kept the accepted proposal and classification.
    fn pre_fix_validating_provider_hold() -> (Connection, i64) {
        let (conn, graph) = exhausted_provider();
        conn.execute(
            "UPDATE task_decompositions
             SET accepted_proposal_json='[]',accepted_classifications_json='{}',
                 planner_session_id='stale-planner'
             WHERE id=?1",
            [graph],
        )
        .unwrap();
        (conn, graph)
    }

    #[test]
    fn pre_fix_provider_hold_with_accepted_proposal_is_retryable() {
        let (mut conn, graph) = pre_fix_validating_provider_hold();
        assert!(exhausted_planning_retry_is_eligible(&conn, 1, 30).unwrap());
        assert_eq!(
            retry_exhausted_planning(&mut conn, 1, "operator", 30).unwrap(),
            PlanningRetryOutcome::Retried {
                graph_id: graph,
                generation: 1,
            }
        );
        let restored: (
            String,
            Option<String>,
            Option<String>,
            Option<String>,
            i64,
            i64,
            String,
        ) = conn
            .query_row(
                "SELECT d.state,d.accepted_proposal_json,d.accepted_classifications_json,
                        d.planner_session_id,d.provider_failures,d.proposal_attempts,t.status
                 FROM task_decompositions d JOIN tasks t ON t.id=d.source_task_id
                 WHERE d.id=?1",
                [graph],
                |row| {
                    Ok((
                        row.get(0)?,
                        row.get(1)?,
                        row.get(2)?,
                        row.get(3)?,
                        row.get(4)?,
                        row.get(5)?,
                        row.get(6)?,
                    ))
                },
            )
            .unwrap();
        assert_eq!(
            restored,
            (
                "provider-backoff".into(),
                None,
                None,
                None,
                0,
                0,
                "planning".into()
            )
        );
    }

    #[test]
    fn pre_fix_provider_hold_stays_rejected_once_materialized() {
        let accepted = |conn: &Connection, graph: i64| -> Option<String> {
            conn.query_row(
                "SELECT accepted_proposal_json FROM task_decompositions WHERE id=?1",
                [graph],
                |row| row.get(0),
            )
            .unwrap()
        };

        let (conn, graph) = pre_fix_validating_provider_hold();
        conn.execute(
            "UPDATE task_decompositions SET accepted_plan_revision=1 WHERE id=?1",
            [graph],
        )
        .unwrap();
        assert!(!exhausted_planning_retry_is_eligible(&conn, 1, 90).unwrap());
        let mut conn = conn;
        assert_eq!(
            retry_exhausted_planning(&mut conn, 1, "operator", 90).unwrap(),
            PlanningRetryOutcome::NotEligible
        );
        assert_eq!(accepted(&conn, graph).as_deref(), Some("[]"));
        assert_exhausted_retry_rejected(conn, graph);

        let (mut conn, graph) = pre_fix_validating_provider_hold();
        let child = crate::tasks::create(
            &mut conn,
            "owner",
            "generated child",
            None,
            0,
            None,
            None,
            None,
            None,
            80,
        )
        .unwrap();
        conn.execute("UPDATE tasks SET status='failed' WHERE id=?1", [child])
            .unwrap();
        conn.execute(
            "INSERT INTO task_graph_members(graph_id,task_id,local_key,plan_revision,active)
             VALUES (?1,?2,'child',1,0)",
            params![graph, child],
        )
        .unwrap();
        assert_eq!(
            retry_exhausted_planning(&mut conn, 1, "operator", 90).unwrap(),
            PlanningRetryOutcome::NotEligible
        );
        assert_eq!(accepted(&conn, graph).as_deref(), Some("[]"));
        assert_exhausted_retry_rejected(conn, graph);
    }

    const BLOCKED_BASE_SHA: &str = "0123456789abcdef0123456789abcdef01234567";
    const ADVANCED_BASE_SHA: &str = "fedcba9876543210fedcba9876543210fedcba98";

    /// Bind `sha` through a real drain and record one planner blocker.
    fn drain_plan_and_block(conn: &mut Connection, graph: i64, sha: &str, category: &str, at: i64) {
        assert!(set_frozen_phase(conn, graph, "freeze-requested", "draining", None, at).unwrap());
        assert!(bind_frozen_base_and_enter_planning(conn, graph, sha, at + 1).unwrap());
        conn.execute(
            "UPDATE task_decompositions SET planner_session_id='planner-session' WHERE id=?1",
            [graph],
        )
        .unwrap();
        assert!(record_attempt(
            conn,
            graph,
            "blocker",
            category,
            "dependency #9 is not merged into the frozen base",
            at + 2,
        )
        .unwrap()
        .is_some());
    }

    /// A source held by a planner blocker after one rejected proposal.
    fn blocker_held(category: &str) -> (Connection, i64) {
        let mut conn = setup();
        let graph = begin_planning(
            &mut conn,
            &BeginPlanning {
                source_task_id: 1,
                expected_revision: 1,
                provider: "codex",
                model: "sol",
                frozen_base_sha: "ignored-until-drained",
                now: 2,
                max_active_graphs: 1,
            },
        )
        .unwrap()
        .unwrap();
        assert!(
            set_frozen_phase(&mut conn, graph, "freeze-requested", "draining", None, 3).unwrap()
        );
        assert!(
            bind_frozen_base_and_enter_planning(&mut conn, graph, BLOCKED_BASE_SHA, 4).unwrap()
        );
        assert!(record_attempt(
            &mut conn,
            graph,
            "proposal",
            "test-failure",
            "first proposal rejected",
            5,
        )
        .unwrap()
        .is_some());
        conn.execute(
            "UPDATE task_decompositions SET planner_session_id='planner-session' WHERE id=?1",
            [graph],
        )
        .unwrap();
        assert!(record_attempt(
            &mut conn,
            graph,
            "blocker",
            category,
            "dependency #9 is not merged into the frozen base",
            6,
        )
        .unwrap()
        .is_some());
        (conn, graph)
    }

    type RetryRow = (
        String,
        i64,
        Option<String>,
        Option<String>,
        Option<String>,
        Option<String>,
        i64,
        i64,
        i64,
        String,
    );

    fn retry_row(conn: &Connection, graph: i64) -> RetryRow {
        conn.query_row(
            "SELECT d.state,d.freeze_active,d.frozen_base_sha,d.planner_session_id,
                    d.hold_code,d.hold_summary,d.operator_retry_count,
                    d.proposal_attempts,d.provider_failures,t.status
             FROM task_decompositions d JOIN tasks t ON t.id=d.source_task_id
             WHERE d.id=?1",
            [graph],
            |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                    row.get(5)?,
                    row.get(6)?,
                    row.get(7)?,
                    row.get(8)?,
                    row.get(9)?,
                ))
            },
        )
        .unwrap()
    }

    #[test]
    fn external_constraint_hold_is_operator_retryable_and_rebinds_a_fresh_base() {
        let (mut conn, graph) = blocker_held(RETRYABLE_PLANNER_BLOCKER);
        assert!(exhausted_planning_retry_is_eligible(&conn, 1, 7).unwrap());
        assert_eq!(
            retry_exhausted_planning(&mut conn, 1, "operator", 30).unwrap(),
            PlanningRetryOutcome::Retried {
                graph_id: graph,
                generation: 1,
            }
        );
        // The hold, base, and session clear; a blocker consumed neither
        // budget, so the carried proposal attempt is kept.
        assert_eq!(
            retry_row(&conn, graph),
            (
                "provider-backoff".into(),
                0,
                None,
                None,
                None,
                None,
                1,
                1,
                0,
                "planning".into(),
            )
        );
        let history: Vec<(String, i64, i64)> = conn
            .prepare(
                "SELECT kind,ordinal,retry_generation FROM decomposition_attempts
                 WHERE graph_id=?1 ORDER BY id",
            )
            .unwrap()
            .query_map([graph], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        assert_eq!(
            history,
            vec![("proposal".into(), 1, 0), ("blocker".into(), 1, 0)]
        );
        let retry_events: i64 = conn
            .query_row(
                "SELECT count(*) FROM events WHERE kind='decomposition_planning_retry'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(retry_events, 1);

        // The ordinary re-drain binds the newer base for the new attempt.
        assert!(reacquire_freeze(&mut conn, graph, 1, 31).unwrap());
        drain_plan_and_block(
            &mut conn,
            graph,
            ADVANCED_BASE_SHA,
            RETRYABLE_PLANNER_BLOCKER,
            32,
        );
        let rebound: Option<String> = conn
            .query_row(
                "SELECT frozen_base_sha FROM task_decompositions WHERE id=?1",
                [graph],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(rebound.as_deref(), Some(ADVANCED_BASE_SHA));

        // Still blocked: it holds again and stays retryable within the cap.
        assert_eq!(
            retry_exhausted_planning(&mut conn, 1, "operator", 40).unwrap(),
            PlanningRetryOutcome::Retried {
                graph_id: graph,
                generation: 2,
            }
        );
        assert!(reacquire_freeze(&mut conn, graph, 1, 41).unwrap());
        drain_plan_and_block(
            &mut conn,
            graph,
            ADVANCED_BASE_SHA,
            RETRYABLE_PLANNER_BLOCKER,
            42,
        );
        let before = retry_row(&conn, graph);
        assert_eq!(before.4.as_deref(), Some(RETRYABLE_PLANNER_BLOCKER));
        assert!(!exhausted_planning_retry_is_eligible(&conn, 1, 50).unwrap());
        assert_eq!(
            retry_exhausted_planning(&mut conn, 1, "operator", 50).unwrap(),
            PlanningRetryOutcome::RetryCapExhausted {
                retry_count: MAX_OPERATOR_RETRIES,
            }
        );
        assert_eq!(retry_row(&conn, graph), before);
        let blockers: Vec<i64> = conn
            .prepare(
                "SELECT retry_generation FROM decomposition_attempts
                 WHERE graph_id=?1 AND kind='blocker' ORDER BY ordinal",
            )
            .unwrap()
            .query_map([graph], |row| row.get(0))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        assert_eq!(blockers, vec![0, 1, 2]);
    }

    #[test]
    fn exhaustion_after_a_retried_external_constraint_remains_retryable() {
        let (mut conn, graph) = blocker_held(RETRYABLE_PLANNER_BLOCKER);
        assert!(matches!(
            retry_exhausted_planning(&mut conn, 1, "operator", 30).unwrap(),
            PlanningRetryOutcome::Retried { generation: 1, .. }
        ));
        assert!(reacquire_freeze(&mut conn, graph, 1, 31).unwrap());
        assert!(
            set_frozen_phase(&mut conn, graph, "freeze-requested", "planning", None, 32).unwrap()
        );
        // The carried proposal attempt plus one more exhausts that budget.
        assert!(
            record_attempt(&mut conn, graph, "proposal", "test-failure", "again", 33)
                .unwrap()
                .is_some()
        );
        assert_eq!(
            retry_row(&conn, graph).4.as_deref(),
            Some("proposal-attempts-exhausted")
        );
        assert_eq!(
            retry_exhausted_planning(&mut conn, 1, "operator", 40).unwrap(),
            PlanningRetryOutcome::Retried {
                graph_id: graph,
                generation: 2,
            }
        );
        assert_eq!(retry_row(&conn, graph).7, 0);
    }

    #[test]
    fn terminal_planner_blockers_stay_rejected_by_operator_retry() {
        for category in ["ambiguous_scope", "missing_decision", "no_safe_split"] {
            let (conn, graph) = blocker_held(category);
            assert!(!exhausted_planning_retry_is_eligible(&conn, 1, 7).unwrap());
            assert_exhausted_retry_rejected(conn, graph);
        }
    }

    #[test]
    fn external_constraint_retry_rejects_corrupt_or_materialized_authority() {
        for mutation in [
            "UPDATE task_decompositions SET accepted_proposal_json='[]' WHERE id=?1",
            "UPDATE task_decompositions SET accepted_plan_revision=1 WHERE id=?1",
            "UPDATE task_decompositions SET freeze_active=1 WHERE id=?1",
            "UPDATE task_decompositions SET proposal_attempts=0 WHERE id=?1",
            // The recorded blocker no longer matches the hold it explains.
            "UPDATE decomposition_attempts SET reason_code='no_safe_split'
             WHERE graph_id=?1 AND kind='blocker'",
            "DELETE FROM decomposition_attempts WHERE graph_id=?1 AND kind='blocker'",
            // A second blocker in one generation is impossible.
            "INSERT INTO decomposition_attempts(graph_id,source_revision,kind,ordinal,
                 retry_generation,reason_code,summary,created_at)
             VALUES (?1,1,'blocker',2,0,'external_constraint','again',8)",
            "INSERT INTO task_graph_members(graph_id,task_id,local_key,plan_revision,active)
             VALUES (?1,1,'child',1,0)",
        ] {
            let (conn, graph) = blocker_held(RETRYABLE_PLANNER_BLOCKER);
            conn.execute(mutation, [graph]).unwrap();
            assert_exhausted_retry_rejected(conn, graph);
        }

        // A budget-bearing attempt recorded after the blocker in the same
        // generation contradicts the immediate hold.
        let (conn, graph) = blocker_held(RETRYABLE_PLANNER_BLOCKER);
        conn.execute(
            "INSERT INTO decomposition_attempts(graph_id,source_revision,kind,ordinal,
                 retry_generation,reason_code,summary,created_at)
             VALUES (?1,1,'provider',1,0,'timeout','late',8)",
            [graph],
        )
        .unwrap();
        conn.execute(
            "UPDATE task_decompositions SET provider_failures=1 WHERE id=?1",
            [graph],
        )
        .unwrap();
        assert_exhausted_retry_rejected(conn, graph);

        for mutation in [
            "INSERT INTO claims(target,holder,ts,expires_at,active)
             VALUES ('task#1','worker',7,999999,1)",
            "INSERT INTO agent_runs(task_id,agent_name,role,model,effort,spawned_at)
             VALUES (1,'worker','worker','model','high',7)",
            "INSERT INTO journal(agent,role,task_id,session_id,phase,updated_at)
             VALUES ('worker','worker',1,'session','working',7)",
            "UPDATE tasks SET revision=2 WHERE id=1",
            "UPDATE tasks SET refs=json_object('pr',42) WHERE id=1",
        ] {
            let (conn, graph) = blocker_held(RETRYABLE_PLANNER_BLOCKER);
            conn.execute(mutation, []).unwrap();
            assert_exhausted_retry_rejected(conn, graph);
        }
    }

    #[test]
    fn concurrent_external_constraint_retry_has_one_clean_winner() {
        use std::sync::{Arc, Barrier};

        for round in 0..8 {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join(format!("blocker-retry-race-{round}.db"));
            let graph = {
                let (memory, graph) = blocker_held(RETRYABLE_PLANNER_BLOCKER);
                memory
                    .execute("VACUUM INTO ?1", [path.to_str().unwrap()])
                    .unwrap();
                graph
            };
            let barrier = Arc::new(Barrier::new(2));
            let handles: Vec<_> = (0..2)
                .map(|_| {
                    let path = path.clone();
                    let barrier = Arc::clone(&barrier);
                    std::thread::spawn(move || {
                        let mut conn = crate::db::open(&path).unwrap();
                        barrier.wait();
                        retry_exhausted_planning(&mut conn, 1, "operator", 30).unwrap()
                    })
                })
                .collect();
            let mut outcomes: Vec<_> = handles
                .into_iter()
                .map(|handle| handle.join().unwrap())
                .collect();
            outcomes.sort_by_key(|outcome| matches!(outcome, PlanningRetryOutcome::Retried { .. }));
            assert_eq!(
                outcomes,
                vec![
                    PlanningRetryOutcome::NotEligible,
                    PlanningRetryOutcome::Retried {
                        graph_id: graph,
                        generation: 1,
                    },
                ]
            );
            let conn = crate::db::open(&path).unwrap();
            let (retry_count, retry_events, errors): (i64, i64, i64) = conn
                .query_row(
                    "SELECT operator_retry_count,
                            (SELECT count(*) FROM events WHERE kind='decomposition_planning_retry'),
                            (SELECT count(*) FROM errors)
                     FROM task_decompositions WHERE id=?1",
                    [graph],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                )
                .unwrap();
            assert_eq!((retry_count, retry_events, errors), (1, 1, 0));
        }
    }

    #[test]
    fn external_constraint_retry_resumes_dependent_parked_on_the_source() {
        let mut conn = setup();
        let dependent = crate::tasks::create(
            &mut conn,
            "owner",
            "after the source",
            None,
            0,
            None,
            None,
            Some("[1]"),
            None,
            2,
        )
        .unwrap();
        // A dependent parked for another cause is not this path's to resume.
        let other = crate::tasks::create(
            &mut conn,
            "owner",
            "parked for another cause",
            None,
            0,
            None,
            None,
            Some("[1]"),
            None,
            2,
        )
        .unwrap();
        conn.execute(
            "UPDATE tasks SET status='failed',refs=json_object(
                 'daemon_parked',json('true'),'daemon_parked_reason','worker blocked',
                 'daemon_resume_status','open') WHERE id=?1",
            [other],
        )
        .unwrap();
        let graph = begin_planning(
            &mut conn,
            &BeginPlanning {
                source_task_id: 1,
                expected_revision: 1,
                provider: "codex",
                model: "sol",
                frozen_base_sha: "ignored-until-drained",
                now: 3,
                max_active_graphs: 1,
            },
        )
        .unwrap()
        .unwrap();
        drain_plan_and_block(
            &mut conn,
            graph,
            BLOCKED_BASE_SHA,
            RETRYABLE_PLANNER_BLOCKER,
            4,
        );
        assert_eq!(crate::sweep::cascade_dead_deps(&conn, 8, 100).unwrap(), 1);
        let parked = crate::tasks::get(&conn, dependent).unwrap().unwrap();
        assert_eq!(parked.status, "failed");
        let refs: serde_json::Value =
            serde_json::from_str(parked.refs.as_deref().unwrap()).unwrap();
        assert_eq!(
            refs["daemon_parked_reason"],
            "dependency #1 is terminal-not-done"
        );

        assert!(matches!(
            retry_exhausted_planning(&mut conn, 1, "operator", 9).unwrap(),
            PlanningRetryOutcome::Retried { generation: 1, .. }
        ));
        let resumed = crate::tasks::get(&conn, dependent).unwrap().unwrap();
        assert_eq!(resumed.status, "open");
        assert!(!resumed.ready, "the source has not completed yet");
        let refs: serde_json::Value =
            serde_json::from_str(resumed.refs.as_deref().unwrap_or("{}")).unwrap();
        assert!(refs.get("daemon_parked").is_none(), "{refs}");
        assert!(refs.get("daemon_parked_reason").is_none(), "{refs}");
        let resumed_events: i64 = conn
            .query_row(
                "SELECT count(*) FROM events WHERE kind='task_unparked' AND subject=?1",
                [format!("task#{dependent}")],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(resumed_events, 1);
        assert_eq!(
            crate::tasks::get(&conn, other).unwrap().unwrap().status,
            "failed"
        );
        // A non-terminal source no longer re-parks its dependent.
        assert_eq!(crate::sweep::cascade_dead_deps(&conn, 10, 100).unwrap(), 0);

        conn.execute("UPDATE tasks SET status='done' WHERE id=1", [])
            .unwrap();
        let ready = crate::tasks::get(&conn, dependent).unwrap().unwrap();
        assert_eq!(ready.status, "open");
        assert!(
            ready.ready,
            "the dependent dispatches once the source is done"
        );
    }

    #[test]
    fn provider_retry_rebinds_a_fresh_frozen_base_after_backoff() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("provider-retry-frozen-base.db");
        {
            let conn = crate::db::open(&path).unwrap();
            conn.execute(
                "INSERT INTO tasks(title,status,created_by,created_at,updated_at)
                 VALUES ('large','open','owner',1,1)",
                [],
            )
            .unwrap();
        }

        let graph = {
            let mut conn = crate::db::open(&path).unwrap();
            begin_planning(
                &mut conn,
                &BeginPlanning {
                    max_active_graphs: 1,
                    source_task_id: 1,
                    expected_revision: 1,
                    provider: "codex",
                    model: "sol",
                    frozen_base_sha: "ignored-until-drained",
                    now: 2,
                },
            )
            .unwrap()
            .unwrap()
        };
        let first_sha = "0123456789abcdef0123456789abcdef01234567";
        {
            let mut conn = crate::db::open(&path).unwrap();
            assert!(
                set_frozen_phase(&mut conn, graph, "freeze-requested", "draining", None, 3,)
                    .unwrap()
            );
            assert!(bind_frozen_base_and_enter_planning(&mut conn, graph, first_sha, 4).unwrap());
        }
        {
            let mut conn = crate::db::open(&path).unwrap();
            assert_eq!(
                record_attempt(
                    &mut conn,
                    graph,
                    "provider",
                    "timeout",
                    "planner timed out",
                    5,
                )
                .unwrap(),
                Some(1)
            );
        }
        {
            let conn = crate::db::open(&path).unwrap();
            let state: (String, i64, Option<String>, i64) = conn
                .query_row(
                    "SELECT state,freeze_active,frozen_base_sha,provider_failures
                     FROM task_decompositions WHERE id=?1",
                    [graph],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
                )
                .unwrap();
            assert_eq!(state, ("provider-backoff".into(), 0, None, 1));
        }
        {
            let mut conn = crate::db::open(&path).unwrap();
            assert!(reacquire_freeze(&mut conn, graph, 1, 6).unwrap());
            assert!(
                set_frozen_phase(&mut conn, graph, "freeze-requested", "draining", None, 7,)
                    .unwrap()
            );
            let retry_sha = "fedcba9876543210fedcba9876543210fedcba98";
            assert!(bind_frozen_base_and_enter_planning(&mut conn, graph, retry_sha, 8).unwrap());
        }
        let conn = crate::db::open(&path).unwrap();
        let rebound: (String, String, i64) = conn
            .query_row(
                "SELECT state,frozen_base_sha,provider_failures
                 FROM task_decompositions WHERE id=?1",
                [graph],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .unwrap();
        assert_eq!(
            rebound,
            (
                "planning".into(),
                "fedcba9876543210fedcba9876543210fedcba98".into(),
                1,
            )
        );
    }

    #[test]
    fn concurrent_provider_retry_reacquire_has_one_clean_winner() {
        use std::sync::{Arc, Barrier};

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("provider-retry-reacquire-race.db");
        let mut conn = crate::db::open(&path).unwrap();
        conn.execute(
            "INSERT INTO tasks(title,status,created_by,created_at,updated_at)
             VALUES ('large','open','owner',1,1)",
            [],
        )
        .unwrap();
        let graph = begin_planning(
            &mut conn,
            &BeginPlanning {
                max_active_graphs: 1,
                source_task_id: 1,
                expected_revision: 1,
                provider: "codex",
                model: "sol",
                frozen_base_sha: "ignored-until-drained",
                now: 2,
            },
        )
        .unwrap()
        .unwrap();
        set_frozen_phase(&mut conn, graph, "freeze-requested", "draining", None, 3).unwrap();
        bind_frozen_base_and_enter_planning(
            &mut conn,
            graph,
            "0123456789abcdef0123456789abcdef01234567",
            4,
        )
        .unwrap();
        record_attempt(
            &mut conn,
            graph,
            "provider",
            "timeout",
            "planner timed out",
            5,
        )
        .unwrap();
        drop(conn);

        let barrier = Arc::new(Barrier::new(2));
        let handles: Vec<_> = (0..2)
            .map(|_| {
                let path = path.clone();
                let barrier = Arc::clone(&barrier);
                std::thread::spawn(move || {
                    let mut conn = crate::db::open(&path).unwrap();
                    barrier.wait();
                    reacquire_freeze(&mut conn, graph, 1, 6).unwrap()
                })
            })
            .collect();
        let winners = handles
            .into_iter()
            .map(|handle| handle.join().unwrap() as usize)
            .sum::<usize>();
        assert_eq!(winners, 1);

        let conn = crate::db::open(&path).unwrap();
        let state: (String, i64, Option<String>, i64) = conn
            .query_row(
                "SELECT state,freeze_active,frozen_base_sha,provider_failures
                 FROM task_decompositions WHERE id=?1",
                [graph],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )
            .unwrap();
        assert_eq!(state, ("freeze-requested".into(), 1, None, 1));
    }

    #[test]
    fn cancellation_preserves_done_member_and_revokes_unfinished() {
        let mut conn = setup();
        let graph = begin(&mut conn);
        let ids = materialize_graph(
            &mut conn,
            graph,
            1,
            &[child("a", &[]), child("b", &[])],
            1,
            4,
        )
        .unwrap()
        .unwrap();
        conn.execute("UPDATE tasks SET status='done' WHERE id=?1", [ids[0]])
            .unwrap();
        conn.execute(
            "INSERT INTO claims(target,holder,ts,expires_at,active) VALUES (?1,'w',4,99,1)",
            [format!("task#{}", ids[1])],
        )
        .unwrap();
        assert!(cancel_graph(&mut conn, 1, &[], 5).unwrap());
        let statuses: Vec<String> = conn
            .prepare("SELECT status FROM tasks WHERE id IN (?1,?2) ORDER BY id")
            .unwrap()
            .query_map(params![ids[0], ids[1]], |r| r.get(0))
            .unwrap()
            .map(|r| r.unwrap())
            .collect();
        assert_eq!(statuses, vec!["done", "cancelled"]);
        let active: i64 = conn
            .query_row("SELECT count(*) FROM claims WHERE active=1", [], |r| {
                r.get(0)
            })
            .unwrap();
        assert_eq!(active, 0);
    }

    #[test]
    fn graph_cancellation_clears_merging_member_merge_checks() {
        let mut conn = setup();
        let graph = begin(&mut conn);
        let ids = materialize_graph(
            &mut conn,
            graph,
            1,
            &[child("a", &[]), child("b", &[])],
            1,
            4,
        )
        .unwrap()
        .unwrap();
        conn.execute(
            "UPDATE tasks SET status='merging',refs='{\"pr\":7}' WHERE id=?1",
            [ids[0]],
        )
        .unwrap();
        assert!(crate::tasks::set_merge_checks_snapshot(
            &mut conn,
            ids[0],
            crate::tasks::MergeChecksState::Pending,
            &["ci".to_string()],
            4,
        )
        .unwrap());
        assert!(cancel_graph(&mut conn, 1, &[], 5).unwrap());
        let (status, refs): (String, String) = conn
            .query_row("SELECT status,refs FROM tasks WHERE id=?1", [ids[0]], |r| {
                Ok((r.get(0)?, r.get(1)?))
            })
            .unwrap();
        assert_eq!(status, "cancelled");
        let refs: serde_json::Value = serde_json::from_str(&refs).unwrap();
        assert_eq!(refs, serde_json::json!({"pr": 7}));
    }

    #[test]
    fn authorized_source_cancellation_derives_only_owned_unfinished_artifacts() {
        let mut conn = setup();
        let graph = begin(&mut conn);
        let ids = materialize_graph(
            &mut conn,
            graph,
            1,
            &[child("a", &[]), child("b", &[])],
            1,
            4,
        )
        .unwrap()
        .unwrap();
        conn.execute(
            "UPDATE tasks SET status='done',refs='{\"pr\":41}' WHERE id=?1",
            [ids[0]],
        )
        .unwrap();
        conn.execute(
            "UPDATE tasks SET status='working',assignee='worker',refs='{\"pr\":42}' WHERE id=?1",
            [ids[1]],
        )
        .unwrap();
        for (task, branch, worktree) in [
            (ids[0], "daemon/done", "/tmp/done"),
            (ids[1], "daemon/live", "/tmp/live"),
        ] {
            conn.execute(
                "INSERT INTO task_branches(task_id,branch,worktree,allocated_by,allocated_at)
                 VALUES (?1,?2,?3,'daemon',4)",
                params![task, branch, worktree],
            )
            .unwrap();
        }
        conn.execute(
            "INSERT INTO pr_targets(task_id,pr_number,head_ref,head_sha,is_fork,resolved_at)
             VALUES (?1,42,'daemon/live',?2,0,4)",
            params![ids[1], "a".repeat(40)],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO journal(agent,role,task_id,session_id,phase,pid,updated_at)
             VALUES ('worker','worker',?1,'session-live','working',1234,4)",
            [ids[1]],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO journal(agent,role,task_id,session_id,phase,pid,updated_at)
             VALUES ('done-worker','worker',?1,'session-done','working',1235,4)",
            [ids[0]],
        )
        .unwrap();

        assert_eq!(
            cancel_source_graph(&mut conn, "owner", 1, Some(1), 5).unwrap(),
            SourceCancellation::Cancelled
        );
        let intents: Vec<(i64, String, String)> = conn
            .prepare(
                "SELECT task_id,artifact_kind,artifact_ref FROM decomposition_cleanup
                 ORDER BY artifact_kind",
            )
            .unwrap()
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
            .unwrap()
            .map(|row| row.unwrap())
            .collect();
        assert_eq!(intents.len(), 5);
        assert!(intents.iter().any(|intent| {
            intent.0 == ids[1]
                && intent.1 == "branch"
                && serde_json::from_str::<serde_json::Value>(&intent.2).unwrap()
                    == serde_json::json!({
                        "expected_sha":"a".repeat(40),"name":"daemon/live"
                    })
        }));
        assert!(intents.iter().any(|intent| {
            intent.0 == ids[1]
                && intent.1 == "worktree"
                && serde_json::from_str::<serde_json::Value>(&intent.2).unwrap()
                    == serde_json::json!({"branch":"daemon/live","path":"/tmp/live"})
        }));
        assert!(intents.iter().any(|intent| {
            intent.0 == ids[1]
                && intent.1 == "proposed-change"
                && serde_json::from_str::<serde_json::Value>(&intent.2).unwrap()
                    == serde_json::json!({
                        "head_ref":"daemon/live","head_sha":"a".repeat(40),"pr_number":42
                    })
        }));
        assert!(intents.iter().any(|intent| {
            intent.0 == ids[1]
                && intent.1 == "process"
                && serde_json::from_str::<serde_json::Value>(&intent.2).unwrap()["pid"] == 1234
        }));
        assert!(intents.iter().any(|intent| {
            intent.0 == ids[0]
                && intent.1 == "process"
                && serde_json::from_str::<serde_json::Value>(&intent.2).unwrap()["pid"] == 1235
        }));
        assert!(!intents
            .iter()
            .any(|intent| intent.0 == ids[0] && intent.1 != "process"));
        assert_eq!(
            intents
                .iter()
                .filter(|intent| intent.0 == ids[1] && intent.1 == "branch")
                .count(),
            1,
            "PR-backed allocation has exactly one definitive branch intent"
        );
    }

    #[test]
    fn prepublication_allocation_creates_worktree_and_discovery_intents() {
        let mut conn = setup();
        let graph = begin(&mut conn);
        let ids = materialize_graph(
            &mut conn,
            graph,
            1,
            &[child("a", &[]), child("b", &[])],
            1,
            4,
        )
        .unwrap()
        .unwrap();
        let provenance = "b".repeat(40);
        assert!(crate::branches::record_exact_allocation(
            &mut conn,
            ids[0],
            "daemon/prepublication",
            "/tmp/prepublication",
            "worker",
            &provenance,
            4,
        )
        .unwrap());
        let allocation_id: i64 = conn
            .query_row(
                "SELECT id FROM task_branches WHERE task_id=?1",
                [ids[0]],
                |row| row.get(0),
            )
            .unwrap();

        assert_eq!(
            cancel_source_graph(&mut conn, "owner", 1, Some(1), 5).unwrap(),
            SourceCancellation::Cancelled
        );
        let intents: Vec<(String, serde_json::Value)> = conn
            .prepare(
                "SELECT artifact_kind,artifact_ref FROM decomposition_cleanup
                 WHERE task_id=?1 ORDER BY artifact_kind",
            )
            .unwrap()
            .query_map([ids[0]], |row| {
                let kind: String = row.get(0)?;
                let artifact: String = row.get(1)?;
                Ok((kind, serde_json::from_str(&artifact).unwrap()))
            })
            .unwrap()
            .map(|row| row.unwrap())
            .collect();
        assert_eq!(
            intents,
            vec![
                (
                    "branch-discovery".into(),
                    serde_json::json!({
                        "allocated_at":4,
                        "allocated_by":"worker",
                        "allocation_id":allocation_id,
                        "name":"daemon/prepublication",
                        "path":"/tmp/prepublication",
                        "provenance_sha":provenance,
                    }),
                ),
                (
                    "worktree".into(),
                    serde_json::json!({
                        "branch":"daemon/prepublication","path":"/tmp/prepublication"
                    }),
                ),
            ]
        );
    }

    #[test]
    fn source_cancellation_rejects_wrong_creator_stale_revision_and_replay() {
        let mut conn = setup();
        let graph = begin(&mut conn);
        materialize_graph(
            &mut conn,
            graph,
            1,
            &[child("a", &[]), child("b", &[])],
            1,
            4,
        )
        .unwrap()
        .unwrap();
        assert_eq!(
            cancel_source_graph(&mut conn, "stranger", 1, Some(1), 5).unwrap(),
            SourceCancellation::Rejected
        );
        assert_eq!(
            cancel_source_graph(&mut conn, "owner", 1, Some(2), 5).unwrap(),
            SourceCancellation::Rejected
        );
        assert_eq!(
            cancel_source_graph(&mut conn, "owner", 1, Some(1), 5).unwrap(),
            SourceCancellation::Cancelled
        );
        assert_eq!(
            cancel_source_graph(&mut conn, "owner", 1, Some(1), 6).unwrap(),
            SourceCancellation::Rejected
        );
        let source_status: String = conn
            .query_row("SELECT status FROM tasks WHERE id=1", [], |row| row.get(0))
            .unwrap();
        assert_eq!(source_status, "cancelled");
    }

    #[test]
    fn current_source_assignee_can_cancel_but_stranger_cannot() {
        let mut conn = setup();
        let graph = begin(&mut conn);
        materialize_graph(
            &mut conn,
            graph,
            1,
            &[child("a", &[]), child("b", &[])],
            1,
            4,
        )
        .unwrap()
        .unwrap();
        conn.execute("UPDATE tasks SET assignee='delegate' WHERE id=1", [])
            .unwrap();
        assert_eq!(
            cancel_source_graph(&mut conn, "stranger", 1, Some(1), 5).unwrap(),
            SourceCancellation::Rejected
        );
        assert_eq!(
            cancel_source_graph(&mut conn, "delegate", 1, Some(1), 6).unwrap(),
            SourceCancellation::Cancelled
        );
        let source: (String, Option<String>) = conn
            .query_row("SELECT status,assignee FROM tasks WHERE id=1", [], |row| {
                Ok((row.get(0)?, row.get(1)?))
            })
            .unwrap();
        assert_eq!(source, ("cancelled".into(), None));
    }

    #[test]
    fn source_cancellation_requires_expected_revision() {
        let mut conn = setup();
        let graph = begin(&mut conn);
        materialize_graph(
            &mut conn,
            graph,
            1,
            &[child("a", &[]), child("b", &[])],
            1,
            4,
        )
        .unwrap()
        .unwrap();
        assert!(matches!(
            cancel_source_graph(&mut conn, "owner", 1, None, 5),
            Err(QuorumError::Usage(_))
        ));
    }

    struct CancelledSnapshot {
        state: String,
        active: i64,
        freeze_active: i64,
        frozen_base_sha: Option<String>,
        hold_code: Option<String>,
        hold_summary: Option<String>,
        planner_assignment_id: Option<i64>,
        source_status: String,
    }

    fn assert_source_and_graph_cancelled(conn: &Connection, graph: i64) {
        let snapshot = conn
            .query_row(
                "SELECT d.state,d.active,d.freeze_active,d.frozen_base_sha,
                        d.hold_code,d.hold_summary,d.planner_assignment_id,t.status
                 FROM task_decompositions d JOIN tasks t ON t.id=d.source_task_id
                 WHERE d.id=?1",
                [graph],
                |row| {
                    Ok(CancelledSnapshot {
                        state: row.get(0)?,
                        active: row.get(1)?,
                        freeze_active: row.get(2)?,
                        frozen_base_sha: row.get(3)?,
                        hold_code: row.get(4)?,
                        hold_summary: row.get(5)?,
                        planner_assignment_id: row.get(6)?,
                        source_status: row.get(7)?,
                    })
                },
            )
            .unwrap();
        assert_eq!(snapshot.state, "cancelled", "graph state");
        assert_eq!(snapshot.active, 0, "graph active flag");
        assert_eq!(snapshot.freeze_active, 0, "graph freeze_active flag");
        assert!(
            snapshot.frozen_base_sha.is_none(),
            "frozen_base_sha cleared"
        );
        assert!(snapshot.hold_code.is_none(), "hold_code cleared");
        assert!(snapshot.hold_summary.is_none(), "hold_summary cleared");
        assert!(
            snapshot.planner_assignment_id.is_none(),
            "planner_assignment_id cleared"
        );
        assert_eq!(snapshot.source_status, "cancelled", "source task status");
    }

    #[test]
    fn source_cancellation_from_provider_backoff_releases_zero_child_graph() {
        let mut conn = setup();
        let graph = begin(&mut conn);
        record_attempt(&mut conn, graph, "provider", "timeout", "first", 3)
            .unwrap()
            .unwrap();
        let pre: (String, i64, i64) = conn
            .query_row(
                "SELECT state,active,freeze_active FROM task_decompositions WHERE id=?1",
                [graph],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .unwrap();
        assert_eq!(
            pre,
            ("provider-backoff".into(), 0, 0),
            "precondition: stranded in provider-backoff"
        );

        assert_eq!(
            cancel_source_graph(&mut conn, "owner", 1, Some(1), 5).unwrap(),
            SourceCancellation::Cancelled
        );
        assert_source_and_graph_cancelled(&conn, graph);

        let members: i64 = conn
            .query_row(
                "SELECT count(*) FROM task_graph_members WHERE graph_id=?1",
                [graph],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(members, 0, "no members to clean up");
        let cleanups: i64 = conn
            .query_row(
                "SELECT count(*) FROM decomposition_cleanup WHERE graph_id=?1",
                [graph],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(cleanups, 0, "no cleanup intents to persist");
        let events: i64 = conn
            .query_row(
                "SELECT count(*) FROM events
                 WHERE kind='task_cancelled' AND subject='task#1'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(events, 1, "task_cancelled emitted once");
    }

    #[test]
    fn source_cancellation_from_routed_provider_backoff_releases_planner_assignment_link() {
        let (_dir, mut conn) = file_setup();
        let request = planner_request();
        let pool = planner_pool();
        let (graph, assignment) = begin_routed_planning(
            &mut conn,
            &BeginRoutedPlanning {
                max_active_graphs: 1,
                source_task_id: 1,
                expected_revision: 1,
                assignment: &request,
                pool: &pool,
                seed: 7,
                now: 2,
            },
        )
        .unwrap()
        .unwrap();
        // Drive the routed aggregate into provider-backoff. `record_attempt`
        // accepts any non-terminal, inactive state, so the freeze-requested
        // aggregate transitions on the first provider failure. The
        // planner_assignment_id link persists across that transition.
        record_attempt(&mut conn, graph, "provider", "timeout", "first", 4)
            .unwrap()
            .unwrap();
        let pre: (String, i64, i64, Option<i64>) = conn
            .query_row(
                "SELECT state,active,freeze_active,planner_assignment_id
                 FROM task_decompositions WHERE id=?1",
                [graph],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )
            .unwrap();
        assert_eq!(
            (pre.0, pre.1, pre.2, pre.3),
            ("provider-backoff".into(), 0, 0, Some(assignment.id)),
            "precondition: routed provider-backoff still binds the planner assignment"
        );

        assert_eq!(
            cancel_source_graph(&mut conn, "owner", 1, Some(1), 6).unwrap(),
            SourceCancellation::Cancelled
        );
        assert_source_and_graph_cancelled(&conn, graph);

        // The role assignment itself is immutable evidence and must survive.
        let assignment_survives: i64 = conn
            .query_row(
                "SELECT count(*) FROM role_assignments WHERE id=?1",
                [assignment.id],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(
            assignment_survives, 1,
            "immutable planner assignment row is retained as evidence"
        );
    }

    #[test]
    fn source_cancellation_from_held_state_releases_exhausted_graph() {
        let (mut conn, graph) = exhausted_provider();
        let pre: (String, i64, i64, Option<String>) = conn
            .query_row(
                "SELECT state,active,freeze_active,hold_code
                 FROM task_decompositions WHERE id=?1",
                [graph],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )
            .unwrap();
        assert_eq!(
            (pre.0, pre.1, pre.2),
            ("held".into(), 0, 0),
            "precondition: exhausted planning stranded in held"
        );
        assert!(pre.3.is_some(), "precondition: hold_code populated");

        assert_eq!(
            cancel_source_graph(&mut conn, "owner", 1, Some(1), 20).unwrap(),
            SourceCancellation::Cancelled
        );
        assert_source_and_graph_cancelled(&conn, graph);
    }

    #[test]
    fn source_cancellation_from_freeze_requested_releases_pre_children_graph() {
        let mut conn = setup();
        let graph = begin_planning(
            &mut conn,
            &BeginPlanning {
                max_active_graphs: 1,
                source_task_id: 1,
                expected_revision: 1,
                provider: "codex",
                model: "sol",
                frozen_base_sha: "abc",
                now: 2,
            },
        )
        .unwrap()
        .unwrap();
        let pre: (String, i64, i64) = conn
            .query_row(
                "SELECT state,active,freeze_active FROM task_decompositions WHERE id=?1",
                [graph],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .unwrap();
        assert_eq!(pre, ("freeze-requested".into(), 0, 1));

        assert_eq!(
            cancel_source_graph(&mut conn, "owner", 1, Some(1), 5).unwrap(),
            SourceCancellation::Cancelled
        );
        assert_source_and_graph_cancelled(&conn, graph);
    }

    #[test]
    fn source_cancellation_rejects_terminal_graph_states() {
        for terminal in ["completed", "cancelled"] {
            let mut conn = setup();
            let graph = begin(&mut conn);
            conn.execute(
                "UPDATE task_decompositions SET state=?2,active=0,freeze_active=0 WHERE id=?1",
                params![graph, terminal],
            )
            .unwrap();
            let source_status_before: String = conn
                .query_row("SELECT status FROM tasks WHERE id=1", [], |row| row.get(0))
                .unwrap();
            assert_eq!(
                cancel_source_graph(&mut conn, "owner", 1, Some(1), 5).unwrap(),
                SourceCancellation::Rejected,
                "terminal graph state {terminal} must refuse cancellation"
            );
            let source_status_after: String = conn
                .query_row("SELECT status FROM tasks WHERE id=1", [], |row| row.get(0))
                .unwrap();
            assert_eq!(
                source_status_before, source_status_after,
                "terminal refusal must not mutate source"
            );
        }
    }

    #[test]
    fn cleanup_intents_reject_unknown_malformed_nul_and_oversize_without_mutation() {
        for (kind, artifact_ref) in [
            ("unknown", r#"{"value":"x"}"#.to_string()),
            ("process", "not-json".to_string()),
            (
                "worktree",
                serde_json::json!({"branch":"daemon/live","path":"bad\0path"}).to_string(),
            ),
            (
                "branch",
                serde_json::json!({
                    "expected_sha":"a".repeat(MAX_CLEANUP_ARTIFACT_BYTES),
                    "name":"daemon/live"
                })
                .to_string(),
            ),
        ] {
            let mut conn = setup();
            let graph = begin(&mut conn);
            let ids = materialize_graph(
                &mut conn,
                graph,
                1,
                &[child("a", &[]), child("b", &[])],
                1,
                4,
            )
            .unwrap()
            .unwrap();
            let result = cancel_graph(
                &mut conn,
                1,
                &[CleanupIntent {
                    task_id: ids[0],
                    artifact_kind: kind.into(),
                    artifact_ref,
                }],
                5,
            );
            assert!(matches!(result, Err(QuorumError::Usage(_))));
            let unchanged: (String, String, i64) = conn
                .query_row(
                    "SELECT d.state,t.status,
                       (SELECT count(*) FROM decomposition_cleanup WHERE graph_id=d.id)
                     FROM task_decompositions d JOIN tasks t ON t.id=?2 WHERE d.id=?1",
                    params![graph, ids[0]],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                )
                .unwrap();
            assert_eq!(unchanged, ("active".into(), "open".into(), 0));
        }
    }

    #[test]
    fn recovery_reset_is_refused_after_delivery_evidence() {
        let mut conn = setup();
        let graph = begin(&mut conn);
        let ids = materialize_graph(
            &mut conn,
            graph,
            1,
            &[child("a", &[]), child("b", &[])],
            1,
            4,
        )
        .unwrap()
        .unwrap();
        conn.execute("UPDATE tasks SET status='working' WHERE id=?1", [ids[0]])
            .unwrap();
        assert!(!recovery_reset(&mut conn, graph, "inconsistent", 5).unwrap());
        conn.execute("UPDATE tasks SET status='open' WHERE id=?1", [ids[0]])
            .unwrap();
        assert!(recovery_reset(&mut conn, graph, "inconsistent", 6).unwrap());
        let state: (String, i64) = conn
            .query_row(
                "SELECT state,plan_revision FROM task_decompositions WHERE id=?1",
                [graph],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!(state, ("freeze-requested".into(), 2));
    }

    #[test]
    fn startup_reconciliation_keeps_complete_active_and_blocked_graphs() {
        for blocked in [false, true] {
            let mut conn = setup();
            let graph = begin(&mut conn);
            let ids = materialize_graph(
                &mut conn,
                graph,
                1,
                &[child("a", &[]), child("b", &["a"])],
                1,
                4,
            )
            .unwrap()
            .unwrap();
            if blocked {
                conn.execute(
                    "UPDATE task_decompositions SET state='blocked' WHERE id=?1",
                    [graph],
                )
                .unwrap();
                conn.execute("UPDATE tasks SET status='failed' WHERE id=?1", [ids[0]])
                    .unwrap();
            }
            let result = reconcile_startup_graphs(&mut conn, 1, 5).unwrap();
            assert_eq!(result.healthy, 1);
            assert_eq!(result.reset, 0);
            assert_eq!(result.held, 0);
        }
    }

    #[test]
    fn startup_reconciliation_repairs_pre_fix_provider_retry_drain() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("stale-provider-retry.db");
        let graph = {
            let mut conn = crate::db::open(&path).unwrap();
            conn.execute(
                "INSERT INTO tasks(title,status,created_by,created_at,updated_at)
                 VALUES ('large','open','owner',1,1)",
                [],
            )
            .unwrap();
            let graph = begin_planning(
                &mut conn,
                &BeginPlanning {
                    max_active_graphs: 1,
                    source_task_id: 1,
                    expected_revision: 1,
                    provider: "claude",
                    model: "opus",
                    frozen_base_sha: "ignored-until-drained",
                    now: 2,
                },
            )
            .unwrap()
            .unwrap();
            set_frozen_phase(&mut conn, graph, "freeze-requested", "draining", None, 3).unwrap();
            bind_frozen_base_and_enter_planning(
                &mut conn,
                graph,
                "0123456789abcdef0123456789abcdef01234567",
                4,
            )
            .unwrap();
            record_attempt(
                &mut conn,
                graph,
                "provider",
                "protocol",
                "missing outcome",
                5,
            )
            .unwrap();
            reacquire_freeze(&mut conn, graph, 1, 6).unwrap();
            set_frozen_phase(&mut conn, graph, "freeze-requested", "draining", None, 7).unwrap();
            conn.execute(
                "UPDATE task_decompositions SET frozen_base_sha=?2 WHERE id=?1",
                params![graph, "0123456789abcdef0123456789abcdef01234567"],
            )
            .unwrap();
            graph
        };

        let mut conn = crate::db::open(&path).unwrap();
        reconcile_startup_graphs(&mut conn, 1, 8).unwrap();
        assert!(bind_frozen_base_and_enter_planning(
            &mut conn,
            graph,
            "fedcba9876543210fedcba9876543210fedcba98",
            9,
        )
        .unwrap());
        let state: (String, String, i64) = conn
            .query_row(
                "SELECT state,frozen_base_sha,provider_failures
                 FROM task_decompositions WHERE id=?1",
                [graph],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .unwrap();
        assert_eq!(
            state,
            (
                "planning".into(),
                "fedcba9876543210fedcba9876543210fedcba98".into(),
                1,
            )
        );
    }

    #[test]
    fn startup_reconciliation_holds_incomplete_graph_with_delivery_evidence() {
        let mut conn = setup();
        let graph = begin(&mut conn);
        let ids = materialize_graph(
            &mut conn,
            graph,
            1,
            &[child("a", &[]), child("b", &["a"])],
            1,
            4,
        )
        .unwrap()
        .unwrap();
        conn.execute(
            "DELETE FROM task_graph_members WHERE graph_id=?1 AND task_id=?2",
            params![graph, ids[1]],
        )
        .unwrap();
        conn.execute("UPDATE tasks SET status='working' WHERE id=?1", [ids[0]])
            .unwrap();
        let result = reconcile_startup_graphs(&mut conn, 1, 5).unwrap();
        assert_eq!(result.held, 1);
        let state: (String, i64) = conn
            .query_row(
                "SELECT state,active FROM task_decompositions WHERE id=?1",
                [graph],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!(state, ("held".into(), 0));
    }

    #[test]
    fn recovery_reset_reacquires_freeze_and_can_materialize_again() {
        let mut conn = setup();
        let graph = begin(&mut conn);
        materialize_graph(
            &mut conn,
            graph,
            1,
            &[child("a", &[]), child("b", &[])],
            1,
            4,
        )
        .unwrap()
        .unwrap();

        assert!(recovery_reset(&mut conn, graph, "inconsistent", 5).unwrap());
        assert!(reacquire_freeze(&mut conn, graph, 1, 6).unwrap());
        assert!(
            set_frozen_phase(&mut conn, graph, "freeze-requested", "planning", None, 7).unwrap()
        );
        assert!(set_frozen_phase(&mut conn, graph, "planning", "preclassifying", None, 8).unwrap());
        let replacement = materialize_graph(
            &mut conn,
            graph,
            1,
            &[child("c", &[]), child("d", &[])],
            1,
            9,
        )
        .unwrap()
        .unwrap();
        assert_eq!(replacement.len(), 2);
        let retained_history: i64 = conn
            .query_row(
                "SELECT count(*) FROM task_graph_members
                 WHERE graph_id=?1 AND active=0 AND plan_revision=1",
                [graph],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(retained_history, 2);
        let state: (String, i64, i64) = conn
            .query_row(
                "SELECT state,active,freeze_active FROM task_decompositions WHERE id=?1",
                [graph],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .unwrap();
        assert_eq!(state, ("active".into(), 1, 0));

        let before_delivery = reconcile_startup_graphs(&mut conn, 1, 10).unwrap();
        assert_eq!(
            before_delivery,
            StartupReconcileResult {
                healthy: 1,
                reset: 0,
                held: 0,
            }
        );

        conn.execute(
            "UPDATE tasks SET status='working' WHERE id=?1",
            [replacement[0]],
        )
        .unwrap();
        let after_delivery = reconcile_startup_graphs(&mut conn, 1, 11).unwrap();
        assert_eq!(
            after_delivery,
            StartupReconcileResult {
                healthy: 1,
                reset: 0,
                held: 0,
            }
        );
        let final_state: (String, i64) = conn
            .query_row(
                "SELECT state,active FROM task_decompositions WHERE id=?1",
                [graph],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!(final_state, ("active".into(), 1));
    }

    #[test]
    fn graph_children_preempt_unrelated_work_and_only_two_can_start() {
        let mut conn = setup();
        conn.execute("UPDATE tasks SET priority=1 WHERE id=1", [])
            .unwrap();
        conn.execute(
            "INSERT INTO tasks(title,status,priority,created_by,created_at,updated_at,refs)
             VALUES ('urgent unrelated','open',99,'owner',1,1,?1)",
            [child("unused", &[]).classification_refs],
        )
        .unwrap();
        let graph = begin(&mut conn);
        let ids = materialize_graph(
            &mut conn,
            graph,
            1,
            &[child("a", &[]), child("b", &[]), child("c", &[])],
            1,
            4,
        )
        .unwrap()
        .unwrap();

        let first = crate::tasks::claim(&mut conn, "w1", None, &[], 60, 5)
            .unwrap()
            .unwrap();
        assert!(ids.contains(&first.id), "graph work must sort first");
        let second = crate::tasks::claim(&mut conn, "w2", None, &[], 60, 6)
            .unwrap()
            .unwrap();
        assert!(ids.contains(&second.id));
        let third = crate::tasks::claim(&mut conn, "w3", None, &[], 60, 7)
            .unwrap()
            .unwrap();
        assert_eq!(third.title, "urgent unrelated");
        assert_eq!(
            ids.iter()
                .filter(|id| {
                    conn.query_row(
                        "SELECT status='working' FROM tasks WHERE id=?1",
                        [id],
                        |r| r.get::<_, bool>(0),
                    )
                    .unwrap()
                })
                .count(),
            2
        );
    }

    #[test]
    fn blocked_graph_member_is_not_selected_until_graph_reactivates() {
        let mut conn = setup();
        let graph = begin(&mut conn);
        let ids = materialize_graph(
            &mut conn,
            graph,
            1,
            &[
                child("prerequisite", &[]),
                child("ready", &["prerequisite"]),
            ],
            1,
            4,
        )
        .unwrap()
        .unwrap();
        conn.execute("UPDATE tasks SET status='done' WHERE id=?1", [ids[0]])
            .unwrap();
        conn.execute(
            "UPDATE task_decompositions SET state='blocked' WHERE id=?1",
            [graph],
        )
        .unwrap();

        let selected = crate::tasks::list_implementation_ready_open(&conn).unwrap();
        assert!(
            selected.is_empty(),
            "blocked graph member must not be selected"
        );
        let claims: i64 = conn
            .query_row("SELECT count(*) FROM claims", [], |row| row.get(0))
            .unwrap();
        assert_eq!(claims, 0, "selection must not attempt a claim");

        conn.execute(
            "UPDATE task_decompositions SET state='active',active=1 WHERE id=?1",
            [graph],
        )
        .unwrap();
        let selected = crate::tasks::list_implementation_ready_open(&conn).unwrap();
        assert_eq!(
            selected.iter().map(|task| task.id).collect::<Vec<_>>(),
            [ids[1]]
        );
        let claimed = crate::tasks::claim(&mut conn, "worker", Some(ids[1]), &[], 60, 5)
            .unwrap()
            .expect("reactivated graph member must claim on the next tick");
        assert_eq!(claimed.id, ids[1]);
    }

    #[test]
    fn failed_sibling_stops_new_implementation_claims() {
        let mut conn = setup();
        let graph = begin(&mut conn);
        let ids = materialize_graph(
            &mut conn,
            graph,
            1,
            &[child("a", &[]), child("b", &[]), child("c", &[])],
            1,
            4,
        )
        .unwrap()
        .unwrap();
        crate::tasks::claim(&mut conn, "w1", Some(ids[0]), &[], 60, 5)
            .unwrap()
            .unwrap();
        conn.execute("UPDATE tasks SET status='failed' WHERE id=?1", [ids[1]])
            .unwrap();

        assert!(
            crate::tasks::claim(&mut conn, "w2", Some(ids[2]), &[], 60, 6)
                .unwrap()
                .is_none()
        );
        let first_status: String = conn
            .query_row("SELECT status FROM tasks WHERE id=?1", [ids[0]], |r| {
                r.get(0)
            })
            .unwrap();
        assert_eq!(first_status, "working", "active sibling keeps authority");
    }

    #[test]
    fn failed_child_blocks_active_graph_and_alerts_owner_atomically() {
        let mut conn = setup();
        let graph = begin(&mut conn);
        let ids = materialize_graph(
            &mut conn,
            graph,
            1,
            &[child("a", &[]), child("b", &[])],
            1,
            4,
        )
        .unwrap()
        .unwrap();
        let reason = "worker reported failed";
        let tx = begin_immediate(&mut conn).unwrap();
        // A hard failure carries no retryable daemon-park marker.
        tx.execute(
            "UPDATE tasks SET status='failed',refs='{}',updated_at=5 WHERE id=?1",
            params![ids[0]],
        )
        .unwrap();
        assert!(block_graph_if_child_failed(&tx, ids[0], reason, 5).unwrap());
        tx.commit().unwrap();

        let aggregate: (String, i64, String, String) = conn
            .query_row(
                "SELECT state,active,hold_code,hold_summary
                 FROM task_decompositions WHERE id=?1",
                [graph],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )
            .unwrap();
        assert_eq!(aggregate.0, "blocked");
        assert_eq!(aggregate.1, 1);
        assert_eq!(aggregate.2, "generated-child-failed");
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&aggregate.3).unwrap(),
            serde_json::json!({"affected_task": ids[0], "reason": reason})
        );
        let event: (String, String, String) = conn
            .query_row(
                "SELECT kind,subject,body FROM events
                 WHERE kind='task_graph_blocked'",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .unwrap();
        assert_eq!(event.0, "task_graph_blocked");
        assert_eq!(event.1, format!("task#{}", ids[0]));
        assert!(event.2.contains(&format!("task #{}", ids[0])));
        assert!(event.2.contains(reason));
        let alert: (String, String, String, String) = conn
            .query_row(
                "SELECT kind,recipient,refs,body FROM messages
                 WHERE kind='alert' AND recipient='owner'",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )
            .unwrap();
        assert_eq!(alert.0, "alert");
        assert_eq!(alert.1, "owner");
        assert_eq!(alert.2, format!("task:{}", ids[0]));
        assert!(alert.3.contains("task graph blocked"));
        assert!(alert.3.contains(reason));
    }

    /// Materialize a second counted graph beside the one `begin` created.
    fn second_materialized_graph(conn: &mut Connection, keys: &[&str]) -> (i64, i64, Vec<i64>) {
        conn.execute(
            "INSERT INTO tasks(title,status,created_by,created_at,updated_at)
             VALUES ('second large','open','owner',1,1)",
            [],
        )
        .unwrap();
        let source = conn.last_insert_rowid();
        let graph = begin_planning(
            conn,
            &BeginPlanning {
                max_active_graphs: 2,
                source_task_id: source,
                expected_revision: 1,
                provider: "codex",
                model: "sol",
                frozen_base_sha: "abc",
                now: 3,
            },
        )
        .unwrap()
        .expect("a limit of 2 admits the second graph");
        assert!(
            set_frozen_phase(conn, graph, "freeze-requested", "preclassifying", None, 3).unwrap()
        );
        let children: Vec<_> = keys.iter().map(|key| child(key, &[])).collect();
        let ids = materialize_graph(conn, graph, 1, &children, 2, 4)
            .unwrap()
            .expect("the second graph activates within the limit");
        (graph, source, ids)
    }

    /// Two counted graphs execute independently: a hard-failed child holds
    /// only its own graph, while the other graph keeps dispatching and can
    /// complete. The held graph's in-flight sibling finishing neither
    /// completes nor unblocks it.
    #[test]
    fn hard_failed_child_holds_only_its_own_graph_among_active_graphs() {
        let (_dir, mut conn) = file_setup();
        let graph_a = begin(&mut conn);
        let a = materialize_graph(
            &mut conn,
            graph_a,
            1,
            &[child("a1", &[]), child("a2", &[])],
            2,
            4,
        )
        .unwrap()
        .unwrap();
        let (graph_b, source_b, b) = second_materialized_graph(&mut conn, &["b1", "b2"]);
        assert_eq!(counted_graphs(&conn), 2);
        let mut both: Vec<i64> = a.iter().chain(&b).copied().collect();
        both.sort_unstable();
        assert_eq!(
            implementation_ready_ids(&conn),
            both,
            "every active graph's ready children are dispatchable"
        );
        crate::tasks::claim(&mut conn, "wa", Some(a[0]), &[], 60, 5)
            .unwrap()
            .unwrap();

        let tx = begin_immediate(&mut conn).unwrap();
        tx.execute(
            "UPDATE tasks SET status='failed',refs='{}',updated_at=5 WHERE id=?1",
            [a[1]],
        )
        .unwrap();
        assert!(block_graph_if_child_failed(&tx, a[1], "worker reported failed", 5).unwrap());
        tx.commit().unwrap();
        let blocked_a = (
            "blocked".to_string(),
            1,
            Some("generated-child-failed".to_string()),
        );
        assert_eq!(graph_state_and_hold(&conn, graph_a), blocked_a);
        assert_eq!(
            graph_state_and_hold(&conn, graph_b),
            ("active".to_string(), 1, None),
            "a hold in graph A never touches graph B"
        );

        // Negative path: graph A withholds its children; graph B dispatches.
        assert_eq!(implementation_ready_ids(&conn), b);
        let mut claimed = vec![
            crate::tasks::claim(&mut conn, "wb1", None, &[], 60, 6)
                .unwrap()
                .unwrap()
                .id,
            crate::tasks::claim(&mut conn, "wb2", None, &[], 60, 6)
                .unwrap()
                .unwrap()
                .id,
        ];
        claimed.sort_unstable();
        assert_eq!(claimed, b, "the selector claims only graph B's children");
        assert!(crate::tasks::claim(&mut conn, "wx", None, &[], 60, 6)
            .unwrap()
            .is_none());

        let tx = begin_immediate(&mut conn).unwrap();
        let done = |tx: &Transaction<'_>, id: i64| {
            tx.execute("UPDATE tasks SET status='done' WHERE id=?1", [id])
                .unwrap();
            complete_graph_if_final_child(tx, id, 7).unwrap()
        };
        assert!(!done(&tx, b[0]), "graph B still has an unfinished child");
        assert!(done(&tx, b[1]), "graph B completes on its own final child");
        assert!(
            !done(&tx, a[0]),
            "graph A's surviving sibling cannot complete a held graph"
        );
        tx.commit().unwrap();
        assert_eq!(
            graph_state_and_hold(&conn, graph_b),
            ("completed".to_string(), 0, None)
        );
        assert_eq!(source_status(&conn, source_b), "done");
        assert_eq!(graph_state_and_hold(&conn, graph_a), blocked_a);
        assert_eq!(source_status(&conn, 1), "decomposed");
        assert_eq!(
            counted_graphs(&conn),
            1,
            "only the held graph stays counted"
        );
        assert_eq!(error_rows(&conn), 0);
    }

    /// Startup reconciliation evaluates each counted graph by its own id: an
    /// inconsistent graph with delivery evidence is held without disturbing a
    /// healthy sibling graph, whose children stay dispatchable.
    #[test]
    fn startup_reconcile_evaluates_each_active_graph_by_its_own_id() {
        let (_dir, mut conn) = file_setup();
        let graph_a = begin(&mut conn);
        let a = materialize_graph(
            &mut conn,
            graph_a,
            1,
            &[child("a1", &[]), child("a2", &[])],
            2,
            4,
        )
        .unwrap()
        .unwrap();
        let (graph_b, source_b, b) = second_materialized_graph(&mut conn, &["b1", "b2"]);
        crate::tasks::claim(&mut conn, "wb", Some(b[0]), &[], 60, 5)
            .unwrap()
            .unwrap();
        conn.execute(
            "UPDATE task_graph_members SET active=0 WHERE task_id=?1",
            [b[1]],
        )
        .unwrap();

        let result = reconcile_startup_graphs(&mut conn, 2, 10).unwrap();
        assert_eq!(
            result,
            StartupReconcileResult {
                healthy: 1,
                reset: 0,
                held: 1
            }
        );
        assert_eq!(
            graph_state_and_hold(&conn, graph_a),
            ("active".to_string(), 1, None)
        );
        assert_eq!(source_status(&conn, 1), "decomposed");
        assert_eq!(implementation_ready_ids(&conn), a);
        let (state, active, hold) = graph_state_and_hold(&conn, graph_b);
        assert_eq!(
            (state.as_str(), active, hold.as_deref()),
            ("held", 0, Some("inconsistent-graph-with-delivery-evidence"))
        );
        assert_eq!(source_status(&conn, source_b), "failed");
    }

    fn graph_state_and_hold(conn: &Connection, graph: i64) -> (String, i64, Option<String>) {
        conn.query_row(
            "SELECT state,active,hold_code FROM task_decompositions WHERE id=?1",
            [graph],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .unwrap()
    }

    fn implementation_ready_ids(conn: &Connection) -> Vec<i64> {
        crate::tasks::list_implementation_ready_open(conn)
            .unwrap()
            .into_iter()
            .map(|task| task.id)
            .collect()
    }

    /// Owner policy: a retryable daemon park (needs-info/blocked reaction,
    /// recovery budget, publication, ...) never holds its graph and never
    /// withholds sibling dispatch. Its own dependents stay blocked.
    #[test]
    fn daemon_parked_child_keeps_graph_active_and_siblings_claimable() {
        let mut conn = setup();
        let graph = begin(&mut conn);
        let ids = materialize_graph(
            &mut conn,
            graph,
            1,
            &[child("a", &[]), child("b", &[]), child("c", &["a"])],
            1,
            4,
        )
        .unwrap()
        .unwrap();
        for reason in [
            "needs-info",
            "remediation reaped; recovery budget exhausted (3/3)",
        ] {
            crate::tasks::park(&mut conn, ids[0], reason, "open", 10)
                .unwrap()
                .expect("open child must park");
            assert_eq!(
                graph_state_and_hold(&conn, graph),
                ("active".into(), 1, None),
                "{reason}: a daemon park must not hold the graph"
            );
            let blocked_events: i64 = conn
                .query_row(
                    "SELECT count(*) FROM events WHERE kind='task_graph_blocked'",
                    [],
                    |row| row.get(0),
                )
                .unwrap();
            assert_eq!(blocked_events, 0, "{reason}");
            let ready = implementation_ready_ids(&conn);
            assert!(
                ready.contains(&ids[1]),
                "{reason}: sibling stays selectable"
            );
            assert!(
                !ready.contains(&ids[2]),
                "{reason}: the parked child's dependent stays blocked"
            );
            // Restore for the next reason.
            assert!(
                crate::tasks::retry_parked(&mut conn, ids[0], "owner", true, 11)
                    .unwrap()
                    .is_some()
            );
        }
        crate::tasks::park(&mut conn, ids[0], "blocked", "open", 12)
            .unwrap()
            .expect("open child must park");
        let claimed = crate::tasks::claim(&mut conn, "worker", Some(ids[1]), &[], 300, 13)
            .unwrap()
            .expect("the authoritative claim must admit the sibling of a parked child");
        assert_eq!(claimed.status, "working");
        assert!(
            crate::tasks::claim(&mut conn, "worker-2", Some(ids[2]), &[], 300, 13)
                .unwrap()
                .is_none(),
            "a dependent of the parked child must not be claimable"
        );
    }

    /// Hard failures, and parks that `task-retry` cannot resume, still hold
    /// the graph and withhold sibling dispatch in both selection and claim.
    #[test]
    fn hard_failed_or_terminal_parked_sibling_still_blocks_graph_dispatch() {
        for (name, refs) in [
            ("hard failure", serde_json::json!({})),
            (
                "park without resume status",
                serde_json::json!({"daemon_parked": true}),
            ),
            (
                "unsatisfiable dependency park",
                serde_json::json!({
                    "daemon_parked": true,
                    "daemon_resume_status": "open",
                    "daemon_parked_unsatisfiable": true
                }),
            ),
            (
                "merged-PR publication park",
                serde_json::json!({
                    "daemon_parked": true,
                    "daemon_resume_status": "in-review",
                    "daemon_publication_failure_kind": "pr-merged"
                }),
            ),
        ] {
            let mut conn = setup();
            let graph = begin(&mut conn);
            let ids = materialize_graph(
                &mut conn,
                graph,
                1,
                &[child("a", &[]), child("b", &[])],
                1,
                4,
            )
            .unwrap()
            .unwrap();
            conn.execute(
                "UPDATE tasks SET status='failed',refs=?2,updated_at=5 WHERE id=?1",
                params![ids[0], refs.to_string()],
            )
            .unwrap();
            // Even before (or without) the graph hold, the shared claim
            // clause withholds the sibling.
            assert!(!implementation_ready_ids(&conn).contains(&ids[1]), "{name}");
            assert!(
                crate::tasks::claim(&mut conn, "worker", Some(ids[1]), &[], 300, 6)
                    .unwrap()
                    .is_none(),
                "{name}: claim must reject the sibling"
            );
            let tx = begin_immediate(&mut conn).unwrap();
            assert!(
                block_graph_if_child_failed(&tx, ids[0], name, 7).unwrap(),
                "{name}: hard failure must hold the graph"
            );
            tx.commit().unwrap();
            assert_eq!(
                graph_state_and_hold(&conn, graph),
                ("blocked".into(), 1, Some("generated-child-failed".into())),
                "{name}"
            );
        }
    }

    /// A parked child keeps the graph from completing even after every other
    /// child merges; retrying and finishing the parked child completes it.
    #[test]
    fn graph_does_not_complete_while_a_parked_child_is_unresolved() {
        let mut conn = setup();
        let graph = begin(&mut conn);
        let ids = materialize_graph(
            &mut conn,
            graph,
            1,
            &[child("a", &[]), child("b", &[])],
            1,
            4,
        )
        .unwrap()
        .unwrap();
        crate::tasks::park(&mut conn, ids[0], "needs-info", "open", 5)
            .unwrap()
            .expect("child must park");
        assert!(crate::tasks::close_after_merge(&mut conn, ids[1], "merged", 6).unwrap());
        let state: (String, i64, String) = conn
            .query_row(
                "SELECT d.state,d.active,t.status FROM task_decompositions d
                 JOIN tasks t ON t.id=d.source_task_id WHERE d.id=?1",
                [graph],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .unwrap();
        assert_eq!(state, ("active".into(), 1, "decomposed".into()));

        let retried = crate::tasks::retry_parked(&mut conn, ids[0], "owner", true, 7)
            .unwrap()
            .expect("the parked child must resume under an active graph");
        assert_eq!(retried.status, "open");
        assert!(
            crate::tasks::claim(&mut conn, "worker", Some(ids[0]), &[], 300, 8)
                .unwrap()
                .is_some()
        );
        assert!(crate::tasks::close_after_merge(&mut conn, ids[0], "merged", 9).unwrap());
        let completed: (String, i64, String) = conn
            .query_row(
                "SELECT d.state,d.active,t.status FROM task_decompositions d
                 JOIN tasks t ON t.id=d.source_task_id WHERE d.id=?1",
                [graph],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .unwrap();
        assert_eq!(completed, ("completed".into(), 0, "done".into()));
    }

    #[test]
    fn failed_child_with_retry_or_remediation_marker_keeps_graph_active() {
        for refs in [
            serde_json::json!({"runner_retry": {"requested": true}}),
            serde_json::json!({"codex_retry_requested": true}),
            serde_json::json!({"daemon_rework_retry_requested": true}),
            serde_json::json!({"ci_remediation_requested": true}),
        ] {
            let mut conn = setup();
            let graph = begin(&mut conn);
            let ids = materialize_graph(
                &mut conn,
                graph,
                1,
                &[child("a", &[]), child("b", &[])],
                1,
                4,
            )
            .unwrap()
            .unwrap();
            let tx = begin_immediate(&mut conn).unwrap();
            tx.execute(
                "UPDATE tasks SET status='failed',refs=?2,updated_at=5 WHERE id=?1",
                params![ids[0], refs.to_string()],
            )
            .unwrap();
            assert!(!block_graph_if_child_failed(&tx, ids[0], "retry staged", 5).unwrap());
            tx.commit().unwrap();

            let state: (String, i64, Option<String>, Option<String>) = conn
                .query_row(
                    "SELECT state,active,hold_code,hold_summary
                     FROM task_decompositions WHERE id=?1",
                    [graph],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
                )
                .unwrap();
            assert_eq!(state, ("active".into(), 1, None, None));
            let side_effects: (i64, i64) = conn
                .query_row(
                    "SELECT
                         (SELECT count(*) FROM events WHERE kind='task_graph_blocked'),
                         (SELECT count(*) FROM messages
                          WHERE kind='alert' AND recipient='owner')",
                    [],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .unwrap();
            assert_eq!(side_effects, (0, 0));
        }
    }

    #[test]
    fn failed_child_graph_block_is_idempotent() {
        let mut conn = setup();
        let graph = begin(&mut conn);
        let ids = materialize_graph(
            &mut conn,
            graph,
            1,
            &[child("a", &[]), child("b", &[])],
            1,
            4,
        )
        .unwrap()
        .unwrap();
        conn.execute(
            "UPDATE tasks SET status='failed',refs='{}',updated_at=5 WHERE id=?1",
            [ids[0]],
        )
        .unwrap();

        let tx = begin_immediate(&mut conn).unwrap();
        assert!(block_graph_if_child_failed(&tx, ids[0], "terminal park", 5).unwrap());
        tx.commit().unwrap();
        let replay = begin_immediate(&mut conn).unwrap();
        assert!(!block_graph_if_child_failed(&replay, ids[0], "terminal park", 6).unwrap());
        replay.commit().unwrap();

        let state: (String, i64, i64, i64) = conn
            .query_row(
                "SELECT state,updated_at,
                        (SELECT count(*) FROM events WHERE kind='task_graph_blocked'),
                        (SELECT count(*) FROM messages
                         WHERE kind='alert' AND recipient='owner')
                 FROM task_decompositions WHERE id=?1",
                [graph],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )
            .unwrap();
        assert_eq!(state, ("blocked".into(), 5, 1, 1));
    }

    #[test]
    fn graph_blocker_is_atomic_and_stale_signal_is_clean() {
        let mut conn = setup();
        let (graph, ids) = make_reviewable_graph(&mut conn);
        let agent_run = add_reviewer_authority(&mut conn, ids[0], "r", "review-run", "reviewer", 4);
        let evidence = vec!["diff moves sibling-owned schema work into this child".into()];
        assert!(block_graph(
            &mut conn,
            &GraphBlocker {
                task_id: ids[0],
                reviewer: "r",
                run_id: "review-run",
                category: "boundary-violation",
                violated_boundary: "child must not absorb sibling scope",
                evidence: &evidence,
                now: 5,
            }
        )
        .unwrap());
        assert!(!block_graph(
            &mut conn,
            &GraphBlocker {
                task_id: ids[0],
                reviewer: "r",
                run_id: "review-run",
                category: "boundary-violation",
                violated_boundary: "child must not absorb sibling scope",
                evidence: &evidence,
                now: 6,
            }
        )
        .unwrap());
        let state: (String, i64, String, String) = conn
            .query_row(
                "SELECT d.state,d.active,source.status,child.status
                 FROM task_decompositions d
                 JOIN tasks source ON source.id=d.source_task_id
                 JOIN tasks child ON child.id=?2 WHERE d.id=?1",
                params![graph, ids[0]],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
            .unwrap();
        assert_eq!(
            state,
            ("blocked".into(), 1, "decomposed".into(), "failed".into())
        );
        assert!(
            crate::tasks::claim(&mut conn, "w", Some(ids[1]), &[], 60, 7)
                .unwrap()
                .is_none()
        );
        let authority: (Option<i64>, Option<i64>, Option<String>) = conn
            .query_row(
                "SELECT c.revoked_at,r.ended_at,r.end_reason FROM run_capabilities c
                 JOIN agent_runs r ON r.id=?2 WHERE c.run_id=?1",
                params!["review-run", agent_run],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .unwrap();
        assert_eq!(authority, (Some(5), Some(5), Some("graph-blocker".into())));
    }

    #[test]
    fn concurrent_graph_blocker_replay_has_one_atomic_winner() {
        use std::sync::{Arc, Barrier};

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("graph-blocker-race.db");
        let mut conn = crate::db::open(&path).unwrap();
        conn.execute(
            "INSERT INTO tasks(title,status,created_by,created_at,updated_at)
             VALUES ('large','open','owner',1,1)",
            [],
        )
        .unwrap();
        let (graph, ids) = make_reviewable_graph(&mut conn);
        add_reviewer_authority(&mut conn, ids[0], "r", "review-run", "reviewer", 4);
        drop(conn);

        let barrier = Arc::new(Barrier::new(2));
        let mut handles = Vec::new();
        for now in [5, 6] {
            let path = path.clone();
            let barrier = Arc::clone(&barrier);
            let task_id = ids[0];
            handles.push(std::thread::spawn(move || {
                let mut conn = crate::db::open(&path).unwrap();
                let evidence = vec!["diff crosses the assigned child boundary".into()];
                barrier.wait();
                block_graph(
                    &mut conn,
                    &GraphBlocker {
                        task_id,
                        reviewer: "r",
                        run_id: "review-run",
                        category: "boundary-violation",
                        violated_boundary: "parser-only child",
                        evidence: &evidence,
                        now,
                    },
                )
                .unwrap()
            }));
        }
        let winners = handles
            .into_iter()
            .map(|handle| handle.join().unwrap())
            .filter(|won| *won)
            .count();
        assert_eq!(winners, 1);

        let conn = crate::db::open(&path).unwrap();
        assert_eq!(
            graph_mutation_state(&conn, graph, ids[0]),
            ("blocked".into(), "failed".into(), 1)
        );
        let live_capabilities: i64 = conn
            .query_row(
                "SELECT count(*) FROM run_capabilities
                 WHERE run_id='review-run' AND revoked_at IS NULL",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(live_capabilities, 0);
    }

    #[test]
    fn graph_blocker_rejects_unknown_revoked_wrong_and_superseded_runs_without_mutation() {
        enum InvalidRun {
            Unknown,
            Revoked,
            WrongRole,
            WrongTask,
            WrongAgent,
            Superseded,
        }
        for case in [
            InvalidRun::Unknown,
            InvalidRun::Revoked,
            InvalidRun::WrongRole,
            InvalidRun::WrongTask,
            InvalidRun::WrongAgent,
            InvalidRun::Superseded,
        ] {
            let mut conn = setup();
            let (graph, ids) = make_reviewable_graph(&mut conn);
            let attempted_run = match case {
                InvalidRun::Unknown => {
                    crate::agent_runs::insert(
                        &conn, ids[0], "r", "reviewer", "model", "high", "codex", 4,
                    )
                    .unwrap();
                    "unknown"
                }
                InvalidRun::Revoked => {
                    add_reviewer_authority(&mut conn, ids[0], "r", "revoked", "reviewer", 4);
                    crate::capabilities::revoke(&mut conn, "revoked", 5).unwrap();
                    "revoked"
                }
                InvalidRun::WrongRole => {
                    add_reviewer_authority(&mut conn, ids[0], "r", "worker-run", "worker", 4);
                    "worker-run"
                }
                InvalidRun::WrongTask => {
                    crate::agent_runs::insert(
                        &conn, ids[0], "r", "reviewer", "model", "high", "codex", 4,
                    )
                    .unwrap();
                    crate::capabilities::issue(&mut conn, "other-task", ids[1], "r", "reviewer", 4)
                        .unwrap();
                    "other-task"
                }
                InvalidRun::WrongAgent => {
                    crate::agent_runs::insert(
                        &conn, ids[0], "r", "reviewer", "model", "high", "codex", 4,
                    )
                    .unwrap();
                    crate::capabilities::issue(
                        &mut conn,
                        "other-agent",
                        ids[0],
                        "impostor",
                        "reviewer",
                        4,
                    )
                    .unwrap();
                    "other-agent"
                }
                InvalidRun::Superseded => {
                    add_reviewer_authority(&mut conn, ids[0], "r", "old-run", "reviewer", 4);
                    add_reviewer_authority(&mut conn, ids[0], "r", "new-run", "reviewer", 5);
                    "old-run"
                }
            };
            let before = graph_mutation_state(&conn, graph, ids[0]);
            let evidence = vec!["concrete repository evidence".into()];
            assert!(!block_graph(
                &mut conn,
                &GraphBlocker {
                    task_id: ids[0],
                    reviewer: "r",
                    run_id: attempted_run,
                    category: "boundary-violation",
                    violated_boundary: "assigned boundary",
                    evidence: &evidence,
                    now: 10,
                }
            )
            .unwrap());
            assert_eq!(graph_mutation_state(&conn, graph, ids[0]), before);
        }
    }

    #[test]
    fn graph_blocker_rejects_nul_in_every_text_field_without_mutation() {
        for field in 0..5 {
            let mut conn = setup();
            let (graph, ids) = make_reviewable_graph(&mut conn);
            add_reviewer_authority(&mut conn, ids[0], "r", "review-run", "reviewer", 4);
            let mut reviewer = "r".to_string();
            let mut run_id = "review-run".to_string();
            let mut category = "boundary-violation".to_string();
            let mut boundary = "assigned boundary".to_string();
            let mut evidence = vec!["concrete repository evidence".to_string()];
            match field {
                0 => reviewer.push('\0'),
                1 => run_id.push('\0'),
                2 => category.push('\0'),
                3 => boundary.push('\0'),
                4 => evidence[0].push('\0'),
                _ => unreachable!(),
            }
            let before = graph_mutation_state(&conn, graph, ids[0]);
            let error = block_graph(
                &mut conn,
                &GraphBlocker {
                    task_id: ids[0],
                    reviewer: &reviewer,
                    run_id: &run_id,
                    category: &category,
                    violated_boundary: &boundary,
                    evidence: &evidence,
                    now: 10,
                },
            )
            .unwrap_err();
            assert!(matches!(error, QuorumError::BadInput(_)));
            assert_eq!(graph_mutation_state(&conn, graph, ids[0]), before);
        }
    }

    #[test]
    fn graph_blocker_core_rejects_unsupported_category_without_mutation() {
        let mut conn = setup();
        let (graph, ids) = make_reviewable_graph(&mut conn);
        add_reviewer_authority(&mut conn, ids[0], "r", "review-run", "reviewer", 4);
        let before = graph_mutation_state(&conn, graph, ids[0]);
        let evidence = vec!["concrete diff evidence".into()];
        assert!(block_graph(
            &mut conn,
            &GraphBlocker {
                task_id: ids[0],
                reviewer: "r",
                run_id: "review-run",
                category: "invented-category",
                violated_boundary: "assigned boundary",
                evidence: &evidence,
                now: 5,
            },
        )
        .is_err());
        assert_eq!(graph_mutation_state(&conn, graph, ids[0]), before);
    }

    #[test]
    fn final_child_merge_completes_graph_and_source_atomically() {
        let mut conn = setup();
        let graph = begin(&mut conn);
        let ids = materialize_graph(
            &mut conn,
            graph,
            1,
            &[child("a", &[]), child("b", &[])],
            1,
            4,
        )
        .unwrap()
        .unwrap();
        assert!(crate::tasks::close_after_merge(&mut conn, ids[0], "merged", 5).unwrap());
        let midway: (String, String) = conn
            .query_row(
                "SELECT d.state,t.status FROM task_decompositions d
                 JOIN tasks t ON t.id=d.source_task_id WHERE d.id=?1",
                [graph],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!(midway, ("active".into(), "decomposed".into()));

        assert!(crate::tasks::close_after_merge(&mut conn, ids[1], "merged", 6).unwrap());
        let completed: (String, i64, String) = conn
            .query_row(
                "SELECT d.state,d.active,t.status FROM task_decompositions d
                 JOIN tasks t ON t.id=d.source_task_id WHERE d.id=?1",
                [graph],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .unwrap();
        assert_eq!(completed, ("completed".into(), 0, "done".into()));
    }

    #[test]
    fn exact_continuation_adoption_completes_incident_graph_and_releases_dependent() {
        let mut fixture = RecoveryFixture::new();
        let recovery_before: (String, String) = fixture
            .conn
            .query_row(
                "SELECT status,refs FROM tasks WHERE id=?1",
                [fixture.recovery],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        fixture
            .conn
            .execute(
                "UPDATE tasks SET depends_on=?2 WHERE id=?1",
                params![
                    fixture.dependent,
                    serde_json::json!([fixture.original]).to_string()
                ],
            )
            .unwrap();

        assert!(fixture.adoption());
        assert_graph_completed(
            &fixture.conn,
            fixture.graph,
            1,
            &[
                fixture.siblings[0],
                fixture.siblings[1],
                fixture.siblings[2],
                fixture.original,
            ],
        );
        let (original_refs, original_provenance): (String, Option<String>) = fixture
            .conn
            .query_row(
                "SELECT refs,completion_provenance FROM tasks WHERE id=?1",
                [fixture.original],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        let original_refs: serde_json::Value = serde_json::from_str(&original_refs).unwrap();
        assert_eq!(original_refs["pr"], RECOVERY_PR);
        assert_eq!(
            original_provenance.as_deref(),
            Some(crate::tasks::COMPLETION_PROVENANCE_MERGED)
        );
        assert_eq!(
            original_refs[crate::tasks::MERGE_COMMIT_SHA_REF],
            RECOVERY_MERGE,
            "the adopted child must preserve the recovery merge commit for dependents"
        );
        assert_eq!(
            original_refs["recovery_delivery"],
            serde_json::json!({
                "source_task": fixture.original,
                "recovery_task": fixture.recovery,
                "pr": RECOVERY_PR,
                "merged_head_sha": RECOVERY_HEAD,
                "merge_commit_sha": RECOVERY_MERGE,
                "adopted_at": 50
            })
        );
        for key in [
            "daemon_parked",
            "daemon_parked_reason",
            "daemon_resume_status",
            "daemon_publication",
        ] {
            assert!(original_refs.get(key).is_none(), "stale {key} survived");
        }
        let recovery_after: (String, String) = fixture
            .conn
            .query_row(
                "SELECT status,refs FROM tasks WHERE id=?1",
                [fixture.recovery],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!(recovery_before, recovery_after);
        assert!(
            crate::tasks::get(&fixture.conn, fixture.dependent)
                .unwrap()
                .unwrap()
                .ready
        );
        assert_eq!(
            crate::tasks::dependency_merge_commits(
                &fixture.conn,
                crate::tasks::get(&fixture.conn, fixture.dependent)
                    .unwrap()
                    .unwrap()
                    .depends_on
                    .as_deref(),
            )
            .unwrap(),
            crate::tasks::DependencyMergeCommitResolution::Resolved(vec![
                crate::tasks::DependencyMergeCommit {
                    task_id: fixture.original,
                    root_dependency_id: fixture.original,
                    pr_number: Some(RECOVERY_PR),
                    merge_commit_sha: Some(RECOVERY_MERGE.into()),
                },
            ])
        );
        let events: (i64, i64) = fixture
            .conn
            .query_row(
                "SELECT
                   count(*) FILTER (WHERE kind='task_done' AND subject=?1),
                   count(*) FILTER (WHERE kind='task_graph_completed' AND subject='task#1')
                 FROM events",
                [format!("task#{}", fixture.original)],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!(events, (1, 1));
        assert_eq!(
            crate::review_followup_graph_eligibility::classify_graph_assessment(
                &fixture.conn,
                fixture.graph,
                "followups-v1",
            )
            .unwrap(),
            crate::review_followup_graph_eligibility::GraphAssessmentEligibility::WaitingInterpretation
        );
    }

    #[test]
    fn exact_continuation_adoption_succeeds_on_blocked_graph_without_completing_it() {
        let mut fixture = RecoveryFixture::new();
        fixture
            .conn
            .execute(
                "UPDATE task_decompositions SET state='blocked' WHERE id=?1",
                [fixture.graph],
            )
            .unwrap();

        assert!(fixture.adoption());

        let state: (String, String, i64, String) = fixture
            .conn
            .query_row(
                "SELECT original.status,graph.state,graph.active,source.status
                 FROM tasks original
                 JOIN task_graph_members member ON member.task_id=original.id
                 JOIN task_decompositions graph ON graph.id=member.graph_id
                 JOIN tasks source ON source.id=graph.source_task_id
                 WHERE original.id=?1",
                [fixture.original],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )
            .unwrap();
        assert_eq!(
            state,
            ("done".into(), "blocked".into(), 1, "decomposed".into())
        );

        let completed_events: i64 = fixture
            .conn
            .query_row(
                "SELECT count(*) FROM events
                 WHERE kind='task_graph_completed' AND subject='task#1'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(completed_events, 0);
    }

    #[test]
    fn explicit_recovery_adopts_final_merged_worker_after_target_resolution() {
        let mut fixture = RecoveryFixture::new();
        fixture
            .conn
            .execute(
                "UPDATE tasks SET status='in-review',reviewer='blocker',assignee='blocker'
                 WHERE id=?1",
                [fixture.original],
            )
            .unwrap();
        add_reviewer_authority(
            &mut fixture.conn,
            fixture.original,
            "blocker",
            "boundary-blocker-run",
            "reviewer",
            50,
        );
        let evidence = vec!["review evidence".into()];
        assert!(block_graph(
            &mut fixture.conn,
            &GraphBlocker {
                task_id: fixture.original,
                reviewer: "blocker",
                run_id: "boundary-blocker-run",
                category: GRAPH_BLOCKER_CATEGORY_BOUNDARY_VIOLATION,
                violated_boundary: "child crossed a safety boundary",
                evidence: &evidence,
                now: 51,
            }
        )
        .unwrap());
        fixture.make_explicit_eligible();
        fixture.add_final_worker_run("merged", 26);

        assert!(fixture.explicit_adoption(90_000));
        assert_graph_completed(
            &fixture.conn,
            fixture.graph,
            1,
            &[
                fixture.siblings[0],
                fixture.siblings[1],
                fixture.siblings[2],
                fixture.original,
            ],
        );
        let (provenance, refs): (Option<String>, String) = fixture
            .conn
            .query_row(
                "SELECT completion_provenance,refs FROM tasks WHERE id=?1",
                [fixture.original],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!(
            provenance.as_deref(),
            Some(crate::tasks::COMPLETION_PROVENANCE_MERGED)
        );
        let refs: serde_json::Value = serde_json::from_str(&refs).unwrap();
        assert_eq!(refs["recovery_delivery"]["recovery_task"], fixture.recovery);
        assert_eq!(refs[crate::tasks::MERGE_COMMIT_SHA_REF], RECOVERY_MERGE);
        assert_eq!(refs["recovery_delivery"]["merged_head_sha"], RECOVERY_HEAD);
        assert_eq!(
            refs["recovery_delivery"]["merge_commit_sha"],
            RECOVERY_MERGE
        );
        let holds: (Option<String>, Option<String>) = fixture
            .conn
            .query_row(
                "SELECT hold_code,hold_summary FROM task_decompositions WHERE id=?1",
                [fixture.graph],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!(holds, (None, None));
    }

    #[test]
    fn explicit_recovery_reactivates_generated_child_failure_after_submitted_handoff() {
        let mut fixture = RecoveryFixture::new();
        fixture.make_explicit_eligible();
        fixture.make_graceful_worker_handoff("submitted", 26);
        fixture.block_on_modern_generated_child_failure();
        fixture
            .conn
            .execute(
                "UPDATE tasks
                 SET status='open',refs=json_set(
                     refs,
                     '$.cx_est',2,
                     '$.cx_size','S',
                     '$.cx_ready',json('true'),
                     '$.cx_not_ready_reason',json('null')
                 )
                 WHERE id=?1",
                [fixture.siblings[0]],
            )
            .unwrap();

        assert!(fixture.explicit_adoption(90_000));
        let state: (String, i64, Option<String>, String, String) = fixture
            .conn
            .query_row(
                "SELECT graph.state,graph.active,graph.hold_code,source.status,child.status
                 FROM tasks child
                 JOIN task_graph_members member ON member.task_id=child.id
                 JOIN task_decompositions graph ON graph.id=member.graph_id
                 JOIN tasks source ON source.id=graph.source_task_id
                 WHERE child.id=?1",
                [fixture.original],
                |row| {
                    Ok((
                        row.get(0)?,
                        row.get(1)?,
                        row.get(2)?,
                        row.get(3)?,
                        row.get(4)?,
                    ))
                },
            )
            .unwrap();
        assert_eq!(
            state,
            ("active".into(), 1, None, "decomposed".into(), "done".into())
        );
        assert_eq!(
            crate::tasks::list_implementation_ready_open(&fixture.conn)
                .unwrap()
                .iter()
                .map(|task| task.id)
                .collect::<Vec<_>>(),
            [fixture.siblings[0]]
        );
    }

    #[test]
    fn explicit_recovery_accepts_awaiting_merge_only_after_handoff_and_merging() {
        let mut fixture = RecoveryFixture::new();
        fixture.make_explicit_eligible();
        fixture.make_graceful_worker_handoff("awaiting_merge", 35);

        assert!(fixture.explicit_adoption(90_000));
        assert_graph_completed(
            &fixture.conn,
            fixture.graph,
            1,
            &[
                fixture.siblings[0],
                fixture.siblings[1],
                fixture.siblings[2],
                fixture.original,
            ],
        );

        let mut fixture = RecoveryFixture::new();
        fixture.make_explicit_eligible();
        fixture.make_graceful_worker_handoff("awaiting_merge", 29);

        assert!(!fixture.explicit_adoption(90_000));
        assert_eq!(
            graph_mutation_state(&fixture.conn, fixture.graph, fixture.original),
            ("active".into(), "failed".into(), 0),
            "a merger after graceful worker cleanup is not its handoff evidence"
        );
    }

    #[test]
    fn explicit_recovery_submitted_handoff_fails_closed_without_exact_timely_evidence() {
        let cases: Vec<(&str, RecoveryEvidenceMutation)> = vec![
            (
                "missing handoff",
                Box::new(|fixture| {
                    fixture
                        .conn
                        .execute(
                            "DELETE FROM events
                             WHERE subject='task#' || ?1 AND kind='task_in_review'",
                            [fixture.recovery],
                        )
                        .unwrap();
                }),
            ),
            (
                "handoff names another worker",
                Box::new(|fixture| {
                    fixture
                        .conn
                        .execute(
                            "UPDATE events SET body='by another-worker'
                             WHERE subject='task#' || ?1 AND kind='task_in_review'",
                            [fixture.recovery],
                        )
                        .unwrap();
                }),
            ),
            (
                "handoff is outside the worker run",
                Box::new(|fixture| fixture.set_worker_handoff(27)),
            ),
            (
                "handoff follows final target resolution",
                Box::new(|fixture| fixture.set_worker_handoff(26)),
            ),
            (
                "submitted worker is not latest",
                Box::new(|fixture| fixture.add_final_worker_run("drain", 27)),
            ),
            (
                "submitted worker is unassigned",
                Box::new(|fixture| {
                    fixture
                        .conn
                        .execute(
                            "UPDATE agent_runs SET role_assignment_id=NULL
                             WHERE id=(SELECT MAX(id) FROM agent_runs
                                       WHERE task_id=?1 AND role='worker' AND sub_role IS NULL)",
                            [fixture.recovery],
                        )
                        .unwrap();
                }),
            ),
            (
                "wrong approved head",
                Box::new(|fixture| {
                    fixture
                        .conn
                        .execute(
                            "UPDATE agent_runs SET review_head_sha=?2
                             WHERE task_id=?1 AND role='reviewer'",
                            params![fixture.recovery, ORIGINAL_HEAD],
                        )
                        .unwrap();
                }),
            ),
            (
                "absent merged provenance",
                Box::new(|fixture| {
                    fixture
                        .conn
                        .execute(
                            "UPDATE tasks SET completion_provenance=NULL WHERE id=?1",
                            [fixture.recovery],
                        )
                        .unwrap();
                }),
            ),
        ];

        for (name, mutate) in cases {
            let mut fixture = RecoveryFixture::new();
            fixture.make_explicit_eligible();
            fixture.make_graceful_worker_handoff("submitted", 26);
            fixture.block_on_modern_generated_child_failure();
            mutate(&mut fixture);

            assert!(!fixture.explicit_adoption(90_000), "{name}");
            let state: (String, String, String, Option<String>, i64, i64, i64) = fixture
                .conn
                .query_row(
                    "SELECT child.status,graph.state,source.status,child.completion_provenance,
                            (SELECT count(*) FROM decomposition_attempts
                             WHERE graph_id=graph.id AND kind='recovery'),
                            (SELECT count(*) FROM events
                             WHERE kind='task_graph_unblocked' AND subject='task#' || child.id),
                            (SELECT count(*) FROM events
                             WHERE kind='task_done' AND subject='task#' || child.id)
                     FROM tasks child
                     JOIN task_graph_members member ON member.task_id=child.id
                     JOIN task_decompositions graph ON graph.id=member.graph_id
                     JOIN tasks source ON source.id=graph.source_task_id
                     WHERE child.id=?1",
                    [fixture.original],
                    |row| {
                        Ok((
                            row.get(0)?,
                            row.get(1)?,
                            row.get(2)?,
                            row.get(3)?,
                            row.get(4)?,
                            row.get(5)?,
                            row.get(6)?,
                        ))
                    },
                )
                .unwrap();
            assert_eq!(
                state,
                (
                    "failed".into(),
                    "blocked".into(),
                    "decomposed".into(),
                    None,
                    0,
                    0,
                    0
                ),
                "{name} must be a clean negative"
            );
        }
    }

    #[test]
    fn automatic_recovery_accepts_graceful_worker_handoffs_with_live_merge_evidence() {
        for (end_reason, ended_at) in [("submitted", 26), ("awaiting_merge", 35)] {
            let mut fixture = RecoveryFixture::new();
            fixture.make_graceful_worker_handoff(end_reason, ended_at);

            assert!(fixture.adoption(), "{end_reason}");
            assert_graph_completed(
                &fixture.conn,
                fixture.graph,
                1,
                &[
                    fixture.siblings[0],
                    fixture.siblings[1],
                    fixture.siblings[2],
                    fixture.original,
                ],
            );
        }
    }

    #[test]
    fn explicit_recovery_reactivates_modern_generated_child_failure_with_unfinished_siblings() {
        let mut fixture = RecoveryFixture::new();
        fixture.make_explicit_eligible();
        fixture.block_on_modern_generated_child_failure();
        fixture
            .conn
            .execute(
                "UPDATE tasks
                 SET status='open',refs=json_set(
                     refs,
                     '$.cx_est',2,
                     '$.cx_size','S',
                     '$.cx_ready',json('true'),
                     '$.cx_not_ready_reason',json('null')
                 )
                 WHERE id=?1",
                [fixture.siblings[0]],
            )
            .unwrap();

        assert!(fixture.explicit_adoption(90_000));
        let state: (String, i64, Option<String>, Option<String>, String) = fixture
            .conn
            .query_row(
                "SELECT graph.state,graph.active,graph.hold_code,graph.hold_summary,source.status
                 FROM task_graph_members member
                 JOIN task_decompositions graph ON graph.id=member.graph_id
                 JOIN tasks source ON source.id=graph.source_task_id
                 WHERE member.task_id=?1",
                [fixture.original],
                |row| {
                    Ok((
                        row.get(0)?,
                        row.get(1)?,
                        row.get(2)?,
                        row.get(3)?,
                        row.get(4)?,
                    ))
                },
            )
            .unwrap();
        assert_eq!(state, ("active".into(), 1, None, None, "decomposed".into()));
        let original_status: String = fixture
            .conn
            .query_row(
                "SELECT status FROM tasks WHERE id=?1",
                [fixture.original],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(original_status, "done");

        let ready = crate::tasks::list_implementation_ready_open(&fixture.conn).unwrap();
        assert_eq!(
            ready.iter().map(|task| task.id).collect::<Vec<_>>(),
            [fixture.siblings[0]]
        );
        assert_eq!(
            crate::tasks::claim(
                &mut fixture.conn,
                "worker",
                Some(fixture.siblings[0]),
                &[],
                60,
                90_001,
            )
            .unwrap()
            .map(|task| task.id),
            Some(fixture.siblings[0])
        );

        let events: (i64, i64) = fixture
            .conn
            .query_row(
                "SELECT count(*) FILTER (WHERE kind='task_done' AND subject=?1),
                        count(*) FILTER (WHERE kind='task_graph_unblocked' AND subject=?1)
                 FROM events",
                [format!("task#{}", fixture.original)],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!(events, (1, 1));
        assert!(!fixture.explicit_adoption(90_002));
        let replay_events: (i64, i64, i64) = fixture
            .conn
            .query_row(
                "SELECT count(*) FILTER (WHERE kind='task_done' AND subject=?1),
                        count(*) FILTER (WHERE kind='task_graph_unblocked' AND subject=?1),
                        (SELECT count(*) FROM decomposition_attempts
                         WHERE graph_id=?2 AND kind='recovery')
                 FROM events",
                params![format!("task#{}", fixture.original), fixture.graph],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .unwrap();
        assert_eq!(replay_events, (1, 1, 1));
        let audit: serde_json::Value = fixture
            .conn
            .query_row(
                "SELECT summary FROM decomposition_attempts
                 WHERE graph_id=?1 AND kind='recovery'",
                [fixture.graph],
                |row| row.get(0),
            )
            .map(|summary: String| serde_json::from_str(&summary).unwrap())
            .unwrap();
        assert_eq!(audit["modern_generated_child_failure"], true);
    }

    #[test]
    fn explicit_recovery_adopts_failed_child_with_pending_siblings() {
        let mut fixture = RecoveryFixture::new();
        fixture.make_explicit_eligible();
        fixture
            .conn
            .execute(
                "UPDATE tasks
                 SET status='open',refs=json_set(
                     refs,
                     '$.cx_est',2,
                     '$.cx_size','S',
                     '$.cx_ready',json('true'),
                     '$.cx_not_ready_reason',json('null')
                 )
                 WHERE id=?1",
                [fixture.siblings[0]],
            )
            .unwrap();

        assert!(fixture.explicit_adoption(90_000));
        let state: (String, String, String) = fixture
            .conn
            .query_row(
                "SELECT original.status,graph.state,source.status
                 FROM tasks original
                 JOIN task_graph_members member ON member.task_id=original.id
                 JOIN task_decompositions graph ON graph.id=member.graph_id
                 JOIN tasks source ON source.id=graph.source_task_id
                 WHERE original.id=?1",
                [fixture.original],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .unwrap();
        assert_eq!(state, ("done".into(), "active".into(), "decomposed".into()));
    }

    #[test]
    fn explicit_recovery_adopts_string_pr_child_with_pending_siblings() {
        let mut fixture = RecoveryFixture::new();
        fixture.store_pr_as_canonical_string();
        fixture
            .conn
            .execute(
                "UPDATE tasks SET completion_provenance=?2 WHERE id=?1",
                params![fixture.recovery, crate::tasks::COMPLETION_PROVENANCE_MERGED],
            )
            .unwrap();
        fixture
            .conn
            .execute(
                "UPDATE pr_targets SET resolved_at=20 WHERE task_id=?1",
                [fixture.recovery],
            )
            .unwrap();
        fixture
            .conn
            .execute(
                "UPDATE tasks
                 SET status='open',refs=json_set(
                     refs,
                     '$.cx_est',2,
                     '$.cx_size','S',
                     '$.cx_ready',json('true'),
                     '$.cx_not_ready_reason',json('null')
                 )
                 WHERE id=?1",
                [fixture.siblings[0]],
            )
            .unwrap();

        assert!(fixture.explicit_adoption(90_000));
        let state: (String, String, String) = fixture
            .conn
            .query_row(
                "SELECT original.status,graph.state,source.status
                 FROM tasks original
                 JOIN task_graph_members member ON member.task_id=original.id
                 JOIN task_decompositions graph ON graph.id=member.graph_id
                 JOIN tasks source ON source.id=graph.source_task_id
                 WHERE original.id=?1",
                [fixture.original],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .unwrap();
        assert_eq!(state, ("done".into(), "active".into(), "decomposed".into()));
    }

    #[test]
    fn explicit_recovery_completes_modern_generated_child_failure_when_final() {
        let mut fixture = RecoveryFixture::new();
        fixture.make_explicit_eligible();
        fixture.block_on_modern_generated_child_failure();

        assert!(fixture.explicit_adoption(90_000));
        assert_graph_completed(
            &fixture.conn,
            fixture.graph,
            1,
            &[
                fixture.siblings[0],
                fixture.siblings[1],
                fixture.siblings[2],
                fixture.original,
            ],
        );
        let events: (i64, i64, i64) = fixture
            .conn
            .query_row(
                "SELECT count(*) FILTER (WHERE kind='task_done' AND subject=?1),
                        count(*) FILTER (WHERE kind='task_graph_completed' AND subject='task#1'),
                        count(*) FILTER (WHERE kind='task_graph_unblocked' AND subject=?1)
                 FROM events",
                [format!("task#{}", fixture.original)],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .unwrap();
        assert_eq!(events, (1, 1, 0));
    }

    #[test]
    fn explicit_recovery_rejects_mismatched_modern_generated_child_failure_evidence() {
        let cases: Vec<(&str, RecoveryEvidenceMutation)> = vec![
            (
                "wrong PR",
                Box::new(|fixture| {
                    fixture
                        .conn
                        .execute(
                            "UPDATE tasks SET continue_pr=?2 WHERE id=?1",
                            params![fixture.recovery, RECOVERY_PR + 1],
                        )
                        .unwrap();
                }),
            ),
            (
                "wrong approved head",
                Box::new(|fixture| {
                    fixture
                        .conn
                        .execute(
                            "UPDATE agent_runs SET review_head_sha=?2
                             WHERE task_id=?1 AND role='reviewer'",
                            params![fixture.recovery, ORIGINAL_HEAD],
                        )
                        .unwrap();
                }),
            ),
            (
                "wrong reviewer verdict",
                Box::new(|fixture| {
                    fixture
                        .conn
                        .execute(
                            "UPDATE agent_runs SET end_reason='verdict:changes'
                             WHERE task_id=?1 AND role='reviewer'",
                            [fixture.recovery],
                        )
                        .unwrap();
                }),
            ),
            (
                "hold names another child",
                Box::new(|fixture| {
                    fixture
                        .conn
                        .execute(
                            "UPDATE task_decompositions
                             SET hold_summary=?2 WHERE id=?1",
                            params![
                                fixture.graph,
                                serde_json::json!({
                                    "affected_task": fixture.siblings[0],
                                    "reason": "another child failed"
                                })
                                .to_string()
                            ],
                        )
                        .unwrap();
                }),
            ),
        ];

        for (name, mutate) in cases {
            let mut fixture = RecoveryFixture::new();
            fixture.make_explicit_eligible();
            fixture.block_on_modern_generated_child_failure();
            mutate(&mut fixture);
            assert!(!fixture.explicit_adoption(90_000), "{name}");
            let state: (String, String, String, i64, i64) = fixture
                .conn
                .query_row(
                    "SELECT child.status,graph.state,source.status,
                            (SELECT count(*) FROM decomposition_attempts
                             WHERE graph_id=graph.id AND kind='recovery'),
                            (SELECT count(*) FROM events
                             WHERE kind='task_graph_unblocked' AND subject='task#' || child.id)
                     FROM tasks child
                     JOIN task_graph_members member ON member.task_id=child.id
                     JOIN task_decompositions graph ON graph.id=member.graph_id
                     JOIN tasks source ON source.id=graph.source_task_id
                     WHERE child.id=?1",
                    [fixture.original],
                    |row| {
                        Ok((
                            row.get(0)?,
                            row.get(1)?,
                            row.get(2)?,
                            row.get(3)?,
                            row.get(4)?,
                        ))
                    },
                )
                .unwrap();
            assert_eq!(
                state,
                ("failed".into(), "blocked".into(), "decomposed".into(), 0, 0)
            );
        }

        let mut fixture = RecoveryFixture::new();
        fixture.make_explicit_eligible();
        fixture.block_on_modern_generated_child_failure();
        assert!(!adopt_explicit_recovery_delivery(
            &mut fixture.conn,
            &ExplicitRecoveryAdoption {
                original_child_id: fixture.siblings[0],
                recovery_task_id: fixture.recovery,
                authorized_by: "operator",
                now: 90_000,
            },
        )
        .unwrap());
        let state: (String, String, String, i64) = fixture
            .conn
            .query_row(
                "SELECT child.status,graph.state,source.status,
                        (SELECT count(*) FROM decomposition_attempts
                         WHERE graph_id=graph.id AND kind='recovery')
                 FROM tasks child
                 JOIN task_graph_members member ON member.task_id=child.id
                 JOIN task_decompositions graph ON graph.id=member.graph_id
                 JOIN tasks source ON source.id=graph.source_task_id
                 WHERE child.id=?1",
                [fixture.original],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )
            .unwrap();
        assert_eq!(
            state,
            ("failed".into(), "blocked".into(), "decomposed".into(), 0)
        );
    }

    #[test]
    fn explicit_recovery_refuses_boundary_block_for_another_child_without_mutation() {
        let mut fixture = RecoveryFixture::new();
        fixture.make_explicit_eligible();
        fixture
            .conn
            .execute(
                "UPDATE task_decompositions
                 SET state='blocked',hold_code=?2,hold_summary=?3
                 WHERE id=?1",
                params![
                    fixture.graph,
                    GRAPH_BLOCKER_CATEGORY_BOUNDARY_VIOLATION,
                    serde_json::json!({
                        "affected_task": fixture.siblings[0],
                        "violated_boundary": "another child crossed a safety boundary",
                        "evidence": ["review evidence"]
                    })
                    .to_string()
                ],
            )
            .unwrap();

        assert!(!fixture.explicit_adoption(90_000));
        let state: (String, String, String, i64) = fixture
            .conn
            .query_row(
                "SELECT child.status,graph.state,source.status,
                        (SELECT count(*) FROM decomposition_attempts
                         WHERE graph_id=graph.id AND kind='recovery'
                           AND reason_code='explicit-delivery-adoption')
                 FROM tasks child
                 JOIN task_graph_members member ON member.task_id=child.id
                 JOIN task_decompositions graph ON graph.id=member.graph_id
                 JOIN tasks source ON source.id=graph.source_task_id
                 WHERE child.id=?1",
                [fixture.original],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )
            .unwrap();
        assert_eq!(
            state,
            ("failed".into(), "blocked".into(), "decomposed".into(), 0)
        );
    }

    #[test]
    fn explicit_recovery_adopts_final_completed_worker_before_target_resolution_after_event_expiry()
    {
        let mut fixture = RecoveryFixture::new();
        fixture.make_explicit_eligible();

        // The automatic path remains bound to live event evidence. The
        // explicit operator path must not revive that discovery mechanism; it
        // authorizes only this exact pair from the durable managed chain.
        assert!(!adopt_recovery_delivery(
            &mut fixture.conn,
            fixture.original,
            fixture.recovery,
            90_000,
        )
        .unwrap());
        assert!(fixture.explicit_adoption(90_000));

        assert_graph_completed(
            &fixture.conn,
            fixture.graph,
            1,
            &[
                fixture.siblings[0],
                fixture.siblings[1],
                fixture.siblings[2],
                fixture.original,
            ],
        );
        assert!(
            crate::tasks::get(&fixture.conn, fixture.dependent)
                .unwrap()
                .unwrap()
                .ready
        );

        let refs: String = fixture
            .conn
            .query_row(
                "SELECT refs FROM tasks WHERE id=?1",
                [fixture.original],
                |row| row.get(0),
            )
            .unwrap();
        let refs: serde_json::Value = serde_json::from_str(&refs).unwrap();
        assert_eq!(refs["recovery_delivery"]["authority"], "explicit-operator");
        assert_eq!(refs["recovery_delivery"]["authorized_by"], "operator");
        assert_eq!(refs["recovery_delivery"]["decomposition_source"], 1);
        assert_eq!(refs["recovery_delivery"]["merged_head_sha"], RECOVERY_HEAD);
        assert_eq!(refs[crate::tasks::MERGE_COMMIT_SHA_REF], RECOVERY_MERGE);
        assert_eq!(
            refs["recovery_delivery"]["merge_commit_sha"],
            RECOVERY_MERGE
        );

        let (reason, summary): (String, String) = fixture
            .conn
            .query_row(
                "SELECT reason_code,summary FROM decomposition_attempts
                 WHERE graph_id=?1 AND kind='recovery'",
                [fixture.graph],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!(reason, "explicit-delivery-adoption");
        let summary: serde_json::Value = serde_json::from_str(&summary).unwrap();
        assert_eq!(summary["decomposition_source"], 1);
        assert_eq!(summary["original_child"], fixture.original);
        assert_eq!(summary["recovery_task"], fixture.recovery);
        assert_eq!(summary["authorized_by"], "operator");

        assert!(!fixture.explicit_adoption(90_001));
        let audit_count: i64 = fixture
            .conn
            .query_row(
                "SELECT count(*) FROM decomposition_attempts
                 WHERE graph_id=?1 AND kind='recovery'
                   AND reason_code='explicit-delivery-adoption'",
                [fixture.graph],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(audit_count, 1, "replay must not duplicate provenance");
    }

    #[test]
    fn explicit_recovery_repairs_exact_done_pair_missing_merge_provenance_without_lifecycle_mutation(
    ) {
        let mut fixture = RecoveryFixture::new();
        fixture.make_explicit_repair_candidate();

        let before = fixture.done_repair_state();
        let before_refs: serde_json::Value = serde_json::from_str(&before.refs).unwrap();
        let recovery_delivery = before_refs["recovery_delivery"].clone();
        assert!(before_refs
            .get(crate::tasks::MERGE_COMMIT_SHA_REF)
            .is_none());

        assert!(fixture.explicit_adoption(90_000));

        let repaired = fixture.done_repair_state();
        let refs: serde_json::Value = serde_json::from_str(&repaired.refs).unwrap();
        assert_eq!(refs[crate::tasks::MERGE_COMMIT_SHA_REF], RECOVERY_MERGE);
        assert_eq!(refs["recovery_delivery"], recovery_delivery);
        assert_eq!(repaired.updated_at, before.updated_at);
        assert_eq!(repaired.graph_state, before.graph_state);
        assert_eq!(repaired.graph_active, before.graph_active);
        assert_eq!(repaired.source_status, before.source_status);
        assert_eq!(repaired.done_events, before.done_events);
        assert_eq!(repaired.graph_events, before.graph_events);
        assert_eq!(repaired.attempts, before.attempts);

        let depends_on: String = fixture
            .conn
            .query_row(
                "SELECT depends_on FROM tasks WHERE id=?1",
                [fixture.dependent],
                |row| row.get(0),
            )
            .unwrap();
        let commits = match crate::tasks::dependency_merge_commits(&fixture.conn, Some(&depends_on))
            .unwrap()
        {
            crate::tasks::DependencyMergeCommitResolution::Resolved(commits) => commits,
            crate::tasks::DependencyMergeCommitResolution::Unresolved { reason } => {
                panic!("expected resolved recovery dependency: {reason}")
            }
        };
        assert_eq!(commits.len(), 1);
        assert_eq!(commits[0].task_id, fixture.original);
        assert_eq!(commits[0].merge_commit_sha.as_deref(), Some(RECOVERY_MERGE));

        assert!(!fixture.explicit_adoption(90_001));
        assert_eq!(fixture.done_repair_state(), repaired);
    }

    #[test]
    fn explicit_recovery_done_pair_repair_rejects_mismatched_or_invalid_evidence_without_mutation()
    {
        let cases: Vec<(&str, RecoveryEvidenceMutation)> = vec![
            (
                "recovery delivery names another task",
                Box::new(|fixture| {
                    fixture
                        .conn
                        .execute(
                            "UPDATE tasks SET refs=json_set(
                                 refs,'$.recovery_delivery.recovery_task',?2
                             ) WHERE id=?1",
                            params![fixture.original, fixture.recovery + 1],
                        )
                        .unwrap();
                }),
            ),
            (
                "recovery delivery names another approved head",
                Box::new(|fixture| {
                    fixture
                        .conn
                        .execute(
                            "UPDATE tasks SET refs=json_set(
                                 refs,'$.recovery_delivery.merged_head_sha',?2
                             ) WHERE id=?1",
                            params![fixture.original, ORIGINAL_HEAD],
                        )
                        .unwrap();
                }),
            ),
            (
                "conflicting projected merge provenance",
                Box::new(|fixture| {
                    fixture
                        .conn
                        .execute(
                            "UPDATE tasks SET refs=json_set(
                                 refs,'$.recovery_delivery.merge_commit_sha',
                                 'dddddddddddddddddddddddddddddddddddddddd'
                             ) WHERE id=?1",
                            [fixture.original],
                        )
                        .unwrap();
                }),
            ),
            (
                "malformed projected merge provenance",
                Box::new(|fixture| {
                    fixture
                        .conn
                        .execute(
                            "UPDATE tasks SET refs=json_set(
                                 refs,'$.recovery_delivery.merge_commit_sha','not-a-merge-commit'
                             ) WHERE id=?1",
                            [fixture.original],
                        )
                        .unwrap();
                }),
            ),
            (
                "conflicting top-level merge provenance",
                Box::new(|fixture| {
                    fixture
                        .conn
                        .execute(
                            "UPDATE tasks SET refs=json_set(
                                 refs,'$.merge_commit_sha',
                                 'dddddddddddddddddddddddddddddddddddddddd'
                             ) WHERE id=?1",
                            [fixture.original],
                        )
                        .unwrap();
                }),
            ),
            (
                "missing recovery merge commit",
                Box::new(|fixture| fixture.set_recovery_merge_commit_sha(None)),
            ),
            (
                "malformed recovery merge commit",
                Box::new(|fixture| {
                    fixture.set_recovery_merge_commit_sha(Some("not-a-merge-commit"));
                }),
            ),
            (
                "recovery merge commit has an embedded NUL",
                Box::new(|fixture| {
                    fixture.set_recovery_merge_commit_sha(Some(&format!(
                        "{RECOVERY_MERGE}\0trailing"
                    )));
                }),
            ),
        ];

        for (name, mutate) in cases {
            let mut fixture = RecoveryFixture::new();
            fixture.make_explicit_repair_candidate();
            mutate(&mut fixture);
            let before = fixture.done_repair_state();

            assert!(!fixture.explicit_adoption(90_000), "{name}");
            assert_eq!(
                fixture.done_repair_state(),
                before,
                "{name} partially repaired the child"
            );
        }
    }

    #[test]
    fn explicit_recovery_adopts_exact_legacy_prepublication_failure_on_source_target() {
        let mut fixture = RecoveryFixture::new();
        fixture.make_legacy_prepublication_eligible();

        assert!(fixture.explicit_adoption(90_000));
        assert_graph_completed(
            &fixture.conn,
            fixture.graph,
            1,
            &[
                fixture.siblings[0],
                fixture.siblings[1],
                fixture.siblings[2],
                fixture.original,
            ],
        );
        let (refs, attempt): (String, String) = fixture
            .conn
            .query_row(
                "SELECT child.refs,attempt.summary
                 FROM tasks child
                 JOIN task_graph_members member ON member.task_id=child.id
                 JOIN decomposition_attempts attempt ON attempt.graph_id=member.graph_id
                 WHERE child.id=?1 AND attempt.kind='recovery'",
                [fixture.original],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        let refs: serde_json::Value = serde_json::from_str(&refs).unwrap();
        let attempt: serde_json::Value = serde_json::from_str(&attempt).unwrap();
        assert!(refs.get("daemon_publication").is_none());
        assert_eq!(refs["recovery_delivery"]["legacy_prepublication"], true);
        assert_eq!(
            refs["recovery_delivery"]["original_publication_sha"],
            ORIGINAL_HEAD
        );
        assert_eq!(attempt["legacy_prepublication"], true);
        assert_eq!(attempt["original_publication_sha"], ORIGINAL_HEAD);
    }

    #[test]
    fn explicit_legacy_prepublication_recovery_fails_closed_on_mismatched_evidence() {
        let cases: Vec<(&str, RecoveryEvidenceMutation)> = vec![
            (
                "recovery landed off the source target",
                Box::new(|fixture| {
                    fixture
                        .conn
                        .execute(
                            "UPDATE tasks SET target_branch='develop' WHERE id=?1",
                            [fixture.recovery],
                        )
                        .unwrap();
                }),
            ),
            (
                "recovery predates the stale child state",
                Box::new(|fixture| {
                    fixture
                        .conn
                        .execute(
                            "UPDATE tasks SET created_at=1 WHERE id=?1",
                            [fixture.recovery],
                        )
                        .unwrap();
                }),
            ),
            (
                "publication branch is not task scoped",
                Box::new(|fixture| {
                    fixture
                        .conn
                        .execute(
                            "UPDATE tasks
                             SET refs=json_set(refs,'$.daemon_publication.branch','daemon/wrong')
                             WHERE id=?1",
                            [fixture.original],
                        )
                        .unwrap();
                }),
            ),
            (
                "publication branch has a non-daemon prefix",
                Box::new(|fixture| {
                    fixture.rewrite_legacy_prepublication_branch(&format!(
                        "feature/unrelated-t{}",
                        fixture.original
                    ));
                }),
            ),
            (
                "publication branch has an empty author slug",
                Box::new(|fixture| {
                    fixture.rewrite_legacy_prepublication_branch(&format!(
                        "daemon/-t{}",
                        fixture.original
                    ));
                }),
            ),
            (
                "publication branch nests an extra path segment",
                Box::new(|fixture| {
                    fixture.rewrite_legacy_prepublication_branch(&format!(
                        "daemon/worker/nested-t{}",
                        fixture.original
                    ));
                }),
            ),
            (
                "publication branch has whitespace in the author slug",
                Box::new(|fixture| {
                    fixture.rewrite_legacy_prepublication_branch(&format!(
                        "daemon/bad slug-t{}",
                        fixture.original
                    ));
                }),
            ),
            (
                "publication branch has uppercase in the author slug",
                Box::new(|fixture| {
                    fixture.rewrite_legacy_prepublication_branch(&format!(
                        "daemon/BadSlug-t{}",
                        fixture.original
                    ));
                }),
            ),
            (
                "publication branch has a dot in the author slug",
                Box::new(|fixture| {
                    fixture.rewrite_legacy_prepublication_branch(&format!(
                        "daemon/bad.slug-t{}",
                        fixture.original
                    ));
                }),
            ),
            (
                "publication branch has another invalid author character",
                Box::new(|fixture| {
                    fixture.rewrite_legacy_prepublication_branch(&format!(
                        "daemon/bad~slug-t{}",
                        fixture.original
                    ));
                }),
            ),
            (
                "publication branch has an embedded NUL",
                Box::new(|fixture| {
                    fixture.rewrite_legacy_prepublication_branch(&format!(
                        "daemon/pivot-sma1-t{}\0trailing",
                        fixture.original
                    ));
                    let nul_position: i64 = fixture
                        .conn
                        .query_row(
                            "SELECT instr(json_extract(refs,'$.daemon_publication.branch'),char(0))
                             FROM tasks WHERE id=?1",
                            [fixture.original],
                            |row| row.get(0),
                        )
                        .unwrap();
                    assert_ne!(nul_position, 0, "fixture must persist the branch NUL");
                }),
            ),
            (
                "publication SHA has an embedded NUL",
                Box::new(|fixture| {
                    fixture.rewrite_legacy_prepublication_local_sha(&format!(
                        "{}\0trailing",
                        ORIGINAL_HEAD
                    ));
                    let nul_position: i64 = fixture
                        .conn
                        .query_row(
                            "SELECT instr(json_extract(refs,'$.daemon_publication.local_sha'),char(0))
                             FROM tasks WHERE id=?1",
                            [fixture.original],
                            |row| row.get(0),
                        )
                        .unwrap();
                    assert_ne!(nul_position, 0, "fixture must persist the SHA NUL");
                }),
            ),
            (
                "publication advanced beyond intent",
                Box::new(|fixture| {
                    fixture
                        .conn
                        .execute(
                            "UPDATE tasks
                             SET refs=json_set(refs,'$.daemon_publication.pr',?2)
                             WHERE id=?1",
                            params![fixture.original, RECOVERY_PR],
                        )
                        .unwrap();
                }),
            ),
            (
                "legacy hold names a different publication failure",
                Box::new(|fixture| {
                    fixture
                        .conn
                        .execute(
                            "UPDATE task_decompositions
                             SET hold_summary='generated child task #999 failed: daemon-owned publication failed:'
                             WHERE id=?1",
                            [fixture.graph],
                        )
                        .unwrap();
                }),
            ),
        ];

        for (name, mutate) in cases {
            let mut fixture = RecoveryFixture::new();
            fixture.make_legacy_prepublication_eligible();
            mutate(&mut fixture);
            assert!(!fixture.explicit_adoption(90_000), "{name}");
            let state: (String, String, String, i64) = fixture
                .conn
                .query_row(
                    "SELECT child.status,graph.state,source.status,
                            (SELECT count(*) FROM decomposition_attempts
                             WHERE graph_id=graph.id AND kind='recovery')
                     FROM tasks child
                     JOIN task_graph_members member ON member.task_id=child.id
                     JOIN task_decompositions graph ON graph.id=member.graph_id
                     JOIN tasks source ON source.id=graph.source_task_id
                     WHERE child.id=?1",
                    [fixture.original],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
                )
                .unwrap();
            assert_eq!(
                state,
                ("open".into(), "blocked".into(), "decomposed".into(), 0),
                "{name} mutated recovery state"
            );
        }
    }

    #[test]
    fn explicit_recovery_fails_closed_for_inconsistent_durable_evidence() {
        let cases: Vec<(&str, RecoveryEvidenceMutation)> = vec![
            (
                "non-failed child",
                Box::new(|fixture| {
                    fixture
                        .conn
                        .execute(
                            "UPDATE tasks SET status='open' WHERE id=?1",
                            [fixture.original],
                        )
                        .unwrap();
                }),
            ),
            (
                "recovery task not completed",
                Box::new(|fixture| {
                    fixture
                        .conn
                        .execute(
                            "UPDATE tasks SET status='failed' WHERE id=?1",
                            [fixture.recovery],
                        )
                        .unwrap();
                }),
            ),
            (
                "conflicting source provenance",
                Box::new(|fixture| {
                    fixture
                        .conn
                        .execute(
                            "UPDATE tasks SET refs=json_set(refs,'$.source_task',999)
                             WHERE id=?1",
                            [fixture.recovery],
                        )
                        .unwrap();
                }),
            ),
            (
                "wrong PR",
                Box::new(|fixture| {
                    fixture
                        .conn
                        .execute(
                            "UPDATE tasks SET continue_pr=?2 WHERE id=?1",
                            params![fixture.recovery, RECOVERY_PR + 1],
                        )
                        .unwrap();
                }),
            ),
            (
                "wrong repository",
                Box::new(|fixture| {
                    fixture
                        .conn
                        .execute(
                            "UPDATE tasks SET refs=json_set(refs,'$.repo','owner/repo')
                             WHERE id=?1",
                            [fixture.original],
                        )
                        .unwrap();
                    fixture
                        .conn
                        .execute(
                            "UPDATE tasks SET refs=json_set(refs,'$.repo','other/repo')
                             WHERE id=?1",
                            [fixture.recovery],
                        )
                        .unwrap();
                }),
            ),
            (
                "missing publication",
                Box::new(|fixture| {
                    fixture
                        .conn
                        .execute(
                            "UPDATE agent_runs SET end_reason='failed'
                             WHERE task_id=?1 AND role='worker'",
                            [fixture.recovery],
                        )
                        .unwrap();
                }),
            ),
            (
                "latest worker drained",
                Box::new(|fixture| {
                    fixture.add_final_worker_run("drain", 26);
                }),
            ),
            (
                "latest worker failed",
                Box::new(|fixture| {
                    fixture.add_final_worker_run("failed", 26);
                }),
            ),
            (
                "wrong approved head",
                Box::new(|fixture| {
                    fixture
                        .conn
                        .execute(
                            "UPDATE agent_runs SET review_head_sha=?2
                             WHERE task_id=?1 AND role='reviewer'",
                            params![fixture.recovery, "cccccccccccccccccccccccccccccccccccccccc"],
                        )
                        .unwrap();
                }),
            ),
            (
                "missing managed approval",
                Box::new(|fixture| {
                    fixture
                        .conn
                        .execute(
                            "UPDATE agent_runs SET end_reason='completed'
                             WHERE task_id=?1 AND role='reviewer'",
                            [fixture.recovery],
                        )
                        .unwrap();
                }),
            ),
            (
                "missing merge evidence",
                Box::new(|fixture| {
                    fixture
                        .conn
                        .execute(
                            "UPDATE tasks SET completion_provenance=NULL WHERE id=?1",
                            [fixture.recovery],
                        )
                        .unwrap();
                }),
            ),
            (
                "missing recovery merge commit",
                Box::new(|fixture| fixture.set_recovery_merge_commit_sha(None)),
            ),
            (
                "malformed recovery merge commit",
                Box::new(|fixture| {
                    fixture.set_recovery_merge_commit_sha(Some(
                        "not-a-hex-git-commit-sha-not-a-hex-git-commit",
                    ));
                }),
            ),
            (
                "recovery merge commit has an embedded NUL",
                Box::new(|fixture| {
                    fixture.set_recovery_merge_commit_sha(Some(&format!(
                        "{RECOVERY_MERGE}\0trailing"
                    )));
                }),
            ),
            (
                "conflicting original merge provenance",
                Box::new(|fixture| {
                    fixture
                        .conn
                        .execute(
                            "UPDATE tasks SET refs=json_set(
                                 refs,'$.merge_commit_sha',
                                 'dddddddddddddddddddddddddddddddddddddddd'
                             ) WHERE id=?1",
                            [fixture.original],
                        )
                        .unwrap();
                }),
            ),
        ];

        for (name, mutate) in cases {
            let mut fixture = RecoveryFixture::new();
            fixture.make_explicit_eligible();
            mutate(&mut fixture);
            let child_status_before: String = fixture
                .conn
                .query_row(
                    "SELECT status FROM tasks WHERE id=?1",
                    [fixture.original],
                    |row| row.get(0),
                )
                .unwrap();
            assert!(
                !fixture.explicit_adoption(90_000),
                "{name} unexpectedly adopted"
            );
            let state: (String, String, String, i64) = fixture
                .conn
                .query_row(
                    "SELECT child.status,graph.state,source.status,
                            (SELECT count(*) FROM decomposition_attempts
                             WHERE graph_id=graph.id AND kind='recovery'
                               AND reason_code='explicit-delivery-adoption')
                     FROM tasks child
                     JOIN task_graph_members member ON member.task_id=child.id
                     JOIN task_decompositions graph ON graph.id=member.graph_id
                     JOIN tasks source ON source.id=graph.source_task_id
                     WHERE child.id=?1",
                    [fixture.original],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
                )
                .unwrap();
            assert_eq!(
                state.0, child_status_before,
                "{name} partially adopted the child"
            );
            assert_eq!(state.1, "active", "{name} mutated graph state");
            assert_eq!(state.2, "decomposed", "{name} mutated source state");
            assert_eq!(state.3, 0, "{name} persisted recovery authority");
        }
    }

    #[test]
    fn explicit_recovery_rejects_nonmember() {
        let mut fixture = RecoveryFixture::new();
        fixture.make_explicit_eligible();
        fixture
            .conn
            .execute(
                "INSERT INTO tasks(title,status,created_by,created_at,updated_at,refs)
                 VALUES ('not a member','failed','owner',1,1,?1)",
                [serde_json::json!({"pr": RECOVERY_PR}).to_string()],
            )
            .unwrap();
        let nonmember = fixture.conn.last_insert_rowid();
        fixture
            .conn
            .execute(
                "INSERT INTO pr_targets(task_id,pr_number,head_ref,head_sha,is_fork,resolved_at)
                 VALUES (?1,?2,'daemon/original',?3,0,8)",
                params![nonmember, RECOVERY_PR, ORIGINAL_HEAD],
            )
            .unwrap();

        assert!(!adopt_explicit_recovery_delivery(
            &mut fixture.conn,
            &ExplicitRecoveryAdoption {
                original_child_id: nonmember,
                recovery_task_id: fixture.recovery,
                authorized_by: "operator",
                now: 90_000,
            },
        )
        .unwrap());
    }

    #[test]
    fn explicit_recovery_rejects_invalid_operator_identity_without_mutation() {
        for identity in ["", "operator\0forged"] {
            let mut fixture = RecoveryFixture::new();
            fixture.make_explicit_eligible();
            assert!(adopt_explicit_recovery_delivery(
                &mut fixture.conn,
                &ExplicitRecoveryAdoption {
                    original_child_id: fixture.original,
                    recovery_task_id: fixture.recovery,
                    authorized_by: identity,
                    now: 90_000,
                },
            )
            .is_err());
            let state: (String, String, i64) = fixture
                .conn
                .query_row(
                    "SELECT child.status,graph.state,
                            (SELECT count(*) FROM decomposition_attempts
                             WHERE graph_id=graph.id AND kind='recovery')
                     FROM tasks child
                     JOIN task_graph_members member ON member.task_id=child.id
                     JOIN task_decompositions graph ON graph.id=member.graph_id
                     WHERE child.id=?1",
                    [fixture.original],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                )
                .unwrap();
            assert_eq!(state, ("failed".into(), "active".into(), 0));
        }
    }

    #[test]
    fn continuation_adoption_rejects_inconsistent_or_incomplete_evidence_without_mutation() {
        let cases: Vec<(&str, RecoveryEvidenceMutation)> = vec![
            (
                "wrong PR",
                Box::new(|fixture| {
                    fixture
                        .conn
                        .execute(
                            "UPDATE tasks SET continue_pr=?2 WHERE id=?1",
                            params![fixture.recovery, RECOVERY_PR + 1],
                        )
                        .unwrap();
                }),
            ),
            (
                "wrong repository",
                Box::new(|fixture| {
                    fixture
                        .conn
                        .execute(
                            "UPDATE tasks SET refs=json_set(refs,'$.repo','owner/repo') WHERE id=?1",
                            [fixture.original],
                        )
                        .unwrap();
                    fixture
                        .conn
                        .execute(
                            "UPDATE tasks SET refs=json_set(refs,'$.repo','other/repo') WHERE id=?1",
                            [fixture.recovery],
                        )
                        .unwrap();
                }),
            ),
            (
                "wrong source provenance",
                Box::new(|fixture| {
                    fixture
                        .conn
                        .execute(
                            "UPDATE tasks SET refs=json_set(refs,'$.source_task',999) WHERE id=?1",
                            [fixture.recovery],
                        )
                        .unwrap();
                }),
            ),
            (
                "inconsistent authoritative SHA",
                Box::new(|fixture| {
                    fixture
                        .conn
                        .execute(
                            "UPDATE agent_runs SET review_head_sha=?2
                             WHERE task_id=?1 AND role='reviewer'",
                            params![fixture.recovery, "cccccccccccccccccccccccccccccccccccccccc"],
                        )
                        .unwrap();
                }),
            ),
            (
                "unpublished recovery",
                Box::new(|fixture| {
                    fixture
                        .conn
                        .execute(
                            "DELETE FROM events WHERE subject=?1 AND kind='task_in_review'",
                            [format!("task#{}", fixture.recovery)],
                        )
                        .unwrap();
                }),
            ),
            (
                "unmerged recovery",
                Box::new(|fixture| {
                    fixture
                        .conn
                        .execute(
                            "DELETE FROM events WHERE subject=?1 AND kind='task_merging'",
                            [format!("task#{}", fixture.recovery)],
                        )
                        .unwrap();
                }),
            ),
            (
                "publication event expired at the exact adoption boundary",
                Box::new(|fixture| {
                    fixture
                        .conn
                        .execute(
                            "UPDATE events SET expires_at=50
                             WHERE subject=?1 AND kind='task_in_review'",
                            [format!("task#{}", fixture.recovery)],
                        )
                        .unwrap();
                }),
            ),
            (
                "merging event expired at the exact adoption boundary",
                Box::new(|fixture| {
                    fixture
                        .conn
                        .execute(
                            "UPDATE events SET expires_at=50
                             WHERE subject=?1 AND kind='task_merging'",
                            [format!("task#{}", fixture.recovery)],
                        )
                        .unwrap();
                }),
            ),
            (
                "done event expired at the exact adoption boundary",
                Box::new(|fixture| {
                    fixture
                        .conn
                        .execute(
                            "UPDATE events SET expires_at=50
                             WHERE subject=?1 AND kind='task_done'",
                            [format!("task#{}", fixture.recovery)],
                        )
                        .unwrap();
                }),
            ),
            (
                "unreviewed recovery",
                Box::new(|fixture| {
                    fixture
                        .conn
                        .execute(
                            "UPDATE agent_runs SET end_reason='completed'
                             WHERE task_id=?1 AND role='reviewer'",
                            [fixture.recovery],
                        )
                        .unwrap();
                }),
            ),
            (
                "failed recovery",
                Box::new(|fixture| {
                    fixture
                        .conn
                        .execute(
                            "UPDATE tasks SET status='failed' WHERE id=?1",
                            [fixture.recovery],
                        )
                        .unwrap();
                }),
            ),
            (
                "missing recovery merge commit",
                Box::new(|fixture| fixture.set_recovery_merge_commit_sha(None)),
            ),
            (
                "malformed recovery merge commit",
                Box::new(|fixture| {
                    fixture.set_recovery_merge_commit_sha(Some(
                        "not-a-hex-git-commit-sha-not-a-hex-git-commit",
                    ));
                }),
            ),
            (
                "recovery merge commit has an embedded NUL",
                Box::new(|fixture| {
                    fixture.set_recovery_merge_commit_sha(Some(&format!(
                        "{RECOVERY_MERGE}\0trailing"
                    )));
                    let nul_position: i64 = fixture
                        .conn
                        .query_row(
                            "SELECT instr(json_extract(refs,'$.merge_commit_sha'),char(0))
                             FROM tasks WHERE id=?1",
                            [fixture.recovery],
                            |row| row.get(0),
                        )
                        .unwrap();
                    assert_ne!(nul_position, 0, "fixture must persist the merge SHA NUL");
                }),
            ),
            (
                "conflicting original merge provenance",
                Box::new(|fixture| {
                    fixture
                        .conn
                        .execute(
                            "UPDATE tasks SET refs=json_set(
                                 refs,'$.merge_commit_sha',
                                 'dddddddddddddddddddddddddddddddddddddddd'
                             ) WHERE id=?1",
                            [fixture.original],
                        )
                        .unwrap();
                }),
            ),
            (
                "partial graph",
                Box::new(|fixture| {
                    fixture
                        .conn
                        .execute(
                            "UPDATE tasks SET status='open' WHERE id=?1",
                            [fixture.siblings[0]],
                        )
                        .unwrap();
                }),
            ),
        ];

        for (name, mutate) in cases {
            let mut fixture = RecoveryFixture::new();
            mutate(&mut fixture);
            assert!(!fixture.adoption(), "{name} unexpectedly adopted");
            let state: (String, String, String) = fixture
                .conn
                .query_row(
                    "SELECT child.status,graph.state,source.status
                     FROM tasks child
                     JOIN task_graph_members member ON member.task_id=child.id
                     JOIN task_decompositions graph ON graph.id=member.graph_id
                     JOIN tasks source ON source.id=graph.source_task_id
                     WHERE child.id=?1",
                    [fixture.original],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                )
                .unwrap();
            assert_eq!(
                state,
                ("failed".into(), "active".into(), "decomposed".into()),
                "{name} mutated lifecycle state"
            );
            let emitted: i64 = fixture
                .conn
                .query_row(
                    "SELECT count(*) FROM events
                     WHERE kind='task_done' AND subject=?1",
                    [format!("task#{}", fixture.original)],
                    |row| row.get(0),
                )
                .unwrap();
            assert_eq!(emitted, 0, "{name} emitted an adoption event");
        }
    }

    #[test]
    fn continuation_adoption_rejects_nonmember_and_replay() {
        let mut fixture = RecoveryFixture::new();
        fixture
            .conn
            .execute(
                "INSERT INTO tasks(title,status,created_by,created_at,updated_at,refs)
                 VALUES ('not a member','failed','owner',1,1,?1)",
                [serde_json::json!({"pr": RECOVERY_PR}).to_string()],
            )
            .unwrap();
        let nonmember = fixture.conn.last_insert_rowid();
        fixture
            .conn
            .execute(
                "INSERT INTO pr_targets(task_id,pr_number,head_ref,head_sha,is_fork,resolved_at)
                 VALUES (?1,?2,'daemon/original',?3,0,1)",
                params![nonmember, RECOVERY_PR, ORIGINAL_HEAD],
            )
            .unwrap();
        fixture
            .conn
            .execute(
                "UPDATE tasks SET refs=json_set(refs,'$.source_task',?2) WHERE id=?1",
                params![fixture.recovery, nonmember],
            )
            .unwrap();
        assert!(
            !adopt_recovery_delivery(&mut fixture.conn, nonmember, fixture.recovery, 49).unwrap()
        );
        fixture
            .conn
            .execute(
                "UPDATE tasks SET refs=json_set(refs,'$.source_task',?2) WHERE id=?1",
                params![fixture.recovery, fixture.original],
            )
            .unwrap();
        assert!(fixture.adoption());
        assert!(!adopt_recovery_delivery(
            &mut fixture.conn,
            fixture.original,
            fixture.recovery,
            51
        )
        .unwrap());
        let count: i64 = fixture
            .conn
            .query_row(
                "SELECT count(*) FROM events WHERE kind='task_done' AND subject=?1",
                [format!("task#{}", fixture.original)],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(count, 1);
    }

    #[test]
    fn concurrent_exact_continuation_adopters_have_one_winner() {
        use std::sync::{Arc, Barrier};

        for round in 0..8 {
            let fixture = RecoveryFixture::new();
            let barrier = Arc::new(Barrier::new(3));
            let mut handles = Vec::new();
            for _ in 0..2 {
                let path = fixture.db_path.clone();
                let barrier = Arc::clone(&barrier);
                let original = fixture.original;
                let recovery = fixture.recovery;
                handles.push(std::thread::spawn(move || {
                    let mut conn = crate::db::open(&path).unwrap();
                    barrier.wait();
                    adopt_recovery_delivery(&mut conn, original, recovery, 50).unwrap()
                }));
            }
            barrier.wait();
            let outcomes: Vec<bool> = handles
                .into_iter()
                .map(|handle| handle.join().unwrap())
                .collect();
            assert_eq!(
                outcomes.iter().filter(|outcome| **outcome).count(),
                1,
                "round {round}: {outcomes:?}"
            );
            let count: i64 = fixture
                .conn
                .query_row(
                    "SELECT count(*) FROM events WHERE kind='task_done' AND subject=?1",
                    [format!("task#{}", fixture.original)],
                    |row| row.get(0),
                )
                .unwrap();
            assert_eq!(count, 1, "round {round}");
        }
    }

    #[test]
    fn concurrent_explicit_recovery_adopters_have_one_winner() {
        use std::sync::{Arc, Barrier};

        for round in 0..8 {
            let mut fixture = RecoveryFixture::new();
            fixture.make_explicit_eligible();
            let barrier = Arc::new(Barrier::new(3));
            let mut handles = Vec::new();
            for operator in ["operator-a", "operator-b"] {
                let path = fixture.db_path.clone();
                let barrier = Arc::clone(&barrier);
                let original = fixture.original;
                let recovery = fixture.recovery;
                handles.push(std::thread::spawn(move || {
                    let mut conn = crate::db::open(&path).unwrap();
                    barrier.wait();
                    adopt_explicit_recovery_delivery(
                        &mut conn,
                        &ExplicitRecoveryAdoption {
                            original_child_id: original,
                            recovery_task_id: recovery,
                            authorized_by: operator,
                            now: 90_000,
                        },
                    )
                    .unwrap()
                }));
            }
            barrier.wait();
            let outcomes: Vec<bool> = handles
                .into_iter()
                .map(|handle| handle.join().unwrap())
                .collect();
            assert_eq!(
                outcomes.iter().filter(|outcome| **outcome).count(),
                1,
                "round {round}: {outcomes:?}"
            );
            let provenance_count: i64 = fixture
                .conn
                .query_row(
                    "SELECT count(*) FROM decomposition_attempts
                     WHERE graph_id=?1 AND kind='recovery'
                       AND reason_code='explicit-delivery-adoption'",
                    [fixture.graph],
                    |row| row.get(0),
                )
                .unwrap();
            assert_eq!(provenance_count, 1, "round {round}");
        }
    }

    fn assert_graph_completed(conn: &Connection, graph: i64, source: i64, children: &[i64]) {
        let graph_state: (String, i64) = conn
            .query_row(
                "SELECT state,active FROM task_decompositions WHERE id=?1",
                [graph],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!(graph_state, ("completed".into(), 0));
        let source_status: String = conn
            .query_row("SELECT status FROM tasks WHERE id=?1", [source], |row| {
                row.get(0)
            })
            .unwrap();
        assert_eq!(source_status, "done");
        for child in children {
            let status: String = conn
                .query_row("SELECT status FROM tasks WHERE id=?1", [child], |row| {
                    row.get(0)
                })
                .unwrap();
            assert_eq!(status, "done");
        }
    }

    #[test]
    fn merge_succeeded_event_completes_graph_and_source_atomically() {
        let mut conn = setup();
        let graph = begin(&mut conn);
        let ids = materialize_graph(
            &mut conn,
            graph,
            1,
            &[child("a", &[]), child("b", &[])],
            1,
            4,
        )
        .unwrap()
        .unwrap();
        conn.execute("UPDATE tasks SET status='done' WHERE id=?1", [ids[0]])
            .unwrap();
        conn.execute("UPDATE tasks SET status='merging' WHERE id=?1", [ids[1]])
            .unwrap();

        crate::tasks::apply_event(
            &mut conn,
            "system",
            ids[1],
            &crate::lifecycle::Event::MergeSucceeded,
            5,
        )
        .unwrap();

        assert_graph_completed(&conn, graph, 1, &ids);
    }

    #[test]
    fn pr_found_merged_event_completes_graph_and_source_atomically() {
        let mut conn = setup();
        let graph = begin(&mut conn);
        let ids = materialize_graph(
            &mut conn,
            graph,
            1,
            &[child("a", &[]), child("b", &[])],
            1,
            4,
        )
        .unwrap()
        .unwrap();
        conn.execute("UPDATE tasks SET status='done' WHERE id=?1", [ids[0]])
            .unwrap();
        conn.execute("UPDATE tasks SET status='in-review' WHERE id=?1", [ids[1]])
            .unwrap();

        crate::tasks::apply_event(
            &mut conn,
            "system",
            ids[1],
            &crate::lifecycle::Event::PrFoundMerged,
            5,
        )
        .unwrap();

        assert_graph_completed(&conn, graph, 1, &ids);
    }

    #[test]
    fn merge_succeeded_rolls_back_when_graph_source_authority_is_lost() {
        let mut conn = setup();
        let graph = begin(&mut conn);
        let ids = materialize_graph(
            &mut conn,
            graph,
            1,
            &[child("a", &[]), child("b", &[])],
            1,
            4,
        )
        .unwrap()
        .unwrap();
        conn.execute("UPDATE tasks SET status='done' WHERE id=?1", [ids[0]])
            .unwrap();
        conn.execute("UPDATE tasks SET status='merging' WHERE id=?1", [ids[1]])
            .unwrap();
        conn.execute("UPDATE tasks SET status='done' WHERE id=1", [])
            .unwrap();

        let error = match crate::tasks::apply_event(
            &mut conn,
            "system",
            ids[1],
            &crate::lifecycle::Event::MergeSucceeded,
            5,
        ) {
            Ok(_) => panic!("lost source authority must reject final child completion"),
            Err(error) => error,
        };
        assert!(matches!(error, QuorumError::Io(_)));
        let state: (String, i64, String) = conn
            .query_row(
                "SELECT d.state,d.active,t.status FROM task_decompositions d
                 JOIN tasks t ON t.id=?2 WHERE d.id=?1",
                params![graph, ids[1]],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .unwrap();
        assert_eq!(state, ("active".into(), 1, "merging".into()));
    }

    #[test]
    fn manual_close_rejects_active_source_without_mutation() {
        let mut conn = setup();
        let graph = begin(&mut conn);
        let ids = materialize_graph(
            &mut conn,
            graph,
            1,
            &[child("a", &[]), child("b", &[])],
            1,
            4,
        )
        .unwrap()
        .unwrap();

        let error =
            crate::tasks::close_manual(&mut conn, "owner", 1, "obsolete", None, 5).unwrap_err();
        assert!(matches!(error, QuorumError::Usage(_)));
        let state: (String, i64, String) = conn
            .query_row(
                "SELECT d.state,d.active,t.status FROM task_decompositions d
                 JOIN tasks t ON t.id=d.source_task_id WHERE d.id=?1",
                [graph],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .unwrap();
        assert_eq!(state, ("active".into(), 1, "decomposed".into()));
        assert!(ids.iter().all(|id| {
            conn.query_row("SELECT status='open' FROM tasks WHERE id=?1", [id], |row| {
                row.get::<_, bool>(0)
            })
            .unwrap()
        }));
    }

    #[test]
    fn manual_final_child_close_completes_graph_and_source_atomically() {
        let mut conn = setup();
        let graph = begin(&mut conn);
        let ids = materialize_graph(
            &mut conn,
            graph,
            1,
            &[child("a", &[]), child("b", &[])],
            1,
            4,
        )
        .unwrap()
        .unwrap();

        crate::tasks::close_manual(&mut conn, "owner", ids[0], "fixed elsewhere", None, 5)
            .unwrap()
            .unwrap();
        let midway: (String, String) = conn
            .query_row(
                "SELECT d.state,t.status FROM task_decompositions d
                 JOIN tasks t ON t.id=d.source_task_id WHERE d.id=?1",
                [graph],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!(midway, ("active".into(), "decomposed".into()));

        crate::tasks::close_manual(&mut conn, "owner", ids[1], "merged externally", None, 6)
            .unwrap()
            .unwrap();
        assert_graph_completed(&conn, graph, 1, &ids);
    }

    #[test]
    fn real_file_concurrent_child_claims_never_exceed_two() {
        use std::sync::{Arc, Barrier};

        for round in 0..10 {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("quorum.db");
            let mut conn = crate::db::open(&path).unwrap();
            conn.execute(
                "INSERT INTO tasks(title,status,created_by,created_at,updated_at)
                 VALUES ('large','open','owner',1,1)",
                [],
            )
            .unwrap();
            let graph = begin(&mut conn);
            let ids = materialize_graph(
                &mut conn,
                graph,
                1,
                &[child("a", &[]), child("b", &[]), child("c", &[])],
                1,
                4,
            )
            .unwrap()
            .unwrap();
            drop(conn);

            let barrier = Arc::new(Barrier::new(3));
            let handles: Vec<_> = ids
                .into_iter()
                .enumerate()
                .map(|(index, id)| {
                    let path = path.clone();
                    let barrier = Arc::clone(&barrier);
                    std::thread::spawn(move || {
                        let mut conn = crate::db::open(&path).unwrap();
                        barrier.wait();
                        crate::tasks::claim(
                            &mut conn,
                            &format!("w{index}"),
                            Some(id),
                            &[],
                            60,
                            10 + round,
                        )
                        .unwrap()
                        .is_some()
                    })
                })
                .collect();
            let winners = handles
                .into_iter()
                .map(|handle| usize::from(handle.join().unwrap()))
                .sum::<usize>();
            assert_eq!(winners, 2, "round {round}");
        }
    }

    fn working_children(conn: &Connection, ids: &[i64]) -> usize {
        ids.iter()
            .filter(|id| {
                conn.query_row(
                    "SELECT status='working' FROM tasks WHERE id=?1",
                    [id],
                    |r| r.get::<_, bool>(0),
                )
                .unwrap()
            })
            .count()
    }

    fn independent_graph(conn: &mut Connection, children: usize) -> Vec<i64> {
        let graph = begin(conn);
        let keys: Vec<String> = (0..children).map(|i| format!("c{i}")).collect();
        let planned: Vec<PlannedChild> = keys.iter().map(|key| child(key, &[])).collect();
        materialize_graph(conn, graph, 1, &planned, 1, 4)
            .unwrap()
            .unwrap()
    }

    #[test]
    fn graph_children_limit_four_lets_four_independent_children_start() {
        let mut conn = setup();
        let ids = independent_graph(&mut conn, 4);
        for (index, now) in (5..9).enumerate() {
            assert_eq!(
                crate::tasks::list_implementation_ready_open_with_graph_limit(&conn, 4)
                    .unwrap()
                    .len(),
                4 - index,
                "every unclaimed child stays listed below the limit"
            );
            let claimed = crate::tasks::claim_with_graph_limit(
                &mut conn,
                &format!("w{index}"),
                None,
                &[],
                60,
                now,
                4,
            )
            .unwrap()
            .unwrap_or_else(|| panic!("claim {} must win under limit 4", index + 1));
            assert!(ids.contains(&claimed.id));
        }
        assert_eq!(working_children(&conn, &ids), 4);
        // The legacy entry points keep the historical limit of two.
        let mut legacy = setup();
        let legacy_ids = independent_graph(&mut legacy, 4);
        for (index, id) in legacy_ids.iter().enumerate() {
            let won = crate::tasks::claim(&mut legacy, "w", Some(*id), &[], 60, 5)
                .unwrap()
                .is_some();
            assert_eq!(won, index < 2, "legacy claim {index}");
        }
    }

    #[test]
    fn bounded_dashboard_projection_binds_the_supplied_graph_limit() {
        let mut conn = setup();
        let ids = independent_graph(&mut conn, 4);
        for (index, now) in (5..7).enumerate() {
            crate::tasks::claim_with_graph_limit(
                &mut conn,
                &format!("w{index}"),
                None,
                &[],
                60,
                now,
                4,
            )
            .unwrap()
            .unwrap();
        }
        let listed = |conn: &Connection, graph_limit| {
            crate::tasks::list_implementation_ready_open_limited(conn, 20, graph_limit)
                .unwrap()
                .into_iter()
                .map(|task| task.id)
                .collect::<Vec<_>>()
        };
        let dispatchable = crate::tasks::list_implementation_ready_open_with_graph_limit(&conn, 4)
            .unwrap()
            .into_iter()
            .map(|task| task.id)
            .collect::<Vec<_>>();
        assert_eq!(dispatchable.len(), 2);
        assert!(dispatchable.iter().all(|id| ids.contains(id)));
        // With two children working, the dashboard agrees with dispatch at
        // limit 4 and hides the remaining children at limit 2.
        assert_eq!(listed(&conn, 4), dispatchable);
        assert!(listed(&conn, 2).is_empty());
        for bad in [0, -1] {
            assert!(matches!(
                crate::tasks::list_implementation_ready_open_limited(&conn, 20, bad),
                Err(crate::error::QuorumError::Usage(_))
            ));
        }
    }

    #[test]
    fn graph_children_limit_one_serialises_children() {
        let mut conn = setup();
        let ids = independent_graph(&mut conn, 3);
        crate::tasks::claim_with_graph_limit(&mut conn, "w1", Some(ids[0]), &[], 60, 5, 1)
            .unwrap()
            .unwrap();
        assert!(
            crate::tasks::list_implementation_ready_open_with_graph_limit(&conn, 1)
                .unwrap()
                .is_empty(),
            "listing must agree with the claim predicate"
        );
        assert!(
            crate::tasks::claim_with_graph_limit(&mut conn, "w2", Some(ids[1]), &[], 60, 6, 1)
                .unwrap()
                .is_none()
        );
        assert!(
            crate::tasks::claim_with_graph_limit(&mut conn, "w2", None, &["x"], 60, 6, 1)
                .unwrap()
                .is_none()
        );
        conn.execute("UPDATE tasks SET status='done' WHERE id=?1", [ids[0]])
            .unwrap();
        let next = crate::tasks::claim_with_graph_limit(&mut conn, "w2", None, &[], 60, 7, 1)
            .unwrap()
            .expect("a finished child frees the single slot");
        assert!(ids[1..].contains(&next.id));
        assert_eq!(working_children(&conn, &ids), 1);
    }

    #[test]
    fn graph_children_limit_below_one_is_usage_error() {
        let mut conn = setup();
        let ids = independent_graph(&mut conn, 2);
        for bad in [0, -1] {
            assert!(matches!(
                crate::tasks::claim_with_graph_limit(&mut conn, "w", Some(ids[0]), &[], 60, 5, bad),
                Err(crate::error::QuorumError::Usage(_))
            ));
            assert!(matches!(
                crate::tasks::list_implementation_ready_open_with_graph_limit(&conn, bad),
                Err(crate::error::QuorumError::Usage(_))
            ));
        }
        assert_eq!(working_children(&conn, &ids), 0);
    }

    #[test]
    fn real_file_concurrent_child_claims_never_exceed_configured_limit() {
        use std::sync::{Arc, Barrier};

        const CHILDREN: usize = 6;
        for limit in [1_i64, 3, 6] {
            for round in 0..15 {
                let dir = tempfile::tempdir().unwrap();
                let path = dir.path().join("quorum.db");
                let mut conn = crate::db::open(&path).unwrap();
                conn.execute(
                    "INSERT INTO tasks(title,status,created_by,created_at,updated_at)
                     VALUES ('large','open','owner',1,1)",
                    [],
                )
                .unwrap();
                let ids = independent_graph(&mut conn, CHILDREN);
                drop(conn);

                // Twice as many claimers as children: half target a specific
                // child, half use the selector path.
                let barrier = Arc::new(Barrier::new(CHILDREN * 2));
                let handles: Vec<_> = (0..CHILDREN * 2)
                    .map(|index| {
                        let path = path.clone();
                        let barrier = Arc::clone(&barrier);
                        let target = (index < CHILDREN).then(|| ids[index]);
                        std::thread::spawn(move || {
                            let mut conn = crate::db::open(&path).unwrap();
                            barrier.wait();
                            crate::tasks::claim_with_graph_limit(
                                &mut conn,
                                &format!("w{index}"),
                                target,
                                &[],
                                60,
                                10 + round,
                                limit,
                            )
                            .unwrap()
                            .is_some()
                        })
                    })
                    .collect();
                let winners = handles
                    .into_iter()
                    .map(|handle| usize::from(handle.join().unwrap()))
                    .sum::<usize>();
                let conn = crate::db::open(&path).unwrap();
                let working = working_children(&conn, &ids);
                assert_eq!(winners, limit as usize, "limit {limit} round {round}");
                assert_eq!(working, limit as usize, "limit {limit} round {round}");
            }
        }
    }

    /// Task #473 blocker 1: graph member cancellation must refresh the
    /// durable park refs of parked dependents. Ordinary `tasks::update`
    /// wires convergence; `cancel_graph_in_tx` is a separate cancellation
    /// writer and must do the same.
    fn park_dependent(conn: &Connection, dep: i64, dependent: i64) {
        conn.execute(
            "UPDATE tasks SET status='failed', refs=json_object(
                 'daemon_parked', json('true'),
                 'daemon_parked_reason', 'dependency #' || ?2 || ' is terminal-not-done',
                 'daemon_parked_unsatisfiable', json('false'),
                 'daemon_resume_status', 'open'
             ) WHERE id=?1",
            params![dependent, dep],
        )
        .unwrap();
    }

    #[test]
    fn graph_member_cancellation_converges_parked_dependents() {
        let mut conn = setup();
        let graph = begin(&mut conn);
        let ids = materialize_graph(
            &mut conn,
            graph,
            1,
            &[child("a", &[]), child("b", &[])],
            1,
            4,
        )
        .unwrap()
        .unwrap();
        // Create an external dependent parked recoverably on member a.
        let dependent: i64 = conn
            .query_row(
                "INSERT INTO tasks(title,status,created_by,created_at,updated_at,depends_on)
                 VALUES ('external','open','owner',1,1,?1) RETURNING id",
                [format!("[{}]", ids[0])],
                |r| r.get(0),
            )
            .unwrap();
        park_dependent(&conn, ids[0], dependent);
        assert!(cancel_graph(&mut conn, 1, &[], 5).unwrap());
        let refs: String = conn
            .query_row("SELECT refs FROM tasks WHERE id=?1", [dependent], |r| {
                r.get(0)
            })
            .unwrap();
        let refs: serde_json::Value = serde_json::from_str(&refs).unwrap();
        assert_eq!(refs["daemon_parked_unsatisfiable"], true);
        assert_eq!(
            refs["daemon_parked_reason"],
            format!("dependency #{} is cancelled — unsatisfiable", ids[0])
        );
    }

    #[test]
    fn graph_source_cancellation_converges_parked_dependents() {
        let mut conn = setup();
        let graph = begin(&mut conn);
        // Materialize so cancel_graph reaches the source-cancel path.
        let _ = materialize_graph(
            &mut conn,
            graph,
            1,
            &[child("a", &[]), child("b", &[])],
            1,
            4,
        )
        .unwrap()
        .unwrap();
        // A dependent parked recoverably on the graph source (task#1).
        let dependent: i64 = conn
            .query_row(
                "INSERT INTO tasks(title,status,created_by,created_at,updated_at,depends_on)
                 VALUES ('external','open','owner',1,1,'[1]') RETURNING id",
                [],
                |r| r.get(0),
            )
            .unwrap();
        park_dependent(&conn, 1, dependent);
        assert!(cancel_graph(&mut conn, 1, &[], 5).unwrap());
        // Source itself is now cancelled.
        let source_status: String = conn
            .query_row("SELECT status FROM tasks WHERE id=1", [], |r| r.get(0))
            .unwrap();
        assert_eq!(source_status, "cancelled");
        // Dependent's park was converged to unsatisfiable naming the source.
        let refs: String = conn
            .query_row("SELECT refs FROM tasks WHERE id=?1", [dependent], |r| {
                r.get(0)
            })
            .unwrap();
        let refs: serde_json::Value = serde_json::from_str(&refs).unwrap();
        assert_eq!(refs["daemon_parked_unsatisfiable"], true);
        assert_eq!(
            refs["daemon_parked_reason"],
            "dependency #1 is cancelled — unsatisfiable"
        );
    }
}

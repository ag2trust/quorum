//! The shared work queue — lifecycle driven by the transition table in `lifecycle.rs`.
//!
//! Tasks walk through states defined in `lifecycle::Status`: open → working →
//! in-review → merging → done, with a rework loop (in-review ⇄ rework).
//! Terminal states: done, failed, cancelled.
//!
//! Every status change goes: build TaskView → build Event → lifecycle::transition()
//! → persist new status + execute DB-side effects, in one transaction. Process-side
//! effects are returned to the caller.

use crate::db::begin_immediate;
use crate::error::{QuorumError, Result};
use crate::git::{process_empty_dir, HardenedGit, LocalGit, ObjectFormat, WorkspaceMode};
use crate::lifecycle::{Effect, Event, Status, TaskView};
use crate::runner_state::{
    self, ContinuationSlot, InitialWorkerSession, PendingTurn, ProviderBlock,
};
use crate::sweep::SWEEP_LIMIT;
use rusqlite::{params, Connection, OptionalExtension, Row, Transaction};
use serde::Serialize;
use std::sync::Mutex;
use std::time::Duration;

pub const STATUSES: &[&str] = &[
    "open",
    "working",
    "in-review",
    "rework",
    "merging",
    "done",
    "failed",
    "cancelled",
];

pub const DEFAULT_LEASE_TTL_SECS: i64 = 3600;

pub const MAX_RECOVERY_ATTEMPTS: i64 = 3;

pub const PARKED_REF: &str = "daemon_parked";
pub const PARKED_REASON_REF: &str = "daemon_parked_reason";
pub const PARKED_RESUME_STATUS_REF: &str = "daemon_resume_status";
/// The `daemon_parked_reason` of a park on a worker's `needs-info` reaction.
pub const NEEDS_INFO_PARK_REASON: &str = "needs-info";
/// How the next admitted worker of a restored needs-info park resumes:
/// `{"kind":"unanswered"}` after a plain restore, or
/// `{"kind":"answer","note_id":<id>}` after `task-answer`. Consumed in the
/// worker admission transaction ([`consume_pending_resume_tx`]); removed by any
/// later park and by every terminal status write.
pub const PENDING_RESUME_REF: &str = "pending_resume";
/// Who parked the task, when it was not a worker `react`: set to
/// [`RUNNER_BLOCKED_PARKED_BY`] by the external runner's blocked outcome.
/// Cleared wherever the other park refs are, so it never outlives its park.
pub const PARKED_BY_REF: &str = "daemon_parked_by";
pub const RUNNER_BLOCKED_PARKED_BY: &str = "runner-blocked";
/// Byte bound of a runner-blocked park note: the per-note prompt cap, so a
/// later fresh-start prompt shows the question in full.
pub const RUNNER_BLOCKED_NOTE_MAX_BYTES: usize = 4096;
/// The prefix that heads every answer note body.
const ANSWER_NOTE_PREFIX: &str = "answer:\n";
/// Answer text limit: the whole note must fit the 4 KiB per-note prompt cap.
pub const ANSWER_MAX_BYTES: usize = 4096 - ANSWER_NOTE_PREFIX.len();
/// Monotonic, daemon-owned generation incremented by each successful explicit
/// `task-retry`. A live daemon consumes a newer generation to discard only
/// the matching task's in-memory zero-output poison budget.
pub const POISON_RETRY_GENERATION_REF: &str = "poison_retry_generation";
/// Durable "the dependency this park names cannot ever satisfy" bit (#473).
/// Only the dependency-sweep path sets it; every other park path clears it so
/// status's BLOCKED section renders no false unsatisfiable rows.
pub const PARKED_UNSATISFIABLE_REF: &str = "daemon_parked_unsatisfiable";
/// Daemon-side classification of the publication failure that caused a park
/// (#186). Recorded at park time so `retry_parked` can decide whether to
/// abandon a pinned publication intent without inspecting the reason string
/// and without any network call.
pub const PUBLICATION_FAILURE_KIND_REF: &str = "daemon_publication_failure_kind";
/// Publication failed because the pinned PR was closed unmerged. The intent
/// pins a dead PR/branch and retry must abandon it so the next publication
/// attempt mints a fresh branch/PR.
pub const PUBLICATION_FAILURE_KIND_PR_CLOSED: &str = "pr-closed";
/// Publication observed the pinned PR in `MERGED` state. Delivery evidence:
/// the park is terminal and `retry_parked` refuses to restore it. Recorded as
/// a distinct kind so retry stays a pure DB decision (no reason-string parse,
/// no network) and cannot re-park a merged-PR task.
pub const PUBLICATION_FAILURE_KIND_PR_MERGED: &str = "pr-merged";
/// Bounded audit trail written when `retry_parked` abandons a pinned
/// publication intent. Preserves `{pr, branch, local_sha}` so the orphaned
/// PR/branch remains traceable after the daemon mints a fresh delivery.
pub const ABANDONED_PUBLICATION_REF: &str = "abandoned_publication";
pub const CLASSIFIER_POLICY_PARKED_REF: &str = "classifier_policy_parked";
pub const PARKED_REWORK_RETRY_REF: &str = "daemon_rework_retry_requested";
/// One exact remediation replacement is due after a PR-bound remediation
/// worker dies or its lease lapses.  The remediation claim consumes this bit
/// atomically with installing the replacement lease; a later reap writes a
/// fresh bit and spends the bounded recovery budget again.
pub const RECOVERED_REMEDIATION_RETRY_REF: &str = "daemon_recovered_remediation_retry";
/// Durable merge-call admission state. The CLI writes `requested` for an
/// explicit replay; the single daemon atomically advances it to `attempting`
/// before any GitHub/CI call. The live reviewed path also writes `attempting`
/// immediately before its first merge call. A crash or infrastructure failure
/// therefore cannot make an uncertain call eligible for automatic replay.
pub const MERGE_RETRY_REF: &str = "daemon_merge_retry";
pub const MERGE_RETRY_REQUESTED: &str = "requested";
pub const MERGE_RETRY_ATTEMPTING: &str = "attempting";
/// Daemon-owned observation of a merging task's merge-gate checks. Written
/// only while `status='merging'` and removed in the same transaction as every
/// transition out of `merging`. Creators can neither set nor erase it.
pub const MERGE_CHECKS_REF: &str = "merge_checks";
/// Maximum check names retained in one merge-checks snapshot.
pub const MERGE_CHECKS_MAX_NAMES: usize = 20;
/// Maximum characters retained per check name in a merge-checks snapshot.
pub const MERGE_CHECKS_MAX_NAME_CHARS: usize = 120;
/// Maximum corrupt terminal retry rows reconciled in one daemon tick.  The
/// bounded batch makes restart cleanup converge without turning one tick into
/// an unbounded write transaction.
pub const TERMINAL_RETRY_RECONCILE_LIMIT: i64 = 8;
/// Legacy one-shot remediation head-check marker. New terminal parks never
/// write it; restart reconciliation removes it without reviving the task.
pub const PARKED_HEAD_CHECK_REF: &str = "daemon_parked_head_check";
/// Maximum number of body/refs/depends-on edits per task.
pub const MAX_TASK_EDITS: i64 = 3;
pub const CI_REMEDIATION_REQUESTED_REF: &str = "ci_remediation_requested";
pub const CI_REMEDIATION_PR_REF: &str = "ci_remediation_pr";
pub const CI_REMEDIATION_HEAD_SHA_REF: &str = "ci_remediation_head_sha";
pub const CI_REMEDIATION_FEEDBACK_REF: &str = "ci_remediation_feedback";
pub const CI_REMEDIATION_CHECKS_REF: &str = "ci_remediation_checks";
pub const CI_REMEDIATION_ATTEMPTS_REF: &str = "ci_remediation_attempts";
/// Unix second before which the daemon's remediation reconcilers must not try
/// another guarded claim after a lost one (logical read filter, task #614).
pub const REMEDIATION_CLAIM_RETRY_AFTER_REF: &str = "remediation_claim_retry_after";
/// Consecutive lost remediation claims since the last successful claim; it
/// drives the exponential backoff in [`defer_remediation_after_claim_loss`].
pub const REMEDIATION_CLAIM_LOSSES_REF: &str = "remediation_claim_losses";
/// First backoff after a lost remediation claim; doubles per further loss.
pub const REMEDIATION_CLAIM_BACKOFF_BASE_SECS: i64 = 15;
/// Upper bound of the lost-claim backoff.
pub const REMEDIATION_CLAIM_BACKOFF_MAX_SECS: i64 = 300;
/// SQL predicate (unaliased `tasks` row) that is true while the task carries an
/// un-retried worker provider block. Such a task waits for an owner
/// `task-retry`: no daemon remediation claim may run for it (spec: "There is no
/// automatic provider retry for a provider-blocked task").
/// Always 0 or 1 (never NULL), so `NOT {PROVIDER_BLOCKED_CLAUSE}` is safe.
pub const PROVIDER_BLOCKED_CLAUSE: &str = "(COALESCE(json_valid(refs) AND (
    json_type(refs, '$.runner_provider_block') IS NOT NULL
    OR COALESCE(json_type(refs, '$.codex_provider_blocked') = 'true', 0)), 0) = 1)";
pub const COMPLETION_PROVENANCE_MERGED: &str = "merged";
pub const COMPLETION_PROVENANCE_MANUAL: &str = "manual";
/// Exact commit GitHub created when the daemon merged this task's PR. Dependent
/// tasks must prove this commit is present in their fetched base before branch
/// allocation.
pub const MERGE_COMMIT_SHA_REF: &str = "merge_commit_sha";
/// Durable bounded retry state for a dependent whose base ref has not yet
/// propagated the merge commit recorded by one of its prerequisites.
pub const DEPENDENCY_BASE_WAIT_ATTEMPTS_REF: &str = "dependency_base_wait_attempts";
pub const DEPENDENCY_BASE_WAIT_REASON_REF: &str = "dependency_base_wait_reason";
pub const MAX_DEPENDENCY_BASE_WAIT_ATTEMPTS: i64 = 3;
/// A completed decomposition can itself contain completed decomposition
/// sources. Bound recursive dependency provenance expansion so corrupt graph
/// data cannot turn one admission read into unbounded work.
pub const MAX_DEPENDENCY_DECOMPOSITION_DEPTH: usize = 8;

/// Prefix of the durable note recorded on every crash-recovery transition.
pub const WORKER_FAILURE_NOTE_PREFIX: &str = "worker failure, recovery attempt ";
/// Prefix of the durable note recorded when a worker reaped at the busy
/// ceiling is requeued without spending a recovery attempt.
pub const BUSY_CEILING_NOTE_PREFIX: &str =
    "worker stopped at busy ceiling, no recovery attempt charged";
/// Cumulative wall seconds of worker slots reaped at the busy ceiling without
/// a recovery charge since the last delivery handoff. Bounded by
/// `max_task_wall_secs`; cleared with the other round-scoped refs.
pub const BUSY_CEILING_WALL_SECS_REF: &str = "busy_ceiling_wall_secs";
const WORKER_FAILURE_CAUSE_LIMIT: usize = 1024;

/// Upper bound on a worker's `react` reason (bytes), enforced at the CLI and
/// again at the endpoint.
pub const REACT_REASON_MAX_BYTES: usize = 8 * 1024;
/// Bounded excerpt of a reaction reason carried in owner alerts and events.
const PARK_REASON_EXCERPT_CHARS: usize = 300;

/// Validate a `react` reason. `blocked` and `needs-info` require a non-empty
/// reason (it is the only durable carrier of the question or blocker); other
/// states accept an optional one. Text safety (invariant 9): no NUL.
pub fn validate_react_reason(state: &str, reason: Option<&str>) -> Result<Option<String>> {
    let reason = reason.map(str::trim).filter(|r| !r.is_empty());
    if matches!(state, "blocked" | "needs-info") && reason.is_none() {
        return Err(QuorumError::Usage(format!(
            "react --state {state} requires a reason: pass --reason-stdin or --reason-file"
        )));
    }
    if let Some(reason) = reason {
        if reason.contains('\0') {
            return Err(QuorumError::BadInput("embedded NUL byte in reason".into()));
        }
        if reason.len() > REACT_REASON_MAX_BYTES {
            return Err(QuorumError::Usage(format!(
                "react reason is {} bytes; the limit is {REACT_REASON_MAX_BYTES}",
                reason.len()
            )));
        }
    }
    Ok(reason.map(str::to_string))
}

/// The reason attached to the worker's latest reaction, when that reaction is
/// `state`. Reactions are consumed into the journal state (which carries no
/// reason), so the mailbox row stays the durable carrier.
fn latest_reaction_reason(
    conn: &Connection,
    agent: &str,
    task_id: i64,
    state: &str,
) -> Result<Option<String>> {
    let row: Option<(Option<String>, Option<String>)> = conn
        .query_row(
            "SELECT note, feedback FROM mailbox
             WHERE agent=?1 AND kind='task_update' AND task_id=?2
             ORDER BY id DESC LIMIT 1",
            params![agent, task_id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    Ok(row
        .filter(|(note, _)| note.as_deref() == Some(state))
        .and_then(|(_, reason)| reason)
        .filter(|reason| !reason.trim().is_empty()))
}

/// Return the durable poison-retry generation encoded in task refs. Missing
/// and malformed values deliberately read as the legacy generation zero: a
/// malformed external edit can never advance a live daemon's poison budget.
pub fn poison_retry_generation(refs: Option<&str>) -> i64 {
    refs.and_then(|raw| serde_json::from_str::<serde_json::Value>(raw).ok())
        .and_then(|refs| refs.get(POISON_RETRY_GENERATION_REF).cloned())
        .and_then(|value| value.as_i64())
        .filter(|generation| *generation >= 0)
        .unwrap_or(0)
}

fn next_poison_retry_generation(refs: &str) -> Result<i64> {
    let value: serde_json::Value = serde_json::from_str(refs).map_err(|error| {
        QuorumError::Io(format!(
            "invalid task refs while advancing {POISON_RETRY_GENERATION_REF}: {error}"
        ))
    })?;
    let object = value.as_object().ok_or_else(|| {
        QuorumError::Io(format!(
            "invalid task refs while advancing {POISON_RETRY_GENERATION_REF}: expected object"
        ))
    })?;
    let current = match object.get(POISON_RETRY_GENERATION_REF) {
        None => 0,
        Some(value) => value
            .as_i64()
            .filter(|generation| *generation >= 0)
            .ok_or_else(|| {
                QuorumError::Io(format!(
                    "invalid daemon-owned {POISON_RETRY_GENERATION_REF}"
                ))
            })?,
    };
    current
        .checked_add(1)
        .ok_or_else(|| QuorumError::Io(format!("{POISON_RETRY_GENERATION_REF} overflow")))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DependencyMergeCommit {
    pub task_id: i64,
    /// The dependency named directly by the dependent task. This differs from
    /// `task_id` when a completed decomposition source contributes the merge
    /// commits of its completed graph children.
    pub root_dependency_id: i64,
    /// The completed dependency's PR, when durable task metadata associates
    /// one. A missing merge SHA can be recovered from this authoritative PR
    /// before a dependent branch is allocated.
    pub pr_number: Option<i64>,
    pub merge_commit_sha: Option<String>,
}

/// Result of resolving merge provenance for a dependent task's completed
/// prerequisites. A graph inconsistency is an expected fail-closed admission
/// result, not a database failure.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DependencyMergeCommitResolution {
    Resolved(Vec<DependencyMergeCommit>),
    Unresolved { reason: String },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DependencyBaseWaitDisposition {
    Deferred { attempt: i64 },
    Parked { attempt: i64 },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CiRemediationIntent {
    pub pr: i64,
    pub head_sha: String,
    pub feedback: String,
    pub checks: Vec<String>,
    pub attempts: i64,
}

/// Exact daemon-verified publication authority settled with a worker event.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublishedWorkerPublication {
    pub pr: i64,
    pub source_sha: String,
    pub head_ref: String,
    pub expected_remote_sha: Option<String>,
}

pub fn ci_remediation_intent(refs: Option<&str>) -> Result<Option<CiRemediationIntent>> {
    let Some(raw) = refs else {
        return Ok(None);
    };
    let value: serde_json::Value = serde_json::from_str(raw)
        .map_err(|error| QuorumError::Io(format!("invalid persisted refs JSON: {error}")))?;
    if value
        .get(CI_REMEDIATION_REQUESTED_REF)
        .and_then(serde_json::Value::as_bool)
        != Some(true)
    {
        return Ok(None);
    }
    let required_string = |key: &str| {
        value
            .get(key)
            .and_then(serde_json::Value::as_str)
            .filter(|text| !text.is_empty())
            .map(str::to_string)
            .ok_or_else(|| QuorumError::Io(format!("persisted CI remediation is missing {key}")))
    };
    let pr = value
        .get(CI_REMEDIATION_PR_REF)
        .and_then(serde_json::Value::as_i64)
        .filter(|pr| *pr > 0)
        .ok_or_else(|| QuorumError::Io("persisted CI remediation has invalid PR".into()))?;
    let checks = value
        .get(CI_REMEDIATION_CHECKS_REF)
        .and_then(serde_json::Value::as_array)
        .ok_or_else(|| {
            QuorumError::Io("persisted CI remediation is missing failing checks".into())
        })?
        .iter()
        .map(|check| {
            check
                .as_str()
                .map(str::to_string)
                .ok_or_else(|| QuorumError::Io("persisted CI remediation check is not text".into()))
        })
        .collect::<Result<Vec<_>>>()?;
    if checks.is_empty() {
        return Err(QuorumError::Io(
            "persisted CI remediation has no failing checks".into(),
        ));
    }
    Ok(Some(CiRemediationIntent {
        pr,
        head_sha: required_string(CI_REMEDIATION_HEAD_SHA_REF)?,
        feedback: required_string(CI_REMEDIATION_FEEDBACK_REF)?,
        checks,
        attempts: value
            .get(CI_REMEDIATION_ATTEMPTS_REF)
            .and_then(serde_json::Value::as_i64)
            .unwrap_or(0),
    }))
}

/// Body marker for review-only tasks whose approved PR failed to merge (e.g. conflicts).
/// The daemon's orphan-in-review handler detects this and retries merge when the PR
/// becomes MERGEABLE again.
pub const MERGE_BLOCKED_BODY: &str = "daemon:merge-blocked";

/// Daemon-owned refs key marking a review-only task whose PR GitHub reported
/// as conflicting (`DIRTY`) at its recorded head before review; the value is
/// that head. Unlike [`MERGE_BLOCKED_BODY`] it lives in refs, not the body: the
/// review-only contract body must survive for R1/R2, and refs writes do not
/// invalidate classification. There is no approval to re-fire: once the PR is
/// mergeable the daemon clears the key and the normal pre-review CI gate and
/// reviewer path resume.
pub const PRE_REVIEW_MERGE_BLOCKED_REF: &str = "pre_review_merge_blocked";

/// Whether `refs` carry the [`PRE_REVIEW_MERGE_BLOCKED_REF`] marker.
pub fn pre_review_merge_blocked(refs: Option<&str>) -> bool {
    refs.and_then(|refs| serde_json::from_str::<serde_json::Value>(refs).ok())
        .is_some_and(|value| {
            value
                .get(PRE_REVIEW_MERGE_BLOCKED_REF)
                .is_some_and(|head| !head.is_null())
        })
}

/// Park an in-review task as pre-review merge-blocked at `head_sha`. Returns
/// whether a row changed; re-marking the same head is a no-op.
pub fn set_pre_review_merge_block(
    conn: &Connection,
    id: i64,
    head_sha: &str,
    now: i64,
) -> Result<bool> {
    let changed = conn.execute(
        "UPDATE tasks
         SET refs=json_set(COALESCE(refs, '{}'), '$.pre_review_merge_blocked', ?2),
             updated_at=?3
         WHERE id=?1 AND status='in-review'
           AND json_extract(COALESCE(refs, '{}'), '$.pre_review_merge_blocked') IS NOT ?2",
        params![id, head_sha, now],
    )?;
    Ok(changed == 1)
}

/// Clear the [`PRE_REVIEW_MERGE_BLOCKED_REF`] marker. Reads first so the
/// common unblocked case takes no write lock; never touches the body.
pub fn clear_pre_review_merge_block(conn: &Connection, id: i64, now: i64) -> Result<bool> {
    let blocked: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM tasks WHERE id=?1
             AND json_extract(refs, '$.pre_review_merge_blocked') IS NOT NULL)",
        params![id],
        |row| row.get(0),
    )?;
    if !blocked {
        return Ok(false);
    }
    let changed = conn.execute(
        "UPDATE tasks SET refs=json_remove(refs, '$.pre_review_merge_blocked'), updated_at=?2
         WHERE id=?1 AND json_extract(refs, '$.pre_review_merge_blocked') IS NOT NULL",
        params![id, now],
    )?;
    Ok(changed == 1)
}

const KNOWN_EFFORTS: &[&str] = &["medium", "high"];
const KNOWN_COMPLEXITIES: &[&str] = &["1", "2", "3", "4", "5"];

pub fn lease_target(id: i64) -> String {
    format!("task#{id}")
}

fn deactivate_lease(tx: &rusqlite::Transaction, id: i64, now: i64) -> Result<()> {
    tx.execute(
        "UPDATE claims SET active=0 WHERE target=?1 AND active=1 AND expires_at > ?2",
        params![lease_target(id), now],
    )?;
    Ok(())
}

#[derive(Debug, Serialize, PartialEq, Eq)]
pub struct Task {
    pub id: i64,
    pub title: String,
    pub body: Option<String>,
    pub status: String,
    pub priority: i64,
    pub labels: Option<String>,
    pub assignee: Option<String>,
    pub created_by: String,
    pub created_at: i64,
    pub updated_at: i64,
    pub refs: Option<String>,
    pub depends_on: Option<String>,
    pub author: Option<String>,
    pub reviewer: Option<String>,
    pub rework_round: i64,
    pub review_only: bool,
    /// v80: `task-create --review-only`. Reviewers review the PR; Quorum never
    /// reworks it. Always implies `review_only`.
    pub no_rework: bool,
    pub recovery_attempts: i64,
    pub revision: i64,
    pub edit_count: i64,
    pub continue_pr: Option<i64>,
    pub target_branch: Option<String>,
    /// Generated decomposition children are terminal leaves. They dispatch
    /// directly but never become another decomposition source.
    pub terminal_leaf: bool,
    /// Per-task rework ceiling, stamped from the daemon's `max_rework` config at
    /// first ownership. `None` means unstamped — see [`Task::effective_rework_cap`].
    pub rework_cap: Option<i64>,
    pub ready: bool,
}

impl Task {
    /// Resolved rework ceiling: the stamped per-task value, or the compiled
    /// [`crate::lifecycle::REWORK_CAP`] when unstamped (historic or unadopted rows).
    pub fn effective_rework_cap(&self) -> u32 {
        self.rework_cap
            .map(|c| c as u32)
            .unwrap_or(crate::lifecycle::REWORK_CAP)
    }
}

#[derive(Debug, Serialize, PartialEq, Eq)]
pub struct TaskBrief {
    pub id: i64,
    pub title: String,
    pub labels: Option<String>,
    pub priority: i64,
    pub status: String,
    pub assignee: Option<String>,
    pub ready: bool,
    pub depends_on: Option<String>,
    pub author: Option<String>,
    pub reviewer: Option<String>,
    pub rework_round: i64,
    pub recovery_attempts: i64,
    pub continue_pr: Option<i64>,
    pub target_branch: Option<String>,
}

impl From<&Task> for TaskBrief {
    fn from(t: &Task) -> Self {
        TaskBrief {
            id: t.id,
            title: t.title.clone(),
            labels: t.labels.clone(),
            priority: t.priority,
            status: t.status.clone(),
            assignee: t.assignee.clone(),
            ready: t.ready,
            depends_on: t.depends_on.clone(),
            author: t.author.clone(),
            reviewer: t.reviewer.clone(),
            rework_round: t.rework_round,
            recovery_attempts: t.recovery_attempts,
            continue_pr: t.continue_pr,
            target_branch: t.target_branch.clone(),
        }
    }
}

#[derive(Debug, Serialize, PartialEq, Eq)]
pub struct TaskCompact {
    pub id: i64,
    pub status: String,
    pub assignee: Option<String>,
    pub refs: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub continue_pr: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub lease_expires_at: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub note_id: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub suggested_branch: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub suggested_worktree: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub branch_exists: Option<bool>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub effects: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub repo: Option<String>,
}

impl From<&Task> for TaskCompact {
    fn from(t: &Task) -> Self {
        TaskCompact {
            id: t.id,
            status: t.status.clone(),
            assignee: t.assignee.clone(),
            refs: t.refs.clone(),
            continue_pr: t.continue_pr,
            lease_expires_at: None,
            note_id: None,
            suggested_branch: None,
            suggested_worktree: None,
            branch_exists: None,
            effects: Vec::new(),
            repo: None,
        }
    }
}

#[derive(Debug, Serialize, PartialEq, Eq)]
pub struct Note {
    pub id: i64,
    pub ts: i64,
    pub agent: String,
    pub body: String,
}

#[derive(Debug, Serialize, PartialEq, Eq)]
pub struct TaskDetail {
    #[serde(flatten)]
    pub task: Task,
    pub notes: Vec<Note>,
    pub agent_runs: Vec<crate::agent_runs::AgentRun>,
    /// The planner blocker holding this source's decomposition graph, if any.
    /// Absent from JSON when no planner blocker holds a graph.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub planner_hold: Option<PlannerHold>,
}

/// Planner blocker hold reason read from `task_decompositions.hold_code` /
/// `hold_summary` (bounded by `ATTEMPT_SUMMARY_MAX_BYTES` at write time).
#[derive(Debug, Serialize, PartialEq, Eq)]
pub struct PlannerHold {
    pub graph_id: i64,
    pub category: String,
    pub summary: String,
}

#[derive(Default)]
pub struct TaskUpdate<'a> {
    pub status: Option<&'a str>,
    pub body: Option<&'a str>,
    pub refs: Option<&'a str>,
    pub verdict: Option<&'a str>,
    pub depends_on: Option<&'a str>,
    /// Required compare-and-swap token for externally editable task fields.
    pub expected_revision: Option<i64>,
}

#[derive(Debug, PartialEq, Eq)]
pub struct TransitionResult {
    pub task: Task,
    pub effects: Vec<Effect>,
}

pub fn effect_name(e: &Effect) -> String {
    match e {
        Effect::SetAuthor { .. } => "set_author".into(),
        Effect::SetReviewer { .. } => "set_reviewer".into(),
        Effect::SpawnReviewer => "spawn_reviewer".into(),
        Effect::ResumeReviewer => "resume_reviewer".into(),
        Effect::ResumeWorker => "resume_worker".into(),
        Effect::MergePr { .. } => "merge_pr".into(),
        Effect::IncrementReworkRound => "increment_rework_round".into(),
        Effect::NotifyOwner { .. } => "notify_owner".into(),
        Effect::ReleaseLease => "release_lease".into(),
        Effect::ClearAuthor => "clear_author".into(),
        Effect::PostFindingsNote => "post_findings_note".into(),
    }
}

const COLS: &str = "id, title, body, status, priority, labels, assignee, created_by, \
                    created_at, updated_at, refs, depends_on, author, reviewer, \
                    rework_round, review_only, recovery_attempts, revision, edit_count, \
                    continue_pr, target_branch, terminal_leaf, rework_cap, no_rework";

/// SQL predicate over a dependency row aliased `d`: the dependency satisfies
/// its dependents only when it is `done` WITHOUT a daemon-owned
/// `refs.review_outcome`. A review-only (`no_rework`) task that closed on
/// changes requested, CI failure, or merge conflict is `done` but unmerged,
/// so its dependents stay blocked (not parked, not failed) as-is.
macro_rules! dep_satisfied_sql {
    () => {
        "(d.status = 'done' AND (CASE WHEN json_valid(COALESCE(d.refs, '{}')) \
         THEN json_extract(d.refs, '$.review_outcome') END) IS NULL)"
    };
}

/// See [`dep_satisfied_sql`]. Every "dependency satisfied" decision —
/// claim, selection, readiness, status, planner, graph materialization —
/// must use this exact predicate so they cannot drift.
pub const DEP_SATISFIED_PREDICATE: &str = dep_satisfied_sql!();

pub const DEP_READY_CLAUSE: &str = concat!(
    "(depends_on IS NULL OR NOT EXISTS (
    SELECT 1 FROM json_each(depends_on) je
    WHERE NOT EXISTS (
        SELECT 1 FROM tasks d WHERE d.id = je.value AND ",
    dep_satisfied_sql!(),
    "
    )
))"
);

/// SQL shape that is true when the aliased `failed` task row is a retryable
/// daemon park rather than a hard failure: it carries the daemon park marker
/// and a resume status, its dependencies are not unsatisfiable, and it is not
/// a publication park that observed the PR already merged (delivery evidence
/// that `task-retry` refuses). Owner policy: such a park neither holds its
/// decomposition graph nor blocks sibling dispatch; only hard failures do.
/// The park still keeps the graph incomplete (the child is not `done`) and
/// still blocks its own dependents through ordinary dependency readiness.
macro_rules! retryable_daemon_park_sql {
    ($t:literal) => {
        // COALESCE keeps the predicate two-valued: missing keys or NULL refs
        // must read as "not a retryable park", never as SQL NULL, so that
        // `NOT <predicate>` stays true for a hard failure.
        concat!(
            "(COALESCE((json_valid(",
            $t,
            ".refs)
              AND json_extract(",
            $t,
            ".refs,'$.daemon_parked')=1
              AND json_type(",
            $t,
            ".refs,'$.daemon_resume_status')='text'
              AND COALESCE(json_extract(",
            $t,
            ".refs,'$.daemon_parked_unsatisfiable'),0)=0
              AND COALESCE(json_extract(",
            $t,
            ".refs,'$.daemon_publication_failure_kind'),'')!='pr-merged'),0)=1)"
        )
    };
}

/// [`retryable_daemon_park_sql`] over a row aliased `child`, for graph-hold
/// decisions outside this module.
pub(crate) const RETRYABLE_DAEMON_PARK_CHILD_SQL: &str = retryable_daemon_park_sql!("child");

// Generated implementation work has additional graph authority. This exact
// predicate is used both by daemon-side candidate selection and by the
// authoritative claim transaction so the two paths cannot drift. Only a
// hard-failed sibling withholds dispatch; a retryable daemon park does not.
//
// `$limit` is the SQL placeholder (for example `"?4"`) bound to the per-graph
// working-children limit. Each caller binds the same validated value so the
// listing and the claim agree; the placeholder differs only because each
// statement numbers its parameters independently.
macro_rules! graph_implementation_ready_clause {
    ($limit:literal) => {
        concat!(
            "(NOT EXISTS (
    SELECT 1 FROM task_graph_members own_member
    WHERE own_member.task_id=tasks.id
) OR EXISTS (
    SELECT 1
    FROM task_graph_members own_member
    JOIN task_decompositions graph ON graph.id=own_member.graph_id
    JOIN tasks source ON source.id=graph.source_task_id
    WHERE own_member.task_id=tasks.id AND own_member.active=1
      AND graph.state='active' AND graph.active=1
      AND source.status='decomposed'
      AND NOT EXISTS (
          SELECT 1 FROM task_graph_members sibling_member
          JOIN tasks sibling ON sibling.id=sibling_member.task_id
          WHERE sibling_member.graph_id=own_member.graph_id
            AND sibling_member.active=1 AND sibling.status='failed'
            AND NOT ",
            retryable_daemon_park_sql!("sibling"),
            "
      )
      AND ",
            $limit,
            " > (
          SELECT COUNT(*) FROM task_graph_members sibling_member
          JOIN tasks sibling ON sibling.id=sibling_member.task_id
          WHERE sibling_member.graph_id=own_member.graph_id
            AND sibling_member.active=1 AND sibling.status='working'
      )
))"
        )
    };
}

/// Per-graph working-children limit applied by the legacy [`claim`] and
/// [`list_implementation_ready_open`] entry points. The daemon passes its
/// configured `max_graph_children_working` (default: worker `cap`) through the
/// `*_with_graph_limit` variants instead.
pub const DEFAULT_GRAPH_CHILDREN_WORKING_LIMIT: i64 = 2;

fn validate_graph_children_working_limit(limit: i64) -> Result<()> {
    if limit < 1 {
        return Err(QuorumError::Usage(format!(
            "graph working-children limit must be >= 1 (got {limit})"
        )));
    }
    Ok(())
}

/// SQL shape for the only flagged root route that requires decomposition.
/// Missing flags are intentionally equivalent to an empty array.
macro_rules! flagged_large_cx_four_sql {
    () => {
        "(json_extract(refs, '$.cx_size')='L'
          AND json_extract(refs, '$.cx_est')=4
          AND COALESCE(json_array_length(refs, '$.cx_risk_flags'), 0) >= 1)"
    };
}

/// SQL counterpart of the ordinary root-task [`size_is_dispatchable`] policy
/// over the enclosing `tasks` row. `S`/`M` dispatch at any complexity and `L`
/// dispatches at complexity 4 or lower unless it carries a risk flag. Queries
/// for ordinary root implementation work interpolate this fragment instead of
/// restating it, so the SQL and Rust policies cannot drift.
macro_rules! size_dispatch_policy_sql {
    () => {
        concat!(
            "(
    (json_extract(refs, '$.cx_size') IN ('S','M') OR (
        json_extract(refs, '$.cx_size')='L'
        AND json_extract(refs, '$.cx_est') <= 4
        AND NOT ",
            flagged_large_cx_four_sql!(),
            "
    ))
    AND NOT (json_extract(refs, '$.cx_est')=5
             AND json_extract(refs, '$.cx_size')='L')
)",
        )
    };
}
pub(crate) const SIZE_DISPATCH_POLICY_SQL: &str = size_dispatch_policy_sql!();

/// SQL fragment that is true when `tasks.refs` carries a non-null
/// `branch_sync` reference — the daemon-created conflict judgment task
/// bound to a `branch_syncs` row. Kept alongside the direct-dispatch
/// macros so the SQL and Rust skip predicates share a single source.
macro_rules! branch_sync_ref_present_sql {
    () => {
        "(json_valid(COALESCE(refs, '{}')) \
          AND json_type(COALESCE(refs, '{}'), '$.branch_sync') IS NOT NULL \
          AND json_type(COALESCE(refs, '{}'), '$.branch_sync') != 'null')"
    };
}
pub const BRANCH_SYNC_REF_PRESENT_SQL: &str = branch_sync_ref_present_sql!();

/// Planner-routing eligibility over a `tasks` row aliased `t`.
///
/// This is the cx-ready route — `L` at complexity 5, `XL` at complexity 4 or
/// 5, and flagged `L` at complexity 4 — plus the per-task exclusions:
/// review-only, terminal leaf, continuation, a branch-sync ref, and an
/// existing decomposition or graph membership. `id` is qualified because the
/// membership subqueries shadow it; the other `refs` checks stay unqualified
/// and resolve to that same aliased row. The repository-wide counted
/// `max_active_graphs` limit is not part of this predicate. `planning_candidate`
/// applies that limit, and status uses this predicate only to explain a queued
/// task that the limit is holding.
///
/// A branch-sync judgment task bypasses planning exactly like continuation
/// and review-only work. Selecting it would let routed planning reject it
/// every tick while an ordinary decomposable candidate waits behind it.
macro_rules! planner_eligibility_sql {
    () => {
        concat!(
            "(json_valid(t.refs) AND json_extract(t.refs,'$.cx_ready')=1",
            " AND (",
            "(json_extract(t.refs,'$.cx_size')='L' AND json_extract(t.refs,'$.cx_est')=5)",
            " OR (json_extract(t.refs,'$.cx_size')='XL' AND json_extract(t.refs,'$.cx_est') IN (4,5))",
            " OR (json_extract(t.refs,'$.cx_size')='L'",
            " AND json_extract(t.refs,'$.cx_est')=4",
            " AND COALESCE(json_array_length(t.refs, '$.cx_risk_flags'), 0) >= 1)",
            ")",
            " AND t.review_only=0",
            " AND t.terminal_leaf=0",
            " AND t.continue_pr IS NULL",
            " AND NOT ",
            branch_sync_ref_present_sql!(),
            " AND NOT EXISTS (SELECT 1 FROM task_decompositions planner_source",
            " WHERE planner_source.source_task_id=t.id)",
            " AND NOT EXISTS (SELECT 1 FROM task_graph_members planner_member",
            " WHERE planner_member.task_id=t.id))"
        )
    };
}

/// See [`planner_eligibility_sql`]. Planner selection and the status hold
/// reason both interpolate this fragment so the route cannot drift.
pub const PLANNER_ELIGIBILITY_PREDICATE: &str = planner_eligibility_sql!();

// SQL counterpart of the implementation branch in
// `classification_is_dispatchable`. Callers that need implementation work
// additionally require `review_only=0`; continuation tasks, tasks bound to a
// `branch_syncs` conflict row, and terminal leaves remain eligible outside the
// ordinary size policy. Terminal leaves still reject XL, which is disallowed
// when a decomposition plan is accepted.
macro_rules! direct_dispatch_clause_sql {
    () => {
        concat!(
            "(review_only=1 OR continue_pr IS NOT NULL OR ",
            branch_sync_ref_present_sql!(),
            " OR ",
            "(terminal_leaf=1 AND json_extract(refs, '$.cx_size') != 'XL') OR ",
            size_dispatch_policy_sql!(),
            ")"
        )
    };
}
#[cfg(test)]
const DIRECT_DISPATCH_CLAUSE: &str = direct_dispatch_clause_sql!();

// The root routing policy applies only before a task starts. A flagged L/cx4
// task admitted under an older policy must finish its reviewer/rework lifecycle
// rather than becoming stranded: planner selection accepts open tasks only.
const STARTED_TASK_DISPATCH_CLAUSE: &str = concat!(
    "(",
    direct_dispatch_clause_sql!(),
    " OR (status != 'open' AND ",
    flagged_large_cx_four_sql!(),
    "))"
);

fn row_to_task(r: &Row) -> rusqlite::Result<Task> {
    Ok(Task {
        id: r.get(0)?,
        title: r.get(1)?,
        body: r.get(2)?,
        status: r.get(3)?,
        priority: r.get(4)?,
        labels: r.get(5)?,
        assignee: r.get(6)?,
        created_by: r.get(7)?,
        created_at: r.get(8)?,
        updated_at: r.get(9)?,
        refs: r.get(10)?,
        depends_on: r.get(11)?,
        author: r.get(12)?,
        reviewer: r.get(13)?,
        rework_round: r.get(14)?,
        review_only: r.get::<_, i64>(15)? != 0,
        recovery_attempts: r.get(16)?,
        revision: r.get(17)?,
        edit_count: r.get(18)?,
        continue_pr: r.get(19)?,
        target_branch: r.get(20)?,
        terminal_leaf: r.get::<_, i64>(21)? != 0,
        rework_cap: r.get(22)?,
        no_rework: r.get::<_, i64>(23)? != 0,
        ready: false,
    })
}

fn validate_depends_on(s: &str) -> Result<()> {
    serde_json::from_str::<Vec<i64>>(s).map_err(|e| {
        QuorumError::Usage(format!(
            "--depends-on must be a JSON array of task ids (e.g. '[1,3]'): {e}"
        ))
    })?;
    Ok(())
}

fn validate_labels(s: &str) -> Result<()> {
    let labels: Vec<String> = serde_json::from_str(s).map_err(|e| {
        QuorumError::Usage(format!(
            "--labels must be a JSON array of strings (e.g. '[\"tier:opus-46\",\"effort:medium\"]'): {e}"
        ))
    })?;
    for label in &labels {
        if let Some(tier) = label.strip_prefix("tier:") {
            if !tier.is_empty() && crate::model_tiers::model_id_for_tier(tier).is_none() {
                return Err(QuorumError::Usage(format!(
                    "invalid tier '{tier}' in --labels; only {} are accepted",
                    crate::model_tiers::known_tiers(),
                )));
            }
        }
        if let Some(effort) = label.strip_prefix("effort:") {
            if !effort.is_empty() && !KNOWN_EFFORTS.contains(&effort) {
                return Err(QuorumError::Usage(format!(
                    "invalid effort '{effort}' in --labels; only {} are accepted",
                    KNOWN_EFFORTS.join(", ")
                )));
            }
        }
        if let Some(complexity) = label.strip_prefix("complexity:") {
            if !complexity.is_empty() && !KNOWN_COMPLEXITIES.contains(&complexity) {
                return Err(QuorumError::Usage(format!(
                    "invalid complexity '{complexity}' in --labels; only {} are accepted ({})",
                    KNOWN_COMPLEXITIES.join(", "),
                    crate::complexity::rubric_inline(),
                )));
            }
        }
    }
    Ok(())
}

/// Reject task-creator attempts to control daemon-owned routing. Kept separate
/// from structural label validation so migrations and internal compatibility
/// tests can still read and seed historical rows containing these labels.
pub fn validate_creator_labels(labels_json: Option<&str>) -> Result<()> {
    let Some(labels_json) = labels_json else {
        return Ok(());
    };
    let labels: Vec<String> = serde_json::from_str(labels_json).map_err(|e| {
        QuorumError::Usage(format!("--labels must be a JSON array of strings: {e}"))
    })?;
    if let Some(label) = labels.iter().find(|label| {
        ["tier:", "effort:", "complexity:"]
            .iter()
            .any(|prefix| label.starts_with(prefix))
    }) {
        return Err(QuorumError::Usage(format!(
            "label '{label}' is daemon-owned; task creators may not set \
             complexity, model tier, or effort"
        )));
    }
    Ok(())
}

pub fn validate_creator_refs(refs_json: Option<&str>) -> Result<()> {
    let Some(refs_json) = refs_json else {
        return Ok(());
    };
    let value: serde_json::Value = serde_json::from_str(refs_json)
        .map_err(|e| QuorumError::Usage(format!("--refs must be a JSON object: {e}")))?;
    let object = value
        .as_object()
        .ok_or_else(|| QuorumError::Usage("--refs must be a JSON object".into()))?;
    if let Some(key) = object.keys().find(|key| key.starts_with("cx_")) {
        return Err(QuorumError::Usage(format!(
            "refs key '{key}' is classifier-owned; task creators may not set classification"
        )));
    }
    if let Some(key) = object
        .keys()
        .find(|key| key.starts_with("runner_") || key.starts_with("codex_"))
    {
        return Err(QuorumError::Usage(format!(
            "refs key '{key}' is runner-owned; task creators may not set provider state"
        )));
    }
    if object.contains_key("pr") {
        return Err(QuorumError::Usage(
            "refs key 'pr' is daemon-owned; use --review-pr or --continue-pr".into(),
        ));
    }
    if let Some(key) = object.keys().find(|key| is_review_outcome_ref(key)) {
        return Err(QuorumError::Usage(format!(
            "refs key '{key}' is daemon-owned review-only outcome state"
        )));
    }
    if object.contains_key("source_task") {
        return Err(QuorumError::Usage(
            "refs key 'source_task' is daemon-owned recovery provenance".into(),
        ));
    }
    if object.contains_key(MERGE_COMMIT_SHA_REF) {
        return Err(QuorumError::Usage(format!(
            "refs key '{MERGE_COMMIT_SHA_REF}' is daemon-owned merge provenance"
        )));
    }
    if object.contains_key(MERGE_RETRY_REF) {
        return Err(QuorumError::Usage(format!(
            "refs key '{MERGE_RETRY_REF}' is daemon-owned; use task-retry"
        )));
    }
    if object.contains_key(POISON_RETRY_GENERATION_REF) {
        return Err(QuorumError::Usage(format!(
            "refs key '{POISON_RETRY_GENERATION_REF}' is daemon-owned; use task-retry"
        )));
    }
    if object.contains_key(MERGE_CHECKS_REF) {
        return Err(QuorumError::Usage(format!(
            "refs key '{MERGE_CHECKS_REF}' is daemon-owned merge-gate state"
        )));
    }
    if object.contains_key(PRE_REVIEW_MERGE_BLOCKED_REF) {
        return Err(QuorumError::Usage(format!(
            "refs key '{PRE_REVIEW_MERGE_BLOCKED_REF}' is daemon-owned pre-review merge-block state"
        )));
    }
    Ok(())
}

/// Merge-gate check state recorded in [`MergeChecksSnapshot::state`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum MergeChecksState {
    /// Required checks have not all completed.
    Pending,
    /// At least one required check failed.
    Failing,
    /// Checks passed; the task is awaiting its merge call.
    Passed,
}

impl MergeChecksState {
    pub fn as_str(self) -> &'static str {
        match self {
            MergeChecksState::Pending => "pending",
            MergeChecksState::Failing => "failing",
            MergeChecksState::Passed => "passed",
        }
    }
}

/// Daemon-owned `refs.merge_checks` snapshot. `since` is when the current
/// `state` was first observed; `observed_at` is the latest observation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, serde::Deserialize)]
pub struct MergeChecksSnapshot {
    pub state: MergeChecksState,
    pub checks: Vec<String>,
    pub since: i64,
    pub observed_at: i64,
}

/// Tolerant reader for `refs.merge_checks`. Absent, malformed, or
/// non-object refs return `None` so readers can fall back.
pub fn merge_checks_of(refs: Option<&str>) -> Option<MergeChecksSnapshot> {
    let mut value: serde_json::Value = serde_json::from_str(refs?).ok()?;
    let snapshot = value.as_object_mut()?.remove(MERGE_CHECKS_REF)?;
    serde_json::from_value(snapshot).ok()
}

/// Bound check names for durable storage: drop NUL, replace other control
/// characters, cap each name's length, skip blanks, and keep at most
/// [`MERGE_CHECKS_MAX_NAMES`].
fn bound_merge_check_names(checks: &[String]) -> Vec<String> {
    checks
        .iter()
        .filter_map(|name| {
            let bounded: String = name
                .chars()
                .filter(|ch| *ch != '\0')
                .map(|ch| if ch.is_control() { ' ' } else { ch })
                .take(MERGE_CHECKS_MAX_NAME_CHARS)
                .collect();
            let trimmed = bounded.trim();
            (!trimmed.is_empty()).then(|| trimmed.to_string())
        })
        .take(MERGE_CHECKS_MAX_NAMES)
        .collect()
}

/// Record the daemon's latest merge-gate check observation for a merging
/// task in one short write transaction. `since` survives repeated writes of
/// the same state and resets when the state changes; `observed_at` always
/// advances to `now`. Returns `Ok(false)` — a clean negative — when the task
/// is not `merging` (or its refs are not valid JSON).
pub fn set_merge_checks_snapshot(
    conn: &mut Connection,
    id: i64,
    state: MergeChecksState,
    checks: &[String],
    now: i64,
) -> Result<bool> {
    let checks_json = serde_json::to_string(&bound_merge_check_names(checks))
        .map_err(|e| QuorumError::Io(format!("serialize merge checks: {e}")))?;
    let tx = begin_immediate(conn)?;
    let changed = tx.execute(
        "UPDATE tasks
         SET refs=json_set(
             COALESCE(refs, '{}'),
             '$.merge_checks',
             json_object(
                 'state', ?2,
                 'checks', json(?3),
                 'since', CASE
                     WHEN json_extract(COALESCE(refs, '{}'), '$.merge_checks.state')=?2
                      AND json_type(COALESCE(refs, '{}'), '$.merge_checks.since')='integer'
                     THEN json_extract(COALESCE(refs, '{}'), '$.merge_checks.since')
                     ELSE ?4
                 END,
                 'observed_at', ?4
             )
         )
         WHERE id=?1 AND status='merging'
           AND (refs IS NULL OR json_valid(refs))",
        params![id, state.as_str(), checks_json, now],
    )?;
    tx.commit()?;
    Ok(changed == 1)
}

/// Remove the daemon-owned merge-checks snapshot. Returns `Ok(false)` when
/// no snapshot was present.
pub fn clear_merge_checks_snapshot(conn: &mut Connection, id: i64) -> Result<bool> {
    let tx = begin_immediate(conn)?;
    let changed = clear_merge_checks_tx(&tx, id)?;
    tx.commit()?;
    Ok(changed)
}

/// Durable marker that the pending remediation turn asks the worker to merge
/// the PR's base. It stores the exact feedback it marks, so a later rework
/// that rewrites the pending turn without touching this key can never inherit
/// it: restart recovery treats the turn as merge-base only while the marker
/// equals the feedback it is about to replay, and then refreshes the base with
/// daemon credentials before feeding the sticky worker.
pub const MERGE_BASE_REMEDIATION_FEEDBACK_REF: &str = "merge_base_remediation_feedback";

/// Set (`Some`) or clear (`None`) [`MERGE_BASE_REMEDIATION_FEEDBACK_REF`]
/// inside the caller's lifecycle transaction.
fn mark_merge_base_remediation_tx(
    conn: &Connection,
    id: i64,
    feedback: Option<&str>,
) -> Result<()> {
    match feedback {
        Some(feedback) => conn.execute(
            "UPDATE tasks SET refs=json_set(COALESCE(refs, '{}'), '$.merge_base_remediation_feedback', ?2)
             WHERE id=?1 AND status='rework'",
            params![id, feedback],
        )?,
        None => conn.execute(
            "UPDATE tasks SET refs=json_remove(refs, '$.merge_base_remediation_feedback')
             WHERE id=?1 AND json_valid(refs)
               AND json_type(refs, '$.merge_base_remediation_feedback') IS NOT NULL",
            params![id],
        )?,
    };
    Ok(())
}

/// In-transaction clear used by every core transition out of `merging`.
fn clear_merge_checks_tx(conn: &Connection, id: i64) -> Result<bool> {
    let changed = conn.execute(
        "UPDATE tasks SET refs=json_remove(refs, '$.merge_checks')
         WHERE id=?1 AND json_valid(refs)
           AND json_type(refs, '$.merge_checks') IS NOT NULL",
        params![id],
    )?;
    Ok(changed == 1)
}

/// The daemon-owned review-only close outcome (`changes_requested`,
/// `ci_failed`, `merge_conflict`) recorded on a task's refs, if any. A `done`
/// task carrying one closed without merge and does not satisfy dependents.
pub fn review_outcome_of(refs: Option<&str>) -> Option<String> {
    let value: serde_json::Value = serde_json::from_str(refs?).ok()?;
    value
        .get(REVIEW_OUTCOME_REF)
        .filter(|outcome| !outcome.is_null())
        .map(|outcome| match outcome.as_str() {
            Some(text) => text.to_string(),
            None => outcome.to_string(),
        })
}

/// Daemon-owned `--review-only` outcome keys (`review_outcome*`), including
/// the REQUEST_CHANGES outbox state. Creators can neither set nor erase them.
fn is_review_outcome_ref(key: &str) -> bool {
    key.starts_with(REVIEW_OUTCOME_REF)
}

fn strip_review_outcome_refs(map: &mut serde_json::Map<String, serde_json::Value>) {
    map.retain(|key, _| !is_review_outcome_ref(key));
}

fn preserve_classifier_refs(
    existing: &Option<String>,
    replacement: Option<&str>,
) -> Option<String> {
    preserve_protected_refs(existing, replacement, false, false)
}

/// Creator and assignee metadata replacement cannot mutate or erase durable
/// runner state or recovery provenance. The daemon uses
/// `preserve_classifier_refs` directly so its authoritative refs path can
/// still replace or clear these keys.
fn preserve_creator_protected_refs(
    existing: &Option<String>,
    replacement: Option<&str>,
) -> Option<String> {
    preserve_protected_refs(existing, replacement, true, true)
}

fn preserve_protected_refs(
    existing: &Option<String>,
    replacement: Option<&str>,
    preserve_runner_state: bool,
    preserve_recovery_provenance: bool,
) -> Option<String> {
    let replacement = replacement?;
    let mut next: serde_json::Value =
        serde_json::from_str(replacement).unwrap_or_else(|_| serde_json::json!({}));
    let Some(next_map) = next.as_object_mut() else {
        return Some(replacement.to_string());
    };
    // Defense in depth on creator/assignee paths: a replacement can never
    // introduce or rewrite review outcome state; only the established values
    // below survive.
    if preserve_recovery_provenance {
        strip_review_outcome_refs(next_map);
        next_map.remove(MERGE_CHECKS_REF);
    }
    if let Some(existing_map) = existing
        .as_deref()
        .and_then(|refs| serde_json::from_str::<serde_json::Value>(refs).ok())
        .and_then(|value| value.as_object().cloned())
    {
        // PR association, classifier output, and (on creator/assignee paths)
        // runner state are daemon-owned. Metadata replacement may add caller
        // keys, but it cannot erase or rewrite established protected values.
        for (key, value) in existing_map {
            let classifier_or_pr = matches!(
                key.as_str(),
                "pr" | "cx_est"
                    | "cx_size"
                    | "cx_size_reason"
                    | "cx_ready"
                    | "cx_not_ready_reason"
                    | "cx_by"
                    | "cx_dup_of"
                    | "cx_risk_flags"
                    | MERGE_RETRY_REF
            );
            let runner_state =
                preserve_runner_state && (key.starts_with("runner_") || key.starts_with("codex_"));
            let recovery_provenance = preserve_recovery_provenance
                && matches!(
                    key.as_str(),
                    "source_task"
                        | MERGE_COMMIT_SHA_REF
                        | POISON_RETRY_GENERATION_REF
                        | MERGE_CHECKS_REF
                );
            if classifier_or_pr
                || runner_state
                || recovery_provenance
                || is_review_outcome_ref(&key)
            {
                next_map.insert(key, value);
            }
        }
    }
    Some(next.to_string())
}

/// Remove the classifier-owned envelope while retaining unrelated caller and
/// daemon metadata.  Task content and dependency edits change the classifier
/// input, so this must happen in the same transaction as the edit; otherwise a
/// completed result for the old input could authorize dispatch.
fn invalidate_classifier_refs(
    existing: &Option<String>,
    replacement: Option<&str>,
) -> Option<String> {
    let refs =
        preserve_creator_protected_refs(existing, replacement).or_else(|| existing.clone())?;
    let Ok(mut value) = serde_json::from_str::<serde_json::Value>(&refs) else {
        return Some(refs);
    };
    let Some(object) = value.as_object_mut() else {
        return Some(refs);
    };
    for key in [
        "cx_est",
        "cx_size",
        "cx_size_reason",
        "cx_ready",
        "cx_not_ready_reason",
        "cx_by",
        "cx_dup_of",
        "cx_risk_flags",
        "cx_flags",
        "cx_tags",
    ] {
        object.remove(key);
    }
    Some(value.to_string())
}

pub fn compute_ready(conn: &Connection, depends_on: &Option<String>) -> Result<bool> {
    let Some(json) = depends_on.as_deref() else {
        return Ok(true);
    };
    let unmet: i64 = conn.query_row(
        &format!(
            "SELECT count(*) FROM json_each(?1)
             WHERE NOT EXISTS (
                 SELECT 1 FROM tasks d WHERE d.id = json_each.value AND {DEP_SATISFIED_PREDICATE}
             )"
        ),
        params![json],
        |r| r.get(0),
    )?;
    Ok(unmet == 0)
}

fn merge_pr_into_refs(existing: &Option<String>, pr: &str) -> String {
    let pr_val: serde_json::Value = pr
        .parse::<i64>()
        .map(|n| serde_json::json!(n))
        .unwrap_or_else(|_| serde_json::json!(pr));
    match existing.as_deref() {
        Some(s) => {
            if let Ok(mut v) = serde_json::from_str::<serde_json::Value>(s) {
                if let Some(obj) = v.as_object_mut() {
                    obj.insert("pr".to_string(), pr_val);
                    return v.to_string();
                }
            }
            serde_json::json!({"pr": pr_val}).to_string()
        }
        None => serde_json::json!({"pr": pr_val}).to_string(),
    }
}

fn extract_pr_from_refs(refs: &Option<String>) -> Option<String> {
    let s = refs.as_deref()?;
    let v: serde_json::Value = serde_json::from_str(s).ok()?;
    v.get("pr").and_then(|p| {
        if let Some(n) = p.as_i64() {
            Some(n.to_string())
        } else {
            p.as_str().map(|s| s.to_string())
        }
    })
}

/// Whether a PR-bound remediation recovery still needs its exact replacement
/// worker.  This is deliberately separate from owner-requested parked retry:
/// the latter has different admission and feedback authority.
pub fn recovered_remediation_retry_requested(refs: Option<&str>) -> bool {
    refs.and_then(|raw| serde_json::from_str::<serde_json::Value>(raw).ok())
        .and_then(|value| {
            value
                .get(RECOVERED_REMEDIATION_RETRY_REF)
                .and_then(serde_json::Value::as_bool)
        })
        .unwrap_or(false)
}

// ── review-only / no-rework outcome (`task-create --review-only`) ────────────

/// Durable verdict of a closed review-only/no-rework task:
/// `changes_requested`, `ci_failed`, or `merge_conflict`.
pub const REVIEW_OUTCOME_REF: &str = "review_outcome";
/// Bounded findings text accompanying [`REVIEW_OUTCOME_REF`].
pub const REVIEW_OUTCOME_FINDINGS_REF: &str = "review_outcome_findings";
/// Bounded failing check names for a `ci_failed` outcome.
pub const REVIEW_OUTCOME_CHECKS_REF: &str = "review_outcome_checks";
/// Unix time the outcome was recorded.
pub const REVIEW_OUTCOME_AT_REF: &str = "review_outcome_at";
/// Durable outbox for the daemon-owned GitHub REQUEST_CHANGES review:
/// `pending` until the daemon has ensured it, then `posted`.
pub const REVIEW_OUTCOME_GITHUB_REF: &str = "review_outcome_github";

/// Byte bound for persisted no-rework findings (and the findings note body).
pub const NO_REWORK_FINDINGS_MAX_BYTES: usize = 4096;
const NO_REWORK_MAX_CHECKS: usize = 20;
const NO_REWORK_CHECK_NAME_MAX_BYTES: usize = 200;

pub(crate) fn truncate_utf8(text: &str, max_bytes: usize) -> String {
    if text.len() <= max_bytes {
        return text.to_string();
    }
    let mut end = max_bytes.saturating_sub('…'.len_utf8());
    while end > 0 && !text.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}…", &text[..end])
}

/// The durable outcome kind for an event that closes a no-rework task, or
/// `None` for events that are not actionable-rework triggers.
pub fn no_rework_outcome_kind(event: &Event) -> Option<&'static str> {
    match event {
        Event::VerdictChanges => Some("changes_requested"),
        Event::ChecksFailed { .. } => Some("ci_failed"),
        Event::MergeConflict => Some("merge_conflict"),
        _ => None,
    }
}

fn no_rework_outcome_label(kind: &str) -> &'static str {
    match kind {
        "changes_requested" => "reviewer requested changes",
        "ci_failed" => "CI checks failed",
        "merge_conflict" => "PR has a merge conflict",
        _ => "closed without rework",
    }
}

fn bounded_checks(event: &Event) -> Vec<String> {
    match event {
        Event::ChecksFailed { checks } => checks
            .iter()
            .take(NO_REWORK_MAX_CHECKS)
            .map(|name| truncate_utf8(name, NO_REWORK_CHECK_NAME_MAX_BYTES))
            .collect(),
        _ => Vec::new(),
    }
}

/// Human-readable findings body shared by the task note and the daemon's
/// GitHub REQUEST_CHANGES review. Bounded to [`NO_REWORK_FINDINGS_MAX_BYTES`]
/// of findings plus a short header.
fn no_rework_outcome_body(kind: &str, checks: &[String], findings: Option<&str>) -> String {
    let mut body = format!(
        "Quorum review-only outcome: {}. This task was created with \
         `task-create --review-only`, so Quorum closed it without rework; \
         the PR author owns any follow-up.",
        no_rework_outcome_label(kind)
    );
    if !checks.is_empty() {
        body.push_str("\n\nFailing checks: ");
        body.push_str(&checks.join(", "));
    }
    if let Some(findings) = findings.map(str::trim).filter(|text| !text.is_empty()) {
        body.push_str("\n\nFindings:\n");
        body.push_str(&truncate_utf8(findings, NO_REWORK_FINDINGS_MAX_BYTES));
    }
    body
}

fn no_rework_findings_note(kind: &str, event: &Event, findings: Option<&str>) -> String {
    no_rework_outcome_body(kind, &bounded_checks(event), findings)
}

fn set_no_rework_outcome_refs(
    refs: Option<&str>,
    kind: &str,
    event: &Event,
    findings: Option<&str>,
    now: i64,
) -> Result<String> {
    let mut value: serde_json::Value = match refs {
        Some(raw) => serde_json::from_str(raw)
            .map_err(|error| QuorumError::Io(format!("invalid task refs JSON: {error}")))?,
        None => serde_json::json!({}),
    };
    let object = value
        .as_object_mut()
        .ok_or_else(|| QuorumError::Io("task refs must be a JSON object".into()))?;
    object.insert(REVIEW_OUTCOME_REF.into(), serde_json::json!(kind));
    object.insert(REVIEW_OUTCOME_AT_REF.into(), serde_json::json!(now));
    object.insert(
        REVIEW_OUTCOME_GITHUB_REF.into(),
        serde_json::json!("pending"),
    );
    let checks = bounded_checks(event);
    if checks.is_empty() {
        object.remove(REVIEW_OUTCOME_CHECKS_REF);
    } else {
        object.insert(REVIEW_OUTCOME_CHECKS_REF.into(), serde_json::json!(checks));
    }
    match findings.map(str::trim).filter(|text| !text.is_empty()) {
        Some(text) => {
            object.insert(
                REVIEW_OUTCOME_FINDINGS_REF.into(),
                serde_json::json!(truncate_utf8(text, NO_REWORK_FINDINGS_MAX_BYTES)),
            );
        }
        None => {
            object.remove(REVIEW_OUTCOME_FINDINGS_REF);
        }
    }
    serde_json::to_string(&value)
        .map_err(|error| QuorumError::Io(format!("serialize task refs: {error}")))
}

/// One closed no-rework task whose GitHub REQUEST_CHANGES review the daemon
/// has not yet ensured.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NoReworkReviewPost {
    pub task_id: i64,
    pub pr: i64,
    pub body: String,
}

/// Bounded read of the durable REQUEST_CHANGES outbox. Short read: callers
/// perform the GitHub call outside any transaction, then
/// [`mark_no_rework_review_posted`].
pub fn pending_no_rework_review_posts(
    conn: &Connection,
    limit: i64,
) -> Result<Vec<NoReworkReviewPost>> {
    let mut stmt = conn.prepare(
        "SELECT id, refs FROM tasks
         WHERE status='done' AND no_rework=1 AND json_valid(refs)
           AND json_extract(refs, '$.review_outcome_github')='pending'
         ORDER BY id LIMIT ?1",
    )?;
    let rows = stmt
        .query_map(params![limit], |row| {
            Ok((row.get::<_, i64>(0)?, row.get::<_, Option<String>>(1)?))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let mut posts = Vec::with_capacity(rows.len());
    for (task_id, refs) in rows {
        let Some(pr) = extract_pr_number(&refs) else {
            continue;
        };
        let value: serde_json::Value = refs
            .as_deref()
            .and_then(|raw| serde_json::from_str(raw).ok())
            .unwrap_or_default();
        let kind = value[REVIEW_OUTCOME_REF].as_str().unwrap_or_default();
        let checks = value[REVIEW_OUTCOME_CHECKS_REF]
            .as_array()
            .map(|names| {
                names
                    .iter()
                    .filter_map(|name| name.as_str().map(str::to_string))
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();
        let findings = value[REVIEW_OUTCOME_FINDINGS_REF].as_str();
        posts.push(NoReworkReviewPost {
            task_id,
            pr,
            body: no_rework_outcome_body(kind, &checks, findings),
        });
    }
    Ok(posts)
}

/// Bound on GitHub REQUEST_CHANGES attempts for one closed no-rework task.
pub const NO_REWORK_REVIEW_POST_MAX_ATTEMPTS: i64 = 5;

/// Record one unconfirmed REQUEST_CHANGES attempt. Returns `"retry"` while
/// attempts remain, `"failed"` when the bounded budget is exhausted (the entry
/// leaves the outbox and the owner is alerted), or `"already-consumed"` when
/// the entry is no longer pending.
pub fn record_no_rework_review_post_failure(
    conn: &mut Connection,
    id: i64,
    now: i64,
) -> Result<&'static str> {
    let tx = begin_immediate(conn)?;
    let attempts: Option<i64> = tx
        .query_row(
            "SELECT COALESCE(json_extract(refs, '$.review_outcome_github_attempts'), 0) + 1
             FROM tasks
             WHERE id=?1 AND status='done' AND no_rework=1 AND json_valid(refs)
               AND json_extract(refs, '$.review_outcome_github')='pending'",
            params![id],
            |row| row.get(0),
        )
        .optional()?;
    let Some(attempts) = attempts else {
        tx.commit()?;
        return Ok("already-consumed");
    };
    let exhausted = attempts >= NO_REWORK_REVIEW_POST_MAX_ATTEMPTS;
    tx.execute(
        "UPDATE tasks
         SET refs=json_set(refs,
                 '$.review_outcome_github_attempts', ?2,
                 '$.review_outcome_github', CASE WHEN ?3 THEN 'failed' ELSE 'pending' END),
             updated_at=?4
         WHERE id=?1",
        params![id, attempts, exhausted, now],
    )?;
    if exhausted {
        tx.execute(
            "INSERT INTO messages(ts, author, topic, kind, body, refs, expires_at, recipient)
             VALUES (?1, 'daemon', ?2, 'alert', ?3, ?4, ?5, 'owner')",
            params![
                now,
                crate::feed::DEFAULT_TOPIC,
                format!(
                    "task #{id}: review-only GitHub REQUEST_CHANGES review could not be \
                     posted after {attempts} attempts; findings are in the task note"
                ),
                format!("task:{id}"),
                now + crate::feed::DEFAULT_MESSAGE_TTL_SECS,
            ],
        )?;
    }
    tx.commit()?;
    Ok(if exhausted { "failed" } else { "retry" })
}

/// Consume one REQUEST_CHANGES outbox entry. Guarded: returns `false` when the
/// entry is no longer pending (another tick or daemon already consumed it).
pub fn mark_no_rework_review_posted(conn: &mut Connection, id: i64, now: i64) -> Result<bool> {
    let tx = begin_immediate(conn)?;
    let changed = tx.execute(
        "UPDATE tasks
         SET refs=json_set(refs, '$.review_outcome_github', 'posted'), updated_at=?2
         WHERE id=?1 AND status='done' AND no_rework=1 AND json_valid(refs)
           AND json_extract(refs, '$.review_outcome_github')='pending'",
        params![id, now],
    )?;
    tx.commit()?;
    Ok(changed == 1)
}

/// Persist a bounded exact-remediation replacement intent without disturbing
/// the task's PR, feedback, or current rework round.
pub fn set_recovered_remediation_retry(refs: Option<&str>) -> Result<String> {
    let mut value: serde_json::Value = match refs {
        Some(raw) => serde_json::from_str(raw)
            .map_err(|error| QuorumError::Io(format!("invalid task refs JSON: {error}")))?,
        None => serde_json::json!({}),
    };
    let object = value
        .as_object_mut()
        .ok_or_else(|| QuorumError::Io("task refs must be a JSON object".into()))?;
    object.insert(
        RECOVERED_REMEDIATION_RETRY_REF.into(),
        serde_json::Value::Bool(true),
    );
    serde_json::to_string(&value)
        .map_err(|error| QuorumError::Io(format!("serialize task refs: {error}")))
}

/// Drop an unconsumed recovery intent when the task moves beyond its current
/// remediation turn or becomes terminal.
pub fn clear_recovered_remediation_retry(refs: Option<&str>) -> Result<Option<String>> {
    let Some(raw) = refs else {
        return Ok(None);
    };
    let mut value: serde_json::Value = serde_json::from_str(raw)
        .map_err(|error| QuorumError::Io(format!("invalid task refs JSON: {error}")))?;
    if let Some(object) = value.as_object_mut() {
        object.remove(RECOVERED_REMEDIATION_RETRY_REF);
    }
    serde_json::to_string(&value)
        .map(Some)
        .map_err(|error| QuorumError::Io(format!("serialize task refs: {error}")))
}

pub fn extract_pr_number(refs: &Option<String>) -> Option<i64> {
    let s = refs.as_deref()?;
    let v: serde_json::Value = serde_json::from_str(s).ok()?;
    v.get("pr").and_then(pr_number_from_json)
}

fn pr_number_from_json(value: &serde_json::Value) -> Option<i64> {
    value
        .as_i64()
        .or_else(|| value.as_str().and_then(|value| value.parse().ok()))
}

pub fn extract_repo(refs: &Option<String>) -> Option<String> {
    let s = refs.as_deref()?;
    let v: serde_json::Value = serde_json::from_str(s).ok()?;
    v.get("repo")
        .and_then(|r| r.as_str())
        .map(|s| s.to_string())
}

/// Return the nonterminal task currently associated with a PR, if any.
///
/// Continuation creation calls the transaction variant under `BEGIN IMMEDIATE`, making the
/// check-and-insert atomic. Daemon paths that establish `refs.pr` later must use the same
/// transaction helper before granting publication authority.
pub fn active_pr_owner(conn: &Connection, pr: i64) -> Result<Option<i64>> {
    active_pr_owner_in(conn, pr, None)
}

pub fn active_pr_owner_in(
    conn: &Connection,
    pr: i64,
    excluding_task: Option<i64>,
) -> Result<Option<i64>> {
    Ok(conn
        .query_row(
            "SELECT id FROM tasks
             WHERE status NOT IN ('done', 'failed', 'cancelled')
               AND (?2 IS NULL OR id != ?2)
               AND (continue_pr = ?1 OR (
                    json_valid(COALESCE(refs, '{}'))
                    AND (json_extract(refs, '$.pr') = ?1
                         OR json_extract(refs, '$.pr') = CAST(?1 AS TEXT))))
             ORDER BY id LIMIT 1",
            params![pr, excluding_task],
            |row| row.get(0),
        )
        .optional()?)
}

/// Return the id of a task that still holds a live reference to `pr`, if any.
///
/// "Live" means non-terminal, or a `failed`/parked task with a retryable
/// `daemon_resume_status` — such a task is a `task-retry` away from resuming
/// publication against the same PR, so the daemon must not tear down the PR's
/// remote head branch out from under it. Callers pass the cancelled task's own
/// id in `excluding_task` so they never self-match.
pub fn live_pr_reference(
    conn: &Connection,
    pr: i64,
    excluding_task: Option<i64>,
) -> Result<Option<i64>> {
    Ok(conn
        .query_row(
            "SELECT id FROM tasks
             WHERE (?2 IS NULL OR id != ?2)
               AND (continue_pr = ?1 OR (
                    json_valid(COALESCE(refs, '{}'))
                    AND (json_extract(refs, '$.pr') = ?1
                         OR json_extract(refs, '$.pr') = CAST(?1 AS TEXT))))
               AND (
                   status NOT IN ('done', 'cancelled', 'failed')
                   OR (
                       status = 'failed'
                       AND json_valid(refs)
                       AND json_extract(refs, '$.daemon_parked') = 1
                       AND json_extract(refs, '$.daemon_resume_status') IS NOT NULL
                   )
               )
             ORDER BY id LIMIT 1",
            params![pr, excluding_task],
            |row| row.get(0),
        )
        .optional()?)
}

/// Return the PR number a task currently references, preferring
/// `continue_pr` and falling back to `refs.pr`.
pub fn task_pr_reference(conn: &Connection, id: i64) -> Result<Option<i64>> {
    Ok(conn
        .query_row(
            "SELECT continue_pr,
                    CASE WHEN json_valid(COALESCE(refs, '{}'))
                         THEN json_extract(refs, '$.pr')
                    END
             FROM tasks WHERE id=?1",
            params![id],
            |row| {
                let cont: Option<i64> = row.get(0)?;
                if let Some(pr) = cont {
                    return Ok(Some(pr));
                }
                let raw: Option<rusqlite::types::Value> = row.get(1)?;
                Ok(match raw {
                    Some(rusqlite::types::Value::Integer(pr)) => Some(pr),
                    Some(rusqlite::types::Value::Text(s)) => s.parse().ok(),
                    _ => None,
                })
            },
        )
        .optional()?
        .flatten())
}

// ── create ────────────────────────────────────────────────────────────────────

/// Maximum byte length for a task target's local branch name.
pub const MAX_TARGET_BRANCH_BYTES: usize = 255;

const REF_CHECK_OUTPUT_LIMIT: usize = 64 * 1024;
const REF_CHECK_TIMEOUT: Duration = Duration::from_secs(30);

/// The local git profile for repository-less `check-ref-format`: cwd is
/// [`process_empty_dir`] and `--git-dir` its nonexistent `.none`, so no
/// repository in the process cwd or parent environment is discovered. Rebuilt
/// only when the process empty directory changes (the daemon registers its own
/// after config validation may already have used the fallback).
fn ref_check_git() -> Result<LocalGit> {
    static GIT: Mutex<Option<LocalGit>> = Mutex::new(None);
    let empty = process_empty_dir()?;
    let mut cached = GIT.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    if let Some(git) = cached
        .as_ref()
        .filter(|git| git.git_dir() == empty.git_dir())
    {
        return Ok(git.clone());
    }
    let git = HardenedGit::startup("git", empty.state_dir(), WorkspaceMode::LinkedWorktree)?
        .local(empty.git_dir(), ObjectFormat::Sha1);
    *cached = Some(git.clone());
    Ok(git)
}

/// Validate a bounded local branch name with Git's ref validator.
///
/// Process arguments are passed directly to Git; branch text is never interpreted
/// by a shell. The pre-checks reject forms that Git accepts as shorthand or remote
/// qualifications but which cannot be this task's local target branch. Git runs
/// under the local profile from the process empty directory (EMPTY-DIR row E11).
pub fn validate_target_branch(branch: &str) -> Result<()> {
    if branch.is_empty() {
        return Err(QuorumError::Usage("--base-branch must not be empty".into()));
    }
    if branch.len() > MAX_TARGET_BRANCH_BYTES {
        return Err(QuorumError::Usage(format!(
            "--base-branch must be at most {MAX_TARGET_BRANCH_BYTES} bytes"
        )));
    }
    if branch.starts_with('-') {
        return Err(QuorumError::Usage(
            "--base-branch must not be option-like".into(),
        ));
    }
    if branch == "@" || branch.chars().any(char::is_control) {
        return Err(QuorumError::Usage(
            "--base-branch must be a local branch name without control characters".into(),
        ));
    }
    if branch.starts_with("refs/")
        || branch.starts_with("remotes/")
        || branch.starts_with("origin/")
        || branch.starts_with("upstream/")
    {
        return Err(QuorumError::Usage(
            "--base-branch must not be remote-qualified".into(),
        ));
    }

    // `check-ref-format --branch` only accepts the exact `--branch <name>` form,
    // so the name cannot follow `--end-of-options`; the leading-`-` check
    // above keeps it from being read as an option.
    let output = ref_check_git()?
        .command("check-ref-format")
        .args(["--branch", branch])
        .output_bounded(None, REF_CHECK_OUTPUT_LIMIT, REF_CHECK_TIMEOUT)?;
    if !output.status.success() {
        return Err(QuorumError::Usage(format!(
            "invalid --base-branch {branch:?}"
        )));
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub fn create(
    conn: &mut Connection,
    created_by: &str,
    title: &str,
    body: Option<&str>,
    priority: i64,
    labels: Option<&str>,
    refs: Option<&str>,
    depends_on: Option<&str>,
    review_pr: Option<i64>,
    now: i64,
) -> Result<i64> {
    create_with_continue_pr(
        conn, created_by, title, body, priority, labels, refs, depends_on, review_pr, None, now,
    )
}

#[allow(clippy::too_many_arguments)]
pub fn create_with_continue_pr(
    conn: &mut Connection,
    created_by: &str,
    title: &str,
    body: Option<&str>,
    priority: i64,
    labels: Option<&str>,
    refs: Option<&str>,
    depends_on: Option<&str>,
    review_pr: Option<i64>,
    continue_pr: Option<i64>,
    now: i64,
) -> Result<i64> {
    create_with_continue_pr_and_target_branch(
        conn,
        created_by,
        title,
        body,
        priority,
        labels,
        refs,
        depends_on,
        review_pr,
        continue_pr,
        None,
        now,
    )
}

/// Create a task with an optional, authoritative target branch.
///
/// A supplied branch is validated and inserted in the same transaction as the
/// task, so a concurrent resolver cannot replace an explicit task-create target.
#[allow(clippy::too_many_arguments)]
pub fn create_with_continue_pr_and_target_branch(
    conn: &mut Connection,
    created_by: &str,
    title: &str,
    body: Option<&str>,
    priority: i64,
    labels: Option<&str>,
    refs: Option<&str>,
    depends_on: Option<&str>,
    review_pr: Option<i64>,
    continue_pr: Option<i64>,
    target_branch: Option<&str>,
    now: i64,
) -> Result<i64> {
    let tx = begin_immediate(conn)?;
    let id = create_task_tx(
        &tx,
        created_by,
        title,
        body,
        priority,
        labels,
        refs,
        depends_on,
        review_pr,
        continue_pr,
        target_branch,
        now,
    )?;
    tx.commit()?;
    Ok(id)
}

/// Create a review-only/no-rework task (`task-create --review-only <N>`).
///
/// The row is an ordinary review-only task (`in-review`, `review_only=1`,
/// `refs.pr=N`) so every review-only path applies unchanged, plus
/// `no_rework=1`, written in the same transaction: reviewers review the PR and
/// Quorum never reworks it.
#[allow(clippy::too_many_arguments)]
pub fn create_review_only_no_rework(
    conn: &mut Connection,
    created_by: &str,
    title: &str,
    body: Option<&str>,
    priority: i64,
    labels: Option<&str>,
    refs: Option<&str>,
    depends_on: Option<&str>,
    pr: i64,
    target_branch: Option<&str>,
    now: i64,
) -> Result<i64> {
    if pr <= 0 {
        return Err(QuorumError::Usage("--review-only must be positive".into()));
    }
    // Defense in depth: the CLI rejects creator-supplied `review_outcome*`
    // refs; strip them here too so no caller can pre-seed the daemon's
    // outcome or its GitHub REQUEST_CHANGES outbox.
    let sanitized_refs = refs
        .map(|raw| -> Result<String> {
            let mut value: serde_json::Value = serde_json::from_str(raw)
                .map_err(|e| QuorumError::Usage(format!("invalid refs JSON: {e}")))?;
            let map = value
                .as_object_mut()
                .ok_or_else(|| QuorumError::Usage("refs must be a JSON object".into()))?;
            strip_review_outcome_refs(map);
            Ok(value.to_string())
        })
        .transpose()?;
    let refs = sanitized_refs.as_deref();
    let tx = begin_immediate(conn)?;
    let id = create_task_tx(
        &tx,
        created_by,
        title,
        body,
        priority,
        labels,
        refs,
        depends_on,
        Some(pr),
        None,
        target_branch,
        now,
    )?;
    tx.execute(
        "UPDATE tasks SET no_rework=1 WHERE id=?1 AND review_only=1",
        params![id],
    )?;
    tx.commit()?;
    Ok(id)
}

/// Insert one task row inside an existing write transaction and emit
/// `task_created`. Callers own commit and any additional writes that must
/// land atomically with the task creation (e.g. binding a `branch_syncs`
/// judgment task to its sync row).
#[allow(clippy::too_many_arguments)]
pub fn create_task_tx(
    tx: &rusqlite::Transaction<'_>,
    created_by: &str,
    title: &str,
    body: Option<&str>,
    priority: i64,
    labels: Option<&str>,
    refs: Option<&str>,
    depends_on: Option<&str>,
    review_pr: Option<i64>,
    continue_pr: Option<i64>,
    target_branch: Option<&str>,
    now: i64,
) -> Result<i64> {
    if review_pr.is_some() && continue_pr.is_some() {
        return Err(QuorumError::Usage(
            "--review-pr and --continue-pr are mutually exclusive".into(),
        ));
    }
    if review_pr.is_some_and(|pr| pr <= 0) {
        return Err(QuorumError::Usage("--review-pr must be positive".into()));
    }
    if continue_pr.is_some_and(|pr| pr <= 0) {
        return Err(QuorumError::Usage("--continue-pr must be positive".into()));
    }
    if let Some(branch) = target_branch {
        validate_target_branch(branch)?;
    }
    if let Some(s) = depends_on {
        validate_depends_on(s)?;
    }
    if let Some(s) = labels {
        validate_labels(s)?;
    }
    let (status, review_only, final_refs) = if let Some(pr) = review_pr {
        let r = match refs {
            Some(existing) => {
                let mut v: serde_json::Value = serde_json::from_str(existing)
                    .map_err(|e| QuorumError::Usage(format!("invalid refs JSON: {e}")))?;
                v.as_object_mut()
                    .ok_or_else(|| QuorumError::Usage("refs must be a JSON object".into()))?
                    .insert("pr".to_string(), serde_json::json!(pr));
                v.to_string()
            }
            None => serde_json::json!({"pr": pr}).to_string(),
        };
        ("in-review", 1_i64, Some(r))
    } else {
        ("open", 0_i64, refs.map(|s| s.to_string()))
    };
    if let Some(pr) = review_pr.or(continue_pr) {
        if let Some(owner) = active_pr_owner_in(tx, pr, None)? {
            return Err(QuorumError::Usage(format!(
                "PR #{pr} is already associated with active task #{owner}"
            )));
        }
    }
    crate::agents::touch(tx, created_by, now)?;
    crate::sweep::sweep_on_write(tx, now, SWEEP_LIMIT)?;
    // A continuation of a failed generated child is a recovery candidate for
    // that exact child, not merely another task that happens to use the same
    // PR. Stamp the durable provenance while creating the continuation so the
    // evidence-gated adoption path can later distinguish the named pair. The
    // graph predicates keep inactive/old plans from influencing new work.
    let recovery_source_task = continue_pr
        .map(|pr| {
            tx.query_row(
                "SELECT original.id
                 FROM task_graph_members member
                 JOIN task_decompositions graph ON graph.id=member.graph_id
                 JOIN tasks original ON original.id=member.task_id
                 WHERE member.active=1
                   AND member.plan_revision=graph.accepted_plan_revision
                   AND graph.active=1 AND graph.state IN ('active','blocked')
                   AND original.status='failed'
                   AND json_valid(COALESCE(original.refs, '{}'))
                   AND (json_extract(original.refs, '$.pr')=?1
                        OR json_extract(original.refs, '$.pr')=CAST(?1 AS TEXT))
                 ORDER BY original.id LIMIT 1",
                [pr],
                |row| row.get::<_, i64>(0),
            )
            .optional()
        })
        .transpose()?;
    tx.execute(
        "INSERT INTO tasks(title, body, status, priority, labels, assignee, created_by, \
         created_at, updated_at, refs, depends_on, review_only, continue_pr, target_branch) \
         VALUES (?1, ?2, ?3, ?4, ?5, NULL, ?6, ?7, ?7,
                 CASE WHEN ?13 IS NOT NULL
                           AND json_extract(COALESCE(?8, '{}'), '$.source_task') IS NULL
                      THEN json_set(COALESCE(?8, '{}'), '$.source_task', ?13)
                      ELSE ?8 END,
                 ?9, ?10, ?11, ?12)",
        params![
            title,
            body,
            status,
            priority,
            labels,
            created_by,
            now,
            final_refs.as_deref(),
            depends_on,
            review_only,
            continue_pr,
            target_branch,
            recovery_source_task,
        ],
    )?;
    let id = tx.last_insert_rowid();
    let body_str = match labels {
        Some(l) => format!("created (prio {priority}, labels {l})"),
        None => format!("created (prio {priority})"),
    };
    crate::events::emit(tx, "task_created", &lease_target(id), &body_str, now)?;
    Ok(id)
}

// ── claim ─────────────────────────────────────────────────────────────────────

pub fn claim(
    conn: &mut Connection,
    agent: &str,
    task_id: Option<i64>,
    match_labels: &[&str],
    ttl: i64,
    now: i64,
) -> Result<Option<Task>> {
    claim_with_graph_limit(
        conn,
        agent,
        task_id,
        match_labels,
        ttl,
        now,
        DEFAULT_GRAPH_CHILDREN_WORKING_LIMIT,
    )
}

/// [`claim`] with an explicit per-graph working-children limit: an open
/// generated child is claimable only while fewer than `graph_children_limit`
/// active siblings of its graph are `working`. The count is evaluated inside
/// the claim's `BEGIN IMMEDIATE` transaction, so racing claimers serialise on
/// the write lock and cannot exceed the limit.
pub fn claim_with_graph_limit(
    conn: &mut Connection,
    agent: &str,
    task_id: Option<i64>,
    match_labels: &[&str],
    ttl: i64,
    now: i64,
    graph_children_limit: i64,
) -> Result<Option<Task>> {
    validate_graph_children_working_limit(graph_children_limit)?;
    let tx = begin_immediate(conn)?;
    crate::agents::touch(&tx, agent, now)?;
    crate::sweep::sweep_on_write(&tx, now, SWEEP_LIMIT)?;

    const CONTINUE_PR_UNOWNED_CLAUSE: &str = "(continue_pr IS NULL OR NOT EXISTS (
        SELECT 1 FROM tasks owner
        WHERE owner.id != tasks.id
          AND owner.status NOT IN ('done', 'failed', 'cancelled')
          AND (owner.continue_pr = tasks.continue_pr OR (
               json_valid(COALESCE(owner.refs, '{}'))
               AND (json_extract(owner.refs, '$.pr') = tasks.continue_pr
                    OR json_extract(owner.refs, '$.pr') = CAST(tasks.continue_pr AS TEXT))))
    ))";
    // A planning freeze blocks only its own source task: planning a
    // decomposition must not block unrelated task starts (owner decision
    // 2026-11-09). The clause sits on the status='open' branch alone, as
    // defense in depth beside the source's own `planning` status, so the
    // planning source is never claimed as an implementation task while
    // unrelated open tasks and other graphs' ready children stay claimable.
    // In-flight continuation — reviewer attachment (status='in-review') here,
    // plus rework and remediation in claim_provider_retry_rework /
    // claim_remediation_rework — is never gated by the freeze.
    const NO_PLANNING_FREEZE_CLAUSE: &str = "NOT EXISTS (
        SELECT 1 FROM task_decompositions planning_freeze
        WHERE planning_freeze.freeze_active=1
          AND planning_freeze.source_task_id=tasks.id
    )";
    // Keep graph authority in this BEGIN IMMEDIATE transaction so sibling
    // claims, failures, and graph blockers cannot race provisioning.
    // Review/rework authority for an already-started child is intentionally not
    // gated: active children may finish after a sibling fails or blocks the graph.

    let mut task = match task_id {
        Some(id) => tx
            .query_row(
                &format!(
                    "UPDATE tasks SET
                        status = CASE WHEN status='open' THEN 'working' ELSE status END,
                        assignee = ?1,
                        author = CASE WHEN status='open' AND author IS NULL THEN ?1 ELSE author END,
                        reviewer = CASE WHEN status='in-review' THEN ?1 ELSE reviewer END,
                        updated_at = ?2
                     WHERE id = ?3
                       AND json_valid(refs)
                       AND json_type(refs, '$.cx_est')='integer'
                       AND json_extract(refs, '$.cx_est') BETWEEN 1 AND 5
                       AND json_type(refs, '$.cx_size')='text'
                       AND json_extract(refs, '$.cx_size') IN ('S','M','L','XL')
                       AND {STARTED_TASK_DISPATCH_CLAUSE}
                       AND json_type(refs, '$.cx_ready')='true'
                       AND json_type(refs, '$.cx_not_ready_reason')='null'
                       AND {CONTINUE_PR_UNOWNED_CLAUSE}
                       AND (
                         (status='open' AND {NO_PLANNING_FREEZE_CLAUSE}
                            AND {DEP_READY_CLAUSE}
                            AND {graph_ready})
                         OR (status='in-review' AND reviewer IS NULL \
                             AND (author IS NULL OR author != ?1))
                     )
                     RETURNING {COLS}",
                    graph_ready = graph_implementation_ready_clause!("?4"),
                ),
                params![agent, now, id, graph_children_limit],
                row_to_task,
            )
            .optional()?,
        None => {
            let mut selector = format!(
                "SELECT id FROM tasks
                 WHERE json_valid(refs)
                   AND json_type(refs, '$.cx_est')='integer'
                   AND json_extract(refs, '$.cx_est') BETWEEN 1 AND 5
                   AND json_type(refs, '$.cx_size')='text'
                   AND json_extract(refs, '$.cx_size') IN ('S','M','L','XL')
                   AND {STARTED_TASK_DISPATCH_CLAUSE}
                   AND json_type(refs, '$.cx_ready')='true'
                   AND json_type(refs, '$.cx_not_ready_reason')='null'
                   AND {CONTINUE_PR_UNOWNED_CLAUSE}
                   AND (
                    (status='open' AND {NO_PLANNING_FREEZE_CLAUSE}
                       AND {DEP_READY_CLAUSE}
                       AND {graph_ready})
                    OR (status='in-review' AND reviewer IS NULL \
                        AND (author IS NULL OR author != ?1))
                )",
                graph_ready = graph_implementation_ready_clause!("?3"),
            );
            if !match_labels.is_empty() {
                use std::fmt::Write as _;
                selector.push_str(" AND (");
                for i in 0..match_labels.len() {
                    if i > 0 {
                        selector.push_str(" AND ");
                    }
                    let _ = write!(selector, "labels LIKE ?{}", i + 4);
                }
                selector.push(')');
            }
            selector.push_str(
                " ORDER BY
                    CASE WHEN status='open' AND EXISTS (
                        SELECT 1 FROM task_graph_members graph_priority
                        WHERE graph_priority.task_id=tasks.id AND graph_priority.active=1
                    ) THEN 0 ELSE 1 END,
                    priority DESC, id ASC LIMIT 1",
            );

            let sql = format!(
                "UPDATE tasks SET
                    status = CASE WHEN status='open' THEN 'working' ELSE status END,
                    assignee = ?1,
                    author = CASE WHEN status='open' AND author IS NULL THEN ?1 ELSE author END,
                    reviewer = CASE WHEN status='in-review' THEN ?1 ELSE reviewer END,
                    updated_at = ?2
                 WHERE id = ({selector}) RETURNING {COLS}"
            );
            let label_pats: Vec<String> =
                match_labels.iter().map(|l| format!("%\"{l}\"%")).collect();
            let mut bind: Vec<&dyn rusqlite::ToSql> = vec![&agent, &now, &graph_children_limit];
            for p in &label_pats {
                bind.push(p);
            }
            tx.query_row(&sql, &bind[..], row_to_task).optional()?
        }
    };

    if let Some(t) = &mut task {
        t.ready = true;
        let target = lease_target(t.id);
        if t.status == "working" {
            tx.execute(
                "UPDATE claims SET active=0 WHERE target=?1 AND active=1 AND expires_at <= ?2",
                params![target, now],
            )?;
            tx.execute(
                "INSERT INTO claims(target, holder, ts, expires_at, active) VALUES (?1,?2,?3,?4,1)",
                params![target, agent, now, now + ttl],
            )?;
            crate::events::emit(&tx, "task_claimed", &target, &format!("by {agent}"), now)?;
            // Worker admission consumes a restored park's resume intent; the
            // returned task is the admission snapshot that still carries it.
            clear_pending_resume_tx(&tx, t.id)?;
        } else {
            crate::events::emit(
                &tx,
                "reviewer_attached",
                &target,
                &format!("by {agent}"),
                now,
            )?;
        }
    }
    tx.commit()?;
    Ok(task)
}

/// Reattach a worker to a provider-blocked rework task without erasing its
/// lifecycle phase. This is deliberately separate from [`claim`]: a rework
/// retry remains `rework`, but still needs a worker lease rather than reviewer
/// attachment semantics.
pub fn claim_provider_retry_rework(
    conn: &mut Connection,
    agent: &str,
    id: i64,
    ttl: i64,
    now: i64,
) -> Result<Option<Task>> {
    let tx = begin_immediate(conn)?;
    crate::agents::touch(&tx, agent, now)?;

    let updated = tx.execute(
        &format!(
            "UPDATE tasks SET assignee=?1, updated_at=?2
         WHERE id=?3 AND status='rework' AND assignee IS NULL AND no_rework=0
           AND {DEP_READY_CLAUSE}
           AND CASE WHEN json_valid(refs) THEN
               json_type(refs, '$.cx_est')='integer'
               AND json_extract(refs, '$.cx_est') BETWEEN 1 AND 5
               AND json_type(refs, '$.cx_size')='text'
               AND json_extract(refs, '$.cx_size') IN ('S','M','L','XL')
               AND {STARTED_TASK_DISPATCH_CLAUSE}
               AND json_type(refs, '$.cx_ready')='true'
               AND json_type(refs, '$.cx_not_ready_reason')='null'
               AND (
                   CASE WHEN json_type(refs, '$.runner_retry') IS NOT NULL
                       THEN COALESCE(json_type(refs, '$.runner_retry.requested')='true', 0)
                       ELSE COALESCE(json_type(refs, '$.codex_retry_requested')='true', 0)
                   END
                   OR json_type(refs, '$.daemon_rework_retry_requested')='true'
               )
               ELSE 0
           END"
        ),
        params![agent, now, id],
    )?;
    let mut task = if updated == 1 {
        Some(tx.query_row(
            &format!("SELECT {COLS} FROM tasks WHERE id=?1"),
            params![id],
            row_to_task,
        )?)
    } else {
        None
    };

    if let Some(task) = &mut task {
        task.ready = true;
        let target = lease_target(task.id);
        tx.execute(
            "UPDATE claims SET active=0 WHERE target=?1 AND active=1 AND expires_at <= ?2",
            params![target, now],
        )?;
        tx.execute(
            "INSERT INTO claims(target, holder, ts, expires_at, active) VALUES (?1,?2,?3,?4,1)",
            params![target, agent, now, now + ttl],
        )?;
        crate::events::emit(&tx, "task_claimed", &target, &format!("by {agent}"), now)?;
        // Worker admission consumes a restored park's resume intent; the
        // returned task is the admission snapshot that still carries it.
        clear_pending_resume_tx(&tx, task.id)?;
    }

    // Sweep only after the replacement lease exists. Sweeping first would
    // classify this deliberately unleased retry as lapsed and erase `rework`.
    crate::sweep::sweep_on_write(&tx, now, SWEEP_LIMIT)?;
    tx.commit()?;
    Ok(task)
}

/// Restore or extend the exact lease for a committed fallback intent during
/// daemon startup. The task participant and lifecycle phase must still match;
/// a competing live holder wins and leaves the intent unreplayed.
pub fn renew_fallback_recovery_lease(
    conn: &mut Connection,
    agent: &str,
    id: i64,
    role: &str,
    ttl: i64,
    now: i64,
) -> Result<bool> {
    if id <= 0 || agent.is_empty() || !matches!(role, "worker" | "reviewer") {
        return Err(QuorumError::Usage(
            "invalid fallback recovery lease identity".into(),
        ));
    }
    let tx = begin_immediate(conn)?;
    let task_matches: bool = tx.query_row(
        "SELECT EXISTS(
             SELECT 1 FROM tasks
             WHERE id=?1 AND assignee=?2
               AND ((?3='worker' AND status IN ('working','rework'))
                    OR (?3='reviewer' AND status='in-review' AND reviewer=?2))
         )",
        params![id, agent, role],
        |row| row.get(0),
    )?;
    if !task_matches {
        tx.commit()?;
        return Ok(false);
    }
    let target = lease_target(id);
    let competing: bool = tx.query_row(
        "SELECT EXISTS(
             SELECT 1 FROM claims
             WHERE target=?1 AND active=1 AND expires_at>?2 AND holder!=?3
         )",
        params![target, now, agent],
        |row| row.get(0),
    )?;
    if competing {
        tx.commit()?;
        return Ok(false);
    }
    tx.execute(
        "UPDATE claims SET active=0
         WHERE target=?1 AND active=1 AND expires_at<=?2",
        params![target, now],
    )?;
    let renewed = tx.execute(
        "UPDATE claims SET ts=?2,expires_at=?3
         WHERE target=?1 AND holder=?4 AND active=1",
        params![target, now, now + ttl, agent],
    )?;
    if renewed == 0 {
        tx.execute(
            "INSERT INTO claims(target,holder,ts,expires_at,active)
             VALUES (?1,?2,?3,?4,1)",
            params![target, agent, now, now + ttl],
        )?;
    }
    tx.commit()?;
    Ok(true)
}

/// Daemon-private: restore the lease for an exact dormant worker whose
/// awaiting-review lease expired while the daemon was down. The task must
/// still be in `in-review` or `merging`, and no other live holder may exist.
/// The caller validates the durable worker identity before entering this
/// atomic mutable-state check. Returns `false` if that state changed.
pub fn reclaim_dormant_review(
    conn: &mut Connection,
    agent: &str,
    id: i64,
    ttl: i64,
    now: i64,
) -> Result<bool> {
    let tx = begin_immediate(conn)?;
    let target = lease_target(id);
    let task_matches: bool = tx.query_row(
        "SELECT EXISTS(
             SELECT 1 FROM tasks
             WHERE id=?1 AND status IN ('in-review','merging')
         )",
        [id],
        |row| row.get(0),
    )?;
    if !task_matches {
        tx.commit()?;
        return Ok(false);
    }

    let live_holder: Option<String> = tx
        .query_row(
            "SELECT holder FROM claims
             WHERE target=?1 AND active=1 AND expires_at>?2",
            params![target, now],
            |row| row.get(0),
        )
        .optional()?;
    match live_holder.as_deref() {
        Some(holder) if holder == agent => {
            tx.commit()?;
            return Ok(true);
        }
        Some(_) => {
            tx.commit()?;
            return Ok(false);
        }
        None => {}
    }

    crate::agents::touch(&tx, agent, now)?;
    tx.execute(
        "UPDATE claims SET active=0 WHERE target=?1 AND active=1 AND expires_at<=?2",
        params![target, now],
    )?;
    tx.execute(
        "INSERT INTO claims(target,holder,ts,expires_at,active) VALUES (?1,?2,?3,?4,1)",
        params![target, agent, now, now + ttl],
    )?;
    crate::events::emit(
        &tx,
        "task_claimed",
        &target,
        &format!("by {agent} (dormant recovery)"),
        now,
    )?;
    crate::sweep::sweep_on_write(&tx, now, SWEEP_LIMIT)?;
    tx.commit()?;
    Ok(true)
}

// ── claim_remediation_rework ──────────────────────────────────────────────────

/// Daemon-private: atomically claim a rework task for a remediation worker.
/// Verifies the task is still in `rework`, installs the remediation assignee
/// and a live lease, then sweeps only after the lease exists. The original
/// author is retained: it is the durable identity of the managed PR branch
/// when GitHub target resolution is unavailable. Returns `None` if the task
/// left rework or another remediation agent already holds the claim (partial
/// unique index is the race authority).
pub fn claim_remediation_rework(
    conn: &mut Connection,
    agent: &str,
    id: i64,
    ttl: i64,
    now: i64,
) -> Result<Option<Task>> {
    claim_remediation_rework_with_feedback(conn, agent, id, ttl, now, None)
}

/// Variant of [`claim_remediation_rework`] used by the daemon when it holds
/// accepted blocking feedback for the pending remediation turn. The feedback
/// is persisted in the same transaction before a dependency-triggered sweep
/// can terminally park the rework task.
pub fn claim_remediation_rework_with_feedback(
    conn: &mut Connection,
    agent: &str,
    id: i64,
    ttl: i64,
    now: i64,
    feedback: Option<&str>,
) -> Result<Option<Task>> {
    let tx = begin_immediate(conn)?;
    crate::agents::touch(&tx, agent, now)?;

    if let Some(feedback) = feedback {
        tx.execute(
            &format!(
                "UPDATE tasks
                 SET refs=json_set(COALESCE(refs, '{{}}'), '$.remediation_feedback', ?2),
                     updated_at=?3
                 WHERE id=?1 AND status='rework' AND NOT {PROVIDER_BLOCKED_CLAUSE}
                   AND NOT EXISTS (
                       SELECT 1 FROM claims c
                       WHERE c.target='task#' || tasks.id
                         AND c.active=1 AND c.expires_at > ?3
                   )"
            ),
            params![id, feedback, now],
        )?;
    }

    // `no_rework=0`: a review-only/no-rework task is never remediated, so it
    // can never install a remediation lease even if a stale caller asks.
    // A provider-blocked task waits for an owner `task-retry`; even after its
    // retained lease expires, no daemon remediation may start it (#614).
    let status: Option<String> = tx
        .query_row(
            &format!(
                "SELECT status FROM tasks WHERE id=?1 AND no_rework=0 AND {DEP_READY_CLAUSE}
                   AND NOT {PROVIDER_BLOCKED_CLAUSE}"
            ),
            params![id],
            |r| r.get(0),
        )
        .optional()?;

    let policy_parked: bool = tx.query_row(
        &format!(
            "SELECT EXISTS(
             SELECT 1 FROM tasks
             WHERE id=?1 AND (NOT json_valid(refs)
                 OR json_type(refs, '$.cx_est') IS NOT 'integer'
                 OR COALESCE(json_extract(refs, '$.cx_est'), 0) NOT BETWEEN 1 AND 5
                 OR json_type(refs, '$.cx_size') IS NOT 'text'
                 OR COALESCE(json_extract(refs, '$.cx_size'), '') NOT IN ('S','M','L','XL')
                 OR json_type(refs, '$.cx_ready') IS NOT 'true'
                 OR json_type(refs, '$.cx_not_ready_reason') IS NOT 'null'
                 OR NOT {STARTED_TASK_DISPATCH_CLAUSE})
         )"
        ),
        params![id],
        |row| row.get(0),
    )?;
    if status.as_deref() != Some("rework") || policy_parked {
        crate::sweep::sweep_on_write(&tx, now, SWEEP_LIMIT)?;
        tx.commit()?;
        return Ok(None);
    }

    let target = lease_target(id);

    // Deactivate expired claims only — the stale worker claim was released by
    // the ReleaseLease effect in the VerdictChanges/MergeConflict transition.
    tx.execute(
        "UPDATE claims SET active=0 WHERE target=?1 AND active=1 AND expires_at <= ?2",
        params![target, now],
    )?;

    // Partial unique index is the atomicity authority (invariant #1). If
    // another remediation agent already holds the active claim, this INSERT
    // fails with SQLITE_CONSTRAINT_UNIQUE — a normal lost race, not an error.
    let ins = tx.execute(
        "INSERT INTO claims(target, holder, ts, expires_at, active) VALUES (?1,?2,?3,?4,1)",
        params![target, agent, now, now + ttl],
    );

    match ins {
        Ok(_) => {}
        Err(ref e) if crate::claims::is_unique_violation_pub(e) => {
            crate::sweep::sweep_on_write(&tx, now, SWEEP_LIMIT)?;
            tx.commit()?;
            return Ok(None);
        }
        Err(e) => return Err(e.into()),
    }

    // A recovered-remediation intent represents exactly one replacement
    // worker.  Consume it in this same transaction as the unique lease
    // installation, so a restart or a second reconciler tick cannot launch a
    // duplicate worker for the same reap. A won claim also ends any lost-claim
    // backoff.
    tx.execute(
        "UPDATE tasks
         SET assignee=?1,
             refs=CASE WHEN json_valid(COALESCE(refs, '{}'))
                       THEN json_remove(COALESCE(refs, '{}'), ?4, ?5, ?6)
                       ELSE refs END,
             updated_at=?2
         WHERE id=?3",
        params![
            agent,
            now,
            id,
            format!("$.{RECOVERED_REMEDIATION_RETRY_REF}"),
            format!("$.{REMEDIATION_CLAIM_RETRY_AFTER_REF}"),
            format!("$.{REMEDIATION_CLAIM_LOSSES_REF}"),
        ],
    )?;
    crate::events::emit(
        &tx,
        "task_claimed",
        &target,
        &format!("by {agent} (remediation)"),
        now,
    )?;

    let mut task = tx.query_row(
        &format!("SELECT {COLS} FROM tasks WHERE id=?1"),
        params![id],
        row_to_task,
    )?;
    task.ready = compute_ready(&tx, &task.depends_on)?;
    // Worker admission consumes a restored park's resume intent; the returned
    // task is the admission snapshot that still carries it.
    clear_pending_resume_tx(&tx, id)?;

    // Sweep only after the replacement lease exists.
    crate::sweep::sweep_on_write(&tx, now, SWEEP_LIMIT)?;
    tx.commit()?;
    Ok(Some(task))
}

/// Atomically reserve reviewer provisioning authority. The daemon must release
/// the opaque token after either attaching the reviewer or cleaning up a failed
/// external provision.
///
/// This deliberately does NOT gate on the repository decomposition freeze. A
/// freeze blocks only a new open-status worker start of the planning graph's
/// own source task (see `claim`, where the source-scoped freeze clause sits
/// inside the status='open' branch); existing in-flight
/// continuation — reviewer attachment, rework, and remediation — must still
/// complete. An already-published PR still needs its reviewer to finish. The
/// planner never waits on that work: its base is the base-branch head recorded
/// when planning starts, read through a read-only snapshot archive. Gating
/// reservation on the freeze would strand a retained worker awaiting review for
/// the whole planning attempt.
pub fn reserve_reviewer_provision(
    conn: &mut Connection,
    task_id: i64,
    token: &str,
    role: &str,
    now: i64,
) -> Result<bool> {
    if token.is_empty() || token.len() > 128 || token.contains('\0') || !matches!(role, "r1" | "r2")
    {
        return Err(QuorumError::Usage(
            "invalid reviewer reservation token".into(),
        ));
    }
    let tx = begin_immediate(conn)?;
    let eligible: bool = tx.query_row(
        &format!(
            "SELECT EXISTS(
             SELECT 1 FROM tasks t
             WHERE t.id=?1
               AND ?2 IN ('r1','r2') AND t.status='in-review'
               AND json_valid(t.refs)
               AND json_type(t.refs,'$.cx_est')='integer'
               AND json_extract(t.refs,'$.cx_est') BETWEEN 1 AND 5
               AND json_type(t.refs,'$.cx_size')='text'
               AND json_extract(t.refs,'$.cx_size') IN ('S','M','L','XL')
               AND {STARTED_TASK_DISPATCH_CLAUSE}
               AND json_type(t.refs,'$.cx_ready')='true'
               AND json_type(t.refs,'$.cx_not_ready_reason')='null'
               AND NOT EXISTS (SELECT 1 FROM reviewer_provision_reservations WHERE task_id=t.id)
         )"
        ),
        params![task_id, role],
        |row| row.get(0),
    )?;
    if !eligible {
        tx.commit()?;
        return Ok(false);
    }
    let inserted = tx.execute(
        "INSERT INTO reviewer_provision_reservations(task_id,token,role,created_at)
         VALUES (?1,?2,?3,?4)",
        params![task_id, token, role, now],
    );
    if matches!(&inserted, Err(error) if crate::claims::is_unique_violation_pub(error)) {
        return Ok(false);
    }
    inserted?;
    tx.commit()?;
    Ok(true)
}

/// Attach the reviewer selected by one live daemon provisioning reservation
/// and transfer the task-scoped lease to that exact identity. Unlike the
/// generic claim selector, this supports the R1 -> R2 handoff where the R1
/// reviewer remains recorded until R2 becomes authoritative.
#[allow(clippy::too_many_arguments)]
pub fn attach_reserved_reviewer(
    conn: &mut Connection,
    task_id: i64,
    token: &str,
    role: &str,
    agent: &str,
    ttl: i64,
    now: i64,
) -> Result<bool> {
    if task_id <= 0
        || token.is_empty()
        || token.len() > 128
        || token.contains('\0')
        || !matches!(role, "r1" | "r2")
        || agent.is_empty()
        || agent.contains('\0')
        || ttl <= 0
    {
        return Err(QuorumError::Usage(
            "invalid reserved reviewer attachment".into(),
        ));
    }
    let tx = begin_immediate(conn)?;
    crate::agents::touch(&tx, agent, now)?;
    let changed = tx.execute(
        "UPDATE tasks
         SET reviewer=?1,assignee=?1,updated_at=?2
         WHERE id=?3 AND status='in-review'
           AND (author IS NULL OR author!=?1)
           AND EXISTS (
               SELECT 1 FROM reviewer_provision_reservations
               WHERE task_id=?3 AND token=?4 AND role=?5
           )",
        params![agent, now, task_id, token, role],
    )?;
    if changed != 1 {
        tx.commit()?;
        return Ok(false);
    }
    let target = lease_target(task_id);
    tx.execute(
        "UPDATE claims SET active=0 WHERE target=?1 AND active=1",
        params![target],
    )?;
    tx.execute(
        "INSERT INTO claims(target,holder,ts,expires_at,active)
         VALUES (?1,?2,?3,?4,1)",
        params![target, agent, now, now + ttl],
    )?;
    crate::events::emit(
        &tx,
        "reviewer_attached",
        &target,
        &format!("by {agent}"),
        now,
    )?;
    crate::sweep::sweep_on_write(&tx, now, SWEEP_LIMIT)?;
    tx.commit()?;
    Ok(true)
}

pub fn release_reviewer_provision(
    conn: &mut Connection,
    task_id: i64,
    token: &str,
) -> Result<bool> {
    let tx = begin_immediate(conn)?;
    let changed = tx.execute(
        "DELETE FROM reviewer_provision_reservations WHERE task_id=?1 AND token=?2",
        params![task_id, token],
    )?;
    tx.commit()?;
    Ok(changed == 1)
}

/// Startup-only crash cleanup. The daemon lock guarantees there is no live
/// provisioning owner when the replacement daemon calls this.
pub fn clear_reviewer_provision_reservations(conn: &mut Connection) -> Result<usize> {
    let tx = begin_immediate(conn)?;
    let changed = tx.execute("DELETE FROM reviewer_provision_reservations", [])?;
    tx.commit()?;
    Ok(changed)
}

/// Daemon-private: check whether `agent` still holds an active, unexpired task
/// lease on `task#<id>`. Used by the final worker teardown to guard the
/// name-pool release: while the lease is live, the identity is still authoritative
/// and must not be recycled. Idempotent read; returns `false` once the lease has
/// been deactivated (released/transferred) or expired.
pub fn worker_lease_active_for(
    conn: &mut Connection,
    agent: &str,
    id: i64,
    now: i64,
) -> Result<bool> {
    let tx = begin_immediate(conn)?;
    let target = lease_target(id);
    let active = tx.query_row(
        "SELECT EXISTS(
             SELECT 1 FROM claims
              WHERE target=?1 AND holder=?2 AND active=1 AND expires_at > ?3
         )",
        params![target, agent, now],
        |row| row.get(0),
    )?;
    tx.commit()?;
    Ok(active)
}

/// Daemon-private: revalidate that a remediation worker still owns the exact
/// live rework lease it acquired before an awaited provisioning prerequisite.
///
/// The `BEGIN IMMEDIATE` snapshot serializes this check with creator
/// cancellation and other lifecycle writes. Logical expiry is part of the
/// predicate, so an expired claim is never treated as provisioning authority.
pub fn remediation_claim_still_owned(
    conn: &mut Connection,
    agent: &str,
    id: i64,
    now: i64,
) -> Result<bool> {
    let tx = begin_immediate(conn)?;
    let owned = tx.query_row(
        "SELECT EXISTS(
             SELECT 1
               FROM tasks t
               JOIN claims c ON c.target = 'task#' || t.id
              WHERE t.id=?1
                AND t.status='rework'
                AND t.assignee=?2
                AND c.holder=?2
                AND c.active=1
                AND c.expires_at > ?3
         )",
        params![id, agent, now],
        |row| row.get(0),
    )?;
    tx.commit()?;
    Ok(owned)
}

/// Release a remediation lease on provisioning failure. Deactivates the claim
/// and clears the assignee, leaving the task in rework for the next provisioning
/// attempt or reaper cycle.
pub fn release_remediation_lease(
    conn: &mut Connection,
    agent: &str,
    id: i64,
    now: i64,
) -> Result<()> {
    let tx = begin_immediate(conn)?;
    let target = lease_target(id);
    tx.execute(
        "UPDATE claims SET active=0 WHERE target=?1 AND holder=?2 AND active=1",
        params![target, agent],
    )?;
    tx.execute(
        "UPDATE tasks SET assignee=NULL, updated_at=?1 WHERE id=?2 AND assignee=?3 AND status='rework'",
        params![now, id, agent],
    )?;
    crate::events::emit(
        &tx,
        "remediation_lease_released",
        &target,
        &format!("by {agent} (provision failed)"),
        now,
    )?;
    tx.commit()?;
    Ok(())
}

/// Suspend one managed run's authority during a controlled daemon shutdown.
///
/// The exact run capability, task lease, and audit event commit together. The
/// task lifecycle status and assignee are deliberately left unchanged so a
/// later restart can decide how to resume the preserved task phase.
///
/// Returns whether the exact capability was live and has now been revoked.
/// A previously revoked matching run is an idempotent `false` result. An
/// unknown or mismatched run/task/agent tuple is rejected without mutation.
pub fn suspend_run_for_controlled_shutdown(
    conn: &mut Connection,
    agent: &str,
    id: i64,
    run_id: &str,
    now: i64,
) -> Result<bool> {
    let tx = begin_immediate(conn)?;
    let capability_was_live =
        crate::capabilities::revoke_for_agent_task_tx(&tx, run_id, agent, id, now)?;
    deactivate_lease(&tx, id, now)?;
    let target = lease_target(id);
    crate::events::emit(
        &tx,
        "controlled_shutdown_suspended",
        &target,
        &format!("by {agent} (run {run_id})"),
        now,
    )?;
    tx.commit()?;
    Ok(capability_was_live)
}

// ── apply_event ───────────────────────────────────────────────────────────────

pub fn apply_event(
    conn: &mut Connection,
    agent: &str,
    id: i64,
    event: &Event,
    now: i64,
) -> Result<TransitionResult> {
    let tx = begin_immediate(conn)?;
    apply_event_tx(tx, agent, id, event, now, |_| Ok(()))
}

/// Apply an actionable rework transition and persist the exact pending turn
/// in the same transaction. Sticky turn-oriented workers may be dormant when
/// the daemon dies, so the lifecycle destination must never become visible
/// without the prompt that restart will replay.
pub fn apply_actionable_rework_event(
    conn: &mut Connection,
    agent: &str,
    id: i64,
    event: &Event,
    feedback: &str,
    now: i64,
) -> Result<TransitionResult> {
    if feedback.trim().is_empty() || feedback.contains('\0') {
        return Err(QuorumError::BadInput(
            "actionable rework feedback must be non-empty and contain no NUL".into(),
        ));
    }
    if !matches!(
        event,
        Event::VerdictChanges | Event::MergeConflict | Event::ChecksFailed { .. }
    ) {
        return Err(QuorumError::BadInput(
            "actionable rework persistence requires VerdictChanges, ChecksFailed, or MergeConflict"
                .into(),
        ));
    }
    let tx = begin_immediate(conn)?;
    apply_event_tx_with_findings(tx, agent, id, event, now, Some(feedback), |tx| {
        tx.execute(
            "UPDATE tasks
             SET refs=json_set(COALESCE(refs, '{}'), '$.remediation_feedback', ?2)
             WHERE id=?1 AND status='rework'",
            params![id, feedback],
        )?;
        mark_merge_base_remediation_tx(
            tx,
            id,
            matches!(event, Event::MergeConflict).then_some(feedback),
        )
    })
}

/// Complete an approved merge and consume its exact task/PR approvals
/// in the same lifecycle transaction.
pub fn complete_approved_merge(
    conn: &mut Connection,
    id: i64,
    pr_number: i64,
    merge_commit_sha: &str,
    now: i64,
) -> Result<TransitionResult> {
    if merge_commit_sha.is_empty() || merge_commit_sha.contains('\0') {
        return Err(QuorumError::BadInput(
            "merge commit SHA must be non-empty and contain no NUL".into(),
        ));
    }
    let tx = begin_immediate(conn)?;
    apply_event_tx(tx, "daemon", id, &Event::MergeSucceeded, now, |tx| {
        tx.execute(
            "DELETE FROM approvals WHERE pr_number=?1",
            params![pr_number],
        )?;
        tx.execute(
            "UPDATE tasks
             SET refs=json_set(
                 json_remove(COALESCE(refs, '{}'), '$.daemon_merge_retry'),
                 '$.merge_commit_sha',
                 ?2
             )
             WHERE id=?1",
            params![id, merge_commit_sha],
        )?;
        Ok(())
    })
}

/// Complete an externally detected merge while recording GitHub's immutable
/// merge commit. This is the in-review sibling of [`complete_approved_merge`]
/// for a PR the daemon discovers already merged before it can submit its own
/// merge call.
pub fn complete_detected_merge(
    conn: &mut Connection,
    id: i64,
    merge_commit_sha: &str,
    now: i64,
) -> Result<TransitionResult> {
    if merge_commit_sha.is_empty() || merge_commit_sha.contains('\0') {
        return Err(QuorumError::BadInput(
            "merge commit SHA must be non-empty and contain no NUL".into(),
        ));
    }
    let tx = begin_immediate(conn)?;
    apply_event_tx(tx, "daemon", id, &Event::PrFoundMerged, now, |tx| {
        tx.execute(
            "UPDATE tasks
             SET refs=json_set(COALESCE(refs, '{}'), '$.merge_commit_sha', ?2)
             WHERE id=?1",
            params![id, merge_commit_sha],
        )?;
        Ok(())
    })
}

/// Load durable merge and PR metadata for each dependency. A completed
/// decomposition source contributes every active-plan graph child's merge
/// provenance, recursively for nested completed sources. A `done` leaf
/// without a recorded commit remains `None` until the serving layer resolves
/// its retained PR; callers must never silently allocate from that state.
pub fn dependency_merge_commits(
    conn: &Connection,
    depends_on: Option<&str>,
) -> Result<DependencyMergeCommitResolution> {
    let Some(depends_on) = depends_on else {
        return Ok(DependencyMergeCommitResolution::Resolved(Vec::new()));
    };
    let dependency_ids = serde_json::from_str::<Vec<i64>>(depends_on).map_err(|error| {
        QuorumError::Io(format!("invalid persisted task dependencies: {error}"))
    })?;
    let mut result = Vec::with_capacity(dependency_ids.len());
    for task_id in dependency_ids {
        let mut visiting = std::collections::HashSet::new();
        if let Err(reason) =
            resolve_dependency_merge_commits(conn, task_id, task_id, 0, &mut visiting, &mut result)?
        {
            return Ok(DependencyMergeCommitResolution::Unresolved { reason });
        }
    }
    Ok(DependencyMergeCommitResolution::Resolved(result))
}

/// Resolve one direct dependency to its durable merge-provenance leaves. The
/// return value deliberately models graph state as an expected unresolved
/// outcome: callers must defer admission rather than mistake inconsistent
/// graph membership for a database outage.
fn resolve_dependency_merge_commits(
    conn: &Connection,
    root_dependency_id: i64,
    task_id: i64,
    depth: usize,
    visiting: &mut std::collections::HashSet<i64>,
    result: &mut Vec<DependencyMergeCommit>,
) -> Result<std::result::Result<(), String>> {
    if depth >= MAX_DEPENDENCY_DECOMPOSITION_DEPTH {
        return Ok(Err(format!(
            "dependency #{root_dependency_id} nested decomposition exceeds the depth limit"
        )));
    }
    if !visiting.insert(task_id) {
        return Ok(Err(format!(
            "dependency #{root_dependency_id} has a cyclic completed decomposition membership at task #{task_id}"
        )));
    }

    let outcome = (|| -> Result<std::result::Result<(), String>> {
        let row: Option<(String, Option<String>)> = conn
            .query_row(
                "SELECT status,refs FROM tasks WHERE id=?1",
                [task_id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()?;
        let Some((status, refs)) = row else {
            return Ok(Err(format!(
                "dependency #{root_dependency_id} completed decomposition membership references missing task #{task_id}"
            )));
        };
        if status != "done" {
            let description = if task_id == root_dependency_id {
                format!("dependency #{task_id} is not done")
            } else {
                format!(
                    "dependency #{root_dependency_id} completed decomposition graph child #{task_id} is not done"
                )
            };
            return Ok(Err(description));
        }
        if let Some(outcome) = review_outcome_of(refs.as_deref()) {
            return Ok(Err(format!(
                "dependency #{task_id} is review-only closed without merge ({outcome})"
            )));
        }

        let graph: Option<(String, i64, i64, Option<i64>)> = conn
            .query_row(
                "SELECT state,active,freeze_active,accepted_plan_revision
                 FROM task_decompositions WHERE source_task_id=?1",
                [task_id],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )
            .optional()?;
        let Some((state, active, freeze_active, accepted_plan_revision)) = graph else {
            let (pr_number, merge_commit_sha) = refs
                .and_then(|refs| serde_json::from_str::<serde_json::Value>(&refs).ok())
                .map(|refs| {
                    let pr_number = refs
                        .get("pr")
                        .and_then(pr_number_from_json)
                        .filter(|pr| *pr > 0);
                    let merge_commit_sha = refs
                        .get(MERGE_COMMIT_SHA_REF)
                        .and_then(serde_json::Value::as_str)
                        .filter(|sha| !sha.is_empty() && !sha.contains('\0'))
                        .map(str::to_owned);
                    (pr_number, merge_commit_sha)
                })
                .unwrap_or((None, None));
            result.push(DependencyMergeCommit {
                task_id,
                root_dependency_id,
                pr_number,
                merge_commit_sha,
            });
            return Ok(Ok(()));
        };

        let Some(accepted_plan_revision) = accepted_plan_revision else {
            return Ok(Err(format!(
                "dependency #{root_dependency_id} decomposition graph is not completed"
            )));
        };
        if state != "completed" || active != 0 || freeze_active != 0 {
            return Ok(Err(format!(
                "dependency #{root_dependency_id} decomposition graph is not completed"
            )));
        }
        let mismatched_active_members: i64 = conn.query_row(
            "SELECT count(*) FROM task_graph_members
             WHERE graph_id=(SELECT id FROM task_decompositions WHERE source_task_id=?1)
               AND active=1 AND plan_revision!=?2",
            rusqlite::params![task_id, accepted_plan_revision],
            |row| row.get(0),
        )?;
        if mismatched_active_members != 0 {
            return Ok(Err(format!(
                "dependency #{root_dependency_id} completed decomposition graph membership is ambiguous"
            )));
        }
        let mut statement = conn.prepare(
            "SELECT member.task_id
             FROM task_graph_members member
             JOIN task_decompositions graph ON graph.id=member.graph_id
             WHERE graph.source_task_id=?1 AND member.active=1
               AND member.plan_revision=graph.accepted_plan_revision
             ORDER BY member.task_id",
        )?;
        let child_ids = statement
            .query_map([task_id], |row| row.get::<_, i64>(0))?
            .collect::<std::result::Result<Vec<_>, _>>()?;
        if child_ids.is_empty() {
            return Ok(Err(format!(
                "dependency #{root_dependency_id} completed decomposition graph membership is ambiguous"
            )));
        }
        for child_id in child_ids {
            if let Err(reason) = resolve_dependency_merge_commits(
                conn,
                root_dependency_id,
                child_id,
                depth + 1,
                visiting,
                result,
            )? {
                return Ok(Err(reason));
            }
        }
        Ok(Ok(()))
    })();
    visiting.remove(&task_id);
    outcome
}

/// Whether a dependency is `done` because the owner ran `quorum task-close`.
/// `close_manual` is the only writer of the `manual` completion provenance,
/// and the column is durable (unlike the swept `task_closed_manual` event), so
/// dependency-base admission can trust it as the manual-close record when no
/// merge commit is recoverable.
pub fn dependency_closed_manually(conn: &Connection, task_id: i64) -> Result<bool> {
    Ok(conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM tasks
         WHERE id=?1 AND status='done' AND completion_provenance=?2)",
        params![task_id, COMPLETION_PROVENANCE_MANUAL],
        |row| row.get(0),
    )?)
}

/// Persist a merge commit recovered for a completed dependency. The PR lookup
/// happens before this function; this short transaction only joins that
/// external evidence to the exact still-done task. An existing value wins so
/// a retry or racing daemon never rewrites provenance.
pub fn record_dependency_merge_commit(
    conn: &mut Connection,
    task_id: i64,
    pr_number: i64,
    merge_commit_sha: &str,
    now: i64,
) -> Result<bool> {
    if pr_number <= 0 || merge_commit_sha.is_empty() || merge_commit_sha.contains('\0') {
        return Err(QuorumError::BadInput(
            "dependency merge commit evidence is invalid".into(),
        ));
    }
    let tx = begin_immediate(conn)?;
    let changed = tx.execute(
        "UPDATE tasks
         SET refs=json_set(COALESCE(refs, '{}'), '$.merge_commit_sha', ?3),
             updated_at=?4
         WHERE id=?1 AND status='done'
           AND json_valid(COALESCE(refs, '{}'))
           AND (json_extract(refs, '$.pr')=?2
                OR json_extract(refs, '$.pr')=CAST(?2 AS TEXT))
           AND json_extract(refs, '$.merge_commit_sha') IS NULL",
        params![task_id, pr_number, merge_commit_sha, now],
    )?;
    tx.commit()?;
    Ok(changed == 1)
}

/// Fail closed from an admitted merge attempt to ordinary review. Only the
/// named stale roles are invalidated; valid same-head evidence for another
/// role is preserved for `next_needed_role`. A named stale sampling decision
/// is removed in the same transaction when R1 must recreate that authority.
/// The attempt marker is consumed there too so a later reviewed head can cross
/// a fresh boundary.
pub struct StaleMergeRetryEvidence<'a> {
    pub roles: &'a [&'a str],
    pub sampling_head: Option<&'a str>,
}

pub fn invalidate_merge_retry(
    conn: &mut Connection,
    id: i64,
    pr_number: i64,
    stale: StaleMergeRetryEvidence<'_>,
    reason: &str,
    now: i64,
) -> Result<TransitionResult> {
    let tx = begin_immediate(conn)?;
    let event = Event::MergeFailed {
        reason: reason.to_string(),
    };
    apply_event_tx(tx, "daemon", id, &event, now, |tx| {
        for role in stale.roles {
            tx.execute(
                "DELETE FROM approvals
                 WHERE pr_number=?1 AND review_role=?2",
                params![pr_number, role],
            )?;
        }
        if let Some(head_sha) = stale.sampling_head {
            tx.execute(
                "DELETE FROM r2_sampling_decisions
                 WHERE pr_number=?1 AND head_sha=?2",
                params![pr_number, head_sha],
            )?;
        }
        tx.execute(
            "UPDATE tasks SET refs=json_remove(refs, '$.daemon_merge_retry') WHERE id=?1",
            params![id],
        )?;
        Ok(())
    })
}

/// Atomically consume an admitted merge attempt into actionable remediation.
///
/// Worker-fixable merge outcomes must never expose an intermediate
/// `in-review` task after deleting approval authority: that state could
/// provision a fresh reviewer instead of the worker who must change the code.
/// The direct daemon-owned `MergeConflict` transition preserves the lifecycle
/// rework budget while approval invalidation, attempt consumption, and the
/// restart-replayable feedback commit in the same transaction.
pub fn rework_approved_merge(
    conn: &mut Connection,
    id: i64,
    pr_number: i64,
    feedback: &str,
    now: i64,
) -> Result<TransitionResult> {
    rework_approved_merge_marked(conn, id, pr_number, feedback, false, now)
}

/// [`rework_approved_merge`] whose feedback instructs the worker to merge the
/// PR's base, recorded durably via [`MERGE_BASE_REMEDIATION_FEEDBACK_REF`].
pub fn rework_approved_merge_base(
    conn: &mut Connection,
    id: i64,
    pr_number: i64,
    feedback: &str,
    now: i64,
) -> Result<TransitionResult> {
    rework_approved_merge_marked(conn, id, pr_number, feedback, true, now)
}

fn rework_approved_merge_marked(
    conn: &mut Connection,
    id: i64,
    pr_number: i64,
    feedback: &str,
    merge_base: bool,
    now: i64,
) -> Result<TransitionResult> {
    if feedback.trim().is_empty() || feedback.contains('\0') {
        return Err(QuorumError::BadInput(
            "approved merge rework feedback must be non-empty and contain no NUL".into(),
        ));
    }
    let tx = begin_immediate(conn)?;
    apply_event_tx(tx, "daemon", id, &Event::MergeConflict, now, |tx| {
        let changed = tx.execute(
            "UPDATE tasks
             SET refs=json_set(
                 json_remove(refs, '$.daemon_merge_retry'),
                 '$.remediation_feedback', ?3,
                 '$.daemon_rework_retry_requested', json('true')
             )
             WHERE id=?1 AND status IN ('rework','failed') AND json_valid(refs)
               AND json_extract(refs, '$.pr')=?2
               AND json_extract(refs, '$.daemon_merge_retry')='attempting'",
            params![id, pr_number, feedback],
        )?;
        if changed != 1 {
            return Err(QuorumError::Io(format!(
                "task #{id} lost admitted merge authority before rework disposition"
            )));
        }
        tx.execute(
            "DELETE FROM approvals WHERE pr_number=?1",
            params![pr_number],
        )?;
        mark_merge_base_remediation_tx(tx, id, merge_base.then_some(feedback))
    })
}

/// Atomically invalidate startup merge authority when the independent
/// sampled-R2 decision is missing or belongs to another task. R1 is the role
/// that creates that decision, so an exact-head R2 approval remains reusable.
/// A task already at `merging` returns directly to review; older recovered
/// lifecycle shapes retain their status for generic recovery.
pub fn invalidate_recovered_sampling_authority(
    conn: &mut Connection,
    id: i64,
    pr_number: i64,
    head_sha: &str,
    now: i64,
) -> Result<bool> {
    let tx = begin_immediate(conn)?;
    let status: Option<String> = tx
        .query_row(
            "SELECT status FROM tasks
             WHERE id=?1 AND json_valid(refs) AND json_extract(refs, '$.pr')=?2",
            params![id, pr_number],
            |row| row.get(0),
        )
        .optional()?;
    let Some(status) = status else {
        tx.commit()?;
        return Ok(false);
    };
    let invalidate = |tx: &Transaction<'_>| -> Result<()> {
        tx.execute(
            "DELETE FROM approvals
             WHERE pr_number=?1 AND review_role='r1' AND task_id=?2",
            params![pr_number, id],
        )?;
        tx.execute(
            "DELETE FROM r2_sampling_decisions
             WHERE pr_number=?1 AND head_sha=?2",
            params![pr_number, head_sha],
        )?;
        Ok(())
    };
    if status == "merging" {
        apply_event_tx(
            tx,
            "daemon",
            id,
            &Event::MergeFailed {
                reason: "startup merge authority has no exact sampled-R2 decision".into(),
            },
            now,
            invalidate,
        )?;
    } else {
        invalidate(&tx)?;
        tx.commit()?;
    }
    Ok(true)
}

/// Remove non-authoritative optional-role evidence without consuming the
/// admitted durable merge attempt.
///
/// The task must still own the exact `merging + attempting` boundary. Keeping
/// that marker makes a crash after this repair conservative: startup parks the
/// task as an uncertain attempt instead of replaying automatically. The live
/// caller may reread the complete authority once and issue at most one remote
/// merge call.
pub fn repair_merge_retry_evidence(
    conn: &mut Connection,
    id: i64,
    pr_number: i64,
    stale_roles: &[&str],
    reason: &str,
    now: i64,
) -> Result<bool> {
    let tx = begin_immediate(conn)?;
    let changed = tx.execute(
        "UPDATE tasks
         SET updated_at=?2
         WHERE id=?1 AND status='merging' AND json_valid(refs)
           AND json_extract(refs, '$.daemon_merge_retry')='attempting'
           AND json_extract(refs, '$.pr')=?3",
        params![id, now, pr_number],
    )?;
    if changed == 0 {
        tx.commit()?;
        return Ok(false);
    }
    for role in stale_roles {
        tx.execute(
            "DELETE FROM approvals
             WHERE pr_number=?1 AND review_role=?2",
            params![pr_number, role],
        )?;
    }
    crate::events::emit(
        &tx,
        "merge_retry_authority_repaired",
        &lease_target(id),
        reason,
        now,
    )?;
    tx.commit()?;
    Ok(true)
}

/// Apply a daemon-verified worker publication and retire its durable intent in
/// the same transaction as the lifecycle transition.
pub fn apply_published_worker_event(
    conn: &mut Connection,
    agent: &str,
    id: i64,
    event: &Event,
    publication: &PublishedWorkerPublication,
    now: i64,
) -> Result<TransitionResult> {
    let tx = begin_immediate(conn)?;
    apply_event_tx(tx, agent, id, event, now, |tx| {
        settle_published_worker_tx(tx, id, publication, now)
    })
}

fn settle_published_worker_tx(
    tx: &Transaction<'_>,
    task_id: i64,
    publication: &PublishedWorkerPublication,
    now: i64,
) -> Result<()> {
    if publication.pr <= 0
        || publication.source_sha.is_empty()
        || publication.head_ref.is_empty()
        || publication
            .expected_remote_sha
            .as_deref()
            .is_some_and(str::is_empty)
    {
        return Err(QuorumError::BadInput(
            "published worker settlement requires a valid PR, source SHA, head ref, and lease baseline"
                .into(),
        ));
    }

    let recorded = tx
        .query_row(
            "SELECT json_extract(refs, '$.daemon_publication.pr'),
                    json_extract(refs, '$.daemon_publication.local_sha'),
                    json_extract(refs, '$.daemon_publication.branch'),
                    json_extract(refs, '$.daemon_publication.expected_remote_sha'),
                    json_extract(refs, '$.daemon_publication.stage')
             FROM tasks WHERE id=?1",
            params![task_id],
            |row| {
                Ok((
                    row.get::<_, Option<i64>>(0)?,
                    row.get::<_, Option<String>>(1)?,
                    row.get::<_, Option<String>>(2)?,
                    row.get::<_, Option<String>>(3)?,
                    row.get::<_, Option<String>>(4)?,
                ))
            },
        )
        .optional()?;
    let expected_intent = (
        Some(publication.pr),
        Some(publication.source_sha.clone()),
        Some(publication.head_ref.clone()),
        publication.expected_remote_sha.clone(),
        Some("verified".to_string()),
    );
    if recorded.as_ref() != Some(&expected_intent) {
        return Err(QuorumError::Io(format!(
            "published worker settlement for task #{task_id} no longer matches its verified publication intent"
        )));
    }

    if let Some(prior_sha) = publication.expected_remote_sha.as_deref() {
        let rotated = tx.execute(
            "UPDATE pr_targets
             SET head_sha=?4, resolved_at=?6
             WHERE task_id=?1 AND pr_number=?2 AND head_ref=?3 AND is_fork=0
               AND (head_sha=?5 OR head_sha=?4)",
            params![
                task_id,
                publication.pr,
                publication.head_ref,
                publication.source_sha,
                prior_sha,
                now,
            ],
        )?;
        if rotated != 1 {
            return Err(QuorumError::Io(format!(
                "published PR #{} target authority changed before settlement: expected {} or already-published {} on {}",
                publication.pr,
                prior_sha,
                publication.source_sha,
                publication.head_ref,
            )));
        }
    }

    tx.execute(
        "UPDATE tasks
         SET refs=json_remove(COALESCE(refs, '{}'), '$.daemon_publication')
         WHERE id=?1",
        params![task_id],
    )?;
    Ok(())
}

/// Atomically enter rework for failed pre-review CI and persist the exact
/// remediation intent that restart recovery must replay on the same PR/head.
pub fn apply_checks_failed_with_remediation(
    conn: &mut Connection,
    id: i64,
    pr: i64,
    head_sha: &str,
    checks: &[String],
    feedback: &str,
    now: i64,
) -> Result<TransitionResult> {
    apply_pre_review_remediation(
        conn,
        id,
        pr,
        head_sha,
        &Event::ChecksFailed {
            checks: checks.to_vec(),
        },
        checks,
        feedback,
        now,
    )
}

/// Remediation-intent label persisted for a pre-review merge conflict. It
/// occupies the durable `ci_remediation_checks` slot so restart recovery
/// replays the conflict through the same CI remediation provisioning.
pub const PRE_REVIEW_CONFLICT_REMEDIATION_CHECK: &str = "merge-conflict";

/// Atomically enter rework because GitHub reports the recorded PR head as
/// conflicting (`DIRTY`) before review, and persist the same durable
/// remediation intent as a pre-review CI failure. `MergeConflict` applies the
/// rework-cap and `no_rework` semantics of the merge-time conflict.
pub fn apply_pre_review_conflict_with_remediation(
    conn: &mut Connection,
    id: i64,
    pr: i64,
    head_sha: &str,
    feedback: &str,
    now: i64,
) -> Result<TransitionResult> {
    apply_pre_review_remediation(
        conn,
        id,
        pr,
        head_sha,
        &Event::MergeConflict,
        &[PRE_REVIEW_CONFLICT_REMEDIATION_CHECK.to_string()],
        feedback,
        now,
    )
}

#[allow(clippy::too_many_arguments)]
fn apply_pre_review_remediation(
    conn: &mut Connection,
    id: i64,
    pr: i64,
    head_sha: &str,
    event: &Event,
    checks: &[String],
    feedback: &str,
    now: i64,
) -> Result<TransitionResult> {
    if pr <= 0 || head_sha.is_empty() || checks.is_empty() || feedback.is_empty() {
        return Err(QuorumError::BadInput(
            "CI remediation requires PR, head SHA, checks, and feedback".into(),
        ));
    }
    let tx = begin_immediate(conn)?;
    let checks_json = serde_json::to_string(checks)
        .map_err(|error| QuorumError::Io(format!("serialize failing checks: {error}")))?;
    apply_event_tx_with_findings(tx, "system", id, event, now, Some(feedback), |tx| {
        // The lifecycle update has already selected the destination. Only
        // rework receives retry intent; a rework-cap failure remains terminal.
        tx.execute(
            "UPDATE tasks SET refs=json_set(
                     COALESCE(refs, '{}'),
                     '$.ci_remediation_requested', json('true'),
                     '$.ci_remediation_pr', ?2,
                     '$.ci_remediation_head_sha', ?3,
                     '$.ci_remediation_feedback', ?4,
                     '$.ci_remediation_checks', json(?5),
                     '$.ci_remediation_attempts', 0
                 )
                 WHERE id=?1 AND status='rework'",
            params![id, pr, head_sha, feedback, checks_json],
        )?;
        tx.execute(
            "DELETE FROM approvals WHERE pr_number=?1 AND task_id=?2",
            params![pr, id],
        )?;
        mark_merge_base_remediation_tx(
            tx,
            id,
            matches!(event, Event::MergeConflict).then_some(feedback),
        )
    })
}

/// Persist one failed attempt to provision a CI remediation worker.
/// Returns `None` if the task no longer owns this durable rework intent.
pub fn record_ci_remediation_attempt(
    conn: &mut Connection,
    id: i64,
    now: i64,
) -> Result<Option<i64>> {
    let tx = begin_immediate(conn)?;
    let attempts = tx
        .query_row(
            "UPDATE tasks
             SET refs=json_set(
                     refs,
                     '$.ci_remediation_attempts',
                     COALESCE(json_extract(refs, '$.ci_remediation_attempts'), 0) + 1
                 ),
                 updated_at=?2
             WHERE id=?1 AND status='rework' AND json_valid(refs)
               AND json_extract(refs, '$.ci_remediation_requested')=1
             RETURNING json_extract(refs, '$.ci_remediation_attempts')",
            params![id, now],
            |row| row.get(0),
        )
        .optional()?;
    tx.commit()?;
    Ok(attempts)
}

/// Consume a failed-CI remediation request after its guarded worker claim
/// cleanly loses because no eligible worker can own it. The attempt increment
/// and request removal share one transaction, so the reconciler cannot retry
/// the same PR head indefinitely between those two writes.
///
/// A task blocked on unfinished dependencies intentionally keeps its request:
/// [`retain_blocked_remediation_retry`] restores that bounded retry once the
/// dependencies are ready. A live remediation lease likewise belongs to a
/// concurrent winner and must remain untouched.
pub fn record_ci_remediation_claim_loss(
    conn: &mut Connection,
    id: i64,
    now: i64,
) -> Result<Option<i64>> {
    let tx = begin_immediate(conn)?;
    let attempts = tx
        .query_row(
            &format!(
                "UPDATE tasks
                 SET refs=json_remove(
                         json_set(
                             refs,
                             '$.ci_remediation_attempts',
                             COALESCE(json_extract(refs, '$.ci_remediation_attempts'), 0) + 1
                         ),
                         '$.ci_remediation_requested'
                     ),
                     updated_at=?2
                 WHERE id=?1 AND status='rework' AND json_valid(refs)
                   AND json_extract(refs, '$.ci_remediation_requested')=1
                   AND {DEP_READY_CLAUSE}
                   AND NOT {PROVIDER_BLOCKED_CLAUSE}
                   AND NOT EXISTS (
                       SELECT 1 FROM claims c
                       WHERE c.target='task#' || tasks.id
                         AND c.active=1 AND c.expires_at > ?2
                   )
                 RETURNING json_extract(refs, '$.ci_remediation_attempts')"
            ),
            params![id, now],
            |row| row.get(0),
        )
        .optional()?;
    tx.commit()?;
    Ok(attempts)
}

/// Durable result of [`defer_remediation_after_claim_loss`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RemediationClaimDeferral {
    /// Consecutive lost claims, this one included.
    pub losses: i64,
    /// Unix second before which no reconciler retries the claim.
    pub retry_after: i64,
    /// New `ci_remediation_attempts` value when this loss was charged as a
    /// CI remediation provisioning strike.
    pub ci_attempts: Option<i64>,
}

/// Lost-claim backoff for the given consecutive loss count.
pub fn remediation_claim_backoff_secs(losses: i64) -> i64 {
    let doublings = (losses.max(1) - 1).min(16) as u32;
    (REMEDIATION_CLAIM_BACKOFF_BASE_SECS << doublings).min(REMEDIATION_CLAIM_BACKOFF_MAX_SECS)
}

/// True when a remediation reconciler must not try to claim this task now:
/// it carries an un-retried provider block (it waits for `task-retry`), or a
/// lost-claim backoff that has not elapsed.
pub fn remediation_dispatch_held(refs: Option<&str>, now: i64) -> bool {
    let Some(value) = refs.and_then(|raw| serde_json::from_str::<serde_json::Value>(raw).ok())
    else {
        return false;
    };
    runner_state::provider_block(&value).is_some()
        || value
            .get(REMEDIATION_CLAIM_RETRY_AFTER_REF)
            .and_then(serde_json::Value::as_i64)
            .is_some_and(|retry_after| retry_after > now)
}

/// Record that a daemon remediation reconciler lost the guarded claim for a
/// still-`rework` task, so the next attempt waits an exponential backoff
/// instead of the next 500 ms tick (task #614).
///
/// The caller must have verified that it runs no worker slot for this task.
/// A live lease is then held by a holder the daemon no longer runs, so this
/// loss is also charged as one CI remediation provisioning strike: the
/// existing strike limit eventually parks the task instead of waiting on the
/// orphaned lease forever. A dependency hold or a provider block is never
/// charged; nothing here touches the lease, `rework_round`, or recovery
/// attempts. Returns `None` when the task is no longer in `rework`.
pub fn defer_remediation_after_claim_loss(
    conn: &mut Connection,
    id: i64,
    now: i64,
) -> Result<Option<RemediationClaimDeferral>> {
    let tx = begin_immediate(conn)?;
    let row = tx
        .query_row(
            &format!(
                "SELECT refs,
                        {DEP_READY_CLAUSE},
                        {PROVIDER_BLOCKED_CLAUSE},
                        EXISTS (
                            SELECT 1 FROM claims c
                            WHERE c.target='task#' || tasks.id
                              AND c.active=1 AND c.expires_at > ?2
                        )
                 FROM tasks WHERE id=?1 AND status='rework'"
            ),
            params![id, now],
            |row| {
                Ok((
                    row.get::<_, Option<String>>(0)?,
                    row.get::<_, bool>(1)?,
                    row.get::<_, bool>(2)?,
                    row.get::<_, bool>(3)?,
                ))
            },
        )
        .optional()?;
    let Some((refs_raw, dep_ready, provider_blocked, lease_live)) = row else {
        tx.commit()?;
        return Ok(None);
    };
    let mut refs = match refs_raw
        .as_deref()
        .map(serde_json::from_str::<serde_json::Value>)
    {
        None => serde_json::json!({}),
        Some(Ok(value)) if value.is_object() => value,
        // Corrupt refs are never rewritten by a backoff marker.
        Some(_) => {
            tx.commit()?;
            return Ok(None);
        }
    };
    let losses = refs
        .get(REMEDIATION_CLAIM_LOSSES_REF)
        .and_then(serde_json::Value::as_i64)
        .unwrap_or(0)
        .saturating_add(1);
    let retry_after = now.saturating_add(remediation_claim_backoff_secs(losses));
    refs[REMEDIATION_CLAIM_LOSSES_REF] = serde_json::json!(losses);
    refs[REMEDIATION_CLAIM_RETRY_AFTER_REF] = serde_json::json!(retry_after);
    let ci_requested = refs
        .get(CI_REMEDIATION_REQUESTED_REF)
        .and_then(serde_json::Value::as_bool)
        == Some(true);
    let ci_attempts = (ci_requested && lease_live && dep_ready && !provider_blocked).then(|| {
        let attempts = refs
            .get(CI_REMEDIATION_ATTEMPTS_REF)
            .and_then(serde_json::Value::as_i64)
            .unwrap_or(0)
            .saturating_add(1);
        refs[CI_REMEDIATION_ATTEMPTS_REF] = serde_json::json!(attempts);
        attempts
    });
    // `updated_at` is deliberately unchanged: a housekeeping marker must not
    // extend the sweep's rework provisioning grace.
    tx.execute(
        "UPDATE tasks SET refs=?2 WHERE id=?1 AND status='rework'",
        params![id, refs.to_string()],
    )?;
    tx.commit()?;
    Ok(Some(RemediationClaimDeferral {
        losses,
        retry_after,
        ci_attempts,
    }))
}

/// Clear stale runtime ownership for a durable CI remediation after daemon
/// restart while preserving its rework status and exact retry intent.
pub fn reset_ci_remediation_for_recovery(conn: &mut Connection, id: i64, now: i64) -> Result<bool> {
    let tx = begin_immediate(conn)?;
    let preserved = tx.execute(
        "UPDATE tasks SET assignee=NULL, updated_at=?2
         WHERE id=?1 AND status='rework' AND json_valid(refs)
           AND json_extract(refs, '$.ci_remediation_requested')=1",
        params![id, now],
    )? == 1;
    if preserved {
        tx.execute(
            "UPDATE claims SET active=0
             WHERE target=?1 AND active=1",
            params![lease_target(id)],
        )?;
        crate::events::emit(
            &tx,
            "ci_remediation_recovered",
            &lease_target(id),
            "daemon restart preserved CI remediation intent",
            now,
        )?;
    }
    tx.commit()?;
    Ok(preserved)
}

/// Atomically fail a reviewer only while it still owns the active review phase.
///
/// Reviewer processes are turn-oriented and may exit after their verdict has
/// already transferred the task to remediation. The ownership predicate and
/// `AgentFailed` transition must therefore share one write transaction. An
/// unconsumed verdict from the same reviewer also returns `None`: Phase 2 must
/// consume that durable authority before a failure can release the reviewer.
pub fn fail_reviewer_if_owner(
    conn: &mut Connection,
    reviewer: &str,
    id: i64,
    reason: &str,
    now: i64,
) -> Result<Option<TransitionResult>> {
    let tx = begin_immediate(conn)?;
    let still_owns_review = tx
        .query_row(
            "SELECT 1 FROM tasks
             WHERE id=?1 AND status='in-review' AND reviewer=?2",
            params![id, reviewer],
            |_| Ok(()),
        )
        .optional()?
        .is_some();
    if !still_owns_review {
        tx.commit()?;
        return Ok(None);
    }

    // A reviewer can submit after the daemon's Phase 1 mailbox snapshot but
    // before a later phase attempts this failure. The Done row is durable
    // lifecycle authority even though Phase 2 has not folded it yet. Check it
    // in this same write transaction so AgentFailed cannot clear the reviewer
    // and orphan that verdict for next tick's phantom-row handling.
    let pending_verdict: bool = tx.query_row(
        "SELECT EXISTS(
             SELECT 1 FROM mailbox
             WHERE agent=?1 AND kind='done' AND task_id=?2
               AND verdict IS NOT NULL AND consumed_at IS NULL
         )",
        params![reviewer, id],
        |row| row.get(0),
    )?;
    if pending_verdict {
        tx.commit()?;
        return Ok(None);
    }

    apply_event_tx(
        tx,
        reviewer,
        id,
        &Event::AgentFailed {
            reason: reason.to_string(),
        },
        now,
        |_| Ok(()),
    )
    .map(Some)
}

/// Terminalize a CI-fix task and its bound branch-sync row when the PR target
/// no longer matches the exact fix head published under the daemon's lease.
/// The caller owns an immediate transaction and has already resolved the live
/// target. This guarded write re-proves the active binding, review phase, and
/// persisted publication head before revoking all task authority.
pub fn fail_branch_sync_ci_fix_stale_authority_tx(
    tx: &rusqlite::Transaction<'_>,
    task_id: i64,
    pr: i64,
    expected_head: &str,
    observed_target: &str,
    now: i64,
) -> Result<bool> {
    let reason = format!(
        "branch sync CI-fix stale authority: expected PR #{pr} head {expected_head}, observed {observed_target}"
    );
    let changed = tx.execute(
        "UPDATE tasks
         SET status='failed',assignee=NULL,reviewer=NULL,updated_at=?1
         WHERE id=?2 AND status='in-review'
           AND EXISTS (
               SELECT 1 FROM branch_syncs b
               WHERE b.task_id=tasks.id AND b.pr=?3 AND b.phase='ci_failed' AND b.active=1
           )
           AND EXISTS (
               SELECT 1 FROM pr_targets p
               WHERE p.task_id=tasks.id AND p.pr_number=?3 AND p.head_sha=?4
           )",
        params![now, task_id, pr, expected_head],
    )?;
    if changed != 1 {
        return Ok(false);
    }
    deactivate_lease(tx, task_id, now)?;
    let failed_sync = crate::branch_sync::fail_for_task_tx(tx, task_id, &reason, now)?;
    if failed_sync.is_none() {
        return Err(QuorumError::Io(format!(
            "task #{task_id} lost its branch-sync binding during stale-authority failure"
        )));
    }
    tx.execute(
        "INSERT INTO task_notes(task_id,ts,agent,body)
         VALUES (?1,?2,'daemon',?3)",
        params![task_id, now, reason],
    )?;
    crate::events::emit(tx, "task_failed", &lease_target(task_id), &reason, now)?;
    tx.execute(
        "INSERT INTO messages(ts,author,topic,kind,body,refs,expires_at,recipient)
         VALUES (?1,'daemon',?2,'alert',?3,?4,?5,'owner')",
        params![
            now,
            crate::feed::DEFAULT_TOPIC,
            format!("task #{task_id}: {reason}; no automatic retry"),
            format!("task:{task_id}"),
            now + crate::feed::DEFAULT_MESSAGE_TTL_SECS,
        ],
    )?;
    crate::decomposition::block_graph_if_child_failed(tx, task_id, &reason, now)?;
    Ok(true)
}

/// Verdict supplied to late-review recovery. R1/R2 is deliberately not an
/// input: it is derived from the durable `agent_runs.sub_role` identity.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LateReviewerVerdict {
    Approved,
    Changes,
}

/// Fold a worker submission that committed before a daemon restart into the
/// lifecycle before generic recovery can discard the journal identity that
/// proves its authority. The exact mailbox row is re-read and consumed in the
/// same transaction as the lifecycle transition.
fn late_grok_initial_handoff(
    refs: Option<&str>,
    task_id: i64,
    agent: &str,
) -> Option<InitialWorkerSession> {
    let refs: serde_json::Value = serde_json::from_str(refs?).ok()?;
    let initial = runner_state::initial_worker_session(&refs)?;
    // Rework advances the current continuation; the initial handoff remains
    // the immutable proof of the original worker assignment.
    let _current_continuation =
        runner_state::continuation(&refs, ContinuationSlot::Worker, "grok")?;
    (initial.task_id == task_id
        && initial.agent == agent
        && initial.role == "worker"
        && initial.provider == "grok"
        && initial.runner == "grok"
        && initial.pending_turn.provider == "grok")
        .then_some(initial)
}

/// A late Grok delivery has no live process to re-authorize its terminal
/// record. Its original handoff must therefore already be durable and still
/// trace to the exact initial worker run and immutable assignment before the
/// startup transaction can expose review state.
fn late_grok_handoff_is_durable(
    tx: &Transaction<'_>,
    task_id: i64,
    agent: &str,
    refs: Option<&str>,
) -> Result<bool> {
    let Some(initial) = late_grok_initial_handoff(refs, task_id, agent) else {
        return Ok(false);
    };
    tx.query_row(
        "SELECT EXISTS(
             SELECT 1
             FROM agent_runs initial_run
             JOIN role_assignments initial_assignment
               ON initial_assignment.id=initial_run.role_assignment_id
             WHERE initial_run.task_id=?1
               AND initial_run.agent_name=?2
               AND initial_run.role='worker'
               AND initial_run.provider='grok'
               AND initial_run.role_assignment_id=?3
               AND initial_run.model=?4
               AND initial_run.effort=?5
               AND initial_assignment.task_id=?1
               AND initial_assignment.responsibility_key=?6
               AND initial_assignment.role='worker'
               AND initial_assignment.provider='grok'
               AND initial_assignment.runner='grok'
               AND initial_assignment.model=?4
               AND initial_assignment.effort=?5
         )
         AND EXISTS(
             SELECT 1
             FROM agent_runs active_run
             WHERE active_run.task_id=?1
               AND active_run.agent_name=?2
               AND active_run.role='worker'
               AND active_run.provider='grok'
               AND active_run.model=?4
               AND active_run.effort=?5
               AND active_run.ended_at IS NULL
         )",
        params![
            task_id,
            agent,
            initial.role_assignment_id,
            initial.model,
            initial.effort,
            initial.responsibility_key,
        ],
        |row| row.get(0),
    )
    .map_err(Into::into)
}

pub fn recover_late_worker_completion(
    conn: &mut Connection,
    mailbox_id: i64,
    agent: &str,
    task_id: i64,
    pr: i64,
    publication: Option<&PublishedWorkerPublication>,
    now: i64,
) -> Result<bool> {
    let tx = begin_immediate(conn)?;
    let recovered: Option<(String, Option<String>, Option<String>)> = tx
        .query_row(
            "SELECT t.status,t.refs,j.provider
             FROM mailbox m
             JOIN tasks t ON t.id=m.task_id
             JOIN journal j ON j.agent=m.agent AND j.role='worker'
                           AND j.task_id=m.task_id
             WHERE m.id=?1 AND m.consumed_at IS NULL AND m.kind='done'
               AND m.verdict IS NULL AND m.agent=?2 AND m.task_id=?3
               AND (m.pr=?4 OR m.pr IS NULL)
               AND t.status IN ('working','rework') AND t.assignee=m.agent
               AND (json_extract(t.refs, '$.pr') IS NULL
                    OR json_extract(t.refs, '$.pr')=?4)
               AND EXISTS (
                   SELECT 1 FROM agent_runs ar
                   WHERE ar.task_id=m.task_id AND ar.agent_name=m.agent
                     AND ar.role='worker'
               )",
            params![mailbox_id, agent, task_id, pr],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .optional()?;
    let Some((status, refs, journal_provider)) = recovered else {
        tx.commit()?;
        return Ok(false);
    };
    // Current journal entries carry their provider. Older rows did not, so
    // preserve their non-Grok recovery behavior while still failing closed if
    // their matching worker evidence identifies Grok.
    let grok_run_exists: bool = tx.query_row(
        "SELECT EXISTS(
             SELECT 1 FROM agent_runs
             WHERE task_id=?1 AND agent_name=?2 AND role='worker' AND provider='grok'
         )",
        params![task_id, agent],
        |row| row.get(0),
    )?;
    let grok_recovery = journal_provider.as_deref() == Some("grok")
        || (journal_provider.is_none() && grok_run_exists);
    if grok_recovery && !late_grok_handoff_is_durable(&tx, task_id, agent, refs.as_deref())? {
        tx.commit()?;
        return Ok(false);
    }
    let event = if status == "rework" {
        Event::ReworkPushed
    } else {
        Event::SignaledDone { pr: pr.to_string() }
    };
    // A controlled shutdown intentionally revokes the worker lease but keeps
    // the task assigned for restart recovery. For an exact Grok handoff, defer
    // housekeeping until after the already-authorized terminal transition so
    // that sweep cannot erase that assignment between its validation and the
    // lifecycle event. The entire sequence remains one immediate transaction.
    apply_event_tx_with_deferred_sweep(tx, agent, task_id, &event, now, grok_recovery, |tx| {
        if let Some(publication) = publication {
            settle_published_worker_tx(tx, task_id, publication, now)?;
        } else {
            tx.execute(
                "UPDATE tasks
                 SET refs=json_remove(COALESCE(refs, '{}'), '$.daemon_publication')
                 WHERE id=?1",
                params![task_id],
            )?;
        }
        consume_late_mailbox(tx, mailbox_id, now)
    })
    .map(|_| true)
}

/// Fold a reviewer verdict that committed before a daemon restart. Validation,
/// approval persistence/invalidation, transition, remediation feedback, and
/// mailbox consumption are deliberately one immediate transaction.
#[allow(clippy::too_many_arguments)]
pub fn recover_late_reviewer_verdict(
    conn: &mut Connection,
    mailbox_id: i64,
    agent: &str,
    task_id: i64,
    pr: i64,
    verdict: LateReviewerVerdict,
    blocking_count: i64,
    reviewed_head_sha: &str,
    remediation_feedback: Option<&str>,
    now: i64,
) -> Result<bool> {
    let tx = begin_immediate(conn)?;
    let reviewer_state: Option<(String, String)> = tx
        .query_row(
            "SELECT CASE WHEN ar.sub_role='r2' THEN 'r2' WHEN ar.sub_role IS NULL THEN 'r1' END,
                    t.status
             FROM mailbox m
             JOIN tasks t ON t.id=m.task_id
             JOIN journal j ON j.agent=m.agent AND j.role='reviewer'
                           AND j.task_id=m.task_id AND j.pr=m.pr
             JOIN agent_runs ar ON ar.id=(
                 SELECT MAX(ar2.id) FROM agent_runs ar2
                 WHERE ar2.task_id=m.task_id AND ar2.agent_name=m.agent
                   AND ar2.role='reviewer'
             )
             WHERE m.id=?1 AND m.consumed_at IS NULL AND m.kind='done'
               AND m.agent=?2 AND m.task_id=?3 AND m.pr=?4
               AND ((t.status='in-review' AND t.reviewer=m.agent)
                    OR (?5='changes' AND t.status='rework'))
               AND (ar.sub_role IS NULL OR ar.sub_role='r2')
               AND ((?5='approved' AND m.verdict='approved')
                    OR (?5='changes' AND m.verdict='changes'))",
            params![
                mailbox_id,
                agent,
                task_id,
                pr,
                match verdict {
                    LateReviewerVerdict::Approved => "approved",
                    LateReviewerVerdict::Changes => "changes",
                }
            ],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    let Some((role, task_status)) = reviewer_state else {
        tx.commit()?;
        return Ok(false);
    };

    let author: String = tx.query_row(
        "SELECT COALESCE(author, '') FROM tasks WHERE id=?1",
        params![task_id],
        |row| row.get(0),
    )?;

    match verdict {
        LateReviewerVerdict::Approved => {
            if reviewed_head_sha.is_empty() {
                tx.commit()?;
                return Ok(false);
            }
            if role == "r2" {
                let valid_r1 = tx
                    .query_row(
                        "SELECT 1 FROM approvals
                         WHERE pr_number=?1 AND review_role='r1' AND task_id=?2
                           AND verdict='approved' AND blocking_count=0
                           AND approved_head_sha=?3 AND reviewer != ?4",
                        params![pr, task_id, reviewed_head_sha, agent],
                        |_| Ok(()),
                    )
                    .optional()?
                    .is_some();
                if !valid_r1 {
                    tx.commit()?;
                    return Ok(false);
                }
                return apply_event_tx(tx, agent, task_id, &Event::VerdictApprove, now, |tx| {
                    upsert_late_approval(
                        tx,
                        pr,
                        &role,
                        task_id,
                        &author,
                        agent,
                        blocking_count,
                        reviewed_head_sha,
                        now,
                    )?;
                    consume_late_mailbox(tx, mailbox_id, now)
                })
                .map(|_| true);
            }
            upsert_late_approval(
                &tx,
                pr,
                &role,
                task_id,
                &author,
                agent,
                blocking_count,
                reviewed_head_sha,
                now,
            )?;
            consume_late_mailbox(&tx, mailbox_id, now)?;
            tx.commit()?;
            Ok(true)
        }
        LateReviewerVerdict::Changes => {
            let remediation_feedback = remediation_feedback
                .map(str::trim)
                .filter(|feedback| !feedback.is_empty())
                .unwrap_or("Changes requested.");
            // The live path commits VerdictChanges before installing the
            // sticky worker's replacement lease. A daemon death in that gap
            // leaves this exact reviewer result unconsumed with the task
            // already in rework. Preserve the feedback and consume the
            // reviewer authority here; dormant recovery will re-install the
            // exact worker lease and resume its continuation.
            if task_status == "rework" {
                tx.execute(
                    "DELETE FROM approvals WHERE pr_number=?1 AND task_id=?2",
                    params![pr, task_id],
                )?;
                tx.execute(
                    "UPDATE tasks SET refs=json_set(COALESCE(refs, '{}'),
                       '$.remediation_feedback', ?2)
                     WHERE id=?1 AND status='rework'",
                    params![task_id, remediation_feedback],
                )?;
                consume_late_mailbox(&tx, mailbox_id, now)?;
                tx.commit()?;
                return Ok(true);
            }
            apply_event_tx(tx, agent, task_id, &Event::VerdictChanges, now, |tx| {
                tx.execute(
                    "DELETE FROM approvals WHERE pr_number=?1 AND task_id=?2",
                    params![pr, task_id],
                )?;
                tx.execute(
                    "UPDATE tasks SET assignee=NULL,
                     refs=json_set(COALESCE(refs, '{}'),
                       '$.daemon_rework_retry_requested', json('true'),
                       '$.remediation_feedback', ?2)
                     WHERE id=?1 AND status='rework'",
                    params![task_id, remediation_feedback],
                )?;
                consume_late_mailbox(tx, mailbox_id, now)
            })
            .map(|_| true)
        }
    }
}

fn consume_late_mailbox(tx: &Transaction<'_>, mailbox_id: i64, now: i64) -> Result<()> {
    let changed = tx.execute(
        "UPDATE mailbox SET consumed_at=?1 WHERE id=?2 AND consumed_at IS NULL",
        params![now, mailbox_id],
    )?;
    if changed != 1 {
        return Err(QuorumError::Io(format!(
            "late mailbox row {mailbox_id} was not consumed"
        )));
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn upsert_late_approval(
    tx: &Transaction<'_>,
    pr: i64,
    role: &str,
    task_id: i64,
    author: &str,
    reviewer: &str,
    blocking_count: i64,
    reviewed_head_sha: &str,
    now: i64,
) -> Result<()> {
    tx.execute(
        "INSERT INTO approvals
           (pr_number, review_role, task_id, author, reviewer, verdict,
            blocking_count, approved_head_sha, created_at)
         VALUES (?1,?2,?3,?4,?5,'approved',?6,?7,?8)
         ON CONFLICT(pr_number, review_role) DO UPDATE SET
           task_id=excluded.task_id, author=excluded.author,
           reviewer=excluded.reviewer, verdict=excluded.verdict,
           blocking_count=excluded.blocking_count,
           approved_head_sha=excluded.approved_head_sha,
           created_at=excluded.created_at",
        params![
            pr,
            role,
            task_id,
            author,
            reviewer,
            blocking_count,
            reviewed_head_sha,
            now
        ],
    )?;
    Ok(())
}

fn apply_event_tx<F>(
    tx: Transaction<'_>,
    agent: &str,
    id: i64,
    event: &Event,
    now: i64,
    before_commit: F,
) -> Result<TransitionResult>
where
    F: FnOnce(&Transaction<'_>) -> Result<()>,
{
    apply_event_tx_with_deferred_sweep(tx, agent, id, event, now, false, before_commit)
}

/// Variant of [`apply_event_tx`] that carries the actionable findings text for
/// the transition. Only a review-only/no-rework close consumes it (durable
/// `refs.review_outcome_findings` and the findings note); every other
/// transition ignores it.
/// Whether a crash-recovery transition spends the task's recovery budget.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RecoveryCharge {
    Charge,
    /// A busy-ceiling reap within the task wall ceiling: requeue without
    /// incrementing `recovery_attempts` or applying its exhaustion guard.
    Waive {
        wall_used_secs: u64,
        wall_max_secs: u64,
    },
}

fn apply_event_tx_with_findings<F>(
    tx: Transaction<'_>,
    agent: &str,
    id: i64,
    event: &Event,
    now: i64,
    findings: Option<&str>,
    before_commit: F,
) -> Result<TransitionResult>
where
    F: FnOnce(&Transaction<'_>) -> Result<()>,
{
    apply_event_tx_inner(
        tx,
        agent,
        id,
        event,
        now,
        false,
        findings,
        RecoveryCharge::Charge,
        before_commit,
    )
}

fn apply_event_tx_with_deferred_sweep<F>(
    tx: Transaction<'_>,
    agent: &str,
    id: i64,
    event: &Event,
    now: i64,
    defer_sweep: bool,
    before_commit: F,
) -> Result<TransitionResult>
where
    F: FnOnce(&Transaction<'_>) -> Result<()>,
{
    apply_event_tx_inner(
        tx,
        agent,
        id,
        event,
        now,
        defer_sweep,
        None,
        RecoveryCharge::Charge,
        before_commit,
    )
}

#[allow(clippy::too_many_arguments)]
fn apply_event_tx_inner<F>(
    tx: Transaction<'_>,
    agent: &str,
    id: i64,
    event: &Event,
    now: i64,
    defer_sweep: bool,
    findings: Option<&str>,
    recovery_charge: RecoveryCharge,
    before_commit: F,
) -> Result<TransitionResult>
where
    F: FnOnce(&Transaction<'_>) -> Result<()>,
{
    crate::agents::touch(&tx, agent, now)?;
    if !defer_sweep {
        crate::sweep::sweep_on_write(&tx, now, SWEEP_LIMIT)?;
    }

    let task = tx
        .query_row(
            &format!("SELECT {COLS} FROM tasks WHERE id=?1"),
            params![id],
            row_to_task,
        )
        .optional()?
        .ok_or_else(|| QuorumError::Usage(format!("task {id} not found")))?;

    let status = task.status.parse::<Status>().map_err(QuorumError::Usage)?;

    match event {
        Event::PlanningStarted
        | Event::PlanMaterialized
        | Event::PlanningBlocked { .. }
        | Event::GraphCompleted => {
            tx.commit()?;
            return Err(QuorumError::Usage(
                "decomposition lifecycle events require daemon authority".into(),
            ));
        }
        Event::SignaledDone { .. } | Event::ReworkPushed => {
            // Authorize by current assignee (fast path), then by active run
            // capability (handles replacement workers whose author field was
            // preserved for branch-naming provenance).
            let is_assignee = task.assignee.as_deref() == Some(agent);
            if !is_assignee {
                let has_cap =
                    crate::capabilities::active_for_agent_task(&tx, agent, id, "worker")?.is_some();
                if !has_cap {
                    tx.commit()?;
                    return Err(QuorumError::NotHolder);
                }
            }
        }
        Event::VerdictApprove | Event::VerdictChanges => {
            if task.reviewer.as_deref() != Some(agent) {
                tx.commit()?;
                return Err(QuorumError::NotHolder);
            }
        }
        Event::Claimed { .. }
        | Event::ReviewerAttached { .. }
        | Event::ChecksFailed { .. }
        | Event::LeaseExpired
        | Event::AgentFailed { .. }
        | Event::ControlledShutdown
        | Event::Cancelled { .. }
        | Event::MergeSucceeded
        | Event::MergeFailed { .. }
        | Event::MergeConflict
        | Event::PrFoundMerged
        | Event::PrFoundClosed => {}
    }

    let view = TaskView {
        status,
        author: task.author.clone(),
        reviewer: task.reviewer.clone(),
        rework_round: task.rework_round as u32,
        rework_cap: task.effective_rework_cap(),
        pr: extract_pr_from_refs(&task.refs),
        review_only: task.review_only,
        no_rework: task.no_rework,
    };

    let (mut new_status, mut effects) = crate::lifecycle::transition(&view, event)
        .map_err(|e| QuorumError::Usage(e.to_string()))?;

    // Storage-level backstop for the review-only/no-rework contract: no
    // transition may ever put such a task into a remediation phase.
    if task.no_rework && matches!(new_status, Status::Rework | Status::Working) {
        return Err(QuorumError::Io(format!(
            "task #{id} is review-only (no-rework) and must never enter {new_status}"
        )));
    }
    let no_rework_outcome = (task.no_rework && new_status == Status::Done)
        .then(|| no_rework_outcome_kind(event))
        .flatten();

    // Recovery budget: crash-recovery transitions (Working/Rework → Open or
    // Rework via AgentFailed/LeaseExpired) are bounded. Park loudly in Failed
    // when exhausted; only an explicit caller may originate Cancelled.
    let is_crash_recovery = matches!(new_status, Status::Open | Status::Rework)
        && matches!(status, Status::Working | Status::Rework)
        && matches!(event, Event::AgentFailed { .. } | Event::LeaseExpired);
    let charges_recovery = is_crash_recovery && recovery_charge == RecoveryCharge::Charge;

    let failure_cause = match event {
        Event::AgentFailed { reason } => reason.as_str(),
        Event::LeaseExpired => "lease expired",
        _ => "unknown",
    };

    // A branch-sync judgment worker gets no crash-recovery retry: a failed or
    // lease-expired worker fails the task and its bound sync row together.
    let branch_sync_failure =
        is_crash_recovery && crate::branch_sync::active_for_task(&tx, id)?.is_some();
    if branch_sync_failure {
        new_status = Status::Failed;
        effects.retain(|e| !matches!(e, Effect::NotifyOwner { .. } | Effect::ResumeWorker));
        if !effects.contains(&Effect::ReleaseLease) {
            effects.push(Effect::ReleaseLease);
        }
        let reason = format!("branch sync judgment worker failed without retry: {failure_cause}");
        crate::branch_sync::fail_for_task_tx(&tx, id, &format!("task #{id}: {reason}"), now)?;
        effects.push(Effect::NotifyOwner { reason });
    } else if charges_recovery && task.recovery_attempts >= MAX_RECOVERY_ATTEMPTS {
        new_status = Status::Failed;
        // A terminal recovery exhaustion must not retain the rework respawn
        // effect selected before this storage-level budget guard.
        effects.retain(|e| !matches!(e, Effect::NotifyOwner { .. } | Effect::ResumeWorker));
        if !effects.contains(&Effect::ReleaseLease) {
            effects.push(Effect::ReleaseLease);
        }
        effects.push(Effect::NotifyOwner {
            reason: format!(
                "recovery budget exhausted ({}/{MAX_RECOVERY_ATTEMPTS} attempts); \
                 last failure: {failure_cause}",
                task.recovery_attempts,
            ),
        });
    }

    // A reviewer rejecting a branch-sync judgment at its immutable rework cap
    // terminalizes both authorities together. Leaving the sync row active
    // would strand the directed branch pair after the task becomes Failed.
    let review_rework_cap_exhausted = status == Status::InReview
        && new_status == Status::Failed
        && matches!(event, Event::VerdictChanges)
        && task.rework_round >= i64::from(task.effective_rework_cap());
    if review_rework_cap_exhausted {
        crate::branch_sync::fail_for_task_tx(
            &tx,
            id,
            &format!(
                "task #{id}: branch sync judgment review rework cap ({}) exceeded",
                task.effective_rework_cap()
            ),
            now,
        )?;
    }

    // Reset recovery counter on meaningful lifecycle handoff.
    let reset_recovery = matches!(
        (&status, &new_status, event),
        (
            Status::Working,
            Status::InReview,
            Event::SignaledDone { .. }
        ) | (Status::Rework, Status::InReview, Event::ReworkPushed)
    );
    let recovery_attempts = if reset_recovery {
        0
    } else if charges_recovery && matches!(new_status, Status::Open | Status::Rework) {
        task.recovery_attempts + 1
    } else {
        task.recovery_attempts
    };

    let new_status_str = new_status.to_string();
    let mut author = task.author.clone();
    let mut reviewer = task.reviewer.clone();
    let mut rework_round = task.rework_round;
    let mut assignee = task.assignee.clone();
    let mut refs = task.refs.clone();
    if is_crash_recovery && new_status == Status::Failed {
        refs = clear_recovered_remediation_retry(refs.as_deref())?;
        refs = Some(set_parked_refs(
            refs.as_deref(),
            failure_cause,
            if status == Status::Rework {
                "rework"
            } else {
                "open"
            },
            None,
        )?);
    }
    // A terminal remediation recovery (the immutable rework cap or recovery
    // budget is exhausted) remains owner-gated. Write durable park markers
    // only after the lifecycle layer has selected Failed.
    // Every Failed park is owner-gated. In particular, daemon teardown must
    // not put a runnable retry marker on a terminal row: after restart the
    // pre-shutdown selection is no longer authoritative.
    // A no-rework task is never parked for a rework resume: there is no
    // remediation to retry, so its defensive Failed stays owner-gated.
    let is_remediation_death_park = task.review_only
        && !task.no_rework
        && status == Status::Rework
        && new_status == Status::Failed
        && matches!(event, Event::AgentFailed { .. } | Event::LeaseExpired);
    if is_remediation_death_park {
        refs = clear_recovered_remediation_retry(refs.as_deref())?;
        refs = Some(set_parked_refs(
            refs.as_deref(),
            failure_cause,
            "rework",
            None,
        )?);
    }
    if is_crash_recovery && new_status == Status::Rework {
        refs = Some(set_recovered_remediation_retry(refs.as_deref())?);
        // The prior worker is gone.  Keep the durable author identity, but
        // leave the task unassigned so the exact-remediation reconciler is
        // visibly responsible for installing its replacement lease.
        assignee = None;
    }

    if is_crash_recovery {
        // Durable, bounded record of why the worker died so the replacement
        // worker's prompt can carry it (owner alerts are ephemeral).
        let cause = crate::classify::truncate_for_prompt(failure_cause, WORKER_FAILURE_CAUSE_LIMIT);
        let body = match recovery_charge {
            RecoveryCharge::Charge => format!(
                "{WORKER_FAILURE_NOTE_PREFIX}{}\n{cause}",
                task.recovery_attempts + 1
            ),
            RecoveryCharge::Waive {
                wall_used_secs,
                wall_max_secs,
            } => format!(
                "{BUSY_CEILING_NOTE_PREFIX} ({}/{MAX_RECOVERY_ATTEMPTS} attempts used; \
                 busy-ceiling wall {wall_used_secs}s of {wall_max_secs}s)\n{cause}",
                task.recovery_attempts
            ),
        };
        tx.execute(
            "INSERT INTO task_notes(task_id, ts, agent, body) VALUES (?1, ?2, 'daemon', ?3)",
            params![id, now, body],
        )?;
    }

    for eff in &effects {
        match eff {
            Effect::SetAuthor { agent } => {
                author = Some(agent.clone());
                assignee = Some(agent.clone());
            }
            Effect::SetReviewer { agent } => {
                reviewer = Some(agent.clone());
                assignee = Some(agent.clone());
            }
            Effect::ClearAuthor => {
                author = None;
            }
            Effect::IncrementReworkRound => {
                rework_round += 1;
            }
            Effect::ReleaseLease => {
                deactivate_lease(&tx, id, now)?;
                if new_status.is_terminal() || new_status == Status::Open {
                    assignee = None;
                } else if new_status == Status::InReview {
                    reviewer = None;
                    assignee = None;
                }
            }
            Effect::NotifyOwner { reason } => {
                let alert_body = format!("task #{id}: {reason}");
                let expires_at = now + crate::feed::DEFAULT_MESSAGE_TTL_SECS;
                tx.execute(
                    "INSERT INTO messages(ts, author, topic, kind, body, refs, expires_at, recipient)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
                    params![
                        now,
                        agent,
                        crate::feed::DEFAULT_TOPIC,
                        "alert",
                        alert_body,
                        format!("task:{id}"),
                        expires_at,
                        "owner"
                    ],
                )?;
            }
            Effect::PostFindingsNote => {
                let body = match no_rework_outcome {
                    Some(kind) => no_rework_findings_note(kind, event, findings),
                    None => "review-only task failed: reviewer requested changes".to_string(),
                };
                tx.execute(
                    "INSERT INTO task_notes(task_id, ts, agent, body) VALUES (?1, ?2, ?3, ?4)",
                    params![id, now, agent, body],
                )?;
            }
            Effect::ResumeWorker => {
                // Rework phase: restore assignee from reviewer back to the
                // worker (author). If a replacement worker later pushes
                // rework, the assignee check may still miss — the capability
                // fallback in the authorization match covers that case.
                assignee = author.clone();
            }
            _ => {}
        }
    }

    if let Event::SignaledDone { pr } = event {
        refs = Some(merge_pr_into_refs(&task.refs, pr));
    }
    if let Some(kind) = no_rework_outcome {
        refs = Some(set_no_rework_outcome_refs(
            refs.as_deref(),
            kind,
            event,
            findings,
            now,
        )?);
    }
    if matches!(event, Event::SignaledDone { .. } | Event::ReworkPushed)
        && new_status == Status::InReview
    {
        refs = clear_runner_retry_refs(refs.as_deref())?;
    }

    // Only daemon-observed merge events can establish merged completion
    // provenance through the lifecycle path. Other transitions preserve the
    // existing value; historical NULL remains unknown rather than inferred.
    let completion_provenance = matches!(event, Event::MergeSucceeded | Event::PrFoundMerged)
        .then_some(COMPLETION_PROVENANCE_MERGED);

    tx.execute(
        "UPDATE tasks SET status=?1, assignee=?2, author=?3, reviewer=?4, \
         rework_round=?5, refs=?6, updated_at=?7, recovery_attempts=?9, \
         completion_provenance=COALESCE(?10,completion_provenance) WHERE id=?8",
        params![
            new_status_str,
            assignee,
            author,
            reviewer,
            rework_round,
            refs,
            now,
            id,
            recovery_attempts,
            completion_provenance,
        ],
    )?;
    // A new lifecycle generation is a new turn: release every collaboration
    // attempt still bound to the earlier generation in this same transaction,
    // so a run that stays live into the new turn is rebound to a fresh attempt
    // on its next call instead of being left with no usable GitHub tools.
    if rework_round != task.rework_round {
        crate::collaboration_admission::revoke_superseded_generation_attempts(
            &tx,
            id,
            rework_round,
            now,
        )?;
    }
    // The merge-gate observation is only meaningful while merging; every
    // lifecycle exit (done, rework, in-review, failed, cancelled) drops it in
    // this same transaction. Terminal writes go through the shared terminal
    // helper, which also clears `pending_resume`.
    if new_status.is_terminal() {
        finish_terminal_status_write_tx(&tx, id)?;
    } else if status == Status::Merging && new_status != Status::Merging {
        clear_merge_checks_tx(&tx, id)?;
    }

    let event_kind = format!("task_{}", new_status_str.replace('-', "_"));
    crate::events::emit(
        &tx,
        &event_kind,
        &lease_target(id),
        &format!("by {agent}{}", event_cause_suffix(event)),
        now,
    )?;

    // Generated children use the ordinary lifecycle, but the final transition
    // to done also owns the decomposition aggregate. Keep child completion,
    // graph completion, and source completion in this same write transaction
    // for every event that can reach done (currently MergeSucceeded and
    // PrFoundMerged).
    if new_status == Status::Done {
        crate::decomposition::complete_graph_if_final_child(&tx, id, now)?;
    }

    before_commit(&tx)?;

    if defer_sweep {
        crate::sweep::sweep_on_write(&tx, now, SWEEP_LIMIT)?;
    }

    let mut result_task = tx.query_row(
        &format!("SELECT {COLS} FROM tasks WHERE id=?1"),
        params![id],
        row_to_task,
    )?;
    result_task.ready = compute_ready(&tx, &result_task.depends_on)?;
    tx.commit()?;

    Ok(TransitionResult {
        task: result_task,
        effects,
    })
}

const EVENT_CAUSE_MAX_CHECKS: usize = 5;
const EVENT_CAUSE_MAX_CHECK_CHARS: usize = 80;

/// Durable cause appended to the lifecycle event detail for system-driven rework.
/// The `ci_remediation_*` refs that also carry this are cleared on the next push, so the
/// event row is the only lasting record of why the task re-entered rework. Bounded so a
/// pathological check list cannot grow the events table.
fn event_cause_suffix(event: &Event) -> String {
    match event {
        Event::ChecksFailed { checks } => {
            let mut names: Vec<String> = checks
                .iter()
                .take(EVENT_CAUSE_MAX_CHECKS)
                .map(|c| {
                    c.chars()
                        .map(|ch| if ch.is_control() { ' ' } else { ch })
                        .take(EVENT_CAUSE_MAX_CHECK_CHARS)
                        .collect::<String>()
                })
                .collect();
            if checks.len() > EVENT_CAUSE_MAX_CHECKS {
                names.push(format!("+{} more", checks.len() - EVENT_CAUSE_MAX_CHECKS));
            }
            format!(": ci checks failed: {}", names.join(", "))
        }
        Event::MergeConflict => ": merge conflict".to_string(),
        _ => String::new(),
    }
}

fn clear_runner_retry_refs(refs: Option<&str>) -> Result<Option<String>> {
    let Some(refs) = refs else {
        return Ok(None);
    };
    let mut value: serde_json::Value = serde_json::from_str(refs)
        .map_err(|error| QuorumError::Io(format!("invalid persisted refs JSON: {error}")))?;
    if value.is_object() {
        // The worker delivered a PR, so a staged provider retry is stale —
        // replaying it would re-run already-completed work. Clear both the
        // neutral representation and historical Codex state.
        runner_state::clear_provider_retry(&mut value);
        let object = value.as_object_mut().expect("checked task refs object");
        for key in [
            // Round-scoped remediation context becomes stale once the push
            // completes this round.
            "remediation_feedback",
            PARKED_HEAD_CHECK_REF,
            PARKED_REWORK_RETRY_REF,
            RECOVERED_REMEDIATION_RETRY_REF,
            CI_REMEDIATION_REQUESTED_REF,
            CI_REMEDIATION_PR_REF,
            CI_REMEDIATION_HEAD_SHA_REF,
            CI_REMEDIATION_FEEDBACK_REF,
            CI_REMEDIATION_CHECKS_REF,
            CI_REMEDIATION_ATTEMPTS_REF,
            // The busy-ceiling wall budget is per delivery round, like the
            // recovery budget this handoff also resets.
            BUSY_CEILING_WALL_SECS_REF,
        ] {
            object.remove(key);
        }
    }
    Ok(Some(value.to_string()))
}

// ── set_body (daemon post-event body annotation) ─────────────────────────────

pub fn set_body(conn: &mut Connection, id: i64, body: &str, now: i64) -> Result<()> {
    let tx = begin_immediate(conn)?;
    let current: Option<(Option<String>, Option<String>)> = tx
        .query_row(
            "SELECT body, refs FROM tasks WHERE id=?1",
            params![id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    let Some((existing_body, existing_refs)) = current else {
        tx.commit()?;
        return Ok(());
    };
    let refs = if existing_body.as_deref() == Some(body) {
        existing_refs
    } else {
        invalidate_classifier_refs(&existing_refs, None)
    };
    tx.execute(
        "UPDATE tasks SET body=?1, refs=?2, updated_at=?3 WHERE id=?4",
        params![body, refs, now, id],
    )?;
    tx.commit()?;
    Ok(())
}

// ── update (backward compat for serve/) ───────────────────────────────────────

pub fn update(
    conn: &mut Connection,
    agent: &str,
    id: i64,
    fields: &TaskUpdate,
    now: i64,
) -> Result<Task> {
    let edit_requested =
        fields.body.is_some() || fields.refs.is_some() || fields.depends_on.is_some();
    if fields.status == Some("cancelled") && !edit_requested {
        match crate::decomposition::cancel_source_graph(
            conn,
            agent,
            id,
            fields.expected_revision,
            now,
        )? {
            crate::decomposition::SourceCancellation::Cancelled => {
                return get(conn, id)?.ok_or(QuorumError::NotHolder);
            }
            crate::decomposition::SourceCancellation::Rejected => {
                return Err(QuorumError::NotHolder);
            }
            crate::decomposition::SourceCancellation::NotGraphSource => {}
        }
    }
    struct EditableSnapshot {
        body: Option<String>,
        depends_on: Option<String>,
        refs: Option<String>,
        revision: i64,
        edit_count: i64,
    }

    if edit_requested && fields.expected_revision.is_none() {
        return Err(QuorumError::Usage(
            "task edits require --expected-revision".into(),
        ));
    }
    if let Some(s) = fields.status {
        if !STATUSES.contains(&s) {
            return Err(QuorumError::Usage(format!("invalid status: {s}")));
        }
        if s == "done" {
            return Err(QuorumError::Usage(
                "task-update cannot set status 'done'; use `quorum submit` (finished your part) or `quorum task-close` (manual close)".into()
            ));
        }
        let restricted = ["working", "in-review", "rework", "merging", "failed"];
        if restricted.contains(&s) {
            return Err(QuorumError::Usage(format!(
                "task-update cannot set status '{s}'; use lifecycle events instead"
            )));
        }
    }
    if let Some(dep_json) = fields.depends_on {
        validate_depends_on(dep_json)?;
    }

    let tx = begin_immediate(conn)?;
    crate::agents::touch(&tx, agent, now)?;
    crate::sweep::sweep_on_write(&tx, now, SWEEP_LIMIT)?;
    let existing: Option<EditableSnapshot> = tx
        .query_row(
            "SELECT body, depends_on, refs, revision, edit_count FROM tasks WHERE id=?1",
            params![id],
            |row| {
                Ok(EditableSnapshot {
                    body: row.get(0)?,
                    depends_on: row.get(1)?,
                    refs: row.get(2)?,
                    revision: row.get(3)?,
                    edit_count: row.get(4)?,
                })
            },
        )
        .optional()?;
    let Some(existing) = existing else {
        return Err(QuorumError::NotHolder);
    };
    let existing_body = existing.body;
    let existing_depends_on = existing.depends_on;
    let existing_refs = existing.refs;
    let revision = existing.revision;
    let edit_count = existing.edit_count;
    let classifier_input_changed = fields
        .body
        .is_some_and(|body| existing_body.as_deref() != Some(body))
        || fields
            .depends_on
            .is_some_and(|depends_on| existing_depends_on.as_deref() != Some(depends_on));
    let preserved_refs = if classifier_input_changed {
        invalidate_classifier_refs(&existing_refs, fields.refs)
    } else {
        preserve_creator_protected_refs(&existing_refs, fields.refs)
    };
    let edit_changed = fields
        .body
        .is_some_and(|body| existing_body.as_deref() != Some(body))
        || fields
            .depends_on
            .is_some_and(|depends_on| existing_depends_on.as_deref() != Some(depends_on))
        || (fields.refs.is_some() && preserved_refs != existing_refs);

    if edit_requested {
        if fields.expected_revision != Some(revision) {
            return Err(QuorumError::EditRejected(format!(
                "stale --expected-revision: task #{id} is at revision {revision}, \
                 expected {}; re-read the task and retry",
                fields
                    .expected_revision
                    .map_or_else(|| "none".to_string(), |r| r.to_string())
            )));
        }
        if edit_count >= MAX_TASK_EDITS {
            return Err(QuorumError::EditRejected(format!(
                "task #{id} has reached the edit limit ({MAX_TASK_EDITS} edits)"
            )));
        }
        if !edit_changed {
            return Err(QuorumError::EditRejected(format!(
                "no change: the supplied body/refs/depends-on match task #{id} at revision {revision}"
            )));
        }
    }

    let generated_member: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM task_graph_members WHERE task_id=?1)",
        [id],
        |row| row.get(0),
    )?;
    let graph_source: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM task_decompositions
         WHERE source_task_id=?1 AND state NOT IN ('completed','cancelled'))",
        [id],
        |row| row.get(0),
    )?;
    if fields.status == Some("cancelled") && (generated_member || graph_source) {
        return Err(QuorumError::Usage(
            "decomposed tasks must be cancelled through graph cancellation".into(),
        ));
    }
    if edit_requested
        && (generated_member
            || tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM task_decompositions
                 WHERE source_task_id=?1 AND accepted_plan_revision IS NOT NULL)",
                [id],
                |row| row.get::<_, bool>(0),
            )?)
    {
        return Err(QuorumError::Usage(
            "materialized decomposition tasks are immutable".into(),
        ));
    }

    let mut cancel_applied = false;
    let mut n = match fields.status {
        Some("open") => tx.execute(
            "UPDATE tasks SET
                    status='open', assignee=NULL,
                    body  = COALESCE(?3, body),
                    refs  = COALESCE(?4, refs),
                    updated_at = ?5
                 WHERE id=?1 AND assignee=?6 AND status='working'",
            params![
                id,
                "open",
                fields.body,
                preserved_refs.as_deref(),
                now,
                agent
            ],
        )?,
        Some("cancelled") => {
            let rows = tx.execute(
                "UPDATE tasks SET
                    status='cancelled',
                    body  = COALESCE(?3, body),
                    refs  = COALESCE(?4, refs),
                    updated_at = ?5
                 WHERE id=?1 AND (created_by=?6 OR assignee=?6)
                       AND status NOT IN ('done', 'failed', 'cancelled')",
                params![
                    id,
                    "cancelled",
                    fields.body,
                    preserved_refs.as_deref(),
                    now,
                    agent
                ],
            )?;
            cancel_applied = rows > 0;
            if cancel_applied {
                finish_terminal_status_write_tx(&tx, id)?;
            }
            rows
        }
        _ => {
            let rows = tx.execute(
                "UPDATE tasks SET
                    status   = COALESCE(?2, status),
                    body     = COALESCE(?3, body),
                    refs     = COALESCE(?4, refs),
                    updated_at = ?5
                 WHERE id=?1 AND assignee=?6 AND status='working'",
                params![
                    id,
                    fields.status,
                    fields.body,
                    preserved_refs.as_deref(),
                    now,
                    agent
                ],
            )?;
            if rows == 0 && fields.status.is_none() {
                tx.execute(
                    "UPDATE tasks SET
                        body     = COALESCE(?2, body),
                        refs     = COALESCE(?3, refs),
                        updated_at = ?4
                     WHERE id=?1 AND created_by=?5 AND assignee IS NULL
                       AND status IN ('open','planning')",
                    params![id, fields.body, preserved_refs.as_deref(), now, agent],
                )?
            } else {
                rows
            }
        }
    };
    if n == 0 && edit_requested && graph_source && fields.status.is_none() {
        n = tx.execute(
            "UPDATE tasks SET body=COALESCE(?2,body),refs=COALESCE(?3,refs),
                    depends_on=COALESCE(?4,depends_on),updated_at=?5
             WHERE id=?1 AND created_by=?6 AND assignee IS NULL
               AND status IN ('planning','failed')",
            params![
                id,
                fields.body,
                preserved_refs.as_deref(),
                fields.depends_on,
                now,
                agent
            ],
        )?;
    }
    if n == 0 && fields.depends_on.is_none() {
        tx.commit()?;
        return Err(QuorumError::NotHolder);
    }

    if let Some(dep_json) = fields.depends_on {
        let dep_rows = tx.execute(
            "UPDATE tasks SET depends_on=?2, refs=COALESCE(?3, refs), updated_at=?4
             WHERE id=?1 AND (created_by=?5 OR assignee=?5)
                   AND status NOT IN ('done', 'cancelled')
                   AND (
                       status != 'failed'
                       OR (
                           json_valid(refs)
                           AND json_extract(refs, '$.daemon_parked')=1
                       )
                   )",
            params![id, dep_json, preserved_refs.as_deref(), now, agent],
        )?;
        if dep_rows == 0 && n == 0 {
            tx.commit()?;
            return Err(QuorumError::NotHolder);
        }
    }

    if edit_requested {
        let revision_rows = tx.execute(
            "UPDATE tasks SET revision=revision+1,edit_count=edit_count+1,updated_at=?3
             WHERE id=?1 AND revision=?2 AND edit_count < ?4",
            params![id, revision, now, MAX_TASK_EDITS],
        )?;
        if revision_rows != 1 {
            return Err(QuorumError::EditRejected(format!(
                "task #{id} changed concurrently or reached the edit limit; re-read and retry"
            )));
        }
        // An accepted edit before materialization cancels the pending admission
        // aggregate and returns the new revision to ordinary classification.
        if graph_source {
            let graph_id: i64 = tx.query_row(
                "SELECT id FROM task_decompositions WHERE source_task_id=?1
                 AND accepted_plan_revision IS NULL AND active=0",
                [id],
                |row| row.get(0),
            )?;
            tx.execute(
                "DELETE FROM decomposition_attempts WHERE graph_id=?1",
                [graph_id],
            )?;
            tx.execute(
                "DELETE FROM decomposition_cleanup WHERE graph_id=?1",
                [graph_id],
            )?;
            tx.execute(
                "DELETE FROM task_graph_members WHERE graph_id=?1",
                [graph_id],
            )?;
            tx.execute("DELETE FROM task_decompositions WHERE id=?1", [graph_id])?;
            tx.execute(
                "UPDATE tasks SET status='open',assignee=NULL WHERE id=?1",
                [id],
            )?;
        }
    }

    if fields.status.is_none() && fields.body.is_some() {
        let is_unclaimed: bool = tx.query_row(
            "SELECT assignee IS NULL AND status='open' FROM tasks WHERE id=?1",
            params![id],
            |r| r.get(0),
        )?;
        if is_unclaimed {
            tx.execute(
                "INSERT INTO task_notes(task_id, ts, agent, body) VALUES (?1, ?2, ?3, ?4)",
                params![id, now, agent, format!("body replaced by creator {agent}")],
            )?;
        }
    }

    if fields.status == Some("open") {
        deactivate_lease(&tx, id, now)?;
        crate::events::emit(
            &tx,
            "task_released",
            &lease_target(id),
            &format!("released by {agent}"),
            now,
        )?;
    } else if fields.status == Some("cancelled") && cancel_applied {
        deactivate_lease(&tx, id, now)?;
        crate::events::emit(
            &tx,
            "task_cancelled",
            &lease_target(id),
            &format!("cancelled by {agent}"),
            now,
        )?;
        // Refresh durable park refs of parked dependents in the same tx,
        // so a following status read sees the unsatisfiable disposition
        // without waiting for another mutation to trigger a sweep.
        // Gated on `cancel_applied`: a combined status+depends_on edit whose
        // cancel UPDATE affects zero rows (e.g. task already 'failed') must
        // not falsely relabel dependents as cancelled — the guarded
        // depends_on branch may still have applied but the id is not
        // cancelled.
        converge_parked_dependents_of_cancelled(&tx, id, now)?;
    }

    let mut task = tx.query_row(
        &format!("SELECT {COLS} FROM tasks WHERE id=?1"),
        params![id],
        row_to_task,
    )?;
    task.ready = compute_ready(&tx, &task.depends_on)?;
    tx.commit()?;
    Ok(task)
}

/// Daemon-authoritative refs update — bypasses the assignee guard.
/// Used for internal bookkeeping (e.g. persisting runner continuation IDs)
/// where the daemon needs to write task metadata it doesn't "own" via
/// the normal agent-scoped update path.
pub fn update_refs_daemon(conn: &mut Connection, id: i64, refs: &str, now: i64) -> Result<()> {
    let tx = begin_immediate(conn)?;
    let existing: Option<String> = tx
        .query_row("SELECT refs FROM tasks WHERE id=?1", params![id], |r| {
            r.get(0)
        })
        .optional()?
        .flatten();
    let refs = preserve_classifier_refs(&existing, Some(refs)).unwrap_or_else(|| refs.to_string());
    tx.execute(
        "UPDATE tasks SET refs=?2, updated_at=?3 WHERE id=?1",
        params![id, refs, now],
    )?;
    tx.commit()?;
    Ok(())
}

/// Persist daemon-owned publication progress without replacing unrelated refs.
/// The JSON payload is validated by SQLite and survives daemon restarts between
/// remote push, PR creation, verification, and lifecycle transition.
pub fn set_publication_intent(
    conn: &Connection,
    id: i64,
    intent_json: &str,
    now: i64,
) -> Result<()> {
    conn.execute(
        "UPDATE tasks
         SET refs=json_set(COALESCE(refs, '{}'), '$.daemon_publication', json(?2)),
             updated_at=?3
         WHERE id=?1",
        params![id, intent_json, now],
    )?;
    Ok(())
}

#[derive(Debug, PartialEq, Eq)]
pub enum DeadTurnRunnerDisposition {
    DonePending,
    DeliveryRecorded,
    OwnershipTransferred,
    AgentFailed(Box<TransitionResult>),
    ReactionParked,
    /// No outcome or reaction outranked the external runner's blocked
    /// outcome: the task was parked as needs-info with its question.
    RunnerBlockedParked,
    ProviderBlocked,
}

/// An external runner's blocked outcome from a read-write run (spec "Blocked
/// outcome"). Untrusted text: the stream accepts only non-empty strings
/// without NUL, and [`dispose_dead_turn_runner`] re-checks before parking.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunnerBlocked {
    pub question: String,
    /// Each non-empty declared `question_context` value, in declared order.
    pub context: Vec<String>,
}

impl RunnerBlocked {
    fn validate(&self) -> Result<()> {
        let valid = |text: &str| !text.is_empty() && !text.contains('\0');
        if !valid(&self.question) || !self.context.iter().all(|c| valid(c)) {
            return Err(QuorumError::Usage(
                "runner blocked question and context must be non-empty text without NUL".into(),
            ));
        }
        Ok(())
    }

    /// `parked: needs-info\n\nworker <agent> question:\n<question>`, then each
    /// context value on its own line; cut at the note cap on a character
    /// boundary.
    fn note_body(&self, agent: &str) -> String {
        let mut body = format!(
            "parked: {NEEDS_INFO_PARK_REASON}\n\nworker {agent} question:\n{}",
            self.question
        );
        for context in &self.context {
            body.push('\n');
            body.push_str(context);
        }
        truncate_utf8(&body, RUNNER_BLOCKED_NOTE_MAX_BYTES)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ManagedRunRole {
    Worker,
    Reviewer,
}

pub enum ManagedExitDisposition {
    OutcomePending,
    OutcomeRecorded,
    OwnershipTransferred,
    AgentFailed(Box<TransitionResult>),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ManagedExitClassification {
    OutcomePending,
    OutcomeRecorded,
    OwnershipTransferred,
    ActiveWithoutOutcome,
}

fn classify_managed_exit_tx(
    tx: &Transaction<'_>,
    role: ManagedRunRole,
    agent: &str,
    id: i64,
    run_id: Option<&str>,
) -> Result<ManagedExitClassification> {
    let task = tx
        .query_row(
            "SELECT status, assignee, reviewer FROM tasks WHERE id=?1",
            params![id],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, Option<String>>(1)?,
                    row.get::<_, Option<String>>(2)?,
                ))
            },
        )
        .optional()?;
    let Some((status, assignee, reviewer)) = task else {
        return Ok(ManagedExitClassification::OwnershipTransferred);
    };

    let role_name = match role {
        ManagedRunRole::Worker => "worker",
        ManagedRunRole::Reviewer => "reviewer",
    };
    let exact_run_active = match run_id {
        Some(run_id) => {
            crate::capabilities::managed_run_is_active_tx(tx, run_id, agent, id, role_name)?
        }
        None => true,
    };
    let (owns_phase, outcome_predicate) = match role {
        ManagedRunRole::Worker => {
            let has_capability = if run_id.is_some() {
                exact_run_active
            } else {
                crate::capabilities::active_for_agent_task(tx, agent, id, "worker")?.is_some()
            };
            (
                matches!(status.as_str(), "working" | "rework")
                    && exact_run_active
                    && (assignee.as_deref() == Some(agent) || has_capability),
                // Initial daemon-owned publication deliberately submits without
                // a PR; the daemon resolves/creates it after consuming the row.
                // Ownership is checked before a consumed outcome can count, so
                // an earlier round still cannot hide a current worker failure.
                "verdict IS NULL",
            )
        }
        ManagedRunRole::Reviewer => (
            exact_run_active && status == "in-review" && reviewer.as_deref() == Some(agent),
            "verdict IS NOT NULL",
        ),
    };
    let has_pending_outcome = tx.query_row(
        &format!(
            "SELECT EXISTS(
                SELECT 1 FROM mailbox
                WHERE agent=?1 AND kind='done' AND task_id=?2
                  AND consumed_at IS NULL AND {outcome_predicate}
            )"
        ),
        params![agent, id],
        |row| row.get::<_, bool>(0),
    )?;
    if exact_run_active && has_pending_outcome {
        return Ok(ManagedExitClassification::OutcomePending);
    }
    if owns_phase {
        return Ok(ManagedExitClassification::ActiveWithoutOutcome);
    }
    let has_recorded_outcome = tx.query_row(
        &format!(
            "SELECT EXISTS(
                SELECT 1 FROM mailbox
                WHERE agent=?1 AND kind='done' AND task_id=?2
                  AND consumed_at IS NOT NULL AND {outcome_predicate}
            )"
        ),
        params![agent, id],
        |row| row.get::<_, bool>(0),
    )?;
    if exact_run_active && has_recorded_outcome {
        return Ok(ManagedExitClassification::OutcomeRecorded);
    }
    Ok(ManagedExitClassification::OwnershipTransferred)
}

/// Retire only this worker's task authority after its managed process can no
/// longer serve a later rework turn. A successor may already own the task by
/// the time a terminal provider event is drained, so the holder predicate is
/// load-bearing: cleanup for the old process must never deactivate the new
/// owner's lease.
fn settle_retiring_worker_lease_tx(
    tx: &Transaction<'_>,
    agent: &str,
    id: i64,
    run_id: Option<&str>,
) -> Result<()> {
    if let Some(run_id) = run_id {
        // The retiring capability has already been revoked in this
        // transaction. A later active capability for the same reusable
        // name/task identifies a successor, so its lease must survive; older
        // leaked capabilities do not block retirement of this lease.
        tx.execute(
            "UPDATE claims SET active=0
             WHERE target=?1 AND holder=?2 AND active=1
               AND NOT EXISTS (
                   SELECT 1
                   FROM run_capabilities successor
                   JOIN run_capabilities retiring ON retiring.run_id=?4
                   WHERE successor.agent=?2 AND successor.task_id=?3
                     AND successor.role='worker' AND successor.revoked_at IS NULL
                     AND successor.rowid > retiring.rowid
               )",
            params![lease_target(id), agent, id, run_id],
        )?;
    } else {
        tx.execute(
            "UPDATE claims SET active=0
             WHERE target=?1 AND holder=?2 AND active=1",
            params![lease_target(id), agent],
        )?;
    }
    Ok(())
}

/// Atomically classify a managed process exit and fail only a run that still
/// owns its lifecycle phase and has produced no durable outcome.
///
/// A pending matching mailbox row is authoritative. A consumed row is evidence
/// of completion only after the run no longer owns the active phase, so stale
/// rows from earlier rework/review rounds cannot hide a current failure. The
/// ownership check and `AgentFailed` transition share the same immediate
/// transaction. Cleanup-only worker dispositions retire that worker's exact
/// lease in the transaction as well, without deactivating a successor holder.
pub fn dispose_managed_exit(
    conn: &mut Connection,
    role: ManagedRunRole,
    agent: &str,
    id: i64,
    reason: &str,
    now: i64,
) -> Result<ManagedExitDisposition> {
    dispose_managed_exit_inner(conn, role, agent, id, None, reason, now)
}

/// Exact-run variant used by the daemon for all managed process teardown.
/// Classification, capability revocation, and any lifecycle mutation share
/// one immediate transaction.
pub fn dispose_managed_run_exit(
    conn: &mut Connection,
    role: ManagedRunRole,
    agent: &str,
    id: i64,
    run_id: &str,
    reason: &str,
    now: i64,
) -> Result<ManagedExitDisposition> {
    dispose_managed_exit_inner(conn, role, agent, id, Some(run_id), reason, now)
}

/// Outcome of applying a sweep-aware failure to a worker assignment.
#[derive(Debug, PartialEq, Eq)]
pub enum WorkerFailureOutcome {
    /// `AgentFailed` was applied to the task's current status.
    Applied(Box<TransitionResult>),
    /// The write-path sweep in this same transaction already moved the task
    /// out of the worker's `working`/`rework` assignment (normally a lapsed
    /// lease reaped to `open`/`rework`, which also spends a recovery
    /// attempt). A second `AgentFailed` would be an invalid double
    /// transition, so the sweep's result is committed on its own.
    AlreadyRecoveredBySweep,
}

/// Fail a worker assignment without double-transitioning a task the storage
/// sweep already recovered.
///
/// `apply_event` sweeps inside its transaction *before* reading the task. For
/// a worker whose lease lapsed (for example while the daemon was wedged and
/// could not renew it), that sweep reaps `working` to `open`, the subsequent
/// `AgentFailed` is rejected as a transition from `open`, and the rollback
/// discards the reap as well. Here the pre-sweep assignment is read first in
/// the same immediate transaction; if the sweep changed it, the sweep's
/// recovery is committed and no event is applied. Every other status keeps
/// the ordinary `AgentFailed` transition (and its loud rejection when
/// genuinely invalid).
pub fn fail_worker_assignment(
    conn: &mut Connection,
    agent: &str,
    id: i64,
    reason: &str,
    now: i64,
) -> Result<WorkerFailureOutcome> {
    fail_worker_assignment_inner(conn, agent, id, reason, None, now)
}

/// Busy-ceiling variant of [`fail_worker_assignment`]: the worker was reaped
/// while its tool/background work was still outstanding, not because it was
/// dead. In the same immediate transaction, the slot's wall seconds are added
/// to the durable [`BUSY_CEILING_WALL_SECS_REF`]. While that total stays within
/// `max_task_wall_secs`, the requeue spends no recovery attempt; past it (or
/// with no wall ceiling configured) the reap is an ordinary charged failure,
/// so the recovery budget still fails the task.
pub fn fail_worker_assignment_at_busy_ceiling(
    conn: &mut Connection,
    agent: &str,
    id: i64,
    reason: &str,
    slot_wall_secs: u64,
    max_task_wall_secs: Option<u64>,
    now: i64,
) -> Result<WorkerFailureOutcome> {
    fail_worker_assignment_inner(
        conn,
        agent,
        id,
        reason,
        Some((slot_wall_secs, max_task_wall_secs)),
        now,
    )
}

fn fail_worker_assignment_inner(
    conn: &mut Connection,
    agent: &str,
    id: i64,
    reason: &str,
    busy_ceiling: Option<(u64, Option<u64>)>,
    now: i64,
) -> Result<WorkerFailureOutcome> {
    let tx = begin_immediate(conn)?;
    let read_assignment = |tx: &Transaction<'_>| -> Result<Option<(String, Option<String>)>> {
        Ok(tx
            .query_row(
                "SELECT status, assignee FROM tasks WHERE id=?1",
                params![id],
                |row| Ok((row.get::<_, String>(0)?, row.get::<_, Option<String>>(1)?)),
            )
            .optional()?)
    };
    let before = read_assignment(&tx)?;
    crate::sweep::sweep_on_write(&tx, now, crate::sweep::SWEEP_LIMIT)?;
    let after = read_assignment(&tx)?;
    let was_worker_assignment = before
        .as_ref()
        .is_some_and(|(status, _)| matches!(status.as_str(), "working" | "rework"));
    if was_worker_assignment && before != after {
        crate::agents::touch(&tx, agent, now)?;
        tx.commit()?;
        return Ok(WorkerFailureOutcome::AlreadyRecoveredBySweep);
    }
    let recovery_charge = match busy_ceiling {
        None => RecoveryCharge::Charge,
        Some((slot_wall_secs, max_task_wall_secs)) => {
            busy_ceiling_recovery_charge(&tx, id, slot_wall_secs, max_task_wall_secs)?
        }
    };
    apply_event_tx_inner(
        tx,
        agent,
        id,
        &Event::AgentFailed {
            reason: reason.to_string(),
        },
        now,
        true,
        None,
        recovery_charge,
        |tx| {
            // `Merging + AgentFailed` returns to `in-review`, where an
            // unconsumed replay request is unclaimable and also blocks the
            // ready-approved handoff. Approvals survive, so dropping the
            // request lets Phase 5/5b queue a fresh one. An `attempting`
            // marker stays: that attempt's outcome is uncertain.
            tx.execute(
                "UPDATE tasks SET refs=json_remove(refs, '$.daemon_merge_retry')
                 WHERE id=?1 AND status='in-review' AND json_valid(refs)
                   AND json_extract(refs, '$.daemon_merge_retry')='requested'",
                params![id],
            )?;
            if let RecoveryCharge::Waive { wall_used_secs, .. } = recovery_charge {
                // Only a requeue keeps the wall budget; a terminal row needs none.
                tx.execute(
                    "UPDATE tasks SET refs=json_set(COALESCE(refs, '{}'), ?2, ?3)
                     WHERE id=?1 AND status IN ('open','rework')",
                    params![
                        id,
                        format!("$.{BUSY_CEILING_WALL_SECS_REF}"),
                        i64::try_from(wall_used_secs).unwrap_or(i64::MAX)
                    ],
                )?;
            }
            Ok(())
        },
    )
    .map(|transition| WorkerFailureOutcome::Applied(Box::new(transition)))
}

/// Charge decision for a busy-ceiling reap, read in the caller's transaction.
/// A non-numeric or negative stored total charges, so corrupt state can
/// never extend the bound.
fn busy_ceiling_recovery_charge(
    tx: &Transaction<'_>,
    id: i64,
    slot_wall_secs: u64,
    max_task_wall_secs: Option<u64>,
) -> Result<RecoveryCharge> {
    let Some(wall_max_secs) = max_task_wall_secs else {
        return Ok(RecoveryCharge::Charge);
    };
    let stored: Option<rusqlite::types::Value> = tx
        .query_row(
            "SELECT CASE WHEN json_valid(refs) THEN json_extract(refs, ?2) END
             FROM tasks WHERE id=?1",
            params![id, format!("$.{BUSY_CEILING_WALL_SECS_REF}")],
            |row| row.get(0),
        )
        .optional()?;
    let prior = match stored {
        None | Some(rusqlite::types::Value::Null) => 0,
        Some(rusqlite::types::Value::Integer(secs)) if secs >= 0 => secs as u64,
        Some(_) => return Ok(RecoveryCharge::Charge),
    };
    let wall_used_secs = prior.saturating_add(slot_wall_secs);
    Ok(if wall_used_secs <= wall_max_secs {
        RecoveryCharge::Waive {
            wall_used_secs,
            wall_max_secs,
        }
    } else {
        RecoveryCharge::Charge
    })
}

fn dispose_managed_exit_inner(
    conn: &mut Connection,
    role: ManagedRunRole,
    agent: &str,
    id: i64,
    run_id: Option<&str>,
    reason: &str,
    now: i64,
) -> Result<ManagedExitDisposition> {
    let tx = begin_immediate(conn)?;
    // Sweep before classifying. `apply_event_tx` otherwise sweeps after the
    // classification read, so a lapsed lease would be reaped to `open`
    // inside this transaction and the `AgentFailed` below rejected as a
    // transition from `open` (rolling the reap back with it). Classifying the
    // post-sweep state treats a reaped run as no longer owning its phase.
    crate::sweep::sweep_on_write(&tx, now, crate::sweep::SWEEP_LIMIT)?;
    let role_name = match role {
        ManagedRunRole::Worker => "worker",
        ManagedRunRole::Reviewer => "reviewer",
    };
    match classify_managed_exit_tx(&tx, role, agent, id, run_id)? {
        ManagedExitClassification::OutcomePending => {
            tx.commit()?;
            return Ok(ManagedExitDisposition::OutcomePending);
        }
        ManagedExitClassification::OutcomeRecorded => {
            if let Some(run_id) = run_id {
                crate::capabilities::revoke_managed_run_tx(&tx, run_id, agent, id, role_name, now)?;
            }
            if role == ManagedRunRole::Worker {
                settle_retiring_worker_lease_tx(&tx, agent, id, run_id)?;
            }
            tx.commit()?;
            return Ok(ManagedExitDisposition::OutcomeRecorded);
        }
        ManagedExitClassification::OwnershipTransferred => {
            if let Some(run_id) = run_id {
                crate::capabilities::revoke_managed_run_tx(&tx, run_id, agent, id, role_name, now)?;
            }
            if role == ManagedRunRole::Worker {
                settle_retiring_worker_lease_tx(&tx, agent, id, run_id)?;
            }
            tx.commit()?;
            return Ok(ManagedExitDisposition::OwnershipTransferred);
        }
        ManagedExitClassification::ActiveWithoutOutcome => {}
    }

    apply_event_tx_with_deferred_sweep(
        tx,
        agent,
        id,
        &Event::AgentFailed {
            reason: reason.to_string(),
        },
        now,
        true,
        |tx| {
            if let Some(run_id) = run_id {
                crate::capabilities::revoke_managed_run_tx(tx, run_id, agent, id, role_name, now)?;
            }
            Ok(())
        },
    )
    .map(|transition| ManagedExitDisposition::AgentFailed(Box::new(transition)))
}

/// Atomically distinguish a submitted turn-oriented worker from a provider
/// failure or its durable explicit reaction.
///
/// The immediate transaction serializes the Done-row check, durable worker
/// reaction, and disposition write. A consumed `react` mailbox row is
/// represented in the journal; a reaction committed after the daemon's
/// mailbox snapshot remains unconsumed, so it must be read directly here
/// before classifying the exited turn.
///
/// `runner_blocked` is an external runner's blocked outcome. Precedence
/// (spec "Blocked outcome"): a pending or recorded `submit_work` outcome
/// wins, then any `react` state (`failed`, `blocked`, `needs-info`); only
/// then does the blocked outcome park the task as needs-info, in place of the
/// provider block.
pub fn dispose_dead_turn_runner(
    conn: &mut Connection,
    id: i64,
    agent: &str,
    block: &ProviderBlock,
    pending_turn: &PendingTurn,
    runner_blocked: Option<&RunnerBlocked>,
    now: i64,
) -> Result<DeadTurnRunnerDisposition> {
    if let Some(blocked) = runner_blocked {
        blocked.validate()?;
    }
    let tx = begin_immediate(conn)?;
    match classify_managed_exit_tx(&tx, ManagedRunRole::Worker, agent, id, None)? {
        ManagedExitClassification::OutcomePending => {
            tx.commit()?;
            return Ok(DeadTurnRunnerDisposition::DonePending);
        }
        ManagedExitClassification::OutcomeRecorded => {
            tx.commit()?;
            return Ok(DeadTurnRunnerDisposition::DeliveryRecorded);
        }
        ManagedExitClassification::OwnershipTransferred
        | ManagedExitClassification::ActiveWithoutOutcome => {}
    }
    let task = tx
        .query_row(
            "SELECT status, refs, author, assignee FROM tasks WHERE id=?1",
            params![id],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, Option<String>>(1)?,
                    row.get::<_, Option<String>>(2)?,
                    row.get::<_, Option<String>>(3)?,
                ))
            },
        )
        .optional()?;
    let Some((status, refs_raw, author, assignee)) = task else {
        tx.commit()?;
        return Ok(DeadTurnRunnerDisposition::OwnershipTransferred);
    };
    // Match apply_event's worker submission authority: the current assignee
    // owns the phase directly, while a daemon-issued active worker capability
    // authorizes replacement/remediation workers whose preserved `author`
    // value still names the original branch author.
    let has_worker_capability =
        crate::capabilities::active_for_agent_task(&tx, agent, id, "worker")?.is_some();
    let owns_worker_phase = assignee.as_deref() == Some(agent) || has_worker_capability;
    if status != "working" && status != "rework" {
        let disposition = if status == "in-review"
            && (author.as_deref() == Some(agent) || has_worker_capability)
            && extract_pr_number(&refs_raw).is_some()
        {
            DeadTurnRunnerDisposition::DeliveryRecorded
        } else {
            DeadTurnRunnerDisposition::OwnershipTransferred
        };
        tx.commit()?;
        return Ok(disposition);
    }
    if !owns_worker_phase {
        tx.commit()?;
        return Ok(DeadTurnRunnerDisposition::OwnershipTransferred);
    }

    let reaction = latest_worker_reaction_tx(&tx, agent, id)?;
    match reaction.as_deref() {
        Some("failed") => {
            return apply_event_tx(
                tx,
                agent,
                id,
                &Event::AgentFailed {
                    reason: "failed".into(),
                },
                now,
                |tx| consume_pending_worker_reactions_tx(tx, agent, id, now),
            )
            .map(|transition| DeadTurnRunnerDisposition::AgentFailed(Box::new(transition)));
        }
        Some("blocked" | "needs-info") => {
            let reason = reaction.as_deref().expect("matched explicit reaction");
            park_worker_on_reaction_tx(&tx, id, agent, reason, &status, refs_raw.as_deref(), now)?;
            tx.commit()?;
            return Ok(DeadTurnRunnerDisposition::ReactionParked);
        }
        Some("note") | None => {}
        Some(_) => {}
    }

    if let Some(blocked) = runner_blocked {
        park_worker_on_runner_blocked_tx(
            &tx,
            id,
            agent,
            blocked,
            &status,
            refs_raw.as_deref(),
            now,
        )?;
        tx.commit()?;
        return Ok(DeadTurnRunnerDisposition::RunnerBlockedParked);
    }

    let mut refs: serde_json::Value = refs_raw
        .as_deref()
        .and_then(|refs| serde_json::from_str(refs).ok())
        .unwrap_or_else(|| serde_json::json!({}));
    if block.provider.is_empty()
        || block.reason.is_empty()
        || block.provider != pending_turn.provider
        || !runner_state::pending_turn_is_complete(pending_turn)
    {
        return Err(QuorumError::Io(format!(
            "provider block '{}' does not match a complete pending turn '{}'",
            block.provider, pending_turn.provider
        )));
    }
    let newly_blocked = runner_state::provider_block(&refs).as_ref() != Some(block);
    runner_state::set_provider_block(&mut refs, block, pending_turn);
    tx.execute(
        "UPDATE tasks SET refs=?2, updated_at=?3 WHERE id=?1",
        params![id, refs.to_string(), now],
    )?;
    // A provider block deliberately retains the worker lease until an owner
    // `task-retry`, so no daemon dispatch will touch the task again. Record
    // that hold durably and visibly; a replay of the same block adds nothing.
    if newly_blocked {
        add_note_tx(
            &tx,
            "daemon",
            id,
            &provider_block_note(agent, id, block),
            now,
        )?;
    }
    consume_pending_worker_reactions_tx(&tx, agent, id, now)?;
    tx.commit()?;
    Ok(DeadTurnRunnerDisposition::ProviderBlocked)
}

/// Bounded owner-facing note for a worker provider block.
fn provider_block_note(agent: &str, id: i64, block: &ProviderBlock) -> String {
    const MAX_REASON_CHARS: usize = 500;
    let mut reason: String = block.reason.chars().take(MAX_REASON_CHARS).collect();
    if block.reason.chars().count() > MAX_REASON_CHARS {
        reason.push('…');
    }
    format!(
        "provider-blocked: worker {agent} stopped on provider {} ({reason}); \
         no agent will run and the lease stays held until `quorum task-retry {id}`",
        block.provider
    )
}

/// The worker's latest explicit reaction for this task. Phase 2 projects
/// consumed reactions into the journal. A durable row written after its
/// Phase 1 snapshot cannot appear there yet; prefer that later reaction so the
/// classification has the same last-reaction-wins semantics as mailbox
/// delivery.
fn latest_worker_reaction_tx(
    tx: &rusqlite::Transaction<'_>,
    agent: &str,
    id: i64,
) -> Result<Option<String>> {
    let durable_reaction: Option<String> = tx
        .query_row(
            "SELECT note FROM mailbox
             WHERE agent=?1 AND kind='task_update' AND task_id=?2
               AND consumed_at IS NULL
             ORDER BY id DESC
             LIMIT 1",
            params![agent, id],
            |row| row.get::<_, Option<String>>(0),
        )
        .optional()?
        .map(|state| state.unwrap_or_else(|| "note".into()));
    Ok(match durable_reaction {
        Some(state) => Some(state),
        None => tx
            .query_row(
                "SELECT agent_state FROM journal
                 WHERE agent=?1 AND role='worker' AND task_id=?2",
                params![agent, id],
                |row| row.get(0),
            )
            .optional()?
            .flatten(),
    })
}

/// Park a worker-owned task on its explicit reaction: `blocked` /
/// `needs-info` for turn-oriented runner exits, and additionally `failed` for
/// live persistent workers. The caller commits.
fn park_worker_on_reaction_tx(
    tx: &rusqlite::Transaction<'_>,
    id: i64,
    agent: &str,
    reason: &str,
    status: &str,
    refs_raw: Option<&str>,
    now: i64,
) -> Result<()> {
    let detail = latest_reaction_reason(tx, agent, id, reason)?
        .map(|detail| crate::classify::truncate_for_prompt(&detail, REACT_REASON_MAX_BYTES));
    let note_body = match &detail {
        Some(detail) => format!("parked: {reason}\n\nworker {agent} reason:\n{detail}"),
        None => format!("parked: {reason}"),
    };
    let excerpt = match &detail {
        Some(detail) => format!(
            "{reason}: {}",
            crate::classify::truncate_for_prompt(detail, PARK_REASON_EXCERPT_CHARS)
        ),
        None => reason.to_string(),
    };
    // Preserve the lifecycle phase that the reacting worker owned.
    // `task-retry` can only reopen `working`, while a rework retry
    // must remain `rework` for its eventual `ReworkPushed` event.
    let refs = set_parked_refs(refs_raw, reason, status, None)?;
    tx.execute(
        "UPDATE tasks
         SET status='failed', assignee=NULL, refs=?2, updated_at=?3
         WHERE id=?1",
        params![id, refs, now],
    )?;
    deactivate_lease(tx, id, now)?;
    tx.execute(
        "INSERT INTO task_notes(task_id, ts, agent, body)
         VALUES (?1, ?2, 'daemon', ?3)",
        params![id, now, note_body],
    )?;
    crate::events::emit(tx, "task_parked", &lease_target(id), &excerpt, now)?;
    alert_owner_of_park(tx, id, &excerpt, now)?;
    crate::decomposition::block_graph_if_child_failed(tx, id, reason, now)?;
    consume_pending_worker_reactions_tx(tx, agent, id, now)?;
    Ok(())
}

/// Park a worker-owned task as needs-info on an external runner's blocked
/// outcome. Same transaction shape as [`park_worker_on_reaction_tx`], plus
/// `daemon_parked_by = "runner-blocked"` and the question note. The caller
/// commits.
fn park_worker_on_runner_blocked_tx(
    tx: &rusqlite::Transaction<'_>,
    id: i64,
    agent: &str,
    blocked: &RunnerBlocked,
    status: &str,
    refs_raw: Option<&str>,
    now: i64,
) -> Result<()> {
    let reason = NEEDS_INFO_PARK_REASON;
    let note_body = blocked.note_body(agent);
    let excerpt = format!(
        "{reason}: {}",
        crate::classify::truncate_for_prompt(&blocked.question, PARK_REASON_EXCERPT_CHARS)
    );
    let refs = set_parked_refs(refs_raw, reason, status, None)?;
    let mut refs: serde_json::Value = serde_json::from_str(&refs)
        .map_err(|e| QuorumError::Io(format!("invalid task refs JSON: {e}")))?;
    refs[PARKED_BY_REF] = serde_json::Value::String(RUNNER_BLOCKED_PARKED_BY.into());
    tx.execute(
        "UPDATE tasks
         SET status='failed', assignee=NULL, refs=?2, updated_at=?3
         WHERE id=?1",
        params![id, refs.to_string(), now],
    )?;
    deactivate_lease(tx, id, now)?;
    tx.execute(
        "INSERT INTO task_notes(task_id, ts, agent, body)
         VALUES (?1, ?2, 'daemon', ?3)",
        params![id, now, note_body],
    )?;
    crate::events::emit(tx, "task_parked", &lease_target(id), &excerpt, now)?;
    alert_owner_of_park(tx, id, &excerpt, now)?;
    crate::decomposition::block_graph_if_child_failed(tx, id, reason, now)?;
    consume_pending_worker_reactions_tx(tx, agent, id, now)?;
    Ok(())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PersistentReactionDisposition {
    /// The task was parked on the worker's explicit reaction.
    Parked,
    /// No parkable reaction, a delivery outranks it, or the worker no longer
    /// owns the working/rework phase. Nothing changed.
    NotParked,
}

/// The explicit reactions that park a live persistent worker's task. A
/// persistent child stays alive after reacting, so every terminal reaction —
/// including `failed` — is honored as a park instead of leaving the slot to
/// the idle reaper, whose `AgentFailed` would respawn a worker on the
/// unchanged contract. `note` is informational and never parks.
pub fn is_persistent_park_reaction(state: &str) -> bool {
    matches!(state, "blocked" | "needs-info" | "failed")
}

/// A persistent (stream-json) worker ended its turn after an explicit
/// `blocked` / `needs-info` / `failed` reaction. Turn-oriented runners reach
/// the `blocked` / `needs-info` park through `dispose_dead_turn_runner` when
/// their process exits (their `failed` exit keeps its `AgentFailed`
/// classification); a persistent child stays alive between turns, so without
/// this the reaction would only be projected and the worker later
/// idle-reaped as `AgentFailed`. A recorded or pending delivery always wins
/// over the reaction.
pub fn park_persistent_worker_reaction(
    conn: &mut Connection,
    id: i64,
    agent: &str,
    now: i64,
) -> Result<PersistentReactionDisposition> {
    let tx = begin_immediate(conn)?;
    match classify_managed_exit_tx(&tx, ManagedRunRole::Worker, agent, id, None)? {
        ManagedExitClassification::OutcomePending | ManagedExitClassification::OutcomeRecorded => {
            tx.commit()?;
            return Ok(PersistentReactionDisposition::NotParked);
        }
        ManagedExitClassification::OwnershipTransferred
        | ManagedExitClassification::ActiveWithoutOutcome => {}
    }
    let task = tx
        .query_row(
            "SELECT status, refs, assignee FROM tasks WHERE id=?1",
            params![id],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, Option<String>>(1)?,
                    row.get::<_, Option<String>>(2)?,
                ))
            },
        )
        .optional()?;
    let Some((status, refs_raw, assignee)) = task else {
        tx.commit()?;
        return Ok(PersistentReactionDisposition::NotParked);
    };
    let owns_worker_phase = assignee.as_deref() == Some(agent)
        || crate::capabilities::active_for_agent_task(&tx, agent, id, "worker")?.is_some();
    if (status != "working" && status != "rework") || !owns_worker_phase {
        tx.commit()?;
        return Ok(PersistentReactionDisposition::NotParked);
    }
    let reaction = latest_worker_reaction_tx(&tx, agent, id)?;
    let Some(reason) = reaction
        .as_deref()
        .filter(|state| is_persistent_park_reaction(state))
    else {
        tx.commit()?;
        return Ok(PersistentReactionDisposition::NotParked);
    };
    park_worker_on_reaction_tx(&tx, id, agent, reason, &status, refs_raw.as_deref(), now)?;
    tx.commit()?;
    Ok(PersistentReactionDisposition::Parked)
}

/// A turn-exit classifier may run after Phase 1 captured its mailbox batch.
/// Consume the whole reaction sequence only in the same transaction that has
/// applied its final state to the lifecycle. `BEGIN IMMEDIATE` excludes a
/// concurrent `react`, and any later failure rolls this update back with the
/// lifecycle disposition instead of dropping an unprojected reaction.
fn consume_pending_worker_reactions_tx(
    tx: &Transaction<'_>,
    agent: &str,
    task_id: i64,
    now: i64,
) -> Result<()> {
    tx.execute(
        "UPDATE mailbox
         SET consumed_at=?3
         WHERE agent=?1 AND kind='task_update' AND task_id=?2
           AND consumed_at IS NULL",
        params![agent, task_id, now],
    )?;
    Ok(())
}

pub(crate) fn set_parked_refs(
    refs: Option<&str>,
    reason: &str,
    resume_status: &str,
    publication_failure_kind: Option<&str>,
) -> Result<String> {
    let mut value: serde_json::Value = match refs {
        Some(raw) => serde_json::from_str(raw)
            .map_err(|e| QuorumError::Io(format!("invalid task refs JSON: {e}")))?,
        None => serde_json::json!({}),
    };
    let object = value
        .as_object_mut()
        .ok_or_else(|| QuorumError::Io("task refs must be a JSON object".into()))?;
    object.insert(PARKED_REF.into(), serde_json::Value::Bool(true));
    object.insert(
        PARKED_REASON_REF.into(),
        serde_json::Value::String(reason.into()),
    );
    object.insert(
        PARKED_RESUME_STATUS_REF.into(),
        serde_json::Value::String(resume_status.into()),
    );
    // A generic park is never unsatisfiable — only the dependency-sweep path
    // sets this marker. Clear any stale bit left over from a prior park so
    // status's BLOCKED section never renders a false unsatisfiable row.
    object.remove(PARKED_UNSATISFIABLE_REF);
    // A terminal task cannot retain an automatic replacement-worker intent.
    object.remove(RECOVERED_REMEDIATION_RETRY_REF);
    // A restored park's resume intent never outlives a later park.
    object.remove(PENDING_RESUME_REF);
    // Only the runner-blocked park names its parker; it sets the ref after
    // this call, so every other park leaves none behind.
    object.remove(PARKED_BY_REF);
    // Every park leaves `merging` (if it was there); the merge-gate
    // observation belongs only to a live merging task.
    object.remove(MERGE_CHECKS_REF);
    // Reset the publication-failure classification on every park so a prior
    // pr-closed park cannot contaminate a subsequent generic park.
    match publication_failure_kind {
        Some(kind) => {
            object.insert(
                PUBLICATION_FAILURE_KIND_REF.into(),
                serde_json::Value::String(kind.into()),
            );
        }
        None => {
            object.remove(PUBLICATION_FAILURE_KIND_REF);
        }
    }
    serde_json::to_string(&value).map_err(|e| QuorumError::Io(format!("serialize task refs: {e}")))
}

/// Record the owner-facing half of a terminal daemon park. Callers perform
/// this in the same write transaction as the task, lease, note, and event
/// changes so a park can never become visible without its failure alert.
pub(crate) fn alert_owner_of_park(
    conn: &Connection,
    id: i64,
    reason: &str,
    now: i64,
) -> Result<()> {
    conn.execute(
        "INSERT INTO messages(ts, author, topic, kind, body, refs, expires_at, recipient)
         VALUES (?1, 'daemon', ?2, 'alert', ?3, ?4, ?5, 'owner')",
        params![
            now,
            crate::feed::DEFAULT_TOPIC,
            format!("task #{id}: {reason}; parked — resume with `quorum task-retry`"),
            format!("task:{id}"),
            now + crate::feed::DEFAULT_MESSAGE_TTL_SECS,
        ],
    )?;
    Ok(())
}

fn set_classifier_policy_parked_refs(
    refs: Option<&str>,
    reason: &str,
    resume_status: &str,
) -> Result<String> {
    let parked = set_parked_refs(refs, reason, resume_status, None)?;
    let mut value: serde_json::Value = serde_json::from_str(&parked)
        .map_err(|e| QuorumError::Io(format!("invalid task refs JSON: {e}")))?;
    value
        .as_object_mut()
        .ok_or_else(|| QuorumError::Io("task refs must be a JSON object".into()))?
        .insert(
            CLASSIFIER_POLICY_PARKED_REF.into(),
            serde_json::Value::Bool(true),
        );
    serde_json::to_string(&value).map_err(|e| QuorumError::Io(format!("serialize task refs: {e}")))
}

pub const COMPLEXITY_FIVE_PARK_REASON: &str =
    "complexity 5 exceeds automatic dispatch policy; split or rescope into a new task";
pub const LOW_COMPLEXITY_XL_PARK_REASON: &str =
    "size XL requires complexity 4 or 5 for decomposition; reclassify or rescope the task";

/// A complete v2 classification has the exact persisted types and
/// readiness/reason relationship required by dispatch policy.
pub fn classification_is_complete(refs: &Option<String>) -> bool {
    let Some(refs) = refs else {
        return false;
    };
    let Ok(v) = serde_json::from_str::<serde_json::Value>(refs) else {
        return false;
    };
    let Some(cx) = v.get("cx_est").and_then(serde_json::Value::as_i64) else {
        return false;
    };
    let Some(size) = v.get("cx_size").and_then(serde_json::Value::as_str) else {
        return false;
    };
    let Some(ready) = v.get("cx_ready").and_then(serde_json::Value::as_bool) else {
        return false;
    };
    let reason_is_valid = if ready {
        v.get("cx_not_ready_reason")
            .is_some_and(serde_json::Value::is_null)
    } else {
        v.get("cx_not_ready_reason")
            .and_then(serde_json::Value::as_str)
            .is_some_and(|reason| !reason.trim().is_empty() && !reason.contains('\0'))
    };
    (1..=5).contains(&cx) && matches!(size, "S" | "M" | "L" | "XL") && reason_is_valid
}

/// Whether `refs` carries a non-null `branch_sync` reference — the durable
/// binding written by the daemon when it creates the judgment task for a
/// `conflict` branch-sync row. Match with [`BRANCH_SYNC_REF_PRESENT_SQL`].
pub fn refs_have_branch_sync_ref(refs: Option<&str>) -> bool {
    let Some(refs) = refs else {
        return false;
    };
    let Ok(value) = serde_json::from_str::<serde_json::Value>(refs) else {
        return false;
    };
    value.get("branch_sync").is_some_and(|v| !v.is_null())
}

/// Classification policy is intentionally separate from model routing: difficult
/// focused work may run, while unready or compound work is parked.
pub fn classification_is_dispatchable(
    refs: &Option<String>,
    review_only: bool,
    continue_pr: Option<i64>,
    terminal_leaf: bool,
) -> bool {
    classification_is_dispatchable_for_status(refs, review_only, continue_pr, terminal_leaf, "open")
}

/// Classification policy for a task in its current lifecycle state. The root
/// route applies to open tasks; an already-started flagged L/cx4 task remains
/// eligible only to drain its admitted reviewer or rework lifecycle.
pub fn classification_is_dispatchable_for_status(
    refs: &Option<String>,
    review_only: bool,
    continue_pr: Option<i64>,
    terminal_leaf: bool,
    status: &str,
) -> bool {
    if !classification_is_complete(refs) {
        return false;
    }
    let Some(refs_str) = refs else {
        return false;
    };
    let Ok(v) = serde_json::from_str::<serde_json::Value>(refs_str) else {
        return false;
    };
    let Some(cx) = v.get("cx_est").and_then(|v| v.as_i64()) else {
        return false;
    };
    let Some(size) = v.get("cx_size").and_then(|v| v.as_str()) else {
        return false;
    };
    let has_risk_flags = v
        .get("cx_risk_flags")
        .and_then(serde_json::Value::as_array)
        .is_some_and(|flags| !flags.is_empty());
    let ready = v.get("cx_ready").and_then(|v| v.as_bool()).unwrap_or(false);
    let is_branch_sync = refs_have_branch_sync_ref(Some(refs_str));
    ready
        && (1..=5).contains(&cx)
        && (review_only
            || continue_pr.is_some()
            || is_branch_sync
            || (terminal_leaf && size != "XL")
            || (status != "open" && is_flagged_large_cx_four(size, cx, has_risk_flags))
            || size_is_dispatchable(size, cx, has_risk_flags))
}

/// The ordinary root-task implementation-size dispatch policy: `S`/`M` at any
/// complexity, or `L` at complexity 4 or lower. `L` at complexity 5 and every
/// `XL` classification stay outside automatic root dispatch. A flagged L/cx4
/// root task also stays outside automatic root dispatch for planning. Generated
/// terminal leaves use their separate S/M/L plan-acceptance and direct-dispatch
/// policy.
/// [`SIZE_DISPATCH_POLICY_SQL`] is the SQL counterpart.
pub fn size_is_dispatchable(size: &str, cx_est: i64, has_risk_flags: bool) -> bool {
    matches!(size, "S" | "M")
        || (size == "L" && cx_est <= 4 && !is_flagged_large_cx_four(size, cx_est, has_risk_flags))
}

fn is_flagged_large_cx_four(size: &str, cx_est: i64, has_risk_flags: bool) -> bool {
    size == "L" && cx_est == 4 && has_risk_flags
}

pub(crate) fn park_classified_task_tx(
    tx: &rusqlite::Transaction<'_>,
    id: i64,
    reason: &str,
    now: i64,
) -> Result<bool> {
    let current: Option<(String, Option<String>)> = tx.query_row(
        "SELECT status, refs FROM tasks WHERE id=?1 AND status NOT IN ('done','failed','cancelled')",
        params![id], |row| Ok((row.get(0)?, row.get(1)?)),
    ).optional()?;
    let Some((status, refs)) = current else {
        return Ok(false);
    };
    let effective_reason = if reason == "classification outside automatic dispatch policy" {
        refs.as_deref()
            .and_then(|s| serde_json::from_str::<serde_json::Value>(s).ok())
            .and_then(|v| {
                if v.get("cx_ready").and_then(|b| b.as_bool()) == Some(false) {
                    return v
                        .get("cx_not_ready_reason")
                        .and_then(|s| s.as_str())
                        .map(|s| format!("task is not ready: {s}"));
                }
                if v.get("cx_size").and_then(|s| s.as_str()) == Some("XL")
                    && v.get("cx_est")
                        .and_then(|cx| cx.as_i64())
                        .is_some_and(|cx| cx <= 3)
                {
                    return Some(LOW_COMPLEXITY_XL_PARK_REASON.to_string());
                }
                None
            })
            .unwrap_or_else(|| reason.to_string())
    } else {
        reason.to_string()
    };
    let resume_status = match status.as_str() {
        "working" | "claimed" => "open",
        "merging" => "in-review",
        other => other,
    };
    let refs =
        set_classifier_policy_parked_refs(refs.as_deref(), &effective_reason, resume_status)?;
    tx.execute(
        "UPDATE tasks SET status='failed', assignee=NULL, refs=?2, updated_at=?3 WHERE id=?1",
        params![id, refs, now],
    )?;
    deactivate_lease(tx, id, now)?;
    tx.execute(
        "INSERT INTO task_notes(task_id, ts, agent, body) VALUES (?1, ?2, 'daemon', ?3)",
        params![id, now, format!("parked: {effective_reason}")],
    )?;
    crate::events::emit(tx, "task_parked", &lease_target(id), &effective_reason, now)?;
    alert_owner_of_park(tx, id, &effective_reason, now)?;
    Ok(true)
}

/// A newly complete, dispatchable classification may replace an older policy
/// park.  Restore only the status captured by that same park, inside the
/// classification write transaction.
pub(crate) fn restore_classified_task_tx(
    tx: &rusqlite::Transaction<'_>,
    id: i64,
    now: i64,
) -> Result<bool> {
    let row: Option<(String, Option<String>)> = tx
        .query_row(
            "SELECT status, refs FROM tasks
         WHERE id=?1 AND status='failed' AND json_valid(refs)
           AND json_extract(refs, '$.daemon_parked')=1
           AND json_extract(refs, '$.classifier_policy_parked')=1",
            params![id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    let Some((_status, refs)) = row else {
        return Ok(false);
    };
    let Some(mut value) = refs.and_then(|s| serde_json::from_str::<serde_json::Value>(&s).ok())
    else {
        return Ok(false);
    };
    let resume = value
        .get(PARKED_RESUME_STATUS_REF)
        .and_then(|v| v.as_str())
        .unwrap_or("open")
        .to_string();
    if !matches!(resume.as_str(), "open" | "rework" | "in-review" | "merging") {
        return Ok(false);
    }
    let obj = value.as_object_mut().expect("refs object");
    obj.remove(PARKED_REF);
    obj.remove(PARKED_REASON_REF);
    obj.remove(PARKED_RESUME_STATUS_REF);
    obj.remove(PARKED_BY_REF);
    obj.remove(CLASSIFIER_POLICY_PARKED_REF);
    tx.execute(
        "UPDATE tasks SET status=?2, refs=?3, updated_at=?4 WHERE id=?1",
        params![id, resume, value.to_string(), now],
    )?;
    tx.execute("INSERT INTO task_notes(task_id, ts, agent, body) VALUES (?1, ?2, 'classifier', 'classification now dispatchable; restored from policy park')", params![id, now])?;
    Ok(true)
}

/// Park a classified category-5 task inside the caller's write transaction.
/// Classification and policy enforcement therefore become visible atomically.
#[allow(dead_code)] // compatibility helper retained for older callers/tests
pub(crate) fn park_complexity_five_tx(
    tx: &rusqlite::Transaction<'_>,
    id: i64,
    now: i64,
) -> Result<bool> {
    let current: Option<(String, Option<String>)> = tx
        .query_row(
            "SELECT status, refs FROM tasks
             WHERE id=?1
               AND status NOT IN ('done','failed','cancelled')
               AND json_valid(refs)
               AND json_extract(refs, '$.cx_est')=5",
            params![id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    let Some((status, refs)) = current else {
        return Ok(false);
    };
    let resume_status = match status.as_str() {
        "working" | "claimed" => "open",
        "merging" => "in-review",
        other => other,
    };
    let refs = set_classifier_policy_parked_refs(
        refs.as_deref(),
        COMPLEXITY_FIVE_PARK_REASON,
        resume_status,
    )?;
    tx.execute(
        "UPDATE tasks SET status='failed', assignee=NULL, refs=?2, updated_at=?3 WHERE id=?1",
        params![id, refs, now],
    )?;
    deactivate_lease(tx, id, now)?;
    tx.execute(
        "INSERT INTO task_notes(task_id, ts, agent, body)
         VALUES (?1, ?2, 'daemon', ?3)",
        params![id, now, format!("parked: {COMPLEXITY_FIVE_PARK_REASON}")],
    )?;
    crate::events::emit(
        tx,
        "task_parked",
        &lease_target(id),
        COMPLEXITY_FIVE_PARK_REASON,
        now,
    )?;
    alert_owner_of_park(tx, id, COMPLEXITY_FIVE_PARK_REASON, now)?;
    Ok(true)
}

/// Reconcile non-admissible classifications written by an older daemon or
/// changed while this daemon was stopped. Admission-ready review-only tasks and
/// L/XL implementation tasks with decomposition-range estimates are
/// intentionally left runnable; low-complexity non-continuation XL work is held.
pub fn park_classified_complexity_five(conn: &mut Connection, now: i64) -> Result<usize> {
    let tx = begin_immediate(conn)?;
    let ids: Vec<i64> = {
        let mut stmt = tx.prepare(&format!(
            "SELECT id FROM tasks
             WHERE status NOT IN ('done','failed','cancelled')
               AND json_valid(refs)
               AND NOT {BRANCH_SYNC_REF_PRESENT_SQL}
               AND (json_extract(refs, '$.cx_ready')!=1
                    OR (review_only=0 AND continue_pr IS NULL
                        AND json_extract(refs, '$.cx_size')='XL'
                        AND json_extract(refs, '$.cx_est') <= 3))
             ORDER BY id
             LIMIT ?1"
        ))?;
        let rows = stmt
            .query_map(params![SWEEP_LIMIT as i64], |row| row.get(0))?
            .collect::<rusqlite::Result<_>>()?;
        rows
    };
    let mut parked = 0;
    for id in ids {
        parked += usize::from(park_classified_task_tx(
            &tx,
            id,
            "classification outside automatic dispatch policy",
            now,
        )?);
    }
    tx.commit()?;
    Ok(parked)
}

/// Durably park an automatically blocked task. Failed is deliberately excluded
/// from daemon provisioning; the task can only continue through `task-retry`.
pub fn park(
    conn: &mut Connection,
    id: i64,
    reason: &str,
    resume_status: &str,
    now: i64,
) -> Result<Option<Task>> {
    park_inner(conn, id, reason, resume_status, None, now)
}

/// Daemon-facing park for publication failures (#186). Records a structured
/// `publication_failure_kind` alongside the ordinary parked refs so
/// `retry_parked` can decide whether to abandon a pinned publication intent
/// without inspecting the reason string. Passing
/// [`PublicationFailureKind::Other`] behaves exactly like [`park`].
pub fn park_publication_failure(
    conn: &mut Connection,
    id: i64,
    reason: &str,
    resume_status: &str,
    kind: PublicationFailureKind,
    now: i64,
) -> Result<Option<Task>> {
    let kind_str = match kind {
        PublicationFailureKind::PrClosed => Some(PUBLICATION_FAILURE_KIND_PR_CLOSED),
        PublicationFailureKind::PrMerged => Some(PUBLICATION_FAILURE_KIND_PR_MERGED),
        PublicationFailureKind::Other => None,
    };
    park_inner(conn, id, reason, resume_status, kind_str, now)
}

fn park_inner(
    conn: &mut Connection,
    id: i64,
    reason: &str,
    resume_status: &str,
    publication_failure_kind: Option<&str>,
    now: i64,
) -> Result<Option<Task>> {
    if !matches!(resume_status, "open" | "rework" | "in-review" | "merging") {
        return Err(QuorumError::Usage(format!(
            "invalid parked resume status: {resume_status}"
        )));
    }
    let tx = begin_immediate(conn)?;
    let current: Option<Option<String>> = tx
        .query_row(
            "SELECT refs FROM tasks
             WHERE id=?1 AND status NOT IN ('done','failed','cancelled')",
            params![id],
            |row| row.get(0),
        )
        .optional()?;
    let Some(refs) = current else {
        tx.commit()?;
        return Ok(None);
    };
    let refs = set_parked_refs(
        refs.as_deref(),
        reason,
        resume_status,
        publication_failure_kind,
    )?;
    tx.execute(
        "UPDATE tasks
         SET status='failed', assignee=NULL, refs=?2, updated_at=?3
         WHERE id=?1",
        params![id, refs, now],
    )?;
    deactivate_lease(&tx, id, now)?;
    tx.execute(
        "INSERT INTO task_notes(task_id, ts, agent, body)
         VALUES (?1, ?2, 'daemon', ?3)",
        params![id, now, format!("parked: {reason}")],
    )?;
    crate::events::emit(&tx, "task_parked", &lease_target(id), reason, now)?;
    alert_owner_of_park(&tx, id, reason, now)?;
    crate::decomposition::block_graph_if_child_failed(&tx, id, reason, now)?;
    let mut task = tx.query_row(
        &format!("SELECT {COLS} FROM tasks WHERE id=?1"),
        params![id],
        row_to_task,
    )?;
    task.ready = compute_ready(&tx, &task.depends_on)?;
    tx.commit()?;
    Ok(Some(task))
}

/// Daemon-side classification of a publication failure passed to
/// [`park_publication_failure`]. Determines whether the retry path is allowed
/// to abandon a stale publication intent pinned to a dead PR.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PublicationFailureKind {
    /// The pinned PR is closed unmerged; safe to abandon the intent on retry
    /// so the next publication attempt mints a fresh branch/PR.
    PrClosed,
    /// The pinned PR is already merged. This is delivery evidence: the park
    /// is terminal and `retry_parked` refuses to restore it. The operator
    /// must investigate manually — a merged PR cannot be relaunched.
    PrMerged,
    /// Every other publication failure. Retry preserves the existing intent
    /// exactly as before.
    Other,
}

/// Release a claimed task while its fetched base has not yet propagated a
/// dependency's recorded merge commit. The counter and ownership transition
/// share one transaction so a restart cannot spin an unbounded stale-base
/// dispatch loop. After the small bound, park loudly and block any generated
/// graph through the normal parking path.
pub fn defer_dependency_base_wait(
    conn: &mut Connection,
    id: i64,
    agent: &str,
    reason: &str,
    now: i64,
) -> Result<Option<DependencyBaseWaitDisposition>> {
    let tx = begin_immediate(conn)?;
    let current: Option<(String, String)> = tx
        .query_row(
            "SELECT status,refs FROM tasks
             WHERE id=?1 AND status IN ('working','rework') AND assignee=?2",
            params![id, agent],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    let Some((status, refs)) = current else {
        tx.commit()?;
        return Ok(None);
    };
    let deferred_status = if status == "working" {
        "open"
    } else {
        "rework"
    };
    let mut refs_value = serde_json::from_str::<serde_json::Value>(&refs).map_err(|error| {
        QuorumError::Io(format!("invalid task refs while deferring base: {error}"))
    })?;
    let refs_object = refs_value.as_object_mut().ok_or_else(|| {
        QuorumError::Io("task refs while deferring dependency base must be an object".into())
    })?;
    let prior_attempts = refs_object
        .get(DEPENDENCY_BASE_WAIT_ATTEMPTS_REF)
        .and_then(serde_json::Value::as_i64)
        .filter(|attempts| *attempts >= 0)
        .unwrap_or(0);
    let attempt = prior_attempts.saturating_add(1);
    refs_object.insert(
        DEPENDENCY_BASE_WAIT_ATTEMPTS_REF.to_string(),
        serde_json::json!(attempt),
    );
    refs_object.insert(
        DEPENDENCY_BASE_WAIT_REASON_REF.to_string(),
        serde_json::json!(reason),
    );
    let refs = refs_value.to_string();

    if attempt < MAX_DEPENDENCY_BASE_WAIT_ATTEMPTS {
        let changed = tx.execute(
            "UPDATE tasks
             SET status=?3,assignee=NULL,refs=?4,updated_at=?5
             WHERE id=?1 AND status=?6 AND assignee=?2",
            params![id, agent, deferred_status, refs, now, status],
        )?;
        if changed != 1 {
            tx.commit()?;
            return Ok(None);
        }
        deactivate_lease(&tx, id, now)?;
        crate::events::emit(
            &tx,
            "task_dependency_base_deferred",
            &lease_target(id),
            reason,
            now,
        )?;
        tx.commit()?;
        return Ok(Some(DependencyBaseWaitDisposition::Deferred { attempt }));
    }

    let parked_refs = set_parked_refs(Some(&refs), reason, deferred_status, None)?;
    let changed = tx.execute(
        "UPDATE tasks
         SET status='failed',assignee=NULL,refs=?3,updated_at=?4
         WHERE id=?1 AND status=?5 AND assignee=?2",
        params![id, agent, parked_refs, now, status],
    )?;
    if changed != 1 {
        tx.commit()?;
        return Ok(None);
    }
    deactivate_lease(&tx, id, now)?;
    tx.execute(
        "INSERT INTO task_notes(task_id, ts, agent, body)
         VALUES (?1, ?2, 'daemon', ?3)",
        params![id, now, format!("parked: {reason}")],
    )?;
    crate::events::emit(&tx, "task_parked", &lease_target(id), reason, now)?;
    alert_owner_of_park(&tx, id, reason, now)?;
    crate::decomposition::block_graph_if_child_failed(&tx, id, reason, now)?;
    tx.commit()?;
    Ok(Some(DependencyBaseWaitDisposition::Parked { attempt }))
}

/// Atomically persist the round's blocking feedback on a remediation task.
/// Single-statement `json_set` — never read-modify-write — so a concurrent
/// park (sweep or apply_event) can't be overwritten by a stale refs snapshot.
/// This write is the recovery backbone: after any park, the durable-retry
/// reconciler can only rebuild the remediation turn from this key.
pub fn set_remediation_feedback(
    conn: &Connection,
    id: i64,
    feedback: &str,
    now: i64,
) -> Result<()> {
    conn.execute(
        "UPDATE tasks
         SET refs = json_set(COALESCE(refs, '{}'), '$.remediation_feedback', ?2),
             updated_at = ?3
         WHERE id = ?1",
        params![id, feedback, now],
    )?;
    Ok(())
}

/// Retain blocking feedback when a remediation claim loses solely because its
/// dependencies are not ready. The guarded write ensures a concurrent winner
/// keeps its lease and feedback, while the durable retry reconciler can resume
/// an unleased rework task once its dependencies complete.
pub fn retain_blocked_remediation_retry(
    conn: &mut Connection,
    id: i64,
    feedback: &str,
    now: i64,
) -> Result<bool> {
    let tx = begin_immediate(conn)?;
    let updated = tx.execute(
        "UPDATE tasks
         SET refs = json_set(
                 COALESCE(refs, '{}'),
                 '$.remediation_feedback', ?2,
                 '$.daemon_rework_retry_requested', json('true')
             ),
             updated_at = ?3
         WHERE id = ?1
           AND status = 'rework'
           AND depends_on IS NOT NULL
           AND NOT EXISTS (
               SELECT 1 FROM claims c
               WHERE c.target = 'task#' || tasks.id
                 AND c.active = 1 AND c.expires_at > ?3
           )",
        params![id, feedback, now],
    )?;
    tx.commit()?;
    Ok(updated == 1)
}

/// Task #473: when a task is cancelled, refresh the durable park refs of
/// each daemon-parked dependent so refs stay consistent with the live dep
/// graph. Called inside the cancellation transaction so status readers see
/// the upgrade atomically with the cancel — no scheduling gap where the
/// dependent stays hidden from BLOCKED.
///
/// Bounded per call by [`CONVERGE_LIMIT`]. Cancellation installs a durable
/// cursor and examines at most one primary-key page of tasks. Ordinary
/// write-sweeps continue that cursor, so retained no-match history cannot
/// enlarge one `BEGIN IMMEDIATE` window and matches beyond the first page
/// are eventually repaired without another cancellation.
/// Correctness of the operator disposition queue does not depend on this
/// convergence: `stats::blocked_tasks` and `retry_parked` both infer the
/// unsatisfiable condition from the live dep graph, so any dependent that
/// exceeds the bound still surfaces in BLOCKED and still refuses retry —
/// only the durable `daemon_parked_reason`/marker refresh may lag while the
/// durable queue is drained by production sweep call sites.
///
/// Classifier-policy parks are skipped intentionally: their durable reason
/// is "classifier declined" and their retry path is reclassification, not
/// dep restoration — overwriting the reason would lose the classifier
/// cause. `stats::blocked_tasks` surfaces those rows via live dep-graph
/// inference instead, so the disposition signal is still present.
///
pub(crate) const CONVERGE_LIMIT: usize = 64;

pub(crate) fn converge_parked_dependents_of_cancelled(
    tx: &Connection,
    cancelled_id: i64,
    now: i64,
) -> Result<usize> {
    tx.execute(
        "INSERT INTO cancelled_dependency_reconciliation(
             cancelled_task_id, task_cursor, updated_at
         ) VALUES (?1, 0, ?2)
         ON CONFLICT(cancelled_task_id) DO UPDATE SET updated_at=excluded.updated_at",
        params![cancelled_id, now],
    )?;
    process_cancelled_dependency_reconciliation(tx, cancelled_id, now, CONVERGE_LIMIT)
}

/// Continue one durable cancelled-dependency cursor by examining at most
/// `limit` raw task rows. Paging only on the INTEGER PRIMARY KEY makes the
/// amount of candidate work independent of task status and JSON selectivity.
pub(crate) fn converge_cancelled_dependency_reconciliation(
    tx: &Connection,
    now: i64,
    limit: usize,
) -> Result<usize> {
    let Some(cancelled_id) = tx
        .query_row(
            "SELECT cancelled_task_id
             FROM cancelled_dependency_reconciliation
             ORDER BY cancelled_task_id
             LIMIT 1",
            [],
            |row| row.get::<_, i64>(0),
        )
        .optional()?
    else {
        return Ok(0);
    };
    process_cancelled_dependency_reconciliation(tx, cancelled_id, now, limit)
}

fn process_cancelled_dependency_reconciliation(
    tx: &Connection,
    cancelled_id: i64,
    now: i64,
    limit: usize,
) -> Result<usize> {
    let cursor: i64 = tx.query_row(
        "SELECT task_cursor FROM cancelled_dependency_reconciliation
         WHERE cancelled_task_id=?1",
        [cancelled_id],
        |row| row.get(0),
    )?;
    let page_limit = limit.clamp(1, CONVERGE_LIMIT);
    let page: Vec<(i64, String, Option<String>, Option<String>)> = {
        let mut stmt = tx.prepare(
            "SELECT id, status, depends_on, refs
             FROM tasks
             WHERE id > ?1
             ORDER BY id
             LIMIT ?2",
        )?;
        let rows = stmt.query_map(params![cursor, page_limit as i64], |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
        })?;
        rows.collect::<rusqlite::Result<Vec<_>>>()?
    };
    if page.is_empty() {
        tx.execute(
            "DELETE FROM cancelled_dependency_reconciliation
             WHERE cancelled_task_id=?1",
            [cancelled_id],
        )?;
        return Ok(0);
    }
    let last_id = page.last().expect("non-empty page").0;
    let mut candidates = Vec::new();
    for (task_id, status, depends_on, refs) in &page {
        if status != "failed" {
            continue;
        }
        let Some(deps) = depends_on
            .as_deref()
            .and_then(|raw| serde_json::from_str::<Vec<i64>>(raw).ok())
        else {
            continue;
        };
        if !deps.contains(&cancelled_id) {
            continue;
        }
        let Some(refs) = refs
            .as_deref()
            .and_then(|raw| serde_json::from_str::<serde_json::Value>(raw).ok())
        else {
            continue;
        };
        if refs.get(PARKED_REF).and_then(serde_json::Value::as_bool) == Some(true)
            && refs
                .get(CLASSIFIER_POLICY_PARKED_REF)
                .and_then(serde_json::Value::as_bool)
                != Some(true)
            && refs
                .get(PARKED_UNSATISFIABLE_REF)
                .and_then(serde_json::Value::as_bool)
                != Some(true)
        {
            candidates.push(*task_id);
        }
    }
    let reason = format!("dependency #{cancelled_id} is cancelled — unsatisfiable");
    for task_id in &candidates {
        tx.execute(
            "UPDATE tasks
             SET refs = json_set(
                     json_remove(refs, '$.pending_resume', '$.daemon_parked_by'),
                     '$.daemon_parked_unsatisfiable', json('true'),
                     '$.daemon_parked_reason', ?1
                 ),
                 updated_at=?2
             WHERE id=?3",
            params![reason, now, task_id],
        )?;
        tx.execute(
            "INSERT INTO task_notes(task_id, ts, agent, body)
             VALUES (?1, ?2, 'daemon',
                     'park upgraded to unsatisfiable: ' || ?3)",
            params![task_id, now, reason],
        )?;
        crate::events::emit(
            tx,
            "task_parked_upgraded",
            &format!("task#{task_id}"),
            &reason,
            now,
        )?;
    }
    if page.len() < page_limit {
        tx.execute(
            "DELETE FROM cancelled_dependency_reconciliation
             WHERE cancelled_task_id=?1",
            [cancelled_id],
        )?;
    } else {
        tx.execute(
            "UPDATE cancelled_dependency_reconciliation
             SET task_cursor=?2, updated_at=?3
             WHERE cancelled_task_id=?1",
            params![cancelled_id, last_id, now],
        )?;
    }
    Ok(candidates.len())
}

/// Return dependents that the dependency cascade parked solely because
/// `dependency_id` was terminal-not-done to `open`, inside the caller's write
/// transaction that just made that dependency non-terminal again (an operator
/// decomposition-planning retry restores its source from `failed` to
/// `planning`).
///
/// A resumed dependent is open but unready until the dependency reaches
/// `done`, exactly like a dependent of any other retryable hold; if the
/// dependency fails again the ordinary cascade re-parks it. Only `open`
/// resumes are restored: a `rework` resume would add started work to the drain
/// set that the retried source's own planning freeze waits on, so it keeps
/// waiting for an explicit `task-retry`. Unsatisfiable, classifier-policy, and
/// differently-caused parks are untouched. This runs only on an operator
/// retry, so its scan of parked rows is not on any polling path.
pub(crate) fn resume_dependents_parked_on(
    tx: &Connection,
    dependency_id: i64,
    by: &str,
    now: i64,
) -> Result<usize> {
    let reason = format!("dependency #{dependency_id} is terminal-not-done");
    let candidates: Vec<i64> = {
        let mut stmt = tx.prepare(
            "SELECT t.id FROM tasks t
             WHERE t.status='failed' AND json_valid(t.refs)
               AND json_extract(t.refs, '$.daemon_parked')=1
               AND json_extract(t.refs, '$.daemon_parked_reason')=?2
               AND json_extract(t.refs, '$.daemon_resume_status')='open'
               AND COALESCE(json_extract(t.refs, '$.daemon_parked_unsatisfiable'), 0)=0
               AND COALESCE(json_extract(t.refs, '$.classifier_policy_parked'), 0)<>1
               AND json_valid(t.depends_on)
               AND EXISTS (SELECT 1 FROM json_each(t.depends_on) j WHERE j.value=?1)
               AND NOT EXISTS (
                   SELECT 1 FROM json_each(t.depends_on) j
                   LEFT JOIN tasks d ON d.id=j.value
                   WHERE d.id IS NULL OR d.status='cancelled'
               )
             ORDER BY t.id",
        )?;
        let rows = stmt.query_map(params![dependency_id, reason], |row| row.get(0))?;
        rows.collect::<rusqlite::Result<Vec<_>>>()?
    };
    let body = format!("parked dependent resumed: dependency #{dependency_id} retried by {by}");
    for task_id in &candidates {
        tx.execute(
            "UPDATE tasks
             SET status='open',assignee=NULL,
                 refs=json_remove(
                     refs,
                     '$.daemon_parked',
                     '$.daemon_parked_reason',
                     '$.daemon_parked_unsatisfiable',
                     '$.daemon_resume_status',
                     '$.daemon_parked_by'
                 ),
                 updated_at=?2
             WHERE id=?1 AND status='failed'",
            params![task_id, now],
        )?;
        tx.execute(
            "INSERT INTO task_notes(task_id, ts, agent, body)
             VALUES (?1, ?2, 'daemon', ?3)",
            params![task_id, now, body],
        )?;
        crate::events::emit(tx, "task_unparked", &lease_target(*task_id), &body, now)?;
    }
    Ok(candidates.len())
}

/// Cancelled dep ids in a task's `depends_on`. Cancelled is terminal, so
/// these are the ones a bare `task-retry` cannot re-satisfy; the operator
/// must edit `depends_on` or close the dependent. Empty when `depends_on`
/// is NULL/empty or no dep is cancelled.
pub fn cancelled_dep_ids(conn: &Connection, id: i64) -> Result<Vec<i64>> {
    let depends_on: Option<String> = conn
        .query_row(
            "SELECT depends_on FROM tasks WHERE id=?1",
            params![id],
            |r| r.get(0),
        )
        .optional()?
        .flatten();
    let Some(json) = depends_on else {
        return Ok(vec![]);
    };
    let mut stmt = conn.prepare(
        "SELECT j.value FROM json_each(?1) j
         JOIN tasks d ON d.id = j.value
         WHERE d.status = 'cancelled'
         ORDER BY j.value",
    )?;
    let ids = stmt
        .query_map(params![json], |r| r.get::<_, i64>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(ids)
}

/// Why the lifetime reviewer-run cap forbids resuming parked task `id`, or
/// `None` when the cap is not what decides this retry.
///
/// Both reviewer-cap park sites resume to `in-review`, where the next provision
/// pass would re-park a task at the cap, so restoring one reports success for
/// nothing. Parks that [`retry_parked`] settles before this gate (a merged
/// publication, a classifier policy park, or the source task of a graph whose
/// decomposition freeze is active) return `None` so their outcomes stay unchanged. Side-effect free:
/// the CLI uses it to name the reason and `retry_parked` to enforce it.
pub fn reviewer_cap_retry_refusal(conn: &Connection, id: i64) -> Result<Option<String>> {
    let cap_decides: bool = conn.query_row(
        "SELECT EXISTS(
             SELECT 1 FROM tasks
             WHERE id=?1 AND status='failed' AND json_valid(refs)
               AND json_extract(refs, '$.daemon_parked')=1
               AND json_extract(refs, '$.daemon_resume_status')='in-review'
               AND COALESCE(json_extract(refs, '$.classifier_policy_parked'), 0)<>1
               AND COALESCE(json_extract(refs, '$.daemon_publication_failure_kind'), '')<>?2
         ) AND NOT EXISTS(
             SELECT 1 FROM task_decompositions
             WHERE freeze_active=1 AND source_task_id=?1
         )",
        params![id, PUBLICATION_FAILURE_KIND_PR_MERGED],
        |row| row.get(0),
    )?;
    if !cap_decides {
        return Ok(None);
    }
    let total = crate::provision_attempts::total_reviewer_runs(conn, id)?;
    let cap = crate::provision_attempts::MAX_TOTAL_REVIEWER_RUNS;
    Ok((total >= cap).then(|| {
        format!(
            "reviewer run cap exhausted ({total}/{cap}); task-retry does not renew this cap — \
             inspect the review history and close or rescope the task"
        )
    }))
}

/// Explicitly resume the same task after an automatic park. PR, branch,
/// dependency, approval, author, and rework context remain untouched.
///
/// `reset_recovery_budget`: true for an explicit owner `task-retry` (fresh
/// budget, including one more reviewer strike budget for each provider failure
/// recorded against this task); false for daemon-initiated auto-retries, whose
/// respawns must stay bounded by the budget spent at park time. Neither resets
/// the lifetime reviewer-run count.
///
/// Refuses to restore when `depends_on` contains a cancelled task — that
/// dependency is terminal-terminal, so the sweep would just re-park the
/// dependent on the next tick while the operator sees a "restored" outcome
/// and no signal that disposition (dep edit or close) is required. Callers
/// see `Ok(None)`; [`cancelled_dep_ids`] surfaces the specific ids so the
/// CLI can name them in the exit-1 payload. A task the lifetime reviewer-run
/// cap would immediately re-park is refused the same way, with
/// [`reviewer_cap_retry_refusal`] supplying the reason.
pub fn retry_parked(
    conn: &mut Connection,
    id: i64,
    by: &str,
    reset_recovery_budget: bool,
    now: i64,
) -> Result<Option<Task>> {
    let tx = begin_immediate(conn)?;
    crate::agents::touch(&tx, by, now)?;
    crate::sweep::sweep_on_write(&tx, now, SWEEP_LIMIT)?;
    let task = retry_parked_tx(&tx, id, by, reset_recovery_budget, now)?;
    tx.commit()?;
    Ok(task)
}

/// [`retry_parked`] inside the caller's write transaction. Every refusal
/// (`Ok(None)`) and error keeps the order and meaning documented on
/// [`retry_parked`]; the caller decides whether to commit or roll back.
///
/// Restoring a park whose `daemon_parked_reason` is `needs-info` sets
/// `pending_resume = {"kind":"unanswered"}` in the restoring statement; any
/// other restore removes a stale `pending_resume`.
pub fn retry_parked_tx(
    tx: &Transaction<'_>,
    id: i64,
    by: &str,
    reset_recovery_budget: bool,
    now: i64,
) -> Result<Option<Task>> {
    let resume_status: Option<String> = tx
        .query_row(
            "SELECT json_extract(refs, '$.daemon_resume_status')
             FROM tasks
             WHERE id=?1 AND status='failed'
               AND json_valid(refs)
               AND json_extract(refs, '$.daemon_parked')=1",
            params![id],
            |row| row.get(0),
        )
        .optional()?;
    let Some(resume_status) = resume_status else {
        return Ok(None);
    };
    // A parked task whose depends_on contains a cancelled id is unsatisfiable:
    // cancelled is terminal, so the sweep will just re-park immediately. Refuse
    // the restore so the operator has a clear disposition prompt via the CLI
    // exit-1 path instead of a false "restored" outcome.
    if !cancelled_dep_ids(tx, id)?.is_empty() {
        return Ok(None);
    }
    // A publication parked because the pinned PR was observed MERGED (#186)
    // is delivery evidence — it must stay terminal. Refuse to restore so the
    // CLI returns the clean negative and no new worker is provisioned. The
    // daemon persisted this classification at park time, keeping the retry
    // decision pure DB (no reason-string parse, no network).
    let pr_merged_parked: bool = tx.query_row(
        "SELECT COALESCE(
             json_extract(refs, '$.daemon_publication_failure_kind')=?2,
             0
         )
         FROM tasks WHERE id=?1",
        params![id, PUBLICATION_FAILURE_KIND_PR_MERGED],
        |row| row.get(0),
    )?;
    if pr_merged_parked {
        return Ok(None);
    }
    let policy_parked: bool = tx.query_row(
        "SELECT COALESCE(
             json_valid(refs)
             AND json_extract(refs, '$.classifier_policy_parked')=1,
             0
         )
         FROM tasks WHERE id=?1",
        params![id],
        |row| row.get(0),
    )?;
    // A planning freeze guards only its own source task: restoring the source
    // of a graph with `freeze_active=1` to a non-terminal status would let it
    // start as implementation work while it is being planned. Refuse that
    // restore; the operator can rerun once planning materializes and the
    // freeze clears. Parked tasks unrelated to the planning graph retry
    // normally (owner decision 2026-11-09). The policy-parked branch keeps
    // status='failed', so it is allowed even for the source.
    if !policy_parked {
        let freeze_active: i64 = tx.query_row(
            "SELECT COUNT(*) FROM task_decompositions
             WHERE freeze_active=1 AND source_task_id=?1",
            params![id],
            |row| row.get(0),
        )?;
        if freeze_active > 0 {
            return Err(QuorumError::Usage(format!(
                "cannot retry task #{id}: its decomposition freeze is active; \
                 wait for planning to materialize before retrying"
            )));
        }
    }
    // A successful owner retry advances a durable generation in the exact
    // transaction that restores the task. The daemon uses this value only to
    // consume its own poison budget; stale retry events, timestamps, and task
    // edits cannot manufacture a newer generation.
    let poison_retry_generation = {
        let refs: String =
            tx.query_row("SELECT refs FROM tasks WHERE id=?1", params![id], |row| {
                row.get(0)
            })?;
        if reset_recovery_budget {
            next_poison_retry_generation(&refs)?
        } else {
            poison_retry_generation(Some(&refs))
        }
    };
    if policy_parked {
        // Retry of a policy park is a request to estimate remaining work.  Keep
        // the durable park/resume context but make it a classifier candidate.
        // Also strip `daemon_parked_unsatisfiable` as defense in depth: the
        // sweep's convergence pass excludes classifier-policy parks, but any
        // future path that sets the marker on a policy park would otherwise
        // leave a stale `true` here (policy retry keeps status='failed').
        tx.execute(
            "UPDATE tasks
             SET refs=json_set(
                     json_remove(
                         refs,
                         '$.cx_est',
                         '$.cx_size',
                         '$.cx_size_reason',
                         '$.cx_ready',
                         '$.cx_not_ready_reason',
                         '$.cx_by',
                         '$.cx_dup_of',
                         '$.cx_risk_flags',
                         '$.daemon_parked_unsatisfiable'
                     ),
                     '$.poison_retry_generation', ?4
                 ),
                 recovery_attempts=CASE WHEN ?3 THEN 0 ELSE recovery_attempts END,
                 updated_at=?2
             WHERE id=?1",
            params![id, now, reset_recovery_budget, poison_retry_generation],
        )?;
        crate::events::emit(
            tx,
            "task_retry",
            &lease_target(id),
            &format!("policy-parked task reclassification requested by {by}"),
            now,
        )?;
        let mut task = tx.query_row(
            &format!("SELECT {COLS} FROM tasks WHERE id=?1"),
            params![id],
            row_to_task,
        )?;
        task.ready = compute_ready(tx, &task.depends_on)?;
        return Ok(Some(task));
    }
    // Checked under the write lock: the cap is not an owner-renewable budget,
    // so a restore here would only be re-parked by the next provision pass.
    if reviewer_cap_retry_refusal(tx, id)?.is_some() {
        return Ok(None);
    }
    if !matches!(
        resume_status.as_str(),
        "open" | "working" | "rework" | "in-review" | "merging"
    ) {
        return Err(QuorumError::Io(format!(
            "invalid persisted resume status for task #{id}: {resume_status}"
        )));
    }
    // A worker reaction records the active phase it left. `working` itself
    // cannot be restored without a live assignee, so retry reopens it for the
    // normal claim path to allocate the replacement worker.
    let restored_status = if resume_status == "working" {
        "open"
    } else {
        resume_status.as_str()
    };
    // A rejected initial branch push has no remote/PR authority to preserve.
    // Require both the parked publication reason and the most recent worker
    // outcome so an older rejected push cannot affect a later, unrelated
    // park. This is intentionally computed inside the retry transaction: the
    // same decision clears the stale source, continuation, author, and branch
    // allocation before another worker can claim the fresh delivery round.
    let fresh_initial_delivery: bool = tx.query_row(
        "SELECT COALESCE(
             json_extract(refs, '$.daemon_parked_reason')
                 LIKE 'daemon-owned publication failed:%'
             AND json_extract(refs, '$.daemon_publication.stage')='intent'
             AND json_type(refs, '$.daemon_publication.pr')='null'
             AND COALESCE((
                 SELECT end_reason
                 FROM agent_runs
                 WHERE task_id=tasks.id AND role='worker'
                 ORDER BY id DESC
                 LIMIT 1
             ), '')='daemon_push_failed',
             0
         )
         FROM tasks WHERE id=?1",
        params![id],
        |row| row.get(0),
    )?;
    // A publication parked because the pinned PR was closed unmerged (#186).
    // The daemon recorded the structured `publication_failure_kind` at park
    // time so this decision stays pure DB — no reason-string parse, no
    // network. Pinned PR must be non-null (a null pr is the rejected-initial
    // case above). Retry abandons the dead intent and mints a fresh branch/PR
    // on the next publication attempt; the abandoned
    // `{pr,branch,local_sha,continue_pr}` is preserved as a bounded audit ref
    // so the orphaned PR stays traceable. `continue_pr` is retired atomically
    // in the same UPDATE below when it names the same dead PR, so the next
    // dispatch cannot re-resolve the closed continuation authority and
    // re-park (Task #182 loop path).
    let pr_closed_audit: Option<serde_json::Value> = tx
        .query_row(
            "SELECT json_extract(refs, '$.daemon_publication.pr'),
                    json_extract(refs, '$.daemon_publication.branch'),
                    json_extract(refs, '$.daemon_publication.local_sha'),
                    continue_pr
             FROM tasks
             WHERE id=?1
               AND COALESCE(json_extract(refs, '$.daemon_publication_failure_kind'), '')
                   =?2
               AND json_type(refs, '$.daemon_publication.pr')='integer'",
            params![id, PUBLICATION_FAILURE_KIND_PR_CLOSED],
            |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, Option<String>>(1)?,
                    row.get::<_, Option<String>>(2)?,
                    row.get::<_, Option<i64>>(3)?,
                ))
            },
        )
        .optional()?
        .map(|(pr, branch, local_sha, continue_pr)| {
            let mut audit = serde_json::json!({
                "pr": pr,
                "branch": branch,
                "local_sha": local_sha,
            });
            // Only record the continuation authority we are actually retiring
            // in the same transaction. A continue_pr pointing elsewhere is
            // preserved, so it is not part of this abandonment record.
            if continue_pr == Some(pr) {
                audit["continue_pr"] = serde_json::json!(pr);
            }
            audit
        });
    let retire_closed_continuation = pr_closed_audit
        .as_ref()
        .and_then(|audit| audit.get("continue_pr"))
        .is_some();
    let reset_publication = fresh_initial_delivery || pr_closed_audit.is_some();
    let updated = tx.execute(
        "UPDATE tasks
         SET status=?2,
             assignee=NULL,
             author=CASE WHEN ?6 THEN NULL ELSE author END,
             continue_pr=CASE WHEN ?7 THEN NULL ELSE continue_pr END,
             recovery_attempts=CASE WHEN ?5 THEN 0 ELSE recovery_attempts END,
             refs=json_patch(json_remove(json_set(
                 CASE
                     WHEN ?6
                     THEN json_remove(
                         refs,
                         '$.daemon_parked',
                         '$.daemon_parked_reason',
                         '$.daemon_parked_unsatisfiable',
                         '$.daemon_resume_status',
                         '$.daemon_rework_retry_requested',
                         '$.daemon_parked_head_check',
                         '$.daemon_merge_retry',
                         '$.daemon_publication',
                         '$.daemon_publication_failure_kind',
                         '$.runner_continuation'
                     )
                     WHEN ?4='rework'
                     THEN json_set(
                         json_remove(
                             refs,
                             '$.daemon_parked',
                             '$.daemon_parked_reason',
                             '$.daemon_parked_unsatisfiable',
                             '$.daemon_resume_status',
                             '$.daemon_parked_head_check',
                             '$.daemon_publication_failure_kind'
                         ),
                         '$.daemon_rework_retry_requested',
                         json('true')
                     )
                     WHEN ?4='merging'
                     THEN json_set(
                         json_remove(
                             refs,
                             '$.daemon_parked',
                             '$.daemon_parked_reason',
                             '$.daemon_parked_unsatisfiable',
                             '$.daemon_resume_status',
                             '$.daemon_rework_retry_requested',
                             '$.daemon_parked_head_check',
                             '$.daemon_publication_failure_kind'
                         ),
                         '$.daemon_merge_retry',
                         'requested'
                     )
                     ELSE json_remove(
                         refs,
                         '$.daemon_parked',
                         '$.daemon_parked_reason',
                         '$.daemon_parked_unsatisfiable',
                         '$.daemon_resume_status',
                         '$.daemon_rework_retry_requested',
                         '$.daemon_parked_head_check',
                         '$.daemon_merge_retry',
                         '$.daemon_publication_failure_kind'
                     )
                 END,
                 '$.poison_retry_generation', ?8
             ), '$.pending_resume', '$.daemon_parked_by'),
             -- Restoring a needs-info park records that the task's next
             -- worker admission still owes the question an answer
             -- (`task-answer` overwrites this in its own transaction). Any
             -- other restore leaves no pending_resume behind.
             CASE WHEN json_extract(refs, '$.daemon_parked_reason')=?9
                  THEN ?10 ELSE '{}' END),
             updated_at=?3
         WHERE id=?1 AND status='failed'
           AND json_valid(refs)
           AND json_extract(refs, '$.daemon_parked')=1
           AND json_extract(refs, '$.daemon_resume_status')=?4",
        params![
            id,
            restored_status,
            now,
            resume_status,
            reset_recovery_budget,
            reset_publication,
            retire_closed_continuation,
            poison_retry_generation,
            NEEDS_INFO_PARK_REASON,
            serde_json::json!({ PENDING_RESUME_REF: PendingResume::Unanswered.to_json() })
                .to_string(),
        ],
    )?;
    if updated == 0 {
        return Ok(None);
    }
    // Provider-failure strikes say nothing about this PR head, so an owner
    // retry grants them one fresh bounded budget. Strikes without a provider
    // error keep their row, and the daemon's own retries never extend the bound.
    if reset_recovery_budget {
        tx.execute(
            "DELETE FROM reviewer_provision_attempts
             WHERE task_id=?1 AND last_provider_error IS NOT NULL",
            params![id],
        )?;
        // The owner's retry is the authorized exit from a blocked
        // pending-review publication slot on this task's PR: one fresh
        // bounded generation, rebound to this task. Daemon auto-retries never
        // reset it, so there is no automatic unbounded retry path.
        crate::review_publication_slots::reset_blocked_for_retry_in_tx(tx, id, now)?;
    }
    if reset_publication {
        tx.execute("DELETE FROM task_branches WHERE task_id=?1", params![id])?;
    }
    if let Some(audit) = pr_closed_audit.as_ref() {
        // Record the abandoned publication as a bounded audit ref so the
        // orphaned PR stays traceable after the daemon mints a fresh branch/PR.
        // A prior audit (from an earlier abandoned round) is intentionally
        // overwritten: the freshest abandonment is the actionable one.
        tx.execute(
            "UPDATE tasks
             SET refs=json_set(refs, '$.' || ?2, json(?3)),
                 updated_at=?4
             WHERE id=?1",
            params![id, ABANDONED_PUBLICATION_REF, audit.to_string(), now],
        )?;
        crate::events::emit(
            tx,
            "task_publication_abandoned",
            &lease_target(id),
            &format!(
                "abandoned publication intent for PR #{}; fresh branch/PR on next attempt",
                audit
                    .get("pr")
                    .and_then(serde_json::Value::as_i64)
                    .unwrap_or_default()
            ),
            now,
        )?;
    }
    deactivate_lease(tx, id, now)?;
    // Pre-structured generated-child holds from before this recovery path have
    // string summaries. They intentionally do not match: no migration or
    // backfill can safely infer which child those legacy rows name.
    let graph_reactivated = tx.execute(
        "UPDATE task_decompositions
         SET state='active',hold_code=NULL,hold_summary=NULL,updated_at=?2
         WHERE active=1 AND state='blocked' AND hold_code='generated-child-failed'
           AND CASE WHEN json_valid(hold_summary)
                    THEN json_type(hold_summary,'$.affected_task')='integer'
                         AND json_extract(hold_summary,'$.affected_task')=?1
                    ELSE 0
               END
           AND EXISTS(
               SELECT 1 FROM task_graph_members m
               WHERE m.graph_id=task_decompositions.id AND m.task_id=?1 AND m.active=1
           )",
        params![id, now],
    )?;
    crate::events::emit(
        tx,
        "task_retry",
        &lease_target(id),
        &format!("parked task resumed by {by}"),
        now,
    )?;
    if graph_reactivated == 1 {
        crate::events::emit(
            tx,
            "task_graph_unblocked",
            &lease_target(id),
            "generated child retry restored graph authority",
            now,
        )?;
    }
    let mut task = tx.query_row(
        &format!("SELECT {COLS} FROM tasks WHERE id=?1"),
        params![id],
        row_to_task,
    )?;
    task.ready = compute_ready(tx, &task.depends_on)?;
    Ok(Some(task))
}

/// The durable `pending_resume` ref of a restored needs-info park.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PendingResume {
    /// Restored by `task-retry` without an answer.
    Unanswered,
    /// Restored by `task-answer`; `note_id` names the `answer:\n` task note.
    Answer { note_id: i64 },
}

impl PendingResume {
    pub fn to_json(self) -> serde_json::Value {
        match self {
            PendingResume::Unanswered => serde_json::json!({ "kind": "unanswered" }),
            PendingResume::Answer { note_id } => {
                serde_json::json!({ "kind": "answer", "note_id": note_id })
            }
        }
    }

    fn from_json(value: &serde_json::Value) -> Option<Self> {
        match value.get("kind")?.as_str()? {
            "unanswered" => Some(PendingResume::Unanswered),
            "answer" => Some(PendingResume::Answer {
                note_id: value.get("note_id")?.as_i64()?,
            }),
            _ => None,
        }
    }
}

/// Remove `pending_resume` from a task's refs inside the caller's write
/// transaction and return the removed value. Worker admission paths call this
/// in the transaction that admits the task's next worker process, so the ref
/// is consumed exactly once. The core worker claims ([`claim_with_graph_limit`]
/// for `open → working`, [`claim_provider_retry_rework`], and
/// [`claim_remediation_rework_with_feedback`]) already remove it in their own
/// transaction and return the pre-removal admission snapshot in `Task::refs`. A malformed persisted value surfaces as an `Io`
/// error, so the caller's transaction rolls back instead of silently choosing
/// a prompt; a later park or terminal status write still clears it.
pub fn consume_pending_resume_tx(
    tx: &Transaction<'_>,
    task_id: i64,
) -> Result<Option<PendingResume>> {
    // The caller's write transaction holds the lock, so this read and the
    // removal below observe the same value.
    let raw: Option<String> = tx
        .query_row(
            "SELECT json_extract(refs, '$.pending_resume')
             FROM tasks
             WHERE id=?1 AND json_valid(refs)
               AND json_type(refs, '$.pending_resume') IS NOT NULL",
            params![task_id],
            |row| row.get(0),
        )
        .optional()?;
    let Some(raw) = raw else {
        return Ok(None);
    };
    let pending = serde_json::from_str::<serde_json::Value>(&raw)
        .ok()
        .as_ref()
        .and_then(PendingResume::from_json)
        .ok_or_else(|| {
            QuorumError::Io(format!(
                "invalid persisted pending_resume for task #{task_id}"
            ))
        })?;
    clear_pending_resume_tx(tx, task_id)?;
    Ok(Some(pending))
}

/// Remove `pending_resume` from one task's refs. No-op when absent.
fn clear_pending_resume_tx(conn: &Connection, task_id: i64) -> Result<()> {
    conn.execute(
        "UPDATE tasks SET refs=json_remove(refs, '$.pending_resume')
         WHERE id=?1 AND json_valid(refs)
           AND json_type(refs, '$.pending_resume') IS NOT NULL",
        params![task_id],
    )?;
    Ok(())
}

/// Shared tail of every core write of a terminal status (`done`, `failed`,
/// `cancelled`), run in the same transaction as the status write: the
/// merge-gate observation and a restored park's `pending_resume` belong only
/// to a live task. Route any new terminal status write through this helper.
fn finish_terminal_status_write_tx(conn: &Connection, task_id: i64) -> Result<()> {
    clear_merge_checks_tx(conn, task_id)?;
    clear_pending_resume_tx(conn, task_id)
}

/// Outcome of [`answer_parked`].
#[derive(Debug)]
pub enum AnswerOutcome {
    /// The answer note was written and the task restored.
    Answered { note_id: i64, task: Box<Task> },
    /// No task with this id exists.
    NotFound,
    /// The task is not daemon-parked with `daemon_parked_reason=needs-info`.
    NotWaiting,
    /// [`retry_parked_tx`] refused the restore (cancelled dependency, merged
    /// PR, or reviewer cap). Nothing was written.
    RetryRefused,
}

/// Answer a needs-info park and resume the task, all in one `BEGIN IMMEDIATE`
/// transaction: insert the `answer:\n<text>` note from `by`, restore the task
/// as an owner `task-retry` does (`reset_recovery_budget = true`), and set
/// `pending_resume = {"kind":"answer","note_id":<id>}`. Any refusal or error
/// (including the decomposition-freeze usage error from [`retry_parked_tx`])
/// rolls back the note and every ref change.
pub fn answer_parked(
    conn: &mut Connection,
    task_id: i64,
    by: &str,
    answer: &str,
    now: i64,
) -> Result<AnswerOutcome> {
    if answer.trim().is_empty() {
        return Err(QuorumError::BadInput("answer must not be empty".into()));
    }
    if answer.contains('\0') {
        return Err(QuorumError::BadInput("embedded NUL byte in answer".into()));
    }
    if answer.len() > ANSWER_MAX_BYTES {
        return Err(QuorumError::BadInput(format!(
            "answer exceeds {ANSWER_MAX_BYTES} bytes"
        )));
    }
    let tx = begin_immediate(conn)?;
    crate::agents::touch(&tx, by, now)?;
    crate::sweep::sweep_on_write(&tx, now, SWEEP_LIMIT)?;
    let waiting: Option<bool> = tx
        .query_row(
            "SELECT COALESCE(
                 status='failed'
                 AND json_valid(refs)
                 AND json_extract(refs, '$.daemon_parked')=1
                 AND json_extract(refs, '$.daemon_parked_reason')=?2
                 AND COALESCE(json_extract(refs, '$.classifier_policy_parked'), 0)<>1,
                 0
             )
             FROM tasks WHERE id=?1",
            params![task_id, NEEDS_INFO_PARK_REASON],
            |row| row.get(0),
        )
        .optional()?;
    match waiting {
        None => return Ok(AnswerOutcome::NotFound),
        Some(false) => return Ok(AnswerOutcome::NotWaiting),
        Some(true) => {}
    }
    let note_id: i64 = tx.query_row(
        "INSERT INTO task_notes(task_id, ts, agent, body)
         VALUES (?1, ?2, ?3, ?4)
         RETURNING id",
        params![task_id, now, by, format!("{ANSWER_NOTE_PREFIX}{answer}")],
        |row| row.get(0),
    )?;
    if retry_parked_tx(&tx, task_id, by, true, now)?.is_none() {
        // Dropping the transaction rolls back the note.
        return Ok(AnswerOutcome::RetryRefused);
    }
    tx.execute(
        "UPDATE tasks
         SET refs=json_set(refs, '$.pending_resume', json(?2))
         WHERE id=?1",
        params![
            task_id,
            PendingResume::Answer { note_id }.to_json().to_string()
        ],
    )?;
    let mut task = tx.query_row(
        &format!("SELECT {COLS} FROM tasks WHERE id=?1"),
        params![task_id],
        row_to_task,
    )?;
    task.ready = compute_ready(&tx, &task.depends_on)?;
    tx.commit()?;
    Ok(AnswerOutcome::Answered {
        note_id,
        task: Box::new(task),
    })
}

/// Atomically consume at most one durable merge replay intent.
///
/// The transition to `attempting` commits before any network call. If the
/// daemon crashes after this point, startup parks the uncertain attempt and
/// requires fresh owner authority rather than issuing a duplicate merge call.
pub fn claim_merge_retry(conn: &mut Connection, now: i64) -> Result<Option<Task>> {
    let tx = begin_immediate(conn)?;
    let id: Option<i64> = tx
        .query_row(
            "SELECT id FROM tasks
             WHERE status='merging' AND json_valid(refs)
               AND json_extract(refs, '$.daemon_merge_retry')='requested'
             ORDER BY id LIMIT 1",
            [],
            |row| row.get(0),
        )
        .optional()?;
    let Some(id) = id else {
        tx.commit()?;
        return Ok(None);
    };
    let changed = tx.execute(
        "UPDATE tasks
         SET refs=json_set(refs, '$.daemon_merge_retry', 'attempting'),
             updated_at=?2
         WHERE id=?1 AND status='merging' AND json_valid(refs)
           AND json_extract(refs, '$.daemon_merge_retry')='requested'",
        params![id, now],
    )?;
    if changed == 0 {
        tx.commit()?;
        return Ok(None);
    }
    crate::events::emit(
        &tx,
        "merge_retry_started",
        &lease_target(id),
        "durable merge replay claimed by daemon",
        now,
    )?;
    let mut task = tx.query_row(
        &format!("SELECT {COLS} FROM tasks WHERE id=?1"),
        params![id],
        row_to_task,
    )?;
    task.ready = compute_ready(&tx, &task.depends_on)?;
    tx.commit()?;
    Ok(Some(task))
}

/// Cross the durable boundary immediately before the ordinary reviewed merge
/// path makes its first remote merge call.
///
/// Only a merging task without an existing retry marker can be admitted. A
/// `requested` marker belongs to the explicit-retry reconciler, while an
/// `attempting` marker means a prior call may already have escaped. Both fail
/// closed here. Startup parks `attempting` tasks before approval recovery.
pub fn begin_approved_merge_attempt(conn: &mut Connection, id: i64, now: i64) -> Result<bool> {
    let tx = begin_immediate(conn)?;
    let changed = tx.execute(
        "UPDATE tasks
         SET refs=json_set(COALESCE(refs, '{}'), '$.daemon_merge_retry', 'attempting'),
             updated_at=?2
         WHERE id=?1 AND status='merging'
           AND (refs IS NULL OR json_valid(refs))
           AND json_extract(COALESCE(refs, '{}'), '$.daemon_merge_retry') IS NULL",
        params![id, now],
    )?;
    if changed == 1 {
        crate::events::emit(
            &tx,
            "merge_attempt_started",
            &lease_target(id),
            "approved merge call admitted by daemon",
            now,
        )?;
    }
    tx.commit()?;
    Ok(changed == 1)
}

/// Remove stale runnable retry state from terminal tasks in a bounded,
/// idempotent transaction.
///
/// `failed + daemon_parked` is the durable owner-retry representation, so its
/// park reason and resume target remain intact.  Only the incompatible
/// daemon-auto-retry flag is removed.  Fully terminal `done`/`cancelled` rows
/// lose all runnable park/resume state while retaining the textual park reason
/// and existing event/note history.  A failed row with an orphan resume marker
/// (no park authority) is cleaned as corrupt as well.
///
/// One audit note is inserted for each changed row in the same transaction.
/// Repeated ticks therefore make no further writes.  Returns the reconciled
/// task IDs for bounded daemon logging.
pub fn reconcile_terminal_retry_markers(conn: &mut Connection, now: i64) -> Result<Vec<i64>> {
    let tx = begin_immediate(conn)?;
    let ids: Vec<i64> = {
        let mut stmt = tx.prepare(
            "SELECT id FROM tasks INDEXED BY tasks_terminal_retry_id
             WHERE status IN ('done','failed','cancelled')
               AND json_valid(refs)
               AND (
                   json_type(refs, '$.daemon_rework_retry_requested')='true'
                   OR json_type(refs, '$.daemon_parked_head_check')='true'
                   OR (
                       status IN ('done','cancelled')
                       AND (
                           json_type(refs, '$.daemon_parked') IS NOT NULL
                           OR json_type(refs, '$.daemon_resume_status') IS NOT NULL
                       )
                   )
                   OR (
                       status='failed'
                       AND json_type(refs, '$.daemon_resume_status') IS NOT NULL
                       AND COALESCE(json_extract(refs, '$.daemon_parked'), 0) != 1
                   )
               )
             ORDER BY id
             LIMIT ?1",
        )?;
        let rows = stmt
            .query_map(params![TERMINAL_RETRY_RECONCILE_LIMIT], |row| row.get(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        rows
    };

    for id in &ids {
        let changed = tx.execute(
            "UPDATE tasks
             SET refs=CASE
                   WHEN status='failed'
                    AND COALESCE(json_extract(refs, '$.daemon_parked'), 0) = 1
                   THEN json_remove(
                       refs,
                       '$.daemon_rework_retry_requested',
                       '$.daemon_parked_head_check'
                   )
                   WHEN status='failed' THEN json_remove(
                       refs,
                       '$.daemon_rework_retry_requested',
                       '$.daemon_parked_head_check',
                       '$.daemon_resume_status'
                   )
                   ELSE json_remove(
                       refs,
                       '$.daemon_parked',
                       '$.daemon_resume_status',
                       '$.daemon_rework_retry_requested',
                       '$.daemon_parked_head_check',
                       '$.classifier_policy_parked'
                   )
                 END,
                 updated_at=?2
             WHERE id=?1 AND status IN ('done','failed','cancelled')",
            params![id, now],
        )?;
        if changed == 1 {
            tx.execute(
                "INSERT INTO task_notes(task_id, ts, agent, body)
                 VALUES (?1, ?2, 'daemon',
                         'reconciled stale terminal daemon retry markers; lifecycle status preserved')",
                params![id, now],
            )?;
        }
    }
    tx.commit()?;
    Ok(ids)
}

/// Atomically retry a task parked after a bounded provider failure.
///
/// A `working` task returns to `open`. A true `rework` task remains unassigned
/// in `rework` until [`claim_provider_retry_rework`] atomically installs its
/// replacement worker lease. Reviewer retries are deliberately rejected until
/// provider-neutral R1/R2 support exists.
pub fn retry_provider_blocked(
    conn: &mut Connection,
    id: i64,
    by: &str,
    now: i64,
) -> Result<Option<Task>> {
    let tx = begin_immediate(conn)?;
    crate::agents::touch(&tx, by, now)?;
    crate::sweep::sweep_on_write(&tx, now, SWEEP_LIMIT)?;

    let current = tx
        .query_row(
            "SELECT status, refs FROM tasks WHERE id=?1 AND status IN ('working','rework')",
            params![id],
            |row| Ok((row.get::<_, String>(0)?, row.get::<_, Option<String>>(1)?)),
        )
        .optional()?;
    let Some((status, Some(refs_raw))) = current else {
        tx.commit()?;
        return Ok(None);
    };
    let Ok(mut refs) = serde_json::from_str::<serde_json::Value>(&refs_raw) else {
        tx.commit()?;
        return Ok(None);
    };
    if !refs.is_object() || !runner_state::request_retry(&mut refs) {
        tx.commit()?;
        return Ok(None);
    }
    let poison_retry_generation = next_poison_retry_generation(&refs_raw)?;
    refs[POISON_RETRY_GENERATION_REF] = serde_json::json!(poison_retry_generation);
    // The owner retry resumes on the next tick, not after a stale backoff.
    if let Some(object) = refs.as_object_mut() {
        object.remove(REMEDIATION_CLAIM_RETRY_AFTER_REF);
        object.remove(REMEDIATION_CLAIM_LOSSES_REF);
    }
    let next_status = if status == "working" {
        "open"
    } else {
        "rework"
    };
    tx.execute(
        "UPDATE tasks SET refs=?2, status=?3, assignee=NULL, updated_at=?4
         WHERE id=?1 AND status=?5",
        params![id, refs.to_string(), next_status, now, status],
    )?;
    deactivate_lease(&tx, id, now)?;
    crate::events::emit(
        &tx,
        "task_provider_retry",
        &format!("task#{id}"),
        &format!("provider retry requested by {by}"),
        now,
    )?;
    let mut task = tx.query_row(
        &format!("SELECT {COLS} FROM tasks WHERE id=?1"),
        params![id],
        row_to_task,
    )?;
    task.ready = compute_ready(&tx, &task.depends_on)?;
    tx.commit()?;
    Ok(Some(task))
}

/// Outcome of [`discard_unresumable_runner_retry`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RunnerRetryDiscard {
    /// The exact pending turn was dropped and one daemon note was appended.
    Discarded,
    /// Clean negative: the task, holder, or stored turn no longer matches
    /// (for example a concurrent `task-retry` won, or the turn was already
    /// discarded). Nothing was written.
    NoLongerMatching,
}

/// Upper bound for the holder and profile identities echoed into the note.
const RUNNER_RETRY_DISCARD_IDENT_MAX_BYTES: usize = 256;

fn validate_runner_retry_discard_ident(label: &str, value: &str) -> Result<()> {
    if value.is_empty()
        || value.len() > RUNNER_RETRY_DISCARD_IDENT_MAX_BYTES
        || value.chars().any(char::is_control)
    {
        return Err(QuorumError::BadInput(format!(
            "{label} must be 1..={RUNNER_RETRY_DISCARD_IDENT_MAX_BYTES} bytes without \
             NUL or control characters"
        )));
    }
    Ok(())
}

/// Atomically drop a requested runner retry turn that the task's current
/// worker profile cannot resume.
///
/// In one `BEGIN IMMEDIATE` transaction this re-reads the task refs and
/// requires the stored requested turn (neutral `runner_retry` or historical
/// `codex_retry_*`) to equal `expected_turn` exactly. The guarded
/// `UPDATE … RETURNING` then compares the whole refs text that was read, the
/// status, and that `holder` is still the assignee or the live lease holder,
/// so any concurrent change to the turn is a zero-row clean negative.
///
/// On success the retry, its provider block, and the worker continuation are
/// removed in both representations (see
/// [`runner_state::discard_provider_retry`]), and one daemon note names the
/// dropped provider/model/effort and `new_profile_id`. A `rework` task also
/// gains [`PARKED_REWORK_RETRY_REF`], which every predicate that admitted the
/// requested `runner_retry` (`claim_provider_retry_rework`, the lapsed-lease
/// sweep exemption) also admits, so the task stays claimable by a fresh worker
/// after a daemon restart. A second call on the cleared turn no longer
/// matches, so the discard happens at most once per stored turn.
pub fn discard_unresumable_runner_retry(
    conn: &mut Connection,
    task_id: i64,
    holder: &str,
    expected_turn: &PendingTurn,
    new_profile_id: &str,
    now: i64,
) -> Result<RunnerRetryDiscard> {
    validate_runner_retry_discard_ident("holder", holder)?;
    validate_runner_retry_discard_ident("new profile id", new_profile_id)?;
    let tx = begin_immediate(conn)?;
    let current = tx
        .query_row(
            "SELECT status, refs FROM tasks WHERE id=?1",
            params![task_id],
            |row| Ok((row.get::<_, String>(0)?, row.get::<_, Option<String>>(1)?)),
        )
        .optional()?;
    let Some((status, Some(refs_raw))) = current else {
        return Ok(RunnerRetryDiscard::NoLongerMatching);
    };
    let Ok(mut refs) = serde_json::from_str::<serde_json::Value>(&refs_raw) else {
        return Ok(RunnerRetryDiscard::NoLongerMatching);
    };
    if !refs.is_object() || runner_state::requested_retry_any(&refs).as_ref() != Some(expected_turn)
    {
        return Ok(RunnerRetryDiscard::NoLongerMatching);
    }
    runner_state::discard_provider_retry(&mut refs);
    if status == "rework" {
        refs[PARKED_REWORK_RETRY_REF] = serde_json::Value::Bool(true);
    }
    let discarded = tx
        .query_row(
            "UPDATE tasks SET refs=?2, updated_at=?3
             WHERE id=?1 AND status=?4 AND refs=?5
               AND (
                   assignee=?6
                   OR EXISTS (
                       SELECT 1 FROM claims c
                       WHERE c.target=?7 AND c.holder=?6
                         AND c.active=1 AND c.expires_at > ?3
                   )
               )
             RETURNING id",
            params![
                task_id,
                refs.to_string(),
                now,
                status,
                refs_raw,
                holder,
                lease_target(task_id),
            ],
            |row| row.get::<_, i64>(0),
        )
        .optional()?;
    if discarded.is_none() {
        return Ok(RunnerRetryDiscard::NoLongerMatching);
    }
    let turn = expected_turn;
    add_note_tx(
        &tx,
        "daemon",
        task_id,
        &format!(
            "runner retry discarded: pending {} turn on {}/{} (effort {}) is not resumable \
             by worker profile {new_profile_id}; the next worker turn starts fresh",
            turn.turn_kind, turn.provider, turn.model, turn.effort,
        ),
        now,
    )?;
    tx.commit()?;
    Ok(RunnerRetryDiscard::Discarded)
}

// ── target branch ────────────────────────────────────────────────────────────

/// One-time resolution of a task's target branch. Succeeds only when the
/// field is currently NULL; a populated value is immutable regardless of
/// task status. Returns `true` if the value was set, `false` if already
/// populated. Returns `Err` only on database errors — a missing task
/// returns `Ok(false)`.
pub fn resolve_target_branch(
    conn: &mut Connection,
    task_id: i64,
    branch: &str,
    now: i64,
) -> Result<bool> {
    let tx = begin_immediate(conn)?;
    let n = tx.execute(
        "UPDATE tasks SET target_branch=?2, updated_at=?3 \
         WHERE id=?1 AND target_branch IS NULL",
        params![task_id, branch, now],
    )?;
    tx.commit()?;
    Ok(n > 0)
}

/// Stamp a task's per-task rework ceiling from the daemon's `max_rework` config,
/// immutable once populated (mirrors [`resolve_target_branch`]). Returns whether
/// a row was updated — `false` when the task is missing or already stamped.
pub fn stamp_rework_cap(conn: &mut Connection, task_id: i64, cap: u32, now: i64) -> Result<bool> {
    let tx = begin_immediate(conn)?;
    let n = tx.execute(
        "UPDATE tasks SET rework_cap=?2, updated_at=?3 \
         WHERE id=?1 AND rework_cap IS NULL",
        params![task_id, i64::from(cap), now],
    )?;
    tx.commit()?;
    Ok(n > 0)
}

// ── close_after_merge ─────────────────────────────────────────────────────────

pub fn close_after_merge(conn: &mut Connection, id: i64, note: &str, now: i64) -> Result<bool> {
    close_after_merge_inner(conn, id, note, None, now)
}

/// Recovery equivalent of [`close_after_merge`] that durably associates the
/// completed task with GitHub's immutable merge commit in the same transaction.
pub fn close_after_merge_with_merge_commit_sha(
    conn: &mut Connection,
    id: i64,
    note: &str,
    merge_commit_sha: &str,
    now: i64,
) -> Result<bool> {
    if merge_commit_sha.is_empty() || merge_commit_sha.contains('\0') {
        return Err(QuorumError::BadInput(
            "merge commit SHA must be non-empty and contain no NUL".into(),
        ));
    }
    close_after_merge_inner(conn, id, note, Some(merge_commit_sha), now)
}

fn close_after_merge_inner(
    conn: &mut Connection,
    id: i64,
    note: &str,
    merge_commit_sha: Option<&str>,
    now: i64,
) -> Result<bool> {
    let tx = begin_immediate(conn)?;
    let n = tx.execute(
        "UPDATE tasks SET status='done', assignee=NULL, updated_at=?2,
                          completion_provenance=?3,
                          refs=CASE WHEN ?4 IS NULL THEN refs
                                    ELSE json_set(COALESCE(refs, '{}'), '$.merge_commit_sha', ?4)
                               END
         WHERE id=?1 AND status NOT IN ('done', 'failed', 'cancelled')",
        params![id, now, COMPLETION_PROVENANCE_MERGED, merge_commit_sha],
    )?;
    if n == 0 {
        tx.commit()?;
        return Ok(false);
    }
    finish_terminal_status_write_tx(&tx, id)?;
    deactivate_lease(&tx, id, now)?;
    tx.execute(
        "INSERT INTO task_notes(task_id, ts, agent, body) VALUES (?1, ?2, 'daemon', ?3)",
        params![id, now, note],
    )?;
    crate::events::emit(
        &tx,
        "task_done",
        &lease_target(id),
        &format!("closed on merge (recovery): {note}"),
        now,
    )?;
    crate::decomposition::complete_graph_if_final_child(&tx, id, now)?;
    tx.commit()?;
    Ok(true)
}

/// Set the author field on a task (#159: remediation worker becomes the
/// managed author so routing/disqualification works correctly).
pub fn set_author(conn: &mut Connection, id: i64, author: &str) -> Result<()> {
    let now = crate::clock::now();
    let tx = begin_immediate(conn)?;
    tx.execute(
        "UPDATE tasks SET author=?2, updated_at=?3 WHERE id=?1",
        params![id, author, now],
    )?;
    tx.commit()?;
    Ok(())
}

// ── close_manual ─────────────────────────────────────────────────────────────

/// `failed` is closable: a task whose PR merged outside the managed lifecycle
/// (rework cap exhausted, then landed by hand) has no other route to `done`,
/// and dependents stay parked until it gets there — `compute_ready` counts only
/// `done`. `done` and `cancelled` stay refused: neither is a wrong record.
pub fn close_manual(
    conn: &mut Connection,
    agent: &str,
    id: i64,
    reason: &str,
    merge_commit_sha: Option<&str>,
    now: i64,
) -> Result<Option<Task>> {
    if merge_commit_sha.is_some_and(|sha| sha.is_empty() || sha.contains('\0')) {
        return Err(QuorumError::BadInput(
            "merge commit SHA must be non-empty and contain no NUL".into(),
        ));
    }
    let tx = begin_immediate(conn)?;
    crate::agents::touch(&tx, agent, now)?;
    let active_graph_source: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM task_decompositions
         WHERE source_task_id=?1 AND active=1 AND state IN ('active','blocked'))",
        [id],
        |row| row.get(0),
    )?;
    // A held, inactive graph is terminated with its source below, but only
    // once no member is left unfinished; otherwise closing the source would
    // strand those members, so route the operator to source-graph cancellation.
    let held_graph_with_unfinished_members: bool = tx.query_row(
        &format!(
            "SELECT EXISTS(SELECT 1 FROM task_decompositions d
             WHERE d.source_task_id=?1 AND d.state='held' AND d.active=0
               AND d.freeze_active=0
               AND {})",
            crate::decomposition::graph_has_unfinished_members_sql("d.id")
        ),
        [id],
        |row| row.get(0),
    )?;
    if active_graph_source || held_graph_with_unfinished_members {
        return Err(QuorumError::Usage(
            "active decomposition sources cannot be manually closed; cancel the source graph"
                .into(),
        ));
    }
    let n = tx.execute(
        "UPDATE tasks SET status='done', assignee=NULL, updated_at=?2,
                          completion_provenance=?3,
                          refs=CASE
                              WHEN ?4 IS NOT NULL
                                   AND json_extract(COALESCE(refs, '{}'), '$.merge_commit_sha')
                                       IS NULL
                              THEN json_set(
                                  COALESCE(refs, '{}'), '$.merge_commit_sha', ?4
                              )
                              ELSE refs
                          END
         WHERE id=?1 AND status NOT IN ('done', 'cancelled')",
        params![id, now, COMPLETION_PROVENANCE_MANUAL, merge_commit_sha],
    )?;
    if n == 0 {
        crate::sweep::sweep_on_write(&tx, now, SWEEP_LIMIT)?;
        tx.commit()?;
        return Ok(None);
    }
    finish_terminal_status_write_tx(&tx, id)?;
    // Mark this dependency done before the opportunistic failed-dependency
    // sweep. A recovered failed task can otherwise cause the same write to
    // park all of its dependents just before this manual resolution unblocks
    // them, leaving a graph stranded despite a valid merged PR.
    crate::sweep::sweep_on_write(&tx, now, SWEEP_LIMIT)?;
    deactivate_lease(&tx, id, now)?;
    tx.execute(
        "INSERT INTO task_notes(task_id, ts, agent, body) VALUES (?1, ?2, ?3, ?4)",
        params![id, now, agent, format!("manually closed: {reason}")],
    )?;
    crate::events::emit(
        &tx,
        "task_closed_manual",
        &lease_target(id),
        &format!("by {agent}: {reason}"),
        now,
    )?;
    crate::decomposition::complete_graph_after_manual_close(&tx, id, now)?;
    crate::decomposition::cancel_held_graph_after_source_manual_close(&tx, id, now)?;
    let mut task = tx.query_row(
        &format!("SELECT {COLS} FROM tasks WHERE id=?1"),
        params![id],
        row_to_task,
    )?;
    task.ready = compute_ready(&tx, &task.depends_on)?;
    tx.commit()?;
    Ok(Some(task))
}

// ── list / get / notes ────────────────────────────────────────────────────────

/// The `WHERE` clause shared by every task listing, over named parameters.
fn list_filter_sql(status: bool, label: bool, assignee: bool) -> String {
    let mut sql = String::from(" WHERE 1=1");
    if status {
        sql.push_str(" AND status=:status");
    }
    if label {
        sql.push_str(" AND labels LIKE :label");
    }
    if assignee {
        sql.push_str(" AND assignee=:assignee");
    }
    sql
}

pub fn list(
    conn: &Connection,
    status: Option<&str>,
    label: Option<&str>,
    assignee: Option<&str>,
) -> Result<Vec<Task>> {
    let label_pat = label.map(|l| format!("%\"{l}\"%"));
    let mut sql = format!("SELECT {COLS} FROM tasks");
    sql.push_str(&list_filter_sql(
        status.is_some(),
        label_pat.is_some(),
        assignee.is_some(),
    ));
    sql.push_str(" ORDER BY priority DESC, id ASC");

    let mut stmt = conn.prepare(&sql)?;
    let params: Vec<(&str, &dyn rusqlite::ToSql)> = {
        let mut v: Vec<(&str, &dyn rusqlite::ToSql)> = Vec::new();
        if let Some(s) = &status {
            v.push((":status", s));
        }
        if let Some(p) = &label_pat {
            v.push((":label", p));
        }
        if let Some(a) = &assignee {
            v.push((":assignee", a));
        }
        v
    };
    let mut tasks: Vec<Task> = stmt
        .query_map(&params[..], row_to_task)?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for t in &mut tasks {
        t.ready = compute_ready(conn, &t.depends_on)?;
    }
    Ok(tasks)
}

/// One page of [`list`] as summary rows, in the same order and under the same
/// filters, plus the number of tasks the filters match. Task bodies are never
/// read. Both statements run in one read transaction so the page and the
/// count describe the same snapshot; successive pages do not.
pub fn list_brief_page(
    conn: &Connection,
    status: Option<&str>,
    label: Option<&str>,
    assignee: Option<&str>,
    limit: i64,
    offset: i64,
) -> Result<(Vec<TaskBrief>, i64)> {
    let label_pat = label.map(|l| format!("%\"{l}\"%"));
    let filter = list_filter_sql(status.is_some(), label_pat.is_some(), assignee.is_some());
    let mut params: Vec<(&str, &dyn rusqlite::ToSql)> = Vec::new();
    if let Some(s) = &status {
        params.push((":status", s));
    }
    if let Some(p) = &label_pat {
        params.push((":label", p));
    }
    if let Some(a) = &assignee {
        params.push((":assignee", a));
    }
    let tx = conn.unchecked_transaction()?;
    let total: i64 = tx.query_row(
        &format!("SELECT COUNT(*) FROM tasks{filter}"),
        &params[..],
        |row| row.get(0),
    )?;
    params.push((":limit", &limit));
    params.push((":offset", &offset));
    let mut rows: Vec<TaskBrief> = tx
        .prepare(&format!(
            "SELECT id, title, labels, priority, status, assignee, depends_on, author, \
                    reviewer, rework_round, recovery_attempts, continue_pr, target_branch \
             FROM tasks{filter} ORDER BY priority DESC, id ASC LIMIT :limit OFFSET :offset"
        ))?
        .query_map(&params[..], |r| {
            Ok(TaskBrief {
                id: r.get(0)?,
                title: r.get(1)?,
                labels: r.get(2)?,
                priority: r.get(3)?,
                status: r.get(4)?,
                assignee: r.get(5)?,
                ready: false,
                depends_on: r.get(6)?,
                author: r.get(7)?,
                reviewer: r.get(8)?,
                rework_round: r.get(9)?,
                recovery_attempts: r.get(10)?,
                continue_pr: r.get(11)?,
                target_branch: r.get(12)?,
            })
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for row in &mut rows {
        row.ready = compute_ready(&tx, &row.depends_on)?;
    }
    Ok((rows, total))
}

/// List open implementation candidates whose dependencies and decomposition
/// authority currently permit a claim. The claim transaction repeats these
/// predicates authoritatively; this read prevents stable graph holds from
/// becoming a repeated select/claim-reject loop.
pub fn list_implementation_ready_open(conn: &Connection) -> Result<Vec<Task>> {
    list_implementation_ready_open_with_graph_limit(conn, DEFAULT_GRAPH_CHILDREN_WORKING_LIMIT)
}

/// [`list_implementation_ready_open`] with the same explicit per-graph
/// working-children limit the caller passes to [`claim_with_graph_limit`].
pub fn list_implementation_ready_open_with_graph_limit(
    conn: &Connection,
    graph_children_limit: i64,
) -> Result<Vec<Task>> {
    validate_graph_children_working_limit(graph_children_limit)?;
    let mut stmt = conn.prepare(&format!(
        "SELECT {COLS} FROM tasks
         WHERE status='open'
           AND {DEP_READY_CLAUSE}
           AND {graph_ready}
         ORDER BY priority DESC, id ASC",
        graph_ready = graph_implementation_ready_clause!("?1"),
    ))?;
    let mut tasks: Vec<Task> = stmt
        .query_map(params![graph_children_limit], row_to_task)?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for task in &mut tasks {
        task.ready = true;
    }
    Ok(tasks)
}

/// Bounded dispatchable implementation projection for read-only pollers.
///
/// Keep the dependency, decomposition, and persisted classification predicates
/// in SQL so a dashboard does not materialize task bodies for every eligible
/// task before applying its display bound. The daemon scheduler intentionally
/// uses the unbounded candidate projection above because it must continue past
/// temporarily inadmissible candidates when selecting work.
///
/// `graph_children_limit` must be the daemon's effective per-graph
/// working-children limit (resolved from `max_graph_children_working`, default
/// worker `cap`) so the projection agrees with dispatch.
pub fn list_implementation_ready_open_limited(
    conn: &Connection,
    limit: i64,
    graph_children_limit: i64,
) -> Result<Vec<Task>> {
    if limit < 0 {
        return Err(QuorumError::Usage(
            "implementation-ready task limit must not be negative".into(),
        ));
    }
    validate_graph_children_working_limit(graph_children_limit)?;
    let mut stmt = conn.prepare(&format!(
        "SELECT {COLS} FROM tasks
         WHERE status='open'
           AND {DEP_READY_CLAUSE}
           AND {graph_ready}
           AND review_only=0
           AND CASE WHEN json_valid(refs) THEN
               json_type(refs, '$.cx_est')='integer'
               AND json_extract(refs, '$.cx_est') BETWEEN 1 AND 5
               AND json_type(refs, '$.cx_size')='text'
               AND json_extract(refs, '$.cx_size') IN ('S','M','L','XL')
               AND {STARTED_TASK_DISPATCH_CLAUSE}
               AND json_type(refs, '$.cx_ready')='true'
               AND json_type(refs, '$.cx_not_ready_reason')='null'
           ELSE 0 END
         ORDER BY priority DESC, id ASC
         LIMIT ?1",
        graph_ready = graph_implementation_ready_clause!("?2"),
    ))?;
    let mut tasks: Vec<Task> = stmt
        .query_map(params![limit, graph_children_limit], row_to_task)?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for task in &mut tasks {
        task.ready = true;
    }
    Ok(tasks)
}

/// List rework tasks whose dependencies satisfy the same SQL eligibility
/// predicate used by remediation claims. Durable remediation reconciliation
/// uses this read before provisioning so dependency-blocked retries retain
/// their marker without repeatedly attempting a claim.
pub fn list_dependency_ready_rework(conn: &Connection) -> Result<Vec<Task>> {
    let mut stmt = conn.prepare(&format!(
        "SELECT {COLS} FROM tasks
         WHERE status='rework' AND {DEP_READY_CLAUSE}
         ORDER BY priority DESC, id ASC"
    ))?;
    let mut tasks: Vec<Task> = stmt
        .query_map([], row_to_task)?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    // The SQL predicate above is authoritative for every returned row.
    for task in &mut tasks {
        task.ready = true;
    }
    Ok(tasks)
}

/// Minimal, cursor-bounded input for publication-ref reconciliation.
///
/// Tasks never expire, so every daemon-created task-scoped ref has a task row.
/// Walking IDs newest-first lets the daemon reconcile current publication
/// intents and terminal/no-intent orphans without materializing task bodies,
/// notes, dependency readiness, or the unbounded historical task set.
#[derive(Debug, PartialEq, Eq)]
pub struct PublicationSourceReconcileRow {
    pub task_id: i64,
    pub source_sha: Option<String>,
}

pub fn publication_source_reconcile_batch(
    conn: &Connection,
    before_task_id: Option<i64>,
    limit: i64,
) -> Result<Vec<PublicationSourceReconcileRow>> {
    if limit <= 0 {
        return Err(QuorumError::Usage(
            "publication reconciliation limit must be positive".into(),
        ));
    }
    let mut stmt = conn.prepare(
        "SELECT id,
                CASE WHEN status NOT IN ('done', 'cancelled')
                           AND json_valid(COALESCE(refs, '{}'))
                  THEN CASE
                    WHEN json_type(refs, '$.daemon_publication.local_sha')='text'
                    THEN json_extract(refs, '$.daemon_publication.local_sha')
                    ELSE NULL
                  END
                  ELSE NULL
                END
         FROM tasks
         WHERE (?1 IS NULL OR id < ?1)
         ORDER BY id DESC
         LIMIT ?2",
    )?;
    let rows = stmt
        .query_map(params![before_task_id, limit], |row| {
            Ok(PublicationSourceReconcileRow {
                task_id: row.get(0)?,
                source_sha: row.get(1)?,
            })
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(rows)
}

/// Bounded read-only task listing for pollers such as the local web dashboard.
/// Unlike [`list`], this never materializes an unbounded historical task set.
pub fn list_limited(conn: &Connection, limit: i64) -> Result<Vec<Task>> {
    let mut stmt = conn.prepare(&format!(
        "SELECT {COLS} FROM tasks ORDER BY updated_at DESC, id DESC LIMIT ?1"
    ))?;
    let mut tasks = stmt
        .query_map(params![limit], row_to_task)?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for task in &mut tasks {
        task.ready = compute_ready(conn, &task.depends_on)?;
    }
    Ok(tasks)
}

pub fn get(conn: &Connection, id: i64) -> Result<Option<Task>> {
    let mut task = conn
        .query_row(
            &format!("SELECT {COLS} FROM tasks WHERE id=?1"),
            params![id],
            row_to_task,
        )
        .optional()?;
    if let Some(t) = &mut task {
        t.ready = compute_ready(conn, &t.depends_on)?;
    }
    Ok(task)
}

pub fn get_with_notes(conn: &Connection, id: i64) -> Result<Option<TaskDetail>> {
    let Some(task) = get(conn, id)? else {
        return Ok(None);
    };
    let notes = notes_for(conn, id)?;
    let agent_runs = crate::agent_runs::runs_for_task(conn, id)?;
    let planner_hold = planner_hold_for(conn, id)?;
    Ok(Some(TaskDetail {
        task,
        notes,
        agent_runs,
        planner_hold,
    }))
}

/// The newest held graph for `source_id` whose hold was written by a planner
/// blocker (a `blocker` attempt at the planned revision names the hold code).
fn planner_hold_for(conn: &Connection, source_id: i64) -> Result<Option<PlannerHold>> {
    Ok(conn
        .query_row(
            "SELECT d.id,d.hold_code,d.hold_summary FROM task_decompositions d
             WHERE d.source_task_id=?1 AND d.state='held'
               AND d.hold_code IS NOT NULL AND d.hold_summary IS NOT NULL
               AND EXISTS (SELECT 1 FROM decomposition_attempts a
                           WHERE a.graph_id=d.id AND a.kind='blocker'
                             AND a.source_revision=d.planned_source_revision
                             AND a.reason_code=d.hold_code)
             ORDER BY d.id DESC LIMIT 1",
            [source_id],
            |r| {
                Ok(PlannerHold {
                    graph_id: r.get(0)?,
                    category: r.get(1)?,
                    summary: r.get(2)?,
                })
            },
        )
        .optional()?)
}

pub fn add_note(
    conn: &mut Connection,
    agent: &str,
    task_id: i64,
    body: &str,
    now: i64,
) -> Result<Option<i64>> {
    let tx = begin_immediate(conn)?;
    crate::agents::touch(&tx, agent, now)?;
    crate::sweep::sweep_on_write(&tx, now, SWEEP_LIMIT)?;
    let id = add_note_tx(&tx, agent, task_id, body, now)?;
    tx.commit()?;
    Ok(id)
}

/// Append one task note inside a caller-owned write transaction.
///
/// Capability-bound endpoint operations use this boundary after deriving their
/// task and agent in the same transaction. It contains only the durable note
/// write: lifecycle housekeeping remains with standalone task-update calls.
pub fn add_note_tx(
    tx: &Transaction<'_>,
    agent: &str,
    task_id: i64,
    body: &str,
    now: i64,
) -> Result<Option<i64>> {
    let exists: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM tasks WHERE id=?1)",
        params![task_id],
        |r| r.get(0),
    )?;
    if !exists {
        return Ok(None);
    }
    tx.execute(
        "INSERT INTO task_notes(task_id, ts, agent, body) VALUES (?1, ?2, ?3, ?4)",
        params![task_id, now, agent, body],
    )?;
    Ok(Some(tx.last_insert_rowid()))
}

fn notes_for(conn: &Connection, task_id: i64) -> Result<Vec<Note>> {
    let mut stmt = conn
        .prepare("SELECT id, ts, agent, body FROM task_notes WHERE task_id=?1 ORDER BY id ASC")?;
    let notes = stmt
        .query_map(params![task_id], |r| {
            Ok(Note {
                id: r.get(0)?,
                ts: r.get(1)?,
                agent: r.get(2)?,
                body: r.get(3)?,
            })
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(notes)
}

// ── tests ─────────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;

    fn open_tmp() -> (tempfile::TempDir, Connection) {
        let dir = tempfile::tempdir().unwrap();
        let c = crate::db::open(&dir.path().join("q.db")).unwrap();
        (dir, c)
    }

    /// Most lifecycle tests exercise work after the daemon has classified a
    /// task.  Keep that precondition explicit in one fixture wrapper; tests of
    /// classifier authority/absence call `super::create` directly.
    #[allow(clippy::too_many_arguments)]
    fn create(
        conn: &mut Connection,
        created_by: &str,
        title: &str,
        body: Option<&str>,
        priority: i64,
        labels: Option<&str>,
        refs: Option<&str>,
        depends_on: Option<&str>,
        review_pr: Option<i64>,
        now: i64,
    ) -> Result<i64> {
        let mut value = refs
            .and_then(|s| serde_json::from_str::<serde_json::Value>(s).ok())
            .unwrap_or_else(|| serde_json::json!({}));
        let map = value.as_object_mut().expect("test refs object");
        map.entry("cx_est").or_insert_with(|| serde_json::json!(3));
        map.entry("cx_size")
            .or_insert_with(|| serde_json::json!("M"));
        map.entry("cx_size_reason")
            .or_insert_with(|| serde_json::json!("bounded test classification rationale"));
        map.entry("cx_ready")
            .or_insert_with(|| serde_json::json!(true));
        map.entry("cx_not_ready_reason")
            .or_insert(serde_json::Value::Null);
        map.entry("cx_by")
            .or_insert_with(|| serde_json::json!("test:v2"));
        let refs = value.to_string();
        super::create(
            conn,
            created_by,
            title,
            body,
            priority,
            labels,
            Some(&refs),
            depends_on,
            review_pr,
            now,
        )
    }

    #[test]
    fn fail_worker_assignment_returns_applied_transition() {
        let (_dir, mut conn) = open_tmp();
        let task_id = create(
            &mut conn, "owner", "task", None, 0, None, None, None, None, 1_000,
        )
        .unwrap();
        claim(&mut conn, "worker", Some(task_id), &[], TTL, 1_000).unwrap();

        let outcome =
            fail_worker_assignment(&mut conn, "worker", task_id, "worker process exited", 1_001)
                .unwrap();

        let WorkerFailureOutcome::Applied(transition) = outcome else {
            panic!("live worker failure must apply AgentFailed");
        };
        assert_eq!(transition.task.status, "open");
        assert_eq!(transition.task.recovery_attempts, 1);
        assert_eq!(get(&conn, task_id).unwrap().unwrap(), transition.task);
    }

    /// `quorum kill` reaches a retained worker through this path. Demoting a
    /// queued replay must not strand its marker on an `in-review` task.
    #[test]
    fn fail_worker_assignment_clears_requested_merge_replay_on_demotion() {
        let (_dir, mut conn) = open_tmp();
        let task_id = create(
            &mut conn, "owner", "task", None, 0, None, None, None, None, 1_000,
        )
        .unwrap();
        conn.execute(
            "UPDATE tasks
             SET status='merging', refs='{\"pr\":7,\"daemon_merge_retry\":\"requested\"}'
             WHERE id=?1",
            params![task_id],
        )
        .unwrap();

        let outcome =
            fail_worker_assignment(&mut conn, "worker", task_id, "killed", 1_001).unwrap();

        let WorkerFailureOutcome::Applied(transition) = outcome else {
            panic!("a merging task must apply AgentFailed");
        };
        assert_eq!(transition.task.status, "in-review");
        let task = get(&conn, task_id).unwrap().unwrap();
        let refs: serde_json::Value = serde_json::from_str(task.refs.as_deref().unwrap()).unwrap();
        assert!(refs.get(MERGE_RETRY_REF).is_none());
        assert_eq!(refs["pr"], 7);
    }

    #[test]
    fn fail_worker_assignment_keeps_uncertain_merge_attempt_marker() {
        let (_dir, mut conn) = open_tmp();
        let task_id = create(
            &mut conn, "owner", "task", None, 0, None, None, None, None, 1_000,
        )
        .unwrap();
        conn.execute(
            "UPDATE tasks
             SET status='merging', refs='{\"pr\":7,\"daemon_merge_retry\":\"attempting\"}'
             WHERE id=?1",
            params![task_id],
        )
        .unwrap();

        fail_worker_assignment(&mut conn, "worker", task_id, "killed", 1_001).unwrap();

        let task = get(&conn, task_id).unwrap().unwrap();
        let refs: serde_json::Value = serde_json::from_str(task.refs.as_deref().unwrap()).unwrap();
        assert_eq!(refs[MERGE_RETRY_REF], MERGE_RETRY_ATTEMPTING);
    }

    #[test]
    fn fail_worker_assignment_reports_recovery_by_same_transaction_sweep() {
        let (_dir, mut conn) = open_tmp();
        let task_id = create(
            &mut conn, "owner", "task", None, 0, None, None, None, None, 1_000,
        )
        .unwrap();
        claim(&mut conn, "worker", Some(task_id), &[], TTL, 1_000).unwrap();
        conn.execute(
            "UPDATE claims SET expires_at=1001 WHERE target=?1 AND active=1",
            [lease_target(task_id)],
        )
        .unwrap();

        let outcome =
            fail_worker_assignment(&mut conn, "worker", task_id, "worker process exited", 1_001)
                .unwrap();

        assert!(matches!(
            outcome,
            WorkerFailureOutcome::AlreadyRecoveredBySweep
        ));
        let task = get(&conn, task_id).unwrap().unwrap();
        assert_eq!(task.status, "open");
        assert_eq!(task.assignee, None);
        assert_eq!(task.recovery_attempts, 1);
    }

    #[test]
    fn fail_worker_assignment_rejects_task_without_worker_state() {
        let (_dir, mut conn) = open_tmp();
        let task_id = create(
            &mut conn, "owner", "task", None, 0, None, None, None, None, 1_000,
        )
        .unwrap();

        let error =
            fail_worker_assignment(&mut conn, "worker", task_id, "worker process exited", 1_001)
                .unwrap_err();

        let QuorumError::Usage(message) = error else {
            panic!("open-task AgentFailed must be an invalid transition");
        };
        assert!(message.contains("invalid transition"), "{message}");
        let task = get(&conn, task_id).unwrap().unwrap();
        assert_eq!(task.status, "open");
        assert_eq!(task.recovery_attempts, 0);
    }

    #[test]
    fn merging_pr_refs_preserves_existing_classifier_provenance() {
        let (_dir, mut conn) = open_tmp();
        let task_id = create(
            &mut conn,
            "owner",
            "already classified",
            None,
            0,
            None,
            Some(r#"{"cx_est":2,"cx_by":"haiku-45:v1","cx_tags":["kind:chore"]}"#),
            None,
            None,
            1_000,
        )
        .unwrap();
        claim(&mut conn, "worker", Some(task_id), &[], TTL, 1_001).unwrap();
        apply_event(
            &mut conn,
            "worker",
            task_id,
            &Event::SignaledDone { pr: "42".into() },
            1_002,
        )
        .unwrap();

        let task = get(&conn, task_id).unwrap().unwrap();
        let refs: serde_json::Value = serde_json::from_str(task.refs.as_deref().unwrap()).unwrap();

        assert_eq!(refs["pr"], 42);
        assert_eq!(refs["cx_est"], 2);
        assert_eq!(refs["cx_by"], "haiku-45:v1");
        assert_eq!(refs["cx_tags"][0], "kind:chore");
    }

    fn late_worker_identity(c: &mut Connection, task_id: i64, agent: &str, pr: Option<i64>) {
        crate::journal::upsert(
            c,
            &crate::journal::JournalEntry {
                agent: agent.into(),
                role: "worker".into(),
                task_id: Some(task_id),
                session_id: "worker-run".into(),
                worktree: None,
                branch: None,
                phase: "working".into(),
                cost_tokens: 0,
                agent_state: None,
                cost_usd: 0.0,
                log_dir: None,
                pid: None,
                pr,
                rework_count: 0,
                provider: None,
                continuation_id: None,
                local_branch: None,
            },
        )
        .unwrap();
        crate::agent_runs::insert(c, task_id, agent, "worker", "model", "high", "codex", 1000)
            .unwrap();
    }

    fn late_reviewer_fixture(c: &mut Connection, r2: bool) -> (i64, i64) {
        let task_id = create(
            c,
            "owner",
            "late reviewer",
            None,
            0,
            None,
            None,
            None,
            None,
            1000,
        )
        .unwrap();
        claim(c, "worker", Some(task_id), &[], TTL, 1000).unwrap();
        apply_event(
            c,
            "worker",
            task_id,
            &Event::SignaledDone { pr: "42".into() },
            1001,
        )
        .unwrap();
        claim(c, "reviewer", Some(task_id), &[], TTL, 1002).unwrap();
        crate::journal::upsert(
            c,
            &crate::journal::JournalEntry {
                agent: "reviewer".into(),
                role: "reviewer".into(),
                task_id: Some(task_id),
                session_id: "review-run".into(),
                worktree: Some("/tmp/reviewer".into()),
                branch: None,
                phase: "reviewing".into(),
                cost_tokens: 0,
                agent_state: None,
                cost_usd: 0.0,
                log_dir: None,
                pid: None,
                pr: Some(42),
                rework_count: 0,
                provider: None,
                continuation_id: None,
                local_branch: None,
            },
        )
        .unwrap();
        if r2 {
            crate::agent_runs::insert_r2(c, task_id, "reviewer", "model", "high", "codex", 1002)
                .unwrap();
        } else {
            crate::agent_runs::insert(
                c, task_id, "reviewer", "reviewer", "model", "high", "codex", 1002,
            )
            .unwrap();
        }
        let mailbox_id = crate::mailbox::append(
            c,
            &crate::mailbox::MailboxRow {
                agent: "reviewer".into(),
                kind: crate::mailbox::MailboxKind::Done,
                task_id: Some(task_id),
                pr: Some(42),
                verdict: Some("approved".into()),
                feedback: None,
                note: None,
                to_agent: None,
                payload: Some(r#"{"blocking":0}"#.into()),
            },
        )
        .unwrap();
        (task_id, mailbox_id)
    }

    #[test]
    fn late_worker_completion_folds_and_consumes_atomically() {
        let (_d, mut c) = open_tmp();
        let task_id = create(
            &mut c,
            "owner",
            "late worker",
            None,
            0,
            None,
            None,
            None,
            None,
            1000,
        )
        .unwrap();
        claim(&mut c, "worker", Some(task_id), &[], TTL, 1000).unwrap();
        late_worker_identity(&mut c, task_id, "worker", None);
        let mailbox_id = crate::mailbox::append(
            &mut c,
            &crate::mailbox::MailboxRow {
                agent: "worker".into(),
                kind: crate::mailbox::MailboxKind::Done,
                task_id: Some(task_id),
                pr: None,
                verdict: None,
                feedback: None,
                note: None,
                to_agent: None,
                payload: None,
            },
        )
        .unwrap();
        assert!(recover_late_worker_completion(
            &mut c, mailbox_id, "worker", task_id, 42, None, 1001
        )
        .unwrap());
        assert_eq!(get(&c, task_id).unwrap().unwrap().status, "in-review");
        assert_eq!(crate::mailbox::poll_unconsumed(&c).unwrap().len(), 0);
        let events: i64 = c
            .query_row(
                "SELECT COUNT(*) FROM events WHERE subject=?1 AND kind='task_in_review'",
                [lease_target(task_id)],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(events, 1);
    }

    #[test]
    fn late_replacement_completion_preserves_pr_and_uses_rework_pushed() {
        let (_d, mut c) = open_tmp();
        let task_id = create(
            &mut c,
            "owner",
            "late rework",
            None,
            0,
            None,
            None,
            None,
            None,
            1000,
        )
        .unwrap();
        claim(&mut c, "original", Some(task_id), &[], TTL, 1000).unwrap();
        apply_event(
            &mut c,
            "original",
            task_id,
            &Event::SignaledDone { pr: "42".into() },
            1001,
        )
        .unwrap();
        claim(&mut c, "reviewer", Some(task_id), &[], TTL, 1002).unwrap();
        apply_event(&mut c, "reviewer", task_id, &Event::VerdictChanges, 1003).unwrap();
        c.execute(
            "UPDATE tasks SET assignee='replacement' WHERE id=?1",
            [task_id],
        )
        .unwrap();
        late_worker_identity(&mut c, task_id, "replacement", Some(42));
        let mailbox_id = crate::mailbox::append(
            &mut c,
            &crate::mailbox::MailboxRow {
                agent: "replacement".into(),
                kind: crate::mailbox::MailboxKind::Done,
                task_id: Some(task_id),
                pr: Some(42),
                verdict: None,
                feedback: None,
                note: None,
                to_agent: None,
                payload: None,
            },
        )
        .unwrap();
        assert!(recover_late_worker_completion(
            &mut c,
            mailbox_id,
            "replacement",
            task_id,
            42,
            None,
            1004
        )
        .unwrap());
        let task = get(&c, task_id).unwrap().unwrap();
        assert_eq!(task.status, "in-review");
        assert_eq!(extract_pr_number(&task.refs), Some(42));
        assert_eq!(task.author.as_deref(), Some("original"));
    }

    #[test]
    fn late_r1_approval_persists_once_without_merging() {
        let (_d, mut c) = open_tmp();
        let (task_id, mailbox_id) = late_reviewer_fixture(&mut c, false);
        assert!(recover_late_reviewer_verdict(
            &mut c,
            mailbox_id,
            "reviewer",
            task_id,
            42,
            LateReviewerVerdict::Approved,
            0,
            "head",
            None,
            1003
        )
        .unwrap());
        assert_eq!(get(&c, task_id).unwrap().unwrap().status, "in-review");
        assert_eq!(crate::approvals::get_for_pr(&c, 42).unwrap().len(), 1);
        assert!(crate::approvals::get(&c, 42, "r1").unwrap().is_some());
        assert_eq!(crate::mailbox::poll_unconsumed(&c).unwrap().len(), 0);
    }

    #[test]
    fn late_r2_requires_matching_distinct_r1_then_enters_merging() {
        let (_d, mut c) = open_tmp();
        let (task_id, mailbox_id) = late_reviewer_fixture(&mut c, true);
        crate::approvals::record(
            &mut c,
            &crate::approvals::Approval {
                pr_number: 42,
                review_role: "r1".into(),
                task_id,
                author: "worker".into(),
                reviewer: "r1".into(),
                verdict: "approved".into(),
                blocking_count: 0,
                approved_head_sha: "head".into(),
            },
        )
        .unwrap();
        assert!(recover_late_reviewer_verdict(
            &mut c,
            mailbox_id,
            "reviewer",
            task_id,
            42,
            LateReviewerVerdict::Approved,
            0,
            "head",
            None,
            1003
        )
        .unwrap());
        assert_eq!(get(&c, task_id).unwrap().unwrap().status, "merging");
        assert_eq!(crate::approvals::get_for_pr(&c, 42).unwrap().len(), 2);
        let events: i64 = c
            .query_row(
                "SELECT COUNT(*) FROM events WHERE subject=?1 AND kind='task_merging'",
                [lease_target(task_id)],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(events, 1);
    }

    #[test]
    fn late_r2_rejects_missing_or_stale_r1_without_mutation() {
        let (_d, mut c) = open_tmp();
        let (task_id, mailbox_id) = late_reviewer_fixture(&mut c, true);
        assert!(!recover_late_reviewer_verdict(
            &mut c,
            mailbox_id,
            "reviewer",
            task_id,
            42,
            LateReviewerVerdict::Approved,
            0,
            "head",
            None,
            1003,
        )
        .unwrap());
        crate::approvals::record(
            &mut c,
            &crate::approvals::Approval {
                pr_number: 42,
                review_role: "r1".into(),
                task_id,
                author: "worker".into(),
                reviewer: "r1".into(),
                verdict: "approved".into(),
                blocking_count: 0,
                approved_head_sha: "old-head".into(),
            },
        )
        .unwrap();
        assert!(!recover_late_reviewer_verdict(
            &mut c,
            mailbox_id,
            "reviewer",
            task_id,
            42,
            LateReviewerVerdict::Approved,
            0,
            "head",
            None,
            1003,
        )
        .unwrap());
        assert_eq!(get(&c, task_id).unwrap().unwrap().status, "in-review");
        assert_eq!(crate::mailbox::poll_unconsumed(&c).unwrap().len(), 1);
    }

    #[test]
    fn late_r1_and_r2_changes_enter_rework_and_clear_approvals() {
        for r2 in [false, true] {
            let (_d, mut c) = open_tmp();
            let (task_id, mailbox_id) = late_reviewer_fixture(&mut c, r2);
            c.execute(
                "UPDATE mailbox SET verdict='changes', payload='{\"blocking\":1}' WHERE id=?1",
                [mailbox_id],
            )
            .unwrap();
            crate::approvals::record(
                &mut c,
                &crate::approvals::Approval {
                    pr_number: 42,
                    review_role: "r1".into(),
                    task_id,
                    author: "worker".into(),
                    reviewer: "prior-r1".into(),
                    verdict: "approved".into(),
                    blocking_count: 0,
                    approved_head_sha: "head".into(),
                },
            )
            .unwrap();
            assert!(recover_late_reviewer_verdict(
                &mut c,
                mailbox_id,
                "reviewer",
                task_id,
                42,
                LateReviewerVerdict::Changes,
                1,
                "",
                Some("fix the blocking finding"),
                1003,
            )
            .unwrap());
            let task = get(&c, task_id).unwrap().unwrap();
            assert_eq!(task.status, "rework");
            let refs: serde_json::Value =
                serde_json::from_str(task.refs.as_deref().unwrap()).unwrap();
            assert_eq!(refs[PARKED_REWORK_RETRY_REF], true);
            assert_eq!(refs["remediation_feedback"], "fix the blocking finding");
            assert!(crate::approvals::get_for_pr(&c, 42).unwrap().is_empty());
            assert_eq!(crate::mailbox::poll_unconsumed(&c).unwrap().len(), 0);
        }
    }

    #[test]
    fn late_changes_finishes_feedback_handoff_after_transition_already_committed() {
        let (_d, mut c) = open_tmp();
        let (task_id, mailbox_id) = late_reviewer_fixture(&mut c, false);
        c.execute(
            "UPDATE mailbox SET verdict='changes', payload='{\"blocking\":1}' WHERE id=?1",
            [mailbox_id],
        )
        .unwrap();
        apply_event(&mut c, "reviewer", task_id, &Event::VerdictChanges, 1002).unwrap();

        assert!(recover_late_reviewer_verdict(
            &mut c,
            mailbox_id,
            "reviewer",
            task_id,
            42,
            LateReviewerVerdict::Changes,
            1,
            "",
            Some("resume the exact sticky worker"),
            1003,
        )
        .unwrap());

        let task = get(&c, task_id).unwrap().unwrap();
        assert_eq!(task.status, "rework");
        let refs: serde_json::Value = serde_json::from_str(task.refs.as_deref().unwrap()).unwrap();
        assert_eq!(
            refs["remediation_feedback"],
            "resume the exact sticky worker"
        );
        assert!(refs.get(PARKED_REWORK_RETRY_REF).is_none());
        assert_eq!(crate::mailbox::poll_unconsumed(&c).unwrap().len(), 0);
    }

    #[test]
    fn late_reviewer_rejects_missing_journal_and_rolls_back_on_consume_failure() {
        let (_d, mut c) = open_tmp();
        let (task_id, mailbox_id) = late_reviewer_fixture(&mut c, false);
        c.execute("DELETE FROM journal WHERE agent='reviewer'", [])
            .unwrap();
        assert!(!recover_late_reviewer_verdict(
            &mut c,
            mailbox_id,
            "reviewer",
            task_id,
            42,
            LateReviewerVerdict::Approved,
            0,
            "head",
            None,
            1003
        )
        .unwrap());
        c.execute("INSERT INTO journal(agent,role,task_id,session_id,phase,cost_tokens,cost_usd,pr,rework_count,updated_at) VALUES ('reviewer','reviewer',?1,'run','reviewing',0,0,42,0,1000)", [task_id]).unwrap();
        c.execute_batch("CREATE TRIGGER reject_late_consume BEFORE UPDATE OF consumed_at ON mailbox BEGIN SELECT RAISE(ABORT, 'consume failed'); END;").unwrap();
        assert!(recover_late_reviewer_verdict(
            &mut c,
            mailbox_id,
            "reviewer",
            task_id,
            42,
            LateReviewerVerdict::Approved,
            0,
            "head",
            None,
            1003
        )
        .is_err());
        assert!(crate::approvals::get(&c, 42, "r1").unwrap().is_none());
        assert_eq!(get(&c, task_id).unwrap().unwrap().status, "in-review");
    }

    const TTL: i64 = 3600;

    fn release(conn: &mut Connection, agent: &str, id: i64, now: i64) -> Result<Task> {
        update(
            conn,
            agent,
            id,
            &TaskUpdate {
                status: Some("open"),
                ..Default::default()
            },
            now,
        )
    }

    fn cancel(conn: &mut Connection, agent: &str, id: i64, now: i64) -> Result<Task> {
        update(
            conn,
            agent,
            id,
            &TaskUpdate {
                status: Some("cancelled"),
                ..Default::default()
            },
            now,
        )
    }

    fn has_live_lease(c: &Connection, id: i64, now: i64) -> bool {
        c.query_row(
            "SELECT count(*) FROM claims WHERE target=?1 AND active=1 AND expires_at > ?2",
            params![lease_target(id), now],
            |r| r.get::<_, i64>(0),
        )
        .unwrap()
            > 0
    }

    // ── basic claim lifecycle ────────────────────────────────────────────────

    #[test]
    fn create_then_claim_sets_working_and_author() {
        let (_d, mut c) = open_tmp();
        let id = create(
            &mut c, "boss", "fix bug", None, 0, None, None, None, None, 1000,
        )
        .unwrap();
        let t = claim(&mut c, "A", Some(id), &[], TTL, 1000)
            .unwrap()
            .unwrap();
        assert_eq!(t.status, "working");
        assert_eq!(t.assignee.as_deref(), Some("A"));
        assert_eq!(t.author.as_deref(), Some("A"));
        assert!(has_live_lease(&c, id, 1000));
    }

    #[test]
    fn second_claim_of_same_task_is_none() {
        let (_d, mut c) = open_tmp();
        let id = create(&mut c, "boss", "x", None, 0, None, None, None, None, 1000).unwrap();
        assert!(claim(&mut c, "A", Some(id), &[], TTL, 1000)
            .unwrap()
            .is_some());
        assert!(claim(&mut c, "B", Some(id), &[], TTL, 1000)
            .unwrap()
            .is_none());
    }

    #[test]
    fn claim_without_id_picks_highest_priority() {
        let (_d, mut c) = open_tmp();
        create(&mut c, "boss", "low", None, 1, None, None, None, None, 1000).unwrap();
        create(
            &mut c, "boss", "high", None, 9, None, None, None, None, 1000,
        )
        .unwrap();
        let t = claim(&mut c, "A", None, &[], TTL, 1000).unwrap().unwrap();
        assert_eq!(t.title, "high");
    }

    #[test]
    fn claim_nothing_open_is_none() {
        let (_d, mut c) = open_tmp();
        assert!(claim(&mut c, "A", None, &[], TTL, 1000).unwrap().is_none());
    }

    // ── match-label ─────────────────────────────────────────────────────────

    #[test]
    fn match_label_filters_to_matching_task() {
        let (_d, mut c) = open_tmp();
        create(
            &mut c,
            "boss",
            "high-no-label",
            None,
            9,
            Some(r#"["tier:opus-46"]"#),
            None,
            None,
            None,
            1000,
        )
        .unwrap();
        let want = create(
            &mut c,
            "boss",
            "low-with-label",
            None,
            1,
            Some(r#"["tier:opus-47","lang:rust"]"#),
            None,
            None,
            None,
            1000,
        )
        .unwrap();
        let t = claim(&mut c, "A", None, &["tier:opus-47"], TTL, 1000)
            .unwrap()
            .unwrap();
        assert_eq!(t.id, want);
    }

    #[test]
    fn match_label_no_match_is_none() {
        let (_d, mut c) = open_tmp();
        create(
            &mut c,
            "boss",
            "rust",
            None,
            5,
            Some(r#"["lang:rust"]"#),
            None,
            None,
            None,
            1000,
        )
        .unwrap();
        assert!(claim(&mut c, "A", None, &["lang:python"], TTL, 1000)
            .unwrap()
            .is_none());
    }

    #[test]
    fn match_label_is_and_across_repeats() {
        let (_d, mut c) = open_tmp();
        create(
            &mut c,
            "boss",
            "rust-only",
            None,
            9,
            Some(r#"["lang:rust"]"#),
            None,
            None,
            None,
            1000,
        )
        .unwrap();
        create(
            &mut c,
            "boss",
            "tier-only",
            None,
            9,
            Some(r#"["tier:opus-47"]"#),
            None,
            None,
            None,
            1000,
        )
        .unwrap();
        let want = create(
            &mut c,
            "boss",
            "rust-and-tier",
            None,
            5,
            Some(r#"["lang:rust","tier:opus-47"]"#),
            None,
            None,
            None,
            1000,
        )
        .unwrap();
        let t = claim(&mut c, "A", None, &["lang:rust", "tier:opus-47"], TTL, 1000)
            .unwrap()
            .unwrap();
        assert_eq!(t.id, want);
    }

    // ── reviewer attach ─────────────────────────────────────────────────────

    #[test]
    fn reviewer_attach_on_in_review_task() {
        let (_d, mut c) = open_tmp();
        let id = create(&mut c, "boss", "t", None, 0, None, None, None, None, 1000).unwrap();
        claim(&mut c, "author", Some(id), &[], TTL, 1000).unwrap();
        apply_event(
            &mut c,
            "author",
            id,
            &Event::SignaledDone {
                pr: "42".to_string(),
            },
            1001,
        )
        .unwrap();
        let t = claim(&mut c, "reviewer", Some(id), &[], TTL, 1002)
            .unwrap()
            .unwrap();
        assert_eq!(t.status, "in-review");
        assert_eq!(t.reviewer.as_deref(), Some("reviewer"));
        assert_eq!(t.author.as_deref(), Some("author"));
    }

    #[test]
    fn self_review_blocked() {
        let (_d, mut c) = open_tmp();
        let id = create(&mut c, "boss", "t", None, 0, None, None, None, None, 1000).unwrap();
        claim(&mut c, "author", Some(id), &[], TTL, 1000).unwrap();
        apply_event(
            &mut c,
            "author",
            id,
            &Event::SignaledDone {
                pr: "42".to_string(),
            },
            1001,
        )
        .unwrap();
        assert!(
            claim(&mut c, "author", Some(id), &[], TTL, 1002)
                .unwrap()
                .is_none(),
            "author must not be able to review their own task"
        );
    }

    #[test]
    fn reviewer_attach_via_auto_pick() {
        let (_d, mut c) = open_tmp();
        let id = create(&mut c, "boss", "t", None, 5, None, None, None, None, 1000).unwrap();
        claim(&mut c, "author", Some(id), &[], TTL, 1000).unwrap();
        apply_event(
            &mut c,
            "author",
            id,
            &Event::SignaledDone {
                pr: "42".to_string(),
            },
            1001,
        )
        .unwrap();
        let t = claim(&mut c, "reviewer", None, &[], TTL, 1002)
            .unwrap()
            .unwrap();
        assert_eq!(t.id, id);
        assert_eq!(t.status, "in-review");
        assert_eq!(t.reviewer.as_deref(), Some("reviewer"));
    }

    // ── apply_event lifecycle ───────────────────────────────────────────────

    #[test]
    fn apply_event_signaled_done_transitions_to_in_review() {
        let (_d, mut c) = open_tmp();
        let id = create(&mut c, "boss", "t", None, 0, None, None, None, None, 1000).unwrap();
        claim(&mut c, "A", Some(id), &[], TTL, 1000).unwrap();
        let r = apply_event(
            &mut c,
            "A",
            id,
            &Event::SignaledDone {
                pr: "99".to_string(),
            },
            1001,
        )
        .unwrap();
        assert_eq!(r.task.status, "in-review");
        assert!(r.effects.contains(&Effect::SpawnReviewer));
        let refs: serde_json::Value =
            serde_json::from_str(r.task.refs.as_deref().unwrap()).unwrap();
        assert_eq!(refs["pr"], 99);
    }

    #[test]
    fn apply_event_verdict_approve_to_merging() {
        let (_d, mut c) = open_tmp();
        let id = create(&mut c, "boss", "t", None, 0, None, None, None, None, 1000).unwrap();
        claim(&mut c, "A", Some(id), &[], TTL, 1000).unwrap();
        apply_event(
            &mut c,
            "A",
            id,
            &Event::SignaledDone {
                pr: "99".to_string(),
            },
            1001,
        )
        .unwrap();
        claim(&mut c, "R", Some(id), &[], TTL, 1002).unwrap();
        let r = apply_event(&mut c, "R", id, &Event::VerdictApprove, 1003).unwrap();
        assert_eq!(r.task.status, "merging");
        assert!(r
            .effects
            .iter()
            .any(|e| matches!(e, Effect::MergePr { .. })));
    }

    #[test]
    fn apply_event_verdict_changes_to_rework() {
        let (_d, mut c) = open_tmp();
        let id = create(&mut c, "boss", "t", None, 0, None, None, None, None, 1000).unwrap();
        claim(&mut c, "A", Some(id), &[], TTL, 1000).unwrap();
        apply_event(
            &mut c,
            "A",
            id,
            &Event::SignaledDone {
                pr: "99".to_string(),
            },
            1001,
        )
        .unwrap();
        claim(&mut c, "R", Some(id), &[], TTL, 1002).unwrap();
        let r = apply_event(&mut c, "R", id, &Event::VerdictChanges, 1003).unwrap();
        assert_eq!(r.task.status, "rework");
        assert_eq!(r.task.rework_round, 1);
        assert!(r.effects.contains(&Effect::IncrementReworkRound));
        assert!(r.effects.contains(&Effect::ResumeWorker));
    }

    #[test]
    fn actionable_rework_event_persists_exact_turn_atomically() {
        let (_d, mut c) = open_tmp();
        let id = create(&mut c, "boss", "t", None, 0, None, None, None, None, 1000).unwrap();
        claim(&mut c, "A", Some(id), &[], TTL, 1000).unwrap();
        apply_event(
            &mut c,
            "A",
            id,
            &Event::SignaledDone { pr: "99".into() },
            1001,
        )
        .unwrap();
        claim(&mut c, "R", Some(id), &[], TTL, 1002).unwrap();
        let feedback = "Preserve the published head; merge main and never rebase.";
        let result =
            apply_actionable_rework_event(&mut c, "R", id, &Event::VerdictChanges, feedback, 1003)
                .unwrap();

        assert_eq!(result.task.status, "rework");
        let refs: serde_json::Value =
            serde_json::from_str(result.task.refs.as_deref().unwrap()).unwrap();
        assert_eq!(refs["remediation_feedback"], feedback);
        assert!(c
            .query_row(
                "SELECT 1 FROM claims WHERE target=?1 AND active=1",
                [lease_target(id)],
                |_| Ok(()),
            )
            .optional()
            .unwrap()
            .is_none());
    }

    #[test]
    fn stale_reviewer_failure_after_verdict_changes_is_atomic_noop() {
        let (_d, mut c) = open_tmp();
        let id = create(&mut c, "boss", "t", None, 0, None, None, None, None, 1000).unwrap();
        claim(&mut c, "author", Some(id), &[], TTL, 1000).unwrap();
        apply_event(
            &mut c,
            "author",
            id,
            &Event::SignaledDone {
                pr: "99".to_string(),
            },
            1001,
        )
        .unwrap();
        claim(&mut c, "reviewer", Some(id), &[], TTL, 1002).unwrap();
        apply_event(&mut c, "reviewer", id, &Event::VerdictChanges, 1003).unwrap();
        claim_remediation_rework(&mut c, "remediation", id, TTL, 1004)
            .unwrap()
            .unwrap();

        let lease_before: (String, i64) = c
            .query_row(
                "SELECT holder, expires_at FROM claims WHERE target=?1 AND active=1",
                [lease_target(id)],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        let errors_before: i64 = c
            .query_row("SELECT COUNT(*) FROM errors", [], |row| row.get(0))
            .unwrap();

        let result =
            fail_reviewer_if_owner(&mut c, "reviewer", id, "reviewer exited", 1005).unwrap();
        assert!(result.is_none());

        let task = get(&c, id).unwrap().unwrap();
        assert_eq!(task.status, "rework");
        assert_eq!(task.assignee.as_deref(), Some("remediation"));
        let lease_after: (String, i64) = c
            .query_row(
                "SELECT holder, expires_at FROM claims WHERE target=?1 AND active=1",
                [lease_target(id)],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!(lease_after, lease_before);
        let errors_after: i64 = c
            .query_row("SELECT COUNT(*) FROM errors", [], |row| row.get(0))
            .unwrap();
        assert_eq!(errors_after, errors_before);

        let pushed = apply_event(&mut c, "remediation", id, &Event::ReworkPushed, 1006).unwrap();
        assert_eq!(pushed.task.status, "in-review");
    }

    #[test]
    fn current_reviewer_failure_still_triggers_recovery() {
        let (_d, mut c) = open_tmp();
        let id = create(&mut c, "boss", "t", None, 0, None, None, None, None, 1000).unwrap();
        claim(&mut c, "author", Some(id), &[], TTL, 1000).unwrap();
        apply_event(
            &mut c,
            "author",
            id,
            &Event::SignaledDone {
                pr: "99".to_string(),
            },
            1001,
        )
        .unwrap();
        claim(&mut c, "reviewer", Some(id), &[], TTL, 1002).unwrap();

        let result = fail_reviewer_if_owner(&mut c, "reviewer", id, "reviewer process died", 1003)
            .unwrap()
            .expect("current reviewer failure must apply");
        assert_eq!(result.task.status, "in-review");
        assert!(result.effects.contains(&Effect::SpawnReviewer));
        assert!(result.task.reviewer.is_none());
        assert!(result.task.assignee.is_none());
    }

    #[test]
    fn reviewer_failure_preserves_verdict_submitted_after_mailbox_snapshot() {
        let (_d, mut c) = open_tmp();
        let id = create(&mut c, "boss", "t", None, 0, None, None, None, None, 1000).unwrap();
        claim(&mut c, "author", Some(id), &[], TTL, 1000).unwrap();
        apply_event(
            &mut c,
            "author",
            id,
            &Event::SignaledDone {
                pr: "99".to_string(),
            },
            1001,
        )
        .unwrap();
        claim(&mut c, "reviewer", Some(id), &[], TTL, 1002).unwrap();

        assert!(crate::mailbox::poll_unconsumed(&c).unwrap().is_empty());
        let mailbox_id = crate::mailbox::append(
            &mut c,
            &crate::mailbox::MailboxRow {
                agent: "reviewer".into(),
                kind: crate::mailbox::MailboxKind::Done,
                task_id: Some(id),
                pr: Some(99),
                verdict: Some("changes".into()),
                feedback: Some("fix it".into()),
                note: None,
                to_agent: None,
                payload: Some(r#"{"blocking":1}"#.into()),
            },
        )
        .unwrap();

        assert!(
            fail_reviewer_if_owner(&mut c, "reviewer", id, "reviewer process died", 1003)
                .unwrap()
                .is_none(),
            "the post-snapshot durable verdict must suppress AgentFailed"
        );
        let task = get(&c, id).unwrap().unwrap();
        assert_eq!(task.status, "in-review");
        assert_eq!(task.reviewer.as_deref(), Some("reviewer"));
        assert!(crate::mailbox::has_unconsumed(
            &c,
            "reviewer",
            crate::mailbox::MailboxKind::Done,
            id,
        )
        .unwrap());
        let consumed: Option<i64> = c
            .query_row(
                "SELECT consumed_at FROM mailbox WHERE id=?1",
                [mailbox_id],
                |row| row.get(0),
            )
            .unwrap();
        assert!(consumed.is_none());
    }

    fn dead_turn_retry() -> PendingTurn {
        PendingTurn {
            provider: "codex".into(),
            model: "gpt-5.6-codex".into(),
            effort: "high".into(),
            prompt: "finish the active turn".into(),
            turn_kind: "initial".into(),
            continuation_id: Some("thread-live".into()),
            requested: false,
        }
    }

    fn worker_reacts(c: &mut Connection, task_id: i64, state: &str) {
        late_worker_identity(c, task_id, "worker", None);
        c.execute(
            "UPDATE journal SET agent_state=?1
             WHERE agent='worker' AND role='worker' AND task_id=?2",
            params![state, task_id],
        )
        .unwrap();
    }

    fn append_worker_reaction(c: &mut Connection, task_id: i64, state: &str) -> i64 {
        crate::mailbox::append(
            c,
            &crate::mailbox::MailboxRow {
                agent: "worker".into(),
                kind: crate::mailbox::MailboxKind::TaskUpdate,
                task_id: Some(task_id),
                pr: None,
                verdict: None,
                feedback: None,
                note: Some(state.into()),
                to_agent: None,
                payload: None,
            },
        )
        .unwrap()
    }

    #[test]
    fn dead_turn_runner_failed_reaction_uses_agent_failed_not_provider_block() {
        let (_d, mut c) = open_tmp();
        let id = create(
            &mut c,
            "boss",
            "t",
            None,
            0,
            None,
            Some(r#"{"branch":"daemon/worker-t1"}"#),
            None,
            None,
            1000,
        )
        .unwrap();
        claim(&mut c, "worker", Some(id), &[], TTL, 1000).unwrap();
        worker_reacts(&mut c, id, "failed");
        c.execute(
            "UPDATE tasks SET recovery_attempts=?1 WHERE id=?2",
            params![MAX_RECOVERY_ATTEMPTS, id],
        )
        .unwrap();

        let disposition = dispose_dead_turn_runner(
            &mut c,
            id,
            "worker",
            &ProviderBlock {
                provider: "codex".into(),
                reason: "process exited".into(),
            },
            &dead_turn_retry(),
            None,
            1001,
        )
        .unwrap();

        assert!(matches!(
            disposition,
            DeadTurnRunnerDisposition::AgentFailed(_)
        ));
        let task = get(&c, id).unwrap().unwrap();
        assert_eq!(task.status, "failed");
        let refs: serde_json::Value = serde_json::from_str(task.refs.as_deref().unwrap()).unwrap();
        assert!(refs.get(runner_state::PROVIDER_BLOCK_REF).is_none());
    }

    fn persistent_worker_task(c: &mut Connection) -> i64 {
        let id = create(
            c,
            "boss",
            "t",
            None,
            0,
            None,
            Some(r#"{"branch":"daemon/worker-t1"}"#),
            None,
            None,
            1000,
        )
        .unwrap();
        claim(c, "worker", Some(id), &[], TTL, 1000).unwrap();
        id
    }

    #[test]
    fn persistent_worker_reaction_parks_like_dead_turn_runner() {
        for (state, durable) in [
            ("blocked", false),
            ("needs-info", false),
            ("needs-info", true),
            // A live persistent worker stays alive after `failed`; parking it
            // keeps the idle reaper from respawning on the unchanged contract.
            ("failed", false),
            ("failed", true),
        ] {
            let (_d, mut c) = open_tmp();
            let id = persistent_worker_task(&mut c);
            if durable {
                // Committed after the daemon's mailbox snapshot: not yet
                // projected into the journal.
                late_worker_identity(&mut c, id, "worker", None);
                append_worker_reaction(&mut c, id, state);
            } else {
                worker_reacts(&mut c, id, state);
            }
            let attempts_before = get(&c, id).unwrap().unwrap().recovery_attempts;

            let disposition = park_persistent_worker_reaction(&mut c, id, "worker", 1001).unwrap();

            assert_eq!(
                disposition,
                PersistentReactionDisposition::Parked,
                "{state}"
            );
            let task = get(&c, id).unwrap().unwrap();
            assert_eq!(task.status, "failed");
            assert!(task.assignee.is_none());
            assert_eq!(
                task.recovery_attempts, attempts_before,
                "a park is not an AgentFailed recovery attempt"
            );
            let refs: serde_json::Value =
                serde_json::from_str(task.refs.as_deref().unwrap()).unwrap();
            assert_eq!(refs[PARKED_REASON_REF], state);
            assert_eq!(refs[PARKED_RESUME_STATUS_REF], "working");
            let parked_events: i64 = c
                .query_row(
                    "SELECT COUNT(*) FROM events WHERE kind='task_parked'",
                    [],
                    |row| row.get(0),
                )
                .unwrap();
            assert_eq!(parked_events, 1);
            let unconsumed: i64 = c
                .query_row(
                    "SELECT COUNT(*) FROM mailbox
                     WHERE kind='task_update' AND task_id=?1 AND consumed_at IS NULL",
                    [id],
                    |row| row.get(0),
                )
                .unwrap();
            assert_eq!(unconsumed, 0, "reactions are consumed with the park");
        }
    }

    #[test]
    fn persistent_worker_without_parkable_reaction_is_untouched() {
        for state in [None, Some("note")] {
            let (_d, mut c) = open_tmp();
            let id = persistent_worker_task(&mut c);
            if let Some(state) = state {
                worker_reacts(&mut c, id, state);
            }
            let disposition = park_persistent_worker_reaction(&mut c, id, "worker", 1001).unwrap();
            assert_eq!(disposition, PersistentReactionDisposition::NotParked);
            let task = get(&c, id).unwrap().unwrap();
            assert_eq!(task.status, "working", "{state:?}");
            assert_eq!(task.assignee.as_deref(), Some("worker"));
        }
    }

    #[test]
    fn persistent_worker_pending_delivery_outranks_reaction() {
        for state in ["blocked", "needs-info", "failed"] {
            persistent_worker_pending_delivery_outranks(state);
        }
    }

    fn persistent_worker_pending_delivery_outranks(state: &str) {
        let (_d, mut c) = open_tmp();
        let id = persistent_worker_task(&mut c);
        worker_reacts(&mut c, id, state);
        crate::mailbox::append(
            &mut c,
            &crate::mailbox::MailboxRow {
                agent: "worker".into(),
                kind: crate::mailbox::MailboxKind::Done,
                task_id: Some(id),
                pr: Some(7),
                verdict: None,
                feedback: None,
                note: None,
                to_agent: None,
                payload: None,
            },
        )
        .unwrap();
        let disposition = park_persistent_worker_reaction(&mut c, id, "worker", 1001).unwrap();
        assert_eq!(
            disposition,
            PersistentReactionDisposition::NotParked,
            "{state}"
        );
        assert_eq!(get(&c, id).unwrap().unwrap().status, "working", "{state}");
    }

    #[test]
    fn persistent_park_reactions_are_exactly_the_terminal_reactions() {
        for state in ["blocked", "needs-info", "failed"] {
            assert!(is_persistent_park_reaction(state), "{state}");
        }
        for state in ["note", "", "done", "NEEDS-INFO"] {
            assert!(!is_persistent_park_reaction(state), "{state}");
        }
    }

    #[test]
    fn persistent_worker_reaction_from_non_owner_is_ignored() {
        let (_d, mut c) = open_tmp();
        let id = persistent_worker_task(&mut c);
        worker_reacts(&mut c, id, "blocked");
        let disposition = park_persistent_worker_reaction(&mut c, id, "intruder", 1001).unwrap();
        assert_eq!(disposition, PersistentReactionDisposition::NotParked);
        assert_eq!(get(&c, id).unwrap().unwrap().status, "working");
    }

    #[test]
    fn validate_react_reason_requires_bounded_text_for_blocked_and_needs_info() {
        for state in ["blocked", "needs-info"] {
            assert_eq!(
                validate_react_reason(state, None).unwrap_err().exit_code(),
                2
            );
            assert_eq!(
                validate_react_reason(state, Some("  \n"))
                    .unwrap_err()
                    .exit_code(),
                2
            );
            let too_big = "x".repeat(REACT_REASON_MAX_BYTES + 1);
            assert_eq!(
                validate_react_reason(state, Some(&too_big))
                    .unwrap_err()
                    .exit_code(),
                2
            );
            assert!(validate_react_reason(state, Some("a\0b")).is_err());
            assert_eq!(
                validate_react_reason(state, Some(" why \n")).unwrap(),
                Some("why".to_string())
            );
        }
        assert_eq!(validate_react_reason("failed", None).unwrap(), None);
        assert_eq!(validate_react_reason("note", None).unwrap(), None);
    }

    #[test]
    fn dead_turn_runner_park_persists_reaction_reason_in_note_alert_and_event() {
        for state in ["blocked", "needs-info"] {
            let (_d, mut c) = open_tmp();
            let id = create(
                &mut c,
                "boss",
                "t",
                None,
                0,
                None,
                Some(r#"{"branch":"daemon/worker-t1"}"#),
                None,
                None,
                1000,
            )
            .unwrap();
            claim(&mut c, "worker", Some(id), &[], TTL, 1000).unwrap();
            let question = format!(
                "QUESTION-{state}: which schema should {}?",
                "x".repeat(2000)
            );
            crate::mailbox::append(
                &mut c,
                &crate::mailbox::MailboxRow {
                    agent: "worker".into(),
                    kind: crate::mailbox::MailboxKind::TaskUpdate,
                    task_id: Some(id),
                    pr: None,
                    verdict: None,
                    feedback: Some(question.clone()),
                    note: Some(state.into()),
                    to_agent: None,
                    payload: None,
                },
            )
            .unwrap();
            // Phase 2 consumed the row and projected only the state.
            worker_reacts(&mut c, id, state);
            c.execute("UPDATE mailbox SET consumed_at=1000", [])
                .unwrap();

            let disposition = dispose_dead_turn_runner(
                &mut c,
                id,
                "worker",
                &ProviderBlock {
                    provider: "codex".into(),
                    reason: "process exited".into(),
                },
                &dead_turn_retry(),
                None,
                1001,
            )
            .unwrap();
            assert_eq!(disposition, DeadTurnRunnerDisposition::ReactionParked);

            let note: String = c
                .query_row(
                    "SELECT body FROM task_notes WHERE task_id=?1 AND body LIKE 'parked:%'",
                    [id],
                    |r| r.get(0),
                )
                .unwrap();
            assert_eq!(
                note,
                format!("parked: {state}\n\nworker worker reason:\n{question}")
            );
            let alert: String = c
                .query_row(
                    "SELECT body FROM messages WHERE kind='alert' AND refs=?1",
                    [format!("task:{id}")],
                    |r| r.get(0),
                )
                .unwrap();
            assert!(alert.contains(&format!("QUESTION-{state}")), "{alert}");
            assert!(
                alert.len() < 700,
                "alert excerpt must be bounded: {}",
                alert.len()
            );
            let event: String = c
                .query_row(
                    "SELECT body FROM events WHERE kind='task_parked' AND subject=?1",
                    [lease_target(id)],
                    |r| r.get(0),
                )
                .unwrap();
            assert!(
                event.starts_with(&format!("{state}: QUESTION-{state}")),
                "{event}"
            );
            assert!(event.chars().count() < 400);
        }
    }

    #[test]
    fn dead_turn_runner_park_ignores_a_reason_from_a_different_reaction_state() {
        let (_d, mut c) = open_tmp();
        let id = create(
            &mut c,
            "boss",
            "t",
            None,
            0,
            None,
            Some(r#"{"branch":"daemon/worker-t1"}"#),
            None,
            None,
            1000,
        )
        .unwrap();
        claim(&mut c, "worker", Some(id), &[], TTL, 1000).unwrap();
        crate::mailbox::append(
            &mut c,
            &crate::mailbox::MailboxRow {
                agent: "worker".into(),
                kind: crate::mailbox::MailboxKind::TaskUpdate,
                task_id: Some(id),
                pr: None,
                verdict: None,
                feedback: Some("STALE needs-info question".into()),
                note: Some("needs-info".into()),
                to_agent: None,
                payload: None,
            },
        )
        .unwrap();
        append_worker_reaction(&mut c, id, "blocked");
        let disposition = dispose_dead_turn_runner(
            &mut c,
            id,
            "worker",
            &ProviderBlock {
                provider: "codex".into(),
                reason: "process exited".into(),
            },
            &dead_turn_retry(),
            None,
            1001,
        )
        .unwrap();
        assert_eq!(disposition, DeadTurnRunnerDisposition::ReactionParked);
        let note: String = c
            .query_row(
                "SELECT body FROM task_notes WHERE body LIKE 'parked:%'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(note, "parked: blocked");
    }

    fn runner_blocked_task(c: &mut Connection) -> i64 {
        let id = create(
            c,
            "boss",
            "t",
            None,
            0,
            None,
            Some(r#"{"branch":"daemon/worker-t1"}"#),
            None,
            None,
            1000,
        )
        .unwrap();
        claim(c, "worker", Some(id), &[], TTL, 1000).unwrap();
        id
    }

    fn runner_blocked(question: &str) -> RunnerBlocked {
        RunnerBlocked {
            question: question.into(),
            context: vec!["CTX-reason".into(), "CTX-summary".into()],
        }
    }

    fn dispose_with_blocked(
        c: &mut Connection,
        id: i64,
        blocked: Option<&RunnerBlocked>,
        now: i64,
    ) -> Result<DeadTurnRunnerDisposition> {
        dispose_dead_turn_runner(
            c,
            id,
            "worker",
            &ProviderBlock {
                provider: "external".into(),
                reason: "turn-oriented runner exited before task submission".into(),
            },
            &PendingTurn {
                provider: "external".into(),
                continuation_id: None,
                ..dead_turn_retry()
            },
            blocked,
            now,
        )
    }

    fn blocked_task_refs(c: &Connection, id: i64) -> serde_json::Value {
        serde_json::from_str(get(c, id).unwrap().unwrap().refs.as_deref().unwrap()).unwrap()
    }

    fn park_notes(c: &Connection, id: i64) -> Vec<String> {
        let mut stmt = c
            .prepare(
                "SELECT body FROM task_notes WHERE task_id=?1 AND body LIKE 'parked:%' ORDER BY id",
            )
            .unwrap();
        stmt.query_map([id], |r| r.get(0))
            .unwrap()
            .collect::<rusqlite::Result<Vec<String>>>()
            .unwrap()
    }

    #[test]
    fn runner_blocked_parks_needs_info_with_the_question_note() {
        let (_d, mut c) = open_tmp();
        let id = runner_blocked_task(&mut c);
        let blocked = runner_blocked("Which schema version?");
        let disposition = dispose_with_blocked(&mut c, id, Some(&blocked), 1001).unwrap();
        assert_eq!(disposition, DeadTurnRunnerDisposition::RunnerBlockedParked);

        let task = get(&c, id).unwrap().unwrap();
        assert_eq!(task.status, "failed");
        assert!(task.assignee.is_none());
        let refs = blocked_task_refs(&c, id);
        assert_eq!(refs[PARKED_REF], true);
        assert_eq!(refs[PARKED_REASON_REF], NEEDS_INFO_PARK_REASON);
        assert_eq!(refs[PARKED_RESUME_STATUS_REF], "working");
        assert_eq!(refs[PARKED_BY_REF], RUNNER_BLOCKED_PARKED_BY);
        assert!(refs.get(runner_state::PROVIDER_BLOCK_REF).is_none());
        let active_leases: i64 = c
            .query_row(
                "SELECT COUNT(*) FROM claims WHERE target=?1 AND active=1",
                [lease_target(id)],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(active_leases, 0);
        assert_eq!(
            park_notes(&c, id),
            vec!["parked: needs-info\n\nworker worker question:\nWhich schema version?\nCTX-reason\nCTX-summary"
                .to_string()]
        );
        let note_author: String = c
            .query_row(
                "SELECT agent FROM task_notes WHERE task_id=?1 AND body LIKE 'parked:%'",
                [id],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(note_author, "daemon");
        let event: String = c
            .query_row(
                "SELECT body FROM events WHERE kind='task_parked' AND subject=?1",
                [lease_target(id)],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(event, "needs-info: Which schema version?");
        let alert: String = c
            .query_row(
                "SELECT body FROM messages WHERE kind='alert' AND refs=?1",
                [format!("task:{id}")],
                |r| r.get(0),
            )
            .unwrap();
        assert!(
            alert.contains("needs-info: Which schema version?"),
            "{alert}"
        );
    }

    #[test]
    fn runner_blocked_park_keeps_the_rework_phase() {
        let (_d, mut c) = open_tmp();
        let id = runner_blocked_task(&mut c);
        c.execute("UPDATE tasks SET status='rework' WHERE id=?1", [id])
            .unwrap();
        let disposition =
            dispose_with_blocked(&mut c, id, Some(&runner_blocked("Q?")), 1001).unwrap();
        assert_eq!(disposition, DeadTurnRunnerDisposition::RunnerBlockedParked);
        assert_eq!(
            blocked_task_refs(&c, id)[PARKED_RESUME_STATUS_REF],
            "rework"
        );
    }

    #[test]
    fn runner_blocked_note_is_cut_at_the_note_cap_on_a_char_boundary() {
        let (_d, mut c) = open_tmp();
        let id = runner_blocked_task(&mut c);
        // Three-byte characters make an exact byte cut land mid-character.
        let question = format!("Q-HEAD {}", "€".repeat(3000));
        let disposition =
            dispose_with_blocked(&mut c, id, Some(&runner_blocked(&question)), 1001).unwrap();
        assert_eq!(disposition, DeadTurnRunnerDisposition::RunnerBlockedParked);
        let notes = park_notes(&c, id);
        assert_eq!(notes.len(), 1);
        let note = &notes[0];
        assert!(
            note.len() <= RUNNER_BLOCKED_NOTE_MAX_BYTES,
            "{}",
            note.len()
        );
        assert!(
            note.len() > RUNNER_BLOCKED_NOTE_MAX_BYTES - 8,
            "{}",
            note.len()
        );
        assert!(note.starts_with("parked: needs-info\n\nworker worker question:\nQ-HEAD €"));
        // The context lines fall beyond the cap.
        assert!(!note.contains("CTX-reason"));
    }

    #[test]
    fn runner_blocked_without_text_or_with_nul_is_refused_without_writes() {
        for blocked in [
            RunnerBlocked {
                question: String::new(),
                context: Vec::new(),
            },
            RunnerBlocked {
                question: "a\0b".into(),
                context: Vec::new(),
            },
            RunnerBlocked {
                question: "Q".into(),
                context: vec![String::new()],
            },
        ] {
            let (_d, mut c) = open_tmp();
            let id = runner_blocked_task(&mut c);
            let error = dispose_with_blocked(&mut c, id, Some(&blocked), 1001).unwrap_err();
            assert!(matches!(error, QuorumError::Usage(_)), "{error}");
            assert_eq!(get(&c, id).unwrap().unwrap().status, "working");
            assert!(park_notes(&c, id).is_empty());
        }
    }

    #[test]
    fn runner_blocked_yields_to_a_pending_or_recorded_delivery() {
        for consumed in [false, true] {
            let (_d, mut c) = open_tmp();
            let id = runner_blocked_task(&mut c);
            let done = crate::mailbox::append(
                &mut c,
                &crate::mailbox::MailboxRow {
                    agent: "worker".into(),
                    kind: crate::mailbox::MailboxKind::Done,
                    task_id: Some(id),
                    pr: None,
                    verdict: None,
                    feedback: None,
                    note: None,
                    to_agent: None,
                    payload: None,
                },
            )
            .unwrap();
            if consumed {
                // A recorded delivery: the row was consumed and the task left
                // the worker phase.
                c.execute("UPDATE mailbox SET consumed_at=1000 WHERE id=?1", [done])
                    .unwrap();
                c.execute(
                    "UPDATE tasks SET status='in-review',
                         refs=json_set(refs,'$.pr','https://github.com/o/r/pull/7')
                     WHERE id=?1",
                    [id],
                )
                .unwrap();
            }
            let disposition =
                dispose_with_blocked(&mut c, id, Some(&runner_blocked("Q?")), 1001).unwrap();
            let expected = if consumed {
                DeadTurnRunnerDisposition::DeliveryRecorded
            } else {
                DeadTurnRunnerDisposition::DonePending
            };
            assert_eq!(disposition, expected);
            assert!(blocked_task_refs(&c, id).get(PARKED_BY_REF).is_none());
            assert!(park_notes(&c, id).is_empty());
        }
    }

    #[test]
    fn runner_blocked_yields_to_every_react_state_but_not_to_a_note() {
        for state in ["failed", "blocked", "needs-info", "note"] {
            let (_d, mut c) = open_tmp();
            let id = runner_blocked_task(&mut c);
            append_worker_reaction(&mut c, id, state);
            let disposition =
                dispose_with_blocked(&mut c, id, Some(&runner_blocked("RUNNER-Q?")), 1001).unwrap();
            let refs = blocked_task_refs(&c, id);
            match state {
                "failed" => {
                    assert!(
                        matches!(disposition, DeadTurnRunnerDisposition::AgentFailed(_)),
                        "{state}: {disposition:?}"
                    );
                    assert!(refs.get(PARKED_BY_REF).is_none(), "{state}");
                }
                "blocked" | "needs-info" => {
                    assert_eq!(disposition, DeadTurnRunnerDisposition::ReactionParked);
                    assert_eq!(refs[PARKED_REASON_REF], state);
                    assert!(refs.get(PARKED_BY_REF).is_none(), "{state}");
                    assert_eq!(park_notes(&c, id), vec![format!("parked: {state}")]);
                }
                _ => {
                    assert_eq!(disposition, DeadTurnRunnerDisposition::RunnerBlockedParked);
                    assert_eq!(refs[PARKED_BY_REF], RUNNER_BLOCKED_PARKED_BY);
                }
            }
            let question_stored: bool = c
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM task_notes WHERE task_id=?1 AND body LIKE '%RUNNER-Q?%')",
                    [id],
                    |r| r.get(0),
                )
                .unwrap();
            assert_eq!(question_stored, state == "note", "{state}");
            // The reaction rows are consumed with the disposition.
            let pending: i64 = c
                .query_row(
                    "SELECT COUNT(*) FROM mailbox WHERE task_id=?1 AND consumed_at IS NULL",
                    [id],
                    |r| r.get(0),
                )
                .unwrap();
            assert_eq!(pending, 0, "{state}");
        }
    }

    #[test]
    fn daemon_parked_by_is_cleared_on_retry_and_on_a_later_park() {
        let (_d, mut c) = open_tmp();
        let id = runner_blocked_task(&mut c);
        dispose_with_blocked(&mut c, id, Some(&runner_blocked("Q?")), 1001).unwrap();
        assert_eq!(
            blocked_task_refs(&c, id)[PARKED_BY_REF],
            RUNNER_BLOCKED_PARKED_BY
        );

        let restored = retry_parked(&mut c, id, "boss", true, 1002)
            .unwrap()
            .unwrap();
        assert_eq!(restored.status, "open");
        let refs = blocked_task_refs(&c, id);
        assert!(refs.get(PARKED_BY_REF).is_none(), "{refs}");
        assert!(refs.get(PARKED_REF).is_none());
        assert_eq!(refs[PENDING_RESUME_REF]["kind"], "unanswered");

        // A later react park of the restored task names no parker.
        claim(&mut c, "worker", Some(id), &[], TTL, 1003).unwrap();
        append_worker_reaction(&mut c, id, "needs-info");
        let disposition = dispose_with_blocked(&mut c, id, None, 1004).unwrap();
        assert_eq!(disposition, DeadTurnRunnerDisposition::ReactionParked);
        assert!(blocked_task_refs(&c, id).get(PARKED_BY_REF).is_none());

        // set_parked_refs drops a stale parker for every park path.
        let refs = set_parked_refs(
            Some(r#"{"daemon_parked_by":"runner-blocked","x":1}"#),
            "blocked",
            "working",
            None,
        )
        .unwrap();
        let refs: serde_json::Value = serde_json::from_str(&refs).unwrap();
        assert!(refs.get(PARKED_BY_REF).is_none());
        assert_eq!(refs["x"], 1);
    }

    #[test]
    fn agent_failed_records_a_durable_bounded_failure_note() {
        let (_d, mut c) = open_tmp();
        let id = create(
            &mut c, "boss", "t", None, 0, None,
            Some(r#"{"branch":"daemon/worker-t1","cx_est":3,"cx_size":"M","cx_ready":true,"cx_not_ready_reason":null,"cx_by":"test:v2"}"#),
            None, None, 1000,
        )
        .unwrap();
        claim(&mut c, "worker", Some(id), &[], TTL, 1000).unwrap();
        let reason = format!(
            "worker idle 900s - zombie reaped {}TAIL_HIDDEN",
            "z".repeat(3000)
        );
        apply_event(&mut c, "worker", id, &Event::AgentFailed { reason }, 1001).unwrap();
        let note: String = c
            .query_row(
                "SELECT body FROM task_notes WHERE task_id=?1 AND body LIKE ?2",
                params![id, format!("{WORKER_FAILURE_NOTE_PREFIX}%")],
                |r| r.get(0),
            )
            .unwrap();
        assert!(note.starts_with("worker failure, recovery attempt 1\nworker idle 900s"));
        assert!(!note.contains("TAIL_HIDDEN"));
        assert!(note.chars().count() < 1200);
    }

    fn busy_ceiling_fixture() -> (tempfile::TempDir, Connection, i64) {
        let (d, mut c) = open_tmp();
        let id = create(
            &mut c,
            "boss",
            "t",
            None,
            0,
            None,
            Some(r#"{"branch":"daemon/worker-t1"}"#),
            None,
            None,
            1000,
        )
        .unwrap();
        (d, c, id)
    }

    fn busy_reap(c: &mut Connection, id: i64, slot_secs: u64, wall: Option<u64>) -> Task {
        claim(c, "worker", Some(id), &[], TTL, 1000).unwrap();
        match fail_worker_assignment_at_busy_ceiling(
            c,
            "worker",
            id,
            "worker exceeded busy ceiling 3600s",
            slot_secs,
            wall,
            1001,
        )
        .unwrap()
        {
            WorkerFailureOutcome::Applied(transition) => transition.task,
            other => panic!("{other:?}"),
        }
    }

    fn latest_daemon_note(c: &Connection, id: i64) -> String {
        c.query_row(
            "SELECT body FROM task_notes WHERE task_id=?1 AND agent='daemon' ORDER BY id DESC LIMIT 1",
            params![id],
            |r| r.get(0),
        )
        .unwrap()
    }

    #[test]
    fn busy_ceiling_reap_within_task_wall_spends_no_recovery_attempt() {
        let (_d, mut c, id) = busy_ceiling_fixture();
        let task = busy_reap(&mut c, id, 3700, Some(10_000));
        assert_eq!(task.status, "open");
        assert_eq!(task.recovery_attempts, 0);
        let refs: serde_json::Value = serde_json::from_str(task.refs.as_deref().unwrap()).unwrap();
        assert_eq!(refs[BUSY_CEILING_WALL_SECS_REF], 3700);
        assert_eq!(refs["branch"], "daemon/worker-t1", "other refs survive");
        let note = latest_daemon_note(&c, id);
        assert!(note.starts_with(BUSY_CEILING_NOTE_PREFIX), "{note}");
        assert!(note.contains("busy-ceiling wall 3700s of 10000s"), "{note}");
        assert!(
            note.contains("worker exceeded busy ceiling 3600s"),
            "{note}"
        );

        // Exhausted by earlier dead workers: a waived reap neither fails the
        // task nor increments past the budget.
        c.execute(
            "UPDATE tasks SET recovery_attempts=?2 WHERE id=?1",
            params![id, MAX_RECOVERY_ATTEMPTS],
        )
        .unwrap();
        let task = busy_reap(&mut c, id, 3700, Some(10_000));
        assert_eq!(task.status, "open");
        assert_eq!(task.recovery_attempts, MAX_RECOVERY_ATTEMPTS);
        let refs: serde_json::Value = serde_json::from_str(task.refs.as_deref().unwrap()).unwrap();
        assert_eq!(
            refs[BUSY_CEILING_WALL_SECS_REF], 7400,
            "the wall accumulates"
        );
    }

    #[test]
    fn busy_ceiling_reap_past_task_wall_is_charged_and_exhaustion_fails_the_task() {
        let (_d, mut c, id) = busy_ceiling_fixture();
        let first = busy_reap(&mut c, id, 3700, Some(5000));
        assert_eq!(first.recovery_attempts, 0);
        // 3700 + 3700 > 5000: the wall bound is exhausted, so every further
        // busy-ceiling reap spends the recovery budget like any failure.
        for attempt in 1..=MAX_RECOVERY_ATTEMPTS {
            let task = busy_reap(&mut c, id, 3700, Some(5000));
            assert_eq!(task.status, "open");
            assert_eq!(task.recovery_attempts, attempt);
            let note = latest_daemon_note(&c, id);
            assert!(
                note.starts_with(&format!("{WORKER_FAILURE_NOTE_PREFIX}{attempt}")),
                "{note}"
            );
        }
        let task = busy_reap(&mut c, id, 3700, Some(5000));
        assert_eq!(
            task.status, "failed",
            "wall exhaustion still fails the task"
        );
    }

    #[test]
    fn busy_ceiling_reap_without_task_wall_or_with_corrupt_total_is_charged() {
        let (_d, mut c, id) = busy_ceiling_fixture();
        let task = busy_reap(&mut c, id, 3700, None);
        assert_eq!(task.recovery_attempts, 1, "no wall ceiling, no waiver");

        c.execute(
            "UPDATE tasks SET refs=json_set(refs, ?2, 'garbage') WHERE id=?1",
            params![id, format!("$.{BUSY_CEILING_WALL_SECS_REF}")],
        )
        .unwrap();
        let task = busy_reap(&mut c, id, 1, Some(u64::MAX));
        assert_eq!(task.recovery_attempts, 2, "a corrupt total can only charge");
    }

    #[test]
    fn delivery_handoff_clears_the_busy_ceiling_wall() {
        let refs = format!(r#"{{"branch":"b","{BUSY_CEILING_WALL_SECS_REF}":3700}}"#);
        let cleared = clear_runner_retry_refs(Some(&refs)).unwrap().unwrap();
        assert!(!cleared.contains(BUSY_CEILING_WALL_SECS_REF), "{cleared}");
        assert!(cleared.contains("\"branch\""));
    }

    #[test]
    fn dead_turn_runner_blocked_reactions_park_without_provider_block() {
        for state in ["blocked", "needs-info"] {
            let (_d, mut c) = open_tmp();
            let id = create(
                &mut c,
                "boss",
                "t",
                None,
                0,
                None,
                Some(r#"{"branch":"daemon/worker-t1"}"#),
                None,
                None,
                1000,
            )
            .unwrap();
            claim(&mut c, "worker", Some(id), &[], TTL, 1000).unwrap();
            worker_reacts(&mut c, id, state);

            let disposition = dispose_dead_turn_runner(
                &mut c,
                id,
                "worker",
                &ProviderBlock {
                    provider: "codex".into(),
                    reason: "process exited".into(),
                },
                &dead_turn_retry(),
                None,
                1001,
            )
            .unwrap();

            assert_eq!(disposition, DeadTurnRunnerDisposition::ReactionParked);
            let task = get(&c, id).unwrap().unwrap();
            assert_eq!(task.status, "failed");
            let refs: serde_json::Value =
                serde_json::from_str(task.refs.as_deref().unwrap()).unwrap();
            assert_eq!(refs[PARKED_REASON_REF], state);
            assert_eq!(refs[PARKED_RESUME_STATUS_REF], "working");
            assert_eq!(refs["branch"], "daemon/worker-t1");
            assert!(refs.get(runner_state::PROVIDER_BLOCK_REF).is_none());

            let retried = retry_parked(&mut c, id, "boss", true, 1002)
                .unwrap()
                .expect("reaction park must be retryable");
            assert_eq!(retried.status, "open");
            let refs: serde_json::Value =
                serde_json::from_str(retried.refs.as_deref().unwrap()).unwrap();
            assert_eq!(refs["branch"], "daemon/worker-t1");
        }
    }

    #[test]
    fn dead_turn_runner_uses_reaction_committed_after_mailbox_snapshot() {
        for state in ["failed", "blocked", "needs-info", "note"] {
            let (_d, mut c) = open_tmp();
            let id = create(
                &mut c,
                "boss",
                "t",
                None,
                0,
                None,
                Some(r#"{"branch":"daemon/worker-t1"}"#),
                None,
                None,
                1000,
            )
            .unwrap();
            claim(&mut c, "worker", Some(id), &[], TTL, 1000).unwrap();
            if state == "failed" {
                c.execute(
                    "UPDATE tasks SET recovery_attempts=?1 WHERE id=?2",
                    params![MAX_RECOVERY_ATTEMPTS, id],
                )
                .unwrap();
            }

            // Simulate Phase 1 capturing an empty batch, then a supported
            // `quorum react` committing before Phase 4 observes the dead
            // turn. There is deliberately no journal projection.
            assert!(crate::mailbox::poll_unconsumed(&c).unwrap().is_empty());
            let reaction_id = append_worker_reaction(&mut c, id, state);
            let journal_reaction: Option<String> = c
                .query_row(
                    "SELECT agent_state FROM journal
                     WHERE agent='worker' AND role='worker' AND task_id=?1",
                    [id],
                    |row| row.get(0),
                )
                .optional()
                .unwrap()
                .flatten();
            assert!(
                journal_reaction.is_none(),
                "the post-snapshot reaction must be classified from mailbox"
            );

            let disposition = dispose_dead_turn_runner(
                &mut c,
                id,
                "worker",
                &ProviderBlock {
                    provider: "codex".into(),
                    reason: "process exited".into(),
                },
                &dead_turn_retry(),
                None,
                1001,
            )
            .unwrap();

            match state {
                "failed" => assert!(matches!(
                    disposition,
                    DeadTurnRunnerDisposition::AgentFailed(_)
                )),
                "blocked" | "needs-info" => {
                    assert_eq!(disposition, DeadTurnRunnerDisposition::ReactionParked)
                }
                "note" => assert_eq!(disposition, DeadTurnRunnerDisposition::ProviderBlocked),
                _ => unreachable!(),
            }
            assert!(
                !crate::mailbox::has_unconsumed(
                    &c,
                    "worker",
                    crate::mailbox::MailboxKind::TaskUpdate,
                    id,
                )
                .unwrap(),
                "the applied reaction must not become an unmatched phantom"
            );
            let consumed_at: Option<i64> = c
                .query_row(
                    "SELECT consumed_at FROM mailbox WHERE id=?1",
                    [reaction_id],
                    |row| row.get(0),
                )
                .unwrap();
            assert_eq!(consumed_at, Some(1001));

            let task = get(&c, id).unwrap().unwrap();
            let refs: serde_json::Value =
                serde_json::from_str(task.refs.as_deref().unwrap()).unwrap();
            if matches!(state, "blocked" | "needs-info") {
                assert_eq!(refs[PARKED_REASON_REF], state);
                assert!(refs.get(runner_state::PROVIDER_BLOCK_REF).is_none());
            } else if state == "failed" {
                assert!(refs.get(runner_state::PROVIDER_BLOCK_REF).is_none());
            } else {
                assert_eq!(
                    runner_state::provider_block(&refs).unwrap().reason,
                    "process exited"
                );
            }
        }
    }

    #[test]
    fn dead_turn_runner_rework_reaction_retry_preserves_rework_pushed_path() {
        for state in ["blocked", "needs-info"] {
            let (_d, mut c) = open_tmp();
            let id = create(
                &mut c,
                "boss",
                "t",
                None,
                0,
                None,
                Some(
                    r#"{"branch":"daemon/worker-t1","cx_est":3,"cx_size":"M","cx_ready":true,"cx_not_ready_reason":null,"cx_by":"test:v2"}"#,
                ),
                None,
                None,
                1000,
            )
            .unwrap();
            claim(&mut c, "initial-worker", Some(id), &[], TTL, 1000).unwrap();
            apply_event(
                &mut c,
                "initial-worker",
                id,
                &Event::SignaledDone { pr: "42".into() },
                1001,
            )
            .unwrap();
            apply_event(
                &mut c,
                "reviewer",
                id,
                &Event::ReviewerAttached {
                    agent: "reviewer".into(),
                },
                1002,
            )
            .unwrap();
            apply_event(&mut c, "reviewer", id, &Event::VerdictChanges, 1003).unwrap();
            claim_remediation_rework(&mut c, "worker", id, TTL, 1004)
                .unwrap()
                .expect("rework worker must claim the reviewer remediation");
            worker_reacts(&mut c, id, state);

            let disposition = dispose_dead_turn_runner(
                &mut c,
                id,
                "worker",
                &ProviderBlock {
                    provider: "codex".into(),
                    reason: "process exited".into(),
                },
                &dead_turn_retry(),
                None,
                1005,
            )
            .unwrap();

            assert_eq!(disposition, DeadTurnRunnerDisposition::ReactionParked);
            let parked = get(&c, id).unwrap().unwrap();
            assert_eq!(parked.status, "failed");
            let parked_refs: serde_json::Value =
                serde_json::from_str(parked.refs.as_deref().unwrap()).unwrap();
            assert_eq!(parked_refs[PARKED_REASON_REF], state);
            assert_eq!(parked_refs[PARKED_RESUME_STATUS_REF], "rework");

            let retried = retry_parked(&mut c, id, "boss", true, 1006)
                .unwrap()
                .expect("reaction park must be retryable");
            assert_eq!(retried.status, "rework");
            let retry_refs: serde_json::Value =
                serde_json::from_str(retried.refs.as_deref().unwrap()).unwrap();
            assert_eq!(retry_refs[PARKED_REWORK_RETRY_REF], true);

            claim_provider_retry_rework(&mut c, "retry-worker", id, TTL, 1007)
                .unwrap()
                .expect("retried rework must be claimable by its replacement worker");
            let pushed =
                apply_event(&mut c, "retry-worker", id, &Event::ReworkPushed, 1008).unwrap();
            assert_eq!(pushed.task.status, "in-review");
        }
    }

    #[test]
    fn dead_turn_runner_without_reaction_is_provider_blocked() {
        let (_d, mut c) = open_tmp();
        let id = create(&mut c, "boss", "t", None, 0, None, None, None, None, 1000).unwrap();
        claim(&mut c, "worker", Some(id), &[], TTL, 1000).unwrap();

        let disposition = dispose_dead_turn_runner(
            &mut c,
            id,
            "worker",
            &ProviderBlock {
                provider: "codex".into(),
                reason: "process exited".into(),
            },
            &dead_turn_retry(),
            None,
            1001,
        )
        .unwrap();

        assert_eq!(disposition, DeadTurnRunnerDisposition::ProviderBlocked);
        let task = get(&c, id).unwrap().unwrap();
        let refs: serde_json::Value = serde_json::from_str(task.refs.as_deref().unwrap()).unwrap();
        assert_eq!(
            runner_state::provider_block(&refs).unwrap().reason,
            "process exited"
        );
        let notes = notes_for(&c, id).unwrap();
        assert_eq!(notes.len(), 1);
        assert_eq!(notes[0].agent, "daemon");
        assert!(notes[0].body.starts_with("provider-blocked: worker worker"));
        assert!(notes[0].body.contains(&format!("quorum task-retry {id}")));

        // Replaying the identical block is idempotent: no duplicate note.
        assert_eq!(
            dispose_dead_turn_runner(
                &mut c,
                id,
                "worker",
                &ProviderBlock {
                    provider: "codex".into(),
                    reason: "process exited".into(),
                },
                &dead_turn_retry(),
                None,
                1002,
            )
            .unwrap(),
            DeadTurnRunnerDisposition::ProviderBlocked
        );
        assert_eq!(notes_for(&c, id).unwrap().len(), 1);
    }

    #[test]
    fn managed_worker_exit_with_null_pr_submission_stays_pending() {
        let (_d, mut c) = open_tmp();
        let id = create(&mut c, "boss", "t", None, 0, None, None, None, None, 1000).unwrap();
        claim(&mut c, "worker", Some(id), &[], TTL, 1000).unwrap();
        crate::mailbox::append(
            &mut c,
            &crate::mailbox::MailboxRow {
                agent: "worker".into(),
                kind: crate::mailbox::MailboxKind::Done,
                task_id: Some(id),
                pr: None,
                verdict: None,
                feedback: None,
                note: None,
                to_agent: None,
                payload: None,
            },
        )
        .unwrap();

        let disposition = dispose_managed_exit(
            &mut c,
            ManagedRunRole::Worker,
            "worker",
            id,
            "status 0",
            1001,
        )
        .unwrap();
        assert!(matches!(
            disposition,
            ManagedExitDisposition::OutcomePending
        ));
        assert_eq!(get(&c, id).unwrap().unwrap().status, "working");
    }

    #[test]
    fn managed_reviewer_exit_with_pending_verdict_retains_review_phase() {
        let (_d, mut c) = open_tmp();
        let id = create(&mut c, "boss", "t", None, 0, None, None, None, None, 1000).unwrap();
        claim(&mut c, "author", Some(id), &[], TTL, 1000).unwrap();
        apply_event(
            &mut c,
            "author",
            id,
            &Event::SignaledDone { pr: "42".into() },
            1001,
        )
        .unwrap();
        claim(&mut c, "reviewer", Some(id), &[], TTL, 1002).unwrap();
        crate::mailbox::append(
            &mut c,
            &crate::mailbox::MailboxRow {
                agent: "reviewer".into(),
                kind: crate::mailbox::MailboxKind::Done,
                task_id: Some(id),
                pr: Some(42),
                verdict: Some("changes".into()),
                feedback: Some("fix it".into()),
                note: None,
                to_agent: None,
                payload: None,
            },
        )
        .unwrap();

        let disposition = dispose_managed_exit(
            &mut c,
            ManagedRunRole::Reviewer,
            "reviewer",
            id,
            "status 0",
            1003,
        )
        .unwrap();
        assert!(matches!(
            disposition,
            ManagedExitDisposition::OutcomePending
        ));
        assert_eq!(get(&c, id).unwrap().unwrap().status, "in-review");
        let review_events: i64 = c
            .query_row(
                "SELECT COUNT(*) FROM events WHERE subject=?1 AND kind='task_in_review'",
                params![lease_target(id)],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(
            review_events, 1,
            "exit must not duplicate review transition"
        );
    }

    #[test]
    fn managed_reviewer_exit_after_consumed_verdict_is_cleanup_only() {
        let (_d, mut c) = open_tmp();
        let id = create(&mut c, "boss", "t", None, 0, None, None, None, None, 1000).unwrap();
        claim(&mut c, "author", Some(id), &[], TTL, 1000).unwrap();
        apply_event(
            &mut c,
            "author",
            id,
            &Event::SignaledDone { pr: "42".into() },
            1001,
        )
        .unwrap();
        claim(&mut c, "reviewer", Some(id), &[], TTL, 1002).unwrap();
        let row_id = crate::mailbox::append(
            &mut c,
            &crate::mailbox::MailboxRow {
                agent: "reviewer".into(),
                kind: crate::mailbox::MailboxKind::Done,
                task_id: Some(id),
                pr: Some(42),
                verdict: Some("changes".into()),
                feedback: Some("fix it".into()),
                note: None,
                to_agent: None,
                payload: None,
            },
        )
        .unwrap();
        apply_event(&mut c, "reviewer", id, &Event::VerdictChanges, 1003).unwrap();
        crate::mailbox::mark_consumed(&mut c, row_id).unwrap();

        let disposition = dispose_managed_exit(
            &mut c,
            ManagedRunRole::Reviewer,
            "reviewer",
            id,
            "status 0",
            1004,
        )
        .unwrap();
        assert!(matches!(
            disposition,
            ManagedExitDisposition::OutcomeRecorded
        ));
        assert_eq!(get(&c, id).unwrap().unwrap().status, "rework");
        let rework_events: i64 = c
            .query_row(
                "SELECT COUNT(*) FROM events WHERE subject=?1 AND kind='task_rework'",
                params![lease_target(id)],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(
            rework_events, 1,
            "exit must not duplicate rework transition"
        );
    }

    #[test]
    fn historical_worker_submission_does_not_hide_current_rework_failure() {
        let (_d, mut c) = open_tmp();
        let id = create(&mut c, "boss", "t", None, 0, None, None, None, None, 1000).unwrap();
        claim(&mut c, "worker", Some(id), &[], TTL, 1000).unwrap();
        let row_id = crate::mailbox::append(
            &mut c,
            &crate::mailbox::MailboxRow {
                agent: "worker".into(),
                kind: crate::mailbox::MailboxKind::Done,
                task_id: Some(id),
                pr: None,
                verdict: None,
                feedback: None,
                note: None,
                to_agent: None,
                payload: None,
            },
        )
        .unwrap();
        apply_event(
            &mut c,
            "worker",
            id,
            &Event::SignaledDone { pr: "42".into() },
            1001,
        )
        .unwrap();
        crate::mailbox::mark_consumed(&mut c, row_id).unwrap();
        claim(&mut c, "reviewer", Some(id), &[], TTL, 1002).unwrap();
        apply_event(&mut c, "reviewer", id, &Event::VerdictChanges, 1003).unwrap();

        let disposition = dispose_managed_exit(
            &mut c,
            ManagedRunRole::Worker,
            "worker",
            id,
            "status 1: no rework submission",
            1004,
        )
        .unwrap();
        assert!(matches!(
            disposition,
            ManagedExitDisposition::AgentFailed(_)
        ));
        assert_eq!(get(&c, id).unwrap().unwrap().status, "rework");
    }

    #[test]
    fn managed_reviewer_exit_without_verdict_recovers_once() {
        let (_d, mut c) = open_tmp();
        let id = create(&mut c, "boss", "t", None, 0, None, None, None, None, 1000).unwrap();
        claim(&mut c, "author", Some(id), &[], TTL, 1000).unwrap();
        apply_event(
            &mut c,
            "author",
            id,
            &Event::SignaledDone { pr: "42".into() },
            1001,
        )
        .unwrap();
        claim(&mut c, "r1", Some(id), &[], TTL, 1002).unwrap();

        let disposition = dispose_managed_exit(
            &mut c,
            ManagedRunRole::Reviewer,
            "r1",
            id,
            "status 1: no verdict",
            1003,
        )
        .unwrap();
        let ManagedExitDisposition::AgentFailed(transition) = disposition else {
            panic!("owner without verdict must fail");
        };
        assert_eq!(
            transition
                .effects
                .iter()
                .filter(|effect| matches!(effect, Effect::SpawnReviewer))
                .count(),
            1,
            "one exit may request exactly one replacement reviewer"
        );
        let task = get(&c, id).unwrap().unwrap();
        assert_eq!(task.status, "in-review");
        assert!(task.reviewer.is_none());
        let recovery_events: i64 = c
            .query_row(
                "SELECT COUNT(*) FROM events WHERE subject=?1 AND kind='task_in_review'",
                params![lease_target(id)],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(recovery_events, 2);
    }

    #[test]
    fn r2_pending_verdict_is_retained_without_duplicate_reviewer_request() {
        let (_d, mut c) = open_tmp();
        let id = create(&mut c, "boss", "t", None, 0, None, None, None, None, 1000).unwrap();
        claim(&mut c, "author", Some(id), &[], TTL, 1000).unwrap();
        apply_event(
            &mut c,
            "author",
            id,
            &Event::SignaledDone { pr: "42".into() },
            1001,
        )
        .unwrap();
        claim(&mut c, "r2", Some(id), &[], TTL, 1002).unwrap();
        crate::mailbox::append(
            &mut c,
            &crate::mailbox::MailboxRow {
                agent: "r2".into(),
                kind: crate::mailbox::MailboxKind::Done,
                task_id: Some(id),
                pr: Some(42),
                verdict: Some("approved".into()),
                feedback: None,
                note: None,
                to_agent: None,
                payload: Some(r#"{"blocking":0}"#.into()),
            },
        )
        .unwrap();

        assert!(matches!(
            dispose_managed_exit(&mut c, ManagedRunRole::Reviewer, "r2", id, "status 0", 1003,)
                .unwrap(),
            ManagedExitDisposition::OutcomePending
        ));
        let review_events: i64 = c
            .query_row(
                "SELECT COUNT(*) FROM events WHERE subject=?1 AND kind='task_in_review'",
                params![lease_target(id)],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(review_events, 1);
    }

    #[test]
    fn remediation_submission_exit_is_pending_then_recorded_without_reopening() {
        let (_d, mut c) = open_tmp();
        let id = create(&mut c, "boss", "t", None, 0, None, None, None, None, 1000).unwrap();
        claim(&mut c, "author", Some(id), &[], TTL, 1000).unwrap();
        apply_event(
            &mut c,
            "author",
            id,
            &Event::SignaledDone { pr: "42".into() },
            1001,
        )
        .unwrap();
        claim(&mut c, "reviewer", Some(id), &[], TTL, 1002).unwrap();
        apply_event(&mut c, "reviewer", id, &Event::VerdictChanges, 1003).unwrap();
        claim_remediation_rework(&mut c, "remediation", id, TTL, 1004).unwrap();
        let row_id = crate::mailbox::append(
            &mut c,
            &crate::mailbox::MailboxRow {
                agent: "remediation".into(),
                kind: crate::mailbox::MailboxKind::Done,
                task_id: Some(id),
                pr: Some(42),
                verdict: None,
                feedback: None,
                note: None,
                to_agent: None,
                payload: None,
            },
        )
        .unwrap();
        assert!(matches!(
            dispose_managed_exit(
                &mut c,
                ManagedRunRole::Worker,
                "remediation",
                id,
                "status 0",
                1005,
            )
            .unwrap(),
            ManagedExitDisposition::OutcomePending
        ));
        assert!(worker_lease_active_for(&mut c, "remediation", id, 1005).unwrap());

        apply_event(&mut c, "remediation", id, &Event::ReworkPushed, 1006).unwrap();
        crate::mailbox::mark_consumed(&mut c, row_id).unwrap();
        assert!(matches!(
            dispose_managed_exit(
                &mut c,
                ManagedRunRole::Worker,
                "remediation",
                id,
                "status 0",
                1007,
            )
            .unwrap(),
            ManagedExitDisposition::OutcomeRecorded
        ));
        assert!(
            !worker_lease_active_for(&mut c, "remediation", id, 1007).unwrap(),
            "recorded worker cleanup must retire its lease"
        );
        assert_eq!(get(&c, id).unwrap().unwrap().status, "in-review");
        let review_events: i64 = c
            .query_row(
                "SELECT COUNT(*) FROM events WHERE subject=?1 AND kind='task_in_review'",
                params![lease_target(id)],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(
            review_events, 2,
            "remediation exit must not add a third review transition"
        );
    }

    #[test]
    fn transferred_worker_exit_preserves_successor_lease() {
        let (_d, mut c) = open_tmp();
        let id = create(&mut c, "boss", "t", None, 0, None, None, None, None, 1000).unwrap();
        claim(&mut c, "retiring", Some(id), &[], TTL, 1000).unwrap();
        crate::capabilities::issue(&mut c, "run-retiring", id, "retiring", "worker", 1000).unwrap();
        apply_event(
            &mut c,
            "retiring",
            id,
            &Event::SignaledDone { pr: "42".into() },
            1001,
        )
        .unwrap();
        c.execute(
            "UPDATE claims SET active=0 WHERE target=?1 AND holder='retiring'",
            [lease_target(id)],
        )
        .unwrap();
        c.execute(
            "INSERT INTO claims(target,holder,ts,expires_at,active)
             VALUES (?1,'successor',1002,2002,1)",
            [lease_target(id)],
        )
        .unwrap();
        crate::capabilities::issue(&mut c, "run-successor", id, "successor", "worker", 1002)
            .unwrap();

        let disposition = dispose_managed_run_exit(
            &mut c,
            ManagedRunRole::Worker,
            "retiring",
            id,
            "run-retiring",
            "late terminal event",
            1003,
        )
        .unwrap();
        assert!(matches!(
            disposition,
            ManagedExitDisposition::OwnershipTransferred
        ));
        let successor: (String, i64) = c
            .query_row(
                "SELECT holder, expires_at FROM claims
                 WHERE target=?1 AND active=1",
                [lease_target(id)],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!(successor, ("successor".into(), 2002));
        assert!(
            crate::capabilities::validate(&c, "run-retiring", "retiring", "worker", Some(id))
                .is_err(),
            "retiring capability must be revoked atomically"
        );
        assert!(
            crate::capabilities::validate(&c, "run-successor", "successor", "worker", Some(id))
                .is_ok(),
            "successor capability must remain active"
        );
    }

    #[test]
    fn recycled_worker_name_cleanup_preserves_successor_authority() {
        let (_d, mut c) = open_tmp();
        let id = create(&mut c, "boss", "t", None, 0, None, None, None, None, 1000).unwrap();
        claim(&mut c, "reused", Some(id), &[], TTL, 1000).unwrap();
        crate::capabilities::issue(&mut c, "run-old", id, "reused", "worker", 1000).unwrap();
        apply_event(
            &mut c,
            "reused",
            id,
            &Event::SignaledDone { pr: "42".into() },
            1001,
        )
        .unwrap();
        c.execute(
            "UPDATE claims SET active=0 WHERE target=?1 AND holder='reused'",
            [lease_target(id)],
        )
        .unwrap();
        c.execute(
            "INSERT INTO claims(target,holder,ts,expires_at,active)
             VALUES (?1,'reused',1002,2002,1)",
            [lease_target(id)],
        )
        .unwrap();
        crate::capabilities::issue(&mut c, "run-new", id, "reused", "worker", 1002).unwrap();

        for reason in ["late terminal event", "duplicate cleanup"] {
            assert!(matches!(
                dispose_managed_run_exit(
                    &mut c,
                    ManagedRunRole::Worker,
                    "reused",
                    id,
                    "run-old",
                    reason,
                    1003,
                )
                .unwrap(),
                ManagedExitDisposition::OwnershipTransferred
            ));
        }

        let successor_lease: i64 = c
            .query_row(
                "SELECT COUNT(*) FROM claims
                 WHERE target=?1 AND holder='reused' AND active=1",
                [lease_target(id)],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(successor_lease, 1);
        assert!(
            crate::capabilities::validate(&c, "run-old", "reused", "worker", Some(id)).is_err()
        );
        assert!(crate::capabilities::validate(&c, "run-new", "reused", "worker", Some(id)).is_ok());
    }

    #[test]
    fn apply_event_rework_pushed_back_to_in_review() {
        let (_d, mut c) = open_tmp();
        let id = create(&mut c, "boss", "t", None, 0, None, None, None, None, 1000).unwrap();
        claim(&mut c, "A", Some(id), &[], TTL, 1000).unwrap();
        apply_event(
            &mut c,
            "A",
            id,
            &Event::SignaledDone {
                pr: "99".to_string(),
            },
            1001,
        )
        .unwrap();
        claim(&mut c, "R", Some(id), &[], TTL, 1002).unwrap();
        apply_event(&mut c, "R", id, &Event::VerdictChanges, 1003).unwrap();
        let r = apply_event(&mut c, "A", id, &Event::ReworkPushed, 1004).unwrap();
        assert_eq!(r.task.status, "in-review");
        assert!(r.effects.contains(&Effect::ResumeReviewer));
    }

    #[test]
    fn apply_event_merge_succeeded_to_done() {
        let (_d, mut c) = open_tmp();
        let id = create(&mut c, "boss", "t", None, 0, None, None, None, None, 1000).unwrap();
        claim(&mut c, "A", Some(id), &[], TTL, 1000).unwrap();
        apply_event(
            &mut c,
            "A",
            id,
            &Event::SignaledDone {
                pr: "99".to_string(),
            },
            1001,
        )
        .unwrap();
        claim(&mut c, "R", Some(id), &[], TTL, 1002).unwrap();
        apply_event(&mut c, "R", id, &Event::VerdictApprove, 1003).unwrap();
        let r = apply_event(&mut c, "system", id, &Event::MergeSucceeded, 1004).unwrap();
        assert_eq!(r.task.status, "done");
        assert!(r.effects.contains(&Effect::ReleaseLease));
    }

    /// Walk a fresh task to `merging` through the real lifecycle.
    fn merging_task(c: &mut Connection, now: i64) -> i64 {
        let (worker, reviewer) = (format!("A{now}"), format!("R{now}"));
        let id = create(c, "boss", "t", None, 0, None, None, None, None, now).unwrap();
        claim(c, &worker, Some(id), &[], TTL, now + 1).unwrap();
        apply_event(
            c,
            &worker,
            id,
            &Event::SignaledDone {
                pr: "99".to_string(),
            },
            now + 2,
        )
        .unwrap();
        claim(c, &reviewer, Some(id), &[], TTL, now + 3).unwrap();
        let r = apply_event(c, &reviewer, id, &Event::VerdictApprove, now + 4).unwrap();
        assert_eq!(r.task.status, "merging");
        id
    }

    fn task_refs(c: &Connection, id: i64) -> Option<String> {
        c.query_row("SELECT refs FROM tasks WHERE id=?1", [id], |r| r.get(0))
            .unwrap()
    }

    fn snapshot(c: &Connection, id: i64) -> Option<MergeChecksSnapshot> {
        merge_checks_of(task_refs(c, id).as_deref())
    }

    fn has_merge_checks_key(c: &Connection, id: i64) -> bool {
        task_refs(c, id)
            .and_then(|r| serde_json::from_str::<serde_json::Value>(&r).ok())
            .is_some_and(|v| v.get(MERGE_CHECKS_REF).is_some())
    }

    #[test]
    fn merge_checks_snapshot_is_guarded_bounded_and_keeps_since_per_state() {
        let (_d, mut c) = open_tmp();
        let open_id = create(&mut c, "boss", "o", None, 0, None, None, None, None, 1000).unwrap();
        let names = vec!["ci".to_string()];
        assert!(
            !set_merge_checks_snapshot(&mut c, open_id, MergeChecksState::Pending, &names, 1001)
                .unwrap(),
            "non-merging write is a clean negative"
        );
        assert!(!has_merge_checks_key(&c, open_id));
        let errors: i64 = c
            .query_row("SELECT count(*) FROM errors", [], |r| r.get(0))
            .unwrap();
        assert_eq!(errors, 0, "a guarded miss never records an errors row");

        let id = merging_task(&mut c, 1100);
        let mut many: Vec<String> = (0..25).map(|i| format!("check-{i}")).collect();
        many[0] = "nul\0name".to_string();
        many[1] = "x".repeat(MERGE_CHECKS_MAX_NAME_CHARS * 3);
        many[2] = "\0\0".to_string();
        assert!(
            set_merge_checks_snapshot(&mut c, id, MergeChecksState::Pending, &many, 2000).unwrap()
        );
        let snap = snapshot(&c, id).unwrap();
        assert_eq!(snap.state, MergeChecksState::Pending);
        assert_eq!(snap.checks.len(), MERGE_CHECKS_MAX_NAMES);
        assert_eq!(snap.checks[0], "nulname");
        assert_eq!(snap.checks[1].chars().count(), MERGE_CHECKS_MAX_NAME_CHARS);
        assert_eq!(snap.checks[2], "check-3", "blank names are skipped");
        assert!(snap.checks.iter().all(|n| !n.contains('\0')));
        assert_eq!((snap.since, snap.observed_at), (2000, 2000));
        // Unrelated refs survive the json_set.
        let refs: serde_json::Value =
            serde_json::from_str(task_refs(&c, id).as_deref().unwrap()).unwrap();
        assert_eq!(refs["pr"], 99);

        assert!(
            set_merge_checks_snapshot(&mut c, id, MergeChecksState::Pending, &names, 2010).unwrap()
        );
        let snap = snapshot(&c, id).unwrap();
        assert_eq!((snap.since, snap.observed_at), (2000, 2010));
        assert_eq!(snap.checks, names);

        assert!(
            set_merge_checks_snapshot(&mut c, id, MergeChecksState::Failing, &names, 2020).unwrap()
        );
        let snap = snapshot(&c, id).unwrap();
        assert_eq!(snap.state, MergeChecksState::Failing);
        assert_eq!((snap.since, snap.observed_at), (2020, 2020));

        assert!(
            set_merge_checks_snapshot(&mut c, id, MergeChecksState::Passed, &[], 2030).unwrap()
        );
        let snap = snapshot(&c, id).unwrap();
        assert_eq!(snap.state, MergeChecksState::Passed);
        assert!(snap.checks.is_empty());
        assert_eq!((snap.since, snap.observed_at), (2030, 2030));

        assert!(clear_merge_checks_snapshot(&mut c, id).unwrap());
        assert!(!has_merge_checks_key(&c, id));
        assert!(!clear_merge_checks_snapshot(&mut c, id).unwrap());
    }

    #[test]
    fn merge_checks_of_tolerates_absent_and_malformed_snapshots() {
        assert!(merge_checks_of(None).is_none());
        assert!(merge_checks_of(Some("not json")).is_none());
        assert!(merge_checks_of(Some("[1]")).is_none());
        assert!(merge_checks_of(Some(r#"{"pr":1}"#)).is_none());
        assert!(merge_checks_of(Some(r#"{"merge_checks":"pending"}"#)).is_none());
        assert!(merge_checks_of(Some(
            r#"{"merge_checks":{"state":"weird","checks":[],"since":1,"observed_at":1}}"#
        ))
        .is_none());
        assert!(merge_checks_of(Some(
            r#"{"merge_checks":{"state":"pending","checks":[],"since":"x","observed_at":1}}"#
        ))
        .is_none());
        assert_eq!(
            merge_checks_of(Some(
                r#"{"merge_checks":{"state":"passed","checks":["a"],"since":3,"observed_at":4}}"#
            )),
            Some(MergeChecksSnapshot {
                state: MergeChecksState::Passed,
                checks: vec!["a".into()],
                since: 3,
                observed_at: 4,
            })
        );
    }

    #[test]
    fn every_exit_from_merging_clears_merge_checks_in_the_transition() {
        let (_d, mut c) = open_tmp();
        let names = vec!["ci".to_string()];
        type Exit = Box<dyn Fn(&mut Connection, i64, i64)>;
        let exits: Vec<(&str, Exit)> = vec![
            (
                "done",
                Box::new(|c, id, now| {
                    apply_event(c, "daemon", id, &Event::MergeSucceeded, now).unwrap();
                }),
            ),
            (
                "rework",
                Box::new(|c, id, now| {
                    apply_event(c, "daemon", id, &Event::MergeConflict, now).unwrap();
                }),
            ),
            (
                "in-review",
                Box::new(|c, id, now| {
                    apply_event(
                        c,
                        "daemon",
                        id,
                        &Event::MergeFailed {
                            reason: "gh".into(),
                        },
                        now,
                    )
                    .unwrap();
                }),
            ),
            (
                "cancelled",
                Box::new(|c, id, now| {
                    apply_event(
                        c,
                        "daemon",
                        id,
                        &Event::Cancelled { by: "boss".into() },
                        now,
                    )
                    .unwrap();
                }),
            ),
            (
                "failed",
                Box::new(|c, id, now| {
                    park(c, id, "uncertain merge", "in-review", now)
                        .unwrap()
                        .unwrap();
                }),
            ),
            (
                "done",
                Box::new(|c, id, now| {
                    assert!(close_after_merge(c, id, "merged externally", now).unwrap());
                }),
            ),
            (
                "cancelled",
                Box::new(|c, id, now| {
                    let fields = TaskUpdate {
                        status: Some("cancelled"),
                        ..Default::default()
                    };
                    update(c, "boss", id, &fields, now).unwrap();
                }),
            ),
        ];
        for (offset, (expected, exit)) in exits.into_iter().enumerate() {
            let base = 2000 + (offset as i64) * 100;
            let id = merging_task(&mut c, base);
            assert!(set_merge_checks_snapshot(
                &mut c,
                id,
                MergeChecksState::Failing,
                &names,
                base + 10
            )
            .unwrap());
            assert!(has_merge_checks_key(&c, id));
            exit(&mut c, id, base + 20);
            let status: String = c
                .query_row("SELECT status FROM tasks WHERE id=?1", [id], |r| r.get(0))
                .unwrap();
            assert_eq!(status, expected);
            assert!(
                !has_merge_checks_key(&c, id),
                "{expected} exit must clear merge_checks"
            );
            assert!(
                !set_merge_checks_snapshot(
                    &mut c,
                    id,
                    MergeChecksState::Pending,
                    &names,
                    base + 21
                )
                .unwrap(),
                "{expected}: writer is guarded once the task left merging"
            );
            assert!(!has_merge_checks_key(&c, id));
        }
    }

    #[test]
    fn controlled_shutdown_keeps_merge_checks_while_still_merging() {
        let (_d, mut c) = open_tmp();
        let id = merging_task(&mut c, 1000);
        let names = vec!["ci".to_string()];
        assert!(
            set_merge_checks_snapshot(&mut c, id, MergeChecksState::Pending, &names, 1100).unwrap()
        );
        let r = apply_event(&mut c, "daemon", id, &Event::ControlledShutdown, 1101).unwrap();
        assert_eq!(r.task.status, "merging");
        assert_eq!(snapshot(&c, id).unwrap().since, 1100);
    }

    #[test]
    fn creators_cannot_set_or_erase_merge_checks_but_daemon_refs_can() {
        let err = validate_creator_refs(Some(
            r#"{"merge_checks":{"state":"passed","checks":[],"since":1,"observed_at":1}}"#,
        ))
        .unwrap_err();
        assert_eq!(err.exit_code(), 2);
        assert!(format!("{err}").contains("'merge_checks' is daemon-owned"));

        let (_d, mut c) = open_tmp();
        let established = r#"{"state":"pending","checks":["ci"],"since":5,"observed_at":6}"#;
        let id = create(
            &mut c,
            "boss",
            "t",
            None,
            0,
            None,
            Some(&format!(r#"{{"merge_checks":{established}}}"#)),
            None,
            None,
            1000,
        )
        .unwrap();
        let expected: MergeChecksSnapshot = serde_json::from_str(established).unwrap();
        // Replacement that omits the key cannot erase it.
        let fields = TaskUpdate {
            refs: Some(r#"{"ticket":"ABC"}"#),
            expected_revision: Some(1),
            ..Default::default()
        };
        update(&mut c, "boss", id, &fields, 1001).unwrap();
        assert_eq!(snapshot(&c, id), Some(expected.clone()));
        // Replacement that forges the key cannot rewrite it.
        let fields = TaskUpdate {
            refs: Some(
                r#"{"merge_checks":{"state":"passed","checks":[],"since":9,"observed_at":9}}"#,
            ),
            expected_revision: Some(2),
            ..Default::default()
        };
        update(&mut c, "boss", id, &fields, 1002).unwrap();
        assert_eq!(snapshot(&c, id), Some(expected.clone()));
        // Creator replacement cannot introduce it on a task that lacks it.
        assert!(preserve_creator_protected_refs(
            &Some(r#"{"ticket":"ABC"}"#.into()),
            Some(r#"{"merge_checks":{"state":"passed"}}"#)
        )
        .is_some_and(|refs| !refs.contains(MERGE_CHECKS_REF)));
        // The daemon-authoritative path may clear it.
        update_refs_daemon(&mut c, id, r#"{"ticket":"ABC"}"#, 1003).unwrap();
        assert!(snapshot(&c, id).is_none());
    }

    #[test]
    fn apply_event_merging_agent_failed_to_in_review() {
        let (_d, mut c) = open_tmp();
        let id = create(&mut c, "boss", "t", None, 0, None, None, None, None, 1000).unwrap();
        claim(&mut c, "A", Some(id), &[], TTL, 1000).unwrap();
        apply_event(
            &mut c,
            "A",
            id,
            &Event::SignaledDone {
                pr: "99".to_string(),
            },
            1001,
        )
        .unwrap();
        claim(&mut c, "R", Some(id), &[], TTL, 1002).unwrap();
        apply_event(&mut c, "R", id, &Event::VerdictApprove, 1003).unwrap();
        let r = apply_event(
            &mut c,
            "system",
            id,
            &Event::AgentFailed {
                reason: "force-kill during merge".into(),
            },
            1004,
        )
        .unwrap();
        assert_eq!(r.task.status, "in-review");
        assert!(r.effects.contains(&Effect::ResumeReviewer));
        assert!(r.effects.iter().any(|e| matches!(e, Effect::NotifyOwner { reason } if reason.contains("force-kill during merge"))));
    }

    #[test]
    fn apply_event_illegal_transition_is_err() {
        let (_d, mut c) = open_tmp();
        let id = create(&mut c, "boss", "t", None, 0, None, None, None, None, 1000).unwrap();
        let err = apply_event(&mut c, "A", id, &Event::VerdictApprove, 1001);
        assert!(err.is_err());
    }

    #[test]
    fn apply_event_cancelled_from_working() {
        let (_d, mut c) = open_tmp();
        let id = create(&mut c, "boss", "t", None, 0, None, None, None, None, 1000).unwrap();
        claim(&mut c, "A", Some(id), &[], TTL, 1000).unwrap();
        let r = apply_event(
            &mut c,
            "A",
            id,
            &Event::Cancelled {
                by: "boss".to_string(),
            },
            1001,
        )
        .unwrap();
        assert_eq!(r.task.status, "cancelled");
        assert!(r.effects.contains(&Effect::ReleaseLease));
        assert!(!has_live_lease(&c, id, 1001));
    }

    // ── apply_event caller authorization ──────────────────────────────────

    #[test]
    fn apply_event_stale_agent_signaled_done_rejected() {
        let (_d, mut c) = open_tmp();
        let id = create(&mut c, "boss", "t", None, 0, None, None, None, None, 1000).unwrap();
        claim(&mut c, "A", Some(id), &[], TTL, 1000).unwrap();
        // Stale agent B tries to fire SignaledDone on A's task
        let err = apply_event(
            &mut c,
            "B",
            id,
            &Event::SignaledDone {
                pr: "99".to_string(),
            },
            1001,
        );
        assert!(matches!(err, Err(QuorumError::NotHolder)));
    }

    #[test]
    fn apply_event_stale_agent_rework_pushed_rejected() {
        let (_d, mut c) = open_tmp();
        let id = create(&mut c, "boss", "t", None, 0, None, None, None, None, 1000).unwrap();
        claim(&mut c, "A", Some(id), &[], TTL, 1000).unwrap();
        apply_event(
            &mut c,
            "A",
            id,
            &Event::SignaledDone {
                pr: "99".to_string(),
            },
            1001,
        )
        .unwrap();
        claim(&mut c, "R", Some(id), &[], TTL, 1002).unwrap();
        apply_event(&mut c, "R", id, &Event::VerdictChanges, 1003).unwrap();
        // Stale agent B tries ReworkPushed on A's task
        let err = apply_event(&mut c, "B", id, &Event::ReworkPushed, 1004);
        assert!(matches!(err, Err(QuorumError::NotHolder)));
    }

    #[test]
    fn apply_event_verdict_from_non_reviewer_rejected() {
        let (_d, mut c) = open_tmp();
        let id = create(&mut c, "boss", "t", None, 0, None, None, None, None, 1000).unwrap();
        claim(&mut c, "A", Some(id), &[], TTL, 1000).unwrap();
        apply_event(
            &mut c,
            "A",
            id,
            &Event::SignaledDone {
                pr: "99".to_string(),
            },
            1001,
        )
        .unwrap();
        claim(&mut c, "R", Some(id), &[], TTL, 1002).unwrap();
        // Non-reviewer X tries to approve
        let err = apply_event(&mut c, "X", id, &Event::VerdictApprove, 1003);
        assert!(matches!(err, Err(QuorumError::NotHolder)));
        // Non-reviewer X tries to request changes
        let err = apply_event(&mut c, "X", id, &Event::VerdictChanges, 1003);
        assert!(matches!(err, Err(QuorumError::NotHolder)));
    }

    #[test]
    fn apply_event_system_events_accept_any_caller() {
        let (_d, mut c) = open_tmp();
        let id = create(&mut c, "boss", "t", None, 0, None, None, None, None, 1000).unwrap();
        claim(&mut c, "A", Some(id), &[], TTL, 1000).unwrap();
        // System agent fires AgentFailed — should succeed even though "system" isn't the assignee
        let r = apply_event(
            &mut c,
            "system",
            id,
            &Event::AgentFailed {
                reason: "crashed".to_string(),
            },
            1001,
        )
        .unwrap();
        assert_eq!(r.task.status, "open");
    }

    #[test]
    fn apply_event_signaled_done_after_reclaim_rejected() {
        let (_d, mut c) = open_tmp();
        let id = create(&mut c, "boss", "t", None, 0, None, None, None, None, 1000).unwrap();
        // A claims and works
        claim(&mut c, "A", Some(id), &[], TTL, 1000).unwrap();
        // A's lease expires (simulate via AgentFailed → open)
        apply_event(
            &mut c,
            "A",
            id,
            &Event::AgentFailed {
                reason: "lease expired".to_string(),
            },
            1001,
        )
        .unwrap();
        // B reclaims
        claim(&mut c, "B", Some(id), &[], TTL, 1002).unwrap();
        // Stale A fires SignaledDone — must be rejected
        let err = apply_event(
            &mut c,
            "A",
            id,
            &Event::SignaledDone {
                pr: "50".to_string(),
            },
            1003,
        );
        assert!(matches!(err, Err(QuorumError::NotHolder)));
        // B's SignaledDone works
        let r = apply_event(
            &mut c,
            "B",
            id,
            &Event::SignaledDone {
                pr: "51".to_string(),
            },
            1004,
        )
        .unwrap();
        assert_eq!(r.task.status, "in-review");
    }

    #[test]
    fn replacement_worker_signaled_done_with_preserved_author() {
        // Regression: task #9 — replacement worker with preserved authorship
        // (PR exists) must be able to signal done via assignee check.
        let (_d, mut c) = open_tmp();
        let id = create(&mut c, "boss", "t", None, 0, None, None, None, None, 1000).unwrap();

        // A claims → author=A, assignee=A
        claim(&mut c, "A", Some(id), &[], TTL, 1000).unwrap();

        // A signals done with PR
        apply_event(
            &mut c,
            "A",
            id,
            &Event::SignaledDone {
                pr: "50".to_string(),
            },
            1001,
        )
        .unwrap();

        // Reviewer R claims and requests changes → rework
        claim(&mut c, "R", Some(id), &[], TTL, 1002).unwrap();
        apply_event(&mut c, "R", id, &Event::VerdictChanges, 1003).unwrap();

        // A fails during rework → rework (author=A and the remediation context persist)
        apply_event(
            &mut c,
            "A",
            id,
            &Event::AgentFailed {
                reason: "crashed".to_string(),
            },
            1004,
        )
        .unwrap();

        // B receives the replacement remediation lease → assignee=B, author=A.
        let t = claim_remediation_rework(&mut c, "B", id, TTL, 1005)
            .unwrap()
            .unwrap();
        assert_eq!(t.assignee.as_deref(), Some("B"));
        assert_eq!(t.author.as_deref(), Some("A"), "author must be preserved");

        // B pushes the same remediation round — authorized by assignee, not author.
        let r = apply_event(&mut c, "B", id, &Event::ReworkPushed, 1006).unwrap();
        assert_eq!(r.task.status, "in-review");
        assert_eq!(
            r.task.author.as_deref(),
            Some("A"),
            "original author preserved through submit"
        );
    }

    #[test]
    fn replacement_worker_rework_pushed_via_capability() {
        // During Rework, assignee is restored to author by ResumeWorker.
        // A replacement worker (not the author) needs a capability to push rework.
        let (_d, mut c) = open_tmp();
        let id = create(&mut c, "boss", "t", None, 0, None, None, None, None, 1000).unwrap();

        // A claims → author=A, assignee=A
        claim(&mut c, "A", Some(id), &[], TTL, 1000).unwrap();
        apply_event(
            &mut c,
            "A",
            id,
            &Event::SignaledDone {
                pr: "50".to_string(),
            },
            1001,
        )
        .unwrap();

        // Reviewer R claims and gives changes → rework
        claim(&mut c, "R", Some(id), &[], TTL, 1002).unwrap();
        apply_event(&mut c, "R", id, &Event::VerdictChanges, 1003).unwrap();

        // ResumeWorker restored assignee to author=A.
        // B (replacement worker) pushes rework — needs capability.
        crate::capabilities::issue(&mut c, "run-b", id, "B", "worker", 1003).unwrap();
        let r = apply_event(&mut c, "B", id, &Event::ReworkPushed, 1004).unwrap();
        assert_eq!(r.task.status, "in-review");

        // Stale agent without capability must be rejected
        let err = apply_event(&mut c, "stale", id, &Event::ReworkPushed, 1005);
        assert!(err.is_err());
    }

    // ── review-only task ────────────────────────────────────────────────────

    #[test]
    fn create_with_review_pr_starts_in_review() {
        let (_d, mut c) = open_tmp();
        let id = create(
            &mut c,
            "boss",
            "review PR #50",
            None,
            100,
            None,
            None,
            None,
            Some(50),
            1000,
        )
        .unwrap();
        let t = get(&c, id).unwrap().unwrap();
        assert_eq!(t.status, "in-review");
        assert!(t.review_only);
        let refs: serde_json::Value = serde_json::from_str(t.refs.as_deref().unwrap()).unwrap();
        assert_eq!(refs["pr"], 50);
    }

    #[test]
    fn create_with_continue_pr_starts_open_without_forging_refs() {
        let (_d, mut c) = open_tmp();
        let id = super::create_with_continue_pr(
            &mut c,
            "boss",
            "continue PR #50",
            None,
            100,
            None,
            Some(r#"{"ticket":"ABC-1"}"#),
            None,
            None,
            Some(50),
            1000,
        )
        .unwrap();
        let task = get(&c, id).unwrap().unwrap();
        assert_eq!(task.status, "open");
        assert!(!task.review_only);
        assert_eq!(task.continue_pr, Some(50));
        let refs: serde_json::Value = serde_json::from_str(task.refs.as_deref().unwrap()).unwrap();
        assert_eq!(refs, serde_json::json!({"ticket":"ABC-1"}));
    }

    #[test]
    fn continue_pr_stamps_string_pr_child_and_preserves_recovery_source_on_edits() {
        let (_d, mut c) = open_tmp();
        let source = create(
            &mut c, "owner", "source", None, 0, None, None, None, None, 1,
        )
        .unwrap();
        let child = create(
            &mut c,
            "owner",
            "failed child",
            None,
            0,
            None,
            Some(r#"{"pr":"77"}"#),
            None,
            None,
            1,
        )
        .unwrap();
        c.execute("UPDATE tasks SET status='decomposed' WHERE id=?1", [source])
            .unwrap();
        c.execute("UPDATE tasks SET status='failed' WHERE id=?1", [child])
            .unwrap();
        c.execute(
            "INSERT INTO task_decompositions(
                 source_task_id,state,active,freeze_active,planned_source_revision,
                 plan_revision,accepted_plan_revision,created_at,updated_at
             ) VALUES (?1,'blocked',1,0,1,1,1,1,1)",
            [source],
        )
        .unwrap();
        let graph = c.last_insert_rowid();
        c.execute(
            "INSERT INTO task_graph_members(graph_id,task_id,local_key,plan_revision,active)
             VALUES (?1,?2,'child',1,1)",
            params![graph, child],
        )
        .unwrap();

        let recovery = create_with_continue_pr(
            &mut c,
            "owner",
            "continue child PR",
            None,
            0,
            None,
            Some(r#"{"ticket":"REC-1"}"#),
            None,
            None,
            Some(77),
            2,
        )
        .unwrap();
        let refs: serde_json::Value =
            serde_json::from_str(get(&c, recovery).unwrap().unwrap().refs.as_deref().unwrap())
                .unwrap();
        assert_eq!(refs["source_task"], child);
        assert_eq!(refs["ticket"], "REC-1");

        // A creator can replace ordinary metadata before delivery. That must
        // neither remove the daemon-stamped pair nor stop automatic recovery.
        let metadata = update(
            &mut c,
            "owner",
            recovery,
            &TaskUpdate {
                refs: Some(r#"{"ticket":"REC-2"}"#),
                expected_revision: Some(1),
                ..Default::default()
            },
            3,
        )
        .unwrap();
        let refs: serde_json::Value =
            serde_json::from_str(metadata.refs.as_deref().unwrap()).unwrap();
        assert_eq!(refs["source_task"], child);
        assert_eq!(refs["ticket"], "REC-2");

        // Classifier-invalidating content edits take the same creator refs
        // path and must preserve the recovery pair too.
        let edited = update(
            &mut c,
            "owner",
            recovery,
            &TaskUpdate {
                body: Some("continue the recovered child"),
                refs: Some(r#"{"ticket":"REC-3"}"#),
                expected_revision: Some(2),
                ..Default::default()
            },
            4,
        )
        .unwrap();
        let refs: serde_json::Value =
            serde_json::from_str(edited.refs.as_deref().unwrap()).unwrap();
        assert_eq!(refs["source_task"], child);
        assert_eq!(refs["ticket"], "REC-3");
    }

    #[test]
    fn review_only_verdict_changes_reworks() {
        // #159: review_only + changes → rework (remediation workers).
        let (_d, mut c) = open_tmp();
        let id = create(
            &mut c,
            "boss",
            "review PR #50",
            None,
            100,
            None,
            None,
            None,
            Some(50),
            1000,
        )
        .unwrap();
        claim(&mut c, "R", Some(id), &[], TTL, 1001).unwrap();
        let r = apply_event(&mut c, "R", id, &Event::VerdictChanges, 1002).unwrap();
        assert_eq!(r.task.status, "rework");
    }

    // ── update backward compat ──────────────────────────────────────────────

    #[test]
    fn release_from_working() {
        let (_d, mut c) = open_tmp();
        let id = create(&mut c, "boss", "t", None, 0, None, None, None, None, 1000).unwrap();
        claim(&mut c, "A", Some(id), &[], TTL, 1000).unwrap();
        let t = release(&mut c, "A", id, 1001).unwrap();
        assert_eq!(t.status, "open");
        assert!(t.assignee.is_none());
        assert!(!has_live_lease(&c, id, 1001));
    }

    #[test]
    fn cancel_from_working() {
        let (_d, mut c) = open_tmp();
        let id = create(&mut c, "boss", "t", None, 0, None, None, None, None, 1000).unwrap();
        claim(&mut c, "A", Some(id), &[], TTL, 1000).unwrap();
        let t = cancel(&mut c, "A", id, 1001).unwrap();
        assert_eq!(t.status, "cancelled");
        assert!(!has_live_lease(&c, id, 1001));
    }

    #[test]
    fn update_done_rejected() {
        let (_d, mut c) = open_tmp();
        let id = create(&mut c, "boss", "t", None, 0, None, None, None, None, 1000).unwrap();
        claim(&mut c, "A", Some(id), &[], TTL, 1000).unwrap();
        let err = update(
            &mut c,
            "A",
            id,
            &TaskUpdate {
                status: Some("done"),
                ..Default::default()
            },
            1001,
        );
        assert!(matches!(err, Err(QuorumError::Usage(_))));
        let t = get(&c, id).unwrap().unwrap();
        assert_eq!(t.status, "working");
    }

    #[test]
    fn update_non_holder_fails() {
        let (_d, mut c) = open_tmp();
        let id = create(&mut c, "boss", "t", None, 0, None, None, None, None, 1000).unwrap();
        claim(&mut c, "A", Some(id), &[], TTL, 1000).unwrap();
        let err = update(
            &mut c,
            "B",
            id,
            &TaskUpdate {
                status: Some("cancelled"),
                ..Default::default()
            },
            1001,
        );
        assert!(matches!(err, Err(QuorumError::NotHolder)));
    }

    #[test]
    fn update_restricted_status_rejected() {
        let (_d, mut c) = open_tmp();
        let id = create(&mut c, "boss", "t", None, 0, None, None, None, None, 1000).unwrap();
        claim(&mut c, "A", Some(id), &[], TTL, 1000).unwrap();
        let err = update(
            &mut c,
            "A",
            id,
            &TaskUpdate {
                status: Some("in-review"),
                ..Default::default()
            },
            1001,
        );
        assert!(matches!(err, Err(QuorumError::Usage(_))));
    }

    #[test]
    fn cancelled_task_with_legacy_parked_body_is_terminal() {
        let (_d, mut c) = open_tmp();
        let id = create(&mut c, "boss", "t", None, 0, None, None, None, None, 1000).unwrap();
        claim(&mut c, "A", Some(id), &[], TTL, 1000).unwrap();
        update(
            &mut c,
            "A",
            id,
            &TaskUpdate {
                status: Some("cancelled"),
                body: Some("daemon:parked:merge-blocked"),
                expected_revision: Some(1),
                ..Default::default()
            },
            1001,
        )
        .unwrap();
        assert!(matches!(
            release(&mut c, "A", id, 1002),
            Err(QuorumError::NotHolder)
        ));
        assert_eq!(get(&c, id).unwrap().unwrap().status, "cancelled");
    }

    // ── deps ────────────────────────────────────────────────────────────────

    #[test]
    fn dep_blocks_claim_until_done() {
        let (_d, mut c) = open_tmp();
        let dep = create(&mut c, "boss", "dep", None, 0, None, None, None, None, 1000).unwrap();
        let child = create(
            &mut c,
            "boss",
            "child",
            None,
            0,
            None,
            None,
            Some(&format!("[{dep}]")),
            None,
            1000,
        )
        .unwrap();
        assert!(
            claim(&mut c, "A", Some(child), &[], TTL, 1000)
                .unwrap()
                .is_none(),
            "child must not be claimable while dep is open"
        );
        claim(&mut c, "W", Some(dep), &[], TTL, 1000).unwrap();
        close_after_merge(&mut c, dep, "merged", 1001).unwrap();
        let t = claim(&mut c, "A", Some(child), &[], TTL, 1002)
            .unwrap()
            .unwrap();
        assert_eq!(t.status, "working");
    }

    #[test]
    fn cancelled_dependency_and_parked_child_stay_blocked() {
        let (_d, mut c) = open_tmp();
        let dep = create(&mut c, "boss", "dep", None, 0, None, None, None, None, 1000).unwrap();
        let child = create(
            &mut c,
            "boss",
            "child",
            None,
            0,
            None,
            None,
            Some(&format!("[{dep}]")),
            None,
            1000,
        )
        .unwrap();
        claim(&mut c, "W", Some(dep), &[], TTL, 1000).unwrap();
        cancel(&mut c, "W", dep, 1001).unwrap();
        // Child is blocked (dep is cancelled, not done)
        assert!(!get(&c, child).unwrap().unwrap().ready);
        assert!(matches!(
            release(&mut c, "boss", dep, 1003),
            Err(QuorumError::NotHolder)
        ));
        // Task #473: cancelled dep is unsatisfiable — `retry_parked` refuses
        // rather than silently restoring a task the sweep would re-park on
        // the next tick. The child stays failed/parked; only a `depends_on`
        // edit or explicit close clears the disposition.
        assert!(retry_parked(&mut c, child, "boss", true, 1004)
            .unwrap()
            .is_none());
        let child_row = get(&c, child).unwrap().unwrap();
        assert_eq!(child_row.status, "failed");
        assert!(claim(&mut c, "A", Some(child), &[], TTL, 1005)
            .unwrap()
            .is_none());
    }

    #[test]
    fn edit_depends_on_unblocks_stuck_child() {
        let (_d, mut c) = open_tmp();
        let dep = create(&mut c, "boss", "dep", None, 0, None, None, None, None, 1000).unwrap();
        let child = create(
            &mut c,
            "boss",
            "child",
            None,
            0,
            None,
            None,
            Some(&format!("[{dep}]")),
            None,
            1000,
        )
        .unwrap();
        claim(&mut c, "W", Some(dep), &[], TTL, 1000).unwrap();
        cancel(&mut c, "W", dep, 1001).unwrap();
        // child is blocked (dep is cancelled, not done)
        assert!(!get(&c, child).unwrap().unwrap().ready);
        // Corrective metadata edits are allowed while parked.
        let updated = update(
            &mut c,
            "boss",
            child,
            &TaskUpdate {
                depends_on: Some("[]"),
                expected_revision: Some(1),
                ..Default::default()
            },
            1003,
        )
        .unwrap();
        assert!(updated.ready);
        assert_eq!(updated.depends_on.as_deref(), Some("[]"));
        assert_eq!(updated.status, "failed");
        let resumed = retry_parked(&mut c, child, "boss", true, 1003)
            .unwrap()
            .unwrap();
        assert_eq!(resumed.status, "open");
        assert!(
            !classification_is_complete(&resumed.refs),
            "dependency edits must invalidate the old classifier envelope"
        );
        assert!(
            claim(&mut c, "A", Some(child), &[], TTL, 1004)
                .unwrap()
                .is_none(),
            "clearing dependencies does not bypass fresh classification"
        );
        crate::classify::store_classifications(
            &mut c,
            &[crate::classify::TaskClassification {
                task_id: child,
                cx_est: 3,
                size: "M".into(),
                size_reason: "bounded test classification rationale".into(),
                ready: true,
                not_ready_reason: None,
                duplicate_of: vec![],
                risk_flags: vec![],
            }],
            "test:v2",
            1004,
        )
        .unwrap();
        // Fresh classification restores eligibility after the dependency edit.
        let t = claim(&mut c, "A", Some(child), &[], TTL, 1004)
            .unwrap()
            .expect("freshly classified child with cleared deps should be claimable");
        assert_eq!(t.status, "working");
    }

    #[test]
    fn cancelled_task_cannot_be_reopened() {
        let (_d, mut c) = open_tmp();
        let id = create(&mut c, "boss", "t", None, 0, None, None, None, None, 1000).unwrap();
        claim(&mut c, "A", Some(id), &[], TTL, 1000).unwrap();
        cancel(&mut c, "A", id, 1001).unwrap();
        assert!(matches!(
            release(&mut c, "boss", id, 1002),
            Err(QuorumError::NotHolder)
        ));
        assert_eq!(get(&c, id).unwrap().unwrap().status, "cancelled");
    }

    #[test]
    fn update_depends_on_edits_deps() {
        let (_d, mut c) = open_tmp();
        let dep1 = create(
            &mut c, "boss", "dep1", None, 0, None, None, None, None, 1000,
        )
        .unwrap();
        let _dep2 = create(
            &mut c, "boss", "dep2", None, 0, None, None, None, None, 1000,
        )
        .unwrap();
        let child = create(
            &mut c,
            "boss",
            "child",
            None,
            0,
            None,
            None,
            Some(&format!("[{dep1}]")),
            None,
            1000,
        )
        .unwrap();
        // Child depends on dep1 — not ready
        let t = get(&c, child).unwrap().unwrap();
        assert!(!t.ready);
        // Creator edits deps to point at dep2 (already done? no, but let's clear deps)
        let t = update(
            &mut c,
            "boss",
            child,
            &TaskUpdate {
                depends_on: Some("[]"),
                expected_revision: Some(1),
                ..Default::default()
            },
            1001,
        )
        .unwrap();
        assert!(t.ready);
        assert_eq!(t.depends_on.as_deref(), Some("[]"));
    }

    #[test]
    fn update_depends_on_rejects_non_creator_non_assignee() {
        let (_d, mut c) = open_tmp();
        let id = create(
            &mut c,
            "boss",
            "t",
            None,
            0,
            None,
            None,
            Some("[999]"),
            None,
            1000,
        )
        .unwrap();
        let err = update(
            &mut c,
            "rando",
            id,
            &TaskUpdate {
                depends_on: Some("[]"),
                expected_revision: Some(1),
                ..Default::default()
            },
            1001,
        );
        assert!(matches!(err, Err(QuorumError::NotHolder)));
    }

    // ── close_after_merge ───────────────────────────────────────────────────

    #[test]
    fn close_after_merge_sets_done() {
        let (_d, mut c) = open_tmp();
        let id = create(&mut c, "boss", "t", None, 0, None, None, None, None, 1000).unwrap();
        claim(&mut c, "A", Some(id), &[], TTL, 1000).unwrap();
        let changed = close_after_merge(&mut c, id, "merged", 1001).unwrap();
        assert!(changed);
        let t = get(&c, id).unwrap().unwrap();
        assert_eq!(t.status, "done");
        assert!(!has_live_lease(&c, id, 1001));
    }

    #[test]
    fn close_after_merge_preserves_body() {
        let (_d, mut c) = open_tmp();
        let original_body = "implement the flux capacitor with detailed design notes";
        let id = create(
            &mut c,
            "boss",
            "t",
            Some(original_body),
            0,
            None,
            None,
            None,
            None,
            1000,
        )
        .unwrap();
        claim(&mut c, "A", Some(id), &[], TTL, 1000).unwrap();
        let merge_note = "daemon: PR #999 merged on restart recovery (approved by R, #228)";
        let changed = close_after_merge(&mut c, id, merge_note, 1001).unwrap();
        assert!(changed);
        let t = get(&c, id).unwrap().unwrap();
        assert_eq!(t.status, "done");
        assert_eq!(
            t.body.as_deref(),
            Some(original_body),
            "body must be byte-exact preserved"
        );
        let td = get_with_notes(&c, id).unwrap().unwrap();
        assert!(
            td.notes.iter().any(|n| n.body.contains("PR #999")),
            "merge evidence must appear as a task note"
        );
    }

    #[test]
    fn close_after_merge_idempotent() {
        let (_d, mut c) = open_tmp();
        let id = create(&mut c, "boss", "t", None, 0, None, None, None, None, 1000).unwrap();
        claim(&mut c, "A", Some(id), &[], TTL, 1000).unwrap();
        close_after_merge(&mut c, id, "merged", 1001).unwrap();
        let changed = close_after_merge(&mut c, id, "merged", 1002).unwrap();
        assert!(!changed, "already done — should be idempotent");
    }

    #[test]
    fn close_after_merge_idempotent_no_duplicate_notes() {
        let (_d, mut c) = open_tmp();
        let id = create(
            &mut c,
            "boss",
            "t",
            Some("original"),
            0,
            None,
            None,
            None,
            None,
            1000,
        )
        .unwrap();
        claim(&mut c, "A", Some(id), &[], TTL, 1000).unwrap();
        close_after_merge(&mut c, id, "merged", 1001).unwrap();
        close_after_merge(&mut c, id, "merged", 1002).unwrap();
        let td = get_with_notes(&c, id).unwrap().unwrap();
        let merge_notes: Vec<_> = td
            .notes
            .iter()
            .filter(|n| n.body.contains("merged"))
            .collect();
        assert_eq!(
            merge_notes.len(),
            1,
            "idempotent call must not duplicate notes"
        );
    }

    // ── close_manual ────────────────────────────────────────────────────────

    #[test]
    fn close_manual_from_working() {
        let (_d, mut c) = open_tmp();
        let id = create(&mut c, "boss", "t", None, 0, None, None, None, None, 1000).unwrap();
        claim(&mut c, "A", Some(id), &[], TTL, 1000).unwrap();
        let t = close_manual(&mut c, "owner", id, "fixed elsewhere", None, 1001)
            .unwrap()
            .unwrap();
        assert_eq!(t.status, "done");
        assert!(t.assignee.is_none());
        assert!(!has_live_lease(&c, id, 1001));
        // Verify note was appended
        let td = get_with_notes(&c, id).unwrap().unwrap();
        assert!(td.notes.iter().any(|n| n.body.contains("fixed elsewhere")));
    }

    #[test]
    fn close_manual_from_open() {
        let (_d, mut c) = open_tmp();
        let id = create(&mut c, "boss", "t", None, 0, None, None, None, None, 1000).unwrap();
        let t = close_manual(&mut c, "owner", id, "obsolete", None, 1001)
            .unwrap()
            .unwrap();
        assert_eq!(t.status, "done");
    }

    #[test]
    fn close_manual_already_terminal_is_none() {
        let (_d, mut c) = open_tmp();
        let id = create(&mut c, "boss", "t", None, 0, None, None, None, None, 1000).unwrap();
        claim(&mut c, "A", Some(id), &[], TTL, 1000).unwrap();
        cancel(&mut c, "A", id, 1001).unwrap();
        assert!(
            close_manual(&mut c, "owner", id, "too late", None, 1002)
                .unwrap()
                .is_none(),
            "already cancelled — should return None"
        );
    }

    #[test]
    fn close_manual_from_failed_unblocks_dependents() {
        let (_d, mut c) = open_tmp();
        let dep = create(&mut c, "boss", "dep", None, 0, None, None, None, None, 1000).unwrap();
        let child = create(
            &mut c,
            "boss",
            "child",
            None,
            0,
            None,
            None,
            Some(&format!("[{dep}]")),
            None,
            1000,
        )
        .unwrap();
        c.execute("UPDATE tasks SET status='failed' WHERE id=?1", params![dep])
            .unwrap();
        assert!(!get(&c, child).unwrap().unwrap().ready);

        let t = close_manual(&mut c, "owner", dep, "PR merged by hand", None, 1001)
            .unwrap()
            .unwrap();
        assert_eq!(t.status, "done");
        assert!(
            compute_ready(&c, &get(&c, child).unwrap().unwrap().depends_on).unwrap(),
            "dependent must become ready once the failed head closes to done"
        );
    }

    #[test]
    fn close_manual_reactivates_the_named_generated_child_failure_hold() {
        let (_d, mut c) = open_tmp();
        let source = create(
            &mut c, "owner", "source", None, 0, None, None, None, None, 1,
        )
        .unwrap();
        let resolved = create(
            &mut c,
            "owner",
            "resolved child",
            None,
            0,
            None,
            None,
            None,
            None,
            1,
        )
        .unwrap();
        let sibling = create(
            &mut c,
            "owner",
            "pending sibling",
            None,
            0,
            None,
            Some(
                r#"{"cx_est":2,"cx_size":"S","cx_ready":true,"cx_not_ready_reason":null,"cx_by":"test:v2"}"#,
            ),
            None,
            None,
            1,
        )
        .unwrap();
        c.execute("UPDATE tasks SET status='decomposed' WHERE id=?1", [source])
            .unwrap();
        c.execute("UPDATE tasks SET status='failed' WHERE id=?1", [resolved])
            .unwrap();
        c.execute(
            "INSERT INTO task_decompositions(
                 source_task_id,state,active,freeze_active,planned_source_revision,
                 plan_revision,accepted_plan_revision,hold_code,hold_summary,created_at,updated_at
             ) VALUES (?1,'blocked',1,0,1,1,1,'generated-child-failed',?2,1,1)",
            params![
                source,
                serde_json::json!({"affected_task": resolved, "reason": "worker failed"})
                    .to_string()
            ],
        )
        .unwrap();
        let graph = c.last_insert_rowid();
        c.execute(
            "INSERT INTO task_graph_members(graph_id,task_id,local_key,plan_revision,active)
             VALUES (?1,?2,'resolved',1,1),(?1,?3,'sibling',1,1)",
            params![graph, resolved, sibling],
        )
        .unwrap();

        close_manual(&mut c, "owner", resolved, "merged by hand", None, 2)
            .unwrap()
            .unwrap();

        let graph_state: (String, Option<String>, Option<String>) = c
            .query_row(
                "SELECT state,hold_code,hold_summary FROM task_decompositions WHERE id=?1",
                [graph],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .unwrap();
        assert_eq!(graph_state, ("active".into(), None, None));
        assert!(
            list_implementation_ready_open(&c)
                .unwrap()
                .iter()
                .any(|task| task.id == sibling),
            "the formerly held sibling must dispatch on the next daemon tick"
        );
        assert_eq!(
            claim(&mut c, "worker", Some(sibling), &[], TTL, 3)
                .unwrap()
                .map(|task| task.id),
            Some(sibling)
        );
        let unblocked: i64 = c
            .query_row(
                "SELECT count(*) FROM events
                 WHERE kind='task_graph_unblocked' AND subject=?1",
                [lease_target(resolved)],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(unblocked, 1);
    }

    #[test]
    fn close_manual_does_not_clear_another_childs_generated_failure_hold() {
        let (_d, mut c) = open_tmp();
        let source = create(
            &mut c, "owner", "source", None, 0, None, None, None, None, 1,
        )
        .unwrap();
        let named = create(
            &mut c,
            "owner",
            "named failed child",
            None,
            0,
            None,
            None,
            None,
            None,
            1,
        )
        .unwrap();
        let closed = create(
            &mut c,
            "owner",
            "other failed child",
            None,
            0,
            None,
            None,
            None,
            None,
            1,
        )
        .unwrap();
        let sibling = create(
            &mut c,
            "owner",
            "pending sibling",
            None,
            0,
            None,
            Some(
                r#"{"cx_est":2,"cx_size":"S","cx_ready":true,"cx_not_ready_reason":null,"cx_by":"test:v2"}"#,
            ),
            None,
            None,
            1,
        )
        .unwrap();
        c.execute("UPDATE tasks SET status='decomposed' WHERE id=?1", [source])
            .unwrap();
        c.execute(
            "UPDATE tasks SET status='failed' WHERE id IN (?1,?2)",
            params![named, closed],
        )
        .unwrap();
        c.execute(
            "INSERT INTO task_decompositions(
                 source_task_id,state,active,freeze_active,planned_source_revision,
                 plan_revision,accepted_plan_revision,hold_code,hold_summary,created_at,updated_at
             ) VALUES (?1,'blocked',1,0,1,1,1,'generated-child-failed',?2,1,1)",
            params![
                source,
                serde_json::json!({"affected_task": named, "reason": "worker failed"}).to_string()
            ],
        )
        .unwrap();
        let graph = c.last_insert_rowid();
        c.execute(
            "INSERT INTO task_graph_members(graph_id,task_id,local_key,plan_revision,active)
             VALUES (?1,?2,'named',1,1),(?1,?3,'closed',1,1),(?1,?4,'sibling',1,1)",
            params![graph, named, closed, sibling],
        )
        .unwrap();

        close_manual(&mut c, "owner", closed, "fixed elsewhere", None, 2)
            .unwrap()
            .unwrap();

        let graph_state: (String, String) = c
            .query_row(
                "SELECT state,hold_code FROM task_decompositions WHERE id=?1",
                [graph],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!(
            graph_state,
            ("blocked".into(), "generated-child-failed".into())
        );
        assert!(
            !list_implementation_ready_open(&c)
                .unwrap()
                .iter()
                .any(|task| task.id == sibling),
            "a close unrelated to the held child must not release the graph"
        );
        let unblocked: i64 = c
            .query_row(
                "SELECT count(*) FROM events WHERE kind='task_graph_unblocked'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(unblocked, 0);
    }

    fn insert_held_graph(c: &Connection, source: i64, hold_code: &str, updated_at: i64) -> i64 {
        c.execute(
            "INSERT INTO task_decompositions(
                 source_task_id,state,active,freeze_active,planned_source_revision,
                 hold_code,hold_summary,created_at,updated_at)
             VALUES (?1,'held',0,0,1,?2,'bounded hold summary',?3,?3)",
            params![source, hold_code, updated_at],
        )
        .unwrap();
        c.last_insert_rowid()
    }

    /// Every row a rejected manual close must leave untouched.
    fn close_manual_snapshot(c: &Connection) -> String {
        c.query_row(
            "SELECT json_object(
                 'tasks',(SELECT json_group_array(json_array(id,status,assignee,updated_at,
                                                           completion_provenance,refs))
                          FROM tasks),
                 'graphs',(SELECT json_group_array(json_array(id,state,active,freeze_active,
                                                            hold_code,hold_summary,updated_at))
                           FROM task_decompositions),
                 'members',(SELECT json_group_array(json_array(graph_id,task_id,active))
                            FROM task_graph_members),
                 'notes',(SELECT count(*) FROM task_notes),
                 'events',(SELECT count(*) FROM events),
                 'errors',(SELECT count(*) FROM errors))",
            [],
            |row| row.get(0),
        )
        .unwrap()
    }

    #[test]
    fn close_manual_cancels_childless_held_graph_and_keeps_hold_evidence() {
        let (_d, mut c) = open_tmp();
        let source = create(
            &mut c, "owner", "source", None, 0, None, None, None, None, 1,
        )
        .unwrap();
        let graph = insert_held_graph(&c, source, "proposal-attempts-exhausted", 1);
        assert_eq!(
            crate::stats::stats(&c, 1, 300)
                .unwrap()
                .decomposition
                .map(|view| view.graph_id),
            Some(graph),
            "precondition: the held graph is visible in status"
        );

        let task = close_manual(&mut c, "owner", source, "done by hand", None, 50)
            .unwrap()
            .unwrap();
        assert_eq!(task.status, "done");

        let row: (String, i64, i64, Option<String>, Option<String>, i64) = c
            .query_row(
                "SELECT state,active,freeze_active,hold_code,hold_summary,updated_at
                 FROM task_decompositions WHERE id=?1",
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
            row,
            (
                "cancelled".into(),
                0,
                0,
                Some("proposal-attempts-exhausted".into()),
                Some("bounded hold summary".into()),
                50
            )
        );
        let event_body: String = c
            .query_row(
                "SELECT body FROM events WHERE kind='task_graph_cancelled' AND subject=?1",
                [lease_target(source)],
                |row| row.get(0),
            )
            .unwrap();
        assert!(
            event_body.contains(&format!("graph #{graph}")),
            "{event_body}"
        );
        assert!(
            crate::stats::stats(&c, 50, 300)
                .unwrap()
                .decomposition
                .is_none(),
            "status must no longer report the cancelled held graph"
        );
        let errors: i64 = c
            .query_row("SELECT count(*) FROM errors", [], |row| row.get(0))
            .unwrap();
        assert_eq!(errors, 0);
    }

    #[test]
    fn held_graph_cancellation_is_a_noop_when_the_graph_is_no_longer_held() {
        let (_d, mut c) = open_tmp();
        let source = create(
            &mut c, "owner", "source", None, 0, None, None, None, None, 1,
        )
        .unwrap();
        let graph = insert_held_graph(&c, source, "proposal-attempts-exhausted", 1);
        // A concurrent writer reactivated the graph before the guarded UPDATE.
        c.execute(
            "UPDATE task_decompositions SET state='planning',freeze_active=1 WHERE id=?1",
            [graph],
        )
        .unwrap();
        let tx = c.transaction().unwrap();
        let cancelled =
            crate::decomposition::cancel_held_graph_after_source_manual_close(&tx, source, 5)
                .unwrap();
        tx.commit().unwrap();
        assert!(cancelled.is_empty());
        let (state, updated_at): (String, i64) = c
            .query_row(
                "SELECT state,updated_at FROM task_decompositions WHERE id=?1",
                [graph],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!((state.as_str(), updated_at), ("planning", 1));
        let (events, errors): (i64, i64) = c
            .query_row(
                "SELECT (SELECT count(*) FROM events WHERE kind='task_graph_cancelled'),
                        (SELECT count(*) FROM errors)",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!((events, errors), (0, 0));
    }

    #[test]
    fn close_manual_rejects_held_graph_source_with_unfinished_members() {
        let (_d, mut c) = open_tmp();
        let source = create(
            &mut c, "owner", "source", None, 0, None, None, None, None, 1,
        )
        .unwrap();
        let done_member =
            create(&mut c, "owner", "done", None, 0, None, None, None, None, 1).unwrap();
        let open_member =
            create(&mut c, "owner", "open", None, 0, None, None, None, None, 1).unwrap();
        c.execute("UPDATE tasks SET status='done' WHERE id=?1", [done_member])
            .unwrap();
        let graph = insert_held_graph(&c, source, "generated-child-failed", 1);
        c.execute(
            "INSERT INTO task_graph_members(graph_id,task_id,local_key,plan_revision,active)
             VALUES (?1,?2,'done',1,0),(?1,?3,'open',1,0)",
            params![graph, done_member, open_member],
        )
        .unwrap();
        let before = close_manual_snapshot(&c);

        let error = close_manual(&mut c, "owner", source, "obsolete", None, 5).unwrap_err();
        let QuorumError::Usage(message) = error else {
            panic!("expected a usage rejection, got {error:?}");
        };
        assert_eq!(
            message,
            "active decomposition sources cannot be manually closed; cancel the source graph"
        );
        assert_eq!(
            close_manual_snapshot(&c),
            before,
            "rejection must not mutate"
        );
    }

    #[test]
    fn close_manual_still_rejects_blocked_graph_source_without_mutation() {
        let (_d, mut c) = open_tmp();
        let source = create(
            &mut c, "owner", "source", None, 0, None, None, None, None, 1,
        )
        .unwrap();
        c.execute("UPDATE tasks SET status='decomposed' WHERE id=?1", [source])
            .unwrap();
        c.execute(
            "INSERT INTO task_decompositions(
                 source_task_id,state,active,freeze_active,planned_source_revision,
                 plan_revision,accepted_plan_revision,hold_code,hold_summary,created_at,updated_at
             ) VALUES (?1,'blocked',1,0,1,1,1,'generated-child-failed','held',1,1)",
            [source],
        )
        .unwrap();
        let before = close_manual_snapshot(&c);

        let error = close_manual(&mut c, "owner", source, "obsolete", None, 5).unwrap_err();
        assert!(matches!(error, QuorumError::Usage(_)), "{error:?}");
        assert_eq!(
            close_manual_snapshot(&c),
            before,
            "rejection must not mutate"
        );
    }

    #[test]
    fn close_manual_leaves_unrelated_failed_source_held_graph_retryable() {
        let (_d, mut c) = open_tmp();
        let failed_source = create(
            &mut c,
            "owner",
            "failed source",
            None,
            0,
            None,
            None,
            None,
            None,
            1,
        )
        .unwrap();
        let unrelated = create(
            &mut c,
            "owner",
            "unrelated",
            None,
            0,
            None,
            None,
            None,
            None,
            1,
        )
        .unwrap();
        c.execute(
            "UPDATE tasks SET status='failed' WHERE id=?1",
            [failed_source],
        )
        .unwrap();
        let max_provider = crate::decomposition::MAX_PROVIDER_FAILURES;
        c.execute(
            "INSERT INTO task_decompositions(
                 source_task_id,state,planned_source_revision,provider_failures,
                 hold_code,hold_summary,created_at,updated_at)
             VALUES (?1,'held',1,?2,'provider-attempts-exhausted','bounded',1,1)",
            params![failed_source, max_provider],
        )
        .unwrap();
        let graph = c.last_insert_rowid();
        for ordinal in 1..=max_provider {
            c.execute(
                "INSERT INTO decomposition_attempts(
                     graph_id,source_revision,kind,ordinal,retry_generation,
                     reason_code,summary,created_at)
                 VALUES (?1,1,'provider',?2,0,'provider-failure','bounded',1)",
                params![graph, ordinal],
            )
            .unwrap();
        }
        let view = crate::stats::stats(&c, 1, 300)
            .unwrap()
            .decomposition
            .unwrap();
        assert!(view.retryable_planning_hold, "precondition: retryable hold");

        close_manual(&mut c, "owner", unrelated, "obsolete", None, 5)
            .unwrap()
            .unwrap();

        let (state, updated_at): (String, i64) = c
            .query_row(
                "SELECT state,updated_at FROM task_decompositions WHERE id=?1",
                [graph],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!((state.as_str(), updated_at), ("held", 1));
        let view = crate::stats::stats(&c, 5, 300)
            .unwrap()
            .decomposition
            .unwrap();
        assert_eq!(view.graph_id, graph);
        assert_eq!(view.graph_state, "held");
        assert!(
            view.retryable_planning_hold,
            "the held graph stays retryable"
        );
    }

    #[test]
    fn close_manual_emits_distinct_event() {
        let (_d, mut c) = open_tmp();
        let id = create(&mut c, "boss", "t", None, 0, None, None, None, None, 1000).unwrap();
        claim(&mut c, "A", Some(id), &[], TTL, 1000).unwrap();
        close_manual(&mut c, "owner", id, "merged by hand", None, 1001).unwrap();
        let events = crate::events::list(&c, 0, Some(&lease_target(id)), 100, 2000).unwrap();
        assert!(
            events.iter().any(|e| e.kind == "task_closed_manual"),
            "must emit task_closed_manual event"
        );
        assert!(
            !events.iter().any(|e| e.kind == "task_done" && e.ts == 1001),
            "must NOT emit task_done"
        );
    }

    #[test]
    fn dependency_closed_manually_requires_done_manual_provenance() {
        let (_d, mut c) = open_tmp();
        let manual = create(&mut c, "boss", "m", None, 0, None, None, None, None, 1000).unwrap();
        let merged = create(&mut c, "boss", "d", None, 0, None, None, None, None, 1000).unwrap();
        let open = create(&mut c, "boss", "o", None, 0, None, None, None, None, 1000).unwrap();
        assert!(!dependency_closed_manually(&c, manual).unwrap());
        c.execute("UPDATE tasks SET status='failed' WHERE id=?1", [manual])
            .unwrap();
        close_manual(&mut c, "owner", manual, "landed elsewhere", None, 1001).unwrap();
        c.execute(
            "UPDATE tasks SET status='done',completion_provenance=?2 WHERE id=?1",
            params![merged, COMPLETION_PROVENANCE_MERGED],
        )
        .unwrap();

        assert!(dependency_closed_manually(&c, manual).unwrap());
        assert!(!dependency_closed_manually(&c, merged).unwrap());
        assert!(!dependency_closed_manually(&c, open).unwrap());
        assert!(!dependency_closed_manually(&c, 9_999).unwrap());
        // The record must survive event expiry: provenance, not the event, is
        // the durable manual-close witness.
        c.execute("DELETE FROM events", []).unwrap();
        assert!(dependency_closed_manually(&c, manual).unwrap());
        // A task reopened out of `done` is no longer a satisfied dependency.
        c.execute("UPDATE tasks SET status='open' WHERE id=?1", [manual])
            .unwrap();
        assert!(!dependency_closed_manually(&c, manual).unwrap());
    }

    // ── notes ───────────────────────────────────────────────────────────────

    #[test]
    fn add_note_and_get_with_notes() {
        let (_d, mut c) = open_tmp();
        let id = create(&mut c, "boss", "t", None, 0, None, None, None, None, 1000).unwrap();
        let nid = add_note(&mut c, "A", id, "hello", 1001).unwrap().unwrap();
        assert!(nid > 0);
        let td = get_with_notes(&c, id).unwrap().unwrap();
        assert_eq!(td.notes.len(), 1);
        assert_eq!(td.notes[0].body, "hello");
    }

    #[test]
    fn add_note_nonexistent_task_is_none() {
        let (_d, mut c) = open_tmp();
        assert!(add_note(&mut c, "A", 999, "x", 1000).unwrap().is_none());
    }

    // ── list ────────────────────────────────────────────────────────────────

    #[test]
    fn list_filters_by_status() {
        let (_d, mut c) = open_tmp();
        create(&mut c, "boss", "t1", None, 0, None, None, None, None, 1000).unwrap();
        let id2 = create(&mut c, "boss", "t2", None, 0, None, None, None, None, 1000).unwrap();
        claim(&mut c, "A", Some(id2), &[], TTL, 1000).unwrap();
        let open = list(&c, Some("open"), None, None).unwrap();
        assert_eq!(open.len(), 1);
        assert_eq!(open[0].status, "open");
        let working = list(&c, Some("working"), None, None).unwrap();
        assert_eq!(working.len(), 1);
        assert_eq!(working[0].status, "working");
    }

    // ── full happy-path lifecycle ────────────────────────────────────────────

    #[test]
    fn full_lifecycle_open_to_done() {
        let (_d, mut c) = open_tmp();
        let id = create(
            &mut c, "boss", "feature", None, 5, None, None, None, None, 1000,
        )
        .unwrap();

        // open → working (claim)
        let t = claim(&mut c, "worker", Some(id), &[], TTL, 1001)
            .unwrap()
            .unwrap();
        assert_eq!(t.status, "working");
        assert_eq!(t.author.as_deref(), Some("worker"));

        // working → in-review (SignaledDone)
        let r = apply_event(
            &mut c,
            "worker",
            id,
            &Event::SignaledDone {
                pr: "100".to_string(),
            },
            1002,
        )
        .unwrap();
        assert_eq!(r.task.status, "in-review");

        // attach reviewer
        let t = claim(&mut c, "reviewer", Some(id), &[], TTL, 1003)
            .unwrap()
            .unwrap();
        assert_eq!(t.reviewer.as_deref(), Some("reviewer"));

        // in-review → merging (VerdictApprove)
        let r = apply_event(&mut c, "reviewer", id, &Event::VerdictApprove, 1004).unwrap();
        assert_eq!(r.task.status, "merging");

        // merging → done (MergeSucceeded)
        let r = apply_event(&mut c, "system", id, &Event::MergeSucceeded, 1005).unwrap();
        assert_eq!(r.task.status, "done");
    }

    #[test]
    fn direct_claim_routes_moderate_l_and_all_continuation_sizes() {
        let (_d, mut conn) = open_tmp();
        let moderate_l = create(
            &mut conn,
            "owner",
            "moderate large",
            None,
            100,
            None,
            Some(r#"{"cx_est":3,"cx_size":"L"}"#),
            None,
            None,
            1,
        )
        .unwrap();
        let boundary_l = create(
            &mut conn,
            "owner",
            "boundary large",
            None,
            50,
            None,
            Some(r#"{"cx_est":4,"cx_size":"L"}"#),
            None,
            None,
            2,
        )
        .unwrap();
        let complex_l = create(
            &mut conn,
            "owner",
            "complex large",
            None,
            1,
            None,
            Some(r#"{"cx_est":5,"cx_size":"L"}"#),
            None,
            None,
            3,
        )
        .unwrap();

        let moderate_refs = get(&conn, moderate_l).unwrap().unwrap().refs;
        assert!(classification_is_complete(&moderate_refs));
        assert!(classification_is_dispatchable(
            &moderate_refs,
            false,
            None,
            false
        ));
        // L at complexity 4 is now directly dispatchable; only L at complexity 5
        // (and every XL) stays outside automatic dispatch.
        let boundary_refs = get(&conn, boundary_l).unwrap().unwrap().refs;
        assert!(classification_is_dispatchable(
            &boundary_refs,
            false,
            None,
            false
        ));
        assert!(claim(&mut conn, "moderate", Some(moderate_l), &[], TTL, 3)
            .unwrap()
            .is_some());
        assert!(claim(&mut conn, "boundary", Some(boundary_l), &[], TTL, 5)
            .unwrap()
            .is_some());
        assert!(claim(&mut conn, "complex", Some(complex_l), &[], TTL, 4)
            .unwrap()
            .is_none());

        let untouched = get(&conn, complex_l).unwrap().unwrap();
        assert_eq!(untouched.status, "open");
        assert_eq!(untouched.assignee, None);
        assert!(!has_live_lease(&conn, complex_l, 4));

        for (index, size) in ["S", "M", "L", "XL"].into_iter().enumerate() {
            let id = create_with_continue_pr(
                &mut conn,
                "owner",
                &format!("continue {size}"),
                None,
                1,
                None,
                Some(&format!(
                    r#"{{"cx_est":5,"cx_size":"{size}","cx_ready":true,"cx_not_ready_reason":null}}"#
                )),
                None,
                None,
                Some(100 + index as i64),
                10 + index as i64,
            )
            .unwrap();
            let task = get(&conn, id).unwrap().unwrap();
            assert!(classification_is_dispatchable(
                &task.refs,
                task.review_only,
                task.continue_pr,
                task.terminal_leaf,
            ));
            assert!(claim(
                &mut conn,
                &format!("continue-{size}"),
                Some(id),
                &[],
                TTL,
                20 + index as i64,
            )
            .unwrap()
            .is_some());
        }
    }

    #[test]
    fn rework_cycle() {
        let (_d, mut c) = open_tmp();
        let id = create(&mut c, "boss", "t", None, 0, None, None, None, None, 1000).unwrap();
        claim(&mut c, "W", Some(id), &[], TTL, 1000).unwrap();
        apply_event(
            &mut c,
            "W",
            id,
            &Event::SignaledDone {
                pr: "1".to_string(),
            },
            1001,
        )
        .unwrap();
        claim(&mut c, "R", Some(id), &[], TTL, 1002).unwrap();

        // First rework
        let r = apply_event(&mut c, "R", id, &Event::VerdictChanges, 1003).unwrap();
        assert_eq!(r.task.status, "rework");
        assert_eq!(r.task.rework_round, 1);

        // Push rework
        let r = apply_event(&mut c, "W", id, &Event::ReworkPushed, 1004).unwrap();
        assert_eq!(r.task.status, "in-review");

        // Second round — approve
        let r = apply_event(&mut c, "R", id, &Event::VerdictApprove, 1005).unwrap();
        assert_eq!(r.task.status, "merging");
    }

    // ── validate inputs ─────────────────────────────────────────────────────

    #[test]
    fn invalid_depends_on_rejected() {
        let (_d, mut c) = open_tmp();
        let err = create(
            &mut c,
            "boss",
            "t",
            None,
            0,
            None,
            None,
            Some("not-json"),
            None,
            1000,
        );
        assert!(matches!(err, Err(QuorumError::Usage(_))));
    }

    #[test]
    fn invalid_labels_rejected() {
        let (_d, mut c) = open_tmp();
        let err = create(
            &mut c,
            "boss",
            "t",
            None,
            0,
            Some("not-json"),
            None,
            None,
            None,
            1000,
        );
        assert!(matches!(err, Err(QuorumError::Usage(_))));
    }

    // ── metadata update ─────────────────────────────────────────────────────

    // ── effect dispatch: NotifyOwner + PostFindingsNote ────────────────────

    #[test]
    fn rework_cap_exceeded_posts_alert_to_creator() {
        let (_d, mut c) = open_tmp();
        let id = create(&mut c, "boss", "t", None, 0, None, None, None, None, 1000).unwrap();
        claim(&mut c, "A", Some(id), &[], TTL, 1000).unwrap();
        apply_event(
            &mut c,
            "A",
            id,
            &Event::SignaledDone {
                pr: "99".to_string(),
            },
            1001,
        )
        .unwrap();
        claim(&mut c, "R", Some(id), &[], TTL, 1002).unwrap();
        c.execute(
            "UPDATE tasks SET rework_round=?1 WHERE id=?2",
            params![crate::lifecycle::REWORK_CAP as i64, id],
        )
        .unwrap();

        let r = apply_event(&mut c, "R", id, &Event::VerdictChanges, 1003).unwrap();
        assert_eq!(r.task.status, "failed");
        assert!(r
            .effects
            .iter()
            .any(|e| matches!(e, Effect::NotifyOwner { .. })));

        let msgs = crate::feed::peek(&c, None, None, 10, 1003).unwrap();
        let alert = msgs
            .iter()
            .find(|m| m.kind == "alert" && m.recipient.as_deref() == Some("owner"))
            .expect("alert message to creator missing");
        assert!(
            alert.body.contains("rework cap"),
            "alert body should mention rework cap: {}",
            alert.body
        );
        assert!(
            alert.body.contains("rework cap (7) exceeded"),
            "alert body should report the configured cap: {}",
            alert.body
        );
        assert!(alert
            .refs
            .as_deref()
            .unwrap()
            .contains(&format!("task:{id}")));
    }

    #[test]
    fn review_only_verdict_changes_enters_rework() {
        // #159: review_only + changes → rework (remediation workers spawn).
        let (_d, mut c) = open_tmp();
        let id = create(
            &mut c,
            "boss",
            "review PR #50",
            None,
            100,
            None,
            None,
            None,
            Some(50),
            1000,
        )
        .unwrap();
        claim(&mut c, "R", Some(id), &[], TTL, 1001).unwrap();

        let r = apply_event(&mut c, "R", id, &Event::VerdictChanges, 1002).unwrap();
        assert_eq!(r.task.status, "rework");
        assert!(r.effects.contains(&Effect::IncrementReworkRound));
        assert!(r.effects.contains(&Effect::ResumeWorker));
    }

    // ── review-only / no-rework (`task-create --review-only`) ──────────────

    const CLASSIFIED_REFS: &str = r#"{"cx_est":3,"cx_size":"M","cx_size_reason":"bounded test classification rationale","cx_ready":true,"cx_not_ready_reason":null,"cx_by":"test:v2"}"#;

    fn create_no_rework(c: &mut Connection, pr: i64) -> i64 {
        create_review_only_no_rework(
            c,
            "boss",
            "review-only PR",
            None,
            100,
            None,
            Some(CLASSIFIED_REFS),
            None,
            pr,
            Some("main"),
            1000,
        )
        .unwrap()
    }

    fn refs_json(task: &Task) -> serde_json::Value {
        serde_json::from_str(task.refs.as_deref().unwrap()).unwrap()
    }

    fn active_claim_count(c: &Connection, id: i64) -> i64 {
        c.query_row(
            "SELECT COUNT(*) FROM claims WHERE target=?1 AND active=1",
            params![lease_target(id)],
            |row| row.get(0),
        )
        .unwrap()
    }

    fn assert_no_rework_closed(c: &mut Connection, id: i64, result: &TransitionResult, kind: &str) {
        assert_eq!(result.task.status, "done", "no-rework {kind} must close");
        assert_eq!(result.task.rework_round, 0, "no rework round is consumed");
        assert!(result.task.assignee.is_none());
        assert!(!result.effects.contains(&Effect::ResumeWorker));
        assert!(!result.effects.contains(&Effect::IncrementReworkRound));
        assert!(result.effects.contains(&Effect::PostFindingsNote));
        let refs = refs_json(&result.task);
        assert_eq!(refs[REVIEW_OUTCOME_REF], kind);
        assert_eq!(refs[REVIEW_OUTCOME_GITHUB_REF], "pending");
        assert!(refs[REVIEW_OUTCOME_AT_REF].is_i64());
        assert!(
            refs.get("remediation_feedback").is_none()
                && refs.get(CI_REMEDIATION_REQUESTED_REF).is_none(),
            "a closed no-rework task carries no remediation intent: {refs}"
        );
        assert_eq!(active_claim_count(c, id), 0, "lease released");
        let alerts = crate::feed::peek(c, None, None, 10, 5000).unwrap();
        assert!(
            alerts.iter().any(|m| m.kind == "alert"
                && m.recipient.as_deref() == Some("owner")
                && m.body.contains("closed without rework")),
            "owner must be notified: {alerts:?}"
        );
        // Defense in depth: the remediation claim refuses the closed task.
        assert!(claim_remediation_rework(c, "Remediator", id, TTL, 5000)
            .unwrap()
            .is_none());
    }

    fn no_rework_notes(c: &Connection, id: i64) -> Vec<String> {
        let mut stmt = c
            .prepare("SELECT body FROM task_notes WHERE task_id=?1 ORDER BY id")
            .unwrap();
        let notes = stmt
            .query_map(params![id], |row| row.get(0))
            .unwrap()
            .collect::<rusqlite::Result<Vec<String>>>()
            .unwrap();
        notes
    }

    #[test]
    fn create_review_only_no_rework_sets_review_only_and_no_rework() {
        let (_d, mut c) = open_tmp();
        let id = create_no_rework(&mut c, 55);
        let task = get(&c, id).unwrap().unwrap();
        assert_eq!(task.status, "in-review");
        assert!(task.review_only && task.no_rework);
        assert_eq!(refs_json(&task)["pr"], 55);
        assert_eq!(task.target_branch.as_deref(), Some("main"));

        // `--review-pr` keeps the remediation mode.
        let review_pr = create(
            &mut c,
            "boss",
            "review pr",
            None,
            0,
            None,
            None,
            None,
            Some(56),
            1000,
        )
        .unwrap();
        let task = get(&c, review_pr).unwrap().unwrap();
        assert!(task.review_only && !task.no_rework);
    }

    #[test]
    fn create_review_only_no_rework_rejects_bad_or_owned_pr() {
        let (_d, mut c) = open_tmp();
        for pr in [0, -3] {
            let err = create_review_only_no_rework(
                &mut c, "boss", "bad", None, 0, None, None, None, pr, None, 1000,
            )
            .unwrap_err();
            assert!(matches!(err, QuorumError::Usage(_)), "{err:?}");
        }
        create_no_rework(&mut c, 57);
        let err = create_review_only_no_rework(
            &mut c, "boss", "dupe", None, 0, None, None, None, 57, None, 1000,
        )
        .unwrap_err();
        assert!(matches!(err, QuorumError::Usage(_)), "{err:?}");
        let rows: i64 = c
            .query_row("SELECT COUNT(*) FROM tasks", [], |row| row.get(0))
            .unwrap();
        assert_eq!(rows, 1, "rejected creates leave no row");
    }

    #[test]
    fn no_rework_changes_verdict_closes_done_with_durable_outcome() {
        let (_d, mut c) = open_tmp();
        let id = create_no_rework(&mut c, 60);
        claim(&mut c, "R", Some(id), &[], TTL, 1001)
            .unwrap()
            .unwrap();
        let r = apply_actionable_rework_event(
            &mut c,
            "R",
            id,
            &Event::VerdictChanges,
            "BLOCKING: the parser drops NUL checks",
            1002,
        )
        .unwrap();
        assert_no_rework_closed(&mut c, id, &r, "changes_requested");
        let refs = refs_json(&r.task);
        assert_eq!(
            refs[REVIEW_OUTCOME_FINDINGS_REF],
            "BLOCKING: the parser drops NUL checks"
        );
        assert!(refs.get(REVIEW_OUTCOME_CHECKS_REF).is_none());
        let notes = no_rework_notes(&c, id);
        assert_eq!(notes.len(), 1);
        assert!(notes[0].contains("reviewer requested changes"), "{notes:?}");
        assert!(
            notes[0].contains("the parser drops NUL checks"),
            "{notes:?}"
        );
        let provenance: Option<String> = c
            .query_row(
                "SELECT completion_provenance FROM tasks WHERE id=?1",
                params![id],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(
            provenance, None,
            "a closed review verdict is not merge provenance"
        );
    }

    #[test]
    fn no_rework_failed_checks_close_done_with_check_names() {
        let (_d, mut c) = open_tmp();
        let id = create_no_rework(&mut c, 61);
        let r = apply_checks_failed_with_remediation(
            &mut c,
            id,
            61,
            "abc123",
            &["ci-lint".into(), "ci-test".into()],
            "CI checks failed before review for PR #61: ci-lint, ci-test",
            1002,
        )
        .unwrap();
        assert_no_rework_closed(&mut c, id, &r, "ci_failed");
        let refs = refs_json(&r.task);
        assert_eq!(
            refs[REVIEW_OUTCOME_CHECKS_REF],
            serde_json::json!(["ci-lint", "ci-test"])
        );
        assert!(no_rework_notes(&c, id)[0].contains("Failing checks: ci-lint, ci-test"));
    }

    #[test]
    fn no_rework_pre_review_conflict_closes_done_with_merge_conflict_outcome() {
        let (_d, mut c) = open_tmp();
        let id = create_no_rework(&mut c, 63);
        let r = apply_pre_review_conflict_with_remediation(
            &mut c,
            id,
            63,
            "abc123",
            "PR #63 has conflicts with main",
            1002,
        )
        .unwrap();
        assert_no_rework_closed(&mut c, id, &r, "merge_conflict");
        assert_eq!(ci_remediation_intent(r.task.refs.as_deref()).unwrap(), None);
    }

    #[test]
    fn pre_review_conflict_persists_durable_remediation_and_respects_cap() {
        let (_d, mut c) = open_tmp();
        let id = create(
            &mut c, "boss", "conflict", None, 0, None, None, None, None, 1000,
        )
        .unwrap();
        claim(&mut c, "W1", Some(id), &[], TTL, 1000).unwrap();
        apply_event(
            &mut c,
            "W1",
            id,
            &Event::SignaledDone { pr: "1007".into() },
            1100,
        )
        .unwrap();

        let r = apply_pre_review_conflict_with_remediation(
            &mut c,
            id,
            1007,
            "8aadb5bc",
            "merge develop",
            1200,
        )
        .unwrap();
        assert_eq!(r.task.status, "rework");
        assert_eq!(r.task.rework_round, 1);
        assert_eq!(
            ci_remediation_intent(r.task.refs.as_deref())
                .unwrap()
                .unwrap(),
            CiRemediationIntent {
                pr: 1007,
                head_sha: "8aadb5bc".into(),
                feedback: "merge develop".into(),
                checks: vec![PRE_REVIEW_CONFLICT_REMEDIATION_CHECK.to_string()],
                attempts: 0,
            }
        );

        // At the cap the same event fails the task with no retry intent.
        c.execute(
            "UPDATE tasks SET status='in-review', rework_round=5, rework_cap=5,
                 refs=json_remove(refs, '$.ci_remediation_requested')
             WHERE id=?1",
            params![id],
        )
        .unwrap();
        let capped = apply_pre_review_conflict_with_remediation(
            &mut c,
            id,
            1007,
            "8aadb5bc",
            "merge develop",
            1300,
        )
        .unwrap();
        assert_eq!(capped.task.status, "failed");
        assert_eq!(
            ci_remediation_intent(capped.task.refs.as_deref()).unwrap(),
            None
        );
        assert!(capped.effects.iter().any(|effect| matches!(
            effect,
            Effect::NotifyOwner { reason } if reason.contains("rework cap")
        )));
    }

    #[test]
    fn no_rework_merge_conflict_closes_done() {
        let (_d, mut c) = open_tmp();
        let id = create_no_rework(&mut c, 62);
        claim(&mut c, "R", Some(id), &[], TTL, 1001)
            .unwrap()
            .unwrap();
        let approved = apply_event(&mut c, "R", id, &Event::VerdictApprove, 1002).unwrap();
        assert_eq!(
            approved.task.status, "merging",
            "approve still merges normally"
        );
        let r = apply_actionable_rework_event(
            &mut c,
            "system",
            id,
            &Event::MergeConflict,
            "PR #62 has conflicts with main",
            1003,
        )
        .unwrap();
        assert_no_rework_closed(&mut c, id, &r, "merge_conflict");
    }

    #[test]
    fn no_rework_approval_merges_with_merged_provenance() {
        let (_d, mut c) = open_tmp();
        let id = create_no_rework(&mut c, 63);
        claim(&mut c, "R", Some(id), &[], TTL, 1001)
            .unwrap()
            .unwrap();
        apply_event(&mut c, "R", id, &Event::VerdictApprove, 1002).unwrap();
        let r = apply_event(&mut c, "system", id, &Event::MergeSucceeded, 1003).unwrap();
        assert_eq!(r.task.status, "done");
        assert!(refs_json(&r.task).get(REVIEW_OUTCOME_REF).is_none());
        assert!(pending_no_rework_review_posts(&c, 10).unwrap().is_empty());
    }

    fn create_dependent_of(c: &mut Connection, dep: i64) -> i64 {
        create(
            c,
            "boss",
            "dependent",
            None,
            0,
            None,
            Some(CLASSIFIED_REFS),
            Some(&format!("[{dep}]")),
            None,
            2000,
        )
        .unwrap()
    }

    #[test]
    fn review_only_closed_without_merge_never_satisfies_dependents() {
        for (pr, outcome) in [
            (90, "changes_requested"),
            (91, "ci_failed"),
            (92, "merge_conflict"),
        ] {
            let (_d, mut c) = open_tmp();
            let dep = create_no_rework(&mut c, pr);
            let closed = match outcome {
                "ci_failed" => apply_checks_failed_with_remediation(
                    &mut c,
                    dep,
                    pr,
                    "abc123",
                    &["ci-test".into()],
                    "CI checks failed",
                    1002,
                )
                .unwrap(),
                _ => {
                    claim(&mut c, "R", Some(dep), &[], TTL, 1001)
                        .unwrap()
                        .unwrap();
                    let event = if outcome == "merge_conflict" {
                        apply_event(&mut c, "R", dep, &Event::VerdictApprove, 1002).unwrap();
                        Event::MergeConflict
                    } else {
                        Event::VerdictChanges
                    };
                    apply_actionable_rework_event(&mut c, "R", dep, &event, "BLOCKING: x", 1003)
                        .unwrap()
                }
            };
            assert_eq!(closed.task.status, "done");
            assert_eq!(refs_json(&closed.task)[REVIEW_OUTCOME_REF], outcome);

            let child = create_dependent_of(&mut c, dep);
            assert!(!get(&c, child).unwrap().unwrap().ready, "{outcome}");
            assert!(
                claim(&mut c, "A", Some(child), &[], TTL, 2001)
                    .unwrap()
                    .is_none(),
                "{outcome}: dependent must not be claimable by id"
            );
            assert!(
                claim(&mut c, "A", None, &[], TTL, 2002).unwrap().is_none(),
                "{outcome}: dependent must not be selected"
            );
            match dependency_merge_commits(&c, Some(&format!("[{dep}]"))).unwrap() {
                DependencyMergeCommitResolution::Unresolved { reason } => assert_eq!(
                    reason,
                    format!("dependency #{dep} is review-only closed without merge ({outcome})")
                ),
                other => panic!("{outcome}: expected unresolved, got {other:?}"),
            }

            // Not parked, not failed, no cascade: sweeps leave it open as-is.
            crate::sweep::sweep_all(&c, 999_999).unwrap();
            crate::sweep::cascade_dead_deps(&c, 999_999, 100).unwrap();
            let after = get(&c, child).unwrap().unwrap();
            assert_eq!(after.status, "open", "{outcome}: dependent stays open");
            assert!(after.assignee.is_none());
            let refs = refs_json(&after);
            assert!(
                refs.get(PARKED_REF).is_none() && refs.get(PARKED_REASON_REF).is_none(),
                "{outcome}: dependent must not be parked: {refs}"
            );
            assert!(!after.ready);
        }
    }

    #[test]
    fn review_only_merged_satisfies_dependents() {
        let (_d, mut c) = open_tmp();
        let dep = create_no_rework(&mut c, 93);
        claim(&mut c, "R", Some(dep), &[], TTL, 1001)
            .unwrap()
            .unwrap();
        apply_event(&mut c, "R", dep, &Event::VerdictApprove, 1002).unwrap();
        let merged = apply_event(&mut c, "system", dep, &Event::MergeSucceeded, 1003).unwrap();
        assert_eq!(merged.task.status, "done");
        assert!(refs_json(&merged.task).get(REVIEW_OUTCOME_REF).is_none());

        let child = create_dependent_of(&mut c, dep);
        assert!(get(&c, child).unwrap().unwrap().ready);
        let claimed = claim(&mut c, "A", None, &[], TTL, 2001)
            .unwrap()
            .expect("dependent of a merged review-only task is selectable");
        assert_eq!(claimed.id, child);
        assert_eq!(claimed.status, "working");
    }

    #[test]
    fn no_rework_findings_are_bounded() {
        let (_d, mut c) = open_tmp();
        let id = create_no_rework(&mut c, 64);
        claim(&mut c, "R", Some(id), &[], TTL, 1001)
            .unwrap()
            .unwrap();
        let huge = "é".repeat(NO_REWORK_FINDINGS_MAX_BYTES);
        let r = apply_actionable_rework_event(&mut c, "R", id, &Event::VerdictChanges, &huge, 1002)
            .unwrap();
        let stored = refs_json(&r.task)[REVIEW_OUTCOME_FINDINGS_REF]
            .as_str()
            .unwrap()
            .to_string();
        assert!(
            stored.len() <= NO_REWORK_FINDINGS_MAX_BYTES,
            "{}",
            stored.len()
        );
        assert!(stored.ends_with('…'));
        assert!(no_rework_notes(&c, id)[0].len() <= NO_REWORK_FINDINGS_MAX_BYTES + 512);
    }

    #[test]
    fn no_rework_request_changes_outbox_is_consumed_once() {
        let (_d, mut c) = open_tmp();
        let id = create_no_rework(&mut c, 65);
        claim(&mut c, "R", Some(id), &[], TTL, 1001)
            .unwrap()
            .unwrap();
        apply_actionable_rework_event(&mut c, "R", id, &Event::VerdictChanges, "fix X", 1002)
            .unwrap();
        let posts = pending_no_rework_review_posts(&c, 10).unwrap();
        assert_eq!(posts.len(), 1);
        assert_eq!((posts[0].task_id, posts[0].pr), (id, 65));
        assert!(posts[0].body.contains("reviewer requested changes"));
        assert!(posts[0].body.contains("fix X"));
        assert!(mark_no_rework_review_posted(&mut c, id, 1003).unwrap());
        assert!(
            !mark_no_rework_review_posted(&mut c, id, 1004).unwrap(),
            "a consumed outbox entry is a clean negative"
        );
        assert!(pending_no_rework_review_posts(&c, 10).unwrap().is_empty());
        assert_eq!(
            refs_json(&get(&c, id).unwrap().unwrap())[REVIEW_OUTCOME_GITHUB_REF],
            "posted"
        );
    }

    #[test]
    fn creators_cannot_forge_review_outcome_refs() {
        for refs in [
            r#"{"review_outcome":"changes_requested"}"#,
            r#"{"review_outcome_github":"pending"}"#,
            r#"{"review_outcome_findings":"x"}"#,
        ] {
            let err = validate_creator_refs(Some(refs)).unwrap_err();
            assert!(matches!(err, QuorumError::Usage(_)), "{refs}: {err:?}");
        }
        // Defense in depth: the core create path strips forged keys.
        let (_d, mut c) = open_tmp();
        let id = create_review_only_no_rework(
            &mut c,
            "boss",
            "forged",
            None,
            0,
            None,
            Some(
                r#"{"note":"keep","review_outcome":"ci_failed","review_outcome_github":"pending"}"#,
            ),
            None,
            68,
            None,
            1000,
        )
        .unwrap();
        let refs = refs_json(&get(&c, id).unwrap().unwrap());
        assert_eq!(refs["note"], "keep");
        assert!(refs.get(REVIEW_OUTCOME_REF).is_none());
        assert!(refs.get(REVIEW_OUTCOME_GITHUB_REF).is_none());
    }

    #[test]
    fn refs_replacement_cannot_set_or_erase_review_outcome() {
        // Forged keys are stripped from a replacement, and established
        // daemon outcome keys survive a replacement that omits them.
        let forged = preserve_creator_protected_refs(
            &Some(r#"{"pr":69}"#.into()),
            Some(r#"{"review_outcome_github":"pending","x":1}"#),
        )
        .unwrap();
        let forged: serde_json::Value = serde_json::from_str(&forged).unwrap();
        assert!(forged.get(REVIEW_OUTCOME_GITHUB_REF).is_none(), "{forged}");
        assert_eq!(forged["x"], 1);

        let kept = preserve_creator_protected_refs(
            &Some(
                r#"{"pr":69,"review_outcome":"changes_requested","review_outcome_github":"posted"}"#
                    .into(),
            ),
            Some(r#"{"review_outcome_github":"pending"}"#),
        )
        .unwrap();
        let kept: serde_json::Value = serde_json::from_str(&kept).unwrap();
        assert_eq!(kept[REVIEW_OUTCOME_REF], "changes_requested");
        assert_eq!(kept[REVIEW_OUTCOME_GITHUB_REF], "posted");
    }

    #[test]
    fn no_rework_task_forced_into_rework_is_never_remediated() {
        // Defense in depth against a corrupted/legacy row: the remediation
        // claims refuse it and worker recovery fails it instead of resuming.
        let (_d, mut c) = open_tmp();
        let id = create_no_rework(&mut c, 66);
        c.execute(
            "UPDATE tasks SET status='rework', rework_round=1, assignee=NULL,
                 refs=json_set(refs, '$.daemon_rework_retry_requested', json('true'))
             WHERE id=?1",
            params![id],
        )
        .unwrap();
        assert!(
            claim_remediation_rework(&mut c, "Remediator", id, TTL, 2000)
                .unwrap()
                .is_none()
        );
        assert!(
            claim_provider_retry_rework(&mut c, "Remediator", id, TTL, 2000)
                .unwrap()
                .is_none()
        );
        assert_eq!(active_claim_count(&c, id), 0);
        let r = apply_event(&mut c, "system", id, &Event::LeaseExpired, 2001).unwrap();
        assert_eq!(r.task.status, "failed");
        assert!(!r.effects.contains(&Effect::ResumeWorker));
        let refs = refs_json(&r.task);
        assert!(
            refs.get(PARKED_REF).is_none() && refs.get(RECOVERED_REMEDIATION_RETRY_REF).is_none(),
            "no rework resume marker may be written for a no-rework task: {refs}"
        );
    }

    #[test]
    fn review_pr_task_still_enters_rework_after_no_rework_feature() {
        let (_d, mut c) = open_tmp();
        let id = create(
            &mut c,
            "boss",
            "review PR",
            None,
            0,
            None,
            None,
            None,
            Some(67),
            1000,
        )
        .unwrap();
        claim(&mut c, "R", Some(id), &[], TTL, 1001)
            .unwrap()
            .unwrap();
        let r = apply_actionable_rework_event(&mut c, "R", id, &Event::VerdictChanges, "fix", 1002)
            .unwrap();
        assert_eq!(r.task.status, "rework");
        assert!(refs_json(&r.task).get(REVIEW_OUTCOME_REF).is_none());
    }

    /// Walk a review-only task into `rework` (claim + changes verdict) and
    /// return its id. rework_round is 1 afterwards.
    fn review_only_task_in_rework(c: &mut Connection) -> i64 {
        let id = create(
            c,
            "boss",
            "review PR #50",
            None,
            100,
            None,
            None,
            None,
            Some(50),
            1000,
        )
        .unwrap();
        claim(c, "R", Some(id), &[], TTL, 1001).unwrap();
        apply_event(c, "R", id, &Event::VerdictChanges, 1002).unwrap();
        id
    }

    #[test]
    fn remediation_agent_failed_resumes_review_only_rework() {
        // A remediation worker lost at runtime returns to the existing
        // remediation context, never to a fresh reviewer on the unchanged PR.
        let (_d, mut c) = open_tmp();
        let id = review_only_task_in_rework(&mut c);

        let r = apply_event(
            &mut c,
            "system",
            id,
            &Event::AgentFailed {
                reason: "worker killed by watchdog".into(),
            },
            1003,
        )
        .unwrap();

        assert_eq!(r.task.status, "rework");
        assert_eq!(
            r.task.rework_round, 1,
            "infra failure must not consume a rework round"
        );
        assert_eq!(r.task.recovery_attempts, 1);
        assert!(r.effects.contains(&Effect::ResumeWorker));
        assert!(
            !r.effects.contains(&Effect::SpawnReviewer),
            "remediation death must not spawn a reviewer"
        );
        let refs: serde_json::Value =
            serde_json::from_str(r.task.refs.as_deref().unwrap()).unwrap();
        assert_eq!(refs["pr"], 50);
        assert_eq!(refs[RECOVERED_REMEDIATION_RETRY_REF], true);
        assert!(
            refs.get(PARKED_REF).is_none(),
            "a resumable remediation failure must not park the task"
        );
        let active_claims: i64 = c
            .query_row(
                "SELECT COUNT(*) FROM claims WHERE target=?1 AND active=1",
                params![lease_target(id)],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(active_claims, 0, "recovery releases the remediation lease");
        // Failures are loud: owner alert delivered.
        let msgs = crate::feed::peek(&c, None, None, 10, 1003).unwrap();
        assert!(
            msgs.iter().any(|m| m.kind == "alert"
                && m.recipient.as_deref() == Some("owner")
                && m.body.contains("worker killed by watchdog")),
            "owner alert is missing"
        );
    }

    #[test]
    fn remediation_lease_expired_resumes_review_only_rework() {
        let (_d, mut c) = open_tmp();
        let id = review_only_task_in_rework(&mut c);

        let r = apply_event(&mut c, "system", id, &Event::LeaseExpired, 1003).unwrap();
        assert_eq!(r.task.status, "rework");
        assert_eq!(r.task.rework_round, 1);
        assert_eq!(r.task.recovery_attempts, 1);
        assert!(r.effects.contains(&Effect::ResumeWorker));
        assert!(!r.effects.contains(&Effect::SpawnReviewer));
        let refs: serde_json::Value =
            serde_json::from_str(r.task.refs.as_deref().unwrap()).unwrap();
        assert_eq!(refs["pr"], 50);
        assert_eq!(refs[RECOVERED_REMEDIATION_RETRY_REF], true);
        assert!(refs.get(PARKED_REF).is_none());
    }

    #[test]
    fn recovered_remediation_intent_is_consumed_by_one_exact_claim() {
        let (_d, mut c) = open_tmp();
        let id = review_only_task_in_rework(&mut c);
        let recovered = apply_event(&mut c, "system", id, &Event::LeaseExpired, 1003).unwrap();
        assert_eq!(recovered.task.status, "rework");
        assert!(recovered_remediation_retry_requested(
            recovered.task.refs.as_deref()
        ));

        let claimed = claim_remediation_rework_with_feedback(
            &mut c,
            "replacement",
            id,
            TTL,
            1004,
            Some("fix the persisted blocker"),
        )
        .unwrap()
        .expect("the recovery intent must admit one exact remediation worker");
        assert_eq!(claimed.status, "rework");
        assert_eq!(claimed.rework_round, 1);
        assert_eq!(extract_pr_number(&claimed.refs), Some(50));
        assert!(!recovered_remediation_retry_requested(
            claimed.refs.as_deref()
        ));
        assert!(
            claim_remediation_rework(&mut c, "duplicate", id, TTL, 1005)
                .unwrap()
                .is_none(),
            "the live replacement lease is the duplicate-spawn authority"
        );
    }

    #[test]
    fn daemon_caused_rework_recovery_spends_budget() {
        let (_d, mut c) = open_tmp();
        let id = review_only_task_in_rework(&mut c);

        let r = apply_event(
            &mut c,
            "system",
            id,
            &Event::AgentFailed {
                reason: "daemon draining".into(),
            },
            1003,
        )
        .unwrap();
        assert_eq!(r.task.status, "rework");
        let refs: serde_json::Value =
            serde_json::from_str(r.task.refs.as_deref().unwrap()).unwrap();
        assert_eq!(refs["pr"], 50);
        assert!(refs.get(PARKED_REF).is_none());
        assert_eq!(
            r.task.recovery_attempts, 1,
            "automatic remediation recovery must spend its bounded retry budget"
        );
    }

    #[test]
    fn daemon_caused_park_with_exhausted_budget_remains_owner_gated() {
        let (_d, mut c) = open_tmp();
        let id = review_only_task_in_rework(&mut c);
        c.execute(
            "UPDATE tasks SET recovery_attempts=?1 WHERE id=?2",
            params![MAX_RECOVERY_ATTEMPTS, id],
        )
        .unwrap();

        let r = apply_event(
            &mut c,
            "system",
            id,
            &Event::AgentFailed {
                reason: "daemon draining".into(),
            },
            1003,
        )
        .unwrap();
        assert_eq!(r.task.status, "failed", "still parks");
        let refs: serde_json::Value =
            serde_json::from_str(r.task.refs.as_deref().unwrap()).unwrap();
        assert_eq!(refs[PARKED_REF], true);
        assert!(
            refs.get(PARKED_REWORK_RETRY_REF).is_none(),
            "terminal park must never carry an auto-retry flag"
        );
        assert!(
            refs.get(RECOVERED_REMEDIATION_RETRY_REF).is_none(),
            "terminal park must never retain a recovery intent"
        );
        assert_eq!(
            r.task.recovery_attempts, MAX_RECOVERY_ATTEMPTS,
            "no budget spend without a flag"
        );
    }

    fn row_count(conn: &Connection, table: &str, task_id: i64) -> i64 {
        let sql = match table {
            "task_notes" => "SELECT COUNT(*) FROM task_notes WHERE task_id=?1",
            "agent_runs" => "SELECT COUNT(*) FROM agent_runs WHERE task_id=?1",
            "events" => "SELECT COUNT(*) FROM events WHERE subject=?1",
            other => panic!("unsupported test table {other}"),
        };
        if table == "events" {
            conn.query_row(sql, params![lease_target(task_id)], |row| row.get(0))
                .unwrap()
        } else {
            conn.query_row(sql, params![task_id], |row| row.get(0))
                .unwrap()
        }
    }

    #[test]
    fn terminal_retry_marker_reconciliation_converges_without_amplification() {
        let (dir, mut c) = open_tmp();
        let exact_261 = serde_json::json!({
            "cx_est": 3,
            "cx_size": "M",
            "cx_ready": true,
            "cx_not_ready_reason": null,
            "daemon_parked": true,
            "daemon_parked_reason": "remediation worker provisioning failed for PR #478",
            "daemon_resume_status": "rework",
            "daemon_rework_retry_requested": true,
            "remediation_feedback": "blocking feedback",
            "__quorum_noop": "retain",
            "pr": 478
        });
        let failed = create(
            &mut c,
            "boss",
            "legacy failed",
            None,
            0,
            None,
            Some(&exact_261.to_string()),
            None,
            None,
            1000,
        )
        .unwrap();
        c.execute(
            "UPDATE tasks SET status='failed', refs=?2 WHERE id=?1",
            params![failed, exact_261.to_string()],
        )
        .unwrap();

        let terminal_ids =
            [("done", "legacy done"), ("cancelled", "legacy cancelled")].map(|(status, title)| {
                let id = create(
                    &mut c,
                    "boss",
                    title,
                    None,
                    0,
                    None,
                    Some(&exact_261.to_string()),
                    None,
                    None,
                    1000,
                )
                .unwrap();
                c.execute(
                    "UPDATE tasks SET status=?2, refs=?3 WHERE id=?1",
                    params![id, status, exact_261.to_string()],
                )
                .unwrap();
                (id, status)
            });

        let before_messages: i64 = c
            .query_row("SELECT COUNT(*) FROM messages", [], |row| row.get(0))
            .unwrap();
        let all_ids = [failed, terminal_ids[0].0, terminal_ids[1].0];
        let before_events = all_ids.map(|id| row_count(&c, "events", id));
        let first = reconcile_terminal_retry_markers(&mut c, 1001).unwrap();
        assert_eq!(first.len(), 3);
        assert!(reconcile_terminal_retry_markers(&mut c, 1002)
            .unwrap()
            .is_empty());

        // A restart (fresh SQLite connection) is also a no-op.
        drop(c);
        let mut c = crate::db::open(&dir.path().join("q.db")).unwrap();
        assert!(reconcile_terminal_retry_markers(&mut c, 1003)
            .unwrap()
            .is_empty());

        let failed_task = get(&c, failed).unwrap().unwrap();
        assert_eq!(failed_task.status, "failed");
        let failed_refs: serde_json::Value =
            serde_json::from_str(failed_task.refs.as_deref().unwrap()).unwrap();
        assert_eq!(failed_refs[PARKED_REF], true);
        assert_eq!(failed_refs[PARKED_RESUME_STATUS_REF], "rework");
        assert_eq!(failed_refs[PARKED_REASON_REF], exact_261[PARKED_REASON_REF]);
        assert!(failed_refs.get(PARKED_REWORK_RETRY_REF).is_none());
        assert_eq!(failed_refs["pr"], 478);
        assert_eq!(failed_refs["remediation_feedback"], "blocking feedback");
        assert_eq!(
            failed_refs["__quorum_noop"], "retain",
            "reconciliation must preserve unrelated creator refs"
        );

        for (id, status) in terminal_ids {
            let task = get(&c, id).unwrap().unwrap();
            assert_eq!(task.status, status);
            let refs: serde_json::Value =
                serde_json::from_str(task.refs.as_deref().unwrap()).unwrap();
            assert!(refs.get(PARKED_REF).is_none());
            assert!(refs.get(PARKED_RESUME_STATUS_REF).is_none());
            assert!(refs.get(PARKED_REWORK_RETRY_REF).is_none());
            assert_eq!(refs[PARKED_REASON_REF], exact_261[PARKED_REASON_REF]);
        }

        for (index, id) in all_ids.into_iter().enumerate() {
            assert_eq!(row_count(&c, "task_notes", id), 1, "one cleanup note");
            assert_eq!(
                row_count(&c, "events", id),
                before_events[index],
                "no retry/park event"
            );
            assert_eq!(row_count(&c, "agent_runs", id), 0, "no worker run");
            let active_claims: i64 = c
                .query_row(
                    "SELECT COUNT(*) FROM claims WHERE target=?1 AND active=1",
                    params![lease_target(id)],
                    |row| row.get(0),
                )
                .unwrap();
            assert_eq!(active_claims, 0, "no remediation claim");
        }
        let after_messages: i64 = c
            .query_row("SELECT COUNT(*) FROM messages", [], |row| row.get(0))
            .unwrap();
        assert_eq!(
            after_messages, before_messages,
            "no notifications or alerts"
        );
    }

    #[test]
    fn concurrent_terminal_retry_reconciliation_changes_each_row_once() {
        let (dir, mut conn) = open_tmp();
        let refs = serde_json::json!({
            "daemon_parked": true,
            "daemon_parked_reason": "remediation worker provisioning failed for PR #478",
            "daemon_resume_status": "rework",
            "daemon_rework_retry_requested": true,
            "remediation_feedback": "blocking feedback",
            "pr": 478
        });
        let id = create(
            &mut conn,
            "boss",
            "concurrent legacy retry",
            None,
            0,
            None,
            Some(&refs.to_string()),
            None,
            None,
            1000,
        )
        .unwrap();
        conn.execute(
            "UPDATE tasks SET status='failed', refs=?2 WHERE id=?1",
            params![id, refs.to_string()],
        )
        .unwrap();
        drop(conn);

        let db_path = dir.path().join("q.db");
        let contenders = 8;
        let barrier = std::sync::Arc::new(std::sync::Barrier::new(contenders));
        let handles: Vec<_> = (0..contenders)
            .map(|attempt| {
                let path = db_path.clone();
                let barrier = std::sync::Arc::clone(&barrier);
                std::thread::spawn(move || {
                    let mut conn = crate::db::open(&path).unwrap();
                    barrier.wait();
                    reconcile_terminal_retry_markers(&mut conn, 1100 + attempt as i64).unwrap()
                })
            })
            .collect();
        let outcomes: Vec<_> = handles
            .into_iter()
            .map(|handle| handle.join().unwrap())
            .collect();
        assert_eq!(
            outcomes.iter().filter(|ids| ids.as_slice() == [id]).count(),
            1,
            "exactly one serialized tick must consume the marker: {outcomes:?}"
        );
        assert_eq!(
            outcomes.iter().filter(|ids| ids.is_empty()).count(),
            contenders - 1
        );

        let conn = crate::db::open(&db_path).unwrap();
        let task = get(&conn, id).unwrap().unwrap();
        assert_eq!(task.status, "failed");
        let refs: serde_json::Value = serde_json::from_str(task.refs.as_deref().unwrap()).unwrap();
        assert!(refs.get(PARKED_REWORK_RETRY_REF).is_none());
        assert_eq!(refs[PARKED_REF], true);
        assert_eq!(refs[PARKED_RESUME_STATUS_REF], "rework");
        assert_eq!(row_count(&conn, "task_notes", id), 1);
    }

    #[test]
    fn terminal_race_after_retry_selection_is_a_clean_negative() {
        let (dir, mut selector) = open_tmp();
        let id = review_only_task_in_rework(&mut selector);
        selector
            .execute(
                "UPDATE tasks SET refs=json_set(refs,
                    '$.daemon_rework_retry_requested', json('true'),
                    '$.remediation_feedback', 'fix blocker',
                    '$.pr', 50)
                 WHERE id=?1",
                params![id],
            )
            .unwrap();

        // The daemon selected this rework row, then another lifecycle writer
        // made it terminal before the authoritative remediation claim.
        assert_eq!(
            list(&selector, Some("rework"), None, None).unwrap().len(),
            1
        );
        let terminal = crate::db::open(&dir.path().join("q.db")).unwrap();
        terminal
            .execute(
                "UPDATE tasks SET status='cancelled' WHERE id=?1",
                params![id],
            )
            .unwrap();

        for attempt in 0..32 {
            assert!(claim_remediation_rework(
                &mut selector,
                &format!("race-{attempt}"),
                id,
                TTL,
                1100 + attempt,
            )
            .unwrap()
            .is_none());
        }
        assert_eq!(get(&selector, id).unwrap().unwrap().status, "cancelled");
        let claimed_events: i64 = selector
            .query_row(
                "SELECT COUNT(*) FROM events WHERE subject=?1 AND kind='task_claimed'",
                params![lease_target(id)],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(claimed_events, 0);
        assert_eq!(row_count(&selector, "agent_runs", id), 0);
        let active_claims: i64 = selector
            .query_row(
                "SELECT COUNT(*) FROM claims WHERE target=?1 AND active=1",
                params![lease_target(id)],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(active_claims, 0);
    }

    #[test]
    fn valid_owner_retried_remediation_claims_exactly_once_and_preserves_context() {
        let (_dir, mut c) = open_tmp();
        let id = review_only_task_in_rework(&mut c);
        c.execute(
            "UPDATE tasks SET recovery_attempts=2,
                 refs=json_set(refs, '$.pr', 50, '$.remediation_feedback', 'fix blocker')
             WHERE id=?1",
            params![id],
        )
        .unwrap();
        park(&mut c, id, "provisioning failed", "rework", 1003).unwrap();
        let retried = retry_parked(&mut c, id, "boss", true, 1004)
            .unwrap()
            .unwrap();
        assert_eq!(retried.status, "rework");
        assert_eq!(retried.recovery_attempts, 0);
        assert_eq!(retried.rework_round, 1);
        assert_eq!(extract_pr_number(&retried.refs), Some(50));
        let retried_refs: serde_json::Value =
            serde_json::from_str(retried.refs.as_deref().unwrap()).unwrap();
        assert_eq!(
            retried_refs["remediation_feedback"].as_str(),
            Some("fix blocker")
        );

        let claimed = claim_remediation_rework(&mut c, "replacement", id, TTL, 1005)
            .unwrap()
            .expect("valid retry must claim");
        assert_eq!(claimed.assignee.as_deref(), Some("replacement"));
        assert_eq!(claimed.author.as_deref(), None);
        assert_eq!(extract_pr_number(&claimed.refs), Some(50));
        assert!(has_live_lease(&c, id, 1005));
        assert!(claim_remediation_rework(&mut c, "loser", id, TTL, 1006)
            .unwrap()
            .is_none());
        let claimed_events: i64 = c
            .query_row(
                "SELECT COUNT(*) FROM events WHERE subject=?1 AND kind='task_claimed'",
                params![lease_target(id)],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(claimed_events, 1);
    }

    #[test]
    fn review_only_merge_failed_posts_alert_and_stays_in_review() {
        let (_d, mut c) = open_tmp();
        let id = create(
            &mut c,
            "boss",
            "review PR #50",
            None,
            100,
            None,
            None,
            None,
            Some(50),
            1000,
        )
        .unwrap();
        // Claim as reviewer, approve, then fail merge
        claim(&mut c, "R", Some(id), &[], TTL, 1001).unwrap();
        apply_event(&mut c, "R", id, &Event::VerdictApprove, 1002).unwrap();
        let r = apply_event(
            &mut c,
            "system",
            id,
            &Event::MergeFailed {
                reason: "PR #50 has conflicts with main".into(),
            },
            1003,
        )
        .unwrap();
        assert_eq!(r.task.status, "in-review");
        assert!(r.task.review_only);
        assert!(r
            .effects
            .iter()
            .any(|e| matches!(e, Effect::NotifyOwner { .. })));

        // Creator got an alert DM
        let msgs = crate::feed::peek(&c, None, None, 10, 1003).unwrap();
        let alert = msgs
            .iter()
            .find(|m| m.kind == "alert" && m.recipient.as_deref() == Some("owner"))
            .expect("alert DM to creator missing after merge failure");
        assert!(
            alert.body.contains("conflicts"),
            "alert should mention conflicts: {}",
            alert.body
        );

        // Reviewer column is still set (needed for merge retry)
        let t = get(&c, id).unwrap().unwrap();
        assert_eq!(t.reviewer.as_deref(), Some("R"));
    }

    #[test]
    fn agent_failed_from_working_posts_alert_to_creator() {
        let (_d, mut c) = open_tmp();
        let id = create(&mut c, "boss", "t", None, 0, None, None, None, None, 1000).unwrap();
        claim(&mut c, "A", Some(id), &[], TTL, 1000).unwrap();

        let r = apply_event(
            &mut c,
            "A",
            id,
            &Event::AgentFailed {
                reason: "OOM killed".to_string(),
            },
            1001,
        )
        .unwrap();
        assert_eq!(r.task.status, "open");

        let msgs = crate::feed::peek(&c, None, None, 10, 1001).unwrap();
        let alert = msgs
            .iter()
            .find(|m| m.kind == "alert" && m.recipient.as_deref() == Some("owner"))
            .expect("alert message to creator missing");
        assert!(alert.body.contains("OOM killed"));
    }

    // ── metadata update ─────────────────────────────────────────────────────

    #[test]
    fn body_update_invalidates_classifier_refs_but_preserves_unrelated_refs() {
        let (_d, mut c) = open_tmp();
        let id = create(
            &mut c,
            "boss",
            "t",
            None,
            0,
            None,
            Some(
                r#"{"cx_est":3,"cx_size":"M","cx_size_reason":"bounded seam","cx_ready":true,"cx_not_ready_reason":null,"cx_by":"test:v4","cx_risk_flags":[{"flag":"public_contract","evidence":"The task changes CLI JSON output."}]}"#,
            ),
            None,
            None,
            1000,
        )
        .unwrap();
        claim(&mut c, "A", Some(id), &[], TTL, 1000).unwrap();
        let t = update(
            &mut c,
            "A",
            id,
            &TaskUpdate {
                body: Some("new body"),
                refs: Some(r#"{"pr":42}"#),
                expected_revision: Some(1),
                ..Default::default()
            },
            1001,
        )
        .unwrap();
        assert_eq!(t.body.as_deref(), Some("new body"));
        let refs: serde_json::Value = serde_json::from_str(t.refs.as_deref().unwrap()).unwrap();
        assert_eq!(refs["pr"], 42);
        assert!(refs.get("cx_est").is_none());
        assert!(refs.get("cx_size").is_none());
        assert!(refs.get("cx_size_reason").is_none());
        assert!(refs.get("cx_ready").is_none());
        assert!(refs.get("cx_risk_flags").is_none());
        assert_eq!(t.status, "working");
    }

    #[test]
    fn creator_edits_unclaimed_task_body() {
        let (_d, mut c) = open_tmp();
        let id = create(
            &mut c,
            "boss",
            "t",
            Some("old"),
            0,
            None,
            None,
            None,
            None,
            1000,
        )
        .unwrap();
        let t = update(
            &mut c,
            "boss",
            id,
            &TaskUpdate {
                body: Some("revised spec"),
                expected_revision: Some(1),
                ..Default::default()
            },
            1001,
        )
        .unwrap();
        assert_eq!(t.body.as_deref(), Some("revised spec"));
        assert_eq!(t.status, "open");
        let notes = notes_for(&c, id).unwrap();
        assert_eq!(notes.len(), 1);
        assert!(notes[0].body.contains("body replaced by creator"));
    }

    #[test]
    fn non_creator_cannot_edit_unclaimed_task() {
        let (_d, mut c) = open_tmp();
        let id = create(
            &mut c,
            "boss",
            "t",
            Some("old"),
            0,
            None,
            None,
            None,
            None,
            1000,
        )
        .unwrap();
        let err = update(
            &mut c,
            "rando",
            id,
            &TaskUpdate {
                body: Some("hijack"),
                expected_revision: Some(1),
                ..Default::default()
            },
            1001,
        );
        assert!(matches!(err, Err(QuorumError::NotHolder)));
    }

    #[test]
    fn claimed_task_rejects_creator_body_edit() {
        let (_d, mut c) = open_tmp();
        let id = create(
            &mut c,
            "boss",
            "t",
            Some("old"),
            0,
            None,
            None,
            None,
            None,
            1000,
        )
        .unwrap();
        claim(&mut c, "worker", Some(id), &[], TTL, 1000).unwrap();
        let err = update(
            &mut c,
            "boss",
            id,
            &TaskUpdate {
                body: Some("nope"),
                expected_revision: Some(1),
                ..Default::default()
            },
            1001,
        );
        assert!(matches!(err, Err(QuorumError::NotHolder)));
    }

    #[test]
    fn agent_failed_from_working_transitions_to_open() {
        let (_d, mut c) = open_tmp();
        let id = create(&mut c, "boss", "t", None, 0, None, None, None, None, 1000).unwrap();
        claim(&mut c, "W", Some(id), &[], TTL, 1000).unwrap();
        let r = apply_event(
            &mut c,
            "W",
            id,
            &Event::AgentFailed {
                reason: "worktree missing on recovery".into(),
            },
            1001,
        )
        .unwrap();
        assert_eq!(r.task.status, "open");
        assert!(r.task.assignee.is_none());
    }

    #[test]
    fn agent_failed_from_in_review_stays_in_review() {
        let (_d, mut c) = open_tmp();
        let id = create(&mut c, "boss", "t", None, 0, None, None, None, None, 1000).unwrap();
        claim(&mut c, "W", Some(id), &[], TTL, 1000).unwrap();
        apply_event(
            &mut c,
            "W",
            id,
            &Event::SignaledDone {
                pr: "42".to_string(),
            },
            1001,
        )
        .unwrap();
        let r = apply_event(
            &mut c,
            "W",
            id,
            &Event::AgentFailed {
                reason: "worktree missing on recovery".into(),
            },
            1002,
        )
        .unwrap();
        assert_eq!(r.task.status, "in-review");
        assert!(
            r.effects.iter().any(|e| matches!(e, Effect::SpawnReviewer)),
            "in-review AgentFailed must emit SpawnReviewer"
        );
    }

    #[test]
    fn reviewer_replacement_after_expiry() {
        let (_d, mut c) = open_tmp();
        let id = create(&mut c, "boss", "t", None, 0, None, None, None, None, 1000).unwrap();
        // Worker claims and signals done → in-review
        claim(&mut c, "W", Some(id), &[], TTL, 1000).unwrap();
        apply_event(
            &mut c,
            "W",
            id,
            &Event::SignaledDone {
                pr: "42".to_string(),
            },
            1001,
        )
        .unwrap();
        // R1 claims as reviewer
        claim(&mut c, "R1", Some(id), &[], TTL, 1002).unwrap();
        // R1's lease expires → sticky in-review, reviewer/assignee must be cleared
        let r = apply_event(&mut c, "system", id, &Event::LeaseExpired, 1003).unwrap();
        assert_eq!(r.task.status, "in-review");
        assert!(
            r.task.reviewer.is_none(),
            "reviewer must be cleared on sticky in-review release"
        );
        assert!(
            r.task.assignee.is_none(),
            "assignee must be cleared on sticky in-review release"
        );
        assert!(r.effects.contains(&Effect::SpawnReviewer));
        // R2 can now claim as the new reviewer
        let t = claim(&mut c, "R2", Some(id), &[], TTL, 1004)
            .unwrap()
            .unwrap();
        assert_eq!(t.reviewer, Some("R2".to_string()));
        assert_eq!(t.assignee, Some("R2".to_string()));
    }

    #[test]
    fn reviewer_replacement_after_agent_failed() {
        let (_d, mut c) = open_tmp();
        let id = create(&mut c, "boss", "t", None, 0, None, None, None, None, 1000).unwrap();
        claim(&mut c, "W", Some(id), &[], TTL, 1000).unwrap();
        apply_event(
            &mut c,
            "W",
            id,
            &Event::SignaledDone {
                pr: "42".to_string(),
            },
            1001,
        )
        .unwrap();
        claim(&mut c, "R1", Some(id), &[], TTL, 1002).unwrap();
        // R1 crashes → sticky in-review
        let r = apply_event(
            &mut c,
            "system",
            id,
            &Event::AgentFailed {
                reason: "crashed".to_string(),
            },
            1003,
        )
        .unwrap();
        assert_eq!(r.task.status, "in-review");
        assert!(
            r.task.reviewer.is_none(),
            "reviewer must be cleared on agent failure"
        );
        assert!(
            r.task.assignee.is_none(),
            "assignee must be cleared on agent failure"
        );
        // R2 can claim
        let t = claim(&mut c, "R2", Some(id), &[], TTL, 1004)
            .unwrap()
            .unwrap();
        assert_eq!(t.reviewer, Some("R2".to_string()));
    }

    #[test]
    fn cancelled_event_emits_task_cancelled_row() {
        let (_d, mut c) = open_tmp();
        let id = create(&mut c, "boss", "t", None, 0, None, None, None, None, 1000).unwrap();
        claim(&mut c, "A", Some(id), &[], TTL, 1001).unwrap();
        let r = apply_event(
            &mut c,
            "daemon",
            id,
            &Event::Cancelled {
                by: "daemon:provision-exhausted".to_string(),
            },
            1002,
        )
        .unwrap();
        assert_eq!(r.task.status, "cancelled");

        let event_count: i64 = c
            .query_row(
                "SELECT COUNT(*) FROM events WHERE kind='task_cancelled' AND subject=?1",
                params![format!("task#{id}")],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(event_count, 1, "expected exactly one task_cancelled event");
    }

    #[test]
    fn set_body_updates_task_body() {
        let (_d, mut c) = open_tmp();
        let id = create(&mut c, "boss", "t", None, 0, None, None, None, None, 1000).unwrap();
        set_body(&mut c, id, "daemon:parked:provision-exhausted", 1001).unwrap();
        let task: String = c
            .query_row("SELECT body FROM tasks WHERE id=?1", params![id], |r| {
                r.get(0)
            })
            .unwrap();
        assert_eq!(task, "daemon:parked:provision-exhausted");
    }

    #[test]
    fn pre_review_merge_block_preserves_body_and_refs() {
        let (_d, mut c) = open_tmp();
        let id = create(
            &mut c,
            "boss",
            "review PR",
            Some("Review contract: check X and Y"),
            0,
            None,
            None,
            None,
            None,
            1000,
        )
        .unwrap();
        c.execute(
            "UPDATE tasks SET status='in-review',
                 refs=json_object('pr', 1007, 'cx_est', 2, 'cx_size', 'S',
                     'cx_ready', json('true'), 'cx_not_ready_reason', json('null'))
             WHERE id=?1",
            params![id],
        )
        .unwrap();
        let read = |c: &Connection| -> (Option<String>, Option<String>) {
            c.query_row(
                "SELECT body, refs FROM tasks WHERE id=?1",
                params![id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap()
        };

        assert!(set_pre_review_merge_block(&c, id, "8aadb5bc", 1001).unwrap());
        assert!(!set_pre_review_merge_block(&c, id, "8aadb5bc", 1002).unwrap());
        let (body, refs) = read(&c);
        assert_eq!(body.as_deref(), Some("Review contract: check X and Y"));
        assert!(pre_review_merge_blocked(refs.as_deref()));
        assert!(classification_is_complete(&refs));

        assert!(clear_pre_review_merge_block(&c, id, 1003).unwrap());
        assert!(!clear_pre_review_merge_block(&c, id, 1004).unwrap());
        let (body, refs) = read(&c);
        assert_eq!(body.as_deref(), Some("Review contract: check X and Y"));
        assert!(!pre_review_merge_blocked(refs.as_deref()));
        assert!(classification_is_complete(&refs));
        assert_eq!(extract_pr_number(&refs), Some(1007));
        assert!(validate_creator_refs(Some(r#"{"pre_review_merge_blocked":"x"}"#)).is_err());
    }

    #[test]
    fn extract_pr_number_from_refs() {
        assert_eq!(extract_pr_number(&Some(r#"{"pr":42}"#.into())), Some(42),);
        assert_eq!(extract_pr_number(&Some(r#"{"pr":"99"}"#.into())), Some(99),);
        assert_eq!(extract_pr_number(&None), None);
        assert_eq!(extract_pr_number(&Some(r#"{"branch":"foo"}"#.into())), None,);
    }

    #[test]
    fn extract_repo_from_refs() {
        assert_eq!(
            extract_repo(&Some(r#"{"pr":42,"repo":"ag2trust/quorum"}"#.into())),
            Some("ag2trust/quorum".to_string()),
        );
        assert_eq!(extract_repo(&Some(r#"{"pr":42}"#.into())), None);
        assert_eq!(extract_repo(&None), None);
        assert_eq!(extract_repo(&Some(r#"{"repo":123}"#.into())), None);
    }

    #[test]
    fn creator_label_validation_rejects_routing_authority() {
        for label in [
            "complexity:1",
            "complexity:5",
            "tier:luna",
            "tier:sol",
            "effort:medium",
            "effort:high",
        ] {
            let labels = format!(r#"["type:bug","{label}"]"#);
            let err = validate_creator_labels(Some(&labels)).unwrap_err();
            assert_eq!(err.exit_code(), 2, "{label}");
            assert!(
                matches!(&err, QuorumError::Usage(m) if m.contains("daemon-owned")),
                "task-create must reject {label}, got {err:?}"
            );
        }
    }

    #[test]
    fn validate_labels_accepts_non_routing_metadata() {
        assert!(validate_labels(r#"["type:bug","area:lifecycle","priority:high"]"#).is_ok());
        assert!(
            validate_creator_labels(Some(r#"["type:bug","area:lifecycle","priority:high"]"#))
                .is_ok()
        );
    }

    #[test]
    fn task_creation_accepts_opus_55_tier_label_and_rejects_unknown_tier() {
        let (_d, mut c) = open_tmp();
        assert!(super::create(
            &mut c,
            "daemon",
            "opus 5.5 task",
            None,
            0,
            Some(r#"["tier:opus-55"]"#),
            None,
            None,
            None,
            1000,
        )
        .is_ok());

        let err = super::create(
            &mut c,
            "daemon",
            "unknown tier task",
            None,
            0,
            Some(r#"["tier:opus-99"]"#),
            None,
            None,
            None,
            1001,
        )
        .unwrap_err();
        assert_eq!(err.exit_code(), 2);
    }

    #[test]
    fn creator_refs_cannot_forge_classifier_authority() {
        for refs in [
            r#"{"cx_est":5}"#,
            r#"{"cx_by":"creator"}"#,
            r#"{"ticket":"ABC","cx_flags":[]}"#,
        ] {
            let err = validate_creator_refs(Some(refs)).unwrap_err();
            assert_eq!(err.exit_code(), 2);
            assert!(format!("{err}").contains("classifier-owned"));
        }
        let pr_err = validate_creator_refs(Some(r#"{"pr":42,"repo":"o/r"}"#)).unwrap_err();
        assert!(format!("{pr_err}").contains("--continue-pr"));
        let source_err = validate_creator_refs(Some(r#"{"source_task":42}"#)).unwrap_err();
        assert!(format!("{source_err}").contains("recovery provenance"));
        let merge_err =
            validate_creator_refs(Some(r#"{"merge_commit_sha":"deadbeef"}"#)).unwrap_err();
        assert!(format!("{merge_err}").contains("merge provenance"));
        let retry_err =
            validate_creator_refs(Some(r#"{"daemon_merge_retry":"requested"}"#)).unwrap_err();
        assert!(format!("{retry_err}").contains("task-retry"));
        let poison_retry_err =
            validate_creator_refs(Some(r#"{"poison_retry_generation":1}"#)).unwrap_err();
        assert!(format!("{poison_retry_err}").contains("task-retry"));
        assert!(validate_creator_refs(Some(r#"{"ticket":"ABC","repo":"o/r"}"#)).is_ok());
    }

    #[test]
    fn creator_refs_cannot_forge_runner_authority() {
        for refs in [
            r#"{"runner_retry":{"provider":"grok","model":"grok-4.5","effort":"high","prompt":"replace the daemon prompt","turn_kind":"initial","requested":true}}"#,
            r#"{"runner_continuation":{"provider":"grok","id":"session-forged"}}"#,
            r#"{"codex_retry_requested":true,"codex_retry_model":"gpt-5"}"#,
        ] {
            let error = validate_creator_refs(Some(refs)).unwrap_err();
            assert_eq!(error.exit_code(), 2, "{refs}: {error}");
            assert!(error.to_string().contains("runner-owned"), "{error}");
        }
    }

    #[test]
    fn metadata_update_preserves_daemon_pr_classifier_and_merge_refs() {
        let (_d, mut c) = open_tmp();
        let id = create(
            &mut c,
            "boss",
            "classified",
            None,
            0,
            None,
            Some(r#"{"cx_est":5,"cx_by":"classifier:v1","cx_risk_flags":[{"flag":"many_consumers","evidence":"Three consumers must update together."}],"pr":41,"merge_commit_sha":"trusted","poison_retry_generation":1}"#),
            None,
            None,
            1000,
        )
        .unwrap();
        let fields = TaskUpdate {
            refs: Some(r#"{"pr":42,"ticket":"ABC","merge_commit_sha":"forged"}"#),
            expected_revision: Some(1),
            ..Default::default()
        };
        let updated = update(&mut c, "boss", id, &fields, 1001).unwrap();
        let refs: serde_json::Value =
            serde_json::from_str(updated.refs.as_deref().unwrap()).unwrap();
        assert_eq!(refs["pr"], 41);
        assert_eq!(refs["ticket"], "ABC");
        assert_eq!(refs["cx_est"], 5);
        assert_eq!(refs["cx_by"], "classifier:v1");
        assert_eq!(
            refs["cx_risk_flags"],
            serde_json::json!([{
                "flag": "many_consumers",
                "evidence": "Three consumers must update together."
            }])
        );
        assert_eq!(refs[MERGE_COMMIT_SHA_REF], "trusted");
        assert_eq!(refs[POISON_RETRY_GENERATION_REF], 1);
    }

    #[test]
    fn assignee_metadata_replacement_preserves_runner_state_but_daemon_can_replace_it() {
        let (_d, mut conn) = open_tmp();
        let id = create(
            &mut conn,
            "boss",
            "runner state",
            None,
            0,
            None,
            None,
            None,
            None,
            1000,
        )
        .unwrap();
        let classifications = [crate::classify::TaskClassification {
            task_id: id,
            cx_est: 3,
            size: "M".into(),
            size_reason: "bounded test classification rationale".into(),
            ready: true,
            not_ready_reason: None,
            duplicate_of: Vec::new(),
            risk_flags: vec![],
        }];
        crate::classify::store_classifications(&mut conn, &classifications, "test:v2", 1001)
            .unwrap();
        claim(&mut conn, "worker", Some(id), &[], TTL, 1002).unwrap();
        update_refs_daemon(
            &mut conn,
            id,
            &serde_json::json!({
                "pr": 513,
                "old_metadata": "replace me",
                "runner_continuation": {"provider": "codex", "id": "thread-exact"},
                "runner_retry": {
                    "provider": "codex", "model": "gpt-5", "effort": "high",
                    "prompt": "resume exact turn", "turn_kind": "rework",
                    "continuation_id": "thread-exact", "requested": true
                },
                "runner_provider_block": {"provider": "codex", "reason": "quota"},
                "codex_thread_id": "thread-legacy",
                "codex_retry_requested": true
            })
            .to_string(),
            1003,
        )
        .unwrap();

        let updated = update(
            &mut conn,
            "worker",
            id,
            &TaskUpdate {
                refs: Some(r#"{"ticket":"ABC"}"#),
                expected_revision: Some(1),
                ..Default::default()
            },
            1004,
        )
        .unwrap();
        let refs: serde_json::Value =
            serde_json::from_str(updated.refs.as_deref().unwrap()).unwrap();
        assert_eq!(refs["ticket"], "ABC");
        assert!(refs.get("old_metadata").is_none());
        assert_eq!(refs["runner_continuation"]["id"], "thread-exact");
        assert_eq!(refs["runner_retry"]["prompt"], "resume exact turn");
        assert_eq!(refs["runner_provider_block"]["reason"], "quota");
        assert_eq!(refs["codex_thread_id"], "thread-legacy");
        assert_eq!(refs["codex_retry_requested"], true);
        assert_eq!(
            refs["cx_size_reason"],
            "bounded test classification rationale"
        );

        update_refs_daemon(
            &mut conn,
            id,
            r#"{"ticket":"daemon","runner_continuation":{"provider":"codex","id":"thread-new"}}"#,
            1005,
        )
        .unwrap();
        let task = get(&conn, id).unwrap().unwrap();
        let refs: serde_json::Value = serde_json::from_str(task.refs.as_deref().unwrap()).unwrap();
        assert_eq!(refs["ticket"], "daemon");
        assert_eq!(refs["runner_continuation"]["id"], "thread-new");
        assert!(refs.get("runner_retry").is_none());
        assert!(refs.get("runner_provider_block").is_none());
        assert!(refs.get("codex_thread_id").is_none());
        assert!(refs.get("codex_retry_requested").is_none());
        assert_eq!(refs["pr"], 513);
        assert_eq!(refs["cx_by"], "test:v2");
        assert_eq!(
            refs["cx_size_reason"],
            "bounded test classification rationale"
        );
    }

    // ── T6: lifecycle replay idempotency ──────────────────────────────────

    /// T6: replaying SignaledDone on a task already in in-review fails with
    /// InvalidTransition (Usage error), not corruption. This is the safety
    /// net for the mailbox consume-failure replay path.
    #[test]
    fn replay_signaled_done_is_harmless() {
        let (_d, mut c) = open_tmp();
        let id = create(&mut c, "boss", "t", None, 0, None, None, None, None, 1000).unwrap();
        claim(&mut c, "A", Some(id), &[], TTL, 1000).unwrap();

        // First apply: working → in-review.
        let r = apply_event(
            &mut c,
            "A",
            id,
            &Event::SignaledDone {
                pr: "42".to_string(),
            },
            1001,
        )
        .unwrap();
        assert_eq!(r.task.status, "in-review");

        // Replay: same event again (simulates consume failure + re-poll).
        let err = apply_event(
            &mut c,
            "A",
            id,
            &Event::SignaledDone {
                pr: "42".to_string(),
            },
            1002,
        );
        assert!(
            err.is_err(),
            "replay must be rejected, not silently applied"
        );

        // Task state is unchanged — no corruption.
        let task = get(&c, id).unwrap().unwrap();
        assert_eq!(task.status, "in-review");
    }

    /// T6: replaying VerdictApprove on a task already in merging fails
    /// harmlessly.
    #[test]
    fn replay_verdict_approve_is_harmless() {
        let (_d, mut c) = open_tmp();
        let id = create(&mut c, "boss", "t", None, 0, None, None, None, None, 1000).unwrap();
        claim(&mut c, "A", Some(id), &[], TTL, 1000).unwrap();
        apply_event(
            &mut c,
            "A",
            id,
            &Event::SignaledDone {
                pr: "42".to_string(),
            },
            1001,
        )
        .unwrap();
        claim(&mut c, "R", Some(id), &[], TTL, 1002).unwrap();

        // First: in-review → merging.
        let r = apply_event(&mut c, "R", id, &Event::VerdictApprove, 1003).unwrap();
        assert_eq!(r.task.status, "merging");

        // Replay: merging + VerdictApprove is invalid.
        let err = apply_event(&mut c, "R", id, &Event::VerdictApprove, 1004);
        assert!(err.is_err());

        let task = get(&c, id).unwrap().unwrap();
        assert_eq!(task.status, "merging");
    }

    /// T6: replaying a Done mailbox row after the task is cancelled fails
    /// harmlessly — the daemon's C3 path.
    #[test]
    fn replay_signaled_done_on_cancelled_task_is_harmless() {
        let (_d, mut c) = open_tmp();
        let id = create(&mut c, "boss", "t", None, 0, None, None, None, None, 1000).unwrap();
        claim(&mut c, "A", Some(id), &[], TTL, 1000).unwrap();

        apply_event(
            &mut c,
            "boss",
            id,
            &Event::Cancelled {
                by: "boss".to_string(),
            },
            1001,
        )
        .unwrap();

        // Worker tries SignaledDone on cancelled task (C3 replay scenario).
        let err = apply_event(
            &mut c,
            "A",
            id,
            &Event::SignaledDone {
                pr: "42".to_string(),
            },
            1002,
        );
        assert!(err.is_err());

        let task = get(&c, id).unwrap().unwrap();
        assert_eq!(task.status, "cancelled");
    }

    /// Rework re-claim by a different agent must preserve the original author
    /// and never overwrite it (#340). The branch (derived from author) stays
    /// stable across re-claims, preventing duplicate PRs.
    #[test]
    fn rework_recovery_claim_preserves_original_author() {
        let (_d, mut c) = open_tmp();
        let id = create(&mut c, "boss", "t", None, 0, None, None, None, None, 1000).unwrap();

        // Original author claims
        let t = claim(&mut c, "Optic-lo4x", Some(id), &[], TTL, 1000)
            .unwrap()
            .unwrap();
        assert_eq!(t.author, Some("Optic-lo4x".to_string()));

        // Author signals done
        apply_event(
            &mut c,
            "Optic-lo4x",
            id,
            &Event::SignaledDone {
                pr: "3620".to_string(),
            },
            1001,
        )
        .unwrap();

        // Reviewer claims and sends back for rework
        claim(&mut c, "Optic-c6at", Some(id), &[], TTL, 1002).unwrap();
        apply_event(&mut c, "Optic-c6at", id, &Event::VerdictChanges, 1003).unwrap();

        // Author's lease lapsed — rework context remains resumable.
        apply_event(&mut c, "system", id, &Event::LeaseExpired, 1004).unwrap();

        // Different agent claims the replacement remediation lease.
        let t = claim_remediation_rework(&mut c, "Lever-lx89", id, TTL, 1005)
            .unwrap()
            .unwrap();

        assert_eq!(
            t.author,
            Some("Optic-lo4x".to_string()),
            "author must be the original claimant, not the re-claimer"
        );
        assert_eq!(
            t.assignee,
            Some("Lever-lx89".to_string()),
            "assignee should be the new worker"
        );
    }

    /// Replacement remediation claims preserve the original author after a lease lapse (#340).
    #[test]
    fn rework_recovery_replacement_preserves_author() {
        let (_d, mut c) = open_tmp();
        let id = create(&mut c, "boss", "t", None, 0, None, None, None, None, 1000).unwrap();

        // Original author claims
        claim(&mut c, "Optic-lo4x", Some(id), &[], TTL, 1000).unwrap();

        // Author signals done → in-review
        apply_event(
            &mut c,
            "Optic-lo4x",
            id,
            &Event::SignaledDone {
                pr: "1".to_string(),
            },
            1001,
        )
        .unwrap();

        // Reviewer sends back for rework
        claim(&mut c, "R", Some(id), &[], TTL, 1002).unwrap();
        apply_event(&mut c, "R", id, &Event::VerdictChanges, 1003).unwrap();

        // Lease lapse → resumable rework.
        apply_event(&mut c, "system", id, &Event::LeaseExpired, 1004).unwrap();

        // New remediation agent claims the retained rework task.
        let t = claim_remediation_rework(&mut c, "Lever-lx89", id, TTL, 1005)
            .unwrap()
            .unwrap();
        assert_eq!(t.id, id);
        assert_eq!(
            t.author,
            Some("Optic-lo4x".to_string()),
            "auto-select claim must also preserve original author"
        );
    }

    // #101: a working task whose refs carry a PR must NOT be direct-closed
    // when the done signal omits --pr. The daemon must extract the PR from
    // refs and route through the review lifecycle instead.
    #[test]
    fn done_without_pr_flag_must_not_close_task_with_refs_pr() {
        let (_dir, mut c) = open_tmp();

        // Create and claim a task with refs containing pr:343.
        let id = create(
            &mut c,
            "system",
            "review task with PR",
            None,
            0,
            None,
            Some(r#"{"pr":343}"#),
            None,
            None,
            1000,
        )
        .unwrap();

        claim(&mut c, "worker-1", Some(id), &[], TTL, 1001).unwrap();

        // Verify extract_pr_number finds the PR in refs.
        let task = get(&c, id).unwrap().unwrap();
        assert_eq!(
            extract_pr_number(&task.refs),
            Some(343),
            "refs.pr must be extractable for backfill"
        );

        // The lifecycle transition for SignaledDone must produce in-review,
        // not a terminal state — proving direct-close is wrong here.
        let view = crate::lifecycle::TaskView {
            status: crate::lifecycle::Status::Working,
            author: Some("worker-1".into()),
            reviewer: None,
            rework_round: 0,
            rework_cap: crate::lifecycle::REWORK_CAP,
            pr: Some("343".into()),
            review_only: false,
            no_rework: false,
        };
        let (new_status, _effects) = crate::lifecycle::transition(
            &view,
            &crate::lifecycle::Event::SignaledDone { pr: "343".into() },
        )
        .unwrap();
        assert_eq!(
            new_status,
            crate::lifecycle::Status::InReview,
            "working task with PR must transition to in-review, not be direct-closed"
        );

        // Negative assertion: close_after_merge on a working task would
        // incorrectly skip the review lifecycle.
        assert_eq!(task.status, "working");
        assert!(
            extract_pr_number(&task.refs).is_some(),
            "daemon must check refs before direct-closing"
        );
    }

    #[test]
    fn get_with_notes_includes_agent_runs() {
        let (_d, mut c) = open_tmp();
        let tid = create(
            &mut c, "boss", "run-test", None, 0, None, None, None, None, TTL,
        )
        .unwrap();

        // No runs yet — empty array, not error
        let detail = get_with_notes(&c, tid).unwrap().unwrap();
        assert!(detail.agent_runs.is_empty());

        // Insert worker + reviewer + R2
        crate::agent_runs::insert(&c, tid, "Alice", "worker", "opus-4", "high", "claude", 100)
            .unwrap();
        let rev_id = crate::agent_runs::insert(
            &c, tid, "Bob", "reviewer", "sonnet-5", "medium", "claude", 200,
        )
        .unwrap();
        crate::agent_runs::close(&c, rev_id, 300, "approved").unwrap();
        crate::agent_runs::insert_r2(&c, tid, "Carol", "opus-4", "high", "claude", 250).unwrap();

        let detail = get_with_notes(&c, tid).unwrap().unwrap();
        assert_eq!(detail.agent_runs.len(), 3);

        let w = &detail.agent_runs[0];
        assert_eq!(w.agent, "Alice");
        assert_eq!(w.role, "worker");
        assert_eq!(w.sub_role, None);
        assert_eq!(w.ended_at, None);

        let r = &detail.agent_runs[1];
        assert_eq!(r.agent, "Bob");
        assert_eq!(r.role, "reviewer");
        assert_eq!(r.end_reason.as_deref(), Some("approved"));
        assert_eq!(r.ended_at, Some(300));

        let r2 = &detail.agent_runs[2];
        assert_eq!(r2.agent, "Carol");
        assert_eq!(r2.role, "reviewer");
        assert_eq!(r2.sub_role.as_deref(), Some("r2"));
    }

    // ── Recovery budget tests ────────────────────────────────────────────

    #[test]
    fn recovery_budget_increments_on_agent_failed() {
        let (_d, mut c) = open_tmp();
        let tid = create(
            &mut c,
            "boss",
            "crash-test",
            None,
            5,
            None,
            None,
            None,
            None,
            100,
        )
        .unwrap();

        // Claim → working
        let t = claim(&mut c, "w1", None, &[], TTL, 200).unwrap().unwrap();
        assert_eq!(t.id, tid);
        assert_eq!(t.status, "working");

        // Worker dies → AgentFailed → open, recovery_attempts = 1
        let tr = apply_event(
            &mut c,
            "daemon",
            tid,
            &Event::AgentFailed {
                reason: "crashed".into(),
            },
            300,
        )
        .unwrap();
        assert_eq!(tr.task.status, "open");
        assert_eq!(tr.task.recovery_attempts, 1);
    }

    #[test]
    fn recovery_budget_increments_on_lease_expired() {
        let (_d, mut c) = open_tmp();
        let tid = create(
            &mut c,
            "boss",
            "expire-test",
            None,
            5,
            None,
            None,
            None,
            None,
            100,
        )
        .unwrap();

        claim(&mut c, "w1", None, &[], TTL, 200).unwrap();

        let tr = apply_event(&mut c, "daemon", tid, &Event::LeaseExpired, 300).unwrap();
        assert_eq!(tr.task.status, "open");
        assert_eq!(tr.task.recovery_attempts, 1);
    }

    #[test]
    fn recovery_budget_parks_on_exhaustion() {
        let (_d, mut c) = open_tmp();
        let tid = create(
            &mut c,
            "boss",
            "exhaust-test",
            None,
            5,
            None,
            None,
            None,
            None,
            100,
        )
        .unwrap();

        // Exhaust the budget: 3 crash cycles
        for attempt in 1..=MAX_RECOVERY_ATTEMPTS {
            claim(&mut c, "w1", None, &[], TTL, attempt * 100).unwrap();
            let tr = apply_event(
                &mut c,
                "daemon",
                tid,
                &Event::AgentFailed {
                    reason: "crashed".into(),
                },
                attempt * 100 + 50,
            )
            .unwrap();
            assert_eq!(tr.task.status, "open", "attempt {attempt} should reopen");
            assert_eq!(tr.task.recovery_attempts, attempt);
        }

        // Attempt 4: claim again, crash → should park, not reopen
        claim(&mut c, "w1", None, &[], TTL, 500).unwrap();
        let tr = apply_event(
            &mut c,
            "daemon",
            tid,
            &Event::AgentFailed {
                reason: "crashed again".into(),
            },
            550,
        )
        .unwrap();
        assert_eq!(tr.task.status, "failed");
        assert!(
            tr.effects
                .iter()
                .any(|e| matches!(e, Effect::NotifyOwner { reason } if reason.contains("recovery budget exhausted"))),
            "must notify owner of budget exhaustion"
        );
    }

    #[test]
    fn rework_recovery_budget_parks_without_respawning() {
        let (_d, mut c) = open_tmp();
        let id = create(
            &mut c,
            "boss",
            "rework recovery budget",
            None,
            5,
            None,
            None,
            None,
            None,
            100,
        )
        .unwrap();
        claim(&mut c, "author", Some(id), &[], TTL, 200).unwrap();
        apply_event(
            &mut c,
            "author",
            id,
            &Event::SignaledDone { pr: "42".into() },
            300,
        )
        .unwrap();
        apply_event(
            &mut c,
            "reviewer",
            id,
            &Event::ReviewerAttached {
                agent: "reviewer".into(),
            },
            400,
        )
        .unwrap();
        apply_event(&mut c, "reviewer", id, &Event::VerdictChanges, 500).unwrap();

        for attempt in 1..=MAX_RECOVERY_ATTEMPTS {
            claim_remediation_rework(&mut c, "replacement", id, TTL, 600 + attempt)
                .unwrap()
                .expect("retained remediation context must be claimable");
            let recovered = apply_event(
                &mut c,
                "daemon",
                id,
                &Event::AgentFailed {
                    reason: "remediation crashed".into(),
                },
                650 + attempt,
            )
            .unwrap();
            assert_eq!(recovered.task.status, "rework", "attempt {attempt}");
            assert_eq!(
                recovered.task.recovery_attempts, attempt,
                "attempt {attempt}"
            );
            assert_eq!(recovered.task.rework_round, 1, "attempt {attempt}");
            assert_eq!(extract_pr_number(&recovered.task.refs), Some(42));
            assert!(recovered.effects.contains(&Effect::ResumeWorker));
        }

        claim_remediation_rework(&mut c, "replacement", id, TTL, 700)
            .unwrap()
            .expect("the final bounded attempt must claim");
        let exhausted = apply_event(&mut c, "daemon", id, &Event::LeaseExpired, 750).unwrap();
        assert_eq!(exhausted.task.status, "failed");
        assert_eq!(exhausted.task.recovery_attempts, MAX_RECOVERY_ATTEMPTS);
        assert_eq!(exhausted.task.rework_round, 1);
        assert_eq!(extract_pr_number(&exhausted.task.refs), Some(42));
        assert!(
            !exhausted.effects.contains(&Effect::ResumeWorker),
            "a terminal budget exhaustion must not request another worker"
        );
    }

    #[test]
    fn recovery_budget_resets_on_signaled_done() {
        let (_d, mut c) = open_tmp();
        let tid = create(
            &mut c,
            "boss",
            "reset-test",
            None,
            5,
            None,
            None,
            None,
            None,
            100,
        )
        .unwrap();

        // Crash once → recovery_attempts = 1
        claim(&mut c, "w1", None, &[], TTL, 200).unwrap();
        apply_event(
            &mut c,
            "daemon",
            tid,
            &Event::AgentFailed {
                reason: "crash".into(),
            },
            300,
        )
        .unwrap();

        // Re-claim and succeed → SignaledDone → in-review, counter resets
        claim(&mut c, "w2", None, &[], TTL, 400).unwrap();
        let tr = apply_event(
            &mut c,
            "w2",
            tid,
            &Event::SignaledDone { pr: "42".into() },
            500,
        )
        .unwrap();
        assert_eq!(tr.task.status, "in-review");
        assert_eq!(tr.task.recovery_attempts, 0);
    }

    #[test]
    fn recovery_budget_resets_on_rework_pushed() {
        let (_d, mut c) = open_tmp();
        let tid = create(
            &mut c,
            "boss",
            "rework-reset",
            None,
            5,
            None,
            None,
            None,
            None,
            100,
        )
        .unwrap();

        // claim → submit → review → rework
        claim(&mut c, "w1", Some(tid), &[], TTL, 200).unwrap();
        apply_event(
            &mut c,
            "w1",
            tid,
            &Event::SignaledDone { pr: "10".into() },
            300,
        )
        .unwrap();
        apply_event(
            &mut c,
            "daemon",
            tid,
            &Event::ReviewerAttached { agent: "r1".into() },
            400,
        )
        .unwrap();
        apply_event(&mut c, "r1", tid, &Event::VerdictChanges, 500).unwrap();

        // Install remediation lease (as the daemon would).
        claim_remediation_rework(&mut c, "w1", tid, TTL, 510).unwrap();

        // Rework crash → rework, recovery_attempts = 1
        apply_event(
            &mut c,
            "daemon",
            tid,
            &Event::AgentFailed {
                reason: "rework crash".into(),
            },
            600,
        )
        .unwrap();
        let t = get(&c, tid).unwrap().unwrap();
        assert_eq!(t.status, "rework");
        assert_eq!(t.recovery_attempts, 1);

        // The replacement worker finishes the retained remediation round.
        claim_remediation_rework(&mut c, "w1", tid, TTL, 700).unwrap();
        apply_event(&mut c, "w1", tid, &Event::ReworkPushed, 800).unwrap();
        // ReworkPushed resets recovery_attempts.
        let t = get(&c, tid).unwrap().unwrap();
        assert_eq!(t.recovery_attempts, 0, "ReworkPushed resets counter");

        // New rework cycle to test ReworkPushed specifically:
        // Bump recovery_attempts via raw SQL to simulate prior crashes
        c.execute(
            "UPDATE tasks SET recovery_attempts = 2 WHERE id = ?1",
            params![tid],
        )
        .unwrap();

        // VerdictChanges → rework (does NOT touch recovery_attempts)
        apply_event(
            &mut c,
            "daemon",
            tid,
            &Event::ReviewerAttached { agent: "r2".into() },
            900,
        )
        .unwrap();
        apply_event(&mut c, "r2", tid, &Event::VerdictChanges, 1000).unwrap();
        let t = get(&c, tid).unwrap().unwrap();
        assert_eq!(
            t.recovery_attempts, 2,
            "VerdictChanges must not touch counter"
        );

        // Install remediation lease (as the daemon would after VerdictChanges).
        claim_remediation_rework(&mut c, "w1", tid, TTL, 1010).unwrap();

        // ReworkPushed → in-review (resets counter)
        let tr = apply_event(&mut c, "w1", tid, &Event::ReworkPushed, 1100).unwrap();
        assert_eq!(tr.task.status, "in-review");
        assert_eq!(
            tr.task.recovery_attempts, 0,
            "ReworkPushed should reset recovery_attempts"
        );
    }

    #[test]
    fn rework_via_verdict_does_not_increment_recovery() {
        let (_d, mut c) = open_tmp();
        let tid = create(
            &mut c,
            "boss",
            "rework-no-inc",
            None,
            5,
            None,
            None,
            None,
            None,
            100,
        )
        .unwrap();

        claim(&mut c, "w1", None, &[], TTL, 200).unwrap();
        apply_event(
            &mut c,
            "w1",
            tid,
            &Event::SignaledDone { pr: "99".into() },
            300,
        )
        .unwrap();
        apply_event(
            &mut c,
            "daemon",
            tid,
            &Event::ReviewerAttached { agent: "r1".into() },
            400,
        )
        .unwrap();

        // VerdictChanges → rework: must NOT touch recovery_attempts
        let tr = apply_event(&mut c, "r1", tid, &Event::VerdictChanges, 500).unwrap();
        assert_eq!(tr.task.status, "rework");
        assert_eq!(tr.task.recovery_attempts, 0);
    }

    #[test]
    fn recovery_budget_survives_daemon_restart_pattern() {
        let (_d, mut c) = open_tmp();
        let tid = create(
            &mut c,
            "boss",
            "restart-test",
            None,
            5,
            None,
            None,
            None,
            None,
            100,
        )
        .unwrap();

        // Crash twice via "daemon restart recovery" pattern (same as recovery.rs)
        for attempt in 1..=2 {
            claim(&mut c, "w1", None, &[], TTL, attempt * 100).unwrap();
            apply_event(
                &mut c,
                "daemon",
                tid,
                &Event::AgentFailed {
                    reason: "daemon restart recovery (working task)".to_string(),
                },
                attempt * 100 + 50,
            )
            .unwrap();
        }

        let t = get(&c, tid).unwrap().unwrap();
        assert_eq!(t.recovery_attempts, 2);

        // Third crash
        claim(&mut c, "w1", None, &[], TTL, 400).unwrap();
        apply_event(
            &mut c,
            "daemon",
            tid,
            &Event::AgentFailed {
                reason: "daemon restart recovery (working task)".into(),
            },
            450,
        )
        .unwrap();

        let t = get(&c, tid).unwrap().unwrap();
        assert_eq!(t.recovery_attempts, 3);

        // Fourth crash → parked
        claim(&mut c, "w1", None, &[], TTL, 500).unwrap();
        let tr = apply_event(
            &mut c,
            "daemon",
            tid,
            &Event::AgentFailed {
                reason: "daemon restart recovery (working task)".into(),
            },
            550,
        )
        .unwrap();
        assert_eq!(tr.task.status, "failed");
    }

    #[test]
    fn lifecycle_rejection_consumes_recovery_budget() {
        let (_d, mut c) = open_tmp();
        let tid = create(
            &mut c,
            "boss",
            "reject-test",
            None,
            5,
            None,
            None,
            None,
            None,
            100,
        )
        .unwrap();

        // Simulate the daemon's C3 path: worker submits, lifecycle rejects,
        // daemon fires AgentFailed with the rejection reason.
        for attempt in 1..=MAX_RECOVERY_ATTEMPTS {
            claim(&mut c, "w1", None, &[], TTL, attempt * 100).unwrap();
            let tr = apply_event(
                &mut c,
                "daemon",
                tid,
                &Event::AgentFailed {
                    reason: "lifecycle transition rejected at done signal: not-holder".into(),
                },
                attempt * 100 + 50,
            )
            .unwrap();
            assert_eq!(tr.task.status, "open", "attempt {attempt} should reopen");
            assert_eq!(tr.task.recovery_attempts, attempt);
        }

        // Attempt 4: budget exhausted → parked, not reopened
        claim(&mut c, "w1", None, &[], TTL, 500).unwrap();
        let tr = apply_event(
            &mut c,
            "daemon",
            tid,
            &Event::AgentFailed {
                reason: "lifecycle transition rejected at done signal: not-holder".into(),
            },
            550,
        )
        .unwrap();
        assert_eq!(tr.task.status, "failed");

        // Verify the park includes the failure cause
        let has_cause = tr.effects.iter().any(|e| {
            matches!(e, Effect::NotifyOwner { reason }
                if reason.contains("recovery budget exhausted")
                    && reason.contains("not-holder"))
        });
        assert!(has_cause, "park must include the rejection cause");
    }

    #[test]
    fn no_fourth_spawn_after_budget_exhaustion() {
        let (_d, mut c) = open_tmp();
        let tid = create(
            &mut c,
            "boss",
            "no-respawn",
            None,
            5,
            None,
            None,
            None,
            None,
            100,
        )
        .unwrap();

        // Exhaust the budget with deterministic lifecycle rejections
        for attempt in 1..=MAX_RECOVERY_ATTEMPTS {
            claim(&mut c, "w1", None, &[], TTL, attempt * 100).unwrap();
            apply_event(
                &mut c,
                "daemon",
                tid,
                &Event::AgentFailed {
                    reason: "lifecycle transition rejected at done signal: task is cancelled"
                        .into(),
                },
                attempt * 100 + 50,
            )
            .unwrap();
        }

        // Fourth crash → parked
        claim(&mut c, "w1", None, &[], TTL, 500).unwrap();
        let tr = apply_event(
            &mut c,
            "daemon",
            tid,
            &Event::AgentFailed {
                reason: "lifecycle transition rejected at done signal: task is cancelled".into(),
            },
            550,
        )
        .unwrap();
        assert_eq!(tr.task.status, "failed");

        // Task is now terminal — claim must fail (no 4th spawn possible)
        let claimed = claim(&mut c, "w2", None, &[], TTL, 600).unwrap();
        assert!(claimed.is_none(), "must not claim a parked task");
    }

    #[test]
    fn exhaustion_message_carries_last_failure_reason() {
        let (_d, mut c) = open_tmp();
        let tid = create(
            &mut c,
            "boss",
            "cause-test",
            None,
            5,
            None,
            None,
            None,
            None,
            100,
        )
        .unwrap();

        // Burn the budget with mixed reasons — the last one is what matters
        claim(&mut c, "w1", None, &[], TTL, 200).unwrap();
        apply_event(
            &mut c,
            "daemon",
            tid,
            &Event::AgentFailed {
                reason: "worker process died".into(),
            },
            250,
        )
        .unwrap();

        claim(&mut c, "w1", None, &[], TTL, 300).unwrap();
        apply_event(
            &mut c,
            "daemon",
            tid,
            &Event::AgentFailed {
                reason: "worker process died".into(),
            },
            350,
        )
        .unwrap();

        claim(&mut c, "w1", None, &[], TTL, 400).unwrap();
        apply_event(
            &mut c,
            "daemon",
            tid,
            &Event::AgentFailed {
                reason: "worker process died".into(),
            },
            450,
        )
        .unwrap();

        // Fourth attempt — the reason in this event is the one that shows up
        claim(&mut c, "w1", None, &[], TTL, 500).unwrap();
        let tr = apply_event(
            &mut c,
            "daemon",
            tid,
            &Event::AgentFailed {
                reason: "lifecycle transition rejected at done signal: not-holder".into(),
            },
            550,
        )
        .unwrap();
        assert_eq!(tr.task.status, "failed");

        let reason = tr
            .effects
            .iter()
            .find_map(|e| match e {
                Effect::NotifyOwner { reason } => Some(reason.as_str()),
                _ => None,
            })
            .expect("must have NotifyOwner effect");
        assert!(
            reason
                .contains("last failure: lifecycle transition rejected at done signal: not-holder"),
            "exhaustion message must carry the triggering failure reason, got: {reason}"
        );
    }

    #[test]
    fn parked_task_retry_preserves_pr_and_dependency_context() {
        let (_dir, mut conn) = open_tmp();
        let dep = create(
            &mut conn, "owner", "dep", None, 0, None, None, None, None, 10,
        )
        .unwrap();
        let task_id = create(
            &mut conn,
            "owner",
            "task",
            Some("original task context"),
            0,
            None,
            None,
            Some(&format!("[{dep}]")),
            Some(419),
            11,
        )
        .unwrap();
        conn.execute(
            "UPDATE tasks
             SET status='in-review', refs='{\"pr\":419,\"branch\":\"feature/x\"}',
                 author='worker', reviewer='reviewer', rework_round=2
             WHERE id=?1",
            params![task_id],
        )
        .unwrap();

        let parked = park(
            &mut conn,
            task_id,
            "reviewer repo mismatch",
            "in-review",
            12,
        )
        .unwrap()
        .unwrap();
        assert_eq!(parked.status, "failed");
        assert_eq!(parked.body.as_deref(), Some("original task context"));
        let expected_deps = format!("[{dep}]");
        assert_eq!(parked.depends_on.as_deref(), Some(expected_deps.as_str()));
        let refs: serde_json::Value =
            serde_json::from_str(parked.refs.as_deref().unwrap()).unwrap();
        assert_eq!(refs["pr"], 419);
        assert_eq!(refs["branch"], "feature/x");
        assert_eq!(refs["daemon_parked_reason"], "reviewer repo mismatch");

        let retried = retry_parked(&mut conn, task_id, "operator", true, 13)
            .unwrap()
            .unwrap();
        assert_eq!(retried.status, "in-review");
        assert_eq!(retried.body.as_deref(), Some("original task context"));
        assert_eq!(retried.author.as_deref(), Some("worker"));
        assert_eq!(retried.reviewer.as_deref(), Some("reviewer"));
        assert_eq!(retried.rework_round, 2);
        assert_eq!(retried.depends_on.as_deref(), Some(expected_deps.as_str()));
        let refs: serde_json::Value =
            serde_json::from_str(retried.refs.as_deref().unwrap()).unwrap();
        assert_eq!(refs["pr"], 419);
        assert!(refs.get("daemon_parked").is_none());
        assert_eq!(refs[POISON_RETRY_GENERATION_REF], 1);
    }

    #[test]
    fn daemon_owned_push_rejection_park_alerts_owner() {
        let (_dir, mut conn) = open_tmp();
        let task_id = create(
            &mut conn, "owner", "task", None, 0, None, None, None, None, 10,
        )
        .unwrap();
        let reason = "daemon-owned push rejected: worker signaled unbound PR #10; daemon creates initial PRs";

        park(&mut conn, task_id, reason, "open", 11)
            .unwrap()
            .expect("active task must park");

        let alert: (String, String, String, String, i64, String) = conn
            .query_row(
                "SELECT author, kind, body, refs, expires_at, recipient
                 FROM messages WHERE refs=?1",
                params![format!("task:{task_id}")],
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
            .expect("push-rejection park must alert the owner");
        assert_eq!(alert.0, "daemon");
        assert_eq!(alert.1, "alert");
        assert!(alert.2.contains(reason));
        assert!(alert.2.contains("quorum task-retry"));
        assert_eq!(alert.3, format!("task:{task_id}"));
        assert_eq!(alert.4, 11 + crate::feed::DEFAULT_MESSAGE_TTL_SECS);
        assert_eq!(alert.5, "owner");
    }

    #[test]
    /// Owner policy: a retryable daemon park (here a push-rejection park) never
    /// holds its decomposition graph; siblings keep reviewer and dispatch
    /// authority and `task-retry` resumes the child under the active graph.
    fn daemon_push_rejection_park_keeps_parent_graph_active() {
        let (_dir, mut conn) = open_tmp();
        conn.execute(
            "INSERT INTO tasks(title,status,created_by,created_at,updated_at)
             VALUES ('parent','open','owner',1,1)",
            [],
        )
        .unwrap();
        let graph = crate::decomposition::begin_planning(
            &mut conn,
            &crate::decomposition::BeginPlanning {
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
        assert!(crate::decomposition::set_frozen_phase(
            &mut conn,
            graph,
            "freeze-requested",
            "preclassifying",
            None,
            2
        )
        .unwrap());
        let child = |key: &str| {
            crate::decomposition::PlannedChild {
            local_key: key.into(),
            title: key.into(),
            body: format!("deliver {key}"),
            labels: None,
            classification_refs: r#"{"cx_est":2,"cx_size":"S","cx_ready":true,"cx_not_ready_reason":null,"cx_by":"test:v2"}"#.into(),
            prerequisite_keys: vec![],
            source_dependency_ids: vec![],
        }
        };
        let ids = crate::decomposition::materialize_graph(
            &mut conn,
            graph,
            1,
            &[child("a"), child("b")],
            1,
            4,
        )
        .unwrap()
        .unwrap();
        let reason = "daemon-owned push rejected: non-fast-forward";

        park(&mut conn, ids[0], reason, "open", 10)
            .unwrap()
            .expect("child must park");

        let graph_state = |conn: &Connection| -> (String, Option<String>, Option<String>) {
            conn.query_row(
                "SELECT state,hold_code,hold_summary FROM task_decompositions WHERE id=?1",
                [graph],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .unwrap()
        };
        assert_eq!(graph_state(&conn), ("active".into(), None, None));
        let graph_side_effects: (i64, i64) = conn
            .query_row(
                "SELECT (SELECT COUNT(*) FROM events WHERE kind='task_graph_blocked'),
                        (SELECT COUNT(*) FROM messages
                         WHERE kind='alert' AND body LIKE '%task graph blocked%')",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!(graph_side_effects, (0, 0));
        assert!(
            crate::decomposition_review::is_reviewable_graph_member(&conn, ids[1]).unwrap(),
            "a parked sibling must not withhold reviewer authority"
        );
        assert!(
            list_implementation_ready_open(&conn)
                .unwrap()
                .iter()
                .any(|task| task.id == ids[1]),
            "a parked sibling must not withhold dispatch"
        );

        let retried = retry_parked(&mut conn, ids[0], "operator", true, 11)
            .unwrap()
            .expect("parked child must resume");
        assert_eq!(retried.status, "open");
        assert_eq!(graph_state(&conn), ("active".into(), None, None));
        let unblocked: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM events WHERE kind='task_graph_unblocked'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(unblocked, 0, "a graph that was never held is not unblocked");
    }

    fn blocked_graph_with_parked_children(
        conn: &mut Connection,
        hold_code: &str,
        hold_summary: &str,
        child_refs: &str,
    ) -> (i64, i64, i64) {
        let source = create(conn, "owner", "source", None, 0, None, None, None, None, 1).unwrap();
        let affected = create(
            conn, "owner", "affected", None, 0, None, None, None, None, 1,
        )
        .unwrap();
        let retried = create(conn, "owner", "retried", None, 0, None, None, None, None, 1).unwrap();
        conn.execute("UPDATE tasks SET status='decomposed' WHERE id=?1", [source])
            .unwrap();
        conn.execute(
            "INSERT INTO task_decompositions(
                 source_task_id,state,active,freeze_active,planned_source_revision,
                 plan_revision,accepted_plan_revision,hold_code,hold_summary,created_at,updated_at)
             VALUES (?1,'blocked',1,0,1,1,1,?2,?3,1,1)",
            params![source, hold_code, hold_summary],
        )
        .unwrap();
        let graph = conn.last_insert_rowid();
        conn.execute(
            "INSERT INTO task_graph_members(graph_id,task_id,local_key,plan_revision,active)
             VALUES (?1,?2,'affected',1,1),(?1,?3,'retried',1,1)",
            params![graph, affected, retried],
        )
        .unwrap();
        conn.execute(
            "UPDATE tasks SET status='failed',refs=?2 WHERE id=?1",
            params![retried, child_refs],
        )
        .unwrap();
        (graph, affected, retried)
    }

    #[test]
    fn retry_parked_leaves_unrelated_or_legacy_graph_holds_blocked() {
        let parked = r#"{"daemon_parked":true,"daemon_resume_status":"open"}"#;
        for (name, hold_code, affected_task, policy_parked, legacy_summary) in [
            (
                "different child",
                "generated-child-failed",
                true,
                false,
                false,
            ),
            (
                "reviewer blocker",
                "boundary-violation",
                false,
                false,
                false,
            ),
            ("policy park", "generated-child-failed", false, true, false),
            (
                "legacy summary",
                "generated-child-failed",
                false,
                false,
                true,
            ),
        ] {
            let (_dir, mut conn) = open_tmp();
            let provisional_summary = serde_json::json!({"affected_task": 0, "reason": "failed"});
            let (graph, affected, retried) = blocked_graph_with_parked_children(
                &mut conn,
                hold_code,
                &provisional_summary.to_string(),
                if policy_parked {
                    r#"{"daemon_parked":true,"daemon_resume_status":"open","classifier_policy_parked":true}"#
                } else {
                    parked
                },
            );
            let summary = if legacy_summary {
                "generated child task #old failed: failed".to_owned()
            } else {
                serde_json::json!({
                    "affected_task": if affected_task { affected } else { retried },
                    "reason": "failed",
                })
                .to_string()
            };
            conn.execute(
                "UPDATE task_decompositions SET hold_summary=?2 WHERE id=?1",
                params![graph, summary],
            )
            .unwrap();

            let result = retry_parked(&mut conn, retried, "operator", true, 2)
                .unwrap()
                .expect("parked child retry must succeed");
            assert_eq!(
                result.status,
                if policy_parked { "failed" } else { "open" },
                "{name}"
            );
            let state: (String, String, String) = conn
                .query_row(
                    "SELECT state,hold_code,hold_summary FROM task_decompositions WHERE id=?1",
                    [graph],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                )
                .unwrap();
            assert_eq!(state.0, "blocked", "{name}");
            assert_eq!(state.1, hold_code, "{name}");
            assert_eq!(
                conn.query_row(
                    "SELECT COUNT(*) FROM events WHERE kind='task_graph_unblocked'",
                    [],
                    |row| row.get::<_, i64>(0),
                )
                .unwrap(),
                0,
                "{name} must not reactivate the graph"
            );
        }
    }

    #[test]
    fn daemon_push_rejection_park_skips_graph_block_with_retry_marker() {
        let (_dir, mut conn) = open_tmp();
        conn.execute(
            "INSERT INTO tasks(title,status,created_by,created_at,updated_at)
             VALUES ('parent','open','owner',1,1)",
            [],
        )
        .unwrap();
        let graph = crate::decomposition::begin_planning(
            &mut conn,
            &crate::decomposition::BeginPlanning {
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
        assert!(crate::decomposition::set_frozen_phase(
            &mut conn,
            graph,
            "freeze-requested",
            "preclassifying",
            None,
            2
        )
        .unwrap());
        let child = |key: &str| {
            crate::decomposition::PlannedChild {
            local_key: key.into(),
            title: key.into(),
            body: format!("deliver {key}"),
            labels: None,
            classification_refs: r#"{"cx_est":2,"cx_size":"S","cx_ready":true,"cx_not_ready_reason":null,"cx_by":"test:v2"}"#.into(),
            prerequisite_keys: vec![],
            source_dependency_ids: vec![],
        }
        };
        let ids = crate::decomposition::materialize_graph(
            &mut conn,
            graph,
            1,
            &[child("a"), child("b")],
            1,
            4,
        )
        .unwrap()
        .unwrap();
        conn.execute(
            "UPDATE tasks SET refs=?2 WHERE id=?1",
            rusqlite::params![ids[0], r#"{"runner_retry":{"requested":true}}"#,],
        )
        .unwrap();
        let reason = "daemon-owned push rejected: non-fast-forward";

        park(&mut conn, ids[0], reason, "open", 10)
            .unwrap()
            .expect("child must park");

        let state: String = conn
            .query_row(
                "SELECT state FROM task_decompositions WHERE id=?1",
                [graph],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(
            state, "active",
            "graph stays active when retry marker present"
        );
    }

    #[test]
    fn parked_rework_retry_becomes_claimable_by_replacement_worker() {
        let (_dir, mut conn) = open_tmp();
        let task_id = create(
            &mut conn,
            "owner",
            "task",
            Some("original task context"),
            0,
            None,
            None,
            None,
            Some(419),
            10,
        )
        .unwrap();
        conn.execute(
            "UPDATE tasks
             SET status='rework', assignee='dead-worker', author='original-worker',
                 rework_round=2
             WHERE id=?1",
            params![task_id],
        )
        .unwrap();
        park(
            &mut conn,
            task_id,
            "recovery budget exhausted",
            "rework",
            11,
        )
        .unwrap()
        .unwrap();

        let retried = retry_parked(&mut conn, task_id, "operator", true, 12)
            .unwrap()
            .unwrap();
        assert_eq!(retried.status, "rework");
        let refs: serde_json::Value =
            serde_json::from_str(retried.refs.as_deref().unwrap()).unwrap();
        assert_eq!(refs[PARKED_REWORK_RETRY_REF], true);

        let claimed = claim_provider_retry_rework(&mut conn, "replacement", task_id, TTL, 13)
            .unwrap()
            .expect("explicitly retried rework must be claimable");
        assert_eq!(claimed.status, "rework");
        assert_eq!(claimed.assignee.as_deref(), Some("replacement"));
        assert_eq!(claimed.author.as_deref(), Some("original-worker"));
        assert_eq!(claimed.rework_round, 2);
        let active_claims: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM claims
                 WHERE target=?1 AND holder='replacement' AND active=1 AND expires_at>13",
                params![lease_target(task_id)],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(active_claims, 1);
    }

    #[test]
    fn provider_retry_rework_claim_waits_for_dependencies() {
        let (_dir, mut conn) = open_tmp();
        let dependency = create(
            &mut conn,
            "owner",
            "dependency",
            None,
            0,
            None,
            None,
            None,
            None,
            10,
        )
        .unwrap();
        let dependencies = format!("[{dependency}]");
        let task_id = create(
            &mut conn,
            "owner",
            "task",
            None,
            0,
            None,
            Some(r#"{"codex_retry_requested":true}"#),
            Some(&dependencies),
            None,
            11,
        )
        .unwrap();
        conn.execute(
            "UPDATE tasks SET status='rework' WHERE id=?1",
            params![task_id],
        )
        .unwrap();

        assert!(
            claim_provider_retry_rework(&mut conn, "replacement", task_id, TTL, 12)
                .unwrap()
                .is_none()
        );
        assert_eq!(get(&conn, task_id).unwrap().unwrap().assignee, None);

        conn.execute(
            "UPDATE tasks SET status='done' WHERE id=?1",
            params![dependency],
        )
        .unwrap();
        let claimed = claim_provider_retry_rework(&mut conn, "replacement", task_id, TTL, 13)
            .unwrap()
            .expect("done dependency must allow provider retry rework claim");
        assert_eq!(claimed.id, task_id);
    }

    #[test]
    fn dependency_ready_rework_listing_defers_retained_remediation_retry() {
        let (_dir, mut conn) = open_tmp();
        let dependency = create(
            &mut conn,
            "owner",
            "dependency",
            None,
            0,
            None,
            None,
            None,
            None,
            10,
        )
        .unwrap();
        let dependencies = format!("[{dependency}]");
        let task_id = create(
            &mut conn,
            "owner",
            "retained remediation retry",
            None,
            0,
            None,
            Some(r#"{"cx_est":3,"cx_size":"M","cx_ready":true,"cx_not_ready_reason":null}"#),
            Some(&dependencies),
            None,
            11,
        )
        .unwrap();
        conn.execute(
            "UPDATE tasks SET status='rework' WHERE id=?1",
            params![task_id],
        )
        .unwrap();
        assert!(
            retain_blocked_remediation_retry(&mut conn, task_id, "fix the blocker", 12).unwrap()
        );

        assert!(
            list_dependency_ready_rework(&conn)
                .unwrap()
                .into_iter()
                .all(|task| task.id != task_id),
            "the retry scan must not select a dependency-blocked task"
        );
        let blocked = get(&conn, task_id).unwrap().unwrap();
        let blocked_refs: serde_json::Value =
            serde_json::from_str(blocked.refs.as_deref().unwrap()).unwrap();
        assert_eq!(blocked_refs[PARKED_REWORK_RETRY_REF], true);
        assert_eq!(blocked_refs["remediation_feedback"], "fix the blocker");
        let claims: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM claims WHERE target=?1",
                params![lease_target(task_id)],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(claims, 0, "the scan must not attempt a remediation claim");

        conn.execute(
            "UPDATE tasks SET status='done' WHERE id=?1",
            params![dependency],
        )
        .unwrap();
        let selected = list_dependency_ready_rework(&conn).unwrap();
        assert!(selected.iter().any(|task| task.id == task_id));
        assert!(claim_remediation_rework_with_feedback(
            &mut conn,
            "replacement",
            task_id,
            TTL,
            13,
            Some("fix the blocker"),
        )
        .unwrap()
        .is_some());
    }

    #[test]
    fn provider_retry_with_malformed_refs_is_a_clean_negative() {
        let (_dir, mut conn) = open_tmp();
        let task_id = create(
            &mut conn, "owner", "task", None, 0, None, None, None, None, 10,
        )
        .unwrap();
        conn.execute(
            "UPDATE tasks SET status='rework', refs='{' WHERE id=?1",
            params![task_id],
        )
        .unwrap();

        assert!(
            claim_provider_retry_rework(&mut conn, "replacement", task_id, TTL, 11)
                .unwrap()
                .is_none()
        );
        assert_eq!(get(&conn, task_id).unwrap().unwrap().assignee, None);
    }

    #[test]
    fn neutral_retry_marker_precedes_stale_codex_request_during_claim() {
        let (_dir, mut conn) = open_tmp();
        let task_id = create(
            &mut conn,
            "owner",
            "task",
            None,
            0,
            None,
            Some(
                r#"{"runner_retry":{"provider":"codex","model":"gpt-5","effort":"high","prompt":"finish","turn_kind":"rework","continuation_id":"thread-new","requested":false},"codex_retry_requested":true}"#,
            ),
            None,
            None,
            10,
        )
        .unwrap();
        crate::classify::store_classifications(
            &mut conn,
            &[crate::classify::TaskClassification {
                task_id,
                cx_est: 3,
                size: "M".into(),
                size_reason: "bounded test classification rationale".into(),
                ready: true,
                not_ready_reason: None,
                duplicate_of: vec![],
                risk_flags: vec![],
            }],
            "unit-test:v2",
            10,
        )
        .unwrap();
        conn.execute(
            "UPDATE tasks SET status='rework' WHERE id=?1",
            params![task_id],
        )
        .unwrap();

        assert!(
            claim_provider_retry_rework(&mut conn, "replacement", task_id, TTL, 11)
                .unwrap()
                .is_none()
        );
        assert_eq!(get(&conn, task_id).unwrap().unwrap().assignee, None);
    }

    #[test]
    fn parked_merging_retry_records_one_shot_merge_intent_with_pr_context() {
        let (_dir, mut conn) = open_tmp();
        let task_id = create(
            &mut conn,
            "owner",
            "task",
            None,
            0,
            None,
            None,
            None,
            Some(419),
            10,
        )
        .unwrap();
        conn.execute(
            "UPDATE tasks
             SET status='merging', author='worker', reviewer='reviewer'
             WHERE id=?1",
            params![task_id],
        )
        .unwrap();
        park(&mut conn, task_id, "merge policy blocked", "merging", 11)
            .unwrap()
            .unwrap();

        let retried = retry_parked(&mut conn, task_id, "operator", true, 12)
            .unwrap()
            .unwrap();
        assert_eq!(retried.status, "merging");
        assert_eq!(extract_pr_number(&retried.refs), Some(419));
        assert_eq!(retried.author.as_deref(), Some("worker"));
        assert_eq!(retried.reviewer.as_deref(), Some("reviewer"));
        let refs: serde_json::Value =
            serde_json::from_str(retried.refs.as_deref().unwrap()).unwrap();
        assert_eq!(refs[MERGE_RETRY_REF], MERGE_RETRY_REQUESTED);

        let claimed = claim_merge_retry(&mut conn, 13).unwrap().unwrap();
        let refs: serde_json::Value =
            serde_json::from_str(claimed.refs.as_deref().unwrap()).unwrap();
        assert_eq!(refs[MERGE_RETRY_REF], MERGE_RETRY_ATTEMPTING);
        assert!(claim_merge_retry(&mut conn, 14).unwrap().is_none());
    }

    #[test]
    fn approved_merge_attempt_is_durable_and_cannot_be_admitted_twice() {
        let (_dir, mut conn) = open_tmp();
        let task_id = create(
            &mut conn,
            "owner",
            "task",
            None,
            0,
            None,
            Some(r#"{"pr":419}"#),
            None,
            None,
            10,
        )
        .unwrap();
        conn.execute(
            "UPDATE tasks SET status='merging', author='worker', reviewer='reviewer' WHERE id=?1",
            [task_id],
        )
        .unwrap();

        assert!(begin_approved_merge_attempt(&mut conn, task_id, 11).unwrap());
        assert!(!begin_approved_merge_attempt(&mut conn, task_id, 12).unwrap());
        let task = get(&conn, task_id).unwrap().unwrap();
        let refs: serde_json::Value = serde_json::from_str(task.refs.as_deref().unwrap()).unwrap();
        assert_eq!(refs[MERGE_RETRY_REF], MERGE_RETRY_ATTEMPTING);
        let starts: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM events WHERE kind='merge_attempt_started' AND subject=?1",
                [lease_target(task_id)],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(starts, 1);
    }

    #[test]
    fn merge_retry_success_atomically_completes_and_consumes_approvals() {
        let (_dir, mut conn) = open_tmp();
        let task_id = create(
            &mut conn,
            "owner",
            "task",
            None,
            0,
            None,
            Some(r#"{"pr":419,"daemon_merge_retry":"attempting"}"#),
            None,
            None,
            10,
        )
        .unwrap();
        conn.execute(
            "UPDATE tasks SET status='merging',author='worker',reviewer='r2' WHERE id=?1",
            [task_id],
        )
        .unwrap();
        for role in ["r1", "r2"] {
            crate::approvals::record(
                &mut conn,
                &crate::approvals::Approval {
                    pr_number: 419,
                    review_role: role.into(),
                    task_id,
                    author: "worker".into(),
                    reviewer: role.into(),
                    verdict: "approved".into(),
                    blocking_count: 0,
                    approved_head_sha: "head".into(),
                },
            )
            .unwrap();
        }

        let completed = complete_approved_merge(&mut conn, task_id, 419, "merge-sha", 11).unwrap();
        assert_eq!(completed.task.status, "done");
        assert!(crate::approvals::get_for_pr(&conn, 419).unwrap().is_empty());
        let refs: serde_json::Value =
            serde_json::from_str(completed.task.refs.as_deref().unwrap()).unwrap();
        assert!(refs.get(MERGE_RETRY_REF).is_none());
        assert_eq!(refs[MERGE_COMMIT_SHA_REF], "merge-sha");
    }

    #[test]
    fn dependency_base_wait_defers_then_parks_with_missing_merge_sha() {
        let (_dir, mut conn) = open_tmp();
        let dependency = create(
            &mut conn,
            "owner",
            "dependency",
            None,
            0,
            None,
            Some(r#"{"merge_commit_sha":"deadbeef"}"#),
            None,
            None,
            10,
        )
        .unwrap();
        conn.execute(
            "UPDATE tasks SET status='done',completion_provenance='merged' WHERE id=?1",
            [dependency],
        )
        .unwrap();
        let child = create(
            &mut conn,
            "owner",
            "child",
            None,
            0,
            None,
            Some(
                r#"{"cx_est":3,"cx_size":"M","cx_ready":true,"cx_not_ready_reason":null,"cx_by":"test:v2"}"#,
            ),
            Some(&format!("[{dependency}]")),
            None,
            11,
        )
        .unwrap();

        let commits = dependency_merge_commits(
            &conn,
            get(&conn, child).unwrap().unwrap().depends_on.as_deref(),
        )
        .unwrap();
        assert_eq!(
            commits,
            DependencyMergeCommitResolution::Resolved(vec![DependencyMergeCommit {
                task_id: dependency,
                root_dependency_id: dependency,
                pr_number: None,
                merge_commit_sha: Some("deadbeef".into()),
            }])
        );

        let reason = "fetched origin/develop does not yet contain dependency merge commit deadbeef";
        for now in [12, 13] {
            let claimed = claim(&mut conn, "worker", Some(child), &[], TTL, now)
                .unwrap()
                .expect("dispatchable dependency child must claim before deferral");
            assert_eq!(claimed.status, "working");
            assert_eq!(
                defer_dependency_base_wait(&mut conn, child, "worker", reason, now).unwrap(),
                Some(DependencyBaseWaitDisposition::Deferred { attempt: now - 11 })
            );
            let task = get(&conn, child).unwrap().unwrap();
            assert_eq!(task.status, "open");
            assert!(!has_live_lease(&conn, child, now));
        }

        let claimed = claim(&mut conn, "worker", Some(child), &[], TTL, 14)
            .unwrap()
            .expect("the released child must remain claimable through the wait bound");
        assert_eq!(claimed.status, "working");
        assert_eq!(
            defer_dependency_base_wait(&mut conn, child, "worker", reason, 14).unwrap(),
            Some(DependencyBaseWaitDisposition::Parked { attempt: 3 })
        );
        let task = get(&conn, child).unwrap().unwrap();
        assert_eq!(task.status, "failed");
        let refs: serde_json::Value = serde_json::from_str(task.refs.as_deref().unwrap()).unwrap();
        assert_eq!(refs[DEPENDENCY_BASE_WAIT_ATTEMPTS_REF], 3);
        assert_eq!(refs[PARKED_REASON_REF], reason);
    }

    fn mark_done_for_dependency_provenance(conn: &Connection, task_id: i64) {
        conn.execute("UPDATE tasks SET status='done' WHERE id=?1", [task_id])
            .unwrap();
    }

    fn insert_completed_dependency_graph(
        conn: &Connection,
        source_task_id: i64,
        child_ids: &[i64],
    ) -> i64 {
        conn.execute(
            "INSERT INTO task_decompositions(
                 source_task_id,state,active,freeze_active,planned_source_revision,
                 plan_revision,accepted_plan_revision,created_at,updated_at
             ) VALUES (?1,'completed',0,0,1,1,1,1,1)",
            [source_task_id],
        )
        .unwrap();
        let graph_id = conn.last_insert_rowid();
        for (index, child_id) in child_ids.iter().enumerate() {
            conn.execute(
                "INSERT INTO task_graph_members(graph_id,task_id,local_key,plan_revision,active)
                 VALUES (?1,?2,?3,1,1)",
                rusqlite::params![graph_id, child_id, format!("child-{index}")],
            )
            .unwrap();
        }
        graph_id
    }

    #[test]
    fn dependency_merge_commits_expands_every_completed_graph_child() {
        let (_dir, mut conn) = open_tmp();
        let source = create(
            &mut conn, "owner", "source", None, 0, None, None, None, None, 1,
        )
        .unwrap();
        let first = create(
            &mut conn,
            "owner",
            "first child",
            None,
            0,
            None,
            Some(r#"{"merge_commit_sha":"1111111111111111111111111111111111111111"}"#),
            None,
            None,
            1,
        )
        .unwrap();
        let second = create(
            &mut conn,
            "owner",
            "second child",
            None,
            0,
            None,
            Some(r#"{"merge_commit_sha":"2222222222222222222222222222222222222222"}"#),
            None,
            None,
            1,
        )
        .unwrap();
        for task_id in [source, first, second] {
            mark_done_for_dependency_provenance(&conn, task_id);
        }
        insert_completed_dependency_graph(&conn, source, &[first, second]);

        assert_eq!(
            dependency_merge_commits(&conn, Some(&format!("[{source}]"))).unwrap(),
            DependencyMergeCommitResolution::Resolved(vec![
                DependencyMergeCommit {
                    task_id: first,
                    root_dependency_id: source,
                    pr_number: None,
                    merge_commit_sha: Some("1111111111111111111111111111111111111111".into()),
                },
                DependencyMergeCommit {
                    task_id: second,
                    root_dependency_id: source,
                    pr_number: None,
                    merge_commit_sha: Some("2222222222222222222222222222222222222222".into()),
                },
            ])
        );
    }

    #[test]
    fn dependency_merge_commits_expands_nested_completed_graphs() {
        let (_dir, mut conn) = open_tmp();
        let source = create(
            &mut conn, "owner", "source", None, 0, None, None, None, None, 1,
        )
        .unwrap();
        let nested_source = create(
            &mut conn,
            "owner",
            "nested source",
            None,
            0,
            None,
            None,
            None,
            None,
            1,
        )
        .unwrap();
        let outer_leaf = create(
            &mut conn,
            "owner",
            "outer leaf",
            None,
            0,
            None,
            Some(r#"{"merge_commit_sha":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}"#),
            None,
            None,
            1,
        )
        .unwrap();
        let nested_leaf = create(
            &mut conn,
            "owner",
            "nested leaf",
            None,
            0,
            None,
            Some(r#"{"merge_commit_sha":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"}"#),
            None,
            None,
            1,
        )
        .unwrap();
        for task_id in [source, nested_source, outer_leaf, nested_leaf] {
            mark_done_for_dependency_provenance(&conn, task_id);
        }
        insert_completed_dependency_graph(&conn, nested_source, &[nested_leaf]);
        insert_completed_dependency_graph(&conn, source, &[nested_source, outer_leaf]);

        assert_eq!(
            dependency_merge_commits(&conn, Some(&format!("[{source}]"))).unwrap(),
            DependencyMergeCommitResolution::Resolved(vec![
                DependencyMergeCommit {
                    task_id: nested_leaf,
                    root_dependency_id: source,
                    pr_number: None,
                    merge_commit_sha: Some("bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb".into()),
                },
                DependencyMergeCommit {
                    task_id: outer_leaf,
                    root_dependency_id: source,
                    pr_number: None,
                    merge_commit_sha: Some("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".into()),
                },
            ])
        );
    }

    #[test]
    fn dependency_merge_commits_fails_closed_for_incomplete_graph_or_child() {
        let (_dir, mut conn) = open_tmp();
        let source = create(
            &mut conn, "owner", "source", None, 0, None, None, None, None, 1,
        )
        .unwrap();
        let child = create(
            &mut conn, "owner", "child", None, 0, None, None, None, None, 1,
        )
        .unwrap();
        mark_done_for_dependency_provenance(&conn, source);
        insert_completed_dependency_graph(&conn, source, &[child]);
        assert_eq!(
            dependency_merge_commits(&conn, Some(&format!("[{source}]"))).unwrap(),
            DependencyMergeCommitResolution::Unresolved {
                reason: format!(
                    "dependency #{source} completed decomposition graph child #{child} is not done"
                ),
            }
        );

        conn.execute(
            "UPDATE task_decompositions SET state='active',active=1 WHERE source_task_id=?1",
            [source],
        )
        .unwrap();
        mark_done_for_dependency_provenance(&conn, child);
        assert_eq!(
            dependency_merge_commits(&conn, Some(&format!("[{source}]"))).unwrap(),
            DependencyMergeCommitResolution::Unresolved {
                reason: format!("dependency #{source} decomposition graph is not completed"),
            }
        );

        conn.execute("UPDATE tasks SET status='decomposed' WHERE id=?1", [source])
            .unwrap();
        let dependent = create(
            &mut conn,
            "owner",
            "dependent of active graph",
            None,
            0,
            None,
            None,
            Some(&format!("[{source}]")),
            None,
            2,
        )
        .unwrap();
        assert!(
            !get(&conn, dependent).unwrap().unwrap().ready,
            "the established dependency-ready gate keeps active decomposition sources out of admission"
        );
        assert!(
            claim(&mut conn, "worker", Some(dependent), &[], TTL, 2)
                .unwrap()
                .is_none(),
            "the established dependency claim gate must remain authoritative"
        );

        let stale_member = create(
            &mut conn,
            "owner",
            "stale active member",
            None,
            0,
            None,
            None,
            None,
            None,
            3,
        )
        .unwrap();
        mark_done_for_dependency_provenance(&conn, stale_member);
        conn.execute("UPDATE tasks SET status='done' WHERE id=?1", [source])
            .unwrap();
        conn.execute(
            "UPDATE task_decompositions SET state='completed',active=0 WHERE source_task_id=?1",
            [source],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO task_graph_members(graph_id,task_id,local_key,plan_revision,active)
             SELECT id,?2,'stale',2,1 FROM task_decompositions WHERE source_task_id=?1",
            rusqlite::params![source, stale_member],
        )
        .unwrap();
        assert_eq!(
            dependency_merge_commits(&conn, Some(&format!("[{source}]"))).unwrap(),
            DependencyMergeCommitResolution::Unresolved {
                reason: format!(
                    "dependency #{source} completed decomposition graph membership is ambiguous"
                ),
            }
        );
    }

    #[test]
    fn provider_retry_rework_dependency_base_wait_preserves_rework_then_parks() {
        let (_dir, mut conn) = open_tmp();
        let dependency = create(
            &mut conn,
            "owner",
            "dependency",
            None,
            0,
            None,
            Some(r#"{"merge_commit_sha":"deadbeef"}"#),
            None,
            None,
            10,
        )
        .unwrap();
        conn.execute(
            "UPDATE tasks SET status='done',completion_provenance='merged' WHERE id=?1",
            [dependency],
        )
        .unwrap();
        let child = create(
            &mut conn,
            "owner",
            "provider retry child",
            None,
            0,
            None,
            Some(
                r#"{"cx_est":3,"cx_size":"M","cx_ready":true,"cx_not_ready_reason":null,"cx_by":"test:v2","codex_retry_requested":true}"#,
            ),
            Some(&format!("[{dependency}]")),
            None,
            11,
        )
        .unwrap();
        conn.execute("UPDATE tasks SET status='rework' WHERE id=?1", [child])
            .unwrap();

        let reason = "fetched origin/develop does not yet contain dependency merge commit deadbeef";
        for now in [12, 13] {
            let claimed = claim_provider_retry_rework(&mut conn, "replacement", child, TTL, now)
                .unwrap()
                .expect("dependency-ready provider retry must claim rework");
            assert_eq!(claimed.status, "rework");
            assert_eq!(
                defer_dependency_base_wait(&mut conn, child, "replacement", reason, now).unwrap(),
                Some(DependencyBaseWaitDisposition::Deferred { attempt: now - 11 })
            );
            let task = get(&conn, child).unwrap().unwrap();
            assert_eq!(task.status, "rework");
            assert!(task.assignee.is_none());
            assert!(!has_live_lease(&conn, child, now));
        }

        let claimed = claim_provider_retry_rework(&mut conn, "replacement", child, TTL, 14)
            .unwrap()
            .expect("rework remains claimable after a stale-base deferral");
        assert_eq!(claimed.status, "rework");
        assert_eq!(
            defer_dependency_base_wait(&mut conn, child, "replacement", reason, 14).unwrap(),
            Some(DependencyBaseWaitDisposition::Parked { attempt: 3 })
        );
        let task = get(&conn, child).unwrap().unwrap();
        assert_eq!(task.status, "failed");
        let refs: serde_json::Value = serde_json::from_str(task.refs.as_deref().unwrap()).unwrap();
        assert_eq!(refs[DEPENDENCY_BASE_WAIT_ATTEMPTS_REF], 3);
        assert_eq!(refs[PARKED_RESUME_STATUS_REF], "rework");
        assert_eq!(refs[PARKED_REASON_REF], reason);
        assert!(!has_live_lease(&conn, child, 14));
    }

    #[test]
    fn merge_retry_invalidation_atomically_deletes_stale_role_and_sampling() {
        let (_dir, mut conn) = open_tmp();
        let task_id = create(
            &mut conn,
            "owner",
            "task",
            None,
            0,
            None,
            Some(r#"{"pr":419,"daemon_merge_retry":"attempting"}"#),
            None,
            None,
            10,
        )
        .unwrap();
        conn.execute(
            "UPDATE tasks SET status='merging',author='worker',reviewer='r2' WHERE id=?1",
            [task_id],
        )
        .unwrap();
        crate::review_audits::record_r2_requirement(&mut conn, task_id, 419, "head", true).unwrap();
        for role in ["r1", "r2"] {
            crate::approvals::record(
                &mut conn,
                &crate::approvals::Approval {
                    pr_number: 419,
                    review_role: role.into(),
                    task_id,
                    author: "worker".into(),
                    reviewer: role.into(),
                    verdict: "approved".into(),
                    blocking_count: 0,
                    approved_head_sha: "head".into(),
                },
            )
            .unwrap();
        }

        let invalidated = invalidate_merge_retry(
            &mut conn,
            task_id,
            419,
            StaleMergeRetryEvidence {
                roles: &["r2"],
                sampling_head: Some("head"),
            },
            "R2 stale",
            11,
        )
        .unwrap();
        assert_eq!(invalidated.task.status, "in-review");
        assert!(crate::approvals::get(&conn, 419, "r1").unwrap().is_some());
        assert!(crate::approvals::get(&conn, 419, "r2").unwrap().is_none());
        assert_eq!(
            crate::review_audits::r2_requirement(&conn, task_id, 419, "head").unwrap(),
            None
        );
        let refs: serde_json::Value =
            serde_json::from_str(invalidated.task.refs.as_deref().unwrap()).unwrap();
        assert!(refs.get(MERGE_RETRY_REF).is_none());
    }

    #[test]
    fn worker_fixable_merge_retry_atomically_enters_actionable_rework() {
        let (_dir, mut conn) = open_tmp();
        let task_id = create(
            &mut conn,
            "owner",
            "task",
            None,
            0,
            None,
            Some(r#"{"pr":419,"daemon_merge_retry":"attempting"}"#),
            None,
            None,
            10,
        )
        .unwrap();
        conn.execute(
            "UPDATE tasks SET status='merging',author='worker',reviewer='r2' WHERE id=?1",
            [task_id],
        )
        .unwrap();
        for role in ["r1", "r2"] {
            crate::approvals::record(
                &mut conn,
                &crate::approvals::Approval {
                    pr_number: 419,
                    review_role: role.into(),
                    task_id,
                    author: "worker".into(),
                    reviewer: role.into(),
                    verdict: "approved".into(),
                    blocking_count: 0,
                    approved_head_sha: "head".into(),
                },
            )
            .unwrap();
        }

        let feedback = "merge conflict\n\nMerge main into the PR branch.";
        let transition = rework_approved_merge(&mut conn, task_id, 419, feedback, 11).unwrap();
        assert_eq!(transition.task.status, "rework");
        assert_eq!(transition.task.rework_round, 1);
        assert_eq!(transition.task.assignee.as_deref(), Some("worker"));
        assert!(crate::approvals::get_for_pr(&conn, 419).unwrap().is_empty());
        let refs: serde_json::Value =
            serde_json::from_str(transition.task.refs.as_deref().unwrap()).unwrap();
        assert!(refs.get(MERGE_RETRY_REF).is_none());
        assert_eq!(refs[PARKED_REWORK_RETRY_REF], true);
        assert_eq!(refs["remediation_feedback"], feedback);
        let (rework_events, review_events): (i64, i64) = conn
            .query_row(
                "SELECT
                   SUM(kind='task_rework'),
                   SUM(kind='task_in_review')
                 FROM events WHERE subject=?1",
                [lease_target(task_id)],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!(rework_events, 1);
        assert_eq!(review_events, 0);
    }

    #[test]
    fn worker_fixable_merge_retry_rolls_back_when_attempt_marker_is_missing() {
        let (_dir, mut conn) = open_tmp();
        let task_id = create(
            &mut conn,
            "owner",
            "task",
            None,
            0,
            None,
            Some(r#"{"pr":419}"#),
            None,
            None,
            10,
        )
        .unwrap();
        conn.execute(
            "UPDATE tasks SET status='merging',author='worker',reviewer='r2' WHERE id=?1",
            [task_id],
        )
        .unwrap();
        crate::approvals::record(
            &mut conn,
            &crate::approvals::Approval {
                pr_number: 419,
                review_role: "r1".into(),
                task_id,
                author: "worker".into(),
                reviewer: "r1".into(),
                verdict: "approved".into(),
                blocking_count: 0,
                approved_head_sha: "head".into(),
            },
        )
        .unwrap();

        let error = match rework_approved_merge(&mut conn, task_id, 419, "fix merge", 11) {
            Ok(_) => panic!("missing attempt marker must reject rework disposition"),
            Err(error) => error,
        };
        assert!(error.to_string().contains("lost admitted merge authority"));
        assert_eq!(get(&conn, task_id).unwrap().unwrap().status, "merging");
        assert!(crate::approvals::get(&conn, 419, "r1").unwrap().is_some());
        let rework_events: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM events WHERE subject=?1 AND kind='task_rework'",
                [lease_target(task_id)],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(rework_events, 0);
    }

    #[test]
    fn merge_retry_optional_evidence_repair_retains_attempt_boundary() {
        let (_dir, mut conn) = open_tmp();
        let task_id = create(
            &mut conn,
            "owner",
            "task",
            None,
            0,
            None,
            Some(r#"{"pr":419,"daemon_merge_retry":"attempting"}"#),
            None,
            None,
            10,
        )
        .unwrap();
        conn.execute(
            "UPDATE tasks SET status='merging',author='worker',reviewer='r1' WHERE id=?1",
            [task_id],
        )
        .unwrap();
        for role in ["r1", "r2"] {
            crate::approvals::record(
                &mut conn,
                &crate::approvals::Approval {
                    pr_number: 419,
                    review_role: role.into(),
                    task_id,
                    author: "worker".into(),
                    reviewer: role.into(),
                    verdict: "approved".into(),
                    blocking_count: 0,
                    approved_head_sha: "head".into(),
                },
            )
            .unwrap();
        }

        assert!(repair_merge_retry_evidence(
            &mut conn,
            task_id,
            419,
            &["r2"],
            "optional R2 stale",
            11,
        )
        .unwrap());
        let task = get(&conn, task_id).unwrap().unwrap();
        assert_eq!(task.status, "merging");
        let refs: serde_json::Value = serde_json::from_str(task.refs.as_deref().unwrap()).unwrap();
        assert_eq!(refs[MERGE_RETRY_REF], MERGE_RETRY_ATTEMPTING);
        assert!(crate::approvals::get(&conn, 419, "r1").unwrap().is_some());
        assert!(crate::approvals::get(&conn, 419, "r2").unwrap().is_none());
        let events: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM events
                 WHERE subject=?1 AND kind='merge_retry_authority_repaired'",
                [lease_target(task_id)],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(events, 1);
    }

    #[test]
    fn dependency_park_retry_restores_same_open_task_without_spawning_early() {
        let (_dir, mut conn) = open_tmp();
        let dep = create(
            &mut conn, "owner", "dep", None, 0, None, None, None, None, 10,
        )
        .unwrap();
        let child = create(
            &mut conn,
            "owner",
            "child",
            None,
            0,
            None,
            None,
            Some(&format!("[{dep}]")),
            None,
            11,
        )
        .unwrap();
        conn.execute("UPDATE tasks SET status='failed' WHERE id=?1", params![dep])
            .unwrap();
        crate::sweep::cascade_dead_deps(&conn, 12, 100).unwrap();
        assert_eq!(get(&conn, child).unwrap().unwrap().status, "failed");
        assert!(
            claim(&mut conn, "worker", None, &[], TTL, 13)
                .unwrap()
                .is_none(),
            "parked dependency task must not be provisioned"
        );

        let retried = retry_parked(&mut conn, child, "operator", true, 14)
            .unwrap()
            .unwrap();
        assert_eq!(retried.status, "open");
        assert!(!retried.ready, "failed dependency must still gate the task");
        assert!(
            claim(&mut conn, "worker", None, &[], TTL, 15)
                .unwrap()
                .is_none(),
            "retry must preserve dependency gating"
        );
    }

    #[test]
    fn update_refs_daemon_bypasses_assignee_guard() {
        let (_dir, mut conn) = open_tmp();
        let now = 1000;
        let id = create(
            &mut conn,
            "creator",
            "Test task",
            None,
            0,
            None,
            None,
            None,
            None,
            now,
        )
        .unwrap();
        // Claim as "worker-1" so assignee is set.
        claim(&mut conn, "worker-1", Some(id), &[], TTL, now).unwrap();
        // Normal update as "daemon" fails — not the assignee.
        let res = update(
            &mut conn,
            "daemon",
            id,
            &TaskUpdate {
                refs: Some(r#"{"thread":"abc"}"#),
                ..Default::default()
            },
            now,
        );
        assert!(res.is_err(), "regular update by non-assignee must fail");
        // Daemon-authoritative refs update succeeds.
        update_refs_daemon(&mut conn, id, r#"{"thread":"abc"}"#, now).unwrap();
        let t = get(&conn, id).unwrap().unwrap();
        let refs: serde_json::Value = serde_json::from_str(t.refs.as_deref().unwrap()).unwrap();
        assert_eq!(refs["thread"], "abc");
        assert_eq!(refs["cx_est"], 3);
    }

    #[test]
    fn provider_retry_worker_is_atomic_and_requeues_implementation() {
        let (_dir, mut conn) = open_tmp();
        let id = create(
            &mut conn, "owner", "task", None, 0, None, None, None, None, 10,
        )
        .unwrap();
        claim(&mut conn, "worker", Some(id), &[], TTL, 11).unwrap();
        update_refs_daemon(
            &mut conn,
            id,
            r#"{"pr":419,"codex_thread_id":"thread-old","codex_provider_blocked":true,"codex_provider_error":"quota","codex_retry_model":"gpt","codex_retry_effort":"high","codex_retry_prompt":"fix blocker","codex_retry_turn_kind":"rework","codex_retry_thread_id":"thread-old","keep":"yes"}"#,
            12,
        )
        .unwrap();
        conn.execute(
            "UPDATE tasks SET rework_round=2, author='original-author' WHERE id=?1",
            params![id],
        )
        .unwrap();

        let retried = retry_provider_blocked(&mut conn, id, "operator", 13)
            .unwrap()
            .unwrap();
        assert_eq!(retried.status, "open");
        assert!(retried.assignee.is_none());
        let refs: serde_json::Value =
            serde_json::from_str(retried.refs.as_deref().unwrap()).unwrap();
        assert_eq!(refs["keep"], "yes");
        assert_eq!(refs["pr"], 419);
        assert_eq!(refs["codex_thread_id"], "thread-old");
        assert_eq!(refs[POISON_RETRY_GENERATION_REF], 1);
        assert!(crate::runner_state::requested_retry(&refs, "codex").is_some());
        assert!(refs.get("codex_retry_requested").is_none());
        assert_eq!(retried.rework_round, 2);
        assert_eq!(retried.author.as_deref(), Some("original-author"));
        let active_lease: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM claims WHERE target=?1 AND active=1",
                params![lease_target(id)],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(active_lease, 0);
        let audit_count: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM events WHERE kind='task_provider_retry' AND subject=?1",
                params![format!("task#{id}")],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(audit_count, 1);
        assert!(refs.get("codex_provider_blocked").is_none());
        assert!(refs.get("codex_provider_error").is_none());
        assert!(retry_provider_blocked(&mut conn, id, "operator", 14)
            .unwrap()
            .is_none());

        claim(&mut conn, "retry-worker", Some(id), &[], TTL, 15).unwrap();
        let submitted = apply_event(
            &mut conn,
            "retry-worker",
            id,
            &Event::SignaledDone { pr: "419".into() },
            16,
        )
        .unwrap()
        .task;
        assert_eq!(submitted.status, "in-review");
        let submitted_refs: serde_json::Value =
            serde_json::from_str(submitted.refs.as_deref().unwrap()).unwrap();
        assert!(submitted_refs.get("codex_retry_requested").is_none());
        assert!(submitted_refs.get("codex_retry_prompt").is_none());
        assert_eq!(submitted_refs["codex_thread_id"], "thread-old");
    }

    #[test]
    fn neutral_provider_retry_is_atomic_and_cleared_on_submit() {
        let (_dir, mut conn) = open_tmp();
        let id = create(
            &mut conn, "owner", "task", None, 0, None, None, None, None, 10,
        )
        .unwrap();
        claim(&mut conn, "worker", Some(id), &[], TTL, 11).unwrap();
        let refs = serde_json::json!({
            "pr": 420,
            "runner_provider_block": {
                "provider": "codex", "reason": "quota"
            },
            "runner_retry": {
                "provider": "codex", "model": "gpt-5", "effort": "high",
                "prompt": "finish exact turn", "turn_kind": "rework",
                "continuation_id": "thread-neutral"
            }
        });
        update_refs_daemon(&mut conn, id, &refs.to_string(), 12).unwrap();

        let retried = retry_provider_blocked(&mut conn, id, "operator", 13)
            .unwrap()
            .unwrap();
        assert_eq!(retried.status, "open");
        let queued: serde_json::Value =
            serde_json::from_str(retried.refs.as_deref().unwrap()).unwrap();
        let retry = crate::runner_state::requested_retry(&queued, "codex").unwrap();
        assert_eq!(retry.prompt, "finish exact turn");
        assert_eq!(retry.continuation_id.as_deref(), Some("thread-neutral"));
        assert!(queued
            .get(crate::runner_state::PROVIDER_BLOCK_REF)
            .is_none());

        claim(&mut conn, "retry-worker", Some(id), &[], TTL, 14).unwrap();
        let submitted = apply_event(
            &mut conn,
            "retry-worker",
            id,
            &Event::SignaledDone { pr: "420".into() },
            15,
        )
        .unwrap()
        .task;
        let submitted_refs: serde_json::Value =
            serde_json::from_str(submitted.refs.as_deref().unwrap()).unwrap();
        assert!(submitted_refs.get(crate::runner_state::RETRY_REF).is_none());
        assert_eq!(
            submitted_refs[crate::runner_state::CONTINUATION_REF]["id"],
            "thread-neutral"
        );
    }

    #[test]
    fn provider_retry_rejects_review_phase() {
        let (_dir, mut conn) = open_tmp();
        let id = create(
            &mut conn,
            "owner",
            "review",
            None,
            0,
            None,
            Some(r#"{"codex_provider_blocked":true,"codex_provider_error":"auth"}"#),
            None,
            Some(42),
            10,
        )
        .unwrap();
        assert!(retry_provider_blocked(&mut conn, id, "operator", 11)
            .unwrap()
            .is_none());
    }

    #[test]
    fn provider_retry_rejects_unblocked_and_terminal_tasks() {
        let (_dir, mut conn) = open_tmp();
        let id = create(
            &mut conn, "owner", "task", None, 0, None, None, None, None, 10,
        )
        .unwrap();
        assert!(retry_provider_blocked(&mut conn, id, "operator", 11)
            .unwrap()
            .is_none());
        update_refs_daemon(&mut conn, id, r#"{"codex_provider_blocked":true}"#, 12).unwrap();
        close_manual(&mut conn, "owner", id, "obsolete", None, 13).unwrap();
        assert!(retry_provider_blocked(&mut conn, id, "operator", 14)
            .unwrap()
            .is_none());
    }

    fn requested_codex_retry() -> PendingTurn {
        PendingTurn {
            provider: "codex".into(),
            model: "gpt-5".into(),
            effort: "high".into(),
            prompt: "finish exact turn".into(),
            turn_kind: "rework".into(),
            continuation_id: Some("thread-neutral".into()),
            requested: true,
        }
    }

    fn discard_notes(conn: &Connection, id: i64) -> Vec<(String, String)> {
        conn.prepare("SELECT agent, body FROM task_notes WHERE task_id=?1 ORDER BY id")
            .unwrap()
            .query_map(params![id], |row| Ok((row.get(0)?, row.get(1)?)))
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap()
    }

    fn error_rows(conn: &Connection) -> i64 {
        conn.query_row("SELECT COUNT(*) FROM errors", [], |row| row.get(0))
            .unwrap()
    }

    fn discard_refs(conn: &Connection, id: i64) -> serde_json::Value {
        serde_json::from_str(get(conn, id).unwrap().unwrap().refs.as_deref().unwrap()).unwrap()
    }

    /// A claimed `working` task whose requested neutral Codex retry also left
    /// historical Codex keys and a worker continuation behind.
    fn claimed_task_with_requested_retry(conn: &mut Connection) -> i64 {
        let id = create(conn, "owner", "task", None, 0, None, None, None, None, 10).unwrap();
        claim(conn, "worker", Some(id), &[], TTL, 11).unwrap();
        let mut refs = serde_json::json!({
            "pr": 420,
            crate::runner_state::CONTINUATION_REF: {"provider": "codex", "id": "thread-neutral"},
            "codex_thread_id": "thread-old",
            "codex_retry_requested": true,
            "codex_retry_model": "gpt-5",
            "codex_retry_effort": "high",
            "codex_retry_prompt": "finish exact turn",
            "codex_retry_turn_kind": "rework",
            "codex_retry_thread_id": "thread-old"
        });
        refs[crate::runner_state::RETRY_REF] =
            serde_json::to_value(requested_codex_retry()).unwrap();
        update_refs_daemon(conn, id, &refs.to_string(), 12).unwrap();
        id
    }

    fn assert_runner_retry_absent(refs: &serde_json::Value) {
        for key in [
            crate::runner_state::RETRY_REF,
            crate::runner_state::CONTINUATION_REF,
            crate::runner_state::PROVIDER_BLOCK_REF,
            "codex_thread_id",
            "codex_provider_blocked",
            "codex_provider_error",
            "codex_retry_requested",
            "codex_retry_model",
            "codex_retry_effort",
            "codex_retry_prompt",
            "codex_retry_turn_kind",
            "codex_retry_thread_id",
        ] {
            assert!(refs.get(key).is_none(), "{key} survived discard: {refs}");
        }
    }

    #[test]
    fn unresumable_runner_retry_discard_clears_turn_and_notes_once() {
        let (_dir, mut conn) = open_tmp();
        let id = claimed_task_with_requested_retry(&mut conn);

        let outcome = discard_unresumable_runner_retry(
            &mut conn,
            id,
            "worker",
            &requested_codex_retry(),
            "worker.M.claude-opus",
            13,
        )
        .unwrap();

        assert_eq!(outcome, RunnerRetryDiscard::Discarded);
        let task = get(&conn, id).unwrap().unwrap();
        assert_eq!(task.status, "working");
        assert_eq!(task.assignee.as_deref(), Some("worker"));
        let refs = discard_refs(&conn, id);
        assert_runner_retry_absent(&refs);
        assert_eq!(refs["pr"], 420);
        assert!(refs.get(PARKED_REWORK_RETRY_REF).is_none());
        let notes = discard_notes(&conn, id);
        assert_eq!(notes.len(), 1);
        assert_eq!(notes[0].0, "daemon");
        for fragment in ["codex/gpt-5", "effort high", "worker.M.claude-opus"] {
            assert!(notes[0].1.contains(fragment), "note {:?}", notes[0].1);
        }

        // Bounded: the cleared turn can never be discarded (or noted) again.
        let again = discard_unresumable_runner_retry(
            &mut conn,
            id,
            "worker",
            &requested_codex_retry(),
            "worker.M.claude-opus",
            14,
        )
        .unwrap();
        assert_eq!(again, RunnerRetryDiscard::NoLongerMatching);
        assert_eq!(discard_notes(&conn, id).len(), 1);
        assert_eq!(discard_refs(&conn, id), refs);
        assert_eq!(error_rows(&conn), 0);
    }

    #[test]
    fn unresumable_runner_retry_discard_mismatch_is_clean_negative() {
        let (_dir, mut conn) = open_tmp();
        let id = claimed_task_with_requested_retry(&mut conn);
        let before = get(&conn, id).unwrap().unwrap();

        let mut mismatches = Vec::new();
        for (field, edit) in [
            (
                "provider",
                (|t: &mut PendingTurn| t.provider = "claude".into()) as fn(&mut _),
            ),
            ("model", |t| t.model = "gpt-4".into()),
            ("effort", |t| t.effort = "low".into()),
            ("prompt", |t| t.prompt = "other".into()),
            ("turn_kind", |t| t.turn_kind = "initial".into()),
            ("continuation", |t| {
                t.continuation_id = Some("thread-x".into())
            }),
            ("no continuation", |t| t.continuation_id = None),
            ("not requested", |t| t.requested = false),
        ] {
            let mut turn = requested_codex_retry();
            edit(&mut turn);
            mismatches.push((field.to_string(), "worker", turn));
        }
        mismatches.push(("holder".into(), "other-worker", requested_codex_retry()));
        for (label, holder, turn) in &mismatches {
            let outcome =
                discard_unresumable_runner_retry(&mut conn, id, holder, turn, "profile-b", 13)
                    .unwrap();
            assert_eq!(outcome, RunnerRetryDiscard::NoLongerMatching, "{label}");
        }
        assert_eq!(
            discard_unresumable_runner_retry(
                &mut conn,
                id + 100,
                "worker",
                &requested_codex_retry(),
                "profile-b",
                13
            )
            .unwrap(),
            RunnerRetryDiscard::NoLongerMatching
        );

        let after = get(&conn, id).unwrap().unwrap();
        assert_eq!(after.refs, before.refs);
        assert_eq!(after.updated_at, before.updated_at);
        assert!(discard_notes(&conn, id).is_empty());
        assert_eq!(error_rows(&conn), 0);
    }

    #[test]
    fn unresumable_runner_retry_discard_loses_to_prior_task_retry() {
        let (_dir, mut conn) = open_tmp();
        let id = create(
            &mut conn, "owner", "task", None, 0, None, None, None, None, 10,
        )
        .unwrap();
        claim(&mut conn, "worker", Some(id), &[], TTL, 11).unwrap();
        // A provider block that coexists with a requested turn: both the
        // operator retry and the discard are individually admissible.
        let mut refs = serde_json::json!({
            crate::runner_state::PROVIDER_BLOCK_REF: {"provider": "codex", "reason": "quota"},
        });
        refs[crate::runner_state::RETRY_REF] =
            serde_json::to_value(requested_codex_retry()).unwrap();
        update_refs_daemon(&mut conn, id, &refs.to_string(), 12).unwrap();

        retry_provider_blocked(&mut conn, id, "operator", 13)
            .unwrap()
            .expect("task-retry wins first");
        let after_retry = get(&conn, id).unwrap().unwrap();

        let outcome = discard_unresumable_runner_retry(
            &mut conn,
            id,
            "worker",
            &requested_codex_retry(),
            "profile-b",
            14,
        )
        .unwrap();
        assert_eq!(outcome, RunnerRetryDiscard::NoLongerMatching);
        assert_eq!(get(&conn, id).unwrap().unwrap().refs, after_retry.refs);
        assert!(discard_notes(&conn, id).is_empty());
        assert_eq!(error_rows(&conn), 0);
    }

    #[test]
    fn unresumable_runner_retry_discard_clears_legacy_only_codex_record() {
        let (_dir, mut conn) = open_tmp();
        let id = create(
            &mut conn, "owner", "task", None, 0, None, None, None, None, 10,
        )
        .unwrap();
        claim(&mut conn, "worker", Some(id), &[], TTL, 11).unwrap();
        let legacy = serde_json::json!({
            "codex_thread_id": "thread-old",
            "codex_retry_requested": true,
            "codex_retry_model": "gpt-5",
            "codex_retry_effort": "medium",
            "codex_retry_prompt": "finish",
            "codex_retry_turn_kind": "rework",
            "codex_retry_thread_id": "thread-old"
        });
        update_refs_daemon(&mut conn, id, &legacy.to_string(), 12).unwrap();
        let turn = crate::runner_state::requested_retry_any(&legacy).unwrap();

        let outcome =
            discard_unresumable_runner_retry(&mut conn, id, "worker", &turn, "profile-b", 13)
                .unwrap();

        assert_eq!(outcome, RunnerRetryDiscard::Discarded);
        let refs = discard_refs(&conn, id);
        assert_runner_retry_absent(&refs);
        assert!(
            crate::runner_state::continuation(&refs, ContinuationSlot::Worker, "codex").is_none()
        );
        let notes = discard_notes(&conn, id);
        assert_eq!(notes.len(), 1);
        assert!(notes[0].1.contains("codex/gpt-5 (effort medium)"));
        assert!(notes[0].1.contains("profile-b"));
    }

    #[test]
    fn unresumable_rework_retry_discard_stays_claimable_after_restart() {
        let (_dir, mut conn) = open_tmp();
        let mut refs = serde_json::json!({
            "pr": 77,
            "cx_est": 3, "cx_size": "M", "cx_ready": true,
            "cx_not_ready_reason": null, "cx_by": "test:v2"
        });
        refs[crate::runner_state::RETRY_REF] =
            serde_json::to_value(requested_codex_retry()).unwrap();
        let id = create(
            &mut conn,
            "owner",
            "rework retry",
            None,
            0,
            None,
            Some(&refs.to_string()),
            None,
            None,
            10,
        )
        .unwrap();
        conn.execute(
            "UPDATE tasks SET status='rework', assignee=NULL WHERE id=?1",
            params![id],
        )
        .unwrap();
        claim_provider_retry_rework(&mut conn, "worker", id, TTL, 11)
            .unwrap()
            .expect("requested runner retry admits the first worker");

        let outcome = discard_unresumable_runner_retry(
            &mut conn,
            id,
            "worker",
            &requested_codex_retry(),
            "profile-b",
            12,
        )
        .unwrap();
        assert_eq!(outcome, RunnerRetryDiscard::Discarded);
        let refs = discard_refs(&conn, id);
        assert_runner_retry_absent(&refs);
        assert_eq!(refs[PARKED_REWORK_RETRY_REF], true);

        // Daemon restart: the dead worker's lease lapses and recovery drops
        // its assignment. The sweep must not reap the task out of `rework`,
        // and a fresh worker must still be admitted.
        conn.execute("UPDATE tasks SET assignee=NULL WHERE id=?1", params![id])
            .unwrap();
        let later = 12 + TTL + crate::sweep::REWORK_PROVISIONING_GRACE_SECS;
        {
            let tx = begin_immediate(&mut conn).unwrap();
            crate::sweep::sweep_on_write(&tx, later, SWEEP_LIMIT).unwrap();
            tx.commit().unwrap();
        }
        assert_eq!(get(&conn, id).unwrap().unwrap().status, "rework");
        let fresh = claim_provider_retry_rework(&mut conn, "fresh-worker", id, TTL, later + 1)
            .unwrap()
            .expect("discarded rework retry must stay claimable by a fresh worker");
        assert_eq!(fresh.status, "rework");
        assert_eq!(fresh.assignee.as_deref(), Some("fresh-worker"));
        assert_eq!(error_rows(&conn), 0);
    }

    #[test]
    fn unresumable_runner_retry_discard_rejects_unsafe_identities() {
        let (_dir, mut conn) = open_tmp();
        let id = claimed_task_with_requested_retry(&mut conn);
        for (holder, profile) in [
            ("worker", "bad\0profile"),
            ("worker", ""),
            ("bad\nholder", "profile-b"),
        ] {
            let error = discard_unresumable_runner_retry(
                &mut conn,
                id,
                holder,
                &requested_codex_retry(),
                profile,
                13,
            )
            .unwrap_err();
            assert_eq!(error.exit_code(), 2);
        }
        assert!(discard_notes(&conn, id).is_empty());
        assert!(discard_refs(&conn, id)
            .get(crate::runner_state::RETRY_REF)
            .is_some());
    }

    #[test]
    fn malformed_persisted_retry_refs_are_internal_error() {
        let error = clear_runner_retry_refs(Some("{")).unwrap_err();
        assert_eq!(error.exit_code(), 3);
        assert!(error.to_string().contains("invalid persisted refs JSON"));
    }

    // ── claim_remediation_rework (#199) ─────────────────────────────────────

    #[test]
    fn remediation_claim_installs_lease_and_preserves_original_author() {
        let (_d, mut c) = open_tmp();
        let id = create(&mut c, "boss", "t", None, 0, None, None, None, None, 1000).unwrap();
        claim(&mut c, "W1", Some(id), &[], TTL, 1000).unwrap();
        // Working → InReview
        apply_event(
            &mut c,
            "W1",
            id,
            &Event::SignaledDone { pr: "42".into() },
            1100,
        )
        .unwrap();
        // InReview → Rework (VerdictChanges releases the stale lease)
        apply_event(
            &mut c,
            "R1",
            id,
            &Event::ReviewerAttached { agent: "R1".into() },
            1200,
        )
        .unwrap();
        apply_event(&mut c, "R1", id, &Event::VerdictChanges, 1300).unwrap();

        let t = get(&c, id).unwrap().unwrap();
        assert_eq!(t.status, "rework");
        // The stale worker lease was released by VerdictChanges.
        assert!(!has_live_lease(&c, id, 1300));

        // Remediation claim.
        let claimed = claim_remediation_rework(&mut c, "REM1", id, TTL, 1400).unwrap();
        assert!(claimed.is_some());
        let t = claimed.unwrap();
        assert_eq!(t.status, "rework");
        assert_eq!(t.assignee.as_deref(), Some("REM1"));
        assert_eq!(
            t.author.as_deref(),
            Some("W1"),
            "original author identifies the managed PR branch across remediation retries"
        );
        assert!(has_live_lease(&c, id, 1400));

        // Lease survives sweep.
        crate::sweep::sweep_on_write(&c, 1500, 100).unwrap();
        let t2 = get(&c, id).unwrap().unwrap();
        assert_eq!(
            t2.status, "rework",
            "rework must survive sweep after lease installed"
        );
    }

    #[test]
    fn remediation_rework_claim_waits_for_dependencies() {
        let (_dir, mut conn) = open_tmp();
        let dependency = create(
            &mut conn,
            "owner",
            "dependency",
            None,
            0,
            None,
            None,
            None,
            None,
            1000,
        )
        .unwrap();
        let dependencies = format!("[{dependency}]");
        let task_id = create(
            &mut conn,
            "owner",
            "task",
            None,
            0,
            None,
            None,
            Some(&dependencies),
            None,
            1001,
        )
        .unwrap();
        conn.execute(
            "UPDATE tasks SET status='rework' WHERE id=?1",
            params![task_id],
        )
        .unwrap();

        assert!(
            claim_remediation_rework(&mut conn, "remediation", task_id, TTL, 1002)
                .unwrap()
                .is_none()
        );
        assert_eq!(get(&conn, task_id).unwrap().unwrap().assignee, None);

        conn.execute(
            "UPDATE tasks SET status='done' WHERE id=?1",
            params![dependency],
        )
        .unwrap();
        let claimed = claim_remediation_rework(&mut conn, "remediation", task_id, TTL, 1003)
            .unwrap()
            .expect("done dependency must allow remediation rework claim");
        assert_eq!(claimed.id, task_id);
    }

    #[test]
    fn remediation_claim_verdict_then_sweep_regression() {
        // Regression for #199: VerdictChanges followed by an intervening
        // sweep_on_write must not erase rework when a remediation lease exists.
        let (_d, mut c) = open_tmp();
        let id = create(&mut c, "boss", "t", None, 0, None, None, None, None, 1000).unwrap();
        claim(&mut c, "W1", Some(id), &[], TTL, 1000).unwrap();
        apply_event(
            &mut c,
            "W1",
            id,
            &Event::SignaledDone { pr: "99".into() },
            1100,
        )
        .unwrap();
        apply_event(
            &mut c,
            "R1",
            id,
            &Event::ReviewerAttached { agent: "R1".into() },
            1200,
        )
        .unwrap();
        apply_event(&mut c, "R1", id, &Event::VerdictChanges, 1300).unwrap();

        // Remediation claim installs lease.
        claim_remediation_rework(&mut c, "REM1", id, TTL, 1400).unwrap();

        // Simulate multiple intervening writes triggering sweep.
        for t in 1500..1510 {
            crate::sweep::sweep_on_write(&c, t, 100).unwrap();
        }

        let t = get(&c, id).unwrap().unwrap();
        assert_eq!(t.status, "rework", "rework must survive repeated sweeps");
        assert_eq!(t.assignee.as_deref(), Some("REM1"));
    }

    #[test]
    fn remediation_claim_revalidation_rejects_creator_cancellation() {
        let (_d, mut c) = open_tmp();
        let id = create(&mut c, "boss", "t", None, 0, None, None, None, None, 1000).unwrap();
        claim(&mut c, "W1", Some(id), &[], TTL, 1000).unwrap();
        apply_event(
            &mut c,
            "W1",
            id,
            &Event::SignaledDone { pr: "42".into() },
            1100,
        )
        .unwrap();
        apply_event(
            &mut c,
            "R1",
            id,
            &Event::ReviewerAttached { agent: "R1".into() },
            1200,
        )
        .unwrap();
        apply_event(&mut c, "R1", id, &Event::VerdictChanges, 1300).unwrap();
        claim_remediation_rework(&mut c, "REM1", id, TTL, 1400)
            .unwrap()
            .expect("remediation claim");

        assert!(
            remediation_claim_still_owned(&mut c, "REM1", id, 1401).unwrap(),
            "fresh remediation lease should authorize provisioning"
        );

        cancel(&mut c, "boss", id, 1402).unwrap();

        assert_eq!(get(&c, id).unwrap().unwrap().status, "cancelled");
        assert!(
            !remediation_claim_still_owned(&mut c, "REM1", id, 1403).unwrap(),
            "terminal lifecycle state must revoke provisioning authority"
        );
    }

    #[test]
    fn remediation_lease_renewed_by_phase_4d() {
        // Active remediation worker's lease is renewed through renew_task_lease.
        let (_d, mut c) = open_tmp();
        let id = create(&mut c, "boss", "t", None, 0, None, None, None, None, 1000).unwrap();
        claim(&mut c, "W1", Some(id), &[], TTL, 1000).unwrap();
        apply_event(
            &mut c,
            "W1",
            id,
            &Event::SignaledDone { pr: "42".into() },
            1100,
        )
        .unwrap();
        apply_event(
            &mut c,
            "R1",
            id,
            &Event::ReviewerAttached { agent: "R1".into() },
            1200,
        )
        .unwrap();
        apply_event(&mut c, "R1", id, &Event::VerdictChanges, 1300).unwrap();
        claim_remediation_rework(&mut c, "REM1", id, TTL, 1400).unwrap();

        // Original lease expires at 1400 + TTL = 5000. Renew at 4900.
        crate::agents::renew_task_lease(&c, "REM1", id, 4900).unwrap();

        // Check extended expiry.
        let exp: i64 = c
            .query_row(
                "SELECT expires_at FROM claims WHERE target=?1 AND holder='REM1' AND active=1",
                params![lease_target(id)],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(exp, 4900 + DEFAULT_LEASE_TTL_SECS);

        // Task survives sweep well past the original expiry.
        crate::sweep::sweep_on_write(&c, 5100, 100).unwrap();
        let t = get(&c, id).unwrap().unwrap();
        assert_eq!(
            t.status, "rework",
            "renewed lease must protect rework from reaper"
        );
    }

    #[test]
    fn two_remediation_claimants_exactly_one_winner() {
        let (_d, mut c) = open_tmp();
        let id = create(&mut c, "boss", "t", None, 0, None, None, None, None, 1000).unwrap();
        claim(&mut c, "W1", Some(id), &[], TTL, 1000).unwrap();
        apply_event(
            &mut c,
            "W1",
            id,
            &Event::SignaledDone { pr: "42".into() },
            1100,
        )
        .unwrap();
        apply_event(
            &mut c,
            "R1",
            id,
            &Event::ReviewerAttached { agent: "R1".into() },
            1200,
        )
        .unwrap();
        apply_event(&mut c, "R1", id, &Event::VerdictChanges, 1300).unwrap();

        let first = claim_remediation_rework(&mut c, "REM1", id, TTL, 1400).unwrap();
        assert!(first.is_some(), "first claimant must win");

        let second = claim_remediation_rework(&mut c, "REM2", id, TTL, 1401).unwrap();
        assert!(
            second.is_none(),
            "second claimant must lose to partial unique index"
        );

        // First claimant's lease is still active.
        let holder: String = c
            .query_row(
                "SELECT holder FROM claims WHERE target=?1 AND active=1 AND expires_at > ?2",
                params![lease_target(id), 1401],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(holder, "REM1");

        // Zero errors for the normal lost race.
        let err_count: i64 = c
            .query_row("SELECT count(*) FROM errors", [], |r| r.get(0))
            .unwrap();
        assert_eq!(err_count, 0, "lost race must not produce error rows");
    }

    #[test]
    fn limited_implementation_ready_listing_bounds_materialized_tasks() {
        let (_dir, mut conn) = open_tmp();
        let mut ids = Vec::new();
        for priority in 0..=20 {
            let body = format!("ready body {priority}: {}", "x".repeat(1024));
            ids.push(
                create(
                    &mut conn,
                    "boss",
                    &format!("ready-{priority}"),
                    Some(&body),
                    priority,
                    None,
                    None,
                    None,
                    None,
                    1000,
                )
                .unwrap(),
            );
        }

        let listed =
            list_implementation_ready_open_limited(&conn, 20, DEFAULT_GRAPH_CHILDREN_WORKING_LIMIT)
                .unwrap();
        assert_eq!(listed.len(), 20);
        assert_eq!(
            listed.iter().map(|task| task.id).collect::<Vec<_>>(),
            ids.iter().rev().take(20).copied().collect::<Vec<_>>(),
        );
        assert!(listed.iter().all(|task| task.ready));
        assert!(listed.iter().all(|task| task.id != ids[0]));
        assert!(matches!(
            list_implementation_ready_open_limited(&conn, -1, DEFAULT_GRAPH_CHILDREN_WORKING_LIMIT),
            Err(QuorumError::Usage(_))
        ));
    }

    #[test]
    fn limited_implementation_ready_listing_filters_before_its_limit() {
        const DASHBOARD_LIMIT: i64 = 20;

        let (_dir, mut conn) = open_tmp();
        for priority in 2..=DASHBOARD_LIMIT + 1 {
            let id = create(
                &mut conn,
                "boss",
                &format!("unready-{priority}"),
                None,
                priority,
                None,
                None,
                None,
                None,
                1000,
            )
            .unwrap();
            conn.execute(
                "UPDATE tasks SET refs=?1 WHERE id=?2",
                params![
                    r#"{"cx_est":2,"cx_size":"S","cx_ready":false,"cx_not_ready_reason":"waiting on design"}"#,
                    id
                ],
            )
            .unwrap();
        }
        let dispatchable = create(
            &mut conn,
            "boss",
            "dispatchable after unready prefix",
            None,
            1,
            None,
            None,
            None,
            None,
            1000,
        )
        .unwrap();

        assert_eq!(
            list_implementation_ready_open_limited(
                &conn,
                DASHBOARD_LIMIT,
                DEFAULT_GRAPH_CHILDREN_WORKING_LIMIT
            )
            .unwrap()
            .into_iter()
            .map(|task| task.id)
            .collect::<Vec<_>>(),
            [dispatchable],
        );
    }

    #[test]
    fn two_selected_implementation_claimants_have_one_clean_winner() {
        use std::sync::{Arc, Barrier};

        let (dir, mut conn) = open_tmp();
        let id = create(
            &mut conn, "boss", "selected", None, 0, None, None, None, None, 1000,
        )
        .unwrap();
        assert_eq!(
            list_implementation_ready_open(&conn)
                .unwrap()
                .into_iter()
                .map(|task| task.id)
                .collect::<Vec<_>>(),
            [id]
        );
        drop(conn);

        let path = dir.path().join("q.db");
        let barrier = Arc::new(Barrier::new(2));
        let handles: Vec<_> = ["worker-a", "worker-b"]
            .into_iter()
            .map(|agent| {
                let path = path.clone();
                let barrier = Arc::clone(&barrier);
                std::thread::spawn(move || {
                    let mut conn = crate::db::open(&path).unwrap();
                    barrier.wait();
                    claim(&mut conn, agent, Some(id), &[], TTL, 1001)
                })
            })
            .collect();
        let outcomes: Vec<_> = handles
            .into_iter()
            .map(|handle| handle.join().unwrap().unwrap())
            .collect();
        assert_eq!(outcomes.iter().filter(|task| task.is_some()).count(), 1);
        assert_eq!(outcomes.iter().filter(|task| task.is_none()).count(), 1);

        let conn = crate::db::open(&path).unwrap();
        assert_eq!(get(&conn, id).unwrap().unwrap().status, "working");
        let err_count: i64 = conn
            .query_row("SELECT count(*) FROM errors", [], |row| row.get(0))
            .unwrap();
        assert_eq!(err_count, 0, "lost claim race must stay a clean negative");
    }

    #[test]
    fn remediation_claim_fails_if_task_not_in_rework() {
        let (_d, mut c) = open_tmp();
        let id = create(&mut c, "boss", "t", None, 0, None, None, None, None, 1000).unwrap();
        // Task is in open — claim must fail.
        let result = claim_remediation_rework(&mut c, "REM1", id, TTL, 1100).unwrap();
        assert!(result.is_none());

        // Task in working — claim must fail.
        claim(&mut c, "W1", Some(id), &[], TTL, 1200).unwrap();
        let result = claim_remediation_rework(&mut c, "REM1", id, TTL, 1300).unwrap();
        assert!(result.is_none());
    }

    #[test]
    fn release_remediation_lease_cleans_up() {
        let (_d, mut c) = open_tmp();
        let id = create(&mut c, "boss", "t", None, 0, None, None, None, None, 1000).unwrap();
        claim(&mut c, "W1", Some(id), &[], TTL, 1000).unwrap();
        apply_event(
            &mut c,
            "W1",
            id,
            &Event::SignaledDone { pr: "42".into() },
            1100,
        )
        .unwrap();
        apply_event(
            &mut c,
            "R1",
            id,
            &Event::ReviewerAttached { agent: "R1".into() },
            1200,
        )
        .unwrap();
        apply_event(&mut c, "R1", id, &Event::VerdictChanges, 1300).unwrap();
        claim_remediation_rework(&mut c, "REM1", id, TTL, 1400).unwrap();

        // Simulate provisioning failure.
        release_remediation_lease(&mut c, "REM1", id, 1500).unwrap();

        let t = get(&c, id).unwrap().unwrap();
        assert_eq!(t.status, "rework", "task stays in rework after release");
        assert!(t.assignee.is_none(), "assignee cleared on release");
        assert!(
            !has_live_lease(&c, id, 1500),
            "lease deactivated on release"
        );

        // Event emitted.
        let evs = crate::events::list(&c, 0, Some(&lease_target(id)), 20, 1500).unwrap();
        assert!(
            evs.iter().any(|e| e.kind == "remediation_lease_released"),
            "remediation_lease_released event must be emitted"
        );
    }

    #[test]
    fn controlled_shutdown_suspends_exact_run_lease_and_records_audit_event() {
        let (_d, mut c) = open_tmp();
        let id = create(
            &mut c, "owner", "shutdown", None, 0, None, None, None, None, 1000,
        )
        .unwrap();
        claim(&mut c, "worker", Some(id), &[], TTL, 1000).unwrap();
        crate::capabilities::issue(&mut c, "run-shutdown", id, "worker", "worker", 1000).unwrap();
        let status_before = get(&c, id).unwrap().unwrap().status;

        assert!(
            suspend_run_for_controlled_shutdown(&mut c, "worker", id, "run-shutdown", 1001,)
                .unwrap()
        );

        let revoked_at: Option<i64> = c
            .query_row(
                "SELECT revoked_at FROM run_capabilities WHERE run_id='run-shutdown'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(revoked_at, Some(1001), "the exact run must be revoked");
        let active: i64 = c
            .query_row(
                "SELECT active FROM claims WHERE target=?1",
                params![lease_target(id)],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(active, 0, "the task lease must be inactive");
        assert_eq!(get(&c, id).unwrap().unwrap().status, status_before);
        let events = crate::events::list(&c, 0, Some(&lease_target(id)), 20, 1001).unwrap();
        assert!(
            events
                .iter()
                .any(|event| event.kind == "controlled_shutdown_suspended"),
            "controlled shutdown must have its own audit event"
        );
    }

    #[test]
    fn controlled_shutdown_revokes_only_the_named_run_for_an_agent() {
        let (_d, mut c) = open_tmp();
        let first = create(
            &mut c, "owner", "first", None, 0, None, None, None, None, 1000,
        )
        .unwrap();
        let second = create(
            &mut c, "owner", "second", None, 0, None, None, None, None, 1000,
        )
        .unwrap();
        claim(&mut c, "shared-agent", Some(first), &[], TTL, 1000).unwrap();
        claim(&mut c, "shared-agent", Some(second), &[], TTL, 1000).unwrap();
        crate::capabilities::issue(&mut c, "run-first", first, "shared-agent", "worker", 1000)
            .unwrap();
        crate::capabilities::issue(&mut c, "run-second", second, "shared-agent", "worker", 1000)
            .unwrap();

        assert!(suspend_run_for_controlled_shutdown(
            &mut c,
            "shared-agent",
            first,
            "run-first",
            1001,
        )
        .unwrap());

        let second_revoked_at: Option<i64> = c
            .query_row(
                "SELECT revoked_at FROM run_capabilities WHERE run_id='run-second'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert!(
            second_revoked_at.is_none(),
            "suspending one run must not revoke another run for the same agent"
        );
    }

    #[test]
    fn controlled_shutdown_rejects_mismatched_run_tuple_without_mutation() {
        let (_d, mut c) = open_tmp();
        let first = create(
            &mut c, "owner", "first", None, 0, None, None, None, None, 1000,
        )
        .unwrap();
        let second = create(
            &mut c, "owner", "second", None, 0, None, None, None, None, 1000,
        )
        .unwrap();
        claim(&mut c, "agent-a", Some(first), &[], TTL, 1000).unwrap();
        claim(&mut c, "agent-b", Some(second), &[], TTL, 1000).unwrap();
        crate::capabilities::issue(&mut c, "run-first", first, "agent-a", "worker", 1000).unwrap();
        crate::capabilities::issue(&mut c, "run-second", second, "agent-b", "worker", 1000)
            .unwrap();

        let wrong_task =
            suspend_run_for_controlled_shutdown(&mut c, "agent-a", first, "run-second", 1001)
                .unwrap_err();
        assert!(format!("{wrong_task}").contains("does not belong"));
        let wrong_agent =
            suspend_run_for_controlled_shutdown(&mut c, "agent-b", first, "run-first", 1001)
                .unwrap_err();
        assert!(format!("{wrong_agent}").contains("does not belong"));

        for run_id in ["run-first", "run-second"] {
            let revoked_at: Option<i64> = c
                .query_row(
                    "SELECT revoked_at FROM run_capabilities WHERE run_id=?1",
                    params![run_id],
                    |row| row.get(0),
                )
                .unwrap();
            assert!(revoked_at.is_none(), "{run_id} must stay active");
        }
        assert!(
            has_live_lease(&c, first, 1001),
            "first lease must stay active"
        );
        assert!(
            has_live_lease(&c, second, 1001),
            "second lease must stay active"
        );
        let event_count: i64 = c
            .query_row(
                "SELECT COUNT(*) FROM events WHERE kind='controlled_shutdown_suspended'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(event_count, 0, "mismatches must not write audit events");
    }

    #[test]
    fn controlled_shutdown_rolls_back_when_lease_deactivation_fails() {
        let (_d, mut c) = open_tmp();
        let id = create(
            &mut c, "owner", "rollback", None, 0, None, None, None, None, 1000,
        )
        .unwrap();
        claim(&mut c, "worker", Some(id), &[], TTL, 1000).unwrap();
        crate::capabilities::issue(&mut c, "run-rollback", id, "worker", "worker", 1000).unwrap();
        c.execute_batch(&format!(
            "CREATE TRIGGER fail_shutdown_lease_deactivation
             BEFORE UPDATE OF active ON claims
             WHEN OLD.target = '{}' AND OLD.active = 1
             BEGIN SELECT RAISE(ABORT, 'forced lease failure'); END;",
            lease_target(id)
        ))
        .unwrap();

        let err = suspend_run_for_controlled_shutdown(&mut c, "worker", id, "run-rollback", 1001)
            .unwrap_err();
        assert!(format!("{err}").contains("forced lease failure"));

        let revoked_at: Option<i64> = c
            .query_row(
                "SELECT revoked_at FROM run_capabilities WHERE run_id='run-rollback'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert!(revoked_at.is_none(), "capability revocation must roll back");
        assert!(
            has_live_lease(&c, id, 1001),
            "lease deactivation must roll back"
        );
        let event_count: i64 = c
            .query_row(
                "SELECT COUNT(*) FROM events WHERE kind='controlled_shutdown_suspended'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(event_count, 0, "audit event must not partially commit");
    }

    #[test]
    fn controlled_shutdown_is_idempotent_and_reports_already_revoked_run() {
        let (_d, mut c) = open_tmp();
        let id = create(
            &mut c,
            "owner",
            "idempotent",
            None,
            0,
            None,
            None,
            None,
            None,
            1000,
        )
        .unwrap();
        claim(&mut c, "worker", Some(id), &[], TTL, 1000).unwrap();
        crate::capabilities::issue(&mut c, "run-idempotent", id, "worker", "worker", 1000).unwrap();

        assert!(
            suspend_run_for_controlled_shutdown(&mut c, "worker", id, "run-idempotent", 1001,)
                .unwrap()
        );
        assert!(
            !suspend_run_for_controlled_shutdown(&mut c, "worker", id, "run-idempotent", 1002,)
                .unwrap(),
            "the second suspension must report that the capability was already revoked"
        );
    }

    #[test]
    fn remediation_exact_expiry_boundary() {
        // At expires_at == now, the claim is DEAD (invariant: DEAD iff
        // expires_at <= now).
        let (_d, mut c) = open_tmp();
        let id = create(&mut c, "boss", "t", None, 0, None, None, None, None, 1000).unwrap();
        claim(&mut c, "W1", Some(id), &[], TTL, 1000).unwrap();
        apply_event(
            &mut c,
            "W1",
            id,
            &Event::SignaledDone { pr: "42".into() },
            1100,
        )
        .unwrap();
        apply_event(
            &mut c,
            "R1",
            id,
            &Event::ReviewerAttached { agent: "R1".into() },
            1200,
        )
        .unwrap();
        apply_event(&mut c, "R1", id, &Event::VerdictChanges, 1300).unwrap();

        let short_ttl = 100;
        claim_remediation_rework(&mut c, "REM1", id, short_ttl, 1400).unwrap();

        // At exact expiry (1400 + 100 = 1500), claim is dead.
        assert!(!has_live_lease(&c, id, 1500), "claim dead at exact expiry");

        // Reaper fires (grace window has also passed: updated_at=1400,
        // grace=60, so 1400+60=1460 < 1500).
        crate::sweep::reap_lapsed_tasks(&c, 1500, 100).unwrap();
        let t = get(&c, id).unwrap().unwrap();
        assert_eq!(
            t.status, "rework",
            "expired remediation lease stays in rework"
        );
        assert_eq!(t.rework_round, 1, "a reap must not burn a rework round");
        assert_eq!(extract_pr_number(&t.refs), Some(42));
        assert!(recovered_remediation_retry_requested(t.refs.as_deref()));
    }

    #[test]
    fn failed_ci_remediation_intent_is_atomic_recoverable_and_cleared_on_push() {
        let (_d, mut c) = open_tmp();
        let id = create(
            &mut c,
            "boss",
            "durable CI remediation",
            None,
            0,
            None,
            None,
            None,
            None,
            1000,
        )
        .unwrap();
        claim(&mut c, "W1", Some(id), &[], TTL, 1000).unwrap();
        apply_event(
            &mut c,
            "W1",
            id,
            &Event::SignaledDone { pr: "453".into() },
            1100,
        )
        .unwrap();

        let checks = vec!["fmt".to_string(), "test".to_string()];
        let transition = apply_checks_failed_with_remediation(
            &mut c,
            id,
            453,
            "abc123",
            &checks,
            "fix the exact failed CI",
            1200,
        )
        .unwrap();
        assert_eq!(transition.task.status, "rework");
        let intent = ci_remediation_intent(transition.task.refs.as_deref())
            .unwrap()
            .unwrap();
        assert_eq!(
            intent,
            CiRemediationIntent {
                pr: 453,
                head_sha: "abc123".into(),
                feedback: "fix the exact failed CI".into(),
                checks,
                attempts: 0,
            }
        );
        assert_eq!(
            record_ci_remediation_attempt(&mut c, id, 1201).unwrap(),
            Some(1)
        );

        claim_remediation_rework(&mut c, "REM1", id, TTL, 1202)
            .unwrap()
            .unwrap();
        assert!(reset_ci_remediation_for_recovery(&mut c, id, 1203).unwrap());
        let recovered = get(&c, id).unwrap().unwrap();
        assert_eq!(recovered.status, "rework");
        assert_eq!(recovered.assignee, None);
        assert!(!has_live_lease(&c, id, 1203));

        claim_remediation_rework(&mut c, "REM2", id, TTL, 1204)
            .unwrap()
            .unwrap();
        apply_event(&mut c, "REM2", id, &Event::ReworkPushed, 1205).unwrap();
        let submitted = get(&c, id).unwrap().unwrap();
        assert_eq!(submitted.status, "in-review");
        assert_eq!(
            ci_remediation_intent(submitted.refs.as_deref()).unwrap(),
            None,
            "successful rework submission must consume durable CI intent"
        );
        // The refs are gone, but the rework event still records the cause.
        let body: String = c
            .query_row(
                "SELECT body FROM events WHERE subject=?1 AND kind='task_rework'",
                [format!("task#{id}")],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(body, "by system: ci checks failed: fmt, test");
    }

    #[test]
    fn rework_event_cause_is_bounded_and_covers_merge_conflict() {
        let long = "x".repeat(500);
        let many: Vec<String> = (0..9).map(|i| format!("job{i}")).collect();
        let suffix = event_cause_suffix(&Event::ChecksFailed { checks: many });
        assert_eq!(
            suffix,
            ": ci checks failed: job0, job1, job2, job3, job4, +4 more"
        );
        let suffix = event_cause_suffix(&Event::ChecksFailed {
            checks: vec![format!("{long}\nz")],
        });
        assert!(suffix.len() < 120 && !suffix.contains('\n'), "{suffix}");
        assert_eq!(
            event_cause_suffix(&Event::MergeConflict),
            ": merge conflict"
        );
        assert_eq!(event_cause_suffix(&Event::VerdictApprove), "");

        let (_d, mut c) = open_tmp();
        let id = create(
            &mut c, "boss", "conflict", None, 0, None, None, None, None, 1000,
        )
        .unwrap();
        claim(&mut c, "W1", Some(id), &[], TTL, 1000).unwrap();
        apply_event(
            &mut c,
            "W1",
            id,
            &Event::SignaledDone { pr: "9".into() },
            1100,
        )
        .unwrap();
        apply_event(
            &mut c,
            "R1",
            id,
            &Event::ReviewerAttached { agent: "R1".into() },
            1110,
        )
        .unwrap();
        apply_event(&mut c, "R1", id, &Event::VerdictApprove, 1120).unwrap();
        apply_actionable_rework_event(&mut c, "system", id, &Event::MergeConflict, "rebase", 1130)
            .unwrap();
        let body: String = c
            .query_row(
                "SELECT body FROM events WHERE subject=?1 AND kind='task_rework'",
                [format!("task#{id}")],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(body, "by system: merge conflict");
    }

    /// The merge-base marker binds the exact MergeConflict feedback in the
    /// rework transaction, and a later non-conflict rework clears it.
    #[test]
    fn merge_base_remediation_marker_tracks_the_pending_turn() {
        fn marker(c: &Connection, id: i64) -> Option<String> {
            c.query_row(
                "SELECT json_extract(refs, '$.merge_base_remediation_feedback')
                   FROM tasks WHERE id=?1",
                [id],
                |r| r.get(0),
            )
            .unwrap()
        }
        let (_d, mut c) = open_tmp();
        let id = create(
            &mut c, "boss", "conflict", None, 0, None, None, None, None, 1000,
        )
        .unwrap();
        claim(&mut c, "W1", Some(id), &[], TTL, 1000).unwrap();
        apply_event(
            &mut c,
            "W1",
            id,
            &Event::SignaledDone { pr: "9".into() },
            1100,
        )
        .unwrap();
        apply_event(
            &mut c,
            "R1",
            id,
            &Event::ReviewerAttached { agent: "R1".into() },
            1110,
        )
        .unwrap();
        apply_event(&mut c, "R1", id, &Event::VerdictApprove, 1120).unwrap();
        apply_actionable_rework_event(
            &mut c,
            "system",
            id,
            &Event::MergeConflict,
            "merge base",
            1130,
        )
        .unwrap();
        assert_eq!(marker(&c, id).as_deref(), Some("merge base"));

        apply_event(&mut c, "W1", id, &Event::ReworkPushed, 1140).unwrap();
        apply_event(
            &mut c,
            "R1",
            id,
            &Event::ReviewerAttached { agent: "R1".into() },
            1150,
        )
        .unwrap();
        apply_actionable_rework_event(&mut c, "R1", id, &Event::VerdictChanges, "fix it", 1160)
            .unwrap();
        assert_eq!(marker(&c, id), None, "a review rework clears the marker");
    }

    #[test]
    fn failed_ci_remediation_claim_loss_consumes_the_request_once() {
        let (_d, mut c) = open_tmp();
        let id = create(
            &mut c,
            "boss",
            "ineligible failed-CI remediation",
            None,
            0,
            None,
            None,
            None,
            None,
            1000,
        )
        .unwrap();
        // The reconciler can read a durable intent left on an ineligible
        // rework row (for example a workerless review-only task). Keep the
        // classifier incomplete so the guarded remediation claim cleanly
        // refuses it without allocating a lease.
        c.execute(
            "UPDATE tasks
             SET status='rework', refs=json_object(
                 'ci_remediation_requested', json('true'),
                 'ci_remediation_pr', 453,
                 'ci_remediation_head_sha', 'abc123',
                 'ci_remediation_feedback', 'fix failed CI',
                 'ci_remediation_checks', json('[\"test\"]'),
                 'ci_remediation_attempts', 0
             )
             WHERE id=?1",
            params![id],
        )
        .unwrap();

        assert!(
            claim_remediation_rework(&mut c, "REM1", id, TTL, 1100)
                .unwrap()
                .is_none(),
            "the invalid task must cleanly refuse remediation eligibility"
        );
        assert_eq!(
            record_ci_remediation_claim_loss(&mut c, id, 1101).unwrap(),
            Some(1),
            "the terminal claim-loss path must record its bounded attempt"
        );
        let task = get(&c, id).unwrap().unwrap();
        let refs: serde_json::Value = serde_json::from_str(task.refs.as_deref().unwrap()).unwrap();
        assert!(
            refs.get(CI_REMEDIATION_REQUESTED_REF).is_none(),
            "a consumed request must not be selected again"
        );
        assert_eq!(refs[CI_REMEDIATION_ATTEMPTS_REF], 1);
        assert_eq!(
            record_ci_remediation_claim_loss(&mut c, id, 1102).unwrap(),
            None,
            "the same request must be terminal and idempotent across ticks"
        );
    }

    #[test]
    fn ready_large_review_only_gets_atomic_review_and_remediation_authority() {
        let (_d, mut c) = open_tmp();
        for (index, (size, cx_est)) in [("L", 5), ("XL", 2)].into_iter().enumerate() {
            let offset = index as i64 * 10;
            let id = create(
                &mut c,
                "owner",
                &format!("review {size}"),
                None,
                0,
                None,
                None,
                None,
                Some(500 + index as i64),
                1000 + index as i64,
            )
            .unwrap();
            c.execute(
                "UPDATE tasks
                 SET refs=json_object(
                    'pr', ?2, 'cx_est', ?4, 'cx_size', ?3, 'cx_ready', json('true'),
                    'cx_not_ready_reason', json('null'), 'cx_by', 'test:v2'
                 ) WHERE id=?1",
                params![id, 500 + index as i64, size, cx_est],
            )
            .unwrap();
            let task = get(&c, id).unwrap().unwrap();
            assert!(task.review_only);
            assert_eq!(task.status, "in-review");
            assert!(classification_is_dispatchable(
                &task.refs,
                task.review_only,
                task.continue_pr,
                task.terminal_leaf,
            ));

            let token = format!("review-{size}");
            assert!(reserve_reviewer_provision(&mut c, id, &token, "r1", 1100 + offset,).unwrap());
            assert!(
                !reserve_reviewer_provision(
                    &mut c,
                    id,
                    &format!("loser-{size}"),
                    "r1",
                    1101 + offset,
                )
                .unwrap(),
                "the reviewer reservation remains single-holder for size {size}"
            );

            let reviewer = format!("reviewer-{size}");
            assert!(attach_reserved_reviewer(
                &mut c,
                id,
                &token,
                "r1",
                &reviewer,
                TTL,
                1102 + offset,
            )
            .unwrap());
            let attached = get(&c, id).unwrap().unwrap();
            assert_eq!(attached.reviewer.as_deref(), Some(reviewer.as_str()));
            let holder: String = c
                .query_row(
                    "SELECT holder FROM claims WHERE target=?1 AND active=1",
                    [lease_target(id)],
                    |row| row.get(0),
                )
                .unwrap();
            assert_eq!(holder, reviewer);
            assert!(release_reviewer_provision(&mut c, id, &token).unwrap());

            let rework =
                apply_event(&mut c, &reviewer, id, &Event::VerdictChanges, 1103 + offset).unwrap();
            assert_eq!(rework.task.status, "rework");
            let remediation = format!("remediation-{size}");
            let claimed = claim_remediation_rework(&mut c, &remediation, id, TTL, 1104 + offset)
                .unwrap()
                .expect("large review-only rework must accept remediation authority");
            assert_eq!(claimed.assignee.as_deref(), Some(remediation.as_str()));
            assert!(has_live_lease(&c, id, 1104 + offset));
        }

        assert_eq!(park_classified_complexity_five(&mut c, 2000).unwrap(), 0);
        let parked: i64 = c
            .query_row(
                "SELECT count(*) FROM tasks WHERE status='failed'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(parked, 0);
    }

    #[test]
    fn flagged_large_cx_four_started_task_drains_review_and_rework() {
        let (_d, mut c) = open_tmp();
        let id = create(
            &mut c,
            "owner",
            "legacy flagged large task",
            None,
            0,
            None,
            Some(
                r#"{"cx_est":4,"cx_size":"L","cx_ready":true,"cx_not_ready_reason":null,"cx_by":"test:v4","cx_risk_flags":[{"flag":"many_consumers","evidence":"Several consumers change together."}]}"#,
            ),
            None,
            None,
            1000,
        )
        .unwrap();
        assert!(
            !classification_is_dispatchable(
                &get(&c, id).unwrap().unwrap().refs,
                false,
                None,
                false
            ),
            "a new flagged L/cx4 root must route to planning"
        );

        // Simulate a task admitted before the policy existed. It cannot become
        // a planning candidate once it has left open, so its lifecycle drains.
        c.execute(
            "UPDATE tasks SET status='in-review',author='legacy-worker' WHERE id=?1",
            [id],
        )
        .unwrap();
        let started = get(&c, id).unwrap().unwrap();
        assert!(classification_is_dispatchable_for_status(
            &started.refs,
            started.review_only,
            started.continue_pr,
            started.terminal_leaf,
            &started.status,
        ));

        assert!(reserve_reviewer_provision(&mut c, id, "r1-token", "r1", 1001).unwrap());
        assert!(
            attach_reserved_reviewer(&mut c, id, "r1-token", "r1", "reviewer", TTL, 1002,).unwrap()
        );
        assert!(release_reviewer_provision(&mut c, id, "r1-token").unwrap());

        let rework = apply_event(&mut c, "reviewer", id, &Event::VerdictChanges, 1003).unwrap();
        assert_eq!(rework.task.status, "rework");
        assert!(
            claim_remediation_rework(&mut c, "remediation", id, TTL, 1004)
                .unwrap()
                .is_some()
        );
    }

    #[test]
    fn reserved_r2_attachment_transfers_r1_lease_atomically() {
        let (_d, mut c) = open_tmp();
        let id = create(
            &mut c,
            "owner",
            "two-stage review",
            None,
            0,
            None,
            Some(
                r#"{"pr":700,"cx_est":3,"cx_size":"M","cx_ready":true,"cx_not_ready_reason":null,"cx_by":"test:v2"}"#,
            ),
            None,
            Some(700),
            1000,
        )
        .unwrap();
        assert!(reserve_reviewer_provision(&mut c, id, "r1-token", "r1", 1001).unwrap());
        assert!(attach_reserved_reviewer(&mut c, id, "r1-token", "r1", "R1", TTL, 1002,).unwrap());
        assert!(release_reviewer_provision(&mut c, id, "r1-token").unwrap());

        assert!(reserve_reviewer_provision(&mut c, id, "r2-token", "r2", 1003).unwrap());
        assert!(attach_reserved_reviewer(&mut c, id, "r2-token", "r2", "R2", TTL, 1004,).unwrap());
        let task = get(&c, id).unwrap().unwrap();
        assert_eq!(task.reviewer.as_deref(), Some("R2"));
        assert_eq!(task.assignee.as_deref(), Some("R2"));
        let live: Vec<String> = {
            let mut statement = c
                .prepare("SELECT holder FROM claims WHERE target=?1 AND active=1")
                .unwrap();
            statement
                .query_map([lease_target(id)], |row| row.get(0))
                .unwrap()
                .collect::<rusqlite::Result<Vec<_>>>()
                .unwrap()
        };
        assert_eq!(live, vec!["R2"]);
    }

    #[test]
    fn ready_large_review_only_provider_retry_rework_gets_atomic_authority() {
        let (_d, mut c) = open_tmp();
        for (index, (size, cx_est)) in [("L", 5), ("XL", 2)].into_iter().enumerate() {
            let id = create(
                &mut c,
                "owner",
                &format!("provider retry {size}"),
                None,
                0,
                None,
                Some(&format!(
                    r#"{{"cx_est":{cx_est},"cx_size":"{size}","cx_ready":true,"cx_not_ready_reason":null}}"#
                )),
                None,
                Some(700 + index as i64),
                1200 + index as i64,
            )
            .unwrap();
            c.execute(
                "UPDATE tasks
                 SET status='rework',
                     refs=json_set(refs,'$.runner_retry',
                         json_object('requested',json('true')))
                 WHERE id=?1",
                [id],
            )
            .unwrap();

            let agent = format!("provider-retry-{size}");
            let claimed = claim_provider_retry_rework(&mut c, &agent, id, TTL, 1300 + index as i64)
                .unwrap()
                .expect("large review-only provider retry must acquire worker authority");
            assert_eq!(claimed.assignee.as_deref(), Some(agent.as_str()));
            assert!(has_live_lease(&c, id, 1300 + index as i64));
        }
    }

    #[test]
    fn review_provision_requires_complete_ready_classification_but_runs_under_decomposition_freeze()
    {
        let (_d, mut c) = open_tmp();
        let incomplete = create(
            &mut c,
            "owner",
            "incomplete review",
            None,
            0,
            None,
            None,
            None,
            Some(600),
            1000,
        )
        .unwrap();
        let unready = create(
            &mut c,
            "owner",
            "unready review",
            None,
            0,
            None,
            None,
            None,
            Some(601),
            1001,
        )
        .unwrap();
        c.execute(
            "UPDATE tasks SET refs=json_object(
                'pr',600,'cx_est',4,'cx_size','XL','cx_ready',json('true'))
             WHERE id=?1",
            [incomplete],
        )
        .unwrap();
        c.execute(
            "UPDATE tasks SET refs=json_object(
                'pr',601,'cx_est',4,'cx_size','XL','cx_ready',json('false'),
                'cx_not_ready_reason','scope is incomplete')
             WHERE id=?1",
            [unready],
        )
        .unwrap();

        for (id, label) in [(incomplete, "incomplete"), (unready, "unready")] {
            assert!(!reserve_reviewer_provision(&mut c, id, label, "r1", 1010).unwrap());
            assert!(claim(&mut c, label, Some(id), &[], TTL, 1011)
                .unwrap()
                .is_none());
            c.execute(
                "UPDATE tasks SET status='rework',assignee=NULL WHERE id=?1",
                [id],
            )
            .unwrap();
            assert!(claim_remediation_rework(&mut c, label, id, TTL, 1012)
                .unwrap()
                .is_none());
        }

        let source = create(
            &mut c,
            "owner",
            "planning source",
            None,
            0,
            None,
            None,
            None,
            None,
            1020,
        )
        .unwrap();
        let frozen_review = create(
            &mut c,
            "owner",
            "ready review under freeze",
            None,
            0,
            None,
            Some(
                r#"{"pr":602,"cx_est":5,"cx_size":"XL","cx_ready":true,"cx_not_ready_reason":null}"#,
            ),
            None,
            Some(602),
            1021,
        )
        .unwrap();
        crate::decomposition::begin_planning(
            &mut c,
            &crate::decomposition::BeginPlanning {
                max_active_graphs: 1,
                source_task_id: source,
                expected_revision: 1,
                provider: "codex",
                model: "sol",
                frozen_base_sha: "abc",
                now: 1022,
            },
        )
        .unwrap()
        .expect("planning source must acquire the freeze");

        // Deadlock regression: an in-flight PR's reviewer MUST still provision
        // under an active decomposition freeze; blocking this reservation would
        // strand the retained worker awaiting review for the whole planning
        // attempt.
        assert!(reserve_reviewer_provision(&mut c, frozen_review, "frozen", "r1", 1023,).unwrap());
        // Attaching that reviewer to the in-review PR is likewise allowed under
        // the freeze — reviewer attachment is in-flight continuation.
        assert!(attach_reserved_reviewer(
            &mut c,
            frozen_review,
            "frozen",
            "r1",
            "frozen",
            TTL,
            1024,
        )
        .unwrap());
        // Existing rework/remediation, by contrast, MUST finish under the freeze
        // (same deadlock class as review): the retained worker's rework turn is
        // in-flight work, not a new start.
        apply_event(
            &mut c,
            "frozen",
            frozen_review,
            &Event::VerdictChanges,
            1025,
        )
        .unwrap();
        assert!(
            claim_remediation_rework(&mut c, "frozen", frozen_review, TTL, 1026)
                .unwrap()
                .is_some()
        );

        let reservations: i64 = c
            .query_row(
                "SELECT count(*) FROM reviewer_provision_reservations",
                [],
                |row| row.get(0),
            )
            .unwrap();
        let claims: i64 = c
            .query_row("SELECT count(*) FROM claims WHERE active=1", [], |row| {
                row.get(0)
            })
            .unwrap();
        // Reviewer reservation and the remediation claim both landed under the
        // freeze — the two continuation paths that let the freeze drain. The
        // only thing the freeze blocked was the new open-status worker start.
        assert_eq!(reservations, 1);
        assert_eq!(claims, 1);
    }

    #[test]
    fn legacy_low_complexity_xl_is_unclaimable_then_reconciled_once() {
        let (_d, mut c) = open_tmp();
        let id = create(
            &mut c,
            "boss",
            "legacy low complexity XL",
            None,
            0,
            None,
            None,
            None,
            None,
            1000,
        )
        .unwrap();
        c.execute(
            "UPDATE tasks SET refs=json_object('cx_est', 2, 'cx_size','XL','cx_ready',true,'cx_by', 'legacy:v1') WHERE id=?1",
            params![id],
        )
        .unwrap();

        assert!(claim(&mut c, "worker", Some(id), &[], TTL, 1001)
            .unwrap()
            .is_none());
        assert_eq!(park_classified_complexity_five(&mut c, 1002).unwrap(), 1);
        assert_eq!(park_classified_complexity_five(&mut c, 1003).unwrap(), 0);

        let task = get(&c, id).unwrap().unwrap();
        let refs: serde_json::Value = serde_json::from_str(task.refs.as_deref().unwrap()).unwrap();
        assert_eq!(task.status, "failed");
        assert_eq!(refs["cx_est"], 2);
        assert_eq!(refs["cx_by"], "legacy:v1");
        assert_eq!(refs["daemon_parked"], true);
        let events: i64 = c
            .query_row(
                "SELECT count(*) FROM events WHERE kind='task_parked' AND subject=?1",
                params![lease_target(id)],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(events, 1, "restart reconciliation must be idempotent");
    }

    #[test]
    fn legacy_low_complexity_xl_reconciliation_progresses_in_bounded_batches() {
        let (_d, mut c) = open_tmp();
        let total = SWEEP_LIMIT + 1;
        for seq in 0..total {
            let id = create(
                &mut c,
                "boss",
                &format!("legacy low complexity XL {seq}"),
                None,
                0,
                None,
                None,
                None,
                None,
                1000 + seq as i64,
            )
            .unwrap();
            c.execute(
                "UPDATE tasks
                 SET refs=json_object('cx_est', 2, 'cx_size','XL','cx_ready',true,'cx_by', 'legacy:v1')
                 WHERE id=?1",
                params![id],
            )
            .unwrap();
        }

        assert_eq!(
            park_classified_complexity_five(&mut c, 2000).unwrap(),
            SWEEP_LIMIT
        );
        let still_live: i64 = c
            .query_row(
                "SELECT count(*) FROM tasks WHERE status NOT IN ('done','failed','cancelled')",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(still_live, 1, "one row must remain for the next tick");

        assert_eq!(park_classified_complexity_five(&mut c, 2001).unwrap(), 1);
        assert_eq!(park_classified_complexity_five(&mut c, 2002).unwrap(), 0);
        let parked: i64 = c
            .query_row(
                "SELECT count(*) FROM tasks
                 WHERE status='failed'
                   AND json_extract(refs, '$.daemon_parked')=1
                   AND json_extract(refs, '$.cx_est')=2",
                [],
                |row| row.get(0),
            )
            .unwrap();
        let events: i64 = c
            .query_row(
                "SELECT count(*) FROM events WHERE kind='task_parked'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(parked, total as i64);
        assert_eq!(
            events, total as i64,
            "repeated ticks must not duplicate audit events"
        );
    }

    #[test]
    fn external_edits_are_revision_bound_and_capped_without_counting_replays() {
        let (_d, mut c) = open_tmp();
        let id = create(
            &mut c, "owner", "editable", None, 0, None, None, None, None, 1,
        )
        .unwrap();

        for (revision, body) in [(1, "one"), (2, "two"), (3, "three")] {
            let task = update(
                &mut c,
                "owner",
                id,
                &TaskUpdate {
                    body: Some(body),
                    expected_revision: Some(revision),
                    ..Default::default()
                },
                10 + revision,
            )
            .unwrap();
            assert_eq!(task.revision, revision + 1);
            assert_eq!(task.edit_count, revision);
        }

        let replay = update(
            &mut c,
            "owner",
            id,
            &TaskUpdate {
                body: Some("three"),
                expected_revision: Some(3),
                ..Default::default()
            },
            20,
        );
        match replay {
            Err(QuorumError::EditRejected(m)) => {
                assert!(m.contains("stale --expected-revision"), "{m}");
                assert!(m.contains("revision 4") && m.contains("expected 3"), "{m}");
            }
            other => panic!("stale revision must be EditRejected, got {other:?}"),
        }
        let noop = update(
            &mut c,
            "owner",
            id,
            &TaskUpdate {
                body: Some("three"),
                expected_revision: Some(4),
                ..Default::default()
            },
            20,
        );
        // At the cap the limit is reported before the no-op check.
        assert!(
            matches!(&noop, Err(QuorumError::EditRejected(m)) if m.contains("edit limit")),
            "{noop:?}"
        );
        let fourth = update(
            &mut c,
            "owner",
            id,
            &TaskUpdate {
                body: Some("four"),
                expected_revision: Some(4),
                ..Default::default()
            },
            21,
        );
        match fourth {
            Err(QuorumError::EditRejected(m)) => assert!(m.contains("edit limit"), "{m}"),
            other => panic!("edit cap must be EditRejected, got {other:?}"),
        }
        let task = get(&c, id).unwrap().unwrap();
        assert_eq!(task.body.as_deref(), Some("three"));
        assert_eq!((task.revision, task.edit_count), (4, 3));
    }

    #[test]
    fn noop_edit_is_reported_as_no_change_not_authority_failure() {
        let (_d, mut c) = open_tmp();
        let id = create(
            &mut c,
            "owner",
            "t",
            Some("same"),
            0,
            None,
            None,
            None,
            None,
            1,
        )
        .unwrap();
        let err = update(
            &mut c,
            "owner",
            id,
            &TaskUpdate {
                body: Some("same"),
                expected_revision: Some(1),
                ..Default::default()
            },
            2,
        )
        .unwrap_err();
        assert!(
            matches!(&err, QuorumError::EditRejected(m) if m.contains("no change")),
            "{err:?}"
        );
        assert_eq!(err.exit_code(), 1);
        // A genuine authority failure stays NotHolder.
        let other = update(
            &mut c,
            "stranger",
            id,
            &TaskUpdate {
                body: Some("different"),
                expected_revision: Some(1),
                ..Default::default()
            },
            3,
        )
        .unwrap_err();
        assert!(matches!(other, QuorumError::NotHolder), "{other:?}");
    }

    #[test]
    fn accepted_planning_edit_atomically_restarts_admission() {
        let (_d, mut c) = open_tmp();
        let id = create(&mut c, "owner", "large", None, 0, None, None, None, None, 1).unwrap();
        let graph = crate::decomposition::begin_planning(
            &mut c,
            &crate::decomposition::BeginPlanning {
                max_active_graphs: 1,
                source_task_id: id,
                expected_revision: 1,
                provider: "codex",
                model: "sol",
                frozen_base_sha: "abc",
                now: 2,
            },
        )
        .unwrap()
        .unwrap();
        for now in 3..=5 {
            crate::decomposition::record_attempt(
                &mut c, graph, "proposal", "invalid", "retry", now,
            )
            .unwrap();
        }
        assert_eq!(get(&c, id).unwrap().unwrap().status, "failed");

        let task = update(
            &mut c,
            "owner",
            id,
            &TaskUpdate {
                body: Some("clarified"),
                expected_revision: Some(1),
                ..Default::default()
            },
            6,
        )
        .unwrap();
        assert_eq!(
            (task.status.as_str(), task.revision, task.edit_count),
            ("open", 2, 1)
        );
        let graphs: i64 = c
            .query_row("SELECT count(*) FROM task_decompositions", [], |row| {
                row.get(0)
            })
            .unwrap();
        let attempts: i64 = c
            .query_row("SELECT count(*) FROM decomposition_attempts", [], |row| {
                row.get(0)
            })
            .unwrap();
        assert_eq!((graphs, attempts), (0, 0));
    }

    #[test]
    fn generated_child_rejects_direct_cancel_and_scope_edit() {
        let (_d, mut c) = open_tmp();
        let source = create(&mut c, "owner", "large", None, 0, None, None, None, None, 1).unwrap();
        let graph = crate::decomposition::begin_planning(
            &mut c,
            &crate::decomposition::BeginPlanning {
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
        .unwrap();
        crate::decomposition::set_frozen_phase(
            &mut c,
            graph,
            "freeze-requested",
            "preclassifying",
            None,
            3,
        )
        .unwrap();
        let child = |key: &str| {
            crate::decomposition::PlannedChild {
            local_key: key.into(),
            title: key.into(),
            body: format!("deliver {key}"),
            labels: None,
            classification_refs: r#"{"cx_est":2,"cx_size":"S","cx_ready":true,"cx_not_ready_reason":null,"cx_by":"test:v2"}"#.into(),
            prerequisite_keys: vec![],
            source_dependency_ids: vec![],
        }
        };
        let ids = crate::decomposition::materialize_graph(
            &mut c,
            graph,
            1,
            &[child("a"), child("b")],
            1,
            4,
        )
        .unwrap()
        .unwrap();

        assert!(update(
            &mut c,
            "owner",
            ids[0],
            &TaskUpdate {
                status: Some("cancelled"),
                ..Default::default()
            },
            5,
        )
        .is_err());
        assert!(update(
            &mut c,
            "owner",
            ids[0],
            &TaskUpdate {
                body: Some("changed"),
                expected_revision: Some(1),
                ..Default::default()
            },
            6,
        )
        .is_err());
        assert_eq!(get(&c, ids[0]).unwrap().unwrap().status, "open");
    }

    #[test]
    fn creator_cancels_materialized_graph_through_source_update() {
        let (_d, mut c) = open_tmp();
        let source = create(&mut c, "owner", "large", None, 0, None, None, None, None, 1).unwrap();
        let graph = crate::decomposition::begin_planning(
            &mut c,
            &crate::decomposition::BeginPlanning {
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
        .unwrap();
        crate::decomposition::set_frozen_phase(
            &mut c,
            graph,
            "freeze-requested",
            "preclassifying",
            None,
            3,
        )
        .unwrap();
        let child = |key: &str| {
            crate::decomposition::PlannedChild {
            local_key: key.into(),
            title: key.into(),
            body: format!("deliver {key}"),
            labels: None,
            classification_refs: r#"{"cx_est":2,"cx_size":"S","cx_ready":true,"cx_not_ready_reason":null,"cx_by":"test:v2"}"#.into(),
            prerequisite_keys: vec![],
            source_dependency_ids: vec![],
        }
        };
        let ids = crate::decomposition::materialize_graph(
            &mut c,
            graph,
            1,
            &[child("a"), child("b")],
            1,
            4,
        )
        .unwrap()
        .unwrap();

        let cancelled = update(
            &mut c,
            "owner",
            source,
            &TaskUpdate {
                status: Some("cancelled"),
                expected_revision: Some(1),
                ..Default::default()
            },
            5,
        )
        .unwrap();
        assert_eq!(cancelled.status, "cancelled");
        assert!(ids
            .iter()
            .all(|id| get(&c, *id).unwrap().unwrap().status == "cancelled"));
        assert!(matches!(
            update(
                &mut c,
                "owner",
                source,
                &TaskUpdate {
                    status: Some("cancelled"),
                    expected_revision: Some(1),
                    ..Default::default()
                },
                6,
            ),
            Err(QuorumError::NotHolder)
        ));
    }

    #[test]
    fn planning_freeze_blocks_only_its_source_and_allows_existing_continuation() {
        let (_dir, mut c) = open_tmp();
        let source = create(&mut c, "owner", "large", None, 1, None,
            Some(r#"{"cx_est":4,"cx_size":"XL","cx_ready":true,"cx_not_ready_reason":null,"cx_by":"test:v2"}"#),
            None, None, 1).unwrap();
        let implementation = create(&mut c, "owner", "small", None, 1, None,
            Some(r#"{"cx_est":2,"cx_size":"S","cx_ready":true,"cx_not_ready_reason":null,"cx_by":"test:v2"}"#),
            None, None, 1).unwrap();
        let review = create_with_continue_pr(&mut c, "owner", "review", None, 1, None,
            Some(r#"{"cx_est":2,"cx_size":"S","cx_ready":true,"cx_not_ready_reason":null,"cx_by":"test:v2"}"#),
            None, Some(42), None, 1).unwrap();
        let remediation = create(&mut c, "owner", "small2", None, 1, None,
            Some(r#"{"cx_est":2,"cx_size":"S","cx_ready":true,"cx_not_ready_reason":null,"cx_by":"test:v2"}"#),
            None, None, 1).unwrap();
        crate::decomposition::begin_planning(
            &mut c,
            &crate::decomposition::BeginPlanning {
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
        .unwrap();

        let freeze_active: i64 = c
            .query_row(
                "SELECT freeze_active FROM task_decompositions WHERE source_task_id=?1",
                [source],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(freeze_active, 1, "planning graph must hold the freeze");

        // The planning source itself is never claimed as implementation work,
        // by id or by selector.
        assert!(claim(&mut c, "worker", Some(source), &[], 60, 3)
            .unwrap()
            .is_none());
        // An unrelated open standalone task is claimable while the source's
        // graph plans: the freeze blocks only its own source (owner decision
        // 2026-11-09). This failed against the former repo-wide clause.
        let claimed = claim(&mut c, "worker", Some(implementation), &[], 60, 3)
            .unwrap()
            .expect("unrelated open task must be claimable under a planning freeze");
        assert_eq!(claimed.status, "working");
        assert_eq!(claimed.assignee.as_deref(), Some("worker"));
        // Reviewer attachment to an existing in-review PR stays allowed.
        assert!(claim(&mut c, "reviewer", Some(review), &[], 60, 3)
            .unwrap()
            .is_some());
        // The selector skips the planning source and wins the next unrelated
        // open task.
        let selected = claim(&mut c, "worker2", None, &[], 60, 3)
            .unwrap()
            .expect("selector must win an unrelated open task under a freeze");
        assert_eq!(selected.id, remediation);
        assert!(claim(&mut c, "worker3", None, &[], 60, 3)
            .unwrap()
            .is_none());
        let source_status: String = c
            .query_row("SELECT status FROM tasks WHERE id=?1", [source], |r| {
                r.get(0)
            })
            .unwrap();
        assert_eq!(source_status, "planning");

        // Existing rework/remediation continuation is never gated by the
        // freeze. Release the worker leases taken above, as a submit handoff
        // would, before reattaching rework workers.
        c.execute(
            "UPDATE claims SET active=0 WHERE target IN (?1,?2)",
            params![lease_target(implementation), lease_target(remediation)],
        )
        .unwrap();
        c.execute(
            "UPDATE tasks SET status='rework',assignee=NULL,
            refs=json_set(refs,'$.daemon_rework_retry_requested',json('true')) WHERE id=?1",
            [implementation],
        )
        .unwrap();
        assert!(
            claim_provider_retry_rework(&mut c, "retry", implementation, 60, 4)
                .unwrap()
                .is_some()
        );
        c.execute(
            "UPDATE tasks SET status='rework',assignee=NULL WHERE id=?1",
            [remediation],
        )
        .unwrap();
        assert!(
            claim_remediation_rework(&mut c, "remediation", remediation, 60, 4)
                .unwrap()
                .is_some()
        );
    }

    #[test]
    fn planning_freeze_source_clause_excludes_only_the_source_and_keeps_other_graph_children() {
        const READY: &str = r#"{"cx_est":2,"cx_size":"S","cx_ready":true,"cx_not_ready_reason":null,"cx_by":"test:v2"}"#;
        let (_dir, mut c) = open_tmp();
        // An otherwise dispatchable open source whose graph holds the freeze:
        // only the source-scoped freeze clause keeps it unclaimed.
        let frozen_source = create(
            &mut c,
            "owner",
            "frozen source",
            None,
            9,
            None,
            Some(READY),
            None,
            None,
            1,
        )
        .unwrap();
        let other_source = create(
            &mut c,
            "owner",
            "active source",
            None,
            1,
            None,
            None,
            None,
            None,
            1,
        )
        .unwrap();
        let child = create(
            &mut c,
            "owner",
            "other graph child",
            None,
            1,
            None,
            Some(READY),
            None,
            None,
            1,
        )
        .unwrap();
        let standalone = create(
            &mut c,
            "owner",
            "standalone",
            None,
            1,
            None,
            Some(READY),
            None,
            None,
            1,
        )
        .unwrap();
        c.execute(
            "INSERT INTO task_decompositions(source_task_id,state,active,freeze_active,
                 planned_source_revision,created_at,updated_at)
             VALUES (?1,'planning',0,1,1,1,1)",
            [frozen_source],
        )
        .unwrap();
        c.execute(
            "UPDATE tasks SET status='decomposed' WHERE id=?1",
            [other_source],
        )
        .unwrap();
        c.execute(
            "INSERT INTO task_decompositions(source_task_id,state,active,freeze_active,
                 planned_source_revision,plan_revision,accepted_plan_revision,
                 created_at,updated_at)
             VALUES (?1,'active',1,0,1,1,1,1,1)",
            [other_source],
        )
        .unwrap();
        let other_graph = c.last_insert_rowid();
        c.execute(
            "INSERT INTO task_graph_members(graph_id,task_id,local_key,plan_revision,active)
             VALUES (?1,?2,'a',1,1)",
            params![other_graph, child],
        )
        .unwrap();

        // Negative: the frozen source is never claimable, by id or selector.
        assert!(claim(&mut c, "w0", Some(frozen_source), &[], 60, 2)
            .unwrap()
            .is_none());
        // Selector prefers active graph children, then priority; the frozen
        // source has the highest priority but must be skipped.
        let first = claim(&mut c, "w1", None, &[], 60, 2).unwrap().unwrap();
        assert_eq!(
            first.id, child,
            "another graph's ready child stays claimable"
        );
        assert_eq!(first.status, "working");
        let second = claim(&mut c, "w2", None, &[], 60, 2).unwrap().unwrap();
        assert_eq!(
            second.id, standalone,
            "unrelated standalone task stays claimable"
        );
        assert!(claim(&mut c, "w3", None, &[], 60, 2).unwrap().is_none());
        let (status, assignee): (String, Option<String>) = c
            .query_row(
                "SELECT status,assignee FROM tasks WHERE id=?1",
                [frozen_source],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!((status.as_str(), assignee), ("open", None));

        // Once the freeze clears, the same source becomes claimable again —
        // the clause, not some other predicate, was excluding it.
        c.execute(
            "UPDATE task_decompositions SET freeze_active=0,state='held'
             WHERE source_task_id=?1",
            [frozen_source],
        )
        .unwrap();
        assert_eq!(
            claim(&mut c, "w4", Some(frozen_source), &[], 60, 3)
                .unwrap()
                .map(|t| t.id),
            Some(frozen_source)
        );
    }

    #[test]
    fn worker_lease_active_for_flags_live_claim() {
        let (_d, mut c) = open_tmp();
        let id = create(&mut c, "boss", "t", None, 0, None, None, None, None, 1000).unwrap();
        claim(&mut c, "W1", Some(id), &[], TTL, 1000).unwrap();

        assert!(
            worker_lease_active_for(&mut c, "W1", id, 1001).unwrap(),
            "live worker lease must block name-pool release"
        );
        // Idempotent: same-holder repeat check does not change state.
        assert!(worker_lease_active_for(&mut c, "W1", id, 1002).unwrap());
    }

    #[test]
    fn worker_lease_active_for_rejects_different_holder() {
        let (_d, mut c) = open_tmp();
        let id = create(&mut c, "boss", "t", None, 0, None, None, None, None, 1000).unwrap();
        claim(&mut c, "W1", Some(id), &[], TTL, 1000).unwrap();

        // A retired worker name (W2) never held this lease; the guard must not
        // treat a sibling holder's claim as a reason to retain a different name.
        assert!(!worker_lease_active_for(&mut c, "W2", id, 1001).unwrap());
    }

    #[test]
    fn worker_lease_active_for_ignores_expired_and_deactivated() {
        let (_d, mut c) = open_tmp();
        let id = create(&mut c, "boss", "t", None, 0, None, None, None, None, 1000).unwrap();
        claim(&mut c, "W1", Some(id), &[], 100, 1000).unwrap();
        // Past expiry.
        assert!(!worker_lease_active_for(&mut c, "W1", id, 2000).unwrap());

        let id2 = create(&mut c, "boss", "u", None, 0, None, None, None, None, 3000).unwrap();
        claim(&mut c, "W2", Some(id2), &[], TTL, 3000).unwrap();
        // Terminal handoff would deactivate the lease.
        c.execute(
            "UPDATE claims SET active=0 WHERE target=?1 AND holder=?2",
            params![lease_target(id2), "W2"],
        )
        .unwrap();
        assert!(!worker_lease_active_for(&mut c, "W2", id2, 3001).unwrap());
    }

    #[test]
    fn worker_lease_active_for_missing_claim_is_false() {
        let (_d, mut c) = open_tmp();
        let id = create(&mut c, "boss", "t", None, 0, None, None, None, None, 1000).unwrap();
        // No claim was ever taken (e.g., worker died before insert).
        assert!(!worker_lease_active_for(&mut c, "W1", id, 1001).unwrap());
    }

    #[test]
    fn retry_parked_refuses_only_the_planning_source_under_a_decomposition_freeze() {
        let (_d, mut c) = open_tmp();
        let id = create(&mut c, "boss", "t", None, 0, None, None, None, None, 1000).unwrap();
        // Park the task with a non-terminal resume status so restoration would
        // grow the drain-quiescence set.
        c.execute(
            "UPDATE tasks SET status='failed',refs=json_set(
                json_object(
                    'cx_est',2,'cx_size','S','cx_ready',true,
                    'cx_not_ready_reason',NULL,'cx_by','test:v2'
                ),
                '$.daemon_parked', json('true'),
                '$.daemon_parked_reason','test',
                '$.daemon_resume_status','in-review'
             ) WHERE id=?1",
            params![id],
        )
        .unwrap();

        // No freeze: retry restores to in-review.
        let restored = retry_parked(&mut c, id, "operator", true, 1001)
            .unwrap()
            .expect("parked task restored when no freeze");
        assert_eq!(restored.status, "in-review");

        // Re-park, then start a freeze on an unrelated source; retry of the
        // unrelated parked task still restores (owner decision 2026-11-09).
        let repark = |c: &mut Connection, id: i64| {
            c.execute(
                "UPDATE tasks SET status='failed',refs=json_set(
                    refs,
                    '$.daemon_parked', json('true'),
                    '$.daemon_resume_status','in-review'
                 ) WHERE id=?1",
                params![id],
            )
            .unwrap();
        };
        repark(&mut c, id);
        let source = create(&mut c, "boss", "src", None, 0, None, None, None, None, 1000).unwrap();
        c.execute(
            "INSERT INTO task_decompositions(source_task_id,state,active,freeze_active,
                 planned_source_revision,created_at,updated_at)
             VALUES (?1,'planning',0,1,1,1000,1000)",
            params![source],
        )
        .unwrap();
        assert_eq!(reviewer_cap_retry_refusal(&c, id).unwrap(), None);
        let restored = retry_parked(&mut c, id, "operator", true, 1002)
            .unwrap()
            .expect("unrelated parked task restores under another graph's freeze");
        assert_eq!(restored.status, "in-review");

        // The planning graph's own source stays guarded: a parked source is
        // refused with Usage and remains failed.
        let source_refs = r#"{"cx_est":2,"cx_size":"S","cx_ready":true,
            "cx_not_ready_reason":null,"cx_by":"test:v2"}"#;
        c.execute(
            "UPDATE tasks SET refs=?2 WHERE id=?1",
            params![source, source_refs],
        )
        .unwrap();
        repark(&mut c, source);
        let err = retry_parked(&mut c, source, "operator", true, 1003).unwrap_err();
        match err {
            QuorumError::Usage(msg) => {
                assert!(msg.contains("decomposition freeze"), "unexpected: {msg}")
            }
            other => panic!("unexpected error variant: {other:?}"),
        }
        let status: String = c
            .query_row(
                "SELECT status FROM tasks WHERE id=?1",
                params![source],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(status, "failed");
    }

    fn park_for_retry(c: &mut Connection, resume_status: &str) -> i64 {
        let id = create(c, "boss", "t", None, 0, None, None, None, None, 1000).unwrap();
        c.execute(
            "UPDATE tasks SET status='failed',refs=json_object(
                 'daemon_parked', json('true'),
                 'daemon_parked_reason', 'test park',
                 'daemon_resume_status', ?2
             ) WHERE id=?1",
            params![id, resume_status],
        )
        .unwrap();
        id
    }

    fn park_needs_info(c: &mut Connection, resume_status: &str) -> i64 {
        let id = park_for_retry(c, resume_status);
        c.execute(
            "UPDATE tasks SET refs=json_set(refs,'$.daemon_parked_reason',?2) WHERE id=?1",
            params![id, NEEDS_INFO_PARK_REASON],
        )
        .unwrap();
        id
    }

    fn answer_task_refs(c: &Connection, id: i64) -> serde_json::Value {
        let task = get(c, id).unwrap().unwrap();
        serde_json::from_str(task.refs.as_deref().unwrap_or("{}")).unwrap()
    }

    fn answer_notes(c: &Connection, id: i64) -> Vec<(i64, String, String)> {
        let mut stmt = c
            .prepare(
                "SELECT id, agent, body FROM task_notes
                 WHERE task_id=?1 AND body LIKE 'answer:%' ORDER BY id",
            )
            .unwrap();
        let rows = stmt
            .query_map(params![id], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap();
        rows
    }

    /// A real `needs-info` reaction park restored by `task-retry` records the
    /// unanswered resume; a later park through `set_parked_refs` drops it.
    #[test]
    fn retry_of_needs_info_park_sets_unanswered_and_later_park_clears_it() {
        let (_d, mut c) = open_tmp();
        let id = persistent_worker_task(&mut c);
        worker_reacts(&mut c, id, "needs-info");
        assert_eq!(
            park_persistent_worker_reaction(&mut c, id, "worker", 1001).unwrap(),
            PersistentReactionDisposition::Parked
        );
        assert_eq!(
            answer_task_refs(&c, id)[PARKED_REASON_REF],
            NEEDS_INFO_PARK_REASON
        );

        let restored = retry_parked(&mut c, id, "operator", true, 1002)
            .unwrap()
            .expect("needs-info park restores");
        assert_eq!(restored.status, "open");
        let refs = answer_task_refs(&c, id);
        assert_eq!(
            refs[PENDING_RESUME_REF],
            serde_json::json!({ "kind": "unanswered" })
        );
        assert!(refs.get(PARKED_REF).is_none(), "{refs}");

        let reparked = set_parked_refs(Some(&refs.to_string()), "blocked", "open", None).unwrap();
        let reparked: serde_json::Value = serde_json::from_str(&reparked).unwrap();
        assert!(reparked.get(PENDING_RESUME_REF).is_none(), "{reparked}");
        assert_eq!(reparked[PARKED_REASON_REF], "blocked");
    }

    #[test]
    fn retry_of_other_park_reason_sets_no_pending_resume_and_drops_stale_one() {
        let (_d, mut c) = open_tmp();
        let plain = park_for_retry(&mut c, "open");
        retry_parked(&mut c, plain, "operator", true, 1001)
            .unwrap()
            .expect("restored");
        assert!(answer_task_refs(&c, plain)
            .get(PENDING_RESUME_REF)
            .is_none());

        // A park path that left a stale value behind cannot leak it into the
        // restored task.
        let stale = park_for_retry(&mut c, "rework");
        c.execute(
            "UPDATE tasks SET refs=json_set(refs,'$.pending_resume',
                 json('{\"kind\":\"answer\",\"note_id\":7}')) WHERE id=?1",
            params![stale],
        )
        .unwrap();
        let restored = retry_parked(&mut c, stale, "operator", true, 1001)
            .unwrap()
            .expect("restored");
        assert_eq!(restored.status, "rework");
        let refs = answer_task_refs(&c, stale);
        assert!(refs.get(PENDING_RESUME_REF).is_none(), "{refs}");
        assert_eq!(refs[PARKED_REWORK_RETRY_REF], serde_json::json!(true));
    }

    #[test]
    fn answer_parked_writes_note_restores_rework_and_records_answer_resume() {
        let (_d, mut c) = open_tmp();
        let id = park_needs_info(&mut c, "rework");
        c.execute(
            "UPDATE tasks SET recovery_attempts=2 WHERE id=?1",
            params![id],
        )
        .unwrap();

        let outcome = answer_parked(&mut c, id, "operator", "use schema v2", 1001).unwrap();
        let AnswerOutcome::Answered { note_id, task } = outcome else {
            panic!("expected Answered, got {outcome:?}");
        };
        assert_eq!(task.status, "rework");
        assert_eq!(task.recovery_attempts, 0);
        assert_eq!(
            answer_notes(&c, id),
            vec![(
                note_id,
                "operator".to_string(),
                "answer:\nuse schema v2".to_string()
            )]
        );
        let refs = answer_task_refs(&c, id);
        assert_eq!(
            refs[PENDING_RESUME_REF],
            serde_json::json!({ "kind": "answer", "note_id": note_id })
        );
        assert_eq!(refs[PARKED_REWORK_RETRY_REF], serde_json::json!(true));
        assert!(refs.get(PARKED_REF).is_none(), "{refs}");
        assert_eq!(refs[POISON_RETRY_GENERATION_REF], serde_json::json!(1));
        assert_eq!(task_retry_events(&c, id), 1);
        // The returned task reflects the committed refs.
        let returned: serde_json::Value =
            serde_json::from_str(task.refs.as_deref().unwrap()).unwrap();
        assert_eq!(returned, refs);
    }

    #[test]
    fn answer_parked_refuses_tasks_not_waiting_for_an_answer_without_writes() {
        let (_d, mut c) = open_tmp();
        let open = create(&mut c, "boss", "t", None, 0, None, None, None, None, 1000).unwrap();
        let other_reason = park_for_retry(&mut c, "open");
        for (id, expected) in [
            (open, AnswerOutcome::NotWaiting),
            (other_reason, AnswerOutcome::NotWaiting),
            (9999, AnswerOutcome::NotFound),
        ] {
            let before = get(&c, id).unwrap();
            let outcome = answer_parked(&mut c, id, "operator", "x", 1001).unwrap();
            assert_eq!(
                std::mem::discriminant(&outcome),
                std::mem::discriminant(&expected),
                "task {id}: {outcome:?}"
            );
            assert!(answer_notes(&c, id).is_empty());
            assert_eq!(
                get(&c, id).unwrap().map(|t| (t.status, t.refs)),
                before.map(|t| (t.status, t.refs))
            );
        }

        // A cancelled dependency is refused by the restore itself; the note
        // inserted before it rolls back.
        let dep = create(&mut c, "boss", "dep", None, 0, None, None, None, None, 1000).unwrap();
        c.execute(
            "UPDATE tasks SET status='cancelled' WHERE id=?1",
            params![dep],
        )
        .unwrap();
        let blocked = park_needs_info(&mut c, "open");
        c.execute(
            "UPDATE tasks SET depends_on=?2 WHERE id=?1",
            params![blocked, format!("[{dep}]")],
        )
        .unwrap();
        let refs_before = answer_task_refs(&c, blocked);
        let outcome = answer_parked(&mut c, blocked, "operator", "x", 1001).unwrap();
        assert!(
            matches!(outcome, AnswerOutcome::RetryRefused),
            "{outcome:?}"
        );
        assert!(answer_notes(&c, blocked).is_empty());
        assert_eq!(answer_task_refs(&c, blocked), refs_before);
        assert_eq!(get(&c, blocked).unwrap().unwrap().status, "failed");

        let waiting = park_needs_info(&mut c, "open");
        for bad in ["", "  \n", "a\0b"] {
            let err = answer_parked(&mut c, waiting, "operator", bad, 1001).unwrap_err();
            assert_eq!(err.exit_code(), 2, "{bad:?}");
        }
        let too_big = "x".repeat(ANSWER_MAX_BYTES + 1);
        assert_eq!(
            answer_parked(&mut c, waiting, "operator", &too_big, 1001)
                .unwrap_err()
                .exit_code(),
            2
        );
        assert!(answer_notes(&c, waiting).is_empty());
    }

    #[test]
    fn answer_parked_rolls_back_note_and_refs_under_decomposition_freeze() {
        let (_d, mut c) = open_tmp();
        let source = park_needs_info(&mut c, "open");
        c.execute(
            "INSERT INTO task_decompositions(source_task_id,state,active,freeze_active,
                 planned_source_revision,created_at,updated_at)
             VALUES (?1,'planning',0,1,1,1000,1000)",
            params![source],
        )
        .unwrap();
        let refs_before = answer_task_refs(&c, source);
        let err = answer_parked(&mut c, source, "operator", "answer", 1001).unwrap_err();
        assert!(matches!(err, QuorumError::Usage(_)), "{err:?}");
        assert!(answer_notes(&c, source).is_empty());
        assert_eq!(answer_task_refs(&c, source), refs_before);
        assert_eq!(get(&c, source).unwrap().unwrap().status, "failed");
    }

    /// Restore a needs-info park so the task is `open` with an unanswered
    /// `pending_resume`.
    fn open_with_pending_resume(c: &mut Connection) -> i64 {
        let id = park_needs_info(c, "open");
        retry_parked(c, id, "operator", true, 1001)
            .unwrap()
            .expect("restored");
        assert!(answer_task_refs(c, id).get(PENDING_RESUME_REF).is_some());
        id
    }

    #[test]
    fn terminal_status_writes_clear_pending_resume() {
        let (_d, mut c) = open_tmp();

        let cancelled = open_with_pending_resume(&mut c);
        apply_event(
            &mut c,
            "boss",
            cancelled,
            &Event::Cancelled { by: "boss".into() },
            1002,
        )
        .unwrap();
        assert_eq!(get(&c, cancelled).unwrap().unwrap().status, "cancelled");
        assert!(answer_task_refs(&c, cancelled)
            .get(PENDING_RESUME_REF)
            .is_none());

        let closed = open_with_pending_resume(&mut c);
        close_manual(&mut c, "boss", closed, "landed by hand", None, 1002)
            .unwrap()
            .expect("closed");
        assert_eq!(get(&c, closed).unwrap().unwrap().status, "done");
        assert!(answer_task_refs(&c, closed)
            .get(PENDING_RESUME_REF)
            .is_none());

        let merged = open_with_pending_resume(&mut c);
        assert!(close_after_merge(&mut c, merged, "merged", 1002).unwrap());
        assert_eq!(get(&c, merged).unwrap().unwrap().status, "done");
        assert!(answer_task_refs(&c, merged)
            .get(PENDING_RESUME_REF)
            .is_none());
    }

    #[test]
    fn cancelled_dependency_convergence_clears_pending_resume() {
        let (_d, mut c) = open_tmp();
        let dep = create(&mut c, "boss", "dep", None, 0, None, None, None, None, 1000).unwrap();
        let id = park_for_retry(&mut c, "open");
        c.execute(
            "UPDATE tasks SET depends_on=?2,
                 refs=json_set(refs,'$.pending_resume',json('{\"kind\":\"unanswered\"}'))
             WHERE id=?1",
            params![id, format!("[{dep}]")],
        )
        .unwrap();
        c.execute(
            "UPDATE tasks SET status='cancelled' WHERE id=?1",
            params![dep],
        )
        .unwrap();
        assert_eq!(
            converge_parked_dependents_of_cancelled(&c, dep, 1002).unwrap(),
            1
        );
        let refs = answer_task_refs(&c, id);
        assert_eq!(refs[PARKED_UNSATISFIABLE_REF], serde_json::json!(true));
        assert!(refs.get(PENDING_RESUME_REF).is_none(), "{refs}");
    }

    #[test]
    fn worker_admission_claims_consume_pending_resume_and_return_the_snapshot() {
        let (_d, mut c) = open_tmp();
        let classified = |c: &mut Connection, id: i64| {
            c.execute(
                "UPDATE tasks SET refs=json_set(refs,'$.cx_est',2,'$.cx_size','S',
                     '$.cx_ready',json('true'),'$.cx_not_ready_reason',json('null'),
                     '$.cx_by','test:v2')
                 WHERE id=?1",
                params![id],
            )
            .unwrap();
        };
        for resume in ["open", "rework"] {
            let id = park_needs_info(&mut c, resume);
            classified(&mut c, id);
            answer_parked(&mut c, id, "operator", "go", 1001).unwrap();
            let claimed = if resume == "open" {
                claim(&mut c, "worker", Some(id), &[], TTL, 1002)
            } else {
                claim_provider_retry_rework(&mut c, "worker", id, TTL, 1002)
            }
            .unwrap()
            .unwrap_or_else(|| panic!("{resume} admission claims the task"));
            let snapshot: serde_json::Value =
                serde_json::from_str(claimed.refs.as_deref().unwrap()).unwrap();
            assert_eq!(snapshot[PENDING_RESUME_REF]["kind"], "answer", "{resume}");
            let refs = answer_task_refs(&c, id);
            assert!(refs.get(PENDING_RESUME_REF).is_none(), "{resume}: {refs}");
        }
    }

    #[test]
    fn consume_pending_resume_tx_returns_and_removes_the_value_once() {
        let (_d, mut c) = open_tmp();
        let id = park_needs_info(&mut c, "open");
        let AnswerOutcome::Answered { note_id, .. } =
            answer_parked(&mut c, id, "operator", "go", 1001).unwrap()
        else {
            panic!("answered");
        };
        let tx = begin_immediate(&mut c).unwrap();
        assert_eq!(
            consume_pending_resume_tx(&tx, id).unwrap(),
            Some(PendingResume::Answer { note_id })
        );
        assert_eq!(consume_pending_resume_tx(&tx, id).unwrap(), None);
        tx.commit().unwrap();
        assert!(answer_task_refs(&c, id).get(PENDING_RESUME_REF).is_none());

        c.execute(
            "UPDATE tasks SET refs=json_set(refs,'$.pending_resume',json('{\"kind\":\"bogus\"}'))
             WHERE id=?1",
            params![id],
        )
        .unwrap();
        let tx = begin_immediate(&mut c).unwrap();
        assert!(matches!(
            consume_pending_resume_tx(&tx, id),
            Err(QuorumError::Io(_))
        ));
    }

    fn add_reviewer_runs(c: &Connection, task_id: i64, count: i64) {
        for n in 0..count {
            crate::agent_runs::insert(
                c,
                task_id,
                &format!("rev-{task_id}-{n}"),
                "reviewer",
                "model",
                "high",
                "claude",
                100 + n,
            )
            .unwrap();
        }
    }

    fn task_retry_events(c: &Connection, id: i64) -> i64 {
        c.query_row(
            "SELECT COUNT(*) FROM events WHERE kind='task_retry' AND subject=?1",
            params![lease_target(id)],
            |r| r.get(0),
        )
        .unwrap()
    }

    fn strike_rows(c: &Connection, task_id: i64) -> Vec<String> {
        let mut stmt = c
            .prepare(
                "SELECT role FROM reviewer_provision_attempts
                 WHERE task_id=?1 ORDER BY role",
            )
            .unwrap();
        let rows = stmt
            .query_map(params![task_id], |r| r.get(0))
            .unwrap()
            .collect::<rusqlite::Result<Vec<String>>>()
            .unwrap();
        rows
    }

    /// The lifetime cap is not owner-renewable: a restore would be re-parked by
    /// the next provision pass, so retry refuses inside the transaction and
    /// leaves the park, its strikes, and the audit log exactly as they were.
    #[test]
    fn retry_parked_refuses_a_reviewer_cap_exhausted_review_park() {
        use crate::provision_attempts::{self, MAX_TOTAL_REVIEWER_RUNS};
        let (_d, mut c) = open_tmp();
        let id = park_for_retry(&mut c, "in-review");
        provision_attempts::record_provider_failure(&mut c, id, 42, "r1", "sha", "boom").unwrap();
        add_reviewer_runs(&c, id, MAX_TOTAL_REVIEWER_RUNS - 1);

        assert_eq!(reviewer_cap_retry_refusal(&c, id).unwrap(), None);
        add_reviewer_runs(&c, id, 1);
        let reason = reviewer_cap_retry_refusal(&c, id)
            .unwrap()
            .expect("the cap decides this park");
        assert!(
            reason.starts_with(&format!(
                "reviewer run cap exhausted ({MAX_TOTAL_REVIEWER_RUNS}/{MAX_TOTAL_REVIEWER_RUNS})"
            )),
            "unexpected reason: {reason}"
        );

        for reset_recovery_budget in [true, false] {
            let out = retry_parked(&mut c, id, "operator", reset_recovery_budget, 1001).unwrap();
            assert!(out.is_none(), "cap-exhausted retry must be refused");
        }
        let task = get(&c, id).unwrap().unwrap();
        assert_eq!(task.status, "failed");
        let refs: serde_json::Value =
            serde_json::from_str(task.refs.as_deref().unwrap_or("{}")).unwrap();
        assert_eq!(refs["daemon_parked"], serde_json::json!(true));
        assert_eq!(refs["daemon_resume_status"], "in-review");
        assert!(
            refs.get(POISON_RETRY_GENERATION_REF).is_none(),
            "a refused retry must not advance the retry generation: {refs}"
        );
        assert_eq!(task_retry_events(&c, id), 0);
        assert_eq!(strike_rows(&c, id), vec!["r1".to_string()]);
    }

    /// The refusal counts exactly what the daemon counts: instant provider
    /// failures that did no review work leave a provider park retryable.
    #[test]
    fn retry_parked_cap_refusal_uses_the_lifetime_run_definition() {
        use crate::provision_attempts::MAX_TOTAL_REVIEWER_RUNS;
        let (_d, mut c) = open_tmp();
        let id = park_for_retry(&mut c, "in-review");
        add_reviewer_runs(&c, id, MAX_TOTAL_REVIEWER_RUNS);
        c.execute(
            "UPDATE agent_runs SET end_reason='turn-error-unclassified',
                 ended_at=spawned_at+1, review_pr=42, review_head_sha='sha'
             WHERE task_id=?1",
            params![id],
        )
        .unwrap();
        assert_eq!(reviewer_cap_retry_refusal(&c, id).unwrap(), None);
        let restored = retry_parked(&mut c, id, "operator", true, 1001)
            .unwrap()
            .expect("no-work runs do not consume the cap");
        assert_eq!(restored.status, "in-review");
    }

    /// Only the review stage the cap park sites resume is refused; a parked
    /// worker at the cap still has real work to do before the next review.
    #[test]
    fn retry_parked_cap_refusal_ignores_other_resume_stages_and_unparked_tasks() {
        use crate::provision_attempts::MAX_TOTAL_REVIEWER_RUNS;
        let (_d, mut c) = open_tmp();
        for (resume, restored) in [("open", "open"), ("working", "open"), ("rework", "rework")] {
            let id = park_for_retry(&mut c, resume);
            add_reviewer_runs(&c, id, MAX_TOTAL_REVIEWER_RUNS);
            assert_eq!(reviewer_cap_retry_refusal(&c, id).unwrap(), None);
            let task = retry_parked(&mut c, id, "operator", true, 1001)
                .unwrap()
                .expect("non-review park restores at the cap");
            assert_eq!(task.status, restored);
        }
        let unparked = create(&mut c, "boss", "t", None, 0, None, None, None, None, 1000).unwrap();
        add_reviewer_runs(&c, unparked, MAX_TOTAL_REVIEWER_RUNS);
        assert_eq!(reviewer_cap_retry_refusal(&c, unparked).unwrap(), None);
    }

    /// The existing refusals keep their own outcomes for a task that is also at
    /// the cap: the predicate stays silent, so the CLI cannot mask them.
    #[test]
    fn retry_parked_earlier_refusals_win_over_the_reviewer_cap() {
        use crate::provision_attempts::MAX_TOTAL_REVIEWER_RUNS;
        let (_d, mut c) = open_tmp();

        let merged = park_for_retry(&mut c, "in-review");
        add_reviewer_runs(&c, merged, MAX_TOTAL_REVIEWER_RUNS);
        c.execute(
            "UPDATE tasks SET refs=json_set(refs,'$.daemon_publication_failure_kind',?2)
             WHERE id=?1",
            params![merged, PUBLICATION_FAILURE_KIND_PR_MERGED],
        )
        .unwrap();
        assert_eq!(reviewer_cap_retry_refusal(&c, merged).unwrap(), None);
        assert!(retry_parked(&mut c, merged, "operator", true, 1001)
            .unwrap()
            .is_none());

        let policy = park_for_retry(&mut c, "in-review");
        add_reviewer_runs(&c, policy, MAX_TOTAL_REVIEWER_RUNS);
        c.execute(
            "UPDATE tasks SET refs=json_set(refs,'$.classifier_policy_parked',json('true'))
             WHERE id=?1",
            params![policy],
        )
        .unwrap();
        assert_eq!(reviewer_cap_retry_refusal(&c, policy).unwrap(), None);
        let reclassified = retry_parked(&mut c, policy, "operator", true, 1001)
            .unwrap()
            .expect("a policy park is reclassified, not restored");
        assert_eq!(reclassified.status, "failed");
        assert_eq!(task_retry_events(&c, policy), 1);

        let frozen = park_for_retry(&mut c, "in-review");
        add_reviewer_runs(&c, frozen, MAX_TOTAL_REVIEWER_RUNS);
        assert!(reviewer_cap_retry_refusal(&c, frozen).unwrap().is_some());
        let unrelated = park_for_retry(&mut c, "in-review");
        add_reviewer_runs(&c, unrelated, MAX_TOTAL_REVIEWER_RUNS);
        // `frozen` is the source of the planning graph holding the freeze.
        c.execute(
            "INSERT INTO task_decompositions(source_task_id,state,active,freeze_active,
                 planned_source_revision,created_at,updated_at)
             VALUES (?1,'planning',0,1,1,1000,1000)",
            params![frozen],
        )
        .unwrap();
        assert_eq!(reviewer_cap_retry_refusal(&c, frozen).unwrap(), None);
        // The freeze guards only its source: an unrelated capped task still
        // reports the reviewer-cap refusal.
        assert!(reviewer_cap_retry_refusal(&c, unrelated).unwrap().is_some());
        assert!(retry_parked(&mut c, unrelated, "operator", true, 1002)
            .unwrap()
            .is_none());
        assert!(matches!(
            retry_parked(&mut c, frozen, "operator", true, 1002),
            Err(QuorumError::Usage(_))
        ));
    }

    /// An owner retry deletes this task's provider-failure strikes in the
    /// restoring transaction and nothing else: generic strikes and other tasks
    /// keep their rows.
    #[test]
    fn retry_parked_owner_retry_clears_only_this_tasks_provider_strikes() {
        use crate::provision_attempts::{self, MAX_REVIEWER_PROVISION_STRIKES};
        let (_d, mut c) = open_tmp();
        let id = park_for_retry(&mut c, "in-review");
        let other = park_for_retry(&mut c, "in-review");
        for _ in 0..MAX_REVIEWER_PROVISION_STRIKES {
            provision_attempts::record_provider_failure(&mut c, id, 42, "r1", "sha", "boom")
                .unwrap();
        }
        provision_attempts::record_attempt(&mut c, id, 42, "r2", "sha").unwrap();
        provision_attempts::record_provider_failure(&mut c, other, 43, "r1", "sha", "boom")
            .unwrap();

        let restored = retry_parked(&mut c, id, "operator", true, 1001)
            .unwrap()
            .expect("provider park restores");
        assert_eq!(restored.status, "in-review");
        assert_eq!(task_retry_events(&c, id), 1);
        assert_eq!(strike_rows(&c, id), vec!["r2".to_string()]);
        assert_eq!(
            provision_attempts::get_attempts(&c, id, 42, "r1", "sha").unwrap(),
            0
        );
        assert_eq!(strike_rows(&c, other), vec!["r1".to_string()]);
    }

    /// A daemon-initiated retry must not be able to extend the strike bound.
    #[test]
    fn retry_parked_daemon_retry_keeps_provider_strikes() {
        use crate::provision_attempts::{self, MAX_REVIEWER_PROVISION_STRIKES};
        let (_d, mut c) = open_tmp();
        let id = park_for_retry(&mut c, "in-review");
        for _ in 0..MAX_REVIEWER_PROVISION_STRIKES {
            provision_attempts::record_provider_failure(&mut c, id, 42, "r1", "sha", "boom")
                .unwrap();
        }
        let restored = retry_parked(&mut c, id, "daemon", false, 1001)
            .unwrap()
            .expect("daemon retry restores");
        assert_eq!(restored.status, "in-review");
        assert_eq!(
            provision_attempts::get_attempts(&c, id, 42, "r1", "sha").unwrap(),
            i64::from(MAX_REVIEWER_PROVISION_STRIKES)
        );
    }

    /// A policy park stays `failed`, so no strike budget is granted for it.
    #[test]
    fn retry_parked_policy_branch_keeps_provider_strikes() {
        use crate::provision_attempts;
        let (_d, mut c) = open_tmp();
        let id = park_for_retry(&mut c, "in-review");
        c.execute(
            "UPDATE tasks SET refs=json_set(refs,'$.classifier_policy_parked',json('true'))
             WHERE id=?1",
            params![id],
        )
        .unwrap();
        provision_attempts::record_provider_failure(&mut c, id, 42, "r1", "sha", "boom").unwrap();
        retry_parked(&mut c, id, "operator", true, 1001)
            .unwrap()
            .expect("policy retry reclassifies");
        assert_eq!(strike_rows(&c, id), vec!["r1".to_string()]);
    }

    /// Task #473: a parked task whose depends_on contains a cancelled id
    /// cannot be silently restored — the sweep would just re-park it. The
    /// operator's disposition (dep edit or close) is required. After a
    /// depends_on edit drops the cancelled id, retry restores normally.
    #[test]
    fn retry_parked_refuses_when_depends_on_contains_cancelled() {
        let (_d, mut c) = open_tmp();
        let dep = create(&mut c, "boss", "dep", None, 0, None, None, None, None, 1000).unwrap();
        let id = create(
            &mut c,
            "boss",
            "dependent",
            None,
            0,
            None,
            None,
            Some(&format!("[{dep}]")),
            None,
            1000,
        )
        .unwrap();
        c.execute(
            "UPDATE tasks SET status='cancelled' WHERE id=?1",
            params![dep],
        )
        .unwrap();
        c.execute(
            "UPDATE tasks SET status='failed', refs=json_object(
                 'daemon_parked', json('true'),
                 'daemon_parked_unsatisfiable', json('true'),
                 'daemon_parked_reason', 'dependency #' || ?2 || ' is cancelled — unsatisfiable',
                 'daemon_resume_status', 'open'
             ) WHERE id=?1",
            params![id, dep],
        )
        .unwrap();

        // Guard fires: no restore, no error.
        let out = retry_parked(&mut c, id, "operator", true, 1001).unwrap();
        assert!(
            out.is_none(),
            "retry must refuse silently; CLI surfaces the cancelled dep"
        );
        let status: String = c
            .query_row("SELECT status FROM tasks WHERE id=?1", params![id], |r| {
                r.get(0)
            })
            .unwrap();
        assert_eq!(status, "failed");

        // Operator edits depends_on to drop the cancelled id → retry proceeds.
        c.execute("UPDATE tasks SET depends_on='[]' WHERE id=?1", params![id])
            .unwrap();
        let restored = retry_parked(&mut c, id, "operator", true, 1002)
            .unwrap()
            .expect("dep edit clears the guard");
        assert_eq!(restored.status, "open");
    }

    /// Task #473 review blocker: a successful `retry_parked` must clear
    /// `daemon_parked_unsatisfiable`. Otherwise a later generic park (via
    /// `set_parked_refs`) preserves the stale `true`, and `quorum status`
    /// reports the unrelated failure as an unsatisfiable-dep row.
    #[test]
    fn retry_parked_clears_daemon_parked_unsatisfiable_marker() {
        let (_d, mut c) = open_tmp();
        let dep = create(&mut c, "boss", "dep", None, 0, None, None, None, None, 1000).unwrap();
        let id = create(
            &mut c,
            "boss",
            "dependent",
            None,
            0,
            None,
            None,
            Some(&format!("[{dep}]")),
            None,
            1000,
        )
        .unwrap();
        // Park with unsatisfiable=true, then simulate the operator dropping
        // the cancelled dep from depends_on (so retry passes the guard).
        c.execute(
            "UPDATE tasks SET status='failed', refs=json_object(
                 'daemon_parked', json('true'),
                 'daemon_parked_unsatisfiable', json('true'),
                 'daemon_parked_reason', 'stale unsatisfiable park',
                 'daemon_resume_status', 'open'
             ) WHERE id=?1",
            params![id],
        )
        .unwrap();
        c.execute("UPDATE tasks SET depends_on='[]' WHERE id=?1", params![id])
            .unwrap();

        let restored = retry_parked(&mut c, id, "operator", true, 1001)
            .unwrap()
            .expect("restored to open");
        assert_eq!(restored.status, "open");
        let refs: serde_json::Value =
            serde_json::from_str(restored.refs.as_deref().unwrap_or("{}")).unwrap();
        assert!(
            refs.get(PARKED_UNSATISFIABLE_REF).is_none(),
            "successful retry must strip the unsatisfiable marker; leftover refs: {refs}"
        );
    }

    #[test]
    fn retry_parked_discards_only_rejected_new_branch_publication_intent() {
        let (_d, mut c) = open_tmp();
        for (title, pr, stage, end_reason, clears_intent) in [
            (
                "rejected new branch",
                None,
                "intent",
                "daemon_push_failed",
                true,
            ),
            (
                "pr-backed publication",
                Some(482),
                "intent",
                "daemon_push_failed",
                false,
            ),
            (
                "pushed publication",
                None,
                "pushed",
                "daemon_push_failed",
                false,
            ),
            ("crash recovery", None, "intent", "daemon_crashed", false),
        ] {
            let id = create(
                &mut c, "owner", title, None, 0, None, None, None, None, 1000,
            )
            .unwrap();
            let refs = serde_json::json!({
                "daemon_publication": {
                    "branch": "daemon/first-worker-t89",
                    "local_sha": "sha-a",
                    "pr": pr,
                    "stage": stage
                },
                "runner_continuation": {"provider": "codex", "id": "old-turn"}
            });
            update_refs_daemon(&mut c, id, &refs.to_string(), 1001).unwrap();
            c.execute(
                "UPDATE tasks
                 SET status='working', assignee='FirstWorker', author='FirstWorker'
                 WHERE id=?1",
                params![id],
            )
            .unwrap();
            c.execute(
                "INSERT INTO task_branches(task_id,branch,worktree,allocated_by,allocated_at)
                 VALUES (?1,?2,?3,'FirstWorker',1001)",
                params![
                    id,
                    format!("daemon/first-worker-t{id}"),
                    format!("/tmp/first-worker-t{id}")
                ],
            )
            .unwrap();
            let run = crate::agent_runs::insert(
                &c,
                id,
                "FirstWorker",
                "worker",
                "model",
                "high",
                "codex",
                1002,
            )
            .unwrap();
            crate::agent_runs::close(&c, run, 1003, end_reason).unwrap();
            park(
                &mut c,
                id,
                "daemon-owned publication failed: remote rejected push",
                "open",
                1004,
            )
            .unwrap();

            let retried = retry_parked(&mut c, id, "operator", true, 1005)
                .unwrap()
                .expect("parked task must retry");
            assert_eq!(retried.status, "open");
            let refs: serde_json::Value =
                serde_json::from_str(retried.refs.as_deref().unwrap_or("{}")).unwrap();
            if clears_intent {
                assert!(
                    refs.get("daemon_publication").is_none(),
                    "rejected new-branch retry must discard stale publication: {refs}"
                );
                assert!(
                    refs.get("runner_continuation").is_none(),
                    "fresh delivery must not retain the previous worker continuation: {refs}"
                );
                assert_eq!(
                    retried.author, None,
                    "fresh delivery needs a new branch owner"
                );
            } else {
                assert_eq!(
                    refs["daemon_publication"]["local_sha"], "sha-a",
                    "non-rejected or PR-backed retries must replay their exact durable source"
                );
                assert_eq!(refs["daemon_publication"]["pr"], serde_json::json!(pr));
                assert_eq!(refs["runner_continuation"]["id"], "old-turn");
                assert_eq!(retried.author.as_deref(), Some("FirstWorker"));
            }
            let branch_allocations: i64 = c
                .query_row(
                    "SELECT COUNT(*) FROM task_branches WHERE task_id=?1",
                    params![id],
                    |row| row.get(0),
                )
                .unwrap();
            assert_eq!(branch_allocations, i64::from(!clears_intent));
        }
    }

    /// Task #186: a publication parked with `PublicationFailureKind::PrClosed`
    /// leaves a structured `daemon_publication_failure_kind='pr-closed'` on
    /// the refs so `retry_parked` can decide (pure DB, no network) whether to
    /// abandon a pinned publication intent. Retry must discard
    /// `daemon_publication` (and `runner_continuation` + author +
    /// `task_branches`, matching the fresh-delivery reset), persist
    /// `refs.abandoned_publication={pr,branch,local_sha}` as an audit trail
    /// for the orphaned PR, and emit a `task_publication_abandoned` event.
    /// A park recorded with `PublicationFailureKind::Other` never sets the
    /// kind ref, so the pr-backed intent is preserved exactly as before.
    #[test]
    fn retry_parked_pr_closed_kind_discards_intent_and_writes_audit() {
        let (_d, mut c) = open_tmp();
        let id = create(
            &mut c,
            "owner",
            "pr-closed retry",
            None,
            0,
            None,
            None,
            None,
            None,
            1000,
        )
        .unwrap();
        let intent = serde_json::json!({
            "daemon_publication": {
                "branch": "daemon/pr-closed-t99",
                "local_sha": "sha-parked",
                "pr": 752,
                "stage": "intent",
                "expected_remote_sha": "sha-remote",
            },
            "runner_continuation": {"provider": "codex", "id": "old-turn"}
        });
        update_refs_daemon(&mut c, id, &intent.to_string(), 1001).unwrap();
        c.execute(
            "UPDATE tasks
             SET status='working', assignee='FirstWorker', author='FirstWorker'
             WHERE id=?1",
            params![id],
        )
        .unwrap();
        c.execute(
            "INSERT INTO task_branches(task_id,branch,worktree,allocated_by,allocated_at)
             VALUES (?1,?2,?3,'FirstWorker',1001)",
            params![id, "daemon/pr-closed-t99", "/tmp/pr-closed-t99"],
        )
        .unwrap();
        park_publication_failure(
            &mut c,
            id,
            "daemon-owned publication failed: PR #752 is closed (unmerged)",
            "open",
            PublicationFailureKind::PrClosed,
            1004,
        )
        .unwrap()
        .expect("park must succeed");
        let parked_refs: serde_json::Value = c
            .query_row("SELECT refs FROM tasks WHERE id=?1", params![id], |r| {
                r.get::<_, String>(0)
            })
            .map(|s| serde_json::from_str(&s).unwrap())
            .unwrap();
        assert_eq!(
            parked_refs[PUBLICATION_FAILURE_KIND_REF], PUBLICATION_FAILURE_KIND_PR_CLOSED,
            "park must record the structured pr-closed classification: {parked_refs}"
        );

        let retried = retry_parked(&mut c, id, "operator", true, 1005)
            .unwrap()
            .expect("parked task must retry");
        assert_eq!(retried.status, "open");
        assert_eq!(
            retried.author, None,
            "pr-closed retry must release the stale branch owner"
        );
        let refs: serde_json::Value =
            serde_json::from_str(retried.refs.as_deref().unwrap_or("{}")).unwrap();
        assert!(
            refs.get("daemon_publication").is_none(),
            "pr-closed retry must abandon the pinned intent: {refs}"
        );
        assert!(
            refs.get("runner_continuation").is_none(),
            "pr-closed retry must not retain the previous worker continuation: {refs}"
        );
        assert!(
            refs.get(PUBLICATION_FAILURE_KIND_REF).is_none(),
            "pr-closed retry must strip the failure-kind marker: {refs}"
        );
        let audit = refs
            .get(ABANDONED_PUBLICATION_REF)
            .expect("pr-closed retry must record an abandoned_publication audit ref");
        assert_eq!(audit["pr"], 752);
        assert_eq!(audit["branch"], "daemon/pr-closed-t99");
        assert_eq!(audit["local_sha"], "sha-parked");
        let branch_allocations: i64 = c
            .query_row(
                "SELECT COUNT(*) FROM task_branches WHERE task_id=?1",
                params![id],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(
            branch_allocations, 0,
            "pr-closed retry must clear the stale branch allocation"
        );
        let event_count: i64 = c
            .query_row(
                "SELECT COUNT(*) FROM events
                 WHERE kind='task_publication_abandoned' AND subject=?1",
                params![lease_target(id)],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(
            event_count, 1,
            "pr-closed retry must emit one task_publication_abandoned event"
        );
    }

    /// Task #186: a park recorded without `PublicationFailureKind::PrClosed`
    /// must never discard a pr-backed publication intent, even when the reason
    /// string mentions the PR. Guards the merged-PR case (daemon parks with
    /// "already merged" but no kind ref) and every non-closed publication
    /// failure that carries a pinned PR.
    #[test]
    fn retry_parked_publication_without_kind_keeps_pr_backed_intent() {
        let (_d, mut c) = open_tmp();
        for (title, reason) in [
            (
                "merged pr masquerading as closed",
                "daemon-owned publication failed: PR #900 is already merged; delivery evidence — investigate manually",
            ),
            (
                "generic remote rejection",
                "daemon-owned publication failed: PR #900 head moved outside publication lease",
            ),
        ] {
            let id = create(
                &mut c, "owner", title, None, 0, None, None, None, None, 1000,
            )
            .unwrap();
            let intent = serde_json::json!({
                "daemon_publication": {
                    "branch": "daemon/keep-me",
                    "local_sha": "sha-keep",
                    "pr": 900,
                    "stage": "intent",
                    "expected_remote_sha": "sha-remote",
                },
            });
            update_refs_daemon(&mut c, id, &intent.to_string(), 1001).unwrap();
            c.execute(
                "UPDATE tasks
                 SET status='rework', assignee='FirstWorker', author='FirstWorker',
                     rework_round=1
                 WHERE id=?1",
                params![id],
            )
            .unwrap();
            // Park with `Other` — the reason string alone (even one that names
            // the PR as merged) MUST NOT trigger the pr-closed retry path.
            park_publication_failure(
                &mut c,
                id,
                reason,
                "rework",
                PublicationFailureKind::Other,
                1004,
            )
            .unwrap()
            .expect("park must succeed");
            let parked_refs: serde_json::Value = c
                .query_row(
                    "SELECT refs FROM tasks WHERE id=?1",
                    params![id],
                    |r| r.get::<_, String>(0),
                )
                .map(|s| serde_json::from_str(&s).unwrap())
                .unwrap();
            assert!(
                parked_refs.get(PUBLICATION_FAILURE_KIND_REF).is_none(),
                "park with Other kind must not set the failure-kind marker: {parked_refs}"
            );

            let retried = retry_parked(&mut c, id, "operator", true, 1005)
                .unwrap()
                .expect("parked task must retry");
            let refs: serde_json::Value =
                serde_json::from_str(retried.refs.as_deref().unwrap_or("{}")).unwrap();
            assert_eq!(
                refs["daemon_publication"]["pr"], 900,
                "non-pr-closed retry must preserve the pinned intent ({title}): {refs}"
            );
            assert!(
                refs.get(ABANDONED_PUBLICATION_REF).is_none(),
                "non-pr-closed retry must not write an audit ref ({title}): {refs}"
            );
        }
    }

    /// Task #186 (R2 blocker #1): a task originally created with
    /// `--continue-pr=752` whose daemon publication parks with
    /// `PublicationFailureKind::PrClosed` (pinned PR is closed unmerged) must
    /// atomically retire `tasks.continue_pr` in the same retry transaction.
    /// Without this, the next dispatch resolves the same closed PR via
    /// `spawn_worker`'s continuation branch and re-parks — the observed
    /// Task #182 unrecoverable loop. Retirement is recorded on the
    /// `abandoned_publication` audit ref so the orphaned continuation
    /// authority stays traceable.
    #[test]
    fn retry_parked_pr_closed_retires_matching_continue_pr() {
        let (_d, mut c) = open_tmp();
        let id = create_with_continue_pr(
            &mut c,
            "owner",
            "pr-closed retry with continuation",
            None,
            0,
            None,
            None,
            None,
            None,
            Some(752),
            1000,
        )
        .unwrap();
        let intent = serde_json::json!({
            "daemon_publication": {
                "branch": "daemon/pr-closed-cont-t182",
                "local_sha": "sha-parked",
                "pr": 752,
                "stage": "intent",
                "expected_remote_sha": "sha-remote",
            },
        });
        update_refs_daemon(&mut c, id, &intent.to_string(), 1001).unwrap();
        c.execute(
            "UPDATE tasks
             SET status='working', assignee='FirstWorker', author='FirstWorker'
             WHERE id=?1",
            params![id],
        )
        .unwrap();
        park_publication_failure(
            &mut c,
            id,
            "daemon-owned publication failed: PR #752 is closed (unmerged)",
            "open",
            PublicationFailureKind::PrClosed,
            1004,
        )
        .unwrap()
        .expect("park must succeed");
        // The park does not touch continue_pr — it is retirement at retry
        // time that atomically retires the dead continuation authority.
        let continue_pr_at_park: Option<i64> = c
            .query_row(
                "SELECT continue_pr FROM tasks WHERE id=?1",
                params![id],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(continue_pr_at_park, Some(752));

        let retried = retry_parked(&mut c, id, "operator", true, 1005)
            .unwrap()
            .expect("parked task must retry");
        assert_eq!(retried.status, "open");
        assert_eq!(
            retried.continue_pr, None,
            "pr-closed retry must retire the matching continue_pr so \
             spawn_worker cannot re-resolve the dead PR"
        );
        // Persisted row matches the returned Task, guarding against a
        // return-value drift regression.
        let stored_continue_pr: Option<i64> = c
            .query_row(
                "SELECT continue_pr FROM tasks WHERE id=?1",
                params![id],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(stored_continue_pr, None);
        let refs: serde_json::Value =
            serde_json::from_str(retried.refs.as_deref().unwrap_or("{}")).unwrap();
        let audit = refs
            .get(ABANDONED_PUBLICATION_REF)
            .expect("pr-closed retry must record an abandoned_publication audit ref");
        assert_eq!(audit["pr"], 752);
        assert_eq!(
            audit["continue_pr"], 752,
            "audit ref must preserve the retired continuation authority: {audit}"
        );
    }

    /// Task #186 (R2 blocker #1): a pr-closed retry whose `tasks.continue_pr`
    /// points at a DIFFERENT PR must not retire it. The abandonment record
    /// only names the dead PR; unrelated continuation authority is preserved
    /// exactly.
    #[test]
    fn retry_parked_pr_closed_preserves_unrelated_continue_pr() {
        let (_d, mut c) = open_tmp();
        let id = create_with_continue_pr(
            &mut c,
            "owner",
            "pr-closed retry with unrelated continuation",
            None,
            0,
            None,
            None,
            None,
            None,
            Some(999),
            1000,
        )
        .unwrap();
        let intent = serde_json::json!({
            "daemon_publication": {
                "branch": "daemon/pr-closed-other",
                "local_sha": "sha-parked",
                "pr": 752,
                "stage": "intent",
                "expected_remote_sha": "sha-remote",
            },
        });
        update_refs_daemon(&mut c, id, &intent.to_string(), 1001).unwrap();
        park_publication_failure(
            &mut c,
            id,
            "daemon-owned publication failed: PR #752 is closed (unmerged)",
            "open",
            PublicationFailureKind::PrClosed,
            1004,
        )
        .unwrap()
        .expect("park must succeed");

        let retried = retry_parked(&mut c, id, "operator", true, 1005)
            .unwrap()
            .expect("parked task must retry");
        assert_eq!(
            retried.continue_pr,
            Some(999),
            "pr-closed retry must preserve continue_pr that names a different PR"
        );
        let refs: serde_json::Value =
            serde_json::from_str(retried.refs.as_deref().unwrap_or("{}")).unwrap();
        let audit = refs.get(ABANDONED_PUBLICATION_REF).unwrap();
        assert!(
            audit.get("continue_pr").is_none(),
            "audit ref must not name an untouched continuation authority: {audit}"
        );
    }

    /// Task #186 (R2 blocker #2): a publication parked with
    /// `PublicationFailureKind::PrMerged` is delivery evidence and stays
    /// terminal. `retry_parked` returns `Ok(None)`, the task remains
    /// `status='failed'`, and no restore side effects fire (no branch
    /// deallocation, no `runner_continuation` mutation, no events).
    #[test]
    fn retry_parked_pr_merged_kind_stays_terminal() {
        let (_d, mut c) = open_tmp();
        let id = create(
            &mut c,
            "owner",
            "pr-merged terminal retry",
            None,
            0,
            None,
            None,
            None,
            None,
            1000,
        )
        .unwrap();
        let intent = serde_json::json!({
            "daemon_publication": {
                "branch": "daemon/pr-merged-t99",
                "local_sha": "sha-parked",
                "pr": 900,
                "stage": "intent",
                "expected_remote_sha": "sha-remote",
            },
            "runner_continuation": {"provider": "codex", "id": "final-turn"},
        });
        update_refs_daemon(&mut c, id, &intent.to_string(), 1001).unwrap();
        c.execute(
            "UPDATE tasks
             SET status='in-review', assignee='FirstWorker', author='FirstWorker'
             WHERE id=?1",
            params![id],
        )
        .unwrap();
        c.execute(
            "INSERT INTO task_branches(task_id,branch,worktree,allocated_by,allocated_at)
             VALUES (?1,?2,?3,'FirstWorker',1001)",
            params![id, "daemon/pr-merged-t99", "/tmp/pr-merged-t99"],
        )
        .unwrap();
        park_publication_failure(
            &mut c,
            id,
            "daemon-owned publication failed: PR #900 is already merged; delivery evidence — investigate manually",
            "in-review",
            PublicationFailureKind::PrMerged,
            1004,
        )
        .unwrap()
        .expect("park must succeed");
        let parked_refs: serde_json::Value = c
            .query_row("SELECT refs FROM tasks WHERE id=?1", params![id], |r| {
                r.get::<_, String>(0)
            })
            .map(|s| serde_json::from_str(&s).unwrap())
            .unwrap();
        assert_eq!(
            parked_refs[PUBLICATION_FAILURE_KIND_REF], "pr-merged",
            "park must record the terminal pr-merged classification: {parked_refs}"
        );

        let outcome = retry_parked(&mut c, id, "operator", true, 1005).unwrap();
        assert!(
            outcome.is_none(),
            "pr-merged park is delivery evidence — retry must not restore: {outcome:?}"
        );

        let (status, refs): (String, String) = c
            .query_row(
                "SELECT status, refs FROM tasks WHERE id=?1",
                params![id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!(
            status, "failed",
            "pr-merged park must stay failed after a rejected retry"
        );
        let refs_json: serde_json::Value = serde_json::from_str(&refs).unwrap();
        assert_eq!(
            refs_json[PUBLICATION_FAILURE_KIND_REF], "pr-merged",
            "pr-merged marker must survive a rejected retry: {refs_json}"
        );
        assert!(
            refs_json.get("daemon_publication").is_some(),
            "pr-merged park must retain the intent for auditing: {refs_json}"
        );
        assert!(
            refs_json.get(ABANDONED_PUBLICATION_REF).is_none(),
            "pr-merged rejected retry must not write an abandonment audit: {refs_json}"
        );
        let branch_allocations: i64 = c
            .query_row(
                "SELECT COUNT(*) FROM task_branches WHERE task_id=?1",
                params![id],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(
            branch_allocations, 1,
            "pr-merged rejected retry must not deallocate the branch"
        );
        let event_count: i64 = c
            .query_row(
                "SELECT COUNT(*) FROM events
                 WHERE kind IN ('task_retry','task_publication_abandoned')
                   AND subject=?1",
                params![lease_target(id)],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(
            event_count, 0,
            "pr-merged rejected retry must not emit retry or abandonment events"
        );
    }

    /// Task #473 R4 defense: `retry_parked`'s policy branch keeps
    /// `status='failed'` (a policy retry is a reclassification request),
    /// so a stale `daemon_parked_unsatisfiable=true` from any prior path
    /// would persist across the retry and keep a false unsatisfiable row
    /// in status BLOCKED. The policy branch must strip the marker.
    #[test]
    fn size_policy_table_agrees_between_rust_and_sql() {
        let (_dir, conn) = open_tmp();
        let size_sql = format!("SELECT {SIZE_DISPATCH_POLICY_SQL} FROM (SELECT ?1 AS refs)");
        let direct_sql = format!(
            "SELECT {DIRECT_DISPATCH_CLAUSE} FROM (
                SELECT ?1 AS refs, 0 AS review_only, NULL AS continue_pr, 0 AS terminal_leaf
             )"
        );
        let started_sql = format!(
            "SELECT {STARTED_TASK_DISPATCH_CLAUSE} FROM (
                SELECT ?1 AS refs, 0 AS review_only, NULL AS continue_pr,
                       0 AS terminal_leaf, 'rework' AS status
             )"
        );
        for size in ["S", "M", "L", "XL"] {
            for cx_est in 1..=5 {
                for has_risk_flags in [false, true] {
                    let expected = matches!(size, "S" | "M")
                        || (size == "L" && cx_est <= 4 && !(cx_est == 4 && has_risk_flags));
                    assert_eq!(
                        size_is_dispatchable(size, cx_est, has_risk_flags),
                        expected,
                        "rust policy for {size}/{cx_est}/flags={has_risk_flags}"
                    );
                    let flags = if has_risk_flags {
                        r#"[{"flag":"many_consumers","evidence":"Several consumers change together."}]"#
                    } else {
                        "[]"
                    };
                    let refs = format!(
                        r#"{{"cx_est":{cx_est},"cx_size":"{size}","cx_ready":true,"cx_not_ready_reason":null,"cx_risk_flags":{flags}}}"#
                    );
                    let size_sql_verdict: bool = conn
                        .query_row(&size_sql, params![refs], |row| row.get(0))
                        .unwrap();
                    assert_eq!(
                        size_sql_verdict, expected,
                        "sql policy for {size}/{cx_est}/flags={has_risk_flags}"
                    );
                    let direct_sql_verdict: bool = conn
                        .query_row(&direct_sql, params![refs], |row| row.get(0))
                        .unwrap();
                    assert_eq!(
                        classification_is_dispatchable(&Some(refs.clone()), false, None, false),
                        direct_sql_verdict,
                        "root dispatch policy for {size}/{cx_est}/flags={has_risk_flags}"
                    );
                    let started_sql_verdict: bool = conn
                        .query_row(&started_sql, params![refs], |row| row.get(0))
                        .unwrap();
                    assert_eq!(
                        classification_is_dispatchable_for_status(
                            &Some(refs.clone()),
                            false,
                            None,
                            false,
                            "rework",
                        ),
                        started_sql_verdict,
                        "started dispatch policy for {size}/{cx_est}/flags={has_risk_flags}"
                    );
                    // Review-only and continuation work stay eligible at every size.
                    assert!(classification_is_dispatchable(
                        &Some(refs.clone()),
                        true,
                        None,
                        false,
                    ));
                    assert!(classification_is_dispatchable(
                        &Some(refs.clone()),
                        false,
                        Some(9),
                        false
                    ));
                    assert_eq!(
                        classification_is_dispatchable(&Some(refs.clone()), false, None, true,),
                        size != "XL",
                        "terminal leaf policy for {size}/{cx_est}/flags={has_risk_flags}"
                    );
                }
            }
        }
        let missing_flags =
            r#"{"cx_est":4,"cx_size":"L","cx_ready":true,"cx_not_ready_reason":null}"#;
        assert!(conn
            .query_row(&size_sql, params![missing_flags], |row| row
                .get::<_, bool>(0))
            .unwrap());
        assert!(DIRECT_DISPATCH_CLAUSE.contains(SIZE_DISPATCH_POLICY_SQL));
    }

    #[test]
    fn branch_sync_ref_task_is_dispatchable_like_review_only_and_continue_pr() {
        // A conflict judgment task carries `refs.branch_sync=<id>` and, once
        // classified, must dispatch directly at every size — exactly matching
        // the existing review-only and continue-pr skip semantics.
        let (_dir, conn) = open_tmp();
        let direct_sql = format!(
            "SELECT {DIRECT_DISPATCH_CLAUSE} FROM (
                SELECT ?1 AS refs, 0 AS review_only, NULL AS continue_pr, 0 AS terminal_leaf
             )"
        );
        for size in ["S", "M", "L", "XL"] {
            for cx_est in 1..=5 {
                let refs = format!(
                    r#"{{"branch_sync":42,"cx_est":{cx_est},"cx_size":"{size}","cx_ready":true,"cx_not_ready_reason":null,"cx_risk_flags":[]}}"#
                );
                assert!(
                    classification_is_dispatchable(&Some(refs.clone()), false, None, false),
                    "branch_sync ref must dispatch at {size}/{cx_est}"
                );
                let direct_sql_verdict: bool = conn
                    .query_row(&direct_sql, params![refs.clone()], |row| row.get(0))
                    .unwrap();
                assert!(
                    direct_sql_verdict,
                    "SQL dispatch clause must accept branch_sync ref at {size}/{cx_est}"
                );

                let without_ref = format!(
                    r#"{{"cx_est":{cx_est},"cx_size":"{size}","cx_ready":true,"cx_not_ready_reason":null,"cx_risk_flags":[]}}"#
                );
                let sql_without: bool = conn
                    .query_row(&direct_sql, params![without_ref.clone()], |row| row.get(0))
                    .unwrap();
                let rust_without =
                    classification_is_dispatchable(&Some(without_ref), false, None, false);
                assert_eq!(
                    sql_without, rust_without,
                    "reference behavior for {size}/{cx_est} without branch_sync ref must match"
                );
            }
        }
        assert!(refs_have_branch_sync_ref(Some(r#"{"branch_sync":1}"#)));
        assert!(!refs_have_branch_sync_ref(Some(r#"{"other":1}"#)));
        assert!(!refs_have_branch_sync_ref(Some(r#"{"branch_sync":null}"#)));
        assert!(!refs_have_branch_sync_ref(None));
    }

    #[test]
    fn task_detail_json_surfaces_terminal_leaf() {
        let (_dir, mut conn) = open_tmp();
        let id = create(
            &mut conn,
            "owner",
            "terminal child",
            None,
            0,
            None,
            None,
            None,
            None,
            1,
        )
        .unwrap();
        conn.execute("UPDATE tasks SET terminal_leaf=1 WHERE id=?1", [id])
            .unwrap();

        let detail = get_with_notes(&conn, id).unwrap().unwrap();
        let json = serde_json::to_value(detail).unwrap();
        assert_eq!(json["terminal_leaf"], true);
    }

    #[test]
    fn retry_parked_policy_branch_clears_unsatisfiable_marker() {
        let (_d, mut c) = open_tmp();
        let id = create(
            &mut c,
            "boss",
            "policy-parked",
            None,
            0,
            None,
            None,
            None,
            None,
            1000,
        )
        .unwrap();
        c.execute(
            r#"UPDATE tasks SET status='failed', refs=json_object(
                 'daemon_parked', json('true'),
                 'daemon_parked_reason', 'classifier declined',
                 'daemon_resume_status', 'open',
                 'classifier_policy_parked', json('true'),
                 'daemon_parked_unsatisfiable', json('true'),
                 'cx_est', 3,
                 'cx_risk_flags', json('[{"flag":"public_contract","evidence":"The task changes CLI JSON output."}]')
             ) WHERE id=?1"#,
            params![id],
        )
        .unwrap();
        let restored = retry_parked(&mut c, id, "operator", true, 1001)
            .unwrap()
            .expect("policy retry succeeds");
        assert_eq!(restored.status, "failed");
        let refs: serde_json::Value =
            serde_json::from_str(restored.refs.as_deref().unwrap()).unwrap();
        assert!(
            refs.get(PARKED_UNSATISFIABLE_REF).is_none(),
            "policy retry must strip the stale unsatisfiable marker: {refs}"
        );
        assert_eq!(refs[CLASSIFIER_POLICY_PARKED_REF], true);
        assert!(refs.get("cx_est").is_none());
        assert!(refs.get("cx_risk_flags").is_none());
    }

    /// Task #473 review blocker: `set_parked_refs` is the shared builder for
    /// every generic park path. It must NOT carry forward a stale
    /// `daemon_parked_unsatisfiable=true` from a prior park — only the
    /// dependency-sweep path is authorized to set that marker.
    #[test]
    fn generic_park_clears_stale_daemon_parked_unsatisfiable_marker() {
        let stale = r#"{"daemon_parked_unsatisfiable": true, "some": "context"}"#;
        let out = set_parked_refs(Some(stale), "generic failure", "rework", None).unwrap();
        let parsed: serde_json::Value = serde_json::from_str(&out).unwrap();
        assert!(
            parsed.get(PARKED_UNSATISFIABLE_REF).is_none(),
            "generic park must clear stale unsatisfiable marker: {parsed}"
        );
        assert_eq!(parsed[PARKED_REF], true);
        assert_eq!(parsed[PARKED_REASON_REF], "generic failure");
        assert_eq!(parsed[PARKED_RESUME_STATUS_REF], "rework");
        assert_eq!(parsed["some"], "context");
    }

    /// Task #473 R6 blocker 1: convergence must run at the cancellation
    /// transition, not later. `converge_parked_dependents_of_cancelled`
    /// upgrades the durable refs of every non-policy parked dependent of a
    /// just-cancelled task. Any subsequent status read sees the upgrade
    /// without waiting for another mutation to trigger a sweep.
    #[test]
    fn converge_parked_dependents_of_cancelled_upgrades_stale_park() {
        let (_d, mut c) = open_tmp();
        let dep = create(&mut c, "boss", "dep", None, 0, None, None, None, None, 1000).unwrap();
        let child = create(
            &mut c,
            "boss",
            "dependent",
            None,
            0,
            None,
            None,
            Some(&format!("[{dep}]")),
            None,
            1000,
        )
        .unwrap();
        // Recoverable park (dep is failed) — matches the primary cascade shape.
        c.execute(
            "UPDATE tasks SET status='failed', refs=json_object(
                 'daemon_parked', json('true'),
                 'daemon_parked_reason', 'dependency #' || ?2 || ' is terminal-not-done',
                 'daemon_parked_unsatisfiable', json('false'),
                 'daemon_resume_status', 'open'
             ) WHERE id=?1",
            params![child, dep],
        )
        .unwrap();
        // Now cancel the dep and run convergence in the same transaction.
        c.execute(
            "UPDATE tasks SET status='cancelled' WHERE id=?1",
            params![dep],
        )
        .unwrap();
        let n = converge_parked_dependents_of_cancelled(&c, dep, 2000).unwrap();
        assert_eq!(n, 1);
        let refs: serde_json::Value =
            serde_json::from_str(get(&c, child).unwrap().unwrap().refs.as_deref().unwrap())
                .unwrap();
        assert_eq!(refs["daemon_parked_unsatisfiable"], true);
        assert_eq!(
            refs["daemon_parked_reason"],
            format!("dependency #{dep} is cancelled — unsatisfiable")
        );
        // Idempotent: a second call finds nothing.
        assert_eq!(
            converge_parked_dependents_of_cancelled(&c, dep, 2001).unwrap(),
            0
        );
    }

    /// Task #473 R6: convergence must NOT overwrite the "classifier
    /// declined" reason of a policy park. Refs stay owned by the classifier
    /// path; `stats::blocked_tasks` surfaces the row via live dep-graph
    /// inference so the disposition signal is still present.
    #[test]
    fn converge_parked_dependents_of_cancelled_skips_policy_park() {
        let (_d, mut c) = open_tmp();
        let dep = create(&mut c, "boss", "dep", None, 0, None, None, None, None, 1000).unwrap();
        let policy_park = create(
            &mut c,
            "boss",
            "policy-parked",
            None,
            0,
            None,
            None,
            Some(&format!("[{dep}]")),
            None,
            1000,
        )
        .unwrap();
        c.execute(
            "UPDATE tasks SET status='failed', refs=json_object(
                 'daemon_parked', json('true'),
                 'daemon_parked_reason', 'classifier declined',
                 'daemon_resume_status', 'open',
                 'classifier_policy_parked', json('true')
             ) WHERE id=?1",
            params![policy_park],
        )
        .unwrap();
        c.execute(
            "UPDATE tasks SET status='cancelled' WHERE id=?1",
            params![dep],
        )
        .unwrap();
        assert_eq!(
            converge_parked_dependents_of_cancelled(&c, dep, 2000).unwrap(),
            0
        );
        let refs: serde_json::Value = serde_json::from_str(
            get(&c, policy_park)
                .unwrap()
                .unwrap()
                .refs
                .as_deref()
                .unwrap(),
        )
        .unwrap();
        assert!(refs.get("daemon_parked_unsatisfiable").is_none());
        assert_eq!(refs["daemon_parked_reason"], "classifier declined");
    }

    /// Task #473 R7 blocker 3: the cancellation convergence hook must
    /// only fire when the cancel UPDATE actually applied. A combined
    /// status=cancelled + depends_on edit on a `failed` daemon-parked
    /// task has the cancel UPDATE affect zero rows (WHERE clause excludes
    /// failed) but the guarded depends_on branch may still succeed. The
    /// hook keying off `fields.status == Some("cancelled")` alone would
    /// falsely relabel the task's dependents as unsatisfiable even
    /// though the task itself is not cancelled.
    #[test]
    fn cancel_hook_gated_on_actual_transition_not_requested_status() {
        let (_d, mut c) = open_tmp();
        let dep = create(&mut c, "boss", "dep", None, 0, None, None, None, None, 1000).unwrap();
        let dependent = create(
            &mut c,
            "boss",
            "dependent",
            None,
            0,
            None,
            None,
            Some(&format!("[{dep}]")),
            None,
            1000,
        )
        .unwrap();
        // Park dependent recoverably on `dep`.
        c.execute(
            "UPDATE tasks SET status='failed', refs=json_object(
                 'daemon_parked', json('true'),
                 'daemon_parked_reason', 'dependency #' || ?2 || ' is terminal-not-done',
                 'daemon_parked_unsatisfiable', json('false'),
                 'daemon_resume_status', 'open'
             ) WHERE id=?1",
            params![dependent, dep],
        )
        .unwrap();
        // `dep` is itself failed + daemon-parked (guarded depends_on edit
        // path allows edits here).
        c.execute(
            "UPDATE tasks SET status='failed', refs=json_object(
                 'daemon_parked', json('true'),
                 'daemon_parked_reason', 'some failure',
                 'daemon_resume_status', 'open'
             ) WHERE id=?1",
            params![dep],
        )
        .unwrap();
        // Combined edit: requested status='cancelled' + depends_on edit.
        // The cancel UPDATE affects zero rows (dep is failed); the
        // depends_on UPDATE fires under the guarded failed+parked branch.
        let _ = update(
            &mut c,
            "boss",
            dep,
            &TaskUpdate {
                status: Some("cancelled"),
                depends_on: Some("[]"),
                expected_revision: Some(1),
                ..Default::default()
            },
            1002,
        );
        // dep must NOT have moved to cancelled.
        let dep_status: String = c
            .query_row("SELECT status FROM tasks WHERE id=?1", params![dep], |r| {
                r.get(0)
            })
            .unwrap();
        assert_eq!(dep_status, "failed");
        // Dependent's park refs must NOT have been relabeled.
        let refs: serde_json::Value = serde_json::from_str(
            get(&c, dependent)
                .unwrap()
                .unwrap()
                .refs
                .as_deref()
                .unwrap(),
        )
        .unwrap();
        assert_eq!(refs["daemon_parked_unsatisfiable"], false);
        assert!(
            refs["daemon_parked_reason"]
                .as_str()
                .unwrap()
                .contains("terminal-not-done"),
            "unexpected reason: {}",
            refs["daemon_parked_reason"]
        );
    }

    /// Task #473 final blockers: cancellation examines a raw-ID page rather
    /// than scanning to `LIMIT` matches, and ordinary write-side sweeping
    /// durably converges dependents beyond that page without a second helper
    /// or cancellation call.
    #[test]
    fn cancelled_dependency_reconciliation_is_bounded_and_continues_in_production() {
        let (_d, mut c) = open_tmp();
        // Retained no-match history precedes both the dependency and its
        // dependents. A post-filter LIMIT would scan all of this during the
        // cancellation transaction; the cursor page examines exactly the
        // first CONVERGE_LIMIT primary-key rows instead.
        for i in 0..(CONVERGE_LIMIT * 2) {
            create(
                &mut c,
                "boss",
                &format!("history-{i}"),
                None,
                0,
                None,
                None,
                None,
                None,
                1000,
            )
            .unwrap();
        }
        let dep = create(&mut c, "boss", "dep", None, 0, None, None, None, None, 1000).unwrap();
        let extra = CONVERGE_LIMIT + 5;
        let mut ids = Vec::new();
        for i in 0..extra {
            let id = create(
                &mut c,
                "boss",
                &format!("d{i}"),
                None,
                0,
                None,
                None,
                Some(&format!("[{dep}]")),
                None,
                1000,
            )
            .unwrap();
            c.execute(
                "UPDATE tasks SET status='failed', refs=json_object(
                     'daemon_parked', json('true'),
                     'daemon_parked_reason', 'dependency #' || ?2 || ' is terminal-not-done',
                     'daemon_parked_unsatisfiable', json('false'),
                     'daemon_resume_status', 'open'
                 ) WHERE id=?1",
                params![id, dep],
            )
            .unwrap();
            ids.push(id);
        }
        update(
            &mut c,
            "boss",
            dep,
            &TaskUpdate {
                status: Some("cancelled"),
                expected_revision: Some(1),
                ..Default::default()
            },
            2000,
        )
        .unwrap();
        let cursor: i64 = c
            .query_row(
                "SELECT task_cursor FROM cancelled_dependency_reconciliation
                 WHERE cancelled_task_id=?1",
                [dep],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(cursor, CONVERGE_LIMIT as i64);
        assert!(ids.iter().all(|id| {
            let refs: serde_json::Value =
                serde_json::from_str(get(&c, *id).unwrap().unwrap().refs.as_deref().unwrap())
                    .unwrap();
            refs["daemon_parked_unsatisfiable"] == false
        }));

        // `create` is a normal mutation and therefore invokes
        // sweep_on_write. Repeated production writes drain the durable
        // cursor through history and then through every dependent page.
        for i in 0..4 {
            create(
                &mut c,
                "boss",
                &format!("sweep-trigger-{i}"),
                None,
                0,
                None,
                None,
                None,
                None,
                2001 + i as i64,
            )
            .unwrap();
        }
        let queued: i64 = c
            .query_row(
                "SELECT COUNT(*) FROM cancelled_dependency_reconciliation
                 WHERE cancelled_task_id=?1",
                [dep],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(queued, 0, "production sweeps must drain the queue");
        let remaining: i64 = c
            .query_row(
                "SELECT COUNT(*) FROM tasks
                 WHERE status='failed' AND json_valid(refs)
                   AND json_extract(refs,'$.daemon_parked')=1
                   AND COALESCE(json_extract(refs,'$.daemon_parked_unsatisfiable'),0)!=1
                   AND EXISTS(SELECT 1 FROM json_each(depends_on) j WHERE j.value=?1)",
                params![dep],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(remaining, 0);

        let plan: Vec<String> = c
            .prepare(
                "EXPLAIN QUERY PLAN
                 SELECT id, status, depends_on, refs FROM tasks
                 WHERE id > ?1 ORDER BY id LIMIT ?2",
            )
            .unwrap()
            .query_map(params![0, CONVERGE_LIMIT as i64], |row| row.get(3))
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap();
        assert!(
            plan.iter()
                .any(|detail| detail.contains("INTEGER PRIMARY KEY (rowid>?)")),
            "cursor page must use the task primary key: {plan:?}"
        );
    }

    #[test]
    fn cancelled_dep_ids_lists_only_cancelled_deps() {
        let (_d, mut c) = open_tmp();
        let a = create(&mut c, "boss", "a", None, 0, None, None, None, None, 1).unwrap();
        let b = create(&mut c, "boss", "b", None, 0, None, None, None, None, 1).unwrap();
        let d = create(&mut c, "boss", "d", None, 0, None, None, None, None, 1).unwrap();
        let dependent = create(
            &mut c,
            "boss",
            "dependent",
            None,
            0,
            None,
            None,
            Some(&format!("[{a},{b},{d}]")),
            None,
            1,
        )
        .unwrap();
        c.execute(
            "UPDATE tasks SET status='cancelled' WHERE id=?1",
            params![a],
        )
        .unwrap();
        c.execute("UPDATE tasks SET status='failed' WHERE id=?1", params![b])
            .unwrap();
        c.execute("UPDATE tasks SET status='done' WHERE id=?1", params![d])
            .unwrap();
        let ids = cancelled_dep_ids(&c, dependent).unwrap();
        assert_eq!(ids, vec![a]);
    }

    // ── target_branch ────────────────────────────────────────────────────────

    #[test]
    fn created_task_has_null_target_branch() {
        let (_dir, mut conn) = open_tmp();
        let id = create(&mut conn, "a", "t", None, 0, None, None, None, None, 1).unwrap();
        let task = get(&conn, id).unwrap().unwrap();
        assert!(task.target_branch.is_none());
    }

    #[test]
    fn target_branch_validation_rejects_control_nul_and_oversized_inputs() {
        for branch in ["main\0next", "main\u{1f}next", "@"] {
            assert!(
                validate_target_branch(branch).is_err(),
                "must reject {branch:?}"
            );
        }
        assert!(validate_target_branch(&"a".repeat(MAX_TARGET_BRANCH_BYTES + 1)).is_err());
    }

    /// E11: every accept/reject class keeps its result and message now that
    /// git runs under the local profile from the process empty directory.
    #[test]
    fn target_branch_validation_matrix_is_unchanged_under_the_local_profile() {
        let max = "a".repeat(MAX_TARGET_BRANCH_BYTES);
        for branch in [
            "main",
            "develop",
            "feature/x-1",
            "release/2026.12",
            max.as_str(),
        ] {
            validate_target_branch(branch).unwrap_or_else(|e| panic!("{branch:?}: {e}"));
        }
        let too_long = "a".repeat(MAX_TARGET_BRANCH_BYTES + 1);
        for (branch, message) in [
            ("", "must not be empty"),
            (too_long.as_str(), "at most"),
            ("-main", "option-like"),
            ("--branch", "option-like"),
            ("@", "without control characters"),
            ("main\nnext", "without control characters"),
            ("main\0next", "without control characters"),
            ("refs/heads/main", "remote-qualified"),
            ("remotes/origin/main", "remote-qualified"),
            ("origin/main", "remote-qualified"),
            ("upstream/main", "remote-qualified"),
            ("a..b", "invalid --base-branch"),
            ("main.lock", "invalid --base-branch"),
            ("bad name", "invalid --base-branch"),
            ("trailing/", "invalid --base-branch"),
            ("x~1", "invalid --base-branch"),
            ("@{-1}", "invalid --base-branch"),
            ("HEAD", "invalid --base-branch"),
        ] {
            match validate_target_branch(branch) {
                Err(QuorumError::Usage(error)) => {
                    assert!(error.contains(message), "{branch:?}: {error}")
                }
                other => panic!("{branch:?} must be a usage error, got {other:?}"),
            }
        }
        let empty = crate::git::process_empty_dir().unwrap();
        assert!(std::fs::symlink_metadata(empty.git_dir()).is_err());
    }

    #[test]
    fn create_with_target_branch_persists_it_atomically() {
        let (_dir, mut conn) = open_tmp();
        let id = create_with_continue_pr_and_target_branch(
            &mut conn,
            "a",
            "t",
            None,
            0,
            None,
            None,
            None,
            None,
            None,
            Some("develop"),
            1,
        )
        .unwrap();
        assert!(!resolve_target_branch(&mut conn, id, "main", 2).unwrap());
        assert_eq!(
            get(&conn, id).unwrap().unwrap().target_branch.as_deref(),
            Some("develop")
        );
    }

    #[test]
    fn resolve_target_branch_sets_once() {
        let (_dir, mut conn) = open_tmp();
        let id = create(&mut conn, "a", "t", None, 0, None, None, None, None, 1).unwrap();
        assert!(resolve_target_branch(&mut conn, id, "main", 2).unwrap());
        let task = get(&conn, id).unwrap().unwrap();
        assert_eq!(task.target_branch.as_deref(), Some("main"));
        assert_eq!(task.updated_at, 2);
    }

    #[test]
    fn resolve_target_branch_immutable_once_populated() {
        let (_dir, mut conn) = open_tmp();
        let id = create(&mut conn, "a", "t", None, 0, None, None, None, None, 1).unwrap();
        assert!(resolve_target_branch(&mut conn, id, "main", 2).unwrap());
        assert!(!resolve_target_branch(&mut conn, id, "develop", 3).unwrap());
        let task = get(&conn, id).unwrap().unwrap();
        assert_eq!(task.target_branch.as_deref(), Some("main"));
        assert_eq!(task.updated_at, 2);
    }

    #[test]
    fn resolve_target_branch_missing_task() {
        let (_dir, mut conn) = open_tmp();
        assert!(!resolve_target_branch(&mut conn, 999, "main", 1).unwrap());
    }

    #[test]
    fn target_branch_survives_lifecycle() {
        let (_dir, mut conn) = open_tmp();
        let id = create(&mut conn, "a", "t", None, 0, None, None, None, None, 1).unwrap();
        assert!(resolve_target_branch(&mut conn, id, "develop", 2).unwrap());
        claim(&mut conn, "w", Some(id), &[], TTL, 3).unwrap();
        let task = get(&conn, id).unwrap().unwrap();
        assert_eq!(task.target_branch.as_deref(), Some("develop"));
        assert_eq!(task.status, "working");
    }

    #[test]
    fn target_branch_in_brief() {
        let (_dir, mut conn) = open_tmp();
        let id = create(&mut conn, "a", "t", None, 0, None, None, None, None, 1).unwrap();
        assert!(resolve_target_branch(&mut conn, id, "main", 2).unwrap());
        let task = get(&conn, id).unwrap().unwrap();
        let brief = TaskBrief::from(&task);
        assert_eq!(brief.target_branch.as_deref(), Some("main"));
    }

    #[test]
    fn stamp_rework_cap_sets_once_and_defaults_before() {
        let (_dir, mut conn) = open_tmp();
        let id = create(&mut conn, "a", "t", None, 0, None, None, None, None, 1).unwrap();
        // Unstamped: NULL column, effective cap is the compiled default.
        let task = get(&conn, id).unwrap().unwrap();
        assert_eq!(task.rework_cap, None);
        assert_eq!(task.effective_rework_cap(), crate::lifecycle::REWORK_CAP);

        assert!(stamp_rework_cap(&mut conn, id, 10, 2).unwrap());
        let task = get(&conn, id).unwrap().unwrap();
        assert_eq!(task.rework_cap, Some(10));
        assert_eq!(task.effective_rework_cap(), 10);
        assert_eq!(task.updated_at, 2);
    }

    #[test]
    fn stamp_rework_cap_immutable_once_populated() {
        let (_dir, mut conn) = open_tmp();
        let id = create(&mut conn, "a", "t", None, 0, None, None, None, None, 1).unwrap();
        assert!(stamp_rework_cap(&mut conn, id, 10, 2).unwrap());
        // A second stamp is a no-op: the cap is frozen at first adoption.
        assert!(!stamp_rework_cap(&mut conn, id, 12, 3).unwrap());
        let task = get(&conn, id).unwrap().unwrap();
        assert_eq!(task.rework_cap, Some(10));
        assert_eq!(task.updated_at, 2);
    }

    #[test]
    fn stamp_rework_cap_missing_task() {
        let (_dir, mut conn) = open_tmp();
        assert!(!stamp_rework_cap(&mut conn, 999, 10, 1).unwrap());
    }

    #[test]
    fn target_branch_concurrent_resolve() {
        let contenders = 8;
        for round in 0..20 {
            let dir = tempfile::tempdir().unwrap();
            let db_path = dir.path().join("q.db");
            {
                let mut conn = crate::db::open(&db_path).unwrap();
                create(&mut conn, "a", "t", None, 0, None, None, None, None, 1).unwrap();
            }
            let barrier = std::sync::Arc::new(std::sync::Barrier::new(contenders));
            let handles: Vec<_> = (0..contenders)
                .map(|i| {
                    let path = db_path.clone();
                    let barrier = std::sync::Arc::clone(&barrier);
                    std::thread::spawn(move || {
                        let mut conn = crate::db::open(&path).unwrap();
                        barrier.wait();
                        resolve_target_branch(&mut conn, 1, &format!("branch-{i}"), 100 + i as i64)
                            .unwrap()
                    })
                })
                .collect();
            let outcomes: Vec<bool> = handles.into_iter().map(|h| h.join().unwrap()).collect();
            assert_eq!(
                outcomes.iter().filter(|&&won| won).count(),
                1,
                "round {round}: exactly one resolver must win: {outcomes:?}"
            );
            assert_eq!(outcomes.iter().filter(|&&won| !won).count(), contenders - 1);
            let conn = crate::db::open(&db_path).unwrap();
            let task = get(&conn, 1).unwrap().unwrap();
            assert!(
                task.target_branch
                    .as_deref()
                    .unwrap()
                    .starts_with("branch-"),
                "round {round}: durable value must be from one contender: {:?}",
                task.target_branch,
            );
        }
    }

    #[test]
    fn legacy_migration_adds_target_branch() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("q.db");
        {
            let conn = rusqlite::Connection::open(&path).unwrap();
            conn.execute_batch("PRAGMA journal_mode=WAL").unwrap();
            conn.execute_batch(
                "CREATE TABLE tasks (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    title TEXT NOT NULL,
                    body TEXT,
                    status TEXT NOT NULL,
                    priority INTEGER NOT NULL DEFAULT 0,
                    labels TEXT,
                    assignee TEXT,
                    created_by TEXT NOT NULL,
                    created_at INTEGER NOT NULL,
                    updated_at INTEGER NOT NULL,
                    refs TEXT,
                    depends_on TEXT,
                    sticky_until INTEGER,
                    orig TEXT,
                    author TEXT,
                    reviewer TEXT,
                    rework_round INTEGER NOT NULL DEFAULT 0,
                    review_only INTEGER NOT NULL DEFAULT 0,
                    recovery_attempts INTEGER NOT NULL DEFAULT 0,
                    revision INTEGER NOT NULL DEFAULT 1,
                    edit_count INTEGER NOT NULL DEFAULT 0,
                    continue_pr INTEGER,
                    completion_provenance TEXT
                );
                PRAGMA user_version = 52;",
            )
            .unwrap();
            conn.execute(
                "INSERT INTO tasks(title, status, created_by, created_at, updated_at)
                 VALUES ('old', 'open', 'x', 1, 1)",
                [],
            )
            .unwrap();
        }
        let conn = crate::db::open(&path).unwrap();
        let v: i64 = conn
            .query_row("PRAGMA user_version", [], |r| r.get(0))
            .unwrap();
        assert_eq!(v, crate::db::SCHEMA_VERSION);
        let task = get(&conn, 1).unwrap().unwrap();
        assert!(task.target_branch.is_none());
        // v56: the added rework_cap column is nullable; legacy rows stay NULL and
        // fall back to the compiled cap, preserving historic behaviour.
        assert!(task.rework_cap.is_none());
        assert_eq!(task.effective_rework_cap(), crate::lifecycle::REWORK_CAP);
        assert_eq!(task.title, "old");
    }
}

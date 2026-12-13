//! Automatic post-merge review-analytics collector (#125).
//!
//! Called from the daemon after `MergeSucceeded` fires. Deterministic Rust code
//! gathers all inputs (raw `gh api` fetches + DB reads); a bounded Haiku-class
//! classifier turns the assembled record into structured findings; results land
//! in `review_findings` + `review_collection_runs`.
//!
//! Boundary rules (see #125 task brief):
//! - The collector never mutates the task, the merge outcome, the reviewer
//!   verdict, or the rework lifecycle. All writes are analytics-only.
//! - Classifier failures are recorded (loud row in `review_collection_runs` +
//!   `errors` row) and returned; they never unwind a merge.
//! - The classifier is spawned WITHOUT any allowlist tools — it receives the
//!   assembled prompt and must respond with a JSON envelope only. It has no
//!   Bash/Read/Write/Edit and cannot post to GitHub.
//! - Idempotent: re-running for the same PR replaces prior findings and the run
//!   record via `pr_number`-keyed UPSERT.

use super::classifier::{
    CLASSIFIER_EFFORT, CLASSIFIER_MODEL, MAX_CLASSIFIER_RESPONSE_BYTES, MAX_CLASSIFIER_STDOUT_BYTES,
};
use super::role_failover::{settle, RouteFailure};
use super::runner::{
    AdapterConfig, AgentEvent, AgentKind, LaunchMode, LaunchRequest, RunnerFailure, RunnerProc,
};
use crate::external_runner_spec::ExternalSpec;
use crate::github_credentials::{GhCommand, GithubCredentialSource, LocalDefaultCredentialSource};
use quorum_core::clock;
use quorum_core::error::{QuorumError, Result};
use quorum_core::review_findings::{
    self, AgentRunSummary, CollectionRun, CollectorInputs, ReviewFinding, RunStatus, TaskContext,
    VerdictSummary,
};
use quorum_core::review_followups::{
    EvidenceKind, FollowupEvidenceIds, ReviewFollowupArtifact, ReviewFollowupEvidenceId,
    ScopeRelationship, TechnicalImpact, VerificationExpectations, MAX_FOLLOWUP_ARTIFACTS,
    MAX_FOLLOWUP_EVIDENCE_IDS, MAX_FOLLOWUP_TEXT_BYTES,
};
use quorum_core::role_assignments::ModelProfile;
use serde::de::{self, DeserializeSeed, IgnoredAny, MapAccess, SeqAccess, Visitor};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use std::collections::{HashMap, HashSet};
use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tokio::time::timeout;

/// Version stamp on every finding / run row this collector generation writes.
/// Bump when the prompt/schema meaningfully changes so future readers can filter
/// analytics by generation.
pub const COLLECTOR_VERSION: &str = "v3";

/// Hard wall-clock cap on the classifier turn. Post-merge, so failing here
/// leaves the merged task alone — the observable surface is `review_collection_runs`.
const CLASSIFIER_TIMEOUT: Duration = Duration::from_secs(180);
/// Upper bound on waiting for an external runner's exit status after its
/// stream ended without a terminal event, so the exit check can classify it.
const EXTERNAL_EXIT_WAIT: Duration = Duration::from_secs(5);

/// Bound each collector turn's provider output before it can be normalized,
/// retained for response repair, or parsed for salvage. Keep this aligned with
/// the shared classifier role's proven stream and response budgets.
const MAX_COLLECTOR_STDOUT_BYTES: usize = MAX_CLASSIFIER_STDOUT_BYTES;
const MAX_COLLECTOR_RESPONSE_BYTES: usize = MAX_CLASSIFIER_RESPONSE_BYTES;

/// Cap each raw GitHub payload we splice into the prompt. Bounded input protects
/// budget on huge PRs (a 3k-comment thread should not become a 200k-token prompt).
const MAX_PAYLOAD_BYTES: usize = 64 * 1024;

/// Wall-clock cap per `gh api` sub-call. If a fetch hangs the classifier never
/// runs — better than letting the daemon-scoped task stall indefinitely.
const GH_FETCH_TIMEOUT: Duration = Duration::from_secs(30);

const MAX_REVIEW_FINDINGS: usize = 128;

/// The largest distinct evidence universe a maximum-size response can cite:
/// every finding and every artifact may use its complete bounded evidence list.
/// Production extraction stops at this record count while streaming the raw
/// paginated JSON, before retaining another entry or allocating a full DOM.
const MAX_FETCHED_EVIDENCE_RECORDS: usize =
    (MAX_REVIEW_FINDINGS + MAX_FOLLOWUP_ARTIFACTS) * MAX_FOLLOWUP_EVIDENCE_IDS;

/// Bound the raw evidence material this PR's added parser will inspect. The
/// underlying `gh` capture is older transport debt, but payloads above this
/// aggregate limit fail before Serde performs any additional parsing work.
const MAX_FETCHED_EVIDENCE_JSON_BYTES: usize = 4 * 1024 * 1024;
const MAX_FETCHED_EVIDENCE_ARRAY_DEPTH: usize = 2;

/// Parse failures are durable operator-facing telemetry, not a place to retain
/// unbounded model-derived text. The fixed shape fields always fit, while a
/// long validation reason is safely shortened at a UTF-8 boundary.
const MAX_PARSE_FAILURE_ERROR_BYTES: usize = 2 * 1024;
const PARSE_FAILURE_REASON_TRUNCATION: &str = "... [reason truncated]";
const MAX_SALVAGE_ERROR_BYTES: usize = 32 * 1024;
const MAX_SALVAGE_DROP_REASON_BYTES: usize = 128;
const MAX_SALVAGE_REPAIR_REASON_BYTES: usize = 2 * 1024;
const MAX_SALVAGE_DROPS: usize = MAX_REVIEW_FINDINGS + MAX_FOLLOWUP_ARTIFACTS + 2;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawCollectorResponse {
    findings: Vec<RawFinding>,
    followup_artifacts: Vec<RawFollowupArtifact>,
}

/// Borrow each element's original JSON so salvage re-runs its strict deserializer
/// without accepting duplicate fields that a `Value` would collapse.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawSalvageResponse<'a> {
    #[serde(borrow)]
    findings: Vec<&'a RawValue>,
    #[serde(borrow)]
    followup_artifacts: Vec<&'a RawValue>,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct RawFinding {
    reviewer: String,
    kind: String,
    author_pushback: bool,
    pushback_accepted: Option<bool>,
    severity: Option<String>,
    text: String,
    source_endpoint: String,
    addressed_status: String,
    evidence: Vec<RawEvidenceId>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct RawEvidenceId {
    kind: EvidenceKind,
    id: i64,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawFollowupArtifact {
    source_finding_index: usize,
    technical_impact: TechnicalImpact,
    scope_relationship: ScopeRelationship,
    concern: RawConcreteConcern,
    non_blocking_reason: String,
    affected_behavior: String,
    desired_outcome: RawObservableOutcome,
    verification_expectations: Vec<String>,
    evidence: Vec<RawEvidenceId>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawConcreteConcern {
    failure_mode: String,
    trigger_or_assumption: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawObservableOutcome {
    observable_behavior: String,
    observation_condition: String,
}

#[derive(Debug)]
struct ValidatedArtifactText {
    concern: String,
    desired_outcome: String,
}

#[derive(Debug)]
struct ValidatedCollectorResponse {
    findings: Vec<ReviewFinding>,
    followup_artifacts: Vec<ReviewFollowupArtifact>,
}

#[derive(Debug)]
struct SalvagedCollectorResponse {
    response: ValidatedCollectorResponse,
    dropped: Vec<String>,
}

fn parse_and_validate_response(
    text: &str,
    inputs: &CollectorInputs,
    task_id: Option<i64>,
    collector_model: &str,
    collector_version: &str,
) -> Result<ValidatedCollectorResponse> {
    let json_text = extract_collector_json(text)
        .ok_or_else(|| QuorumError::Usage("collector response is not a JSON object".into()))?;
    let raw: RawCollectorResponse = serde_json::from_str(json_text)
        .map_err(|error| QuorumError::Usage(format!("invalid collector response: {error}")))?;

    if raw.findings.len() > MAX_REVIEW_FINDINGS {
        return Err(QuorumError::Usage(
            "collector response exceeds 128 findings".into(),
        ));
    }
    if raw.followup_artifacts.len() > MAX_FOLLOWUP_ARTIFACTS {
        return Err(QuorumError::Usage(
            "collector response exceeds 32 follow-up artifacts".into(),
        ));
    }

    let available_evidence = fetched_evidence(inputs)?;
    for finding in &raw.findings {
        validate_finding(finding, &available_evidence)?;
    }

    let findings = normalize_findings(
        &raw.findings,
        inputs.pr_number,
        task_id,
        collector_model,
        collector_version,
    )?;

    let mut followup_artifacts = Vec::with_capacity(raw.followup_artifacts.len());
    for (ordinal, artifact) in raw.followup_artifacts.into_iter().enumerate() {
        let source = raw
            .findings
            .get(artifact.source_finding_index)
            .ok_or_else(|| {
                QuorumError::Usage(format!(
                    "follow-up artifact source finding index {} is out of bounds",
                    artifact.source_finding_index
                ))
            })?;
        followup_artifacts.push(validate_and_normalize_artifact(
            artifact,
            source,
            &available_evidence,
            inputs.pr_number,
            ordinal as i64,
        )?);
    }

    Ok(ValidatedCollectorResponse {
        findings,
        followup_artifacts,
    })
}

fn normalize_findings(
    findings: impl Serialize,
    pr_number: i64,
    task_id: Option<i64>,
    collector_model: &str,
    collector_version: &str,
) -> Result<Vec<ReviewFinding>> {
    // Keep the core parser as the single normalization and provenance-stamping
    // path. The raw records have already passed the collector's stricter schema
    // and evidence checks before this serialization round trip.
    let text =
        serde_json::to_string(&serde_json::json!({ "findings": findings })).map_err(|error| {
            QuorumError::Io(format!(
                "serialize collector findings for normalization: {error}"
            ))
        })?;
    review_findings::parse_response_with_provenance(
        &text,
        pr_number,
        task_id,
        Some(collector_model),
        Some(collector_version),
    )
    .ok_or_else(|| QuorumError::Usage("collector findings could not be normalized".into()))
}

fn validate_and_normalize_artifact(
    artifact: RawFollowupArtifact,
    source: &RawFinding,
    available_evidence: &HashSet<(EvidenceKind, i64)>,
    pr_number: i64,
    ordinal: i64,
) -> Result<ReviewFollowupArtifact> {
    validate_artifact_source(&artifact, source)?;
    let artifact_text = validate_artifact_text(&artifact)?;
    let verification_expectations =
        VerificationExpectations::new(artifact.verification_expectations)?;
    let evidence_ids = validated_evidence(artifact.evidence, available_evidence)?;
    ReviewFollowupArtifact::new(
        None,
        pr_number,
        ordinal,
        artifact.technical_impact,
        artifact.scope_relationship,
        artifact_text.concern,
        artifact.non_blocking_reason,
        artifact.affected_behavior,
        artifact_text.desired_outcome,
        verification_expectations,
        evidence_ids,
        None,
        0,
        0,
    )
}

/// Best-effort recovery after the one permitted repair turn. The envelope
/// remains strict; only entries inside its two arrays may be discarded. A
/// salvage with no valid finding is not useful analytics and remains a failure.
fn salvage_response(
    text: &str,
    inputs: &CollectorInputs,
    task_id: Option<i64>,
    collector_model: &str,
    collector_version: &str,
) -> Result<Option<SalvagedCollectorResponse>> {
    let json_text = match extract_collector_json(text) {
        Some(value) => value,
        None => return Ok(None),
    };
    let envelope: RawSalvageResponse<'_> = match serde_json::from_str(json_text) {
        Ok(value) => value,
        Err(_) => return Ok(None),
    };

    let available_evidence = fetched_evidence(inputs)?;
    let mut dropped = Vec::new();
    let mut valid_findings = Vec::new();
    if envelope.findings.len() > MAX_REVIEW_FINDINGS {
        push_salvage_drop(
            &mut dropped,
            salvage_drop(
                "findings",
                MAX_REVIEW_FINDINGS,
                format!(
                    "exceeds the maximum of {MAX_REVIEW_FINDINGS} findings; {} additional entries omitted",
                    envelope.findings.len() - MAX_REVIEW_FINDINGS,
                ),
            ),
        );
    }
    for (index, value) in envelope
        .findings
        .into_iter()
        .take(MAX_REVIEW_FINDINGS)
        .enumerate()
    {
        let finding = match serde_json::from_str::<RawFinding>(value.get()) {
            Ok(value) => value,
            Err(error) => {
                push_salvage_drop(&mut dropped, salvage_drop("findings", index, error));
                continue;
            }
        };
        if let Err(error) = validate_finding(&finding, &available_evidence) {
            push_salvage_drop(&mut dropped, salvage_drop("findings", index, error));
            continue;
        }
        valid_findings.push((index, finding));
    }

    if valid_findings.is_empty() {
        return Ok(None);
    }

    let normalized_findings = valid_findings
        .iter()
        .map(|(_, finding)| finding)
        .collect::<Vec<_>>();
    let findings = normalize_findings(
        &normalized_findings,
        inputs.pr_number,
        task_id,
        collector_model,
        collector_version,
    )?;

    let mut followup_artifacts = Vec::new();
    if envelope.followup_artifacts.len() > MAX_FOLLOWUP_ARTIFACTS {
        push_salvage_drop(
            &mut dropped,
            salvage_drop(
                "followup_artifacts",
                MAX_FOLLOWUP_ARTIFACTS,
                format!(
                    "exceeds the maximum of {MAX_FOLLOWUP_ARTIFACTS} follow-up artifacts; {} additional entries omitted",
                    envelope.followup_artifacts.len() - MAX_FOLLOWUP_ARTIFACTS,
                ),
            ),
        );
    }
    for (index, value) in envelope
        .followup_artifacts
        .into_iter()
        .take(MAX_FOLLOWUP_ARTIFACTS)
        .enumerate()
    {
        let artifact = match serde_json::from_str::<RawFollowupArtifact>(value.get()) {
            Ok(value) => value,
            Err(error) => {
                push_salvage_drop(
                    &mut dropped,
                    salvage_drop("followup_artifacts", index, error),
                );
                continue;
            }
        };
        let Some((_, source)) = valid_findings
            .iter()
            .find(|(source_index, _)| *source_index == artifact.source_finding_index)
        else {
            push_salvage_drop(
                &mut dropped,
                salvage_drop(
                    "followup_artifacts",
                    index,
                    format!(
                        "source finding index {} was dropped or is out of bounds",
                        artifact.source_finding_index
                    ),
                ),
            );
            continue;
        };
        match validate_and_normalize_artifact(
            artifact,
            source,
            &available_evidence,
            inputs.pr_number,
            index as i64,
        ) {
            Ok(value) => followup_artifacts.push(value),
            Err(error) => push_salvage_drop(
                &mut dropped,
                salvage_drop("followup_artifacts", index, error),
            ),
        }
    }

    Ok(Some(SalvagedCollectorResponse {
        response: ValidatedCollectorResponse {
            findings,
            followup_artifacts,
        },
        dropped,
    }))
}

fn salvage_drop(section: &str, index: usize, reason: impl fmt::Display) -> String {
    format!(
        "{section}[{index}]: {}",
        bounded_display_reason(reason, MAX_SALVAGE_DROP_REASON_BYTES)
    )
}

fn push_salvage_drop(dropped: &mut Vec<String>, value: String) {
    if dropped.len() < MAX_SALVAGE_DROPS {
        dropped.push(value);
    }
}

fn extract_collector_json(text: &str) -> Option<&str> {
    let trimmed = text.trim();
    if trimmed.starts_with('{') {
        return Some(trimmed);
    }
    if let Some(start) = trimmed.find("```json") {
        let after = &trimmed[start + 7..];
        return after.find("```").map(|end| after[..end].trim());
    }
    if let Some(start) = trimmed.find("```") {
        let after = &trimmed[start + 3..];
        if let Some(end) = after.find("```") {
            let inner = after[..end].trim();
            if inner.starts_with('{') {
                return Some(inner);
            }
        }
    }
    None
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct CollectorResponseShape {
    trimmed_starts_with_object: bool,
    json_fence_present: bool,
    code_fence_present: bool,
    json_extracted: bool,
}

fn collector_response_shape(text: &str) -> CollectorResponseShape {
    let trimmed = text.trim();
    CollectorResponseShape {
        trimmed_starts_with_object: trimmed.starts_with('{'),
        json_fence_present: trimmed.contains("```json"),
        code_fence_present: trimmed.contains("```"),
        json_extracted: extract_collector_json(text).is_some(),
    }
}

fn bounded_parse_failure_reason(reason: &str, max_bytes: usize) -> String {
    bounded_display_reason(reason, max_bytes)
}

/// Render model-derived errors without first allocating their full display
/// representation. This keeps recovery diagnostics bounded even when a parser
/// error includes hostile field text.
fn bounded_display_reason(reason: impl fmt::Display, max_bytes: usize) -> String {
    let mut bounded = BoundedReason::new(max_bytes);
    let _ = fmt::write(&mut bounded, format_args!("{reason}"));
    bounded.finish()
}

struct BoundedReason {
    value: String,
    content_limit: usize,
    max_bytes: usize,
    truncated: bool,
}

impl BoundedReason {
    fn new(max_bytes: usize) -> Self {
        let content_limit = if max_bytes > PARSE_FAILURE_REASON_TRUNCATION.len() {
            max_bytes - PARSE_FAILURE_REASON_TRUNCATION.len()
        } else {
            max_bytes
        };
        Self {
            value: String::with_capacity(max_bytes),
            content_limit,
            max_bytes,
            truncated: false,
        }
    }

    fn finish(mut self) -> String {
        if self.truncated && self.max_bytes > PARSE_FAILURE_REASON_TRUNCATION.len() {
            self.value.push_str(PARSE_FAILURE_REASON_TRUNCATION);
        }
        self.value
    }
}

impl fmt::Write for BoundedReason {
    fn write_str(&mut self, value: &str) -> fmt::Result {
        if self.truncated {
            return Ok(());
        }
        for character in value.chars() {
            let character = if character == '\0' { '�' } else { character };
            if self.value.len().saturating_add(character.len_utf8()) > self.content_limit {
                self.truncated = true;
                break;
            }
            self.value.push(character);
        }
        Ok(())
    }
}

fn format_parse_failure(pr_number: i64, response_text: &str, parse_error: &QuorumError) -> String {
    let shape = collector_response_shape(response_text);
    let prefix = format!(
        "collector response parse failed for PR #{pr_number} — response len {}; reason: ",
        response_text.len()
    );
    let suffix = format!(
        "; shape: trimmed_starts_with_object={}, json_fence_present={}, \
         code_fence_present={}, json_extracted={}",
        shape.trimmed_starts_with_object,
        shape.json_fence_present,
        shape.code_fence_present,
        shape.json_extracted,
    );
    let reason_limit = MAX_PARSE_FAILURE_ERROR_BYTES.saturating_sub(prefix.len() + suffix.len());
    format!(
        "{prefix}{}{suffix}",
        bounded_display_reason(parse_error, reason_limit)
    )
}

fn validate_finding(
    finding: &RawFinding,
    available_evidence: &HashSet<(EvidenceKind, i64)>,
) -> Result<()> {
    validate_bounded_text("finding reviewer", &finding.reviewer)?;
    validate_bounded_text("finding text", &finding.text)?;
    if !matches!(finding.kind.as_str(), "blocking" | "suggestion") {
        return Err(QuorumError::Usage(format!(
            "invalid collector finding kind: {}",
            finding.kind
        )));
    }
    if !matches!(finding.source_endpoint.as_str(), "pulls" | "issues") {
        return Err(QuorumError::Usage(format!(
            "invalid collector finding source endpoint: {}",
            finding.source_endpoint
        )));
    }
    if !matches!(
        finding.addressed_status.as_str(),
        "addressed" | "unaddressed" | "partial" | "unclear" | "withdrawn"
    ) {
        return Err(QuorumError::Usage(format!(
            "invalid collector finding addressed status: {}",
            finding.addressed_status
        )));
    }
    if finding
        .severity
        .as_deref()
        .is_some_and(|severity| !matches!(severity, "critical" | "major" | "minor" | "nit"))
    {
        return Err(QuorumError::Usage(
            "invalid collector finding severity".into(),
        ));
    }
    if !finding.author_pushback && finding.pushback_accepted.is_some() {
        return Err(QuorumError::Usage(
            "collector finding accepts pushback that was not reported".into(),
        ));
    }
    validated_evidence(finding.evidence.clone(), available_evidence)?;
    Ok(())
}

fn validate_artifact_source(artifact: &RawFollowupArtifact, source: &RawFinding) -> Result<()> {
    if source.kind != "suggestion" {
        return Err(QuorumError::Usage(
            "follow-up artifact source finding is not a suggestion".into(),
        ));
    }
    if matches!(source.addressed_status.as_str(), "addressed" | "withdrawn")
        || source.pushback_accepted == Some(true)
    {
        return Err(QuorumError::Usage(
            "follow-up artifact source was fixed, withdrawn, or accepted as invalid".into(),
        ));
    }

    let artifact_evidence = artifact
        .evidence
        .iter()
        .map(|evidence| (evidence.kind, evidence.id))
        .collect::<HashSet<_>>();
    if !source
        .evidence
        .iter()
        .any(|evidence| artifact_evidence.contains(&(evidence.kind, evidence.id)))
    {
        return Err(QuorumError::Usage(
            "follow-up artifact does not share evidence with its source finding".into(),
        ));
    }
    Ok(())
}

fn validate_artifact_text(artifact: &RawFollowupArtifact) -> Result<ValidatedArtifactText> {
    for (field, value) in [
        ("non-blocking reason", artifact.non_blocking_reason.as_str()),
        ("affected behavior", artifact.affected_behavior.as_str()),
    ] {
        validate_bounded_text(field, value)?;
    }
    for expectation in &artifact.verification_expectations {
        validate_bounded_text("verification expectation", expectation)?;
    }
    let concern = join_structured_text(
        "concern",
        "failure mode",
        &artifact.concern.failure_mode,
        "trigger or assumption",
        &artifact.concern.trigger_or_assumption,
    )?;
    let desired_outcome = join_structured_text(
        "desired outcome",
        "observable behavior",
        &artifact.desired_outcome.observable_behavior,
        "observation condition",
        &artifact.desired_outcome.observation_condition,
    )?;
    Ok(ValidatedArtifactText {
        concern,
        desired_outcome,
    })
}

fn validate_bounded_text(field: &str, value: &str) -> Result<()> {
    if value.trim().is_empty() || value.contains('\0') || value.len() > MAX_FOLLOWUP_TEXT_BYTES {
        return Err(QuorumError::Usage(format!(
            "invalid bounded collector {field}"
        )));
    }
    Ok(())
}

fn join_structured_text(
    field: &str,
    first_label: &str,
    first: &str,
    second_label: &str,
    second: &str,
) -> Result<String> {
    validate_bounded_text(first_label, first)?;
    validate_bounded_text(second_label, second)?;
    let combined = format!("{} when {}", first.trim(), second.trim());
    validate_bounded_text(field, &combined)?;
    Ok(combined)
}

fn validated_evidence(
    evidence: Vec<RawEvidenceId>,
    available_evidence: &HashSet<(EvidenceKind, i64)>,
) -> Result<FollowupEvidenceIds> {
    let evidence = evidence
        .into_iter()
        .map(|evidence| {
            if !available_evidence.contains(&(evidence.kind, evidence.id)) {
                return Err(QuorumError::Usage(format!(
                    "collector evidence {}#{} is absent from fetched input",
                    evidence.kind, evidence.id
                )));
            }
            ReviewFollowupEvidenceId::new(evidence.kind, evidence.id)
        })
        .collect::<Result<Vec<_>>>()?;
    FollowupEvidenceIds::new(evidence)
}

fn fetched_evidence(inputs: &CollectorInputs) -> Result<HashSet<(EvidenceKind, i64)>> {
    if let Some(index) = &inputs.fetched_evidence {
        if index.len() > MAX_FETCHED_EVIDENCE_RECORDS {
            return Err(QuorumError::Usage(
                "fetched evidence index exceeds bounded record count".into(),
            ));
        }
        return index
            .iter()
            .map(|evidence| {
                let kind = evidence.kind.parse::<EvidenceKind>()?;
                ReviewFollowupEvidenceId::new(kind, evidence.id)?;
                Ok((kind, evidence.id))
            })
            .collect();
    }
    fetched_evidence_from_json(
        &inputs.reviews_json,
        &inputs.review_comments_json,
        &inputs.issue_comments_json,
    )
}

fn fetched_evidence_from_json(
    reviews_json: &str,
    review_comments_json: &str,
    issue_comments_json: &str,
) -> Result<HashSet<(EvidenceKind, i64)>> {
    let input_bytes = reviews_json
        .len()
        .checked_add(review_comments_json.len())
        .and_then(|bytes| bytes.checked_add(issue_comments_json.len()))
        .ok_or_else(|| QuorumError::Usage("fetched evidence byte count overflow".into()))?;
    if input_bytes > MAX_FETCHED_EVIDENCE_JSON_BYTES {
        return Err(QuorumError::Usage(
            "fetched evidence JSON exceeds bounded input size".into(),
        ));
    }
    let mut index = FetchedEvidenceIndex::default();
    add_fetched_ids(&mut index, EvidenceKind::Review, reviews_json)?;
    add_fetched_ids(
        &mut index,
        EvidenceKind::ReviewComment,
        review_comments_json,
    )?;
    add_fetched_ids(&mut index, EvidenceKind::IssueComment, issue_comments_json)?;
    Ok(index.evidence)
}

#[derive(Default)]
struct FetchedEvidenceIndex {
    evidence: HashSet<(EvidenceKind, i64)>,
    records: usize,
}

fn add_fetched_ids(index: &mut FetchedEvidenceIndex, kind: EvidenceKind, json: &str) -> Result<()> {
    let mut deserializer = serde_json::Deserializer::from_str(json);
    FetchedEvidenceSeed {
        index,
        kind,
        array_depth: 0,
    }
    .deserialize(&mut deserializer)
    .and_then(|()| deserializer.end())
    .map_err(|error| QuorumError::Usage(format!("malformed fetched {kind} evidence JSON: {error}")))
}

struct FetchedEvidenceSeed<'a> {
    index: &'a mut FetchedEvidenceIndex,
    kind: EvidenceKind,
    array_depth: usize,
}

impl<'de> DeserializeSeed<'de> for FetchedEvidenceSeed<'_> {
    type Value = ();

    fn deserialize<D>(self, deserializer: D) -> std::result::Result<(), D::Error>
    where
        D: de::Deserializer<'de>,
    {
        deserializer.deserialize_any(FetchedEvidenceVisitor {
            index: self.index,
            kind: self.kind,
            array_depth: self.array_depth,
        })
    }
}

struct FetchedEvidenceVisitor<'a> {
    index: &'a mut FetchedEvidenceIndex,
    kind: EvidenceKind,
    array_depth: usize,
}

impl<'de> Visitor<'de> for FetchedEvidenceVisitor<'_> {
    type Value = ();

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a GitHub evidence record or paginated array")
    }

    fn visit_seq<A>(self, mut sequence: A) -> std::result::Result<(), A::Error>
    where
        A: SeqAccess<'de>,
    {
        if self.array_depth >= MAX_FETCHED_EVIDENCE_ARRAY_DEPTH {
            return Err(de::Error::custom(
                "fetched evidence exceeds bounded array depth",
            ));
        }
        let index = self.index;
        while sequence
            .next_element_seed(FetchedEvidenceSeed {
                index: &mut *index,
                kind: self.kind,
                array_depth: self.array_depth + 1,
            })?
            .is_some()
        {}
        Ok(())
    }

    fn visit_map<A>(self, mut map: A) -> std::result::Result<(), A::Error>
    where
        A: MapAccess<'de>,
    {
        self.index.records = self
            .index
            .records
            .checked_add(1)
            .ok_or_else(|| de::Error::custom("fetched evidence record count overflow"))?;
        if self.index.records > MAX_FETCHED_EVIDENCE_RECORDS {
            return Err(de::Error::custom(
                "fetched evidence exceeds bounded record count",
            ));
        }

        let mut id = None;
        while let Some(field) = map.next_key::<FetchedEvidenceField>()? {
            match field {
                FetchedEvidenceField::Id => id = map.next_value::<Option<i64>>()?,
                FetchedEvidenceField::Other => {
                    map.next_value::<IgnoredAny>()?;
                }
            }
        }
        if let Some(id) = id.filter(|id| *id > 0) {
            self.index.evidence.insert((self.kind, id));
        }
        Ok(())
    }

    fn visit_bool<E>(self, _value: bool) -> std::result::Result<(), E> {
        Ok(())
    }

    fn visit_i64<E>(self, _value: i64) -> std::result::Result<(), E> {
        Ok(())
    }

    fn visit_u64<E>(self, _value: u64) -> std::result::Result<(), E> {
        Ok(())
    }

    fn visit_f64<E>(self, _value: f64) -> std::result::Result<(), E> {
        Ok(())
    }

    fn visit_str<E>(self, _value: &str) -> std::result::Result<(), E> {
        Ok(())
    }

    fn visit_none<E>(self) -> std::result::Result<(), E> {
        Ok(())
    }

    fn visit_unit<E>(self) -> std::result::Result<(), E> {
        Ok(())
    }
}

enum FetchedEvidenceField {
    Id,
    Other,
}

impl<'de> Deserialize<'de> for FetchedEvidenceField {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: de::Deserializer<'de>,
    {
        deserializer.deserialize_identifier(FetchedEvidenceFieldVisitor)
    }
}

struct FetchedEvidenceFieldVisitor;

impl Visitor<'_> for FetchedEvidenceFieldVisitor {
    type Value = FetchedEvidenceField;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a GitHub evidence record field")
    }

    fn visit_str<E>(self, value: &str) -> std::result::Result<Self::Value, E> {
        Ok(if value == "id" {
            FetchedEvidenceField::Id
        } else {
            FetchedEvidenceField::Other
        })
    }
}

/// Everything the collector needs to run for one PR. Passed into
/// [`run_collection_with_inputs`] so tests can bypass `gh api` entirely.
#[derive(Clone)]
pub struct CollectionRequest {
    pub pr_number: i64,
    pub task_id: Option<i64>,
    pub repo_slug: Option<String>,
    pub db_path: PathBuf,
    pub repo_dir: PathBuf,
    pub agent_bin: Option<String>,
    pub bare_agent: bool,
    pub collector_provider: String,
    pub collector_runner: String,
    pub collector_model: String,
    pub collector_effort: String,
    pub role_assignment_id: Option<i64>,
    pub codex_sandbox: String,
    /// Extra env vars threaded into the spawned classifier process. Empty in
    /// production. Used by tests to script the fake-agent binary per-call so
    /// concurrent tests do not race on a process-global env var.
    #[allow(dead_code)]
    pub env_vars: Vec<(String, String)>,
    /// Daemon-owned process tracker. Set only by
    /// [`CollectorTracker::spawn_detached`]; the one-shot CLI path runs the
    /// classifier inline and owns its process directly.
    pub tracker: Option<CollectorTracker>,
    /// Provider failover state for a daemon run. `None` keeps the request on
    /// its one configured route, as the one-shot CLI path does.
    pub routing: Option<CollectorRouting>,
    /// The daemon's validated `[external_runner]` declaration, used only when
    /// the routed collector profile names the `external` runner. `None` on the
    /// one-shot CLI path; an external launch without one is refused by the
    /// adapter.
    pub external_runner: Option<Arc<ExternalSpec>>,
    /// Token source for every `gh` child this collector spawns. Fetched at
    /// call time and set only via `GH_TOKEN` on that one child; see
    /// [`crate::github_credentials`]. The daemon path injects the daemon's
    /// shared source (`ServeConfig.merge_executor.github_credentials()`); the
    /// one-shot CLI path keeps the local default (ambient `gh` auth).
    pub credentials: Arc<dyn GithubCredentialSource>,
}

impl fmt::Debug for CollectionRequest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CollectionRequest")
            .field("pr_number", &self.pr_number)
            .field("task_id", &self.task_id)
            .field("repo_slug", &self.repo_slug)
            .field("db_path", &self.db_path)
            .field("repo_dir", &self.repo_dir)
            .field("agent_bin", &self.agent_bin)
            .field("bare_agent", &self.bare_agent)
            .field("collector_provider", &self.collector_provider)
            .field("collector_runner", &self.collector_runner)
            .field("collector_model", &self.collector_model)
            .field("collector_effort", &self.collector_effort)
            .field("role_assignment_id", &self.role_assignment_id)
            .field("codex_sandbox", &self.codex_sandbox)
            .field("env_vars", &self.env_vars)
            .field("tracker", &self.tracker)
            .field("routing", &self.routing)
            .field("external_runner", &self.external_runner.is_some())
            .field("credentials", &"<GithubCredentialSource>")
            .finish()
    }
}

/// The route a daemon collection is running and the executable override for
/// each profile it may move to.
#[derive(Debug, Clone)]
pub struct CollectorRouting {
    pub route: super::role_failover::RoleRoute,
    pub agent_bins: HashMap<String, Option<String>>,
}

impl CollectionRequest {
    /// Convenience constructor for callers that don't need custom env vars.
    pub fn new(
        pr_number: i64,
        task_id: Option<i64>,
        repo_slug: Option<String>,
        db_path: PathBuf,
        repo_dir: PathBuf,
        agent_bin: Option<String>,
        bare_agent: bool,
    ) -> Self {
        // The built-in default collector profile is Claude's classifier
        // model; routed collections replace it with the profile's runner.
        let default_provider = AgentKind::Claude.to_string();
        Self {
            pr_number,
            task_id,
            repo_slug,
            db_path,
            repo_dir,
            agent_bin,
            bare_agent,
            collector_provider: default_provider.clone(),
            collector_runner: default_provider,
            collector_model: CLASSIFIER_MODEL.to_string(),
            collector_effort: CLASSIFIER_EFFORT.to_string(),
            role_assignment_id: None,
            codex_sandbox: "danger-full-access".to_string(),
            env_vars: vec![],
            tracker: None,
            routing: None,
            external_runner: None,
            credentials: Arc::new(LocalDefaultCredentialSource::new(None)),
        }
    }

    pub fn with_collector(
        mut self,
        provider: impl Into<String>,
        runner: impl Into<String>,
        model: impl Into<String>,
        effort: impl Into<String>,
        codex_sandbox: impl Into<String>,
    ) -> Self {
        self.collector_provider = provider.into();
        self.collector_runner = runner.into();
        self.collector_model = model.into();
        self.collector_effort = effort.into();
        self.codex_sandbox = codex_sandbox.into();
        self
    }

    /// Point this request at the daemon's shared GitHub credential source
    /// (`ServeConfig.merge_executor.github_credentials()`) instead of the
    /// local default set by [`CollectionRequest::new`].
    pub fn with_credentials(mut self, credentials: Arc<dyn GithubCredentialSource>) -> Self {
        self.credentials = credentials;
        self
    }

    /// Move this run onto `profile`. The role assignment still names the
    /// failed route and the evidence guard matches it exactly, so the run's
    /// model column carries the alternate without an assignment link; the
    /// `routing_attempts` row records why the route changed.
    fn adopt_route(&mut self, profile: ModelProfile) {
        let Some(routing) = self.routing.as_mut() else {
            return;
        };
        self.agent_bin = routing.agent_bins.get(&profile.id).cloned().flatten();
        self.collector_provider = profile.provider.clone();
        self.collector_runner = profile.runner.clone();
        self.collector_model = profile.model.clone();
        self.collector_effort = profile.effort.clone();
        self.role_assignment_id = None;
        routing.route.profile = profile;
    }
}

/// Result summary returned to the caller (the daemon logs it; the CLI prints it).
#[derive(Debug, Clone)]
#[allow(dead_code)]
pub struct CollectionOutcome {
    pub pr_number: i64,
    pub task_id: Option<i64>,
    pub status: RunStatus,
    pub findings_count: i64,
    pub error: Option<String>,
}

struct ClassifierTurnOutcome {
    response: Result<String>,
    /// `None` when no provider turn ran, so there is no telemetry to record.
    usage: Option<super::runner::TokenUsage>,
    /// Runner evidence for a failed turn; the input to provider failover.
    failure: Option<RunnerFailure>,
}

/// Full pipeline: fetch inputs, spawn classifier, parse + store. On any failure
/// the run record is stamped `failed` with the error text — never returns without
/// having written the run row.
pub async fn run_collection(request: &CollectionRequest) -> Result<CollectionOutcome> {
    let attempted_at = clock::now();

    // 1) Deterministic fetch.
    let inputs_result = fetch_inputs(request).await;
    let inputs = match inputs_result {
        Ok(i) => i,
        Err(e) => {
            let err_text = format!("collector fetch failed: {e}");
            record_failure(request, &err_text, attempted_at).await;
            return Err(QuorumError::Io(err_text));
        }
    };
    run_collection_with_inputs(request, inputs, attempted_at).await
}

/// Same as [`run_collection`] but skips the deterministic fetch — the caller
/// supplies a fully-built [`CollectorInputs`]. Tests bypass `gh` here; the
/// production caller is [`run_collection`], which fetches then delegates.
pub async fn run_collection_with_inputs(
    request: &CollectionRequest,
    inputs: CollectorInputs,
    attempted_at: i64,
) -> Result<CollectionOutcome> {
    // A failover changes the route for the rest of this run, including any
    // repair turn, and every run record below must name the route that ran.
    let mut routed_request = request.clone();
    let request = &mut routed_request;

    // 2) Spawn classifier + await bounded turn.
    let collector_prompt = review_findings::build_collector_prompt(&inputs);
    let response_text = match run_routed_turn(request, &collector_prompt).await {
        Ok(response) => response,
        Err(e) => {
            let err_text = format!("collector classifier failed: {e}");
            record_failure(request, &err_text, attempted_at).await;
            return Err(QuorumError::Io(err_text));
        }
    };

    // 3) Parse response. One malformed envelope gets exactly one bounded repair
    // turn before element-by-element salvage is considered.
    let (validated, success_error) = match parse_and_validate_response(
        &response_text,
        &inputs,
        request.task_id,
        &request.collector_model,
        COLLECTOR_VERSION,
    ) {
        Ok(response) => (response, None),
        Err(primary_error) => {
            let repair_prompt =
                build_repair_prompt(&collector_prompt, &response_text, &primary_error);
            let repair_response = match run_routed_turn(request, &repair_prompt).await {
                Ok(response) => response,
                Err(error) => {
                    let err_text = format!("collector repair classifier failed: {error}");
                    record_failure(request, &err_text, attempted_at).await;
                    return Err(QuorumError::Io(err_text));
                }
            };
            match parse_and_validate_response(
                &repair_response,
                &inputs,
                request.task_id,
                &request.collector_model,
                COLLECTOR_VERSION,
            ) {
                Ok(response) => (response, None),
                Err(repair_error) => match salvage_response(
                    &repair_response,
                    &inputs,
                    request.task_id,
                    &request.collector_model,
                    COLLECTOR_VERSION,
                ) {
                    Ok(Some(salvaged)) => (
                        salvaged.response,
                        Some(format_salvage_success(
                            request.pr_number,
                            &repair_error,
                            &salvaged.dropped,
                        )),
                    ),
                    Ok(None) | Err(_) => {
                        return Err(record_parse_failure(
                            request,
                            &repair_response,
                            &repair_error,
                            attempted_at,
                        )
                        .await);
                    }
                },
            }
        }
    };
    let findings = validated.findings;
    // Persistence of the already validated immutable artifact batch belongs to
    // the later atomic-success slice. Keep this parser-only change from
    // altering existing success writes.
    let _followup_artifacts = validated.followup_artifacts;

    // 4) Persist findings + success run row.
    let pr = request.pr_number;
    let task_id = request.task_id;
    let db_path = request.db_path.clone();
    let collector_provider = request.collector_provider.clone();
    let collector_runner = request.collector_runner.clone();
    let collector_model = request.collector_model.clone();
    let collector_effort = request.collector_effort.clone();
    let role_assignment_id = request.role_assignment_id;
    let run_error = success_error.clone();
    let count = findings.len() as i64;
    let write_result = tokio::task::spawn_blocking(move || -> Result<()> {
        let mut conn = quorum_core::db::open(&db_path)?;
        let now = clock::now();
        review_findings::replace_for_pr_and_record_run(
            &mut conn,
            pr,
            &findings,
            &CollectionRun {
                pr_number: pr,
                task_id,
                status: RunStatus::Success,
                error: run_error,
                collector_model,
                collector_provider: Some(collector_provider),
                collector_runner: Some(collector_runner),
                collector_effort: Some(collector_effort),
                collector_version: COLLECTOR_VERSION.to_string(),
                findings_count: count,
                attempted_at,
                completed_at: Some(now),
                role_assignment_id,
            },
        )?;
        Ok(())
    })
    .await;

    match write_result {
        Ok(Ok(())) => Ok(CollectionOutcome {
            pr_number: pr,
            task_id,
            status: RunStatus::Success,
            findings_count: count,
            error: success_error,
        }),
        Ok(Err(e)) => {
            let err_text = format!("collector db write failed: {e}");
            record_failure(request, &err_text, attempted_at).await;
            Err(QuorumError::Io(err_text))
        }
        Err(e) => {
            let err_text = format!("collector db-write join failed: {e}");
            record_failure(request, &err_text, attempted_at).await;
            Err(QuorumError::Io(err_text))
        }
    }
}

/// Run one bounded collector turn, moving to another eligible pool profile
/// when the provider is unavailable. Each move adds an exclusion, so the loop
/// runs at most once per pool profile; usage is attributed to the route that
/// spent it.
async fn run_routed_turn(request: &mut CollectionRequest, prompt: &str) -> Result<String> {
    loop {
        let turn = spawn_and_run_classifier(request, prompt).await;
        if let Some(usage) = turn.usage {
            record_token_usage(request, usage).await;
        }
        let error = match turn.response {
            Ok(response) => return Ok(response),
            Err(error) => error,
        };
        let Some(routing) = request.routing.as_ref() else {
            return Err(error);
        };
        let subject = format!("PR #{}", request.pr_number);
        match settle(
            &request.db_path,
            &routing.route,
            turn.failure.as_ref(),
            &subject,
        )
        .await
        {
            RouteFailure::Alternate(alternate) => {
                eprintln!(
                    "quorum serve: collector {} unavailable for {subject}; retrying on profile {}",
                    routing.route.profile.id, alternate.id
                );
                request.adopt_route(alternate);
            }
            RouteFailure::Blocked | RouteFailure::NotFailover => return Err(error),
        }
    }
}

fn build_repair_prompt(
    collector_prompt: &str,
    previous_response: &str,
    parse_error: &QuorumError,
) -> String {
    format!(
        r#"{collector_prompt}

## Response repair

Your previous response did not satisfy the required strict JSON schema. Return a
corrected envelope, preserving valid analysis where possible. Respond with ONLY
the corrected JSON object.

### Previous response
{previous_response}

### Exact parser error
{parse_error}"#
    )
}

fn format_salvage_success(
    pr_number: i64,
    repair_error: &QuorumError,
    dropped: &[String],
) -> String {
    let mut error = format!(
        "collector response salvaged after one repair turn for PR #{pr_number}; \
         repair parse error: {}; dropped:",
        bounded_display_reason(repair_error, MAX_SALVAGE_REPAIR_REASON_BYTES),
    );
    let mut wrote_drop = false;
    for drop in dropped.iter().take(MAX_SALVAGE_DROPS) {
        let separator = if wrote_drop { "; " } else { " " };
        let available = MAX_SALVAGE_ERROR_BYTES.saturating_sub(error.len() + separator.len());
        if available == 0 {
            break;
        }
        error.push_str(separator);
        error.push_str(&bounded_parse_failure_reason(drop, available));
        wrote_drop = true;
    }
    error
}

async fn record_parse_failure(
    request: &CollectionRequest,
    response_text: &str,
    parse_error: &QuorumError,
    attempted_at: i64,
) -> QuorumError {
    let error_text = format_parse_failure(request.pr_number, response_text, parse_error);
    record_failure(request, &error_text, attempted_at).await;
    QuorumError::Io(error_text)
}

/// Record a failed run + log to `errors`. Best-effort: a follow-up failure here
/// must not shadow the original error the caller is about to report.
async fn record_failure(request: &CollectionRequest, error: &str, attempted_at: i64) {
    let db_path = request.db_path.clone();
    let pr = request.pr_number;
    let task_id = request.task_id;
    let error_text = error.to_string();
    let collector_provider = request.collector_provider.clone();
    let collector_runner = request.collector_runner.clone();
    let collector_model = request.collector_model.clone();
    let collector_effort = request.collector_effort.clone();
    let role_assignment_id = request.role_assignment_id;
    let _ = tokio::task::spawn_blocking(move || -> Result<()> {
        let conn = quorum_core::db::open(&db_path)?;
        let now = clock::now();
        let record_result = review_findings::record_run(
            &conn,
            &CollectionRun {
                pr_number: pr,
                task_id,
                status: RunStatus::Failed,
                error: Some(error_text.clone()),
                collector_model,
                collector_provider: Some(collector_provider),
                collector_runner: Some(collector_runner),
                collector_effort: Some(collector_effort),
                collector_version: COLLECTOR_VERSION.to_string(),
                findings_count: 0,
                attempted_at,
                completed_at: Some(now),
                role_assignment_id,
            },
        );
        // The guarded evidence write may reject a stale or mismatched managed
        // assignment. Preserve that failure while still reporting it through
        // the existing canonical error telemetry.
        quorum_core::errlog::log_error(&conn, now, "review-collector", &error_text);
        record_result
    })
    .await;
}

/// Token telemetry is best-effort and intentionally independent from collector
/// findings and lifecycle records.
async fn record_token_usage(request: &CollectionRequest, usage: super::runner::TokenUsage) {
    let db_path = request.db_path.clone();
    let task_ids: Vec<i64> = request.task_id.into_iter().collect();
    let pr_number = request.pr_number;
    let provider = request.collector_provider.clone();
    let model = request.collector_model.clone();
    let effort = request.collector_effort.clone();
    match tokio::task::spawn_blocking(move || -> Result<()> {
        let mut conn = quorum_core::db::open(&db_path)?;
        let usage = super::runner::try_durable_token_usage(usage)
            .map_err(|error| QuorumError::Io(format!("invalid token telemetry: {error}")))?;
        quorum_core::token_usage::record(
            &mut conn,
            None,
            "collector",
            &task_ids,
            Some(pr_number),
            &provider,
            &model,
            &effort,
            usage,
            clock::now(),
        )?;
        Ok(())
    })
    .await
    {
        Ok(Ok(())) => {}
        Ok(Err(error)) => {
            eprintln!("quorum collector: token usage write failed (ignored): {error}")
        }
        Err(error) => eprintln!("quorum collector: token usage join failed (ignored): {error}"),
    }
}

/// Deterministically fetch every input the classifier will read. Failures at
/// any single sub-fetch propagate — better to record one loud failed run and
/// preserve any prior good analytics than to hand the model a partial view and
/// overwrite prior findings with a degraded record. Bounded via
/// [`MAX_PAYLOAD_BYTES`] so a pathological PR does not blow up the classifier's
/// context budget.
///
/// Pagination: list endpoints (reviews, comments, commits) are fetched via
/// `gh api --paginate --slurp` so every page is retained as a single JSON
/// array. Repo targeting: every child is built by [`GhCommand`] for the
/// configured `repo_slug`: `GH_REPO` on every child (so `gh api`'s
/// `{owner}/{repo}` placeholders resolve to it) and `--repo` on `gh pr *`.
/// Children run in the process empty directory, never `repo_dir`, so no
/// checkout remote can redirect them. A missing slug fails the fetch loudly.
pub async fn fetch_inputs(request: &CollectionRequest) -> Result<CollectorInputs> {
    let gh = GhCommand::new(
        request.repo_slug.as_deref(),
        Arc::clone(&request.credentials),
    )
    .map_err(|error| QuorumError::Io(format!("collector gh: {error}")))?;
    fetch_inputs_with_gh(request, &gh).await
}

async fn fetch_inputs_with_gh(
    request: &CollectionRequest,
    gh: &GhCommand,
) -> Result<CollectorInputs> {
    let pr = request.pr_number;

    let pr_metadata_json =
        gh_api(gh, &format!("repos/{{owner}}/{{repo}}/pulls/{pr}"), false).await?;
    let reviews_json = gh_api(
        gh,
        &format!("repos/{{owner}}/{{repo}}/pulls/{pr}/reviews"),
        true,
    )
    .await?;
    let review_comments_json = gh_api(
        gh,
        &format!("repos/{{owner}}/{{repo}}/pulls/{pr}/comments"),
        true,
    )
    .await?;
    let issue_comments_json = gh_api(
        gh,
        &format!("repos/{{owner}}/{{repo}}/issues/{pr}/comments"),
        true,
    )
    .await?;
    let commits_json = gh_api(
        gh,
        &format!("repos/{{owner}}/{{repo}}/pulls/{pr}/commits"),
        true,
    )
    .await?;
    let diff_stat = gh_diff_stat(gh, pr).await?;
    let checks_summary = gh_checks_summary(gh, pr).await?;
    let mut fetched_evidence =
        fetched_evidence_from_json(&reviews_json, &review_comments_json, &issue_comments_json)?
            .into_iter()
            .map(|(kind, id)| review_findings::EvidenceId {
                kind: kind.to_string(),
                id,
            })
            .collect::<Vec<_>>();
    fetched_evidence.sort_by(|left, right| {
        left.kind
            .cmp(&right.kind)
            .then_with(|| left.id.cmp(&right.id))
    });

    // DB context (task metadata + agent runs + verdicts). All best-effort;
    // absence produces empty context rather than a hard failure.
    let task_context = build_task_context(&request.db_path, request.task_id).await;

    Ok(CollectorInputs {
        pr_number: pr,
        pr_metadata_json: truncate(&pr_metadata_json),
        reviews_json: truncate(&reviews_json),
        review_comments_json: truncate(&review_comments_json),
        issue_comments_json: truncate(&issue_comments_json),
        fetched_evidence: Some(fetched_evidence),
        commits_json: truncate(&commits_json),
        checks_summary: truncate(&checks_summary),
        diff_stat: truncate(&diff_stat),
        task_context,
    })
}

fn truncate(s: &str) -> String {
    if s.len() <= MAX_PAYLOAD_BYTES {
        s.to_string()
    } else {
        let mut cut = MAX_PAYLOAD_BYTES;
        // Avoid slicing mid-UTF-8 code point.
        while cut > 0 && !s.is_char_boundary(cut) {
            cut -= 1;
        }
        format!("{}\n... [truncated {} bytes]", &s[..cut], s.len() - cut)
    }
}

async fn build_task_context(db_path: &Path, task_id: Option<i64>) -> TaskContext {
    let Some(tid) = task_id else {
        return TaskContext::default();
    };
    let db_path = db_path.to_path_buf();
    let joined = tokio::task::spawn_blocking(move || -> Option<TaskContext> {
        let conn = quorum_core::db::open(&db_path).ok()?;
        let task = quorum_core::tasks::get(&conn, tid).ok().flatten()?;
        let runs = quorum_core::agent_runs::runs_for_task(&conn, tid).unwrap_or_default();
        let agent_runs = runs
            .into_iter()
            .map(|r| AgentRunSummary {
                agent: r.agent,
                role: r.role,
                sub_role: r.sub_role,
                model: r.model,
                effort: r.effort,
                end_reason: r.end_reason,
            })
            .collect();
        // Approvals table is small (live approvals only) but historic ones are
        // deleted on merge, so at most one row will typically still exist when
        // this runs (during the merge-succeeded firing itself). Fall through
        // gracefully if empty.
        let mut verdicts = Vec::new();
        if let Ok(all) = quorum_core::approvals::list(&conn) {
            for a in all.into_iter().filter(|a| a.task_id == tid) {
                verdicts.push(VerdictSummary {
                    reviewer: a.reviewer,
                    verdict: a.verdict,
                    blocking_count: a.blocking_count,
                    head_sha: a.approved_head_sha,
                    created_at: 0,
                });
            }
        }
        Some(TaskContext {
            task_id: Some(tid),
            author: task.author,
            reviewer: task.reviewer,
            rework_round: task.rework_round,
            review_only: task.review_only,
            agent_runs,
            verdicts,
        })
    })
    .await
    .ok()
    .flatten();
    joined.unwrap_or(TaskContext {
        task_id: Some(tid),
        ..TaskContext::default()
    })
}

/// Build the `gh api` argv. Repo is NOT threaded via `-R` (unsupported by
/// `gh api`); [`GhCommand`] sets `GH_REPO` on the child. When
/// `paginate` is true, adds `--paginate --slurp` so multi-page collections
/// return a single JSON array with every page's records preserved.
pub(crate) fn build_gh_api_args(endpoint: &str, paginate: bool) -> Vec<String> {
    let mut args: Vec<String> = vec!["api".into()];
    if paginate {
        args.push("--paginate".into());
        args.push("--slurp".into());
    }
    args.push(endpoint.to_string());
    args
}

/// Env vars to set on any spawned `gh` process so `--repo owner/name` overrides
/// take effect without relying on the `-R` shorthand (which `gh api` rejects).
pub(crate) fn gh_env(repo: &Option<String>) -> Vec<(String, String)> {
    match repo {
        Some(r) if !r.is_empty() => vec![("GH_REPO".to_string(), r.clone())],
        _ => Vec::new(),
    }
}

async fn gh_api(gh: &GhCommand, endpoint: &str, paginate: bool) -> Result<String> {
    let args = build_gh_api_args(endpoint, paginate);
    run_gh(&args, gh).await
}

async fn gh_diff_stat(gh: &GhCommand, pr: i64) -> Result<String> {
    // GhCommand inserts `--repo owner/name` after `pr view` (and sets
    // GH_REPO), so the argv names the target repository explicitly.
    let args: Vec<String> = vec![
        "pr".into(),
        "view".into(),
        pr.to_string(),
        "--json".into(),
        "changedFiles,additions,deletions,title".into(),
    ];
    run_gh(&args, gh).await
}

async fn gh_checks_summary(gh: &GhCommand, pr: i64) -> Result<String> {
    let args: Vec<String> = vec!["pr".into(), "checks".into(), pr.to_string()];
    match run_gh_raw(&args, gh).await {
        Ok(stdout) => Ok(stdout),
        Err(GhError::NoChecks) => Ok("no checks reported".to_string()),
        Err(GhError::Failed(e)) => Err(e),
    }
}

/// Distinguishes "no checks reported" (valid empty state for repos without CI)
/// from genuine gh failures (auth, network, rate-limit, malformed response).
enum GhError {
    /// `gh pr checks` exited nonzero with stderr containing "no checks reported".
    NoChecks,
    /// Any other failure — propagate as a retryable error.
    Failed(QuorumError),
}

async fn run_gh(args: &[String], gh: &GhCommand) -> Result<String> {
    match run_gh_raw(args, gh).await {
        Ok(s) => Ok(s),
        Err(GhError::NoChecks) => Err(QuorumError::Io(
            "gh: no checks reported (unexpected in run_gh)".into(),
        )),
        Err(GhError::Failed(e)) => Err(e),
    }
}

/// Builds the child with [`GhCommand`], which asks the credential source for
/// a token before touching the process table, so a failing source never
/// spawns `gh`. The token reaches the child only via `GH_TOKEN` — never in
/// argv, and never rendered into the failure message below.
async fn run_gh_raw(args: &[String], gh: &GhCommand) -> std::result::Result<String, GhError> {
    let args = args.to_vec();
    let gh = gh.clone();
    let handle = tokio::task::spawn_blocking(move || -> std::result::Result<String, GhError> {
        let mut cmd = gh
            .std_command(&args)
            .map_err(|e| GhError::Failed(QuorumError::Io(format!("gh: {e}"))))?;
        let out = cmd
            .output()
            .map_err(|e| GhError::Failed(QuorumError::Io(format!("gh: {e}"))))?;
        if !out.status.success() {
            let stderr = String::from_utf8_lossy(&out.stderr);
            if stderr.contains("no checks reported") {
                return Err(GhError::NoChecks);
            }
            return Err(GhError::Failed(QuorumError::Io(format!(
                "gh {args:?} failed: {stderr}"
            ))));
        }
        String::from_utf8(out.stdout)
            .map_err(|e| GhError::Failed(QuorumError::Io(format!("invalid utf8: {e}"))))
    });
    match timeout(GH_FETCH_TIMEOUT, handle).await {
        Ok(Ok(res)) => res,
        Ok(Err(join_err)) => Err(GhError::Failed(QuorumError::Io(format!(
            "gh join failed: {join_err}"
        )))),
        Err(_) => Err(GhError::Failed(QuorumError::Io("gh timed out".into()))),
    }
}

/// Spawn the Haiku classifier, feed the prompt, wait for a bounded Result.
/// The spawn passes an EMPTY allowed_tools list — the classifier can only
/// respond in text, cannot Bash / Read / Write / Edit, and cannot reach GitHub.
async fn spawn_and_run_classifier(
    request: &CollectionRequest,
    prompt: &str,
) -> ClassifierTurnOutcome {
    let runner = match AgentKind::for_profile_runner(&request.collector_runner) {
        Ok(runner) => runner,
        Err(error) => {
            return ClassifierTurnOutcome {
                response: Err(QuorumError::Usage(format!("spawn classifier: {error}"))),
                usage: None,
                failure: None,
            };
        }
    };
    let launched = RunnerProc::launch(
        &LaunchRequest {
            runner,
            model: &request.collector_model,
            effort: &request.collector_effort,
            worktree: &request.repo_dir,
            prompt,
            environment: &request.env_vars,
            mode: LaunchMode::Normal,
            continuation_id: None,
            managed: None,
        },
        &AdapterConfig {
            executable: request.agent_bin.as_deref(),
            claude_bare: request.bare_agent,
            claude_allowed_tools: "",
            codex_sandbox: &request.codex_sandbox,
            grok: Default::default(),
            external: request.external_runner.as_deref(),
        },
    )
    .await;
    let mut proc = match launched {
        Ok(proc) => proc,
        Err(failure) => {
            return ClassifierTurnOutcome {
                response: Err(QuorumError::Io(format!("spawn classifier: {failure}"))),
                usage: None,
                failure: Some(failure),
            };
        }
    };

    // Daemon-owned runs register the process group and journal it before the
    // turn starts, so every daemon exit path and restart recovery can kill it.
    let owned = match &request.tracker {
        Some(tracker) => {
            let agent = journal_agent(request.pr_number);
            // Declared after `proc`, so an unwinding owner hands the entry
            // to the runner's Drop guard while the leader is still unreaped.
            let reaping = ReapGuard { tracker, agent };
            if let Err(error) = tracker.adopt(request, &reaping.agent, &proc).await {
                reaping.begin();
                let _ = proc.kill_and_reap().await;
                tracker.release(&request.db_path, &reaping.agent).await;
                return ClassifierTurnOutcome {
                    response: Err(error),
                    usage: None,
                    failure: None,
                };
            }
            Some(reaping)
        }
        None => None,
    };

    let deadline = tokio::time::Instant::now() + CLASSIFIER_TIMEOUT;
    // An external runner's response is only the exit-checked terminal text
    // (`terminal.final_text`), never an intermediate text event.
    let external = proc.kind() == AgentKind::External;
    let mut response_text = String::new();
    let mut stdout_bytes = 0usize;
    let mut usage_total = super::runner::TokenUsage::default();
    let outcome: Result<String> = 'turn: loop {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            break Err(QuorumError::Io(format!(
                "classifier timeout for PR #{}",
                request.pr_number
            )));
        }
        let line_limit = MAX_COLLECTOR_STDOUT_BYTES
            .saturating_sub(stdout_bytes)
            .saturating_sub(1);
        match timeout(remaining, proc.next_raw_line_bounded(line_limit)).await {
            Ok(Ok(Some(raw))) => {
                stdout_bytes = stdout_bytes.saturating_add(raw.len() + 1);
                if stdout_bytes > MAX_COLLECTOR_STDOUT_BYTES {
                    break Err(QuorumError::Io("collector stdout exceeded 256 KiB".into()));
                }
                let line = proc.normalize_line(&raw);
                // A terminal provider record can carry usage and an oversized
                // response. Account for its usage before rejecting the
                // response: the record is already consumed and reaping cannot
                // reconstruct that telemetry.
                for event in &line.events {
                    match event {
                        AgentEvent::TurnCompleted {
                            usage: Some(usage), ..
                        }
                        | AgentEvent::TurnFailed {
                            usage: Some(usage), ..
                        } => usage_total.saturating_add_assign(*usage),
                        _ => {}
                    }
                }
                if let Some(text) = line.terminal_text.as_ref().filter(|text| !text.is_empty()) {
                    if text.len() > MAX_COLLECTOR_RESPONSE_BYTES {
                        break Err(QuorumError::Io("collector response exceeded 64 KiB".into()));
                    }
                    response_text = text.clone();
                }
                let mut terminal = None;
                for event in line.events {
                    match event {
                        AgentEvent::AssistantText { .. }
                        | AgentEvent::CompletedAssistantText { .. }
                            if external => {}
                        AgentEvent::AssistantText { text } => {
                            if response_text.len().saturating_add(text.len())
                                > MAX_COLLECTOR_RESPONSE_BYTES
                            {
                                break 'turn Err(QuorumError::Io(
                                    "collector response exceeded 64 KiB".into(),
                                ));
                            }
                            response_text.push_str(&text);
                        }
                        AgentEvent::CompletedAssistantText { text, .. } => {
                            if text.len() > MAX_COLLECTOR_RESPONSE_BYTES {
                                break 'turn Err(QuorumError::Io(
                                    "collector response exceeded 64 KiB".into(),
                                ));
                            }
                            response_text = text;
                        }
                        AgentEvent::TurnCompleted { .. } => {
                            terminal = Some(Ok(response_text.clone()))
                        }
                        AgentEvent::TurnFailed { message, .. } => {
                            let message = line.terminal_text.as_deref().unwrap_or(&message);
                            terminal = Some(Err(QuorumError::Io(format!(
                                "classifier returned an error: {message}"
                            ))))
                        }
                        // The collector has no needs-info park: blocked is a
                        // failure.
                        AgentEvent::TurnBlocked { .. } if external => {
                            terminal =
                                Some(Err(QuorumError::Io("classifier reported blocked".into())))
                        }
                        _ => {}
                    }
                }
                // A stream violation or failed exit check (including
                // `blocked`, refused outside a writing role) is decided by
                // the shared adapter; it fails the turn whatever text came
                // before it.
                if external && proc.observed_pre_authoritative_failure().is_some() {
                    break Err(QuorumError::Io("classifier protocol failed".into()));
                }
                if let Some(result) = terminal {
                    break result;
                }
            }
            Ok(Ok(None)) => {
                break if response_text.is_empty() {
                    Err(QuorumError::Io(
                        "classifier stream closed with no response".into(),
                    ))
                } else {
                    Ok(response_text.clone())
                };
            }
            Ok(Err(error)) => {
                let detail = if error.to_string().contains("exceeded") {
                    "collector stdout exceeded 256 KiB".into()
                } else {
                    format!("collector stdout read failed: {error}")
                };
                break Err(QuorumError::Io(detail));
            }
            Err(_) => {
                break Err(QuorumError::Io(format!(
                    "classifier timeout for PR #{}",
                    request.pr_number
                )));
            }
        }
    };

    // Failure evidence and `kill_and_reap` can each reap the leader, freeing
    // the numeric pgid for reuse, so drain must stop signalling the group
    // before the first of them starts. Output the group already wrote stays
    // readable from the pipes after this SIGKILL.
    if let Some(reaping) = &owned {
        reaping.begin();
    }
    // Reaping can drain a terminal event raced by the timeout. It remains
    // lifecycle-inert, but its usage is still durable telemetry.
    let kind = proc.kind();
    let (mut failure, mut captured) = if outcome.is_err() {
        proc.failed_turn_evidence().await
    } else {
        (None, Vec::new())
    };
    // An external stream that ended without a terminal event is decided by
    // the spec exit check, which needs the exit status: wait for it within
    // the turn's remaining wall-clock (bounded), then classify.
    if external && outcome.is_err() && failure.is_none() {
        let wait_until = deadline.min(tokio::time::Instant::now() + EXTERNAL_EXIT_WAIT);
        loop {
            match proc.try_wait() {
                Ok(Some(status)) => {
                    captured.extend(proc.finalize_pre_authoritative_evidence().await);
                    failure = proc.classify_pre_authoritative_exit(status);
                    break;
                }
                Ok(None) if tokio::time::Instant::now() < wait_until => {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
                _ => break,
            }
        }
    }
    captured.extend(proc.kill_and_reap().await);
    if let Some(reaping) = owned {
        reaping
            .tracker
            .release(&request.db_path, &reaping.agent)
            .await;
    }
    // Surface the adapter's fixed disposition and detail for a decided
    // external failure, as the other restricted external launches do.
    let outcome = match (&failure, outcome) {
        (Some(failure), Err(_)) if external => Err(QuorumError::Io(format!(
            "classifier protocol failed ({}): {}",
            failure.disposition(),
            failure.detail()
        ))),
        (_, outcome) => outcome,
    };
    let mut turn = finalize_classifier_turn(kind, captured, outcome, usage_total);
    turn.failure = failure;
    turn
}

fn finalize_classifier_turn(
    kind: AgentKind,
    terminal: Vec<super::runner::CapturedOutput>,
    response: Result<String>,
    mut usage: super::runner::TokenUsage,
) -> ClassifierTurnOutcome {
    for captured in terminal {
        let super::runner::CapturedOutput::Stdout(raw_line) = captured else {
            continue;
        };
        for event in super::runner::normalize_line(kind, &raw_line) {
            match event {
                AgentEvent::TurnCompleted {
                    usage: Some(value), ..
                }
                | AgentEvent::TurnFailed {
                    usage: Some(value), ..
                } => usage.saturating_add_assign(value),
                _ => {}
            }
        }
    }
    ClassifierTurnOutcome {
        response,
        usage: Some(usage),
        failure: None,
    }
}

/// Journal role for a daemon-owned collector classifier process. Restart
/// recovery kills and deletes these rows; they never enter task recovery.
pub const JOURNAL_ROLE: &str = "collector";

/// Upper bound on the whole collector drain — kill, join, confirmation, and
/// journal delete — matching the restart-recovery reap timeout, so no exit
/// path (including the exit-75 self-update) waits longer on collectors.
const DRAIN_TIMEOUT: Duration = Duration::from_secs(5);

/// Unique journal key for one collector classifier process. It starts with
/// the names-file comment prefix, which no pooled agent identity can carry,
/// so it never shares the `journal.agent` primary key with a worker/reviewer
/// row, and carries a fresh id so concurrent or repair turns never collide.
fn journal_agent(pr_number: i64) -> String {
    format!(
        "{}collector-{pr_number}-{}",
        super::names::COMMENT_PREFIX,
        super::agent::new_session_id()
    )
}

/// Who may still signal a tracked classifier process group by number.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Ownership {
    /// The owning task has not started reaping: the leader is unreaped, so
    /// the pgid still names this group and the tracker may signal it.
    Live,
    /// The owning task ended the turn (or unwound). The tracker SIGKILLed the
    /// group at this transition, before failure evidence or
    /// `RunnerProc::kill_and_reap` could reap the leader; it may be reaped at
    /// any moment now, so only the runner's own kill and Drop guard may signal
    /// from here on.
    Reaping,
    /// The owning task finished reaping; only the journal row remains.
    Reaped,
}

/// One journaled classifier process group owned by a tracked collection task.
struct OwnedCollector {
    pgid: i32,
    /// Drain signals and probes `pgid` only while this is [`Ownership::Live`];
    /// afterwards the kernel may already have reused the number.
    ownership: Ownership,
}

/// Owner-side handle for one adopted classifier. Its Drop moves the tracker
/// entry out of [`Ownership::Live`] on every path that stops owning the
/// runner process — including an unwinding task — so no exit path can later
/// signal a pgid this collector no longer holds.
struct ReapGuard<'a> {
    tracker: &'a CollectorTracker,
    agent: String,
}

impl ReapGuard<'_> {
    fn begin(&self) {
        self.tracker.begin_reap(&self.agent);
    }
}

impl Drop for ReapGuard<'_> {
    fn drop(&mut self) {
        self.begin();
    }
}

#[derive(Default)]
struct TrackerState {
    /// Set by drain. No collection task is spawned and no classifier process
    /// is adopted afterwards.
    closed: bool,
    tasks: Vec<tokio::task::JoinHandle<()>>,
    owned: std::collections::HashMap<String, OwnedCollector>,
}

#[derive(Default)]
struct TrackerInner {
    state: std::sync::Mutex<TrackerState>,
    /// Journal keys whose rows drain already removed. Held across each
    /// collector journal write so an upsert orphaned by an aborted task can
    /// never land after drain deleted its row.
    swept: std::sync::Mutex<HashSet<String>>,
}

/// Daemon-owned set of detached collection tasks and their live classifier
/// process groups. The tick loop owns one tracker and drains it on every exit
/// path, so neither a daemon exit nor runtime shutdown drops a live collector.
#[derive(Clone, Default)]
pub struct CollectorTracker {
    inner: std::sync::Arc<TrackerInner>,
}

impl fmt::Debug for CollectorTracker {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("CollectorTracker")
    }
}

impl CollectorTracker {
    fn state(&self) -> std::sync::MutexGuard<'_, TrackerState> {
        self.inner
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Spawn a tracked collection task from the daemon merge branch. Never
    /// awaits. The daemon tick returns immediately; the collection runs in the
    /// background and records its own success/failure to
    /// `review_collection_runs`. This is the architectural boundary — the
    /// merged task's lifecycle is already complete before we get here, and
    /// nothing this function does can undo that.
    pub fn spawn_detached(&self, request: CollectionRequest) {
        self.spawn_with(request, None);
    }

    /// `inputs` lets tests bypass the `gh` fetch, as
    /// [`run_collection_with_inputs`] does.
    fn spawn_with(&self, mut request: CollectionRequest, inputs: Option<CollectorInputs>) {
        request.tracker = Some(self.clone());
        let mut state = self.state();
        if state.closed {
            eprintln!(
                "quorum serve: post-merge collector for PR #{} not started: daemon is exiting \
                 (retry via `quorum review-interpret`)",
                request.pr_number
            );
            return;
        }
        // Finished handles hold nothing; keep the set bounded by live tasks.
        state.tasks.retain(|task| !task.is_finished());
        state.tasks.push(tokio::spawn(async move {
            let result = match inputs {
                Some(inputs) => run_collection_with_inputs(&request, inputs, clock::now()).await,
                None => run_collection(&request).await,
            };
            match result {
                Ok(outcome) => {
                    eprintln!(
                        "quorum serve: post-merge collector for PR #{} completed \
                         ({} findings)",
                        outcome.pr_number, outcome.findings_count
                    );
                }
                Err(e) => {
                    eprintln!(
                        "quorum serve: post-merge collector for PR #{} FAILED: {} \
                         (recorded in review_collection_runs; retry via `quorum review-interpret`)",
                        request.pr_number, e
                    );
                }
            }
        }));
    }

    /// Register a just-launched classifier process group and journal it. On
    /// any error the caller must kill the process and [`Self::release`] it.
    async fn adopt(
        &self,
        request: &CollectionRequest,
        agent: &str,
        proc: &RunnerProc,
    ) -> Result<()> {
        let pgid = proc.process_group_id();
        {
            // No await separates launch from this registration, so an abort
            // can never strand an unregistered process.
            let mut state = self.state();
            if state.closed {
                // Drain already ran its kill pass; kill synchronously rather
                // than rely on the dropped process handle.
                kill_group(pgid);
                return Err(QuorumError::Io(
                    "collector classifier refused: daemon is exiting".into(),
                ));
            }
            state.owned.insert(
                agent.to_string(),
                OwnedCollector {
                    pgid,
                    ownership: Ownership::Live,
                },
            );
        }
        let entry = journal_entry(agent, pgid, proc.kind().to_string());
        let inner = self.inner.clone();
        let path = request.db_path.clone();
        tokio::task::spawn_blocking(move || -> Result<()> {
            let swept = inner
                .swept
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if swept.contains(&entry.agent) {
                return Ok(());
            }
            let mut conn = quorum_core::db::open(&path)?;
            quorum_core::journal::upsert(&mut conn, &entry)
        })
        .await
        .map_err(|error| QuorumError::Io(format!("collector journal join failed: {error}")))?
        .map_err(|error| QuorumError::Io(format!("collector journal write failed: {error}")))
    }

    /// Called by the owning task before any runner call that can reap the
    /// leader — `failed_turn_evidence` or `kill_and_reap` — with no await in
    /// between. Under the tracker lock — so it cannot interleave with drain's
    /// kill pass — SIGKILL the still-owned group and retire its pgid from
    /// every later tracker signal. Idempotent; a no-op once drain took the
    /// entry.
    fn begin_reap(&self, agent: &str) {
        if let Some(owned) = self.state().owned.get_mut(agent) {
            if owned.ownership == Ownership::Live {
                kill_group(owned.pgid);
                owned.ownership = Ownership::Reaping;
            }
        }
    }

    /// Called by the owning task after `kill_and_reap` returned: delete the
    /// reaped group's journal row.
    async fn release(&self, db_path: &Path, agent: &str) {
        match self.state().owned.get_mut(agent) {
            Some(owned) => owned.ownership = Ownership::Reaped,
            None => return,
        }
        let path = db_path.to_path_buf();
        let key = agent.to_string();
        let deleted = tokio::task::spawn_blocking(move || -> Result<bool> {
            let mut conn = quorum_core::db::open(&path)?;
            quorum_core::journal::delete(&mut conn, &key)
        })
        .await;
        match deleted {
            Ok(Ok(_)) => {
                self.state().owned.remove(agent);
            }
            // The entry stays registered as reaped so drain retries the delete.
            Ok(Err(error)) => super::log(&format!(
                "collector: journal delete for {agent} failed: {error}"
            )),
            Err(error) => super::log(&format!(
                "collector: journal delete for {agent} join failed: {error}"
            )),
        }
    }

    /// Kill and reap every live collector classifier process group, stop the
    /// tracked collection tasks, and delete their journal rows. Idempotent:
    /// later calls find nothing to do.
    ///
    /// Fail-safe and bounded by [`DRAIN_TIMEOUT`] end to end. The process
    /// groups are SIGKILLed directly from the registry — never by relying on
    /// a dropped future — before any task is aborted. A group whose owner
    /// already started reaping was SIGKILLed by [`Self::begin_reap`] while
    /// still owned; drain neither signals nor probes its pgid, which the
    /// kernel may have reused. A row — restart recovery's only evidence of
    /// the process group — is deleted only after its group is confirmed dead
    /// or was killed at that hand-off, and a delete still pending at the
    /// deadline is abandoned rather than awaited. An interrupted collection
    /// leaves no success row, so the interpret retry queue re-runs it.
    pub async fn drain(&self, db_path: &Path) {
        self.drain_within(db_path, DRAIN_TIMEOUT).await;
    }

    async fn drain_within(&self, db_path: &Path, bound: Duration) {
        let deadline = tokio::time::Instant::now() + bound;
        let (tasks, owned) = {
            let mut state = self.state();
            state.closed = true;
            let owned = state
                .owned
                .drain()
                .map(|(agent, owned)| {
                    if owned.ownership == Ownership::Live {
                        kill_group(owned.pgid);
                    }
                    (agent, owned)
                })
                .collect::<Vec<_>>();
            (std::mem::take(&mut state.tasks), owned)
        };
        for task in &tasks {
            task.abort();
        }
        let mut unjoined = 0usize;
        for task in tasks {
            // Finished, aborted, and panicked tasks all resolve here; the
            // aborted ones were killed above, so their outcome is not needed.
            if tokio::time::timeout_at(deadline, task).await.is_err() {
                unjoined += 1;
            }
        }
        if unjoined > 0 {
            super::log(&format!(
                "collector: {unjoined} collection task(s) not joined within {}s",
                bound.as_secs()
            ));
        }
        if owned.is_empty() {
            return;
        }
        let mut dead = Vec::with_capacity(owned.len());
        for (agent, owned) in owned {
            if owned.ownership != Ownership::Live
                || process_group_gone_by(owned.pgid, deadline).await
            {
                dead.push(agent);
            } else {
                super::log(&format!(
                    "collector: process group {} of {agent} not confirmed dead within {}s — \
                     keeping its journal row for restart recovery",
                    owned.pgid,
                    bound.as_secs()
                ));
            }
        }
        if dead.is_empty() {
            return;
        }
        let inner = self.inner.clone();
        let path = db_path.to_path_buf();
        let delete = tokio::task::spawn_blocking(move || -> Result<()> {
            let mut swept = inner
                .swept
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            swept.extend(dead.iter().cloned());
            let mut conn = quorum_core::db::open(&path)?;
            let tx = quorum_core::db::begin_immediate(&mut conn)?;
            for agent in &dead {
                tx.execute(
                    "DELETE FROM journal WHERE agent=?1 AND role=?2",
                    rusqlite::params![agent, JOURNAL_ROLE],
                )?;
            }
            tx.commit()?;
            Ok(())
        });
        match tokio::time::timeout_at(deadline, delete).await {
            Ok(Ok(Ok(()))) => {}
            Ok(Ok(Err(error))) => super::log(&format!("collector: journal delete failed: {error}")),
            Ok(Err(error)) => {
                super::log(&format!("collector: journal delete join failed: {error}"))
            }
            Err(_) => super::log(&format!(
                "collector: journal delete still pending at the {}s bound — not waiting; \
                 restart recovery removes the rows if it never lands",
                bound.as_secs()
            )),
        }
    }
}

fn journal_entry(agent: &str, pgid: i32, provider: String) -> quorum_core::journal::JournalEntry {
    quorum_core::journal::JournalEntry {
        agent: agent.to_string(),
        role: JOURNAL_ROLE.into(),
        // The PR is carried only in the agent key: task-keyed journal
        // readers must never mistake the collector for a worker/reviewer.
        task_id: None,
        session_id: agent.to_string(),
        worktree: None,
        branch: None,
        phase: JOURNAL_ROLE.into(),
        cost_tokens: 0,
        agent_state: None,
        cost_usd: 0.0,
        log_dir: None,
        pid: Some(pgid),
        pr: None,
        rework_count: 0,
        provider: Some(provider),
        continuation_id: None,
        local_branch: None,
    }
}

fn kill_group(pgid: i32) {
    // Zero and negative ids would signal the daemon's own group or everything.
    if pgid > 0 {
        unsafe {
            libc::killpg(pgid, libc::SIGKILL);
        }
    }
}

/// Poll until no process remains in `pgid` or `deadline` passes. SIGKILLed
/// descendants are reparented and reaped asynchronously, so absence is only
/// confirmed by `ESRCH`.
async fn process_group_gone_by(pgid: i32, deadline: tokio::time::Instant) -> bool {
    if pgid <= 0 {
        return false;
    }
    loop {
        let gone = unsafe { libc::killpg(pgid, 0) } != 0
            && std::io::Error::last_os_error().raw_os_error() == Some(libc::ESRCH);
        if gone {
            return true;
        }
        if tokio::time::Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn configured_collector_identity_is_carried_by_collection_request() {
        let request = CollectionRequest::new(
            1,
            None,
            None,
            PathBuf::from("/tmp/q.db"),
            PathBuf::from("/tmp"),
            None,
            false,
        )
        .with_collector(
            "codex",
            "codex",
            "gpt-5.6-terra",
            "high",
            "danger-full-access",
        );

        assert_eq!(request.collector_provider, "codex");
        assert_eq!(request.collector_runner, "codex");
        assert_eq!(request.collector_model, "gpt-5.6-terra");
        assert_eq!(request.collector_effort, "high");
    }
    use quorum_core::db;

    fn tmp_conn() -> (tempfile::TempDir, PathBuf) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("q.db");
        let _ = db::open(&path).unwrap();
        (dir, path)
    }

    #[test]
    fn truncate_bounded_input_marks_cut() {
        let s = "a".repeat(MAX_PAYLOAD_BYTES + 100);
        let out = truncate(&s);
        assert!(out.contains("truncated"));
        assert!(out.len() < s.len() + 40);
    }

    #[test]
    fn truncate_short_input_passes_through() {
        let s = "hello";
        assert_eq!(truncate(s), "hello");
    }

    #[test]
    fn truncate_respects_utf8_boundary() {
        // Emoji is 4 bytes; construct a string just past MAX_PAYLOAD_BYTES
        // with a multibyte char straddling the boundary. Slicing mid-codepoint
        // would panic — the guard steps back until it lands on a boundary.
        let mut s = "a".repeat(MAX_PAYLOAD_BYTES - 2);
        s.push('😀'); // 4-byte codepoint straddles the cap
        s.push_str(&"b".repeat(100));
        let out = truncate(&s); // must not panic
        assert!(out.contains("truncated"));
    }

    #[test]
    fn timeout_boundary_reap_retains_terminal_usage() {
        let outcome = finalize_classifier_turn(
            AgentKind::Claude,
            vec![super::super::runner::CapturedOutput::Stdout(
                r#"{"type":"result","result":"late","is_error":false,"usage":{"input_tokens":100,"cache_read_input_tokens":80,"cache_creation_input_tokens":10,"output_tokens":5}}"#
                    .into(),
            )],
            Err(QuorumError::Io("classifier timeout for PR #464".into())),
            super::super::runner::TokenUsage::default(),
        );

        assert!(matches!(
            outcome.response,
            Err(QuorumError::Io(ref message)) if message.contains("timeout")
        ));
        assert_eq!(
            outcome.usage,
            Some(super::super::runner::TokenUsage {
                input_tokens: 100,
                uncached_input_tokens: 20,
                cached_input_tokens: 80,
                cache_write_input_tokens: 10,
                output_tokens: 5,
                reasoning_tokens: 0,
            }),
            "terminal usage raced by the timeout must survive final reap"
        );
    }

    #[tokio::test]
    async fn overflowing_collector_usage_is_ignored_without_a_negative_row() {
        let (_dir, db_path) = tmp_conn();
        let request = CollectionRequest::new(
            464,
            None,
            None,
            db_path.clone(),
            std::env::current_dir().unwrap(),
            None,
            true,
        )
        .with_collector(
            "codex",
            "codex",
            "gpt-5.6-terra",
            "medium",
            "danger-full-access",
        );

        record_token_usage(
            &request,
            super::super::runner::TokenUsage {
                output_tokens: u64::MAX,
                ..Default::default()
            },
        )
        .await;

        let conn = db::open(&db_path).unwrap();
        assert_eq!(
            conn.query_row("SELECT COUNT(*) FROM token_usage_runs", [], |row| {
                row.get::<_, i64>(0)
            })
            .unwrap(),
            0,
            "collector overflow must fail inside the best-effort boundary"
        );
    }

    #[tokio::test]
    async fn record_failure_writes_run_and_error_rows() {
        let (_dir, db_path) = tmp_conn();
        let request = CollectionRequest::new(
            42,
            Some(7),
            None,
            db_path.clone(),
            std::env::current_dir().unwrap(),
            None,
            true,
        )
        .with_collector(
            "codex",
            "codex",
            "gpt-5.6-terra",
            "medium",
            "danger-full-access",
        );
        record_failure(&request, "boom", 1000).await;

        let conn = db::open(&db_path).unwrap();
        let run = review_findings::get_run(&conn, 42).unwrap().unwrap();
        assert_eq!(run.status, RunStatus::Failed);
        assert_eq!(run.error.as_deref(), Some("boom"));
        assert_eq!(run.collector_model, "gpt-5.6-terra");
        assert_eq!(run.collector_version, COLLECTOR_VERSION);

        let n: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM errors WHERE source='review-collector'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(n, 1);
    }

    #[tokio::test]
    async fn record_failure_logs_error_when_guarded_run_rejects_assignment() {
        let (_dir, db_path) = tmp_conn();
        let mut request = CollectionRequest::new(
            45,
            Some(7),
            None,
            db_path.clone(),
            std::env::current_dir().unwrap(),
            None,
            true,
        )
        .with_collector(
            "codex",
            "codex",
            "gpt-5.6-terra",
            "medium",
            "danger-full-access",
        );
        request.role_assignment_id = Some(77);

        let conn = db::open(&db_path).unwrap();
        conn.execute(
            "INSERT INTO role_assignments(
                 id,responsibility_key,task_id,pr_number,role,profile_id,provider,runner,model,effort,
                 pool_key,policy_generation,created_at)
             VALUES (77,'collector:pr:45',7,45,'collector','collector-profile','codex',
                     'claude','gpt-5.6-terra','medium','collector','g1',1)",
            [],
        )
        .unwrap();
        drop(conn);

        record_failure(&request, "assignment mismatch", 1000).await;

        let conn = db::open(&db_path).unwrap();
        assert!(review_findings::get_run(&conn, 45).unwrap().is_none());
        let n: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM errors
                 WHERE source='review-collector' AND detail='assignment mismatch'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(n, 1);
    }

    #[tokio::test]
    async fn record_failure_is_idempotent_on_retry() {
        let (_dir, db_path) = tmp_conn();
        let request = CollectionRequest::new(
            43,
            None,
            None,
            db_path.clone(),
            std::env::current_dir().unwrap(),
            None,
            true,
        );
        record_failure(&request, "attempt-1", 1000).await;
        record_failure(&request, "attempt-2", 2000).await;

        let conn = db::open(&db_path).unwrap();
        // Only one row for the PR (UPSERT keyed on pr_number).
        let n: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM review_collection_runs WHERE pr_number=?1",
                rusqlite::params![43i64],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(n, 1);
        let run = review_findings::get_run(&conn, 43).unwrap().unwrap();
        assert_eq!(run.error.as_deref(), Some("attempt-2"));
        assert_eq!(run.attempted_at, 2000);
    }

    #[tokio::test]
    async fn unknown_classifier_model_fails_loudly_without_runner_fallback() {
        let dir = setup_git_dir();
        let db_path = dir.path().join("q.db");
        let _ = db::open(&db_path).unwrap();
        let request = CollectionRequest::new(
            44,
            None,
            None,
            db_path.clone(),
            dir.path().to_path_buf(),
            Some("/bin/false".into()),
            true,
        )
        .with_collector(
            "claude",
            "claude",
            "unknown-provider-model",
            "medium",
            "danger-full-access",
        );

        let error = run_collection_with_inputs(&request, synthetic_inputs(44), 1000)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("unknown model"));

        let conn = db::open(&db_path).unwrap();
        let run = review_findings::get_run(&conn, 44).unwrap().unwrap();
        assert_eq!(run.status, RunStatus::Failed);
        assert_eq!(run.collector_model, "unknown-provider-model");
    }

    #[tokio::test]
    async fn unknown_collector_runner_fails_loudly_without_model_fallback() {
        let dir = setup_git_dir();
        let db_path = dir.path().join("q.db");
        let _ = db::open(&db_path).unwrap();
        let request = CollectionRequest::new(
            45,
            None,
            None,
            db_path.clone(),
            dir.path().to_path_buf(),
            Some("/bin/false".into()),
            true,
        )
        .with_collector(
            "unknown",
            "unknown",
            CLASSIFIER_MODEL,
            "medium",
            "danger-full-access",
        );

        let error = run_collection_with_inputs(&request, synthetic_inputs(45), 1000)
            .await
            .unwrap_err();
        assert!(
            error.to_string().contains("unknown profile runner"),
            "{error}"
        );

        let conn = db::open(&db_path).unwrap();
        let run = review_findings::get_run(&conn, 45).unwrap().unwrap();
        assert_eq!(run.status, RunStatus::Failed);
    }

    #[test]
    fn default_collector_runner_matches_its_built_in_model() {
        let request = CollectionRequest::new(
            1,
            None,
            None,
            PathBuf::from("/tmp/q.db"),
            PathBuf::from("/tmp"),
            None,
            true,
        );
        let expected = AgentKind::for_model(CLASSIFIER_MODEL).unwrap().to_string();
        assert_eq!(request.collector_provider, expected);
        assert_eq!(request.collector_runner, expected);
    }

    #[tokio::test]
    async fn build_task_context_absent_task_returns_default() {
        let (_dir, db_path) = tmp_conn();
        let ctx = build_task_context(&db_path, None).await;
        assert!(ctx.task_id.is_none());
        assert!(ctx.agent_runs.is_empty());
    }

    // ------------------------------------------------------------------
    // Live end-to-end tests driving the built `fake-agent` binary.
    //
    // These cover the classifier → parse → persist pipeline via
    // `run_collection_with_inputs`, so they don't need `gh` or a real repo.
    // The fetch layer is covered separately by the arg-builder unit tests
    // plus the PATH-shim gh integration test — keeping the pipeline halves
    // decoupled so a broken shim never masks a classifier regression.
    // ------------------------------------------------------------------

    fn fake_agent_path() -> std::path::PathBuf {
        package_bin("fake-agent")
    }

    /// Locate one of this package's bins from the `quorum` bin's own unit
    /// tests. Cargo sets `CARGO_BIN_EXE_<name>` only for integration tests and
    /// benches, and its newer build-dir layout no longer places unit-test
    /// executables beside the bins, so `assert_cmd::cargo::cargo_bin` cannot
    /// find them here. Walk up from this test executable to the artifact
    /// directory instead (`target/<profile>` in both layouts), never past the
    /// target directory root that Cargo marks with `CACHEDIR.TAG`.
    ///
    /// A filtered unit-test run (`cargo test --bin quorum`) does not build the
    /// bins, so they may be missing or stale; `cargo test --workspace` and
    /// `cargo build --bins` build them.
    fn package_bin(name: &str) -> std::path::PathBuf {
        if let Some(path) = std::env::var_os(format!("CARGO_BIN_EXE_{name}")) {
            return path.into();
        }
        let exe = std::env::current_exe().expect("resolve the test executable");
        let file = format!("{name}{}", std::env::consts::EXE_SUFFIX);
        for dir in exe.ancestors().skip(1) {
            let candidate = dir.join(&file);
            if candidate.is_file() {
                return candidate;
            }
            if dir.join("CACHEDIR.TAG").is_file() {
                break;
            }
        }
        panic!(
            "no `{file}` bin in the target directory above test executable {}; \
             a filtered unit-test run does not build the package's bins, so run \
             `cargo test --workspace` or `cargo build --bins` first",
            exe.display()
        )
    }

    fn setup_git_dir() -> tempfile::TempDir {
        let dir = tempfile::tempdir().unwrap();
        let d = dir.path().to_string_lossy();
        let _ = std::process::Command::new("git")
            .args(["-C", &d, "init", "-b", "main"])
            .output();
        dir
    }

    fn synthetic_inputs(pr: i64) -> CollectorInputs {
        CollectorInputs {
            pr_number: pr,
            pr_metadata_json: "{}".into(),
            reviews_json: "[]".into(),
            review_comments_json: r#"[[{"id":101}]]"#.into(),
            issue_comments_json: r#"[{"id":202}]"#.into(),
            fetched_evidence: None,
            commits_json: "[]".into(),
            checks_summary: "unknown".into(),
            diff_stat: "unknown".into(),
            task_context: TaskContext::default(),
        }
    }

    fn parser_inputs(review_comment_ids: &[i64], issue_comment_ids: &[i64]) -> CollectorInputs {
        let records = |ids: &[i64]| {
            serde_json::to_string(
                &ids.iter()
                    .map(|id| serde_json::json!({"id": id}))
                    .collect::<Vec<_>>(),
            )
            .unwrap()
        };
        CollectorInputs {
            pr_number: 42,
            pr_metadata_json: "{}".into(),
            reviews_json: "[]".into(),
            review_comments_json: records(review_comment_ids),
            issue_comments_json: records(issue_comment_ids),
            fetched_evidence: None,
            commits_json: "[]".into(),
            checks_summary: "all passed".into(),
            diff_stat: "1 file".into(),
            task_context: TaskContext::default(),
        }
    }

    fn finding(kind: &str, id: i64) -> serde_json::Value {
        serde_json::json!({
            "reviewer": "reviewer",
            "kind": kind,
            "author_pushback": false,
            "pushback_accepted": null,
            "severity": "minor",
            "text": "Timeout handling can lose the pending operation",
            "source_endpoint": "pulls",
            "addressed_status": "unaddressed",
            "evidence": [{"kind": "review_comment", "id": id}]
        })
    }

    fn artifact(id: i64) -> serde_json::Value {
        serde_json::json!({
            "source_finding_index": 0,
            "technical_impact": "major",
            "scope_relationship": "out_of_scope",
            "concern": {
                "failure_mode": "The worker loses the pending operation",
                "trigger_or_assumption": "A provider request times out during shutdown"
            },
            "non_blocking_reason": "The merged change does not alter timeout handling",
            "affected_behavior": "Worker shutdown after a provider timeout",
            "desired_outcome": {
                "observable_behavior": "The worker preserves the pending operation for retry",
                "observation_condition": "A provider request times out during shutdown"
            },
            "verification_expectations": ["A timeout recovery test preserves the operation"],
            "evidence": [{"kind": "review_comment", "id": id}]
        })
    }

    fn response(findings: Vec<serde_json::Value>, artifacts: Vec<serde_json::Value>) -> String {
        serde_json::json!({
            "findings": findings,
            "followup_artifacts": artifacts,
        })
        .to_string()
    }

    fn parse_fixture(
        response: &str,
        inputs: &CollectorInputs,
    ) -> Result<ValidatedCollectorResponse> {
        parse_and_validate_response(response, inputs, Some(7), "collector-model", "v-test")
    }

    async fn assert_parse_failure_is_recorded(
        response_text: &str,
        reason_substring: &str,
        expected_shape: &str,
    ) {
        let (_dir, db_path) = tmp_conn();
        let request = CollectionRequest::new(
            52,
            Some(7),
            None,
            db_path.clone(),
            std::env::current_dir().unwrap(),
            None,
            true,
        );
        let parse_error = parse_fixture(response_text, &parser_inputs(&[10], &[])).unwrap_err();
        assert!(parse_error.to_string().contains(reason_substring));

        let returned = record_parse_failure(&request, response_text, &parse_error, 1000).await;
        assert!(returned.to_string().contains(reason_substring));

        let conn = db::open(&db_path).unwrap();
        let run = review_findings::get_run(&conn, 52).unwrap().unwrap();
        let error = run.error.as_deref().unwrap();
        assert_eq!(run.status, RunStatus::Failed);
        assert_eq!(run.findings_count, 0);
        assert!(error.contains(reason_substring));
        assert!(error.contains(&format!("response len {}", response_text.len())));
        assert!(
            error.contains(expected_shape),
            "unexpected failure detail: {error}"
        );

        let logged: String = conn
            .query_row(
                "SELECT detail FROM errors WHERE source='review-collector'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(logged, error);
        assert!(review_findings::list_for_pr(&conn, 52).unwrap().is_empty());
    }

    #[tokio::test]
    async fn parse_failure_records_non_json_reason_and_shape() {
        assert_parse_failure_is_recorded(
            "I could not produce the requested response.",
            "collector response is not a JSON object",
            "trimmed_starts_with_object=false, json_fence_present=false, \
             code_fence_present=false, json_extracted=false",
        )
        .await;
    }

    #[tokio::test]
    async fn parse_failure_records_invalid_json_reason_and_shape() {
        assert_parse_failure_is_recorded(
            r#"{"findings":[],"followup_artifacts":[]"#,
            "invalid collector response:",
            "trimmed_starts_with_object=true, json_fence_present=false, \
             code_fence_present=false, json_extracted=true",
        )
        .await;
    }

    #[tokio::test]
    async fn parse_failure_records_validation_reason_and_fenced_shape() {
        let response_text = format!(
            "```json\n{}\n```",
            response(vec![finding("invalid-kind", 10)], vec![])
        );
        assert_parse_failure_is_recorded(
            &response_text,
            "invalid collector finding kind: invalid-kind",
            "trimmed_starts_with_object=false, json_fence_present=true, \
             code_fence_present=true, json_extracted=true",
        )
        .await;
    }

    #[test]
    fn repair_prompt_contains_original_prompt_response_and_exact_error() {
        let error = QuorumError::Usage("missing field `evidence`".into());
        let prompt = build_repair_prompt("original prompt", "previous response", &error);
        assert!(prompt.contains("original prompt"));
        assert!(prompt.contains("previous response"));
        assert!(prompt.contains("missing field `evidence`"));
        assert!(prompt.contains("ONLY\nthe corrected JSON object"));
    }

    #[test]
    fn salvage_keeps_valid_findings_and_drops_invalid_findings_and_artifacts() {
        let mut missing_evidence = finding("suggestion", 11);
        missing_evidence.as_object_mut().unwrap().remove("evidence");
        let mut dependent_artifact = artifact(11);
        dependent_artifact["source_finding_index"] = serde_json::json!(1);

        let salvaged = salvage_response(
            &response(
                vec![finding("suggestion", 10), missing_evidence],
                vec![artifact(10), dependent_artifact],
            ),
            &parser_inputs(&[10, 11], &[]),
            Some(7),
            "collector-model",
            "v-test",
        )
        .unwrap()
        .expect("one valid finding makes the response salvageable");

        assert_eq!(salvaged.response.findings.len(), 1);
        assert_eq!(salvaged.response.followup_artifacts.len(), 1);
        assert!(salvaged
            .dropped
            .iter()
            .any(|drop| drop.contains("findings[1]") && drop.contains("missing field `evidence`")));
        assert!(salvaged.dropped.iter().any(|drop| {
            drop.contains("followup_artifacts[1]")
                && drop.contains("source finding index 1 was dropped")
        }));
    }

    #[test]
    fn salvage_rejects_a_response_without_any_valid_findings() {
        let mut missing_evidence = finding("suggestion", 10);
        missing_evidence.as_object_mut().unwrap().remove("evidence");
        assert!(salvage_response(
            &response(vec![missing_evidence], vec![]),
            &parser_inputs(&[10], &[]),
            Some(7),
            "collector-model",
            "v-test",
        )
        .unwrap()
        .is_none());
    }

    #[test]
    fn salvage_rejects_duplicate_fields_without_collapsing_them() {
        let raw_finding = finding("suggestion", 10).to_string();
        let duplicate_evidence =
            raw_finding.replacen("\"evidence\":[", "\"evidence\":[],\"evidence\":[", 1);
        assert_ne!(duplicate_evidence, raw_finding);
        let nested_duplicate =
            format!("{{\"findings\":[{duplicate_evidence}],\"followup_artifacts\":[]}}");
        let envelope_duplicate =
            format!("{{\"findings\":[],\"findings\":[{raw_finding}],\"followup_artifacts\":[]}}");
        let inputs = parser_inputs(&[10], &[]);

        for response in [nested_duplicate, envelope_duplicate] {
            assert!(parse_fixture(&response, &inputs).is_err());
            assert!(
                salvage_response(&response, &inputs, Some(7), "collector-model", "v-test")
                    .unwrap()
                    .is_none()
            );
        }
    }

    #[test]
    fn salvage_bounds_drop_diagnostics_before_formatting() {
        let mut findings = vec![finding("suggestion", 10)];
        for id in 11..=(MAX_REVIEW_FINDINGS as i64 + 16) {
            let mut missing_evidence = finding("suggestion", id);
            missing_evidence.as_object_mut().unwrap().remove("evidence");
            findings.push(missing_evidence);
        }
        let inputs = parser_inputs(
            &(10..=(MAX_REVIEW_FINDINGS as i64 + 16)).collect::<Vec<_>>(),
            &[],
        );
        let salvaged = salvage_response(
            &response(findings, vec![]),
            &inputs,
            Some(7),
            "collector-model",
            "v-test",
        )
        .unwrap()
        .expect("the first valid finding makes the response salvageable");

        assert!(salvaged.dropped.len() <= MAX_SALVAGE_DROPS);
        assert!(salvaged.dropped.iter().any(|drop| {
            drop.contains(&format!("findings[{MAX_REVIEW_FINDINGS}]"))
                && drop.contains("additional entries omitted")
        }));
        let error = format_salvage_success(
            99,
            &QuorumError::Usage("x".repeat(MAX_SALVAGE_ERROR_BYTES)),
            &salvaged.dropped,
        );
        assert!(error.len() <= MAX_SALVAGE_ERROR_BYTES);
    }

    #[test]
    fn collector_protocol_accepts_valid_zero_artifact_interpretation() {
        let parsed = parse_fixture(
            r#"{"findings":[],"followup_artifacts":[]}"#,
            &parser_inputs(&[], &[]),
        )
        .unwrap();
        assert!(parsed.findings.is_empty());
        assert!(parsed.followup_artifacts.is_empty());
    }

    #[test]
    fn collector_protocol_accepts_single_artifact_and_stamps_relationships() {
        let parsed = parse_fixture(
            &response(vec![finding("suggestion", 10)], vec![artifact(10)]),
            &parser_inputs(&[10], &[]),
        )
        .unwrap();
        assert_eq!(parsed.findings.len(), 1);
        assert_eq!(parsed.findings[0].pr_number, 42);
        assert_eq!(parsed.findings[0].task_id, Some(7));
        assert_eq!(parsed.followup_artifacts.len(), 1);
        assert_eq!(parsed.followup_artifacts[0].pr_number(), 42);
        assert_eq!(parsed.followup_artifacts[0].ordinal(), 0);
        assert_eq!(
            parsed.followup_artifacts[0].technical_impact(),
            TechnicalImpact::Major
        );
    }

    #[test]
    fn collector_protocol_accepts_every_artifact_enum_value() {
        for impact in ["critical", "major", "minor", "nit"] {
            let mut value = artifact(10);
            value["technical_impact"] = serde_json::Value::String(impact.into());
            assert!(parse_fixture(
                &response(vec![finding("suggestion", 10)], vec![value]),
                &parser_inputs(&[10], &[]),
            )
            .is_ok());
        }
        for relationship in [
            "pre_existing",
            "out_of_scope",
            "threat_model_expansion",
            "defense_in_depth",
            "future_requirement",
            "design_debt",
        ] {
            let mut value = artifact(10);
            value["scope_relationship"] = serde_json::Value::String(relationship.into());
            assert!(parse_fixture(
                &response(vec![finding("suggestion", 10)], vec![value]),
                &parser_inputs(&[10], &[]),
            )
            .is_ok());
        }
    }

    #[test]
    fn collector_protocol_rejects_unknown_enum_values() {
        for (field, value) in [
            ("technical_impact", "severe"),
            ("scope_relationship", "adjacent"),
        ] {
            let mut candidate = artifact(10);
            candidate[field] = serde_json::Value::String(value.into());
            assert!(parse_fixture(
                &response(vec![finding("suggestion", 10)], vec![candidate]),
                &parser_inputs(&[10], &[]),
            )
            .is_err());
        }

        let mut candidate = artifact(10);
        candidate["evidence"][0]["kind"] = serde_json::json!("commit");
        assert!(parse_fixture(
            &response(vec![finding("suggestion", 10)], vec![candidate]),
            &parser_inputs(&[10], &[]),
        )
        .is_err());
    }

    #[test]
    fn collector_protocol_accepts_every_evidence_kind() {
        for kind in ["review", "review_comment", "issue_comment"] {
            let mut inputs = parser_inputs(&[10], &[10]);
            inputs.reviews_json = r#"[{"id":10}]"#.into();
            let mut source = finding("suggestion", 10);
            source["evidence"][0]["kind"] = serde_json::json!(kind);
            let mut candidate = artifact(10);
            candidate["evidence"][0]["kind"] = serde_json::json!(kind);
            assert!(parse_fixture(&response(vec![source], vec![candidate]), &inputs).is_ok());
        }
    }

    #[test]
    fn collector_protocol_rejects_unknown_finding_enum_values() {
        let inputs = parser_inputs(&[10], &[]);
        for (field, value) in [
            ("kind", "advisory"),
            ("severity", "moderate"),
            ("source_endpoint", "commits"),
            ("addressed_status", "fixed"),
        ] {
            let mut source = finding("suggestion", 10);
            source[field] = serde_json::json!(value);
            assert!(parse_fixture(&response(vec![source], vec![]), &inputs).is_err());
        }
    }

    #[test]
    fn collector_protocol_rejects_unknown_fields_at_every_level() {
        let inputs = parser_inputs(&[10], &[]);

        let mut envelope: serde_json::Value = serde_json::from_str(&response(
            vec![finding("suggestion", 10)],
            vec![artifact(10)],
        ))
        .unwrap();
        envelope["extra"] = serde_json::json!(true);
        assert!(parse_fixture(&envelope.to_string(), &inputs).is_err());

        let mut unknown_finding = finding("suggestion", 10);
        unknown_finding["extra"] = serde_json::json!(true);
        assert!(parse_fixture(
            &response(vec![unknown_finding], vec![artifact(10)]),
            &inputs
        )
        .is_err());

        let mut unknown_artifact = artifact(10);
        unknown_artifact["extra"] = serde_json::json!(true);
        assert!(parse_fixture(
            &response(vec![finding("suggestion", 10)], vec![unknown_artifact]),
            &inputs,
        )
        .is_err());

        let mut unknown_concern = artifact(10);
        unknown_concern["concern"]["extra"] = serde_json::json!(true);
        assert!(parse_fixture(
            &response(vec![finding("suggestion", 10)], vec![unknown_concern]),
            &inputs,
        )
        .is_err());

        let mut unknown_outcome = artifact(10);
        unknown_outcome["desired_outcome"]["extra"] = serde_json::json!(true);
        assert!(parse_fixture(
            &response(vec![finding("suggestion", 10)], vec![unknown_outcome]),
            &inputs,
        )
        .is_err());

        let mut unknown_evidence = artifact(10);
        unknown_evidence["evidence"][0]["extra"] = serde_json::json!(true);
        assert!(parse_fixture(
            &response(vec![finding("suggestion", 10)], vec![unknown_evidence]),
            &inputs,
        )
        .is_err());
    }

    #[test]
    fn collector_protocol_accepts_maximum_counts_and_bounds() {
        let ids = (1..=MAX_REVIEW_FINDINGS as i64).collect::<Vec<_>>();
        let findings = ids
            .iter()
            .map(|id| finding("suggestion", *id))
            .collect::<Vec<_>>();
        let mut artifacts = (0..MAX_FOLLOWUP_ARTIFACTS)
            .map(|_| artifact(1))
            .collect::<Vec<_>>();
        let trigger = "concurrent shutdown overlaps request handling";
        artifacts[0]["concern"]["failure_mode"] = serde_json::Value::String(
            "x".repeat(MAX_FOLLOWUP_TEXT_BYTES - " when ".len() - trigger.len()),
        );
        artifacts[0]["concern"]["trigger_or_assumption"] =
            serde_json::Value::String(trigger.into());
        for candidate in &mut artifacts {
            candidate["verification_expectations"] = serde_json::json!([
                "expectation one",
                "expectation two",
                "expectation three",
                "expectation four",
                "expectation five",
                "expectation six",
                "expectation seven",
                "expectation eight"
            ]);
        }
        let parsed =
            parse_fixture(&response(findings, artifacts), &parser_inputs(&ids, &[])).unwrap();
        assert_eq!(parsed.findings.len(), MAX_REVIEW_FINDINGS);
        assert_eq!(parsed.followup_artifacts.len(), MAX_FOLLOWUP_ARTIFACTS);
        assert_eq!(
            parsed.followup_artifacts[0]
                .verification_expectations()
                .as_slice()
                .len(),
            8
        );
    }

    #[test]
    fn collector_protocol_accepts_maximum_evidence_count() {
        let ids = (1..=128i64).collect::<Vec<_>>();
        let evidence = ids
            .iter()
            .map(|id| serde_json::json!({"kind": "review_comment", "id": id}))
            .collect::<Vec<_>>();
        let mut source = finding("suggestion", 1);
        source["evidence"] = serde_json::Value::Array(evidence.clone());
        let mut candidate = artifact(1);
        candidate["evidence"] = serde_json::Value::Array(evidence);
        let parsed = parse_fixture(
            &response(vec![source], vec![candidate]),
            &parser_inputs(&ids, &[]),
        )
        .unwrap();
        assert_eq!(
            parsed.followup_artifacts[0].evidence_ids().as_slice().len(),
            128
        );
    }

    #[test]
    fn collector_protocol_rejects_evidence_absent_from_fetched_input() {
        assert!(parse_fixture(
            &response(vec![finding("suggestion", 10)], vec![artifact(10)]),
            &parser_inputs(&[11], &[]),
        )
        .is_err());
    }

    #[test]
    fn collector_protocol_uses_pre_truncation_evidence_index() {
        let mut inputs = parser_inputs(&[], &[]);
        inputs.review_comments_json = "[{\"id\":10}\n... [truncated 200 bytes]".into();
        inputs.fetched_evidence = Some(vec![review_findings::EvidenceId {
            kind: "review_comment".into(),
            id: 10,
        }]);
        assert!(parse_fixture(
            &response(vec![finding("suggestion", 10)], vec![artifact(10)]),
            &inputs,
        )
        .is_ok());
    }

    #[test]
    fn fetched_evidence_streams_paginated_records_without_nested_payload_ids() {
        let large_body = "x".repeat(MAX_PAYLOAD_BYTES * 2);
        let reviews = format!(
            r#"[[{{"id":10,"body":{},"nested":{{"id":999}}}}],[{{"id":11}}]]"#,
            serde_json::to_string(&large_body).unwrap()
        );
        let evidence = fetched_evidence_from_json(&reviews, "[]", "[]").unwrap();
        assert_eq!(evidence.len(), 2);
        assert!(evidence.contains(&(EvidenceKind::Review, 10)));
        assert!(evidence.contains(&(EvidenceKind::Review, 11)));
        assert!(!evidence.contains(&(EvidenceKind::Review, 999)));
    }

    #[test]
    fn fetched_evidence_rejects_record_overrun_at_streaming_boundary() {
        let records = std::iter::repeat_n(r#"{"id":1}"#, MAX_FETCHED_EVIDENCE_RECORDS + 1)
            .collect::<Vec<_>>()
            .join(",");
        let reviews = format!("[{records}]");
        let error = fetched_evidence_from_json(&reviews, "[]", "[]").unwrap_err();
        assert!(error
            .to_string()
            .contains("fetched evidence exceeds bounded record count"));
    }

    #[test]
    fn fetched_evidence_rejects_oversized_input_before_json_parsing() {
        let oversized_malformed = "[".repeat(MAX_FETCHED_EVIDENCE_JSON_BYTES + 1);
        let error = fetched_evidence_from_json(&oversized_malformed, "[]", "[]").unwrap_err();
        assert!(error
            .to_string()
            .contains("fetched evidence JSON exceeds bounded input size"));
    }

    #[test]
    fn fetched_evidence_rejects_unexpected_array_nesting() {
        let error = fetched_evidence_from_json("[[[{\"id\":1}]]]", "[]", "[]").unwrap_err();
        assert!(error
            .to_string()
            .contains("fetched evidence exceeds bounded array depth"));
    }

    #[test]
    fn collector_protocol_rejects_artifact_without_suggestion_source() {
        assert!(parse_fixture(
            &response(vec![finding("blocking", 10)], vec![artifact(10)]),
            &parser_inputs(&[10], &[]),
        )
        .is_err());
    }

    #[test]
    fn collector_protocol_disambiguates_mixed_validity_findings_with_shared_evidence() {
        let inputs = parser_inputs(&[10], &[]);
        let mut invalid = finding("suggestion", 10);
        invalid["addressed_status"] = serde_json::json!("addressed");
        let valid = finding("suggestion", 10);

        let mut valid_artifact = artifact(10);
        valid_artifact["source_finding_index"] = serde_json::json!(1);
        assert!(parse_fixture(
            &response(vec![invalid.clone(), valid.clone()], vec![valid_artifact]),
            &inputs,
        )
        .is_ok());

        let invalid_artifact = artifact(10);
        assert!(parse_fixture(
            &response(vec![invalid, valid], vec![invalid_artifact]),
            &inputs,
        )
        .is_err());
    }

    #[test]
    fn collector_protocol_rejects_invalid_source_finding_references() {
        let inputs = parser_inputs(&[10], &[]);
        for invalid_index in [
            serde_json::json!(-1),
            serde_json::json!(1),
            serde_json::json!("0"),
        ] {
            let mut candidate = artifact(10);
            candidate["source_finding_index"] = invalid_index;
            assert!(parse_fixture(
                &response(vec![finding("suggestion", 10)], vec![candidate]),
                &inputs,
            )
            .is_err());
        }

        let mut missing = artifact(10);
        missing
            .as_object_mut()
            .unwrap()
            .remove("source_finding_index");
        assert!(parse_fixture(
            &response(vec![finding("suggestion", 10)], vec![missing]),
            &inputs,
        )
        .is_err());
    }

    #[test]
    fn collector_protocol_requires_evidence_shared_with_selected_source() {
        let inputs = parser_inputs(&[10, 11], &[]);
        let evidence_match = finding("suggestion", 10);
        let selected_without_match = finding("suggestion", 11);
        let mut candidate = artifact(10);
        candidate["source_finding_index"] = serde_json::json!(1);

        assert!(parse_fixture(
            &response(
                vec![evidence_match, selected_without_match],
                vec![candidate]
            ),
            &inputs,
        )
        .is_err());
    }

    #[test]
    fn collector_protocol_rejects_fixed_withdrawn_or_invalid_sources() {
        let inputs = parser_inputs(&[10], &[]);
        let mut fixed = finding("suggestion", 10);
        fixed["addressed_status"] = serde_json::json!("addressed");
        assert!(parse_fixture(&response(vec![fixed], vec![artifact(10)]), &inputs).is_err());

        // A reviewer can independently retract a suggestion without any
        // author pushback. That final state must be representable and rejected.
        let mut withdrawn = finding("suggestion", 10);
        withdrawn["addressed_status"] = serde_json::json!("withdrawn");
        assert!(parse_fixture(&response(vec![withdrawn], vec![artifact(10)]), &inputs).is_err());

        let mut accepted_as_invalid = finding("suggestion", 10);
        accepted_as_invalid["author_pushback"] = serde_json::json!(true);
        accepted_as_invalid["pushback_accepted"] = serde_json::json!(true);
        assert!(parse_fixture(
            &response(vec![accepted_as_invalid], vec![artifact(10)]),
            &inputs,
        )
        .is_err());
    }

    #[test]
    fn collector_protocol_preserves_withdrawn_finding_without_artifact() {
        let inputs = parser_inputs(&[10], &[]);
        let mut withdrawn = finding("suggestion", 10);
        withdrawn["addressed_status"] = serde_json::json!("withdrawn");

        let parsed = parse_fixture(&response(vec![withdrawn], vec![]), &inputs).unwrap();
        assert_eq!(
            parsed.findings[0].addressed_status.as_deref(),
            Some("withdrawn")
        );
        assert!(parsed.followup_artifacts.is_empty());
    }

    #[test]
    fn collector_protocol_rejects_unstructured_vague_concern_or_desired_outcome() {
        let inputs = parser_inputs(&[10], &[]);
        for field in ["concern", "desired_outcome"] {
            for vague_text in [
                "Make code better",
                "Improve reliability",
                "Better reliability.",
                "Improve queue reliability",
                "Queue reliability should improve",
                "The queue should be more reliable",
            ] {
                let mut candidate = artifact(10);
                candidate[field] = serde_json::json!(vague_text);
                assert!(
                    parse_fixture(
                        &response(vec![finding("suggestion", 10)], vec![candidate]),
                        &inputs,
                    )
                    .is_err(),
                    "{field} accepted vague text: {vague_text}"
                );
            }
        }

        let mut incomplete_concern = artifact(10);
        incomplete_concern["concern"] =
            serde_json::json!({"failure_mode": "Queue reliability should improve"});
        assert!(parse_fixture(
            &response(vec![finding("suggestion", 10)], vec![incomplete_concern]),
            &inputs,
        )
        .is_err());

        let mut incomplete_outcome = artifact(10);
        incomplete_outcome["desired_outcome"] =
            serde_json::json!({"observable_behavior": "The queue should be more reliable"});
        assert!(parse_fixture(
            &response(vec![finding("suggestion", 10)], vec![incomplete_outcome]),
            &inputs,
        )
        .is_err());
    }

    #[test]
    fn collector_protocol_accepts_concise_concrete_concern_and_outcome() {
        let inputs = parser_inputs(&[10], &[]);
        let mut candidate = artifact(10);
        candidate["concern"]["failure_mode"] = serde_json::json!("Requests deadlock");
        candidate["concern"]["trigger_or_assumption"] =
            serde_json::json!("Concurrent shutdown overlaps request handling");
        candidate["desired_outcome"]["observable_behavior"] =
            serde_json::json!("Requests complete");
        candidate["desired_outcome"]["observation_condition"] =
            serde_json::json!("The retry resumes after shutdown");
        let parsed = parse_fixture(
            &response(vec![finding("suggestion", 10)], vec![candidate]),
            &inputs,
        )
        .unwrap();
        assert_eq!(
            parsed.followup_artifacts[0].concern(),
            "Requests deadlock when Concurrent shutdown overlaps request handling"
        );
        assert_eq!(
            parsed.followup_artifacts[0].desired_outcome(),
            "Requests complete when The retry resumes after shutdown"
        );
    }

    #[test]
    fn collector_protocol_rejects_duplicate_artifact_evidence() {
        let mut candidate = artifact(10);
        candidate["evidence"] = serde_json::json!([
            {"kind": "review_comment", "id": 10},
            {"kind": "review_comment", "id": 10}
        ]);
        assert!(parse_fixture(
            &response(vec![finding("suggestion", 10)], vec![candidate]),
            &parser_inputs(&[10], &[]),
        )
        .is_err());
    }

    #[test]
    fn collector_protocol_rejects_evidence_count_overrun() {
        let ids = (1..=129i64).collect::<Vec<_>>();
        let evidence = ids
            .iter()
            .map(|id| serde_json::json!({"kind": "review_comment", "id": id}))
            .collect::<Vec<_>>();
        let mut candidate = artifact(1);
        candidate["evidence"] = serde_json::Value::Array(evidence);
        assert!(parse_fixture(
            &response(vec![finding("suggestion", 1)], vec![candidate]),
            &parser_inputs(&ids, &[]),
        )
        .is_err());
    }

    #[test]
    fn collector_protocol_rejects_malformed_json() {
        assert!(parse_fixture(
            r#"{"findings":[],"followup_artifacts":[}"#,
            &parser_inputs(&[], &[]),
        )
        .is_err());
    }

    #[test]
    fn collector_protocol_rejects_count_overruns() {
        let too_many_findings = (0..=MAX_REVIEW_FINDINGS)
            .map(|_| finding("suggestion", 10))
            .collect();
        assert!(parse_fixture(
            &response(too_many_findings, vec![]),
            &parser_inputs(&[10], &[]),
        )
        .is_err());

        let too_many_artifacts = (0..=MAX_FOLLOWUP_ARTIFACTS).map(|_| artifact(10)).collect();
        assert!(parse_fixture(
            &response(vec![finding("suggestion", 10)], too_many_artifacts),
            &parser_inputs(&[10], &[]),
        )
        .is_err());
    }

    #[test]
    fn collector_protocol_rejects_each_overlong_artifact_string() {
        let inputs = parser_inputs(&[10], &[]);
        for field in ["non_blocking_reason", "affected_behavior"] {
            let mut candidate = artifact(10);
            candidate[field] = serde_json::Value::String("x".repeat(MAX_FOLLOWUP_TEXT_BYTES + 1));
            assert!(parse_fixture(
                &response(vec![finding("suggestion", 10)], vec![candidate]),
                &inputs,
            )
            .is_err());
        }
        for (field, component) in [
            ("concern", "failure_mode"),
            ("concern", "trigger_or_assumption"),
            ("desired_outcome", "observable_behavior"),
            ("desired_outcome", "observation_condition"),
        ] {
            let mut candidate = artifact(10);
            candidate[field][component] =
                serde_json::Value::String("x".repeat(MAX_FOLLOWUP_TEXT_BYTES + 1));
            assert!(parse_fixture(
                &response(vec![finding("suggestion", 10)], vec![candidate]),
                &inputs,
            )
            .is_err());
        }
    }

    #[test]
    fn collector_protocol_rejects_aggregate_artifact_overrun() {
        let mut candidate = artifact(10);
        for field in ["non_blocking_reason", "affected_behavior"] {
            candidate[field] = serde_json::Value::String("x".repeat(8_000));
        }
        for (field, component) in [
            ("concern", "failure_mode"),
            ("concern", "trigger_or_assumption"),
            ("desired_outcome", "observable_behavior"),
            ("desired_outcome", "observation_condition"),
        ] {
            candidate[field][component] = serde_json::Value::String("x".repeat(3_900));
        }
        candidate["verification_expectations"] = serde_json::Value::Array(
            (0..8)
                .map(|_| serde_json::Value::String("x".repeat(5_000)))
                .collect(),
        );
        assert!(parse_fixture(
            &response(vec![finding("suggestion", 10)], vec![candidate]),
            &parser_inputs(&[10], &[]),
        )
        .is_err());
    }

    #[test]
    fn collector_protocol_rejects_verification_list_bounds() {
        let inputs = parser_inputs(&[10], &[]);
        for expectations in [
            Vec::<serde_json::Value>::new(),
            (0..9).map(|_| serde_json::json!("test")).collect(),
        ] {
            let mut candidate = artifact(10);
            candidate["verification_expectations"] = serde_json::Value::Array(expectations);
            assert!(parse_fixture(
                &response(vec![finding("suggestion", 10)], vec![candidate]),
                &inputs,
            )
            .is_err());
        }

        let mut candidate = artifact(10);
        candidate["verification_expectations"] =
            serde_json::json!(["x".repeat(MAX_FOLLOWUP_TEXT_BYTES + 1)]);
        assert!(parse_fixture(
            &response(vec![finding("suggestion", 10)], vec![candidate]),
            &inputs,
        )
        .is_err());
    }

    fn live_request(
        dir: &std::path::Path,
        db: &std::path::Path,
        pr: i64,
        task_id: Option<i64>,
        force_fail: bool,
    ) -> CollectionRequest {
        let mut env_vars = Vec::new();
        if force_fail {
            env_vars.push(("FAKE_AGENT_COLLECTOR_FAIL".to_string(), "1".to_string()));
        }
        CollectionRequest {
            pr_number: pr,
            task_id,
            repo_slug: None,
            db_path: db.to_path_buf(),
            repo_dir: dir.to_path_buf(),
            agent_bin: Some(fake_agent_path().to_string_lossy().to_string()),
            bare_agent: true,
            collector_provider: AgentKind::for_model(CLASSIFIER_MODEL).unwrap().to_string(),
            collector_runner: AgentKind::for_model(CLASSIFIER_MODEL).unwrap().to_string(),
            collector_model: CLASSIFIER_MODEL.to_string(),
            collector_effort: CLASSIFIER_EFFORT.to_string(),
            role_assignment_id: None,
            codex_sandbox: "danger-full-access".to_string(),
            env_vars,
            tracker: None,
            routing: None,
            external_runner: None,
            credentials: Arc::new(LocalDefaultCredentialSource::new(None)),
        }
    }

    async fn run_live(request: &CollectionRequest) -> Result<CollectionOutcome> {
        run_collection_with_inputs(request, synthetic_inputs(request.pr_number), 1000).await
    }

    /// A collection request whose primary route is a Codex profile and whose
    /// optional alternate is the Claude-protocol fake agent.
    #[cfg(unix)]
    fn routed_collector_request(
        dir: &std::path::Path,
        db: &std::path::Path,
        pr: i64,
        codex_bin: &std::path::Path,
        claude_bin: Option<&std::path::Path>,
    ) -> CollectionRequest {
        use quorum_core::role_assignments::{AssignmentRequest, ValidatedPool, WeightedProfile};

        let codex = ModelProfile {
            id: "terra".into(),
            provider: "codex".into(),
            runner: "codex".into(),
            model: "gpt-5.6-terra".into(),
            effort: "high".into(),
        };
        let claude = ModelProfile {
            id: "haiku".into(),
            provider: "claude".into(),
            runner: "claude".into(),
            model: CLASSIFIER_MODEL.into(),
            effort: CLASSIFIER_EFFORT.into(),
        };
        let mut agent_bins = HashMap::from([(
            codex.id.clone(),
            Some(codex_bin.to_string_lossy().into_owned()),
        )]);
        let mut profiles = vec![WeightedProfile {
            profile: codex.clone(),
            percent: if claude_bin.is_some() { 99 } else { 100 },
        }];
        if let Some(bin) = claude_bin {
            agent_bins.insert(claude.id.clone(), Some(bin.to_string_lossy().into_owned()));
            profiles.push(WeightedProfile {
                profile: claude,
                percent: 1,
            });
        }
        let pool = ValidatedPool {
            pool_key: "collector".into(),
            policy_generation: "generation-1".into(),
            profiles,
        };
        let assignment = {
            let mut conn = db::open(db).unwrap();
            quorum_core::role_assignments::assign_or_get_with_seed(
                &mut conn,
                &AssignmentRequest {
                    responsibility_key: format!("collector:pr:{pr}"),
                    task_id: None,
                    pr_number: Some(pr),
                    role: "collector".into(),
                    review_stage: None,
                    complexity: None,
                },
                &pool,
                7,
                1,
            )
            .unwrap()
        };
        assert_eq!(assignment.provider, "codex");
        let mut request = CollectionRequest::new(
            pr,
            None,
            None,
            db.to_path_buf(),
            dir.to_path_buf(),
            agent_bins[&codex.id].clone(),
            true,
        )
        .with_collector(
            codex.provider.clone(),
            codex.runner.clone(),
            codex.model.clone(),
            codex.effort.clone(),
            "danger-full-access",
        );
        request.role_assignment_id = Some(assignment.id);
        request.routing = Some(CollectorRouting {
            route: super::super::role_failover::RoleRoute {
                assignment,
                pool,
                profile: codex,
            },
            agent_bins,
        });
        request
    }

    #[cfg(unix)]
    fn write_collector_provider(
        dir: &std::path::Path,
        name: &str,
        lines: &[serde_json::Value],
        read_turn: bool,
    ) -> (std::path::PathBuf, std::path::PathBuf) {
        use std::os::unix::fs::PermissionsExt;

        let transcript = dir.join(format!("{name}.jsonl"));
        let body: String = lines.iter().map(|line| format!("{line}\n")).collect();
        std::fs::write(&transcript, body).unwrap();
        let runs = dir.join(format!("{name}-runs"));
        let path = dir.join(name);
        std::fs::write(
            &path,
            format!(
                "#!/bin/sh\nprintf x >> '{}'\n{}/bin/cat '{}'\nexit 1\n",
                runs.display(),
                if read_turn {
                    "IFS= read -r _turn\n"
                } else {
                    ""
                },
                transcript.display()
            ),
        )
        .unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
        (path, runs)
    }

    #[cfg(unix)]
    fn codex_over_usage_limit(dir: &std::path::Path) -> (std::path::PathBuf, std::path::PathBuf) {
        let message = "You have hit your usage limit";
        write_collector_provider(
            dir,
            "codex",
            &[
                serde_json::json!({"type":"error","message":message}),
                serde_json::json!({"type":"turn.failed","error":{"message":message}}),
            ],
            false,
        )
    }

    fn collector_alerts(db: &std::path::Path) -> Vec<String> {
        let conn = db::open(db).unwrap();
        let mut statement = conn
            .prepare("SELECT body FROM messages WHERE kind='alert' AND recipient='owner'")
            .unwrap();
        let rows = statement
            .query_map([], |row| row.get::<_, String>(0))
            .unwrap();
        rows.collect::<rusqlite::Result<Vec<_>>>().unwrap()
    }

    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn collector_provider_outage_moves_to_the_second_profile_and_collects() {
        let dir = setup_git_dir();
        let db = dir.path().join("q.db");
        let _ = db::open(&db).unwrap();
        let (codex, codex_runs) = codex_over_usage_limit(dir.path());
        let (claude, claude_runs) = write_collector_provider(
            dir.path(),
            "claude",
            &[serde_json::json!({
                "type":"result",
                "is_error":false,
                "result":response(vec![finding("blocking", 101)], vec![]),
            })],
            true,
        );
        let request = routed_collector_request(dir.path(), &db, 420, &codex, Some(&claude));

        let outcome = run_live(&request).await.unwrap();

        assert_eq!(outcome.status, RunStatus::Success);
        assert_eq!(outcome.findings_count, 1);
        assert_eq!(std::fs::read(&codex_runs).unwrap().len(), 1);
        assert_eq!(std::fs::read(&claude_runs).unwrap().len(), 1);
        let conn = db::open(&db).unwrap();
        let run = review_findings::get_run(&conn, 420).unwrap().unwrap();
        assert_eq!(run.status, RunStatus::Success);
        assert_eq!(
            run.collector_model, CLASSIFIER_MODEL,
            "the run row must name the route that produced it"
        );
        assert_eq!(
            run.role_assignment_id, None,
            "the assignment names the failed route"
        );
        let attempts = quorum_core::routing_attempts::list(&conn, "collector:pr:420").unwrap();
        assert_eq!(attempts.len(), 1);
        assert_eq!(attempts[0].profile.id, "terra");
        assert_eq!(
            attempts[0].failure_disposition,
            Some(super::super::runner::FailureDisposition::ProviderUnavailable)
        );
        assert!(collector_alerts(&db).is_empty());
    }

    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn collector_single_provider_pool_alerts_once_and_records_a_failed_run() {
        let dir = setup_git_dir();
        let db = dir.path().join("q.db");
        let _ = db::open(&db).unwrap();
        let (codex, codex_runs) = codex_over_usage_limit(dir.path());
        let request = routed_collector_request(dir.path(), &db, 421, &codex, None);

        for attempt in 1..=2 {
            let error = run_live(&request).await.unwrap_err();
            assert!(error.to_string().contains("collector classifier failed"));
            assert_eq!(
                std::fs::read(&codex_runs).unwrap().len(),
                attempt,
                "each collection runs the only route exactly once"
            );
        }

        let alerts = collector_alerts(&db);
        assert_eq!(alerts.len(), 1, "{alerts:?}");
        assert!(alerts[0].contains("collector blocked"), "{alerts:?}");
        assert!(alerts[0].contains("[routing.collector]"), "{alerts:?}");
        assert!(alerts[0].contains("dead-letters after 5"), "{alerts:?}");
        assert!(!alerts[0].contains("stays pending"), "{alerts:?}");
        let conn = db::open(&db).unwrap();
        let run = review_findings::get_run(&conn, 421).unwrap().unwrap();
        assert_eq!(run.status, RunStatus::Failed);
        assert_eq!(run.collector_model, "gpt-5.6-terra");
        assert_eq!(
            run.role_assignment_id, request.role_assignment_id,
            "a failure on the assigned route keeps its assignment link"
        );
    }

    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn collector_with_both_providers_unavailable_runs_each_route_once() {
        let dir = setup_git_dir();
        let db = dir.path().join("q.db");
        let _ = db::open(&db).unwrap();
        let (codex, codex_runs) = codex_over_usage_limit(dir.path());
        let (claude, claude_runs) = write_collector_provider(
            dir.path(),
            "claude",
            &[
                serde_json::json!({
                    "type":"assistant","error":"credit_balance_too_low",
                    "message":{"content":[]}
                }),
                serde_json::json!({
                    "type":"result","is_error":true,"result":"Credit balance is too low"
                }),
            ],
            true,
        );
        let request = routed_collector_request(dir.path(), &db, 422, &codex, Some(&claude));

        run_live(&request).await.unwrap_err();

        assert_eq!(std::fs::read(&codex_runs).unwrap().len(), 1);
        assert_eq!(std::fs::read(&claude_runs).unwrap().len(), 1);
        let conn = db::open(&db).unwrap();
        let run = review_findings::get_run(&conn, 422).unwrap().unwrap();
        assert_eq!(run.status, RunStatus::Failed);
        assert_eq!(run.collector_model, CLASSIFIER_MODEL);
        assert_eq!(
            quorum_core::routing_attempts::list(&conn, "collector:pr:422")
                .unwrap()
                .len(),
            2
        );
        let alerts = collector_alerts(&db);
        assert_eq!(alerts.len(), 1, "{alerts:?}");
        assert!(alerts[0].contains("every provider"), "{alerts:?}");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn live_parse_failure_requests_one_repair_and_stores_repaired_response() {
        let dir = setup_git_dir();
        let db = dir.path().join("q.db");
        let _ = db::open(&db).unwrap();
        let prompt_log = dir.path().join("collector-prompts.jsonl");
        let mut missing_evidence = finding("blocking", 101);
        missing_evidence.as_object_mut().unwrap().remove("evidence");
        let mut request = live_request(dir.path(), &db, 410, Some(7), false);
        request.env_vars.extend([
            (
                "FAKE_AGENT_COLLECTOR_RESPONSE".to_string(),
                response(vec![missing_evidence], vec![]),
            ),
            (
                "FAKE_AGENT_COLLECTOR_REPAIR_RESPONSE".to_string(),
                response(vec![finding("blocking", 101)], vec![]),
            ),
            (
                "FAKE_AGENT_PROMPT_LOG".to_string(),
                prompt_log.to_string_lossy().to_string(),
            ),
        ]);

        let outcome = run_live(&request).await.unwrap();
        assert_eq!(outcome.status, RunStatus::Success);
        assert_eq!(outcome.findings_count, 1);
        assert!(outcome.error.is_none());

        let prompts = std::fs::read_to_string(&prompt_log).unwrap();
        assert_eq!(
            prompts.matches("## Response repair").count(),
            1,
            "one malformed response gets exactly one repair turn"
        );
        assert!(prompts.contains("missing field `evidence`"));

        let conn = db::open(&db).unwrap();
        let run = review_findings::get_run(&conn, 410).unwrap().unwrap();
        assert_eq!(run.status, RunStatus::Success);
        assert_eq!(run.findings_count, 1);
        assert!(run.error.is_none());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn oversized_response_fails_before_repair_or_salvage() {
        let dir = setup_git_dir();
        let db = dir.path().join("q.db");
        let _ = db::open(&db).unwrap();
        let prompt_log = dir.path().join("collector-prompts.jsonl");
        let mut request = live_request(dir.path(), &db, 413, Some(7), false);
        request.env_vars.extend([
            (
                "FAKE_AGENT_COLLECTOR_RESPONSE".to_string(),
                "x".repeat(MAX_COLLECTOR_RESPONSE_BYTES + 1),
            ),
            (
                "FAKE_AGENT_PROMPT_LOG".to_string(),
                prompt_log.to_string_lossy().to_string(),
            ),
        ]);

        let error = run_live(&request).await.unwrap_err();
        assert!(error
            .to_string()
            .contains("collector response exceeded 64 KiB"));

        let prompts = std::fs::read_to_string(&prompt_log).unwrap();
        assert_eq!(
            prompts.matches("## Response repair").count(),
            0,
            "an oversized primary response must not be retained in a repair prompt"
        );

        let conn = db::open(&db).unwrap();
        let run = review_findings::get_run(&conn, 413).unwrap().unwrap();
        assert_eq!(run.status, RunStatus::Failed);
        assert_eq!(run.findings_count, 0);
        assert!(run
            .error
            .as_deref()
            .unwrap()
            .contains("collector response exceeded 64 KiB"));
        assert!(review_findings::list_for_pr(&conn, 413).unwrap().is_empty());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn live_unrepaired_response_salvages_valid_findings_and_records_drops() {
        let dir = setup_git_dir();
        let db = dir.path().join("q.db");
        let _ = db::open(&db).unwrap();
        let mut missing_evidence = finding("suggestion", 101);
        missing_evidence.as_object_mut().unwrap().remove("evidence");
        let mut artifact_for_dropped_finding = artifact(101);
        artifact_for_dropped_finding["source_finding_index"] = serde_json::json!(1);
        let malformed = response(
            vec![finding("suggestion", 101), missing_evidence],
            vec![artifact(101), artifact_for_dropped_finding],
        );
        let mut request = live_request(dir.path(), &db, 411, Some(7), false);
        request.env_vars.extend([
            (
                "FAKE_AGENT_COLLECTOR_RESPONSE".to_string(),
                malformed.clone(),
            ),
            (
                "FAKE_AGENT_COLLECTOR_REPAIR_RESPONSE".to_string(),
                malformed,
            ),
        ]);

        let outcome = run_live(&request).await.unwrap();
        assert_eq!(outcome.status, RunStatus::Success);
        assert_eq!(outcome.findings_count, 1);
        let error = outcome.error.as_deref().unwrap();
        assert!(error.contains("findings[1]"));
        assert!(error.contains("followup_artifacts[1]"));
        assert!(error.contains("source finding index 1 was dropped"));

        let conn = db::open(&db).unwrap();
        let run = review_findings::get_run(&conn, 411).unwrap().unwrap();
        assert_eq!(run.status, RunStatus::Success);
        assert_eq!(run.findings_count, 1);
        assert_eq!(run.error.as_deref(), outcome.error.as_deref());
        assert_eq!(review_findings::list_for_pr(&conn, 411).unwrap().len(), 1);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn live_fully_invalid_response_records_failure_after_repair() {
        let dir = setup_git_dir();
        let db = dir.path().join("q.db");
        let _ = db::open(&db).unwrap();
        let mut missing_evidence = finding("blocking", 101);
        missing_evidence.as_object_mut().unwrap().remove("evidence");
        let malformed = response(vec![missing_evidence], vec![]);
        let mut request = live_request(dir.path(), &db, 412, Some(7), false);
        request.env_vars.extend([
            (
                "FAKE_AGENT_COLLECTOR_RESPONSE".to_string(),
                malformed.clone(),
            ),
            (
                "FAKE_AGENT_COLLECTOR_REPAIR_RESPONSE".to_string(),
                malformed,
            ),
        ]);

        assert!(run_live(&request).await.is_err());

        let conn = db::open(&db).unwrap();
        let run = review_findings::get_run(&conn, 412).unwrap().unwrap();
        assert_eq!(run.status, RunStatus::Failed);
        assert_eq!(run.findings_count, 0);
        assert!(run
            .error
            .as_deref()
            .unwrap()
            .contains("missing field `evidence`"));
        assert!(review_findings::list_for_pr(&conn, 412).unwrap().is_empty());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn live_positive_run_stores_findings_and_run_row() {
        let dir = setup_git_dir();
        let db = dir.path().join("q.db");
        let conn = db::open(&db).unwrap();
        conn.execute(
            "INSERT INTO role_assignments(
                 id,responsibility_key,task_id,pr_number,role,profile_id,
                 provider,runner,model,effort,pool_key,policy_generation,created_at)
             VALUES (77,'collector:pr:42',7,42,'collector','profile',
                     'claude','claude',?1,?2,'collector','g1',1)",
            rusqlite::params![CLASSIFIER_MODEL, CLASSIFIER_EFFORT],
        )
        .unwrap();
        drop(conn);
        let mut request = live_request(dir.path(), &db, 42, Some(7), false);
        request.role_assignment_id = Some(77);

        let outcome = run_live(&request)
            .await
            .expect("fake-agent should produce a valid collector response");
        assert_eq!(outcome.findings_count, 2);
        assert_eq!(outcome.status, RunStatus::Success);

        let conn = db::open(&db).unwrap();
        let run = review_findings::get_run(&conn, 42).unwrap().unwrap();
        assert_eq!(run.status, RunStatus::Success);
        assert_eq!(run.findings_count, 2);
        assert!(run.error.is_none());
        assert_eq!(run.collector_version, COLLECTOR_VERSION);
        assert_eq!(run.role_assignment_id, Some(77));
        assert!(run.completed_at.is_some());

        let findings = review_findings::list_for_pr(&conn, 42).unwrap();
        assert_eq!(findings.len(), 2);

        // First finding: blocking + addressed, evidence -> review_comment#101.
        assert_eq!(findings[0].kind, "blocking");
        assert_eq!(findings[0].addressed_status.as_deref(), Some("addressed"));
        assert_eq!(findings[0].evidence[0].kind, "review_comment");
        assert_eq!(findings[0].evidence[0].id, 101);
        assert_eq!(findings[0].task_id, Some(7));
        assert!(findings[0].collector_model.is_some());
        assert_eq!(
            findings[0].collector_version.as_deref(),
            Some(COLLECTOR_VERSION)
        );

        // Second: suggestion, pushback accepted, evidence -> issue_comment#202.
        assert_eq!(findings[1].kind, "suggestion");
        assert!(findings[1].author_pushback);
        assert_eq!(findings[1].pushback_accepted, Some(true));
        assert_eq!(findings[1].evidence[0].kind, "issue_comment");
        assert_eq!(findings[1].evidence[0].id, 202);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn live_negative_classifier_failure_records_failed_run_no_findings() {
        let dir = setup_git_dir();
        let db = dir.path().join("q.db");
        let _ = db::open(&db).unwrap();
        // Insert a "merged/done" task marker to prove the collector never
        // touches the lifecycle. We just record the pre-state and re-assert
        // it after the failure.
        {
            let mut conn = db::open(&db).unwrap();
            let tid = quorum_core::tasks::create(
                &mut conn,
                "system",
                "test-task",
                None,
                0,
                None,
                None,
                None,
                None,
                100,
            )
            .unwrap();
            assert!(tid > 0);
            // NOTE: we don't run the full lifecycle here — we just need proof
            // that the task row exists unchanged after the collector fails.
        }

        let request = live_request(dir.path(), &db, 88, Some(1), true);
        let result = run_live(&request).await;

        assert!(
            result.is_err(),
            "collector must surface classifier failure to caller"
        );

        let conn = db::open(&db).unwrap();

        // Failed run row exists and is loudly retryable.
        let run = review_findings::get_run(&conn, 88).unwrap().unwrap();
        assert_eq!(run.status, RunStatus::Failed);
        assert_eq!(run.findings_count, 0);
        assert!(run.error.is_some());

        // No findings written on failure — the analytics table stays clean.
        let findings = review_findings::list_for_pr(&conn, 88).unwrap();
        assert!(findings.is_empty());

        // errors table row logged.
        let n: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM errors WHERE source='review-collector'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert!(n >= 1);

        // Task row still exists unchanged — the collector NEVER touches tasks.
        let task_count: i64 = conn
            .query_row("SELECT COUNT(*) FROM tasks", [], |r| r.get(0))
            .unwrap();
        assert_eq!(task_count, 1, "collector must not delete/modify tasks");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn live_idempotent_retry_no_duplicates() {
        let dir = setup_git_dir();
        let db = dir.path().join("q.db");
        let _ = db::open(&db).unwrap();
        let request = live_request(dir.path(), &db, 200, Some(9), false);

        run_live(&request).await.unwrap();
        run_live(&request).await.unwrap();

        let conn = db::open(&db).unwrap();
        let run_count: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM review_collection_runs WHERE pr_number=?1",
                rusqlite::params![200i64],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(run_count, 1);

        let findings_count: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM review_findings WHERE pr_number=?1",
                rusqlite::params![200i64],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(findings_count, 2);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn live_failure_then_retry_success_replaces_state() {
        let dir = setup_git_dir();
        let db = dir.path().join("q.db");
        let _ = db::open(&db).unwrap();

        // First attempt: force failure.
        let fail_request = live_request(dir.path(), &db, 301, Some(11), true);
        let _ = run_live(&fail_request).await;

        {
            let conn = db::open(&db).unwrap();
            let run = review_findings::get_run(&conn, 301).unwrap().unwrap();
            assert_eq!(run.status, RunStatus::Failed);
        }

        // Second attempt: success (no fail env). UPSERT flips the row.
        let ok_request = live_request(dir.path(), &db, 301, Some(11), false);
        run_live(&ok_request).await.expect("retry succeeds");

        let conn = db::open(&db).unwrap();
        let run = review_findings::get_run(&conn, 301).unwrap().unwrap();
        assert_eq!(run.status, RunStatus::Success);
        assert_eq!(run.findings_count, 2);
        assert!(run.error.is_none());
    }

    // ------------------------------------------------------------------
    // Repo-targeting + pagination unit tests (#126). `gh api` does not
    // accept `-R`; the collector routes explicit repo overrides via
    // `GH_REPO` env and adds `--paginate --slurp` for list endpoints so
    // GitHub cannot silently truncate at page 1.
    // ------------------------------------------------------------------

    #[test]
    fn build_gh_api_args_never_uses_dash_r_flag() {
        // Regression for the installed-gh failure mode: `gh api -R owner/name`
        // → "unknown shorthand flag: R". If this constant slipped back into the
        // argv, every collector run would fail before the classifier boots.
        let args = build_gh_api_args("repos/{owner}/{repo}/pulls/42", false);
        assert!(
            !args.iter().any(|a| a == "-R" || a == "--repo"),
            "gh api argv must not carry -R/--repo (unsupported); saw {args:?}"
        );
        assert_eq!(args[0], "api");
        assert!(args.iter().any(|a| a == "repos/{owner}/{repo}/pulls/42"));
    }

    #[test]
    fn build_gh_api_args_paginates_list_endpoints() {
        let args = build_gh_api_args("repos/{owner}/{repo}/pulls/42/comments", true);
        assert!(
            args.iter().any(|a| a == "--paginate"),
            "list endpoints must paginate; saw {args:?}"
        );
        assert!(
            args.iter().any(|a| a == "--slurp"),
            "--slurp keeps every page in one JSON array; saw {args:?}"
        );
    }

    #[test]
    fn build_gh_api_args_single_object_skips_pagination() {
        // pulls/{pr} (metadata) is not a list — paginating a single-object
        // endpoint would still work but the --slurp shape would confuse the
        // downstream prompt that expects a plain object.
        let args = build_gh_api_args("repos/{owner}/{repo}/pulls/42", false);
        assert!(!args.iter().any(|a| a == "--paginate"));
        assert!(!args.iter().any(|a| a == "--slurp"));
    }

    #[test]
    fn gh_env_sets_gh_repo_when_repo_provided() {
        let env = gh_env(&Some("owner/name".into()));
        assert_eq!(env, vec![("GH_REPO".to_string(), "owner/name".to_string())]);
    }

    #[test]
    fn gh_env_empty_when_no_repo_override() {
        assert!(gh_env(&None).is_empty());
        assert!(gh_env(&Some(String::new())).is_empty());
    }

    #[tokio::test]
    async fn run_gh_passes_gh_token_from_credential_source_to_the_child() {
        const SECRET: &str = "ghs_collector-secret-t433";
        let recorder = crate::github_credentials::fake_gh::FakeGhRecorder::with_tail("echo '{}'");
        let source = Arc::new(crate::github_credentials::FakeCredentialSource::token(
            SECRET,
        ));
        let gh = recorder.install(GhCommand::new(Some("owner/name"), source.clone()).unwrap());

        let result = run_gh(&["api".to_string(), "repos/x/y".to_string()], &gh).await;
        assert!(result.is_ok(), "{result:?}");

        let calls = recorder.calls();
        assert_eq!(calls.len(), 1);
        assert_eq!(
            calls[0].env("GH_TOKEN"),
            Some(SECRET),
            "GH_TOKEN must carry the source's token"
        );
        assert_eq!(source.calls(), 1);
    }

    #[tokio::test]
    async fn run_gh_fails_closed_without_spawning_gh_when_the_source_fails() {
        let recorder = crate::github_credentials::fake_gh::FakeGhRecorder::with_tail("echo '{}'");
        let credentials: Arc<dyn GithubCredentialSource> =
            Arc::new(crate::github_credentials::FakeCredentialSource::failing(
                crate::github_credentials::GithubCredentialError::LookupFailed {
                    reason: "no oauth token found".into(),
                },
            ));
        let gh = recorder.install(GhCommand::new(Some("owner/name"), credentials).unwrap());

        let err = run_gh(&["api".to_string(), "repos/x/y".to_string()], &gh)
            .await
            .unwrap_err();

        assert!(
            recorder.calls().is_empty(),
            "a failing credential source must never spawn gh"
        );
        let message = err.to_string();
        assert!(
            message.contains("GitHub credential unavailable"),
            "{message}"
        );
        assert!(
            message.contains("no oauth token found"),
            "the credential error's reason should propagate: {message}"
        );
    }

    #[tokio::test]
    async fn fetch_inputs_without_a_configured_repo_fails_before_any_gh() {
        let dir = tempfile::tempdir().unwrap();
        let request = CollectionRequest::new(
            7,
            None,
            None,
            dir.path().join("q.db"),
            dir.path().to_path_buf(),
            None,
            false,
        );
        let error = fetch_inputs(&request).await.unwrap_err().to_string();
        assert!(error.contains("no GitHub repository"), "{error}");
    }

    /// E7: every collector `gh` child (the five `gh api repos/{owner}/{repo}/…`
    /// calls plus `pr view` / `pr checks`) runs from the empty directory with
    /// `GH_REPO` for the configured repository and the nonexistent `GIT_DIR`;
    /// a decoy remote in `repo_dir` (and the test process's own checkout cwd)
    /// never reaches it.
    #[tokio::test]
    async fn fetch_inputs_gh_children_are_hardened_and_ignore_decoy_remotes() {
        use crate::serve::gh_port_support::{assert_hardened_call, decoy_repo, probing_recorder};
        const SECRET: &str = "ghs_collector-e7";
        const REPO: &str = "configured/repo";
        let root = tempfile::tempdir().unwrap();
        let root = std::fs::canonicalize(root.path()).unwrap();
        let tripwire = crate::serve::hostile_git::Tripwire::new(&root);
        let repo_dir = decoy_repo(&root, "repo", &tripwire);
        let recorder = probing_recorder(
            "case \"$*\" in\n\
             \x20 *comments*|*reviews*|*commits*) echo '[]' ;;\n\
             \x20 *) echo '{}' ;;\n\
             esac",
        );
        let source = Arc::new(crate::github_credentials::FakeCredentialSource::token(
            SECRET,
        ));
        let request = CollectionRequest::new(
            9,
            None,
            Some(REPO.into()),
            root.join("q.db"),
            repo_dir,
            None,
            false,
        )
        .with_credentials(source.clone());
        let gh = recorder.install(GhCommand::new(Some(REPO), source.clone()).unwrap());

        fetch_inputs_with_gh(&request, &gh).await.unwrap();

        let calls = recorder.calls();
        let argv: Vec<Vec<String>> = calls.iter().map(|call| call.argv.clone()).collect();
        assert_eq!(
            argv,
            [
                vec!["api", "repos/{owner}/{repo}/pulls/9"],
                vec![
                    "api",
                    "--paginate",
                    "--slurp",
                    "repos/{owner}/{repo}/pulls/9/reviews"
                ],
                vec![
                    "api",
                    "--paginate",
                    "--slurp",
                    "repos/{owner}/{repo}/pulls/9/comments"
                ],
                vec![
                    "api",
                    "--paginate",
                    "--slurp",
                    "repos/{owner}/{repo}/issues/9/comments"
                ],
                vec![
                    "api",
                    "--paginate",
                    "--slurp",
                    "repos/{owner}/{repo}/pulls/9/commits"
                ],
                vec![
                    "pr",
                    "view",
                    "--repo",
                    REPO,
                    "9",
                    "--json",
                    "changedFiles,additions,deletions,title"
                ],
                vec!["pr", "checks", "--repo", REPO, "9"],
            ]
            .map(|argv| argv.into_iter().map(String::from).collect::<Vec<_>>())
        );
        for call in &calls {
            assert_hardened_call(call, REPO, SECRET);
        }
        assert_eq!(source.calls(), calls.len(), "one token fetch per child");
        tripwire.assert_empty();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn fetch_failure_preserves_prior_good_findings() {
        // A subsequent collector run that fails at fetch (loud error) must NOT
        // wipe the prior successful findings — analytics stay authoritative
        // until a replacement good run lands.
        let dir = setup_git_dir();
        let db = dir.path().join("q.db");
        let _ = db::open(&db).unwrap();

        // Seed a good result for PR #77 via the classifier pipeline.
        let good = live_request(dir.path(), &db, 77, Some(3), false);
        run_live(&good).await.unwrap();

        {
            let conn = db::open(&db).unwrap();
            let findings = review_findings::list_for_pr(&conn, 77).unwrap();
            assert_eq!(findings.len(), 2, "seed findings should land");
        }

        // Now retry via the real fetch path against a bogus repo slug. Either
        // outcome is a loud fetch failure (gh missing → "gh: ..."; gh present
        // → 404). Both must record a failed run and preserve prior findings.
        // We point `agent_bin` at a nonexistent path so that even if fetch
        // somehow succeeded, the classifier spawn would still fail — either
        // way the test asserts the boundary: prior good rows survive.
        let retry = CollectionRequest {
            pr_number: 77,
            task_id: Some(3),
            repo_slug: Some(
                "quorum-collector-nonexistent-owner-t126/quorum-collector-nonexistent-repo-t126"
                    .into(),
            ),
            db_path: db.clone(),
            repo_dir: dir.path().to_path_buf(),
            agent_bin: Some("/nonexistent/quorum-fake-agent-t126".into()),
            bare_agent: true,
            collector_provider: AgentKind::for_model(CLASSIFIER_MODEL).unwrap().to_string(),
            collector_runner: AgentKind::for_model(CLASSIFIER_MODEL).unwrap().to_string(),
            collector_model: CLASSIFIER_MODEL.to_string(),
            collector_effort: CLASSIFIER_EFFORT.to_string(),
            role_assignment_id: None,
            codex_sandbox: "danger-full-access".to_string(),
            env_vars: vec![],
            tracker: None,
            routing: None,
            external_runner: None,
            credentials: Arc::new(LocalDefaultCredentialSource::new(None)),
        };
        let result = run_collection(&retry).await;

        assert!(result.is_err(), "bogus target must produce loud failure");

        // Prior good findings survive — the replace_for_pr on the good path
        // is scoped to the success branch, so a failed retry never runs it.
        let conn = db::open(&db).unwrap();
        let findings = review_findings::list_for_pr(&conn, 77).unwrap();
        assert_eq!(
            findings.len(),
            2,
            "fetch/spawn failure must not clobber prior good analytics"
        );
        let run = review_findings::get_run(&conn, 77).unwrap().unwrap();
        assert_eq!(
            run.status,
            RunStatus::Failed,
            "retry attempt records a loud failed run"
        );
    }

    // ------------------------------------------------------------------
    // Executable CLI + shim-`gh` integration test (#126). Puts a Rust-built
    // `gh` shim on PATH and drives `quorum review-interpret --repo owner/name`
    // end-to-end. Proves: (a) `--repo` doesn't inject `-R` into `gh api`
    // (which would fail), (b) `--paginate --slurp` is applied to list
    // endpoints and the classifier sees late-page records verbatim.
    // ------------------------------------------------------------------

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn cli_review_interpret_with_repo_override_and_paginated_gh_shim() {
        // Build the shim gh binary from a small script — writes captured argv
        // + GH_REPO to a log, echoes multi-page slurped JSON for list endpoints.
        let shim_dir = tempfile::tempdir().unwrap();
        let log_path = shim_dir.path().join("gh-invocations.log");
        let shim_path = shim_dir.path().join("gh");
        let shim_script = format!(
            r#"#!/usr/bin/env bash
set -euo pipefail
echo "GH_REPO=${{GH_REPO:-}} ARGS=$*" >> "{log}"
# Fail loudly if the CLI ever passes -R to `gh api`.
if [[ "$1" == "api" ]]; then
  for a in "$@"; do
    if [[ "$a" == "-R" ]]; then
      echo "unknown shorthand flag: R" >&2
      exit 1
    fi
  done
fi
case "$*" in
  *"pulls/1/comments"*)
    # Two "pages" slurped into a single outer array — proves late-page
    # records survive. IDs 101 (page 1) and 102 (page 2 late record).
    echo '[[{{"id":101,"body":"first-page"}}],[{{"id":102,"body":"late-page"}}]]'
    ;;
  *"issues/1/comments"*)
    echo '[{{"id":202,"body":"suggestion"}}]'
    ;;
  *"pulls/1/reviews"*|*"pulls/1/commits"*)
    echo '[]'
    ;;
  *"pulls/1"*)
    echo '{{}}'
    ;;
  *"pr view"*|*"pr checks"*)
    echo 'ok'
    ;;
  *)
    echo '{{}}'
    ;;
esac
"#,
            log = log_path.display()
        );
        std::fs::write(&shim_path, shim_script).unwrap();
        let out = std::process::Command::new("chmod")
            .arg("+x")
            .arg(&shim_path)
            .output()
            .unwrap();
        assert!(out.status.success(), "chmod +x failed");

        // Isolated QUORUM_HOME so parallel tests don't collide on ~/.quorum.
        let home = tempfile::tempdir().unwrap();

        let orig_path = std::env::var_os("PATH").unwrap_or_default();
        let new_path = format!(
            "{}:{}",
            shim_dir.path().display(),
            orig_path.to_string_lossy()
        );

        let outcome = tokio::task::spawn_blocking(move || {
            assert_cmd::Command::new(package_bin("quorum"))
                .env("PATH", &new_path)
                .env("QUORUM_HOME", home.path())
                .env("QUORUM_REPO", "shim-owner/shim-repo")
                .args([
                    "review-interpret",
                    "--pr",
                    "1",
                    "--repo",
                    "override-owner/override-repo",
                    "--agent-bin",
                    fake_agent_path().to_str().unwrap(),
                    "--json",
                ])
                .output()
                .unwrap()
        })
        .await
        .unwrap();

        assert!(
            outcome.status.success(),
            "quorum review-interpret exit {}: stdout={} stderr={}",
            outcome.status,
            String::from_utf8_lossy(&outcome.stdout),
            String::from_utf8_lossy(&outcome.stderr),
        );

        // Shim log proves:
        //  1. `--repo` was threaded via GH_REPO env, not `-R` on `gh api`.
        //  2. list endpoints used `--paginate --slurp`.
        let log = std::fs::read_to_string(&log_path).unwrap();
        assert!(
            log.contains("GH_REPO=override-owner/override-repo"),
            "log:\n{log}"
        );
        assert!(log.contains("api --paginate --slurp"), "log:\n{log}");
        // And never `-R` on any `gh api` invocation.
        for line in log.lines() {
            if line.contains("ARGS=api ") {
                assert!(!line.contains(" -R "), "gh api must not carry -R: {line}");
            }
        }
    }

    // ------------------------------------------------------------------
    // Fake-gh contract tests: no-checks vs genuine failure (#168).
    //
    // Repos without CI (e.g. BoostMyAgents) make `gh pr checks` exit 1
    // with "no checks reported" on stderr. This must normalize to a valid
    // collector input, NOT trigger retry/dead-letter. Genuine failures
    // (auth, network, rate-limit) must still propagate as errors.
    // ------------------------------------------------------------------

    /// Build a fake-gh shim script. `checks_behavior` is spliced into the
    /// `pr checks` case — it controls exit code and output.
    fn write_gh_shim(dir: &Path, checks_behavior: &str) -> PathBuf {
        let shim_path = dir.join("gh");
        let script = format!(
            r#"#!/usr/bin/env bash
set -euo pipefail
case "$*" in
  *"pr checks"*)
    {checks}
    ;;
  *"pr view"*)
    echo '{{"changedFiles":1,"additions":5,"deletions":2,"title":"test"}}'
    ;;
  *"pulls/"*"/comments"*)
    echo '[[{{"id":101}}]]'
    ;;
  *"issues/"*"/comments"*)
    echo '[{{"id":202}}]'
    ;;
  *"pulls/"*"/reviews"*|*"pulls/"*"/commits"*)
    echo '[]'
    ;;
  *"pulls/"*)
    echo '{{}}'
    ;;
  *)
    echo '{{}}'
    ;;
esac
"#,
            checks = checks_behavior
        );
        std::fs::write(&shim_path, script).unwrap();
        std::process::Command::new("chmod")
            .arg("+x")
            .arg(&shim_path)
            .output()
            .unwrap();
        shim_path
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn gh_checks_no_checks_reported_normalizes_to_valid_input() {
        // Repos without CI: `gh pr checks` exits 1, stderr = "no checks reported\n"
        let shim_dir = tempfile::tempdir().unwrap();
        write_gh_shim(shim_dir.path(), r#"echo "no checks reported" >&2; exit 1"#);

        let home = tempfile::tempdir().unwrap();
        let orig_path = std::env::var_os("PATH").unwrap_or_default();
        let new_path = format!(
            "{}:{}",
            shim_dir.path().display(),
            orig_path.to_string_lossy()
        );

        let outcome = tokio::task::spawn_blocking(move || {
            assert_cmd::Command::new(package_bin("quorum"))
                .env("PATH", &new_path)
                .env("QUORUM_HOME", home.path())
                .env("QUORUM_REPO", "no-ci-owner/no-ci-repo")
                .args([
                    "review-interpret",
                    "--pr",
                    "1",
                    "--repo",
                    "no-ci-owner/no-ci-repo",
                    "--agent-bin",
                    fake_agent_path().to_str().unwrap(),
                    "--json",
                ])
                .output()
                .unwrap()
        })
        .await
        .unwrap();

        assert!(
            outcome.status.success(),
            "no-checks must not fail the collector; exit {}: stderr={}",
            outcome.status,
            String::from_utf8_lossy(&outcome.stderr),
        );

        // Verify the classifier ran and produced findings (proves the pipeline
        // continued past the checks fetch rather than erroring out).
        let stdout = String::from_utf8_lossy(&outcome.stdout);
        assert!(
            stdout.contains("\"status\":\"success\"") || stdout.contains("findings"),
            "collector should succeed with no-checks input; stdout={stdout}"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn gh_checks_genuine_failure_still_errors() {
        // Genuine failure: `gh pr checks` exits 1 with auth/network error
        let shim_dir = tempfile::tempdir().unwrap();
        write_gh_shim(
            shim_dir.path(),
            r#"echo "HTTP 401: Bad credentials" >&2; exit 1"#,
        );

        let home = tempfile::tempdir().unwrap();
        let orig_path = std::env::var_os("PATH").unwrap_or_default();
        let new_path = format!(
            "{}:{}",
            shim_dir.path().display(),
            orig_path.to_string_lossy()
        );

        let outcome = tokio::task::spawn_blocking(move || {
            assert_cmd::Command::new(package_bin("quorum"))
                .env("PATH", &new_path)
                .env("QUORUM_HOME", home.path())
                .env("QUORUM_REPO", "no-ci-owner/no-ci-repo")
                .args([
                    "review-interpret",
                    "--pr",
                    "1",
                    "--repo",
                    "no-ci-owner/no-ci-repo",
                    "--agent-bin",
                    fake_agent_path().to_str().unwrap(),
                    "--json",
                ])
                .output()
                .unwrap()
        })
        .await
        .unwrap();

        // Genuine auth failure must propagate — exit nonzero or JSON with failed status
        let stdout = String::from_utf8_lossy(&outcome.stdout);
        let stderr = String::from_utf8_lossy(&outcome.stderr);
        let failed = !outcome.status.success()
            || stdout.contains("\"status\":\"failed\"")
            || stderr.contains("Bad credentials");
        assert!(
            failed,
            "genuine gh failure must propagate as error; exit={} stdout={stdout} stderr={stderr}",
            outcome.status,
        );
    }

    // ── Collector process ownership: track, journal, drain ──────────────

    use quorum_core::journal;

    fn write_executable(path: &Path, body: &str) {
        use std::os::unix::fs::PermissionsExt;
        std::fs::write(path, body).unwrap();
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o755)).unwrap();
    }

    /// Fake Claude binary that never answers: it leaves a descendant in its
    /// process group and stays alive until killed.
    fn hanging_agent(dir: &Path) -> PathBuf {
        let bin = dir.join("agent-hang");
        write_executable(&bin, "#!/bin/sh\nsleep 300 &\nexec sleep 300\n");
        bin
    }

    fn group_alive(pgid: i32) -> bool {
        unsafe { libc::killpg(pgid, 0) == 0 }
    }

    /// SIGKILLed descendants are reparented and reaped asynchronously; allow
    /// a bounded window for the group to disappear.
    async fn group_gone(pgid: i32) -> bool {
        process_group_gone_by(pgid, tokio::time::Instant::now() + Duration::from_secs(5)).await
    }

    fn rows_with_role(db: &Path, role: &str) -> Vec<journal::JournalEntry> {
        let conn = db::open(db).unwrap();
        journal::list_in_flight(&conn)
            .unwrap()
            .into_iter()
            .filter(|entry| entry.role == role)
            .collect()
    }

    async fn wait_for_row(db: &Path, role: &str) -> journal::JournalEntry {
        let deadline = std::time::Instant::now() + Duration::from_secs(60);
        loop {
            if let Some(row) = rows_with_role(db, role).pop() {
                return row;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "no {role} journal row appeared"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    fn hanging_request(dir: &Path, db: &Path, pr: i64) -> CollectionRequest {
        let mut request = live_request(dir, db, pr, None, false);
        request.agent_bin = Some(hanging_agent(dir).to_string_lossy().into_owned());
        request
    }

    /// Spawn a tracked collection whose classifier hangs; return its pgid.
    async fn live_tracked_collector(
        tracker: &CollectorTracker,
        dir: &Path,
        db: &Path,
        pr: i64,
    ) -> i32 {
        tracker.spawn_with(hanging_request(dir, db, pr), Some(synthetic_inputs(pr)));
        let pgid = wait_for_row(db, JOURNAL_ROLE).await.pid.unwrap();
        assert!(group_alive(pgid), "journaled collector is live");
        pgid
    }

    fn bump_schema(db: &Path) {
        let conn = rusqlite::Connection::open(db).unwrap();
        conn.pragma_update(None, "user_version", db::SCHEMA_VERSION + 1)
            .unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn tracked_classifier_is_journaled_as_task_neutral_collector_row() {
        let dir = setup_git_dir();
        let db = dir.path().join("q.db");
        let _ = db::open(&db).unwrap();
        let tracker = CollectorTracker::default();
        let pgid = live_tracked_collector(&tracker, dir.path(), &db, 501).await;

        let rows = rows_with_role(&db, JOURNAL_ROLE);
        assert_eq!(rows.len(), 1);
        assert!(rows[0].agent.starts_with("#collector-501-"), "{rows:?}");
        assert_eq!(rows[0].pid, Some(pgid));
        assert_eq!(rows[0].task_id, None, "task-keyed readers must ignore it");
        assert_eq!(rows[0].worktree, None);

        tracker.drain(&db).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn tracked_success_deletes_row_and_records_run() {
        let dir = setup_git_dir();
        let db = dir.path().join("q.db");
        let _ = db::open(&db).unwrap();
        let tracker = CollectorTracker::default();
        let mut request = live_request(dir.path(), &db, 502, None, false);
        request.tracker = Some(tracker.clone());

        let outcome = run_live(&request).await.unwrap();
        assert_eq!(outcome.status, RunStatus::Success);
        assert!(rows_with_role(&db, JOURNAL_ROLE).is_empty());
        assert!(tracker.state().owned.is_empty());
        let conn = db::open(&db).unwrap();
        let run = review_findings::get_run(&conn, 502).unwrap().unwrap();
        assert_eq!(run.status, RunStatus::Success);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn tracked_failure_deletes_row_and_records_failed_run() {
        let dir = setup_git_dir();
        let db = dir.path().join("q.db");
        let _ = db::open(&db).unwrap();
        let tracker = CollectorTracker::default();
        let mut request = live_request(dir.path(), &db, 503, None, true);
        request.tracker = Some(tracker.clone());

        run_live(&request).await.unwrap_err();
        assert!(rows_with_role(&db, JOURNAL_ROLE).is_empty());
        assert!(tracker.state().owned.is_empty());
        let conn = db::open(&db).unwrap();
        let run = review_findings::get_run(&conn, 503).unwrap().unwrap();
        assert_eq!(run.status, RunStatus::Failed);
    }

    #[tokio::test]
    async fn drain_without_collectors_is_noop() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("never-opened.db");
        CollectorTracker::default().drain(&db).await;
        assert!(!db.exists(), "an empty tracker must not touch the database");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn drain_kills_live_collector_group_and_deletes_row_once() {
        let dir = setup_git_dir();
        let db = dir.path().join("q.db");
        let _ = db::open(&db).unwrap();
        let tracker = CollectorTracker::default();
        let pgid = live_tracked_collector(&tracker, dir.path(), &db, 504).await;

        tracker.drain(&db).await;
        assert!(
            group_gone(pgid).await,
            "collector process group must be dead"
        );
        assert!(rows_with_role(&db, JOURNAL_ROLE).is_empty());
        {
            let state = tracker.state();
            assert!(state.tasks.is_empty() && state.owned.is_empty());
        }

        // Reap-once: a second exit path finds nothing to do.
        tracker.drain(&db).await;
    }

    /// Finished-but-unjoined: the task completed on its own before any exit
    /// path ran; drain only joins the handle.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn drain_joins_finished_collector_and_keeps_its_run() {
        let dir = setup_git_dir();
        let db = dir.path().join("q.db");
        let _ = db::open(&db).unwrap();
        let tracker = CollectorTracker::default();
        tracker.spawn_with(
            live_request(dir.path(), &db, 505, None, false),
            Some(synthetic_inputs(505)),
        );
        let deadline = std::time::Instant::now() + Duration::from_secs(60);
        while !tracker.state().tasks.iter().all(|task| task.is_finished()) {
            assert!(
                std::time::Instant::now() < deadline,
                "collector never finished"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }

        tracker.drain(&db).await;
        assert!(tracker.state().tasks.is_empty());
        assert!(rows_with_role(&db, JOURNAL_ROLE).is_empty());
        let conn = db::open(&db).unwrap();
        let run = review_findings::get_run(&conn, 505).unwrap().unwrap();
        assert_eq!(run.status, RunStatus::Success);
    }

    /// After drain the tracker is closed: nothing is spawned, and a classifier
    /// launched by a straggler is killed at adoption instead of journaled.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn closed_tracker_spawns_nothing_and_kills_late_classifier() {
        let dir = setup_git_dir();
        let db = dir.path().join("q.db");
        let _ = db::open(&db).unwrap();
        let tracker = CollectorTracker::default();
        tracker.drain(&db).await;

        tracker.spawn_with(
            hanging_request(dir.path(), &db, 506),
            Some(synthetic_inputs(506)),
        );
        assert!(
            tracker.state().tasks.is_empty(),
            "closed tracker spawns nothing"
        );

        let pid_file = dir.path().join("late.pid");
        let bin = dir.path().join("agent-late");
        write_executable(
            &bin,
            &format!(
                "#!/bin/sh\necho $$ > '{}'\nsleep 300 &\nexec sleep 300\n",
                pid_file.display()
            ),
        );
        let mut request = live_request(dir.path(), &db, 506, None, false);
        request.agent_bin = Some(bin.to_string_lossy().into_owned());
        request.tracker = Some(tracker.clone());
        let started = std::time::Instant::now();
        run_live(&request).await.unwrap_err();
        assert!(
            started.elapsed() < Duration::from_secs(30),
            "a refused classifier must not run its turn"
        );
        if let Some(pgid) = std::fs::read_to_string(&pid_file)
            .ok()
            .and_then(|pid| pid.trim().parse::<i32>().ok())
        {
            assert!(group_gone(pgid).await, "late classifier group must be dead");
        }
        assert!(rows_with_role(&db, JOURNAL_ROLE).is_empty());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn drain_against_too_new_schema_still_kills_within_bound() {
        let dir = setup_git_dir();
        let db = dir.path().join("q.db");
        let _ = db::open(&db).unwrap();
        let tracker = CollectorTracker::default();
        let pgid = live_tracked_collector(&tracker, dir.path(), &db, 507).await;
        bump_schema(&db);

        let started = std::time::Instant::now();
        tracker.drain(&db).await;
        assert!(
            started.elapsed() < DRAIN_TIMEOUT,
            "exit-75 drain must stay bounded"
        );
        assert!(
            group_gone(pgid).await,
            "collector process group must be dead"
        );
    }

    /// Slow delete path: a writer holding the DB lock must not hold the exit
    /// past the bound once the group is confirmed dead.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn blocked_journal_delete_is_abandoned_at_bound() {
        let dir = setup_git_dir();
        let db = dir.path().join("q.db");
        let _ = db::open(&db).unwrap();
        let tracker = CollectorTracker::default();
        let pgid = live_tracked_collector(&tracker, dir.path(), &db, 508).await;
        let blocker = db::open(&db).unwrap();
        blocker.execute_batch("BEGIN IMMEDIATE").unwrap();

        let started = std::time::Instant::now();
        tracker.drain_within(&db, Duration::from_secs(1)).await;
        let elapsed = started.elapsed();
        blocker.execute_batch("ROLLBACK").unwrap();
        drop(blocker);
        assert!(
            elapsed < Duration::from_millis(2500),
            "blocked delete held the exit for {elapsed:?}"
        );
        assert!(
            group_gone(pgid).await,
            "collector process group must be dead"
        );
    }

    /// Runtime shutdown after the drain drops nothing live: the group is
    /// already dead and the row already gone when the runtime goes away.
    #[test]
    fn runtime_shutdown_after_drain_leaves_no_live_collector() {
        let dir = setup_git_dir();
        let db = dir.path().join("q.db");
        let _ = db::open(&db).unwrap();
        let rt = tokio::runtime::Runtime::new().unwrap();
        let pgid = rt.block_on(async {
            let tracker = CollectorTracker::default();
            let pgid = live_tracked_collector(&tracker, dir.path(), &db, 509).await;
            tracker.drain(&db).await;
            pgid
        });
        rt.shutdown_timeout(Duration::from_secs(1));

        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while group_alive(pgid) {
            assert!(
                std::time::Instant::now() < deadline,
                "collector process group survived runtime shutdown"
            );
            std::thread::sleep(Duration::from_millis(20));
        }
        assert!(rows_with_role(&db, JOURNAL_ROLE).is_empty());
    }

    // ── Reap/drain race: the tracker never signals a pgid it stopped owning ─

    /// A process group the tracker does NOT own, standing in for whatever
    /// the kernel gave a recycled pgid to. `survives` is true while nothing
    /// has signalled it.
    struct Bystander(std::process::Child);

    impl Bystander {
        fn spawn() -> Self {
            use std::os::unix::process::CommandExt;
            Self(
                std::process::Command::new("sleep")
                    .arg("300")
                    .process_group(0)
                    .spawn()
                    .unwrap(),
            )
        }

        fn pgid(&self) -> i32 {
            self.0.id() as i32
        }

        fn survives(&mut self) -> bool {
            self.0.try_wait().unwrap().is_none()
        }

        fn killed_by_sigkill(&mut self) -> bool {
            use std::os::unix::process::ExitStatusExt;
            let deadline = std::time::Instant::now() + Duration::from_secs(5);
            loop {
                if let Some(status) = self.0.try_wait().unwrap() {
                    return status.signal() == Some(libc::SIGKILL);
                }
                if std::time::Instant::now() >= deadline {
                    return false;
                }
                std::thread::sleep(Duration::from_millis(20));
            }
        }
    }

    impl Drop for Bystander {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }

    /// Register `pgid` in the tracker and the journal as the owner would,
    /// in the given ownership state.
    fn register_owned(
        tracker: &CollectorTracker,
        db: &Path,
        agent: &str,
        pgid: i32,
        ownership: Ownership,
    ) {
        tracker
            .state()
            .owned
            .insert(agent.to_string(), OwnedCollector { pgid, ownership });
        let mut conn = db::open(db).unwrap();
        journal::upsert(&mut conn, &journal_entry(agent, pgid, "claude".into())).unwrap();
    }

    fn ownership_of(tracker: &CollectorTracker, agent: &str) -> Option<Ownership> {
        tracker
            .state()
            .owned
            .get(agent)
            .map(|owned| owned.ownership)
    }

    /// The reviewer's race: shutdown lands after the owner entered
    /// `kill_and_reap` (or finished it) but before the journal row is gone,
    /// and the numeric pgid now belongs to someone else. Drain must not
    /// signal it, and must still remove the row.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn drain_never_signals_pgid_once_owner_started_reaping() {
        for ownership in [Ownership::Reaping, Ownership::Reaped] {
            let dir = tempfile::tempdir().unwrap();
            let db = dir.path().join("q.db");
            let _ = db::open(&db).unwrap();
            let tracker = CollectorTracker::default();
            let mut recycled = Bystander::spawn();
            register_owned(
                &tracker,
                &db,
                "#collector-510-x",
                recycled.pgid(),
                ownership,
            );

            let started = std::time::Instant::now();
            tracker.drain(&db).await;
            assert!(
                recycled.survives(),
                "{ownership:?}: drain signalled a pgid the collector no longer owns"
            );
            assert!(
                started.elapsed() < Duration::from_secs(2),
                "{ownership:?}: drain must not wait on a pgid it does not own"
            );
            assert!(
                rows_with_role(&db, JOURNAL_ROLE).is_empty(),
                "{ownership:?}: row must still be removed"
            );
            assert!(tracker.state().owned.is_empty());
        }
    }

    /// Control for the test above: the same drain does kill a group that is
    /// still `Live`, so the survival there is due to the ownership state.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn drain_kills_pgid_still_live() {
        use std::os::unix::process::{CommandExt, ExitStatusExt};
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("q.db");
        let _ = db::open(&db).unwrap();
        let tracker = CollectorTracker::default();
        let mut owned = std::process::Command::new("sleep")
            .arg("300")
            .process_group(0)
            .spawn()
            .unwrap();
        let pgid = owned.id() as i32;
        register_owned(&tracker, &db, "#collector-511-x", pgid, Ownership::Live);
        // Reap the leader as the dropped runner would, so drain can confirm
        // the group gone instead of seeing this test's zombie.
        let reaper = std::thread::spawn(move || owned.wait().unwrap());

        tracker.drain(&db).await;
        assert_eq!(
            reaper.join().unwrap().signal(),
            Some(libc::SIGKILL),
            "a live owned group must be killed"
        );
        assert!(rows_with_role(&db, JOURNAL_ROLE).is_empty());
    }

    /// `begin_reap` kills the group exactly at the Live → Reaping hand-off
    /// and never again: a repeat call, the guard's Drop, and a later drain
    /// all leave whatever now holds the number alone.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn begin_reap_signals_only_at_the_live_handoff() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("q.db");
        let _ = db::open(&db).unwrap();
        let tracker = CollectorTracker::default();
        let agent = "#collector-512-x";
        let mut owned = Bystander::spawn();
        register_owned(&tracker, &db, agent, owned.pgid(), Ownership::Live);

        tracker.begin_reap(agent);
        assert!(owned.killed_by_sigkill(), "hand-off kills the owned group");
        assert_eq!(ownership_of(&tracker, agent), Some(Ownership::Reaping));

        // The leader is reaped; pretend the kernel reused its number.
        let mut recycled = Bystander::spawn();
        tracker.state().owned.get_mut(agent).unwrap().pgid = recycled.pgid();
        tracker.begin_reap(agent);
        drop(ReapGuard {
            tracker: &tracker,
            agent: agent.to_string(),
        });
        assert!(recycled.survives(), "repeat hand-off must not signal");

        tracker.drain(&db).await;
        assert!(recycled.survives(), "drain after hand-off must not signal");
        assert!(rows_with_role(&db, JOURNAL_ROLE).is_empty());

        // The owner's late calls after drain took the entry are inert.
        tracker.begin_reap(agent);
        tracker.release(&db, agent).await;
        assert!(recycled.survives());
    }

    /// An owner that stops owning the runner without reaching its explicit
    /// hand-off (unwind) still retires the pgid through the guard.
    #[test]
    fn dropped_owner_retires_live_pgid() {
        let tracker = CollectorTracker::default();
        let agent = "#collector-513-x";
        let mut owned = Bystander::spawn();
        tracker.state().owned.insert(
            agent.to_string(),
            OwnedCollector {
                pgid: owned.pgid(),
                ownership: Ownership::Live,
            },
        );

        drop(ReapGuard {
            tracker: &tracker,
            agent: agent.to_string(),
        });
        assert!(owned.killed_by_sigkill());
        assert_eq!(ownership_of(&tracker, agent), Some(Ownership::Reaping));
    }

    /// Real owner path: while the classifier is answering, the entry is
    /// `Live`; once the turn is over the owner has handed off and released.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn owner_holds_live_until_reap_then_releases() {
        let dir = setup_git_dir();
        let db = dir.path().join("q.db");
        let _ = db::open(&db).unwrap();
        let tracker = CollectorTracker::default();
        live_tracked_collector(&tracker, dir.path(), &db, 514).await;
        {
            let state = tracker.state();
            let phases: Vec<_> = state.owned.values().map(|owned| owned.ownership).collect();
            assert_eq!(phases, vec![Ownership::Live]);
        }
        tracker.drain(&db).await;

        let tracker = CollectorTracker::default();
        let mut request = live_request(dir.path(), &db, 515, None, false);
        request.tracker = Some(tracker.clone());
        run_live(&request).await.unwrap();
        assert!(tracker.state().owned.is_empty());
        assert!(rows_with_role(&db, JOURNAL_ROLE).is_empty());
    }

    /// A provider that already exited is the normal outage path. Its leader
    /// is a zombie when the failure record arrives, and a descendant keeps the
    /// pipes open, so failure evidence reaps the leader and would then wait on
    /// the pipes. The tracker must never hold `Live` for a reaped leader: drain
    /// and `begin_reap` would signal a number the kernel may have reused.
    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn tracked_failure_evidence_never_reaps_a_live_owned_leader() {
        use std::os::unix::fs::PermissionsExt;

        let dir = setup_git_dir();
        let db = dir.path().join("q.db");
        let _ = db::open(&db).unwrap();
        let (codex, _) = codex_over_usage_limit(dir.path());
        let transcript = dir.path().join("codex.jsonl");
        std::fs::write(
            &codex,
            format!(
                "#!/bin/sh\n(sleep 0.2; /bin/cat '{}'; exec sleep 300) &\nexit 1\n",
                transcript.display()
            ),
        )
        .unwrap();
        std::fs::set_permissions(&codex, std::fs::Permissions::from_mode(0o755)).unwrap();

        let tracker = CollectorTracker::default();
        let mut request = routed_collector_request(dir.path(), &db, 516, &codex, None);
        request.tracker = Some(tracker.clone());
        let turn = tokio::spawn(async move { run_live(&request).await });

        let deadline = std::time::Instant::now() + Duration::from_secs(30);
        let mut adopted = false;
        while !turn.is_finished() {
            assert!(std::time::Instant::now() < deadline, "turn never finished");
            let pgid = tracker
                .state()
                .owned
                .values()
                .next()
                .map(|owned| owned.pgid);
            if let Some(pgid) = pgid {
                adopted = true;
                // Probe before reading the state: ownership only ever leaves
                // `Live`, so a gone leader seen with `Live` afterwards is a
                // real violation, never an interleaving of the hand-off. A
                // zombie still answers this probe; only a reaped leader fails.
                let reaped = unsafe { libc::kill(pgid, 0) } != 0
                    && std::io::Error::last_os_error().raw_os_error() == Some(libc::ESRCH);
                if reaped {
                    let still_live = tracker
                        .state()
                        .owned
                        .values()
                        .any(|owned| owned.ownership == Ownership::Live);
                    assert!(!still_live, "leader reaped while its pgid was still Live");
                }
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        assert!(adopted, "the sampler must have seen the tracked process");

        turn.await.unwrap().unwrap_err();
        assert!(tracker.state().owned.is_empty());
        assert!(rows_with_role(&db, JOURNAL_ROLE).is_empty());
        let conn = db::open(&db).unwrap();
        let attempts = quorum_core::routing_attempts::list(&conn, "collector:pr:516").unwrap();
        assert_eq!(
            attempts.len(),
            1,
            "the hand-off must keep the record that classifies the outage"
        );
        assert_eq!(
            attempts[0].failure_disposition,
            Some(super::super::runner::FailureDisposition::ProviderUnavailable)
        );
    }

    // ── Shutdown-path matrix: real tick loop, live doctor + live collector ─
    //
    // The daemon's signal handlers and the `gh` lookup on PATH are
    // process-wide, so the loop runs in its own test process and the parent
    // drives each exit path from outside.

    const MATRIX_CHILD_ROOT: &str = "QUORUM_COLLECTOR_MATRIX_CHILD_ROOT";
    const MATRIX_CHILD_MODE: &str = "QUORUM_COLLECTOR_MATRIX_CHILD_MODE";
    const DOCTOR_ROLE: &str = super::super::doctor::JOURNAL_ROLE;

    fn matrix_config(root: &Path) -> (super::super::ServeConfig, String) {
        let repo = root.join("repo");
        std::fs::create_dir_all(&repo).unwrap();
        for args in [
            &["init", "-b", "main"][..],
            &["config", "user.email", "test@example.com"],
            &["config", "user.name", "Test"],
            &["commit", "--allow-empty", "-m", "init"],
        ] {
            let out = std::process::Command::new("git")
                .arg("-C")
                .arg(&repo)
                .args(args)
                .output()
                .unwrap();
            assert!(out.status.success(), "git {args:?} failed");
        }
        let worktree_base = root.join("worktrees");
        std::fs::create_dir_all(&worktree_base).unwrap();

        // A stalled in-review task with no PR: Phase 8b selects it for the
        // doctor. A ready interpret job: Phase 7.5 spawns a detached collector.
        let db_path = root.join("quorum.db");
        let mut conn = db::open(&db_path).unwrap();
        let now = super::super::now_unix();
        let task_id = quorum_core::tasks::create(
            &mut conn,
            "owner",
            "stalled",
            None,
            0,
            None,
            Some(r#"{"cx_est":2,"cx_size":"S","cx_ready":true,"cx_not_ready_reason":null,"cx_by":"test:v2"}"#),
            None,
            None,
            now,
        )
        .unwrap();
        conn.execute("UPDATE tasks SET status='in-review' WHERE id=?1", [task_id])
            .unwrap();
        conn.execute(
            "INSERT INTO review_interpret_jobs(
                 pr_number,task_id,repo,interpreter_version,attempts,created_at)
             VALUES (4242,?1,NULL,?2,0,?3)",
            rusqlite::params![task_id, COLLECTOR_VERSION, now - 100_000],
        )
        .unwrap();
        let instance = quorum_core::daemon_lock::new_instance_id();
        assert_eq!(
            quorum_core::daemon_lock::try_acquire(
                &mut conn,
                std::process::id() as i64,
                &instance,
                now,
                30,
            )
            .unwrap(),
            quorum_core::daemon_lock::AcquireResult::Acquired,
        );
        drop(conn);

        let sentinel = root.join("sentinel");
        std::fs::write(&sentinel, "").unwrap();
        let bin = hanging_agent(root);
        let profile = crate::serve_config::ModelProfile {
            runner: "claude".into(),
            model: "claude-sonnet-5".into(),
            effort: "high".into(),
        };
        let pool = std::collections::BTreeMap::from([("test".to_string(), 100)]);
        let config = super::super::ServeConfig {
            db_path,
            cap: 1,
            model_profiles: std::collections::BTreeMap::from([("test".to_string(), profile)]),
            routing: crate::serve_config::RoutingPolicy {
                classifier: pool.clone(),
                planner: pool.clone(),
                arbiter: pool.clone(),
                collector: pool.clone(),
                worker: (1..=5)
                    .map(|level| (level.to_string(), pool.clone()))
                    .collect(),
                reviewer: (1..=5)
                    .map(|level| (level.to_string(), pool.clone()))
                    .collect(),
            },
            repo_dir: repo.clone(),
            self_update_source_dir: repo,
            session_base: root.join("sessions"),
            worktree_base,
            names_file: None,
            agent_bin: Some(bin.to_string_lossy().into_owned()),
            merge_executor: std::sync::Arc::new(super::super::merge::CommandMergeExecutor {
                command: "true".into(),
                checks_cmd: None,
                mergeability_cmd: None,
            }),
            bare_agent: true,
            limits: super::super::CostLimits::default(),
            log_dir: None,
            self_update_drain: false,
            drain_timeout_secs: 1,
            self_repo: None,
            sha_poll_interval_secs: 60,
            merge_checks_timeout_secs: 1,
            merge_checks_poll_secs: 1,
            repo: "owner/repo".into(),
            base_branch: "main".into(),
            self_update_branch: "main".into(),
            exit_when_gone: Some(sentinel),
            required_jobs: Vec::new(),
            master_ci_gate: false,
            master_ci_timeout_secs: 1,
            allowed_tools: None,
            doctor_enabled: true,
            resource_monitor: crate::resource_health::ResourceMonitorConfig::default(),
            r2_enabled: false,
            r2_target_per_stratum: 0,
            r2_steady_state_p: 0.0,
            max_rework: quorum_core::lifecycle::REWORK_CAP,
            max_graph_children_working: None,
            reviewer_cap: 32,
            codex_sandbox: "danger-full-access".into(),
            grok: Default::default(),
            pr_target_program: None,
            max_active_graphs: 2,
            agent_mcp_url: Some("http://127.0.0.1:9/mcp".into()),
            review_publication: None,
            external_runner: None,
            commit_identity: crate::serve::test_commit_identity(),
        };
        (config, instance)
    }

    /// Child half of the matrix: run the real tick loop until the parent's
    /// trigger ends it, and check the exit value that path must produce.
    #[test]
    #[ignore = "spawned by the shutdown-path matrix tests"]
    fn shutdown_matrix_child() {
        let Some(root) = std::env::var_os(MATRIX_CHILD_ROOT).map(PathBuf::from) else {
            return;
        };
        let mode = std::env::var(MATRIX_CHILD_MODE).unwrap();
        std::thread::Builder::new()
            .stack_size(64 * 1024 * 1024)
            .spawn(move || {
                // The production shape: block_on the loop, then shut the
                // runtime down with the same grace `serve` uses.
                let rt = tokio::runtime::Runtime::new().unwrap();
                let result = rt.block_on(async {
                    let (config, instance) = matrix_config(&root);
                    std::fs::write(root.join("ready"), "").unwrap();
                    // A short lock heartbeat lets lock theft be observed
                    // promptly instead of after the production 10s interval.
                    super::super::with_test_lock_heartbeat(
                        Duration::from_millis(200),
                        super::super::tick_loop(
                            &config,
                            std::process::id() as i64,
                            instance,
                            super::super::planner::WritablePathResolver::default(),
                        ),
                    )
                    .await
                });
                rt.shutdown_timeout(Duration::from_secs(1));
                match (mode.as_str(), result) {
                    ("signal", Ok(0)) | ("exit-when-gone" | "lock-stolen", Ok(1)) => {}
                    ("schema-too-new", Ok(super::super::EXIT_SELF_UPDATE)) => {}
                    ("schema-too-new", Err(QuorumError::SchemaTooNew { .. })) => {}
                    (mode, result) => panic!("{mode}: unexpected tick loop result {result:?}"),
                }
            })
            .unwrap()
            .join()
            .unwrap();
    }

    /// Start the child daemon, wait for a live journaled doctor and a live
    /// journaled collector, fire `trigger`, and assert that after the child
    /// exits neither process group is alive and (when the schema still lets
    /// the rows be read) neither journal row remains.
    async fn assert_exit_path_reaps_doctor_and_collector(
        mode: &str,
        trigger: impl FnOnce(&Path, u32),
    ) {
        let root = tempfile::tempdir().unwrap();
        let shim_dir = tempfile::tempdir().unwrap();
        write_gh_shim(shim_dir.path(), "echo ok");
        let path = format!(
            "{}:{}",
            shim_dir.path().display(),
            std::env::var_os("PATH")
                .unwrap_or_default()
                .to_string_lossy()
        );
        let mut child = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "serve::collector::tests::shutdown_matrix_child",
                "--ignored",
                "--test-threads=1",
            ])
            .env(MATRIX_CHILD_ROOT, root.path())
            .env(MATRIX_CHILD_MODE, mode)
            .env("PATH", path)
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .spawn()
            .unwrap();
        struct KillOnDrop(u32);
        impl Drop for KillOnDrop {
            fn drop(&mut self) {
                unsafe { libc::kill(self.0 as i32, libc::SIGKILL) };
            }
        }
        let _guard = KillOnDrop(child.id());

        let deadline = std::time::Instant::now() + Duration::from_secs(60);
        while !root.path().join("ready").exists() {
            assert!(std::time::Instant::now() < deadline, "child never started");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let db = root.path().join("quorum.db");
        let doctor = wait_for_row(&db, DOCTOR_ROLE).await.pid.unwrap();
        let collector = wait_for_row(&db, JOURNAL_ROLE).await.pid.unwrap();
        assert!(group_alive(doctor), "journaled doctor is live");
        assert!(group_alive(collector), "journaled collector is live");

        trigger(root.path(), child.id());
        let deadline = std::time::Instant::now() + Duration::from_secs(60);
        let status = loop {
            if let Some(status) = child.try_wait().unwrap() {
                break status;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "daemon did not exit after the {mode} trigger"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        };
        assert!(status.success(), "child daemon test failed: {status:?}");
        assert!(
            group_gone(doctor).await,
            "doctor process group must be dead"
        );
        assert!(
            group_gone(collector).await,
            "collector process group must be dead"
        );
        // A too-new schema cannot be written or read; restart recovery
        // removes those rows.
        if mode != "schema-too-new" {
            assert!(rows_with_role(&db, DOCTOR_ROLE).is_empty());
            assert!(rows_with_role(&db, JOURNAL_ROLE).is_empty());
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn exit_when_gone_reaps_doctor_and_collector() {
        assert_exit_path_reaps_doctor_and_collector("exit-when-gone", |root, _| {
            std::fs::remove_file(root.join("sentinel")).unwrap();
        })
        .await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn lock_stolen_reaps_doctor_and_collector() {
        assert_exit_path_reaps_doctor_and_collector("lock-stolen", |root, _| {
            let conn = db::open(&root.join("quorum.db")).unwrap();
            conn.execute("UPDATE daemon_lock SET instance_id='thief' WHERE id=1", [])
                .unwrap();
        })
        .await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn signal_shutdown_reaps_doctor_and_collector() {
        assert_exit_path_reaps_doctor_and_collector("signal", |_, pid| {
            unsafe { libc::kill(pid as i32, libc::SIGTERM) };
        })
        .await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn schema_too_new_exit_reaps_doctor_and_collector() {
        assert_exit_path_reaps_doctor_and_collector("schema-too-new", |root, _| {
            bump_schema(&root.join("quorum.db"));
        })
        .await;
    }

    // ── External runner collector ────────────────────────────────────────

    /// A collection on an `external` profile, launched through the shared
    /// adapter's fake CLI. `terminal` (if any) is the verbatim terminal record
    /// the `terminal_record` scenario emits.
    #[cfg(unix)]
    fn external_request(
        dir: &Path,
        db: &Path,
        pr: i64,
        scenario: &str,
        terminal: Option<&str>,
    ) -> (CollectionRequest, PathBuf) {
        use super::super::arbiter::external_fixture;
        let (runner, observe) = external_fixture::runner(dir, scenario);
        if let Some(terminal) = terminal {
            std::fs::write(observe.join("terminal"), format!("{terminal}\n")).unwrap();
        }
        let mut request = CollectionRequest::new(
            pr,
            None,
            None,
            db.to_path_buf(),
            dir.to_path_buf(),
            Some(runner.to_string_lossy().into_owned()),
            true,
        )
        .with_collector("external", "external", "m-1", "high", "danger-full-access");
        request.external_runner = Some(Arc::new(external_fixture::spec()));
        (request, observe)
    }

    #[cfg(unix)]
    fn external_terminal(final_text: &str) -> String {
        serde_json::json!({
            "type": "run.completed",
            "status": "completed",
            "final_text": final_text,
            "usage": {"input": 10, "output": 5},
        })
        .to_string()
    }

    #[cfg(unix)]
    fn finding_projection(db: &Path, pr: i64) -> Vec<(String, String, String, String)> {
        let conn = db::open(db).unwrap();
        review_findings::list_for_pr(&conn, pr)
            .unwrap()
            .into_iter()
            .map(|finding| {
                (
                    finding.kind,
                    finding.reviewer,
                    finding.text,
                    format!("{:?}", finding.evidence),
                )
            })
            .collect()
    }

    /// Spec "Access levels": the collector is restricted — `args` then
    /// `args_restricted`, never `args_mcp` or `args_session`, and no Quorum
    /// tool flags — and its terminal `final_text` reaches the same findings
    /// parsing and persistence as the same envelope from a Claude collector.
    /// The daemon tracker adopts and releases the external process group.
    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn external_collector_launches_restricted_and_stores_terminal_findings() {
        let dir = setup_git_dir();
        let db = dir.path().join("q.db");
        let _ = db::open(&db).unwrap();
        let envelope = response(
            vec![finding("blocking", 101), finding("suggestion", 101)],
            vec![],
        );
        let (mut request, observe) = external_request(
            dir.path(),
            &db,
            601,
            "terminal_record",
            Some(&external_terminal(&envelope)),
        );
        let spec = request.external_runner.clone().unwrap();
        assert!(spec.args_mcp.is_some() && spec.args_session.is_some());
        let tracker = CollectorTracker::default();
        request.tracker = Some(tracker.clone());

        let outcome = run_live(&request).await.unwrap();
        assert_eq!(outcome.status, RunStatus::Success);
        assert_eq!(outcome.findings_count, 2);
        assert!(outcome.error.is_none());
        assert!(rows_with_role(&db, JOURNAL_ROLE).is_empty());
        assert!(tracker.state().owned.is_empty());

        let argv = std::fs::read_to_string(observe.join("argv")).unwrap();
        let workspace = dir.path().to_str().unwrap();
        assert_eq!(
            argv.lines().collect::<Vec<_>>(),
            [
                "exec",
                "--workspace",
                workspace,
                "--model",
                "m-1",
                "--effort",
                "high",
                "-",
                "--tools",
                "none",
            ]
        );
        let env = std::fs::read_to_string(observe.join("env")).unwrap();
        assert!(
            !env.contains("FAKE_MCP_TOKEN="),
            "no run capability mapping"
        );
        let stdin = std::fs::read_to_string(observe.join("stdin")).unwrap();
        assert!(stdin.contains("post-merge review-analytics classifier"));

        let conn = db::open(&db).unwrap();
        let run = review_findings::get_run(&conn, 601).unwrap().unwrap();
        assert_eq!(run.status, RunStatus::Success);
        assert_eq!(run.collector_model, "m-1");
        drop(conn);

        // The same envelope from the Claude collector persists the same rows.
        let claude_db = dir.path().join("claude.db");
        let _ = db::open(&claude_db).unwrap();
        let mut claude = live_request(dir.path(), &claude_db, 601, None, false);
        claude
            .env_vars
            .push(("FAKE_AGENT_COLLECTOR_RESPONSE".to_string(), envelope));
        run_live(&claude).await.unwrap();
        let external_rows = finding_projection(&db, 601);
        assert_eq!(external_rows.len(), 2);
        assert_eq!(external_rows, finding_projection(&claude_db, 601));
    }

    /// Invalid findings output from the external terminal text takes the
    /// same repair-then-fail path, with the same recorded error, as the same
    /// text from the Claude collector. The intermediate message is never
    /// judged.
    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn external_collector_invalid_output_matches_claude_handling() {
        let dir = setup_git_dir();
        let db = dir.path().join("q.db");
        let _ = db::open(&db).unwrap();
        let (request, observe) = external_request(
            dir.path(),
            &db,
            602,
            "terminal_record",
            Some(&external_terminal("not findings")),
        );
        let external = run_live(&request).await.unwrap_err().to_string();
        let stdin = std::fs::read_to_string(observe.join("stdin")).unwrap();
        assert!(stdin.contains("## Response repair"), "one repair turn ran");
        assert!(!external.contains("intermediate text"), "{external}");

        let claude_db = dir.path().join("claude.db");
        let _ = db::open(&claude_db).unwrap();
        let mut claude = live_request(dir.path(), &claude_db, 602, None, false);
        claude.env_vars.extend([
            (
                "FAKE_AGENT_COLLECTOR_RESPONSE".to_string(),
                "not findings".to_string(),
            ),
            (
                "FAKE_AGENT_COLLECTOR_REPAIR_RESPONSE".to_string(),
                "not findings".to_string(),
            ),
        ]);
        let claude = run_live(&claude).await.unwrap_err().to_string();
        assert_eq!(external, claude);

        let run = |db: &Path| {
            let conn = db::open(db).unwrap();
            review_findings::get_run(&conn, 602).unwrap().unwrap()
        };
        let (external_run, claude_run) = (run(&db), run(&claude_db));
        assert_eq!(external_run.status, RunStatus::Failed);
        assert!(external_run.error.is_some());
        assert_eq!(external_run.error, claude_run.error);
        assert_eq!(finding_projection(&db, 602), vec![]);
    }

    /// The collector has no needs-info park: a `blocked` outcome fails the
    /// run with the adapter's fixed disposition and detail, and the blocker
    /// text never reaches the run record.
    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn external_collector_blocked_is_a_failure() {
        use super::super::external_stream::DETAIL_BLOCKED_OUTSIDE_WRITING_ROLE;
        use super::super::runner::FailureDisposition;
        let dir = setup_git_dir();
        let db = dir.path().join("q.db");
        let _ = db::open(&db).unwrap();
        let (request, _) = external_request(dir.path(), &db, 603, "blocked", None);

        let error = run_live(&request).await.unwrap_err().to_string();
        assert!(
            error.contains(&format!("({})", FailureDisposition::NonFailover))
                && error.contains(DETAIL_BLOCKED_OUTSIDE_WRITING_ROLE),
            "{error}"
        );
        assert!(!error.contains("Which schema version?"), "{error}");
        let conn = db::open(&db).unwrap();
        let run = review_findings::get_run(&conn, 603).unwrap().unwrap();
        assert_eq!(run.status, RunStatus::Failed);
        assert_eq!(finding_projection(&db, 603), vec![]);
    }

    /// Mapping-rejected streams and exits fail the turn with the shared
    /// adapter's disposition and fixed detail — the same classification the
    /// worker path uses — and never with CLI stderr text.
    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn external_collector_mapping_rejection_fails_with_adapter_disposition() {
        use super::super::external_stream::{DETAIL_EXIT_CONTRADICTS, DETAIL_UNSUPPORTED_FORMAT};
        use super::super::runner::FailureDisposition;
        let dir = setup_git_dir();
        let db = dir.path().join("q.db");
        let _ = db::open(&db).unwrap();
        for (pr, scenario, disposition, detail) in [
            (
                604,
                "format_mismatch",
                FailureDisposition::NonFailover,
                Some(DETAIL_UNSUPPORTED_FORMAT),
            ),
            (
                605,
                "contradicting_exit",
                FailureDisposition::Unclassified,
                Some(DETAIL_EXIT_CONTRADICTS),
            ),
            (
                606,
                "exit_without_terminal",
                FailureDisposition::NonFailover,
                None,
            ),
        ] {
            let scenario_dir = dir.path().join(scenario);
            std::fs::create_dir_all(&scenario_dir).unwrap();
            let (request, _) = external_request(&scenario_dir, &db, pr, scenario, None);
            let error = run_live(&request).await.unwrap_err().to_string();
            assert!(
                error.contains(&format!("({disposition})")),
                "{scenario}: {error}"
            );
            if let Some(detail) = detail {
                assert!(error.contains(detail), "{scenario}: {error}");
            }
            assert!(!error.contains("stderr-secret-text"), "{scenario}: {error}");
            let conn = db::open(&db).unwrap();
            let run = review_findings::get_run(&conn, pr).unwrap().unwrap();
            assert_eq!(run.status, RunStatus::Failed, "{scenario}");
        }
    }

    /// The daemon tracker journals and drains an external collector's
    /// process group exactly as it does a built-in classifier's.
    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn tracked_external_collector_is_journaled_and_drained() {
        let dir = setup_git_dir();
        let db = dir.path().join("q.db");
        let _ = db::open(&db).unwrap();
        let tracker = CollectorTracker::default();
        let (request, _) = external_request(dir.path(), &db, 607, "hang", None);
        tracker.spawn_with(request, Some(synthetic_inputs(607)));
        let row = wait_for_row(&db, JOURNAL_ROLE).await;
        assert!(row.agent.starts_with("#collector-607-"), "{row:?}");
        let pgid = row.pid.unwrap();
        assert!(group_alive(pgid), "journaled external collector is live");

        tracker.drain(&db).await;
        assert!(!group_alive(pgid), "drain killed the external group");
        assert!(rows_with_role(&db, JOURNAL_ROLE).is_empty());
        assert!(tracker.state().owned.is_empty());
    }
}

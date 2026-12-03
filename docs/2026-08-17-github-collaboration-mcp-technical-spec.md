# GitHub Collaboration MCP — Technical Specification

**Date:** 2026-08-17
**Status:** Proposed
**Product source:** `quorum-pml` GitHub coordination and Proposed Change delivery behaviors
**Implementation base:** `origin/develop` at `11047a4e`

## Problem

Managed workers and reviewers currently use ordinary `gh` commands to read and write the
authoritative pull-request conversation. The daemon reserves publication, formal review, and
merge authority, but direct agent GitHub access is still an instruction-level boundary. Review
content also crosses shell and CLI argument boundaries, which makes multiline Markdown, inline
anchors, and threaded replies unnecessarily fragile.

The initial PR body is only `Daemon-owned delivery for task #N.`. The accepted task body,
delivered-change summary, and verification evidence are absent, while reviewer summaries and
rework responses depend on each agent independently discovering the correct GitHub command and
format.

Quorum needs a credentialless managed-agent MCP surface that feels like GitHub's established MCP
and API vocabulary while deriving authority from the current daemon-issued run. Agents continue
to author the conversation; Quorum validates and publishes it without exposing GitHub
credentials or allowing comment text to transition lifecycle.

## Goals

- Preserve ordinary local `git` work for status, diff, commits, and history.
- Give managed agents familiar GitHub-shaped MCP tools for PR reads, general comments, pending
  reviews, inline comments, review-thread replies, and reviewer-owned thread resolution.
- Bind every enqueue, read, and execution claim to the live run's repository, task, role, PR, and
  applicable revision.
- Preserve authored GitHub-flavored Markdown structure without shell quoting or argument
  interpolation.
- Keep GitHub credentials, formal APPROVE/REQUEST_CHANGES, publication, and merge outside managed
  agent processes.
- Make remote operations bounded, idempotent, restart-safe, and distinguishable from lifecycle
  rework during a GitHub outage.
- Render a useful initial PR description from accepted task context and a bounded delivery report.
- Keep the public Quorum contract provider-neutral and hosting-unaware.

## Non-goals

- The outside/task-creator MCP, remote user authentication, or distributed task submission.
- A general GitHub REST/GraphQL proxy or arbitrary repository selector.
- Generic issue creation, editing, closing, labels, assignments, milestones, projects, releases,
  Actions control, or repository administration.
- Replacing local `git` with MCP tools.
- Treating GitHub comment or review prose as a lifecycle signal.
- Changing R1/R2 selection, exact-SHA attestation, rework limits, formal review, CI, or merge
  policy.
- Resolving a managed deployment's final GitHub actor/ruleset design. The one-App
  author/self-approval question remains a separate permission and branch-policy audit.
- Claiming physical credential isolation for an unrestricted local run sharing the operator's OS
  identity and configuration.

## Deployment profiles

The managed-agent protocol is identical in both profiles; only containment differs.

### Local permissive

The daemon injects and instructs the MCP surface. Existing operator `git`/`gh` configuration may
still be reachable because the managed process shares the operator's machine. Quorum does not use
that reachability as authority and does not claim it is a security boundary.

### Isolated runtime

The agent runtime contains the worktree, local Git tooling, the selected coding runner, and the
credentialless Quorum MCP adapter. It receives no GitHub token, GitHub CLI configuration, SSH
agent, credential helper, authenticated clone URL, or daemon-side repository credential.

The runner receives one narrow local Quorum agent endpoint plus its run capability. Managed
`quorum submit` and `quorum react` use that same endpoint without becoming MCP tools, so the
container does not need the repository database merely to signal its existing lifecycle state. The
credentialed Repository Service and Quorum database remain across a process/container boundary
inaccessible to the managed runner. If the daemon and runner share an OS boundary from which the
runner can read daemon environment, files, database, or credentialed sockets, the deployment MUST
NOT claim physical GitHub credential isolation. In a managed deployment the deployment operator
supplies the credentialed adapter or broker without making Quorum aware of the deployment's users
and accounts, sessions, key management, GitHub App installation identity, or control-plane
state.

## Authority model

`QUORUM_RUN_ID` already names a daemon-issued row in `run_capabilities`. The MCP adapter reuses
that capability. It is not GitHub authority: compromise grants only the same bounded operations
already available to that exact managed run. Revocation immediately prevents that capability
from enqueueing, reading, or adopting work. A durable operation may survive only through the
daemon-owned exact-continuation handoff defined below; possession of an old capability never
performs that handoff.

The MCP adapter reads `QUORUM_REPO`, `QUORUM_AGENT`, `QUORUM_RUN_ID`, and
`QUORUM_AGENT_ENDPOINT` from its inherited environment. The daemon derives task and role from
`run_capabilities`; it never accepts those values from tool arguments. Familiar `owner`, `repo`,
and PR-number arguments remain in GitHub-shaped schemas, but they are assertions that MUST match
the derived target.

Reviewer operations additionally require the immutable `agent_runs.review_pr` and
`agent_runs.review_head_sha` launch binding. Rework-worker operations require the task's
daemon-owned PR association and current worker-phase capability. Initial workers have no PR tools
until a Proposed Change exists.

The adapter submits closed typed requests to a daemon-owned local agent endpoint; it does not open
the Quorum database. Capability validation and durable request creation occur in one
`BEGIN IMMEDIATE` transaction in the daemon.
Revoked, ended, wrong-role, wrong-task, wrong-PR, or wrong-revision calls are clean authorization
failures and enqueue nothing. GitHub calls never occur while a database transaction is open.

Each new logical managed turn receives a daemon-generated `collaboration_attempt_id` bound to its
exact task, agent, role, PR, lifecycle generation, and reviewer launch SHA when applicable. The ID
is persisted with the daemon's pending-turn/recovery state; it is not accepted from an MCP
argument or inferred from the provider's prose. A process restart or provider retry that resumes
that exact pending turn retains the collaboration attempt even though it receives a fresh
`agent_runs` row and run capability. A new rework round, re-review launch, role, PR, launch SHA, or
provider turn receives a new attempt.

A persistent-child runner may keep one live run capability across logical turns, but it never
reuses a collaboration attempt. Before feeding a warm worker its next rework turn, the daemon
settles network ownership outside a DB transaction: every claimed child has completed or been
killed and reaped, and every post-network-handoff ambiguous mutation has reached the
exact-marker/idempotency/fence disposition defined below. If any old mutation remains remotely
ambiguous, the daemon parks the pending turn for infrastructure recovery and does not bind or feed
the next turn.

Once settlement is provable, one `BEGIN IMMEDIATE` transaction revalidates the same live
capability, task, worker identity, PR, old and new lifecycle generations, authoritative pending
rework turn, and absence of another active attempt; cancels every remaining queued row from the
old attempt and proves all other old rows have a safe terminal disposition; terminalizes the old
attempt and sets its `active_run_id` to NULL; inserts the new attempt with that same run ID and the
new generation; and stores the new attempt ID with the pending turn. The
`UNIQUE(active_run_id)` constraint therefore guards both sides of the handoff. A crash exposes
either the complete old binding or the complete new binding, never a detached partial transition.
Failed validation accepts no new MCP work and does not fall back to reusing the old attempt.

Only the daemon provisioning path may adopt an interrupted attempt. In the same transaction that
issues the replacement capability, it must prove the persisted pending-turn identity, task,
agent, role, PR, lifecycle generation, launch SHA, and provider continuation all still match,
that no other live capability owns the attempt, and that the task still permits the turn. It then
replaces the attempt's `active_run_id`. The old run remains revoked. A mismatch revokes the
attempt and cancels its unclaimed writes; it never falls back to a new attempt or copies rows.
This is the durable handoff for Codex thread continuation and daemon restart, not a general
cross-run lookup facility.

The MCP process receives an adapter-only collaboration descriptor containing the expected attempt
ID, lifecycle generation, and inventory hash. It is never exposed as a tool argument or returned
to the model. Every collaboration request carries that descriptor beside the run capability, and
the endpoint atomically compares it with the run's current binding. This prevents a request issued
from a cached old turn from being reinterpreted under a new attempt that happens to use the same
live capability. Public CLI requests are not attempt-scoped and use the compatibility path below.

The initial endpoint is a local framed-JSON IPC channel, implemented as an owner-only Unix-domain
socket on supported runtimes. The daemon endpoint itself does not listen on TCP. Two TCP
listeners can sit in front of it as clients of this socket: `quorum serve`'s own embedded
Streamable HTTP listener (`agent_mcp_listen`, described under "MCP process and provider
injection" below) that it binds for every managed run since the 2026-11-16 owner decision, and
the separate, manually started `quorum agent-mcp --listen` adapter also described below. Each
bounded request carries the run
capability and one closed operation; responses use closed bounded schemas. The daemon exposes
the existing `submit`/`react` signals, the role-scoped MCP operations, and the established public
CLI compatibility family through this channel—no SQL, daemon filesystem path, arbitrary command,
admin command, or raw GitHub request. A container runtime may project this single socket into the
runner without projecting the database or Repository Service socket.

### Contained public CLI compatibility

The current capability contract makes public commands available to every managed run. An isolated
runner therefore uses its ordinary `quorum` CLI, but the CLI detects `QUORUM_AGENT_ENDPOINT` and
forwards public operations instead of opening SQLite. The initial closed command enum is exactly
`task-create`, `task-list`, `task-get`, `task-update`, `task-close`, `post`, `read`, `peek`, `log`,
`pin`, `unpin`, `pins`, `inspect`, `status`, `tail`, `perf`, `roster`, `help`, `init`, `sweep`, and
`upgrade`, matching the authoritative public-command table. A checked-in parity test fails if that
table/registry and the endpoint enum drift. `submit` and `react` retain their separate run-scoped
schemas; removed commands and admin commands remain unavailable.

Each public command has a closed, bounded request schema and invokes the existing command/core
handler with the capability-derived repository. A supplied repository is only an assertion that
must match that binding. The proxy preserves the command's validation, authorization, text-safety,
output shape, and exit code; it grants no authority beyond the existing public handler and adds no
collaboration, run-scoped, or admin operation. File and stdin inputs are read and UTF-8/NUL-
validated by the contained CLI and sent as bounded content, never as a daemon-side path. Watches
and tails use repeated bounded page requests with short DB reads rather than an open transaction
or unbounded response. Thus containment removes direct DB access without removing the established
managed-run public surface.

## MCP process and provider injection

`quorum agent-mcp` is a managed-provider-process-scoped, tools-only MCP adapter. It uses the
official Rust MCP SDK at a Cargo.lock-pinned version and forwards typed operations to the daemon
through the injected local agent endpoint. The endpoint is not a Repository Service or arbitrary
database channel.

Per the 2026-11-16 owner decision, `quorum serve` binds this adapter in-process as a Streamable
HTTP server on its own loopback listener (`agent_mcp_listen`, default `127.0.0.1:0`) and exports
`QUORUM_AGENT_MCP_URL` (`http://<bound addr>/mcp`) beside the run's `QUORUM_RUN_ID` bearer to
every managed run, planners included. This is the generic runner contract for the default
Claude-compatible binary and any `agent_bin` substituted for it: Claude attaches with an explicit
`--mcp-config` entry of `"type": "http"`, its `url` taken from `QUORUM_AGENT_MCP_URL`, and an
`Authorization: Bearer ${QUORUM_RUN_ID}` header Claude itself expands from its process
environment, so the bearer never enters argv. There is no stdio fallback: if the listener cannot
bind or either env var is missing from a capability-bearing launch, the daemon refuses to spawn
rather than falling back to a stdio child. The transport is stateless — no sessions, no
server-initiated stream — so every `tools/list` and tool call is authorized and its inventory
resolved from the bearer alone on that one request; a live phase change (e.g., worker to rework)
is simply reflected the next time the client lists or calls tools, and needs no push notification
or control-frame handoff. This supersedes the earlier split of stdio injection for in-container
agents and a separately started HTTP listener for agents outside the container, described below.

Codex and Grok's own provider-native MCP configuration formats are unaffected by this decision.
Their own config entry (`mcp_servers.quorum = {command, args, env_vars}` for Codex; the
equivalent home-directory config for Grok) still names `quorum agent-mcp` as a stdio child that
each provider's own runtime spawns and feeds the named environment variables into, exactly as
before. That stdio adapter is unchanged by this section and is documented here because it is the
same binary and endpoint-forwarding code as the HTTP form.

`quorum agent-mcp` without `--listen` is a managed-provider-process-scoped, tools-only MCP server
over stdio. It uses the official Rust MCP SDK's stdio server transport and forwards typed
operations to the daemon through the injected local agent endpoint. A persistent Claude child
would retain this same MCP process and connection across its stdin-fed turns, but Claude no
longer uses this form (see above); Codex and Grok, which respawn per turn, each receive a new
stdio process per launch. Stdout is protocol-only; bounded diagnostics go to stderr and never
include request bodies, responses, or capabilities.

`quorum agent-mcp --listen <SOCKETADDR>` runs the same adapter as a separate Streamable HTTP
server at `/mcp` instead of stdio, sharing its implementation with `quorum serve`'s embedded
listener above. It is not part of the daemon and nothing launches it automatically: an operator
starts it with `QUORUM_AGENT_ENDPOINT` and `QUORUM_REPO`, and it reaches the daemon only through
the endpoint socket. Its limits are:

- Loopback addresses only, plain HTTP. A non-loopback address is a usage error, and a request
  whose `Host` is not a loopback name is refused.
- The run id is the only secret on this transport. A loopback port is reachable by every local
  user and process, not only the run it was started for, and plain HTTP gives the bearer no
  confidentiality on the host. Anyone on the machine who learns a live run id can act as that
  run for as long as it stays live.
- The run capability is the `Authorization: Bearer <run id>` header of each request. A missing or
  malformed header is answered `401` before MCP runs. The capability is read per request, never
  stored, and the daemon endpoint authorizes every call from it exactly as it does over stdio.
- Stateless: no sessions, no server-initiated stream, and therefore no
  `notifications/tools/list_changed`. A client learns a phase change by listing tools again.
- Like the stdio transport it advertises signalling tools by run phase: `submit_work`, `react`, and
  `task_note` to a worker; `submit_review`, `task_note`, and `alert_owner` to a reviewer. They
  proxy the endpoint's `Submit`, `React`, `AppendNote`, and `AlertOwner` operations. Both
  transports compute `tools/list` from one function, so stdio providers (Codex, Grok) are offered
  the same signals as Claude and never need a shell fallback. On stdio a signalling name outside
  the last listed phase inventory is an unknown tool, as `submit_plan` is.
  `AlertOwner` writes one critical feed message to the owner as the reviewer capability's agent.
  None is idempotent: each accepted call writes another row. `alert_owner`, like `quorum post`,
  has no rate or count bound: a live reviewer capability can post any number of alerts, each up
  to 8192 bytes.
- Bounded resources: at most 8 connections are served at once (further ones wait in the listen
  backlog) and at most 8 daemon endpoint exchanges are in flight, against the endpoint's 32
  connection slots. A request head must arrive within 10 seconds on a new or idle connection (so
  an idle keep-alive connection is closed after 10 seconds), a request must complete within
  15 seconds (`408` otherwise), and a body is at most 256 KiB (`413` otherwise). These bounds are
  enforced before the bearer is checked against the daemon, so a local process without any valid
  run id can still occupy all 8 connections and delay other callers; it cannot hold them past
  those time bounds without reconnecting. After SIGINT or SIGTERM open connections get 5 seconds
  to finish and are then dropped; a signal already sent to the daemon is not undone.
- The adapter keeps no per-request state between requests. The MCP library's per-service tool
  schema cache, which never evicts, is confined to one request by building a fresh service for
  each one.
- The role-scoped GitHub operations remain unimplemented on this transport as on stdio.
- Worker and reviewer prompts still instruct the shell commands. Managed Claude launches (and any
  `agent_bin` substituted for Claude) use this HTTP transport exclusively, through `quorum
  serve`'s own embedded listener rather than a separately started one (see above); Codex and Grok
  launches still inject the stdio server, unaffected by this transport or the decision that added
  it.

Every capability-bearing managed launch declares its role (`worker`, `reviewer`, or `planner`)
at the runner boundary, which refuses to spawn unless the run's wiring is complete and its
advertised tools cover the role's requirements in every phase the role can reach. Complete wiring
is `QUORUM_REPO`, `QUORUM_AGENT`, `QUORUM_RUN_ID` (the bearer), and `QUORUM_AGENT_ENDPOINT`, plus
`QUORUM_AGENT_MCP_URL` for Claude. The required tools are `submit_work`, `react`, and `task_note`
for a worker (initial and rework); `submit_review`, `alert_owner`, `task_note`, and the reviewer
GitHub tools for a reviewer; and `submit_plan` for a planner. A refusal is a `NonFailover`,
`InvalidInput` runner failure that the caller's ordinary launch-failure path handles; worker and
reviewer refusals are also logged and recorded in `errors` with source `agent_mcp_launch`, and a
planner refusal is recorded as its failed `planner-spawn` decomposition attempt. A
`Normal` launch carrying a run capability without a declared role is refused the same way, so no
managed run can skip the check.

The logical MCP server name is `quorum`, yielding client-visible names such as
`mcp__quorum__pull_request_read`. The daemon injects only this per-run server into ordinary worker
and reviewer launches:

- Claude receives an explicit generated `--mcp-config` plus `--strict-mcp-config`; this remains
  explicit when `--bare` is active. Since the 2026-11-16 owner decision the one entry in that
  config is the HTTP form above (`"type": "http"`, `url` from `QUORUM_AGENT_MCP_URL`, bearer
  header expanding `QUORUM_RUN_ID`), not a stdio `{command, args}` entry.
- Codex receives an invocation-local MCP configuration override naming `quorum agent-mcp` as a
  stdio child, as before. It MUST NOT mutate the operator's persistent Codex configuration and
  MUST preserve the provider-issued thread ID on resume.
- Restricted classifiers, planners, collectors, and doctors receive no GitHub MCP.

Claude keeps its established one persistent child across stdin-fed turns, and that child reuses
the one `QUORUM_AGENT_MCP_URL` and `QUORUM_RUN_ID` bearer for every turn — but the HTTP transport
itself is stateless (`get_info` advertises no `tools/list_changed` capability over HTTP, and every
`list_tools` result carries `ttlMs: 0` and a private cache scope), so there is no persistent MCP
session, control frame, or server-initiated notification to track. Each `tools/list` and tool call
is answered from the live inventory the daemon endpoint resolves for that one request. A rework or
other phase handoff is therefore visible the next time the client calls `tools/list` or a tool
outside the current phase's set, which the daemon-authorized capability alone enforces; there is
no separate relist acknowledgement step gating the pending turn. Because Claude is expected to
re-list rather than cache across turns, a client that ignores `ttlMs`/`cacheScope` and serves a
stale cached inventory is a provider/client defect this transport cannot detect or correct from
the server side.

Provider CLI syntax is covered by real installed-binary argument tests, including that Claude's
generated `--mcp-config` carries the HTTP entry and never the stdio `{command, args}` shape, and
that a managed launch refuses to start rather than falling back to stdio when the capability or
`QUORUM_AGENT_MCP_URL` is missing. Fake runners are insufficient because malformed MCP
configuration or protocol-level inventory handling fails outside their protocol.

## Role-scoped tool inventory

The server advertises only tools valid for the derived live run, current collaboration attempt,
and lifecycle generation. An agent cannot discover a forbidden mutation and cannot enable a
larger toolset through arguments or environment. On a phase change, the old list becomes invalid
immediately, and endpoint authorization is authoritative from that instant even if a client still
holds or invokes a cached tool name.

What gates a client's actual handoff differs by transport (see "MCP process and provider
injection" above). On the HTTP transport (Claude's managed launches, and the manual `--listen`
adapter), there is no acknowledgement or relist step: the transport is stateless and resolves
inventory fresh from the bearer on every request, so a phase change is simply reflected the next
time the client lists or calls tools, with no push notification. On the stdio transport (Codex,
Grok, and `quorum agent-mcp` run manually without `--listen`), the server instead pushes
`notifications/tools/list_changed` once it observes the phase change, via the `notify_phase_changes`
background task (`quorum/src/agent_mcp.rs:1511-1528`, exercised by `quorum/tests/agent_mcp.rs:557`).
That push is a liveness aid for a long-lived stdio client, not an authorization gate — the
endpoint re-checks every call against the live phase regardless of whether the client has
relisted.

| Tool | Reviewer | Rework worker | Initial worker |
|---|---:|---:|---:|
| `pull_request_read` | yes | yes | no |
| `add_issue_comment` | yes | yes | no |
| `pull_request_review_write` | yes | no | no |
| `add_comment_to_pending_review` | yes | no | no |
| `add_reply_to_pull_request_comment` | yes | yes | no |
| `resolve_review_thread` | yes | no | no |
| `github_operation_read` | yes | yes | no |
| `delivery_report_write` | no | yes | yes |

The GitHub-shaped names and core parameters follow the official GitHub MCP server where their
semantics fit. Quorum descriptions state the narrowed authority and expected workflow.

### `pull_request_read`

Accepted methods are `get`, `get_diff`, `get_files`, `get_review_comments`, `get_reviews`, and
`get_comments`. CI/status/check methods remain daemon-owned and are not advertised to reviewers.
Pagination inputs are bounded. Review-comment results include numeric comment ID, thread node ID,
path, revision, diff side, line/range, nearby code, resolved state, and outdated state when
GitHub provides them.

### `add_issue_comment`

GitHub models a general PR comment through the issue-comment endpoint. The supplied issue number
must equal the bound PR. `body` is authored GitHub-flavored Markdown. This tool cannot target a
standalone issue in the first increment.

Implemented bounds (delivery slice 3). Both tools are admitted by the endpoint into the outbox
and executed by the daemon executor; the adapter waits at most 8 seconds (below its HTTP request
bound) and otherwise returns the pending `attemptId`/`operationId` for `github_operation_read`.
A mismatched `owner`/`repo`/PR number is `forbidden_operation`. Reads page with `page` and
`perPage` (1–100, default 30); each result's serialized JSON fits 48 KiB, text fields are
clipped per field, items that do not fit are counted in `items_omitted`, `get_diff` returns
newline-aligned pages of at most 40 KiB of escaped diff text, and `truncated` marks any clipping.
Review comments report `outdated` from the missing current-diff line; thread node ID and resolved
state need GraphQL and arrive with the thread slice (see `resolve_review_thread`). A comment body is at most 32 KiB, non-blank,
NUL-free, and must close every code fence; it is posted from a JSON stdin document followed by a
blank line and the hidden marker. Without `clientRequestId`, a comment's client request ID is a
digest of its canonical request, so an identical retry returns the original operation; each read
is its own operation. Failures surface as typed tool errors: `github_rate_limited`,
`github_unavailable`, `github_rejected`, `github_invalid_response`, `github_outcome_unknown`
(a possibly-sent write, never re-sent), and `github_operation_cancelled`.

Until provisioning-bound attempt issuance lands, the endpoint resolves the run's attempt on its
first collaboration call (`ensure_run_attempt`): an attempt bound to the run is reused only while
it is `active` for the same lifecycle generation and launch SHA; when no attempt is bound, a new
attempt is issued under the ordinary issuance checks. A bound attempt that cannot serve the run
is never reused or replaced for it; the call fails with a distinct clean-negative code (no
`errors` row) per cause:

- `attempt_generation_superseded`: the task's lifecycle generation (`rework_round`) or the
  reviewer launch SHA advanced after the attempt was issued. This is the case of a run that
  stays live across a new turn, for example a sticky worker resumed for the next rework round.
- `attempt_not_active`: the bound attempt is no longer `active`.
- `operation_unavailable` carrying `attempt_binding_mismatch`: the attempt's task, agent, role,
  or PR differs from the run's daemon-derived authority.

An active attempt whose run capability is revoked (by any path) or
missing is terminal: generic sweep, attempt issuance, operation admission, and executor claim
each revoke it, end its retention, and cancel its queued provably unsent rows; the executor
neither claims nor starts a send for it. A claimed or possibly-sent row keeps its disposition and
pins the group until settled, after which the group is reclaimed.

### `pull_request_review_write`

Only `method=create` and `method=submit_pending` are accepted.

- `create` requires `commitID` equal to the immutable reviewer launch SHA and creates or resumes
  the exact collaboration attempt's pending review.
- `submit_pending` requires `event=COMMENT`. `APPROVE`, `REQUEST_CHANGES`, dismissal, deletion,
  and arbitrary review IDs are rejected.
- The submitted `body` is the authored complete-review summary. Publication does not transition
  the Managed Task; the existing explicit `quorum submit` verdict remains separate.

GitHub's pending review is a slot for one publishing actor on one PR, not an independent draft per
Quorum attempt. Quorum grants that remote slot to at most one reviewer collaboration attempt. A
fresh-capability resume of the exact pending reviewer turn adopts the attempt's durable
request/review identity rather than creating a second review. A different launch SHA, re-review,
or R1/R2 role cannot adopt the draft; before it starts, the daemon must complete the owned-orphan
cleanup protocol below. Deletion remains unavailable to agents but is a narrow daemon
housekeeping operation.

### `add_comment_to_pending_review`

The reviewer supplies `path`, `line`, `side`, optional `startLine`/`startSide`, `subjectType`, and
Markdown `body`. Quorum verifies that the anchor exists on the immutable launch SHA before the
daemon publishes it. An invalid or outdated anchor is rejected rather than downgraded silently
to a general comment.

### `add_reply_to_pull_request_comment`

The numeric `commentId` must resolve to a review comment on the bound PR. The daemon posts the
reply through GitHub's reply endpoint so it remains in that thread. Rework workers may respond to
findings; reviewers may resolve, reaffirm, or discuss them. A missing, foreign, or general issue
comment ID is rejected.

### `resolve_review_thread`

Only the current reviewer may resolve a thread returned by `pull_request_read`. The thread must
belong to the bound PR. Workers cannot resolve findings against themselves. Unresolve is deferred
until a concrete workflow needs it.

Implemented bounds (delivery slice 5). Both tools are admitted into the outbox like
`add_issue_comment`; role/phase gating is the endpoint's (a worker's resolve is
`forbidden_operation`). Before any mutation, the executor lists the bound PR's review threads
with one paged GraphQL read (at most 1,000 threads, 100 comment IDs per thread, and a
1,000-character diff-hunk tail per thread; a larger listing fails closed). A `commentId` in none
of those threads, including a comment on another PR or a general issue comment, fails unsent as
`review_comment_not_found`; a `threadID` not on the bound PR fails unsent as
`review_thread_not_found`. A lookup outage is retried as provably unsent. The reply goes to the
thread's top-level comment through `POST pulls/{n}/comments/{id}/replies` with the operation
marker appended; its result carries the reply ID and the thread's node ID, path, line, revision,
original revision, diff-hunk context, resolved state, and outdated state. A possibly-sent reply is
reconciled only by its exact marker among the root's replies; a possibly-sent resolve only by
GitHub's resolved state, which is idempotent, so an already-resolved thread succeeds without a
mutation. Otherwise the write stays ambiguous and is never re-sent. `get_review_comments` now
joins each comment to its thread, adding `thread_id` and `resolved` and taking `outdated` from
GitHub's thread state.

### `delivery_report_write`

This Quorum-owned tool records bounded structured delivery evidence before completion:

```json
{
  "summary": "Concise delivered outcome in GitHub-flavored Markdown",
  "changes": ["Bounded concrete change"],
  "verification": [
    {"command": "cargo test -p quorum-core", "outcome": "passed"}
  ],
  "risks_or_notes": ["Optional bounded note"]
}
```

The report is run/task scoped, last-write-wins only for the same live worker run, and immutable
after the completion signal is accepted. It is evidence supplied by the worker, not proof that a
command ran. Missing reports remain valid and render explicitly as not reported.

## Markdown fidelity and presentation

All authored bodies enter as JSON strings. Quorum validates UTF-8 by construction, rejects NUL,
applies fixed per-body and aggregate byte/scalar limits, and sends bodies as JSON API input or an
equivalent non-shell body stream. It MUST NOT interpolate authored text into shell syntax or a
command argument.

Quorum preserves line breaks, blank lines, indentation, lists, tables, block quotes, links,
inline code, fenced code, and suggestion fences. It may append a blank-line-separated hidden
idempotency marker and may prepend a stable visible attribution block to a review summary. Those
additions must not enter or split authored Markdown constructs.

Reviewer prompts keep the current complete-review and cumulative-disposition contracts. They now
teach the pending-review sequence:

1. create a pending review for the launch SHA;
2. add every line-specific finding inline;
3. submit that review with one complete Markdown summary using `event=COMMENT`; and
4. only after publication succeeds, submit the separate matching Quorum verdict.

Rework prompts require replies on the applicable inline threads for fixed, rebutted, accepted, or
still-open blockers. Cross-cutting responses may use a general PR comment.

## Durable GitHub-operation outbox

A forward-only migration adds bounded repository-local collaboration attempts and an outbox.
Names below are normative; exact column order is not.

```sql
CREATE TABLE github_collaboration_attempts (
  attempt_id           TEXT PRIMARY KEY,
  task_id              INTEGER NOT NULL REFERENCES tasks(id),
  agent                 TEXT NOT NULL,
  role                  TEXT NOT NULL CHECK(role IN ('worker','reviewer')),
  pr_number             INTEGER NOT NULL,
  head_sha              TEXT,
  lifecycle_generation  INTEGER NOT NULL,
  active_run_id         TEXT REFERENCES run_capabilities(run_id),
  review_owner_marker    TEXT UNIQUE,
  state                 TEXT NOT NULL
                        CHECK(state IN ('active','awaiting_resume','completed','revoked')),
  review_sealed         INTEGER NOT NULL DEFAULT 0 CHECK(review_sealed IN (0,1)),
  next_review_sequence  INTEGER NOT NULL DEFAULT 0,
  created_at            INTEGER NOT NULL,
  updated_at            INTEGER NOT NULL,
  expires_at            INTEGER NOT NULL,
  UNIQUE(active_run_id)
);

CREATE TABLE github_agent_operations (
  id                 INTEGER PRIMARY KEY AUTOINCREMENT,
  operation_id       TEXT NOT NULL UNIQUE,
  client_request_id  TEXT NOT NULL,
  attempt_id          TEXT NOT NULL REFERENCES github_collaboration_attempts(attempt_id),
  created_by_run_id   TEXT NOT NULL REFERENCES run_capabilities(run_id),
  task_id            INTEGER NOT NULL REFERENCES tasks(id),
  agent               TEXT NOT NULL,
  role                TEXT NOT NULL CHECK(role IN ('worker','reviewer')),
  pr_number           INTEGER NOT NULL,
  head_sha            TEXT,
  kind                TEXT NOT NULL,
  request_json        TEXT NOT NULL,
  state               TEXT NOT NULL
                      CHECK(state IN ('queued','running','succeeded','failed','cancelled')),
  send_state          TEXT NOT NULL DEFAULT 'not_started'
                      CHECK(send_state IN ('not_started','definitely_unsent',
                                           'ambiguous','confirmed')),
  attempts            INTEGER NOT NULL DEFAULT 0,
  next_attempt_at     INTEGER,
  deadline_at         INTEGER NOT NULL,
  review_sequence     INTEGER,
  github_marker       TEXT,
  remote_object_id    TEXT,
  response_json       TEXT,
  error_kind          TEXT,
  error_summary       TEXT,
  completed_after_revocation INTEGER NOT NULL DEFAULT 0
                                     CHECK(completed_after_revocation IN (0,1)),
  created_at          INTEGER NOT NULL,
  updated_at          INTEGER NOT NULL,
  expires_at          INTEGER NOT NULL,
  UNIQUE(attempt_id, client_request_id),
  UNIQUE(attempt_id, review_sequence)
);

CREATE TABLE github_review_publication_slots (
  publisher_scope      TEXT NOT NULL,
  pr_number            INTEGER NOT NULL,
  task_id              INTEGER NOT NULL REFERENCES tasks(id),
  attempt_id           TEXT REFERENCES github_collaboration_attempts(attempt_id),
  state                TEXT NOT NULL
                       CHECK(state IN ('probing','owned','cleanup_required',
                                       'cleanup_running','blocked')),
  pending_review_id    TEXT,
  review_owner_marker  TEXT,
  create_send_state    TEXT NOT NULL DEFAULT 'not_started'
                       CHECK(create_send_state IN ('not_started','definitely_unsent',
                                                   'ambiguous','confirmed')),
  cleanup_attempts     INTEGER NOT NULL DEFAULT 0,
  next_cleanup_at      INTEGER,
  cleanup_deadline_at  INTEGER,
  error_kind           TEXT,
  error_summary        TEXT,
  created_at           INTEGER NOT NULL,
  updated_at           INTEGER NOT NULL,
  PRIMARY KEY(publisher_scope, pr_number),
  UNIQUE(attempt_id)
);
```

Attempt states are `active`, `awaiting_resume`, `completed`, and `revoked`. Operation states are
`queued`, `running`, `succeeded`, `failed`, and `cancelled`. Requests are immutable after enqueue;
only execution/send state and result fields change. Every outbound GitHub mutation uses the closed
send states `not_started`, `definitely_unsent`, `ambiguous`, and `confirmed`; local delivery-report
storage does not enter this remote executor. `request_json` and `response_json` use closed,
kind-specific schemas and fixed aggregate limits. Operation retention is owned by the parent
collaboration attempt, not by the operation's terminal timestamp. While an attempt is `active` or
`awaiting_resume`, its `expires_at` and every one of its operation rows' `expires_at` use the closed
`COLLABORATION_PINNED_EXPIRES_AT` daemon constant, greater than every accepted runtime clock value.
This includes terminal rows with resolved send dispositions, confirmed idempotency identities, and
every accepted review-sequence predecessor, whether or not the review has been sealed. The value
is neither agent input nor operator configuration, and no operation is independently sweepable
while its parent remains live or exactly resumable.

A terminal row that still has `send_state=ambiguous` is recovery-authoritative and remains pinned
until exact marker/predicate evidence or a qualifying Repository Service idempotency/fence result
resolves the remote effect. An attempt becomes irreversibly terminal only as `completed` or
`revoked`, with `active_run_id=NULL`. It becomes reclamation-ready only after every claimed child
has completed or been killed and reaped, every operation is terminal with a resolved remote send
disposition, and any owned pending-review slot has been released through the exact cleanup rules
below. The first guarded `BEGIN IMMEDIATE` transaction that proves all of those conditions sets
one fixed seven-day `expires_at` on the attempt and all of its operation rows. Starting this shared
window is all-or-nothing; a later operation-level result cannot create an earlier deadline. An
unresolved ambiguous operation or blocked cleanup leaves the group pinned and counted against the
fixed caps rather than trading correctness for reclamation.

`active` and `awaiting_resume` attempts remain tied to the persisted exact pending turn rather than
becoming reusable identities. Pinning changes retention, not execution: retry-count and wall-clock
bounds still terminalize executable work after one hour, and a pinned row grants no agent or
lifecycle authority. Thus live attempts are bounded in count and operation volume, safely
reclaimable groups receive a finite post-settlement lifetime, and only exact unresolved remote
ambiguity or a fail-closed pending-review cleanup blocker can retain a terminal group beyond that
window under the existing retry and cap accounting.

State combinations are closed and enforced: `succeeded` requires `confirmed`; a send claim enters
`running` only with `ambiguous`; a queued row is never `confirmed`; and `confirmed` is never sent
again. Cancelling a queued `not_started` or `definitely_unsent` row retains that disposition as
proof that it produced no remote effect. A terminal `failed` or `cancelled` row may retain
`ambiguous` solely to record that remote disposition is unknown, but no ordinary or operator retry
may turn that ambiguity into another mutation without the proof required below.

Every mutation accepts an optional `clientRequestId`, matching the role of an idempotency key. If
it is absent, the adapter derives it from the collaboration attempt, operation kind, target, and
canonical closed-schema request. The `operation_id` and hidden marker are deterministic from the
attempt and client request ID. Identical retries across fresh-capability resumes of the exact turn
therefore return the original durable operation without relying on agent discipline; a caller
supplies a distinct ID only when intentionally repeating identical content. Every write body
receives the marker where GitHub permits one. Attempt terminalization, retention-window start, and
exact continuation do not change its marker, request, or Repository Service idempotency key.

A mutation send claim atomically changes `queued -> running` and
`not_started|definitely_unsent -> ambiguous` in its guarded `BEGIN IMMEDIATE` transaction before
Repository Service I/O. A successful response or exact marker/state reconciliation changes the
row to `succeeded/confirmed` and persists the remote object ID when one exists. The same live
invocation may record `definitely_unsent` only with a closed transport proof that no request was
handed off: it returns to `queued` if authority remains valid or becomes `cancelled` if revocation
won. Timeout, cancellation, process death, lost response, daemon crash, or an unrecognized result
leaves `send_state=ambiguous`. For pending-review create, this operation state and the slot's
`create_send_state` are a single coupled state machine: every transition compares and updates both
in the same transaction, and disagreement blocks the slot as a storage fault.

A due row with `send_state=ambiguous` is reconciliation-only. Its claim may query the exact
PR/review/thread for the marker or an operation-specific idempotent state predicate, but it MUST
NOT repeat a non-idempotent mutation merely because the marker is absent. A marker hit or predicate
proving the requested effect records `confirmed`; an absent marker authorizes another send only if
the Repository Service either applies the same stable idempotency key with an exactly-once replay
contract or returns a closed operation-scope ordering fence proving the prior invocation has a
terminal no-effect disposition and the marker read is linearized after it. The latter result moves
the row to `definitely_unsent`; the next send claim must re-enter `ambiguous` before I/O. A generic
GET, elapsed delay, consecutive empty reads, local child exit, or adapter restart is not a fence.
Without marker evidence, an idempotent predicate, or one of those Repository Service guarantees,
bounded recovery fails closed rather than risking a duplicate.

Admission is checked in the enqueue transaction after logically expired terminal attempt groups
are swept. The sweeper never deletes an operation independently. In one `BEGIN IMMEDIATE`
transaction it rechecks that the parent is `completed` or `revoked`, has no active run or
publication slot, is reclamation-ready, and has passed the shared `expires_at`; it then deletes all
child operations before deleting the attempt. Exact-continuation adoption, mutation claims,
successful lifecycle-submit admission (including reviewer verdict admission), non-resumable
terminalization, retention-window start, and sweep all serialize on the same write lock. Adoption
can succeed only from `awaiting_resume`, and a mutation claim only from `active`. If adoption wins
first, sweep observes a live parent and deletes nothing. If a claim wins first, terminalization may
revoke its authority but the group cannot become reclamation-ready until the bounded child and
remote disposition settle. If terminalization wins first, later adoption and publication fail
before reclamation can proceed. No network call occurs in any of these transactions.

The fixed initial limits are 64 nonexpired operations created by one run, 128 per collaboration
attempt, 512 per task, and 4,096 in the repository database. All four counts include terminal
retention rows, live-attempt-pinned rows, and recovery-pinned ambiguous rows, so persistent storage,
not only active work, is bounded. A request that would exceed any limit returns a typed
`capacity_exceeded` result and creates no row. If a delayed exact continuation or unresolved
ambiguity fills a cap, new publication fails closed and status surfaces the pinned count and
operation IDs; no sweep, age threshold, or manual prune may discard that identity to regain
capacity. Limits are closed daemon constants, not agent input or configuration that a managed run
can raise.

Attempt creation is separately capped at 16 nonexpired attempts per task and 1,024 in the
repository database, including terminal-retention and recovery-pinned attempts. It returns the
same fail-closed capacity outcome before provisioning if either cap is reached. Thus the identity
table cannot become an unbounded side channel around the operation-row limits. Publication-slot
admission is separately capped at 16 rows per task and 1,024 in the repository. A slot row is
deleted after successful release, so probing or blocked cleanup cannot create an independent
unbounded row class even before its first reviewer attempt is created.

The single daemon claims one queued operation with a guarded `UPDATE ... RETURNING` inside
`BEGIN IMMEDIATE`. Claim eligibility atomically revalidates that the attempt is active, its
`active_run_id` names a live capability, and the capability, task phase, agent, role, PR,
lifecycle generation, and reviewer launch SHA still match. A queued row that fails revalidation
becomes `cancelled`; it is never sent. Task cancellation, authoritative phase exit, launch-head
invalidation, or non-resumable teardown revokes affected attempts and cancels all their queued
rows in the same lifecycle transaction. A resumable process interruption instead changes the
attempt to `awaiting_resume`; no row is claimable until the exact-continuation adoption transaction
reactivates it.

After claim commits, the daemon performs the network call and records the bounded result in a new
transaction. The claim commit is the local point of no return: cancellation or revocation racing
after it cannot recall a request already handed to GitHub. Such a call may produce one remote
write, but its row is marked `completed_after_revocation=1`, it cannot satisfy a lifecycle guard,
and no later operation in that attempt is sent. For a reviewer mutation, the executor first fetches
the current remote PR head without a transaction, then the claim transaction requires that
observation to equal the launch SHA and that the local authority generation has not changed. A
head move discovered there revokes the attempt. GitHub cannot participate in the SQLite
transaction: the unavoidable remote head-move race after that final observation may produce one
stale write, but a later mismatch has the same completed-after-revocation disposition and can
never authorize a verdict.

On graceful shutdown the daemon stops claiming new rows and gives a claimed Repository Service
call only its existing 30-second kill/reap bound. Startup treats every orphaned `running` row as
reconciliation-required with its persisted send state. If its attempt is active or later exactly
adopted, the executor applies the ambiguity rules above before any possible resend. If the attempt
is revoked, startup may perform the read-only marker/predicate check to record whether the
already-authorized call landed, but it never resends. A definite pre-handoff failure may become
`cancelled`; an absent marker for an ambiguous revoked write remains an inconclusive,
non-resendable terminal record and may later record `completed_after_revocation=1` if the marker
appears. Network calls, sleeps, and response parsing never hold a DB transaction.

Each operation permits at most eight claim/reconciliation cycles and at most one hour from
`created_at`; the earlier limit wins. Backoff is exponential with jitter and a fixed maximum.
Crossing either bound atomically changes the row to `failed` with `retry_exhausted`, and no
automatic path sends it again. Saturation and exhaustion are infrastructure outcomes: they create
no `errors` row and consume no rework, reviewer-provision, or provider-retry budget. The caller
receives the terminal result. If an exhausted operation is required by a pending lifecycle submit,
the daemon uses the existing durable parking path and preserves the exact attempt and marker for
operator recovery; recovery reconciles that same operation rather than minting a new ID. An
ambiguous exhausted row remains reconciliation-only after operator recovery unless the exact
marker/predicate or Repository Service idempotency/fence proof authorizes a disposition. Its
operation and attempt remain recovery-pinned across ordinary retention and daemon downtime. No
task retry, continuation, operator action, or new capability may replace that operation or attempt
while ambiguity is the reason for the park; it must adopt or reconcile the exact retained identity.

`github_operation_read` returns `queued`, `running`, `succeeded`, `failed`, or `cancelled`, plus
the row's closed send disposition, only when the caller is the live `active_run_id` of the
operation's attempt. It never returns the hidden marker or transport credentials. A freshly
provisioned exact continuation can therefore observe adopted operations and distinguish a queued
unsent write from reconciliation-required ambiguity; a revoked prior run cannot. A tool call waits
at most the existing 30-second publication bound; if unfinished it returns the operation ID and a
pending result rather than blocking the agent or creating a second request.

### Daemon-owned pending-review slot and cleanup

`publisher_scope` is an opaque, stable Repository Service namespace: credentials that GitHub
treats as the same pending-review actor MUST resolve to the same scope. It is daemon-derived,
never agent input, and contains no deployment user or account, GitHub App installation,
session, or key-management identity. This contract does not choose the eventual GitHub App
actor; it only requires an adapter to preserve the namespace equivalence needed for safe
serialization and cleanup.

Every reviewer attempt gets an unguessable daemon-owned `review_owner_marker` with at least 128
bits of randomness that is not returned to the agent. The `create` operation initializes the
pending review body with that hidden marker, and `submit_pending` appends the same marker after the
authored summary. A successful or reconciled create persists the remote review ID in the
publication slot. If the create response is lost, the marker, publisher scope, PR, and immutable
launch SHA are the recovery identity; the daemon never guesses from review position or body text.

Every create claim, including a retry after `definitely_unsent`, atomically changes its slot's
`create_send_state` from either `not_started` or `definitely_unsent` to `ambiguous` in the same
guarded transaction that changes the operation from `queued` to `running`. The transaction also
requires that the slot is still `owned` by that operation's attempt; only after it commits may the
daemon begin Repository Service I/O. A cleanup transition that wins the transaction race prevents
the claim and therefore the send; a claim that wins leaves persisted ambiguity before cleanup can
observe it. Sending a create while the slot is `not_started` or `definitely_unsent`, or claiming
one from `ambiguous` or `confirmed`, is forbidden.

A successful response or exact marker reconciliation changes the send state to `confirmed`. The
same live Repository Service invocation may change it from `ambiguous` to `definitely_unsent` only
when a closed transport result proves that it failed before handing any request to GitHub; this
completed invocation may schedule the same durable operation for a bounded retry. Before that
retry performs any I/O, its next claim must atomically change `definitely_unsent` back to
`ambiguous` under the rule above. Timeout, cancellation, process death, lost response, daemon
crash, or an unrecognized result leaves the state `ambiguous`. Thus `not_started` and
`definitely_unsent` are true only while no create invocation is in flight or can still land from a
prior invocation. After a crash, startup defaults conservatively from the persisted pre-I/O state
without inferring non-delivery from a dead child.

Before provisioning the first reviewer or any distinct re-review/R1/R2 attempt, the daemon
atomically inserts the unique `(publisher_scope, pr_number)` slot in `probing` state. It commits,
uses the Repository Service to read that publisher's current pending review, and then performs one
of these guarded dispositions:

- no pending review: create the new collaboration attempt and capability and change the slot to
  `owned` by that attempt in one `BEGIN IMMEDIATE` transaction;
- one pending review whose stored ID (when known), owner marker, PR, publisher scope, and original
  launch SHA match a terminal Quorum attempt: change the slot to `cleanup_required` for that exact
  attempt; or
- a missing/foreign marker, mismatched known ID or SHA, multiple candidates, or an active different
  attempt: change the slot to `blocked`, delete nothing, and provision no reviewer.

Exact-continuation adoption is the only exception to the distinct-attempt probe: it requires the
existing `owned` slot to name the same collaboration attempt in addition to all prior adoption
checks. A terminal attempt, task cancellation, head invalidation, failed/cancelled review
predecessor after create, or create completed after revocation changes an `owned` slot to
`cleanup_required` in the same result/lifecycle transaction. Cleanup remains required even when
the owning task is terminal; cancellation removes agent authority, not daemon housekeeping.

`cleanup_required` is not yet claimable while any network operation for the old review attempt is
still running or reconciliation-required. The daemon first lets the bounded child finish or
kills and reaps it, records/reconciles its local outcome, and proves that no queued row can be
sent. Killing and reaping proves only local process ownership; it does not prove that GitHub has
finished an already-sent request. An `ambiguous` create is therefore reconciliation-only and is
never resent merely because a pending-review read is empty. A late create result persists its
review ID and leaves the slot cleanup-required; it never replaces a newer owner.

The daemon claims cleanup with a guarded `cleanup_required -> cleanup_running` update under
`BEGIN IMMEDIATE`; that transaction also cancels every still-queued create row while retaining its
send disposition. It commits, then performs no more than a bounded read/delete/re-read sequence
through the Repository Service. It deletes only the current pending review with the exact stored
owner marker, PR, publisher scope, launch SHA, and remote ID when known. After that transition has
made every queued create permanently unclaimable, no pending review is idempotent cleanup success
for `not_started` or `definitely_unsent` because no invocation is in flight and no prior invocation
can still land. A `confirmed` create has a persisted remote ID; cleanup addresses that exact ID
instead of trusting an empty pending-review listing. An exact delete success, authoritative
exact-ID lookup showing it is no longer pending, or 404 after the exact delete is success because
the one create has already reached a terminal remote disposition.
A timeout or crash after delete is reconciled through that exact ID: confirmed non-pending state
completes cleanup, while the same exact marker may be retried. A foreign or ambiguous review is
never deleted and makes the slot `blocked`.

For `ambiguous`, an empty read is only one negative observation. It leaves the slot
`cleanup_required`, increments the bounded reconciliation count, and schedules another read after
backoff; it cannot release the slot or authorize another create. Reconciliation succeeds if the
marker later appears. Before deleting it, the daemon durably records the remote ID and changes the
send state to `confirmed` in a guarded transaction; the subsequent exact delete/re-read can then
be reconciled across another crash. Ambiguous reconciliation may also succeed on absence only if
the Repository Service returns a closed publisher-scope/PR fence proving that every create
admitted before the fence—including a request whose caller was killed—has reached a terminal
remote disposition and that the final pending-review read is linearized after those dispositions.
A generic successful GET, elapsed delay, consecutive empty reads, local child exit, or adapter
restart is not such a fence. An adapter that cannot provide the guarantee, including a self-hosted
`gh` child killed after possible send, MUST leave the slot blocked when bounded reconciliation
exhausts rather than guess that the draft will never appear.

Cleanup and the initial empty-slot probe share a maximum of eight claim/reconciliation cycles and
one hour per recovery generation, use bounded backoff, the existing 30-second command kill/reap
and output limits, and never hold a database transaction across GitHub I/O. Each empty read of an
`ambiguous` create consumes a cycle but does not alter its ambiguity. Exhaustion changes the slot
to `blocked`; it does not create a verdict, lifecycle transition, rework, or reviewer/provider
budget charge. A nonterminal task waiting for the slot uses the existing durable infrastructure
parking path. A terminal owner retains a bounded status-visible cleanup blocker. An
operator-authorized retry of a later parked task may reset the same slot's cleanup generation
and rebind only its waiting-task pointer after infrastructure repair, but it does not create a new
slot, owner marker, review, or automatic unbounded retry path. Transitioning an owned attempt to
cleanup starts a fresh bounded cleanup generation; time spent in the valid owned review turn does
not consume its cleanup deadline.

Graceful shutdown stops new probe and cleanup claims. A claimed Repository Service child receives
the same bounded kill/reap treatment as an agent operation, and the signal itself neither releases
the slot nor changes lifecycle. Startup treats `probing` and `cleanup_running` as
reconciliation-required, retaining the exact marker, review ID, attempt count, and deadline; it
reads remote state before any delete or slot release.

Only after marker-verified deletion, absence with `not_started`/`definitely_unsent`, exact-ID
non-pending proof for `confirmed`, or a fenced final absence for `ambiguous` does the daemon delete
the slot row. A distinct attempt then repeats the fresh probe before atomically acquiring the
slot. This barrier applies on startup, re-review, and the R1-to-R2 handoff, so a new reviewer can
neither attach to stale draft content nor bypass cleanup during a GitHub outage. The cleanup
result is publication housekeeping only and never substitutes for, infers, or posts a formal
review verdict.

A successful `submit_pending` result, including marker reconciliation after a crash, releases its
attempt's owned slot because the review is no longer pending. A distinct attempt still performs
the fresh remote probe, which fails closed if GitHub contradicts that recorded result.

### Pending-review ordering

Review publication is one durable sequence within the reviewer collaboration attempt. `create`
atomically receives sequence zero. Each accepted inline finding receives the next sequence. An
accepted `submit_pending` receives the final sequence and sets `review_sealed=1` in the same
transaction; after sealing, new inline findings and a second submit are rejected. The executor may
claim a review-sequence row only after every lower sequence has `succeeded` without
`completed_after_revocation`. A queued, running, or backing-off predecessor blocks later rows; a
failed or cancelled predecessor terminally fails its dependents without sending them to GitHub.
If create may have landed, that failure also schedules the daemon-owned cleanup barrier before any
distinct reviewer attempt.

This serializes create, all accepted inline findings in enqueue order, and final COMMENT
submission even when later rows are otherwise due first. The reviewer lifecycle submit guard
requires the exact current attempt to be sealed, every sequence through the final submit to have
succeeded without post-revocation completion, the final operation to be `submit_pending`, and the
immutable launch SHA still to equal a freshly fetched remote PR head. After that bounded fetch,
the database proof and unchanged-authority check occur in one `BEGIN IMMEDIATE` transaction; the
transaction's admission of the lifecycle verdict also changes the attempt to `completed` and
clears `active_run_id`. A revocation transaction instead makes verdict admission permanently
impossible. These are the only transitions that release the live-attempt retention barrier, so all
succeeded predecessors and their idempotency identities remain durable until verdict admission
has succeeded or can no longer succeed. The same unavoidable post-fetch remote race as the
existing launch-SHA attestation remains. A pending summary alone, or a succeeded submit with any
missing/queued/running/failed/cancelled predecessor, cannot authorize the verdict.

## Repository Service execution

All operation kinds call one daemon-owned `RepositoryService` interface. The initial self-hosted
adapter may use the installed `gh` binary and its existing daemon-side authentication, but bodies
must cross stdin/JSON rather than argv. Command execution reuses the existing 30-second timeout,
kill/reap behavior, and 1 MiB stdout/stderr caps.

The interface is provider-neutral at Quorum's boundary. In a managed deployment, an adapter
supplied by the deployment operator may send the same typed operation to a trusted credential
broker that mints exact-repository, minimum-permission, short-lived GitHub App installation
authority. The Quorum runtime never receives the deployment's user or account, GitHub App
installation, key-management, or session identity.

Every mutation response uses a closed disposition: confirmed effect with exact remote evidence,
definitely unsent with pre-handoff transport proof, or ambiguous. An adapter may additionally
claim stable-key exactly-once replay or an operation-scope ordering fence only when its
implementation and conformance tests prove the semantics stated in the outbox section. Ordinary
GitHub/`gh` marker reads do not provide either guarantee. The initial self-hosted adapter therefore
keeps a lost-response comment, inline finding, reply, or review submission reconciliation-only
until its marker appears; bounded exhaustion parks/fails closed instead of resending from absence.

Formal approval, request-changes, branch publication, cleanup, checks, and merge may share the
Repository Service implementation later, but agent tools never expose those methods. The first
increment must not combine this refactor with a semantic merge-flow rewrite.

## Failure and outage behavior

GitHub transport failures, timeouts, 5xx responses, secondary rate limiting, and unavailable API
components are infrastructure outcomes. They MUST NOT:

- create an `errors` row for an expected retryable outcome;
- submit a review verdict;
- produce `VerdictChanges`, `ChecksFailed`, or `AgentFailed`;
- consume rework or reviewer-provision budgets; or
- duplicate a comment, inline finding, reply, or submitted review.

Retryable operations remain queued only within the fixed attempt and wall-clock bounds above,
using bounded exponential backoff and jitter. A queued `ambiguous` row retries reconciliation,
not the mutation; only `not_started` or `definitely_unsent` may take a send claim. Permanent
closed-schema input errors fail the operation and return actionable tool feedback. Authorization
loss, repository deselection, credential failure, or an invalid current PR target fails closed and
is surfaced as an infrastructure/authority condition for operator recovery; it is never rewritten
as code rework.

A reviewer lifecycle submit is atomically rejected unless the sealed review sequence satisfies
the complete predecessor and immutable-SHA guard above. This is a core submit guard, not a prompt
rule. Every worker or reviewer lifecycle submit is also rejected while its collaboration attempt
has any accepted mutation queued, running, failed, cancelled, or succeeded only after revocation.
An accepted lifecycle submit records admission, changes the exact attempt to `completed`, and
clears `active_run_id` in that same `BEGIN IMMEDIATE` transaction; non-resumable authority loss
records `revoked`, clears the binding, and cancels unclaimed writes in its lifecycle transaction.
Until one of those transactions commits, the attempt remains `active` or `awaiting_resume` and its
complete operation identity set remains pinned. For a reviewer, lifecycle-submit admission is the
verdict-admission point and includes the complete predecessor and immutable-SHA proof above.
If the coding-runner turn ends while GitHub publication remains pending, the daemon preserves the
exact attempt as `awaiting_resume` for bounded reconciliation and does not infer completion or a
verdict from the model's text.

## Initial PR description

After publishing the exact worker commit and before creating the initial PR, the daemon renders:

```markdown
## Outcome

<delivery-report summary, or explicit not reported>

## Changes

<bounded delivery-report changes, or explicit not reported>

## Verification

<command/outcome entries, or explicit not reported>

## Task

**Quorum task:** #<id> — <accepted title>

<accepted task body, or explicit no task body>

## Notes

<bounded risks/notes when present>
```

The accepted task title/body are copied from daemon-owned task state, not agent input. Rendering
is deterministic and escapes only text that would break Quorum-owned structure; authored Markdown
inside designated fields remains intact. Raw transcripts, progress notes, provider output, and
credentials never enter the body. Existing-PR continuation/review-only tasks do not overwrite an
externally authored body in the first increment.

## Security and negative evidence

Required tests include:

- a worker cannot advertise or invoke reviewer-only tools;
- a reviewer cannot request APPROVE, REQUEST_CHANGES, merge, PR creation, or a raw API call;
- run A cannot address task, PR, revision, operation, comment, or thread belonging to run B;
- the contained CLI reaches every checked-in public command through the endpoint with matching
  validation, output, and exit codes, while admin/removed commands, raw SQL, daemon paths, and
  unknown operations are rejected;
- revoked and ended capabilities enqueue nothing;
- queued writes are cancelled on task cancellation, phase exit, non-resumable revocation, and
  reviewer head movement; a running write in each race is reconciled at most once and never
  authorizes lifecycle after revocation;
- graceful and forced shutdown with queued/running writes preserves the point-of-no-return and
  reconciliation rules without inferring a lifecycle outcome;
- a fresh capability for the exact persisted Claude/Codex continuation adopts the same attempt,
  operation IDs, markers, and pending review, while a changed task/role/PR/SHA/turn cannot adopt;
- a persistent Claude initial-worker turn, intervening review, and warm rework turn use the same
  live run capability but distinct attempt IDs and lifecycle generations; the guarded handoff
  cancels old queued work, waits for claimed/ambiguous work to reach a safe disposition, and
  rejects stale-descriptor operations without inserting them into the new attempt;
- the real installed Claude client, on its stateless HTTP transport, receives only the initial
  inventory on turn one and, after a phase change, receives only the rework inventory the next
  time it lists or calls tools, with no acknowledgement or relist step gating that turn;
- the real installed Codex/Grok client (and `quorum agent-mcp` run manually without `--listen`),
  on the stdio transport, receives only the initial inventory on turn one, honors
  `tools/list_changed`, relists, and receives only the rework inventory before its stdin-fed turn;
  a missing relist prevents that turn from being fed and preserves it for recovery;
- crash after pending-review create, cancellation/head movement racing create, and a failed or
  cancelled post-create sequence all leave a marker-owned cleanup barrier that survives restart;
- cleanup cannot claim until every old review network child has completed or been killed, reaped,
  and locally reconciled; killing a post-send create then returning one or more empty reads never
  permits resend or slot release;
- a first create call that proves `definitely_unsent` remains retryable, but the retry claim
  atomically persists `ambiguous` before Repository Service I/O; if that retry is handed off and
  then times out, is cancelled, or loses its response, an empty cleanup read neither releases the
  slot nor authorizes another create until exact marker/ID reconciliation or the specified remote
  fence completes;
- the fake Repository Service accepts a create, returns the first cleanup read as empty, and makes
  the marked draft visible only on a later read; the slot remains unavailable until the draft is
  found, exactly deleted, and proven non-pending by exact ID;
- repeated empty reads for an ambiguous create exhaust into `blocked`, while immediate absence is
  terminal only for persisted `not_started`/`definitely_unsent` state or after the specified
  remote fence;
- for each of general comments, pending-review inline comments, and thread replies, the fake
  Repository Service accepts the mutation, loses the response, returns an empty marker read, and
  exposes the marker later; no second mutation is sent, and bounded empty reconciliation without a
  qualifying fence fails closed;
- after advancing beyond ordinary seven-day retention and sweeping, an exhausted ambiguous
  operation and its attempt remain pinned with the exact request, client request ID, marker, and
  send disposition; exact continuation/operator recovery returns that same operation and sends no
  second mutation, while exact remote disposition permits the shared retention window only after
  the parent is irreversibly terminal and the complete group is reclamation-ready;
- confirmed general and inline comments followed by a provider interruption remain present with
  their exact request, client request ID, marker, result, and inline predecessor sequence after
  more than seven days and a sweep while the parent is `awaiting_resume`; exact continuation adopts
  those rows, identical replay sends no second mutation, and the intact sequence can still admit
  the verdict;
- a real-process sweep racing exact-continuation adoption of an `awaiting_resume` attempt more than
  seven days after a child terminalized deletes nothing in either transaction order; adoption
  succeeds with the complete identity set intact;
- cleanup deletes only the exact daemon-owned pending review, reconciles crash-after-delete as
  success, and blocks without deletion on a foreign/missing marker, mismatched ID/SHA, or outage;
- shutdown during probe/delete retains the slot and startup reconciles it before any new reviewer;
- re-review and R1-to-R2 provisioning cannot begin until the prior publisher/PR slot is confirmed
  empty, and cleanup exhaustion consumes no lifecycle or reviewer/provider budget;
- moved heads reject new inline review work and cannot authorize a verdict;
- invalid path/line/side/range and foreign/outdated thread anchors fail visibly;
- authored Markdown with lists, tables, fences, suggestions, Unicode, quotes, and newlines reaches
  the fake GitHub boundary structurally unchanged;
- NUL, invalid schema, oversized bodies/results, excessive pages/comments, and unknown fields fail;
- crash-after-GitHub-success reconciliation for every non-idempotent mutation produces exactly one
  visible contribution, and generic marker absence alone never increments the mutation-call count;
- concurrent duplicate requests produce exactly one outbox row and GitHub write;
- distinct-ID saturation at the run, attempt, task, and repository caps rejects admission without
  a row, attempt-table saturation rejects provisioning without a row, recovery-pinned ambiguity
  remains counted after sweep and fails closed at those caps, and prolonged outage reaches the
  retry-count/age bound with no further retries or lifecycle budget consumption;
- a delayed or backing-off first inline finding prevents every later inline finding and pending-
  review submit from being claimed, and the lifecycle verdict remains rejected;
- every succeeded predecessor of a sealed review survives age-based sweep until the same
  transaction admits the lifecycle verdict and completes the attempt, or until a non-resumable
  lifecycle transaction revokes it so verdict admission is impossible; the group is absent only
  after remote settlement, slot release, and its later shared retention deadline;
- repeated real-process races against one DB preserve SQLite invariants;
- GitHub timeout/5xx leaves lifecycle and rework counters unchanged;
- normal Claude and Codex launches receive the scoped MCP, while restricted roles do not;
- real installed Claude/Codex binaries accept initial and continuation MCP launch arguments without
  making a provider API call; and
- isolated-runtime scans find no GitHub token in agent environment, args, config, worktree, Git
  configuration, MCP messages, logs, SQLite bodies, or crash output.

## Delivery slices

Every implementation task is deliberately small or medium and independently reviewable.

1. **M — Agent endpoint, MCP shell, and capability-derived inventory.** Add the narrow daemon
   endpoint and collaboration-attempt migration, stable attempt issuance and fresh-capability
   adoption, atomic completed/revoked terminalization at lifecycle admission or authority loss,
   route managed `submit`/`react` without semantic changes, add the stdio server and closed schemas,
   derive role/target in the daemon, and prove the adapter has no direct database or GitHub
   execution access.
2. **M — Durable operation outbox and daemon executor skeleton.** Add the migration, atomic
   enqueue/claim/revalidation/revocation/result/recovery paths, fixed admission and retry bounds,
   parent-owned retention and transactional attempt-group sweep, persisted generic send ambiguity,
   publication-slot reservation, bounded cleanup/status skeleton, shutdown reconciliation, and
   fake Repository Service.
3. **M — PR read and general-comment operations.** Add bounded reads, exact target checks,
   Markdown-safe general comments, markers, ambiguity fencing, and outage classification.
4. **M — Pending reviews and inline findings.** Add create/resume/submit COMMENT review,
   validated single/multiline anchors for the launch SHA, durable sequence/seal dependencies, and
   marker-verified orphan-draft cleanup plus create/inline/submit ambiguity fencing across
   restart/re-review/R1-to-R2, and the complete-publication-before-verdict submit guard with
   predecessor retention through verdict admission.
5. **S — Thread replies and reviewer resolution.** Add exact-PR comment lookup, true threaded
   replies, reply ambiguity fencing, outdated context, and reviewer-only resolution.
6. **M — Claude persistent MCP injection and inventory refresh.** Add explicit strict config for
   initial/resumed managed roles, wire the guarded same-capability old-attempt settlement/new-
   attempt bind to the persistent runner, add the same-process `tools/list_changed` handoff, and
   pass real-binary two-turn authority and inventory tests.
7. **M — Codex per-run MCP injection.** Add invocation-local config for initial/resumed threads
   and real-binary boundary tests.
8. **M — Contained public CLI compatibility.** Add the closed public-command proxy to the agent
   endpoint, reuse existing handlers with capability-derived repository scope, preserve bounded
   stdin/file input and output/exit behavior, and pass the checked-in registry-parity and
   admin/raw-operation rejection suite.
9. **M — Delivery reports and initial PR renderer.** Persist bounded reports and render accepted
   task, changes, verification, and notes without changing existing-PR bodies.
10. **M — Managed credential-boundary and isolated-runtime migration.** After collaboration,
    phase-inventory, and public-command parity gates pass, replace direct `gh` collaboration
    instructions, preserve local `git`, scrub inherited GitHub auth/config, wire the already-built
    endpoint and proxy into the public Docker profile, and prove through smoke scans that agent
    runtime inputs contain no GitHub credential or database and remote writes require the
    daemon/broker. This slice adds no endpoint operation or per-command proxy behavior.

Slices 1 and 2 are foundations. Slice 3 depends on both. Slice 4 depends on 3. Slice 5 depends
on 4. Slice 6 depends on 1 and 2; slice 7 depends on 1; and both can proceed independently
after their prerequisites. Slice 8 depends on 1 and may finish before provider or prompt
migration. Slice 9 depends on 1–3. Slice 10 depends on 3–9. The graph is acyclic:
public-command parity is delivered by slice 8 before slice 10 consumes it. No task may broaden
itself into the outside MCP or a deployment operator's control-plane implementation. Parent
terminalization remains in slice 1, generic retention/sweep mechanics and their race coverage
remain in slice 2, and review-sequence retention coverage remains in slice 4; this ownership
correction adds no slice or dependency edge, so all ten tasks remain independently reviewable
and S/M-sized.

## Rollout

The MCP is enabled for managed agents only when the daemon executor and applicable role toolset
are ready. There is no silent fallback to direct `gh` inside a managed prompt: a missing MCP is a
loud provider/configuration failure. Operators may continue using ordinary `gh` outside managed
runs.

Contained rollout additionally requires parity for every registered public command and the
installed-Claude two-turn inventory test. A warm persistent Claude worker is not migrated until it
can complete the same-capability attempt handoff, relist and receive only the rework inventory
on the stateless HTTP transport, and reject old turn descriptors. Until those gates pass, that
provider/profile remains on the existing managed runtime as one unit; Quorum does not partially
remove its public CLI or direct-collaboration instructions.

During migration, formal daemon GitHub commands and the collector retain their existing paths.
After all managed collaboration prompts use MCP and negative tests pass, the design may remove the
legacy statement that agents own direct GitHub command execution. Human-visible PR history remains
the authoritative review conversation throughout.

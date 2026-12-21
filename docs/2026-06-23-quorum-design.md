# Quorum — Design Spec

**Date:** 2026-06-23 (lifecycle refactor 2026-07-06, v2 boundary 2026-07-16, v2 correction 2026-07-17, merge-wait contract 2026-07-20, no-CI contract 2026-07-23, coding-runner boundary 2026-07-24, explicit-cancellation contract 2026-07-26, source-cancellation escape hatch 2026-08-20)
**Status:** Implemented (v1) · CLI + daemon · lifecycle state machine (`lifecycle.rs`)
· v2 boundary specified (§ Daemon-only execution; corrected — supersedes PR #375)
**Repo:** `~/dev/quorum`

## Principle (north star)

**By agents, for agents.** Quorum is a local coordination substrate for AI agents to
communicate, claim work atomically, and run a shared task queue. There is **no human in
the loop to design around** — no web UI, no human-readable formatting requirements, no
manual pruning. The only lifecycle is TTL. Every design choice optimizes for four
properties, in order:

1. **Atomic** — concurrent operations never corrupt or double-grant. Race-safety is a
   property of the storage engine, not of agent discipline.
2. **Fail-safe** — failures are loud (distinct non-zero exit, explicit error JSON), never
   silent corruption or silent wrong-holder. Crash-safe storage; idempotent.
3. **Simple** — smallest surface that solves the problem. YAGNI ruthlessly.
4. **Effective / fast** — cheap polling, instant claims, no token-expensive reads.

The one concession to humans: a read-only **`quorum status`** command (optionally
long-lived with `--watch`) for at-a-glance health. It mutates nothing.

`status --json` exposes task `title`, `provider`, `model`, and `effort` as separate,
additive fields for live, queue, blocked, and pipeline rows. Live and pipeline values
come from persisted `agent_runs`; queue/blocked rows without an explicit task tier use
the explicit `pending` marker because a read-only status process does not invent the
daemon's configured provider default. Complexity is task metadata, never a model value.

Status also attaches a live, additive `resources` object containing sampled-at time,
OS-available memory, swap use, and raw total/available bytes for the database and configured
worktree-base filesystems. Filesystems are deduplicated by device identity. Sampling is
non-persistent and fail-open; partial values and bounded sampling errors remain visible. A
warning or critical resource sample promotes only `OnTrack` to `Attention`, never replaces
`Stalled`, and never throttles, kills, or transitions managed work.

`merge_blockers` rows for `merging` tasks read the daemon-owned `refs.merge_checks`
snapshot when one exists. `blocker_kind` becomes `ci_pending`, `ci_failing`, or
`ci_passed` (passed, awaiting the merge call), with additive `ci_state`, `ci_checks`
(sanitized, at most 20 names), `ci_since`, `ci_observed_at`, and a bounded `ci_summary`
such as `awaiting CI: unit, clippy (pending 6m)`. The text cockpit prints that summary
under the MERGE WAIT row, and task progress uses it as the merge-stage condition. With
no snapshot, or one that does not parse, the row keeps the inferred `ci_pending` with
none of the `ci_*` fields. Conflict-blocked rows do not change. Status only reads the
snapshot; it never writes it.

### Product boundary: opinionated Git delivery

Quorum is an opinionated local **agentic Git/GitHub coding pipeline**. It provisions
supported coding CLI runners as managed workers and reviewers inside this lifecycle:

```text
accepted task
  → isolated worktree and branch
  → coding worker
  → daemon-published and verified pull request
  → required checks
  → independent R1 review
  → independent R2 review focused on any material gaps left by R1
  → rework when required
  → final required-checks revalidation
  → daemon-controlled approval and merge
```

Configured branch synchronization is the narrow daemon-internal carve-out: it
deterministically carries commits between owner-selected branch pairs and does
not create a task on the clean path. A task is created only when a merge
conflict or CI failure requires judgment; the daemon remains the sole owner of
the clean synchronization workflow.

This boundary is intentional. Quorum is **not** a general-purpose agent orchestrator,
model gateway, arbitrary workflow engine, or agent-provider plugin host. The task,
worktree, PR, review, rework, CI, and merge lifecycle is the product. A coding CLI is
an execution mechanism inside that fixed lifecycle; it does not define or extend the
lifecycle.

Quorum supports a small closed set of built-in coding runners. Adding one is a
deliberate product change implemented and tested in this repository, not dynamic
provider registration. Runner-specific capabilities must never weaken lifecycle
authority: workers and reviewers signal outcomes, while the daemon alone owns task
transitions, formal approval, and merge.

The approved product contract lives in the separate `quorum-pml` definition. PML
states observable delivery outcomes using the terms **Managed Task**, **Coding Run**,
**Proposed Change**, **Delivery Contract**, and **Supported Coding Runner**. Provider
names, model IDs, CLI flags, stream protocols, and telemetry shapes are implementation
and verification evidence, not normative product language.

## What Quorum *is*

**A single `quorum` binary on PATH + one SQLite file per managed repo.**
DB path: `~/.quorum/repos/<owner>__<name>/quorum.db`. Repo identity is resolved from
`QUORUM_REPO` env var (set by the daemon for workers) > cwd git detection (parse the
`origin` remote URL) > loud error (exit 2). No daemon required for CLI commands. No
general network server. Agents invoke lifecycle-safe `quorum <subcommand>` operations as
ordinary shell commands. Managed PR collaboration additionally uses the credentialless
`quorum agent-mcp` adapter, scoped to the managed provider process. Per the 2026-11-16 owner
decision, `quorum serve` embeds this adapter as a Streamable HTTP server on its own loopback
listener — `agent_mcp_listen` (default `127.0.0.1:0`) is bound at startup — superseding the
earlier split of stdio injection for in-container agents and a separately started HTTP listener
for agents outside the container. Every managed run, planners included, receives
`QUORUM_AGENT_MCP_URL` (`http://<bound addr>/mcp`) beside `QUORUM_RUN_ID`, which is its bearer;
this is the generic runner contract for the default Claude-compatible binary and any `agent_bin`
substituted for it. It writes bounded, run-authorized GitHub operation requests through a narrow
local daemon endpoint, and the daemon alone writes SQLite and performs the remote operation. The
adapter never receives the Quorum database, GitHub credentials, or lifecycle authority. A
non-loopback bind requires `agent_mcp_allowed_hosts`; an address equal to the declared
`orchestrator_mcp_listen` is refused with exit 2 (the same socket address for both listeners is a
configuration error). If the listener cannot bind, serve logs it, writes an `errors` row, alerts
the owner, and exits without launching any managed run — there is no stdio fallback, and the
bearer never appears in argv. The listener stops through a flag after the tick loop's drain.

`quorum agent-mcp` without `--listen` still runs the same adapter over stdio. `quorum serve` does
not spawn it for the generic runner contract above; it remains available for an operator's
manual, attended use, and Codex and Grok's own provider-native MCP configuration formats still
declare it as their stdio child, unchanged by this decision (see the GitHub collaboration MCP
technical spec). An operator may also run the adapter directly with `--listen` as a loopback-only
Streamable HTTP server authorized per request by the run capability; `quorum serve`'s embedded
listener reuses that same HTTP implementation. A separate, operator-started
`quorum orchestrator-mcp` listener exposes the coordinator commands to an outside agent behind an
operator token (see "Orchestrator MCP" below).

For contained runs, the same local endpoint carries the existing run-scoped `submit` and `react`
signals and the closed established public-command family, so those commands need neither a
database mount nor a broader daemon API. They retain their current semantics and are not exposed
as MCP tools. Admin commands remain unavailable inside the contained managed runner and use
direct short-lived SQLite operations only outside it.

Each ordinary CLI invocation is a **complete, self-contained, short-lived process**: direct mode
opens the DB, while contained public/run-scoped mode performs one bounded endpoint exchange; both
execute one operation, print JSON to stdout, and exit with a meaningful code. There is **no state
between CLI invocations** — the SQLite file is the sole durable source of truth. The model is
`git`-like: every command reconciles current persisted state and executes atomically.

## Motivation

The current agent hub is GitHub Issue #1455 — an append-only comment log abused as a
message bus. Intrinsic problems (not fixable by convention): slow writes (every post is a
`gh` round-trip), no TTL (comments accumulate; pruning is manual + token-heavy), expensive
reads (re-read "last N comments" every poll), no atomic claim (the semaphore needs post →
10s wait → full rescan → tiebreak-by-comment-id, and still races).

Quorum replaces the *coordination* layer (chatter + claims + task queue). **PRs and code
review stay authoritative on GitHub**; managed agents author that conversation through
Quorum-mediated collaboration operations.

## CLI-first coordination plus managed-agent MCP

General coordination stays CLI-first. Outside a contained managed runner, each short-lived
command opens SQLite, performs one atomic operation, emits JSON, and exits; inside one, the same
public CLI surface uses the closed local endpoint exchange above. Quorum does not add a general
HTTP daemon, OAuth surface, or second source of coordination state. The one listener that may
leave loopback is the operator-started orchestrator MCP described below; it adds a transport
for existing coordinator commands, not a new operation or authority.

Managed GitHub collaboration is the narrow exception because direct Repository Service
credentials and shell-composed Markdown are the wrong boundary for an untrusted coding run. Per
the 2026-11-16 owner decision, `quorum serve` serves one tools-only Streamable HTTP MCP on its own
loopback listener (`agent_mcp_listen`) for the exact live run role; this generic runner contract —
`QUORUM_AGENT_MCP_URL` plus the `QUORUM_RUN_ID` bearer, for the default Claude-compatible runner
and any `agent_bin` substituted for it — supersedes the earlier split of stdio injection for
in-container agents and a separately started `--listen` HTTP server for agents outside the
container. The transport is stateless: every `tools/list` and tool call is authorized and resolved
against the daemon endpoint from the bearer alone, so a live phase change (e.g., worker to rework)
needs no push notification or control-frame handoff for authority, and the adapter itself keeps
no session state and is neither durable authority nor a second source of coordination state.
Statelessness does not refresh a client's cached tool list, which is why a worker's advertised
inventory is the same in both of its phases (see *Worker inventory across phases* below). It forwards
closed typed requests to a narrow local daemon endpoint, SQLite holds every durable operation
request and binding, and `quorum serve` executes remote GitHub work outside transactions. If the
listener cannot bind, managed launches are refused loudly; there is no stdio fallback, and the
bearer never appears in argv. Codex and Grok's own provider-native MCP configuration formats are
unaffected by this decision: they still declare `quorum agent-mcp` as their own stdio child (see
the GitHub collaboration MCP technical spec). Restricted internal model roles receive no MCP. The
separate orchestrator MCP below has its own listener and authentication and is not implied by
this agent interface.

**CI check and job-log reads.** `pull_request_read` carries two closed methods for the gated
pre-review and post-approval CI failure paths: `get_check_runs` pages the daemon-read check
rollup of the bound PR's current head, and `get_job_logs` (`jobId`, as listed by a prior
`get_check_runs` call) proves the named job is a failed Actions job on that same head before
streaming a bounded excerpt of its log. Both reuse the method's existing target binding
(`owner`/`repo`/`pullNumber` are checked against the run's own daemon-derived PR, never
agent-chosen). `get_check_runs` takes the same `page`/`perPage` paging bounds as the other
`pull_request_read` methods, but is fail-closed rather than truncating: if the rollup exceeds
`MAX_LISTED_CHECKS` (1000) entries on any page, the whole call errors instead of returning a
partial page. `get_job_logs` takes no paging arguments at all — it is instead bounded by
`MAX_JOB_LOG_EXCERPT_LINES` (80) lines and `MAX_JOB_LOG_EXCERPT_BYTES` (8 KiB) rather than
buffering a job's log whole. These caps are held independently of the
pre-review CI gate's own failure-digest bound (`quorum_core::ci_digest::DIGEST_MAX_BYTES`,
4096 bytes); the two are separate constants. Per-phase
authority is the same table as every other `pull_request_read` method: available to a reviewer
and to a rework worker (a worker run with a durable bound PR), refused to an initial worker with
`forbidden_operation`. The agent never receives a GitHub token or calls `gh` directly; the
daemon alone holds Repository Service credentials and performs the read. Pre-review and
post-approval CI-failure rework feedback (`quorum/src/serve/mod.rs`) and the branch-sync
CI-failure remediation task body (`ci_failure_task_body`, `quorum-core/src/branch_sync.rs`) tell
the worker to use these two methods instead of falling back to `gh`.

### Worker inventory across phases

Decision (task #527): a worker run is advertised the **union** of the initial-worker and
rework-worker inventories from its first `tools/list`, on both transports, and per-phase authority
is enforced only at call time by the daemon endpoint. Reviewer and planner advertisements are
unchanged and still equal their phase authority exactly.

Root cause (**Verified**). Session Hinge-khh5 (#522) kept the initial-worker inventory through
pre-review CI rework because the client never re-listed, not because the phase was derived
wrongly:

- Phase derivation is correct. `resolve_live_run_context`
  (`quorum-core/src/capabilities.rs`) yields `ReworkWorker` for a `working`/`rework` worker task
  whose durable PR exists, and the endpoint inventory answers that phase
  (`capabilities.rs` unit test `resolve_live_worker_derives_initial_and_rework_context`; the HTTP test
  `pull_request_read_and_comment_run_through_the_daemon_executor` lists and calls after the
  task enters rework).
- Claude is a `TurnMode::PersistentChild` (`quorum/src/serve/runner.rs`, `turn_mode`), and
  pre-review CI remediation feeds the rework prompt into that same live process
  (`deliver_pre_review_remediation` → `feed_worker_turn`, `quorum/src/serve/mod.rs`). No new
  MCP session starts.
- The HTTP transport cannot carry `notifications/tools/list_changed` and so does not advertise
  `listChanged` (`get_info`, `quorum/src/agent_mcp.rs`); the stdio watcher
  (`notify_phase_changes`) exists only on stdio, which Claude does not use.
- Observed with the real Claude CLI 2.1.326 against the real daemon endpoint and HTTP listener,
  with phase-exact advertisement temporarily restored: every Messages request across the initial
  turn, the DB transition into rework, and the following rework turn offered exactly
  `delivery_report_write`, `submit_work`, `react`, `task_note`. The client never re-fetched the
  inventory, so `pull_request_read` was unavailable in rework.

Why union with call-time enforcement rather than the alternatives. A phase-derivation fix has
nothing to fix. Relying on client refresh is not possible over stateless HTTP and would leave
correctness to provider behavior that Quorum cannot observe. A worker continued into rework can use
only the tools it was offered at launch, so those tools have to be offered from the start.
Advertising grants nothing: `ProtocolOperation::authorize`
(`quorum/src/serve/agent_endpoint.rs`) re-derives the live phase on every protocol call and
refuses an out-of-phase operation with `forbidden_operation` before anything is queued. A
rework-only operation called by an initial worker gets the message "operation is available to a
worker only in rework, once its pull request exists". Any other out-of-phase call (for example a
worker calling a pending-review tool) gets "operation is not available to this run". The
endpoint's own `inventory` answer stays phase-exact. The adapter still checks it against
`expected_inventory`, and `advertised_operations` derives the union from it. The launch-time
role-tool check (`AgentMcpRole::required_tools`) now requires the rework operations
(`pull_request_read`, `add_issue_comment`, `add_reply_to_pull_request_comment`,
`github_operation_read`, `delivery_report_write`) in both worker phases. A launch whose wiring
could not offer them is refused before the worker spawns. The stdio `tools/list_changed` hint
remains, but nothing depends on it.

Provider-boundary evidence. The env-gated real-binary test
`real_claude_worker_continued_into_rework_reads_check_runs_over_http_agent_mcp`
(`quorum/tests/claude_agent_mcp_http.rs`, skipped without `claude` on PATH, no token spend via a
local fake Messages API) runs the real CLI as one persistent stream-json worker over the HTTP
agent MCP. While the run is an initial worker, `pull_request_read method=get_check_runs` is
refused with the rework reason and nothing is queued. The test then moves the task into rework
with PR 77. On the next turn, fed to the same process, the same call is executed by the daemon
and returns the check rollup. Exactly one `github_agent_operations` row is written. The test
passed with Claude Code 2.1.326.

## Orchestrator MCP

`quorum orchestrator-mcp --listen <SOCKETADDR> --token-file <PATH> --identity <NAME>` serves a
tools-only Streamable HTTP MCP at `/mcp` for an outside coordinating agent that cannot run
`quorum` commands beside the database. It is a separate process and listener from
`quorum agent-mcp`; nothing starts it automatically and the daemon does not depend on it. It
serves one repository, resolved at startup like any CLI command (`--repo`, then `QUORUM_REPO`,
then the current checkout). That repository must already have a database: a name without one is
a usage error, and no database is created for it.

**Tools.** The set is the coordinator subset of the CLI and nothing else. Each tool runs the
operation its command runs, on one short-lived SQLite connection per call:

| Tool | CLI operation |
|---|---|
| `task_create` | `task-create`, including `continue_pr`, `review_pr`, `review_only` |
| `task_list` | `task-list --brief`, one page per call |
| `task_get` | `task-get` |
| `task_log` | `log --refs task#N` |
| `task_cancel` | `task-update --status cancelled` with an optional note |
| `task_retry` | `task-retry` |
| `message_agent` | `message` |

There is no tool for claiming, submitting, verdicts, `task-close`, body or dependency edits,
decomposition adoption, branch sync, the feed, stops, or anything that starts, stops, or signals
`quorum serve`. The daemon alone transitions lifecycle (invariant 11): a created task is an
ordinary row the daemon picks up, a cancellation is the same guarded `UPDATE` the CLI issues, and
a message is one mailbox row. Concurrency safety is storage's: the server holds no task state,
takes no lock of its own, and a lost race is zero guarded rows reported as a refusal.
`task_cancel` with a note is two transactions, the cancellation and then the note, exactly as
`task-update --status cancelled --note-file` is.

**Identity.** The operator binds one coordinator identity at startup with the required
`--identity <NAME>` (1 to 128 bytes, no control characters). No tool takes an identity argument.
Every tool acts as that identity: it is the `created_by` of tasks it creates, the sender of its
messages, the `--by` of its retries, and the `--agent` of its cancellations. `task_cancel`
therefore applies the CLI's own rule for that identity: it cancels only a task that identity
created or is assigned, through the same guarded update, and a decomposed source also needs
`expected_revision`. The token grants exactly this one identity's coordinator authority over the
repository. It cannot act as another creator, as a managed agent, or as the daemon. Two
coordinators that must not cancel each other's work run two listeners with two identities and
two tokens.

**Trust model.**

- The operator's bearer token is the only credential, and `--token-file` is its only source. It
  is never an argument value. The environment is not a source: an environment is inherited by
  child processes and is not scoped to one command, so a set `QUORUM_ORCHESTRATOR_TOKEN` is a
  usage error rather than a silently ignored or silently honored secret. As a second guard for
  an operator who exports it anyway, `quorum serve` removes that name from its own environment
  at startup and from every managed process it starts.
- The token file must be a regular file owned by the user running the command with no group or
  other permission bits; anything else is a usage error. The token is 32 to 512 printable ASCII
  characters. A token is required on every address: there is no unauthenticated mode, loopback
  included. Each request must carry exactly one `Authorization: Bearer <token>` header; it is
  compared in constant time, and anything else is `401` before MCP runs and before the body is
  read, whatever `Host` or `Origin` the request carries.
- File permissions separate users, not processes of one user. A managed agent that runs as the
  same user as this listener, without a sandbox that hides the file, can read the token. Keep
  the token file where managed agents cannot read it: run the listener as a different user
  from the agents, or keep the file outside what the agents' containment exposes.
- A run capability never authenticates here. The server does not consult run capabilities at
  all and shares no tool with the agent adapter. A managed run that can reach the agent adapter
  therefore gains nothing at this listener without the operator token, and the operator token
  is not a run at the agent adapter. The server also refuses to start when `QUORUM_RUN_ID` is
  set; that check is advisory, since a process controls its own environment, and the token file
  and database permissions are the actual boundary.
- Bind policy: any address is accepted because a token is always required. A loopback bind
  answers to the loopback host names. A non-loopback bind has no default host and requires at
  least one `--allowed-host <host[:port]>`; an authenticated request whose `Host` is not listed
  is `403`. An authenticated request carrying an `Origin` header is `403`: no browser client is
  supported.
- The transport is plain HTTP. On a non-loopback address the token and all task text cross the
  network unencrypted unless the operator places the listener behind TLS termination or on a
  network they trust. Quorum does not terminate TLS.
- The token grants task intake for the repository: its holder can make the daemon run agents on
  text it chooses, can cancel what its identity created, and can message any managed agent.
  Treat it like write access to the task queue.

**Bounds.** The listener reuses the agent adapter's HTTP implementation: a 15 second request
timeout, a 256 KiB body, a 5 second shutdown drain, stateless requests, and a fresh MCP service
per request. Its admission differs so that a peer without the token cannot occupy the working
capacity. Up to 32 connections are open at once, and a request head must arrive within
2 seconds on a new or idle connection. A request the gate refuses is answered without reading
its body and its connection is closed. Only requests that passed the gate take one of 8 request
slots, which is also the bound on concurrent database operations. An unauthenticated peer can
therefore hold connection slots only, each for at most 2 seconds, and never a request slot. A
peer that can reach the port can still slow new connections by reconnecting continuously; that
is left to the network in front of the listener. The agent adapter's own bounds are unchanged.

Free text is valid UTF-8 by JSON decoding (a body that is not is `415`), is refused when it is
empty, contains NUL, or exceeds its limit (title 512 bytes, task body 64 KiB, note and message
32 KiB, `refs` 4096 bytes of JSON, 16 labels, 64 dependencies), and is SQL-bound. Names and
titles also refuse control characters. Results are JSON of at most 128 KiB. `task_list` reads
summary columns only, never task bodies, returns at most 200 rows from `offset`, and gives
`next_offset` while rows remain; pages are separate short reads, so a queue that changes
between them can repeat or skip a row. `task_log` returns at most 200 events and `next_since`
while more remain. `task_get` keeps the newest 50 notes and runs, then drops older notes, then
shortens the body, naming each reduction. Results carry task data only; the token, run
capabilities, and file paths are not returned.

**Outcomes.** A refusal is a tool error whose text is JSON with `code` and `message`.
`invalid_arguments` is the CLI's exit 2. `rejected` is its exit 1 (for example cancelling an
unknown, finished, or foreign task) and records nothing; a `task_retry` refusal also carries
the command's own `outcome`, `reason`, `cancelled_deps`, `retry_count`, and `retry_cap`.
`not_found` is a missing task. `internal` is exit 3, plus any failure to read the operator's
serve configuration during task intake: its detail goes to the `errors` log with source
`orchestrator-mcp`, not to the caller. `task_create` and `message_agent` are not idempotent;
after a transport failure the outcome is unknown.

## Concurrency & atomicity (no daemon required)

**SQLite's guarantees are cross-process, not just cross-thread** — the write lock is on the
database file (OS-level, via the `-shm` file under WAL), so N separate `quorum` processes
serialize exactly like N threads. **Empirically verified twice:** 20 threads and **30
separate OS processes** racing one claim target → exactly 1 winner, 0 double-grants,
repeatable across rounds. The partial unique index (not the lock) is the true backstop, and
it lives in the file, so it holds cross-process.

Every mutating command: open a connection, apply PRAGMAs, `BEGIN IMMEDIATE` (take the single
write lock at once; if held, wait up to `busy_timeout` then proceed — a queue, not an
error), perform the op, `COMMIT` (all-or-nothing) or roll back.

### Mandatory PRAGMA / connection config (per-connection)
| PRAGMA | Value | Why |
|---|---|---|
| `journal_mode` | `WAL` | readers never block the single writer; persistent |
| `synchronous` | `NORMAL` | crash-safe under WAL; only risks the last few commits on hard power loss; one WAL fsync per commit |
| `busy_timeout` | `5000` | **mandatory.** Default 0 → lost-race surfaces as `SQLITE_BUSY`/"database is locked" instead of a clean queue |

`foreign_keys` is **not** set — the v1 schema declares no FK constraints (bare TEXT refs),
so enabling it would be a cargo-cult no-op that only adds delete-ordering complexity.

**SQLite build:** `rusqlite` with the **`bundled`** feature (statically links SQLite ≥ 3.35
for `RETURNING`). **Never link system libsqlite3.**

### Error-branch contract (load-bearing — the review corrected the spec here)
With `busy_timeout` set, `BEGIN IMMEDIATE` **queues** the losers, so by the time a loser
acquires the lock the winner has committed and the loser's INSERT trips the unique index.
Therefore:
- **The dominant lost-race signal is `SQLITE_CONSTRAINT_UNIQUE`** (not `SQLITE_BUSY`). Map
  it → clean `{ok:false, holder, expires_at}` (re-SELECT the current holder to populate the
  response), **exit 1**. This is normal operation, **not** an error → **do not write an
  `errors` row.**
- `task-claim` lost race = **zero rows** from the guarded `UPDATE … RETURNING` → same clean
  exit 1.
- **`SQLITE_BUSY` after the 5s timeout is a *distinct* condition** — genuine 5s+ contention
  or a stalled lock-holder. Surface as a transient/retryable error (**exit 3**), and log it
  to `errors`. Do not conflate it with "someone else holds it."
- `busy_timeout` is retry-with-backoff, **not fair** — under sustained contention a process
  can starve past 5s. Acceptable for "a handful of agents" (see throughput caveat); noted,
  not fixed.

### WAL health without a background checkpointer
Verified: under genuinely short-lived connections, SQLite checkpoints when the **last**
connection closes — 500 short-lived single-write connections left `-wal` at **0 bytes**. So
the WAL self-truncates in normal operation. **The one footgun:** a long-lived reader holding
an open transaction blocks checkpointing entirely (verified: `-wal` grew to 8.5 MB and
climbing with one held reader during 2000 writes). The only long-lived reader is
`status --watch` → it **must open a fresh short read per tick** (connect → read → close),
then sample host resources only after that connection closes, and never hold a transaction
across polls. One-shot status uses the same read-then-sample path and does not depend on daemon
liveness. `quorum sweep` runs `PRAGMA wal_checkpoint(TRUNCATE)` as the explicit recovery escape
hatch. WAL maintenance is optional **only given** the short-connection invariant — stated, not
assumed.

## Schema versioning & migration (BLOCKER — must exist)

A daemon-less, multi-process tool where the binary can be upgraded against an existing DB
must not drift (the project's recurring "correct in repo, wrong against the running file"
failure class):
- Every command, on open, reads `PRAGMA user_version`.
- If `user_version < CURRENT_SCHEMA`: acquire the write lock (`BEGIN IMMEDIATE`) and apply
  forward-only, idempotent migrations (`CREATE TABLE/INDEX IF NOT EXISTS`, additive `ALTER`)
  in sequence, then set `user_version = CURRENT_SCHEMA`. Concurrent first-runs are safe
  because migration happens under the write lock.
- If `user_version > CURRENT_SCHEMA` (old binary vs newer DB): **refuse and fail loud**
  (exit 3, clear message) — never operate on a future schema.
- `quorum init` is just "open + migrate" on a fresh path (idempotent). Concurrent `init` is
  safe via the same write-lock path (tested).

## Data model

### `agents` — identity + presence
`id` TEXT PK · `first_seen` INTEGER NOT NULL · `last_seen` INTEGER NOT NULL. **No
registration and no metadata in v1** — an agent row is auto-created/updated by
`agents::touch(id, now)`, called as a side-effect of **every write-taking command**
(`claim`/`renew`/`release`/`post`/`task-*`/`read --ack-through`). **Pure reads do not bump
presence** (keeps the lock-free read path). Presence is **derived** for *display only*
(`online` if `now - last_seen < online window`, default 5 min; else `offline`) and does
**not** drive claim eviction in v1 (lease-only — see Lease semantics).

### `messages` — the broadcast feed (replaces #1455)
`seq` INTEGER PK AUTOINCREMENT (monotonic; cursor basis) · `ts` · `author` · `topic`
(default `hub`) · `kind` (`info`/`request`/`claim`/`done`/`hello`/`critical`) · `body` TEXT
NOT NULL · `refs` TEXT (json) · `expires_at` INTEGER NOT NULL. Indexes: `(topic, seq)`,
`(expires_at)`.

### `cursors` — per-agent read position
`(agent_id, topic)` composite PK · `last_seq` INTEGER NOT NULL (highest **acked** seq).

### `claims` — atomic locks (replaces the claim semaphore)
`id` INTEGER PK · `target` TEXT NOT NULL · `holder` TEXT NOT NULL · `ts` · `expires_at`
INTEGER NOT NULL · `active` INTEGER **NOT NULL DEFAULT 0** (1=held, 0=released/expired).
**Atomicity:** partial unique index **`UNIQUE(target) WHERE active = 1`**. `NOT NULL
DEFAULT 0` is required — a NULL falls *out* of the partial index and silently disables it.

### `tasks` — the work queue (replaces `cto:agent-ready` issues)
`id` INTEGER PK · `title` TEXT NOT NULL · `body` TEXT · `status`
(`open`/`working`/`in-review`/`rework`/`merging`/`done`/`failed`/`cancelled`) · `priority`
INTEGER NOT NULL DEFAULT 0 · `labels` TEXT (json) · `assignee` TEXT · `created_by` TEXT NOT
NULL · `created_at` · `updated_at` · `refs` TEXT (json) · `author` TEXT · `reviewer` TEXT ·
`rework_round` INTEGER NOT NULL DEFAULT 0 · `review_only` INTEGER NOT NULL DEFAULT 0 ·
`no_rework` INTEGER NOT NULL DEFAULT 0 (v80; `--review-only` reviewer-only mode, always set
with `review_only=1`; historical rows stay `0`) ·
`continue_pr` INTEGER NULL (authoritative existing-PR implementation entry; never inferred
from `refs.pr`) · `completion_provenance` TEXT NULL (`merged`/`manual`; NULL is
legacy or unknown and is never inferred from status or `refs.pr`) ·
`depends_on` TEXT (json array of task IDs) ·
`target_branch` TEXT NULL (authoritative PR base branch; NULL for legacy tasks.
`task-create` persists its validated `--base-branch` or the configured base at
creation; legacy rows resolve once before execution. Immutable once populated and
used for worktree provisioning, publication, review validation, remediation, and merge;
only genuinely targetless legacy rows fall back to the configured base).

### `errors` — observable *abnormal* failures
`id` INTEGER PK · `ts` · `source` TEXT · `detail` TEXT · `expires_at` INTEGER NOT NULL.
Appended **only on genuinely abnormal failures** (DB error, post-timeout `BUSY`, bad input,
migration refusal). **Normal lost-races / not-holder (exit 1) are NOT logged** — they are
expected operation, and logging them would add hot-path write contention + noise.

### `token_usage_runs` — durable per-invocation token telemetry

One row per managed worker/reviewer run or daemon-internal classifier/collector
invocation. The row preserves uncached input, cached input, cache-write input,
output, and reasoning tokens separately, plus purpose, provider, model, effort,
optional PR, and optional `agent_run_id`. `token_usage_run_tasks` maps one usage
row to one or more tasks because the classifier handles batches.

This is separate from `agent_runs`: classifier and collector invocations are not
managed agents, and cost history must remain queryable after task/agent-run sweep.
There are no foreign keys; numeric identities are historical attribution, not
delete authority. Usage history has a 30-day retention window, deliberately
longer than the 7-day completed-task window: sweep-on-write deletes at most 100
expired usage runs (and their task mappings) per mutation, while explicit sweep
deletes all expired usage. Cumulative snapshots for still-active managed runs
are retained until run closure so dormant recovery cannot lose required state.
Usage writes are instrumentation-only and best-effort.
A failed usage write is logged and ignored after the lifecycle/run-close write,
so it cannot fail a verdict, merge, collection result, or teardown.
Provider-error collector turns retain and record any usage reported by the
terminal event before the collection failure is persisted and returned.
Managed teardown likewise normalizes usage from unread terminal provider output
before snapshotting the durable row; terminal output remains lifecycle-inert.
Each managed terminal turn also upserts the cumulative split against its
`agent_run_id`, and dormant Codex/Grok recovery reloads that snapshot before
continuing the same run identity. Ordinary and decomposition classifiers reap
and record bounded terminal usage on normal completion, removal, and every
daemon shutdown path; decomposition classifier rows are attributed to their
source task. Open, write, and join failures on these best-effort paths are
logged without changing lifecycle outcomes.

Provider normalization keeps the source semantics explicit. Claude
`input_tokens`, `cache_read_input_tokens`, and
`cache_creation_input_tokens` remain separate. Codex `input_tokens` includes
cached input, so durable uncached input is `input_tokens -
cached_input_tokens` (saturating at zero); its cached, cache-write, output, and
reasoning-output values are retained independently.

Managed worker and reviewer token watchdog ceilings are a repository serve
policy. `token_limit_basis = "raw"` is the default and preserves the legacy
meaning of both `max_turn_tokens` and `max_task_tokens`: provider-reported
`input_tokens + output_tokens`. An explicit `token_limit_basis = "uncached"`
uses normalized `uncached_input_tokens + output_tokens`, with saturating
arithmetic; it never falls back to raw input when normalized telemetry is
required. The resolved basis is shown at daemon startup and included in token
ceiling breach diagnostics. Unknown bases and non-positive token ceilings are
usage errors.

## TTL — self-expiring data (no manual pruning, ever)

**Layer A — logical expiry (instant, free, the part that matters).** Write time:
`expires_at = now + ttl`. **Every read filters `WHERE expires_at > now`** — for messages,
**and equally for `claims`, `task-list` queries, and `status`/`roster`**, so a dead holder
or expired claim is invisible the instant the clock passes it, with no deletion. Expiry is a
*query predicate*, not an action.

**Layer B — physical reclamation (housekeeping only, not required for correctness).**
**Sweep-on-write:** each mutating command opportunistically runs a **bounded**
`DELETE WHERE expires_at < now LIMIT 100` (the bound keeps a backlog from making one
command's txn pathologically long). `quorum sweep` does an unbounded sweep +
`wal_checkpoint(TRUNCATE)` for explicit/launchd-timed runs.

### TTL defaults (`~/.quorum/config.toml`)
| object | default | renewable |
|---|---|---|
| messages | 48h | no |
| claims | 45 min lease | yes (`renew`, ~every 15 min) |
| done tasks | swept 7d after `done` | n/a |
| token usage history | swept 30d after recording | n/a |
| errors | 7d | n/a |
| presence (display) | `offline` once `last_seen` older than online window (default 5 min) | via any write (implicit `touch`) |

## Lease & staleness (successor to "tiebreak by comment id")

- **Lease-only eviction (v1).** A claim expires solely by `expires_at < now`. Presence
  (offline) drives *display*, not eviction — a single, predictable expiry axis (YAGNI on
  presence-based eviction).
- **Self-healing reap-on-claim:** `claim`, *inside its own `BEGIN IMMEDIATE` txn*, first runs
  `UPDATE claims SET active=0 WHERE target=? AND active=1 AND expires_at < now`, then
  inserts. No TOCTOU — the write lock is held across reap-UPDATE and INSERT. A dead/expired
  holder's claim is cleared atomically by the next agent who wants the target; **no
  background reaper needed for correctness** (Layer-A read-filter already hides it everywhere
  else).
- **Holder-eviction detection:** `release` and `renew` verify the caller is the current
  active, unexpired holder; `task-update` verifies the caller is the assignee. Otherwise
  **fail loud** (exit 1, "you are no longer the holder"). `release` of an already-expired
  *own* claim is idempotent success with a clear "already expired" note — not a confusing
  "not holder".
- **Wall-clock note:** TTLs use unix wall-clock. Single-machine ⇒ no inter-agent skew; a
  laptop sleep/NTP step can expire many leases at once — reap-on-claim + read-filter handle
  mass expiry correctly (a long sleep effectively releases all claims). Behavioral surprise,
  not a bug: messages with past `expires_at` also vanish after a long sleep.

## Command surface

Convention: **small constrained fields are flags** (`--agent`, `--kind`, `--target`,
`--ttl`, `--topic`, `--status`, `--priority`). **Free text comes via stdin/file**, never a
flag (see Text safety). **Output is JSON by default** (only `status` renders a human table).

**Exit-code contract (stable; agents branch on it without parsing JSON):**
`0` success · `1` clean "didn't get it" / not-holder (expected, not an error) ·
`2` usage/argument error · `3` internal / DB / migration error.

### Identity / presence
- *(no `register`, no `heartbeat` in v1)* — agents are auto-created and their `last_seen`
  bumped implicitly by every write-taking command.
- `quorum roster` → agents with derived online/offline

### Feed (at-least-once delivery)
- `quorum post --agent <id> --kind <k> [--topic <t>] [--ttl <d>] (--body-stdin | --body-file <p> | --json-stdin)` → `{seq, expires_at}`
- `quorum read --agent <id> [--topic <t>] [--ack-through <seq>] [--limit N]` → messages with
  `seq > cursor` (filtered `expires_at > now`). **Two modes, made explicit:** without
  `--ack-through` it is a **pure read** (no lock). With `--ack-through` it is a **write txn**
  that advances the cursor **monotonically — `UPDATE cursors SET last_seq = MAX(last_seq,
  ?)`** (never a bare set; concurrent/out-of-order acks must not move it backward) **before**
  returning. Crash mid-poll ⇒ unacked messages re-delivered (at-least-once; consumers must be
  idempotent on `seq`).
- `quorum peek [--topic <t>] [--since <seq>] [--limit N]` → non-cursor read for inspection

### Claims
- `quorum claim --agent <id> --target <t> --ttl <d>` → `{ok:true,claim_id}` (0) or
  `{ok:false,holder,expires_at}` (1)
- `quorum release --agent <id> (--target <t> | --claim-id <n>)` → fails loud if not holder;
  idempotent on already-expired own claim
- `quorum renew --agent <id> --claim-id <n> --ttl <d>` → fails loud if not active holder
- `quorum claims [--target <t>]` → active claims (read-filtered `expires_at > now`)

### Tasks
- `quorum task-create --created-by <id> --title <s> [--priority N] [--labels <json>] [--depends-on <json>] (--body-stdin | --body-file <p> | --json-stdin)` → `{id}` (status: `open`)
- `quorum task-create ... --review-pr <N>` → review-only task (status: `in-review`,
  `review_only=true`, `refs.pr=N`). Skips `open`/`working` entirely. Actionable findings
  enter bounded rework with a managed remediation worker on the same PR.
- `quorum task-create ... --review-only <N>` → reviewer-only task: the same row as
  `--review-pr` (`in-review`, `review_only=true`, `refs.pr=N`) plus `no_rework=true`,
  written in the same transaction. Every review-only path (in-review entry, base validation,
  classification/dispatch, the decomposition-freeze exemption) applies unchanged. Reviewers
  review the PR; Quorum never reworks it. Approval (after the ordinary R1/R2 rules) merges
  normally. An actionable-rework trigger closes the task instead — see
  § Review-only (no-rework) close. `--review-only`, `--review-pr`, and `--continue-pr` are
  mutually exclusive (exit 2).
- `quorum task-create ... --continue-pr <N>` → implementation task (status: `open`,
  `continue_pr=N`) rooted at the exact head of an open same-repository PR. It follows the
  normal worker/review/rework/merge lifecycle, dispatches directly regardless of classified
  size, and publishes back to that PR under lease. It is never a decomposition source because
  generated children cannot inherit the continuation publication authority. `--continue-pr`
  and `--review-pr` are mutually exclusive. Continuation authority is retained on retry except
  in one narrow case: a publication or provisioning failure classified as `pr-closed` (the
  pinned PR is closed unmerged) — `retry_parked` retires the matching `continue_pr` in the
  same atomic UPDATE, records `refs.abandoned_publication={pr,branch,local_sha,continue_pr}`
  as a bounded audit trail so the orphaned PR stays traceable, and the next dispatch mints a
  fresh branch/PR. A `pr-merged` classification is delivery evidence: the park is terminal
  and retry refuses to restore it (§ Explicit cancellation and durable parking). When the
  continuation PR belongs to a failed active graph child, creation stamps that exact child as
  `refs.source_task` if the ref is absent; this is recovery provenance, not caller authority,
  and creator/assignee metadata replacement preserves it. Recovery discovery and adoption compare
  `refs.pr` to the durable PR target as either an integer or canonical decimal string.
- ~~`quorum task-claim`~~ — **Removed (PR #161).** Daemon claims internally via
  `quorum_core::tasks::claim`. The atomic claim primitive, branch allocation,
  dependency gating, and reviewer attachment are all preserved as internal functions.
- `quorum task-update --agent <id> --task-id <n> [--status open|cancelled] [--verdict approve|changes] [--blocking N] [--refs <json>] [--body-stdin|--body-file]` → fails loud if not assignee. Creator/agent updates may not add, replace, or remove `refs.pr` or persisted `refs.source_task`; those are daemon-owned association and recovery provenance. Only `open` (release/reopen) and `cancelled` are directly settable; `working`, `in-review`, `rework`, `merging`, `failed` go through lifecycle events. **(v2: `--status` restricted to `cancelled` only; `--verdict`/`--blocking` removed — verdicts go through run-scoped `submit`. See § Daemon-only execution.)**
- `quorum task-close --agent <id> --task-id <n> --reason-stdin|--reason-file` → explicit
  manual/external terminal close (merged by hand, fixed elsewhere, obsolete). From any
  state except `done`/`cancelled`, but never an active decomposition source, which must use
  graph cancellation — `failed` is included, because a task whose PR landed outside the
  managed lifecycle has no other route to `done` and its dependents stay parked until it
  gets there (`compute_ready` counts only `done`). Closing a generated child performs final
  graph/source reconciliation in the same transaction; closing the child named by a structured
  `generated-child-failed` hold clears that hold and restores its pending siblings. If its retained PR is merged,
  `task-close` records that immutable merge SHA in `refs.merge_commit_sha`; it refuses an open
  PR unless the required reason explicitly marks the task obsolete. Reason REQUIRED. Sets `done`
  but records `completion_provenance=manual` without removing `refs.pr`, and emits
  `task_closed_manual` event
  (never `task_done`) — the audit log distinction is the guardrail. Owner/manual use;
  agents finishing work must use `quorum submit` (`quorum done` is a deprecated alias).
- `quorum task-retry --task-id <n> --by <operator>` → operator retry for a task
  durably parked after an automatic bounded failure. General daemon parks restore
  their recorded lifecycle stage as specified in § Explicit cancellation and durable
  parking, which also defines the exit-1 refusal for a task at the lifetime reviewer-run
  cap. A parked merge restores `merging` with one durable daemon-owned replay intent;
  the daemon revalidates the exact persisted PR target, base, head, required role approvals,
  sampled-R2 decision, and CI before making at most one approval/merge call. Invalid or
  incomplete authority returns to `in-review` for the first missing role. A missing or
  differently-task-bound sampling decision invalidates the R1 sampling anchor and decision
  together, preserving an exact R2 while a fresh R1 recreates the decision. An invalid extra
  R2 row for a durable sampled skip is removed under the existing one-shot attempt and the
  complete authority is reread once before any merge call.
  Provider/auth/quota/protocol parks atomically require and clear their provider-block marker.
  A provider-parked
  `working` task returns to `open`; a true `rework` task remains unassigned in
  `rework` and is atomically reattached through a dedicated replacement-worker
  claim. Both paths carry the exact persisted failed turn. `in-review` is
  rejected; Codex R1/R2 belongs to the later reviewer-provider phase.
  Before teardown, Quorum stores the pending raw prompt, turn kind, exact
  model/effort, and opaque provider continuation ID (when issued) in task refs.
  Provisioning reuses the task branch and PR, resumes that identity when present
  (a fresh turn only before an identity exists), and never substitutes the generic
  initial task prompt. Provider events do not consume retry metadata. It is
  removed atomically with the successful worker submit transition into
  `in-review`, so any crash while implementation remains active restarts from
  the same durable turn.
  It never changes PR identity, approvals, dependencies, rework count, or author.
  Unblocked and terminal tasks return the clean-negative exit 1.
- `quorum task-list [--status <s>] [--label <l>] [--assignee <id>]` (read-filtered)
- `quorum task-get --task-id <n>`

### Branch sync
- `quorum branch-sync --by <agent> --from <branch> --to <branch> [--repo owner/name]` →
  `{id, phase}` (0) when the exact directed pair is configured in serve
  `sync_pairs`; an unconfigured pair or identical source/target exits 2. One active row for
  the pair exits 1 as a clean negative. `quorum sync` remains the agent-compass command;
  branch synchronization always uses the spelled-out `branch-sync` name.
- `branch_syncs` records the request and executor evidence: source/target branches and pinned
  SHAs, temporary sync branch, merge SHA, PR, optional judgment task, requestor/error details,
  and timestamps. `UNIQUE(source_branch, target_branch) WHERE active=1` is the durable
  cross-process guard for a single live synchronization per directed pair.
- Phases advance through the one-way clean path `requested` → `pinned` → `prepared` →
  `published` → `checks` → `merging` → `done`. The daemon fetches and pins both remote tips
  before it allocates the bounded deterministic `sync/<id>` branch from the pinned target. The
  source/target names remain in the durable row and PR title, so supported long branch names
  never overflow a filesystem-backed Git ref component. It first proves a no-op by ancestry;
  otherwise it runs an explicit `--no-ff` merge of the pinned source, records
  the resulting merge SHA, pushes only that new branch, and creates the PR against the pinned
  target branch. A restart reuses those pins: `pinned` rebuilds only from the stored SHAs,
  `prepared` rechecks the local tip before publishing, and `published` verifies the live open PR
  head/base before later work receives authority. Branch sync requires a non-empty effective
  `required_jobs` configuration: an empty gate fails the row loudly with
  `branch sync requires a non-empty required_jobs gate`, an `errors` row, and a
  `branch_sync_failed` event. Its CI wait never accepts an empty `statusCheckRollup`; the
  ordinary task merge two-empty-polls compatibility rule does not apply. Failed checks enter
  active `ci_failed` with `branch_sync_ci_failed` for later judgment work. At most two pending
  CI waits run daemon-wide, so configured pairs cannot exhaust the blocking pool; excess due
  `checks` rows remain durable and selectable when a slot opens. Each wait records its attempt
  count, due time, and in-flight admission on the row. The initial wait plus the bounded merge
  retry budget is the finite lifetime allowance; pending or timed-out attempts use a capped
  exponential delay, and exhausting that allowance fails the row loudly with
  `branch_sync_failed`. Restart preserves the attempt and schedule, and reconstructs an
  interrupted in-flight wait without granting another allowance. Green checks cross
  the durable `checks` → `merging` admission before one daemon-owned `gh pr merge
  --match-head-commit` call, with the prepared merge SHA and target branch revalidated. No
  reviewer agent is involved on the clean path. When GitHub's `reviewDecision` (read with the
  merge credential) is `REVIEW_REQUIRED`, the daemon first posts its own formal approval through
  the reviews API with `commit_id` bound to the pinned merge SHA; the body names the sync id,
  source/target, pinned head, and the passed CI gate. A `null` decision (unprotected target) or
  an existing `APPROVED` decision posts no review. An unreadable decision, a head that moved, or
  a review requirement the merge identity cannot satisfy (it authored the PR) fails without
  approving or merging; the last case is also checked when `published` is admitted to `checks`,
  so it fails before the CI wait. A merge GitHub refuses as policy-pending ("base branch policy
  prohibits the merge" while the approval or checks propagate) is retried in the same pass at
  most `MAX_POLICY_RETRIES` (3) times, each after a pause of the checks poll interval capped at
  10s. Every retry re-validates the pinned head and base and posts no second approval once the
  decision reads `APPROVED`. Any other refusal, or exhausting the retries, fails the row. After a
  reported merge, the daemon fetches the target, reads GitHub's immutable `mergeCommit`, and
  proves both pinned source and target tips are ancestors before `done` and
  `branch_sync_merged`. Any missing metadata or ancestry failure is loud `failed`, never
  silently done. Restart reconciliation of `merging` reads PR state: merged verifies ancestry,
  open receives one pinned-head retry, and closed/unknown fails with evidence. When a clean-path
  row that owns a PR fails, the daemon then closes that PR with a sync-id comment and removes the
  `sync/<id>` branch, locally and on `origin`, plus its worktree. This step is best-effort and
  idempotent, and its failures are logged. Separately, at startup and on the periodic
  housekeeping pass, the daemon reclaims the local checkout of every finished sync: for each
  `branch-sync-worktrees/<id>` directory or local `sync/<id>` branch whose row is terminal and
  whose bound judgment task, if any, is terminal and not held by a live slot, it removes the
  worktree (deregistering it, tolerating stale registrations) and the local branch. Remote
  branches and PRs are untouched; failures are logged and retried, never `errors` rows or row
  changes. Drift scans treat PRs of active sync rows as
  daemon-backed, so only an orphaned PR is reported. `pinned` may end
  `noop` or become `conflict`; `failed` and `cancelled` may end any active phase. Phase changes
  are guarded compare-and-set updates and reject backward, skipped, and same-phase writes, so
  stale or restarted executors cannot overwrite or reorder durable progress. Every terminal
  transition except judgment-pending `conflict` and `ci_failed` clears `active` in the same
  statement, releasing the pair for a later request. Published/check/merge reconciliation yields
  to newly requested, pinned, or prepared rows so an older sync cannot starve fresh clean-path
  work.
- Merge commit identity: the pinned sync merge and the remediation/continuation base merge
  carry one explicit author/committer identity, passed to git through
  `GIT_AUTHOR_*`/`GIT_COMMITTER_*`, never ambient git config. `serve` resolves it once at
  startup: `--commit-identity-name`/`--commit-identity-email` (both required), then the
  restart-only `[commit_identity] name/email` serve config table (both required), then the
  host's global git identity (`git config --global user.name`/`user.email`). Empty, whitespace-
  padded, control-character, or angle-bracket values, and an email that is not one
  `local@domain` token, are refused. An unresolvable or invalid identity is a usage error:
  `serve` exits 2 before the banner or any daemon work, naming `[commit_identity]`, so a sync
  never fails mid-merge for want of an identity. The banner logs the identity and its source.
  Every production `WorktreeManager` comes from `ServeConfig::worktree_manager`, which applies
  the resolved identity.
- The daemon executes the clean path internally; no task is created merely to merge, publish,
  wait for checks, or complete a no-op. A conflict preserves the daemon-owned worktree's
  `MERGE_HEAD` and unmerged index, stays active for the later judgment task, and is never pushed.
  Sync branches deliberately use the `sync/` namespace rather than the task-only
  `daemon/<author>-t<id>` grammar, so task branch cleanup and orphan discovery do not reap them.
  Their preserved conflict worktrees also live beside, rather than under, the task worktree base
  that recovery garbage-collects; `cleanup.rs` only accepts a matching `task_branches` allocation.
- **Conflict judgment task.** A `conflict` row's judgment work is one of the two tasks the
  branch-sync path may create; every successful clean-path phase remains daemon-internal. The daemon's intake pass
  scans active `conflict` rows whose `task_id IS NULL`, gathers the still-unmerged files from
  the preserved sync worktree via `git diff --name-only --diff-filter=U`, and calls
  `branch_sync::create_conflict_judgment_task` — one `BEGIN IMMEDIATE` transaction that inserts
  a task with `created_by='daemon'`, `target_branch` equal to the sync `to`,
  title `Resolve branch-sync conflict: <from> → <to> (#<id>)`, and `refs={"branch_sync":<id>}`,
  then binds `branch_syncs.task_id` to the new id inside the same statement. The body lists the
  pinned `source_sha`, pinned `target_sha`, the conflicted file list, and the instruction to
  resolve and commit the merge in place without rebasing or dropping either side. Because task
  provisioning and the row binding are one transaction, a restart or a concurrent tick can
  never produce a second task for the same conflict; a row that already carries a `task_id` is
  a clean negative with no side effects. A missing worktree or a git failure fails the
  `conflict` row loudly on its current phase rather than looping. Tasks carrying a
  `branch_sync` ref skip classifier parking, planner selection, and decomposition dispatch
  exactly as `review-only` and `continue-pr` tasks do: `parking_reason` returns `None` for
  them, planner/decomposition eligibility SQL excludes `refs.branch_sync IS NOT NULL`, and the
  direct-dispatch clause (`classification_is_dispatchable` and `direct_dispatch_clause_sql!`)
  admits them at any size. The remainder of the lifecycle — worker provisioning against the
  preserved conflict worktree, publication of the resolved merge, R1-only review, merge, task
  completion, and the paired cancellation path that releases the `conflict` row — is owned by
  the follow-on tasks and is deliberately out of scope for this intake step.
- **CI-failure fix task.** An active `ci_failed` row with no bound task receives exactly one
  daemon-created continuation task. `branch_sync::create_ci_failure_fix_task` rechecks that state
  under `BEGIN IMMEDIATE`, inserts `created_by='daemon'`, `continue_pr` equal to the existing sync
  PR, `target_branch` equal to the sync target, title
  `Fix CI for branch sync: <from> → <to> (#<id>)`, and `refs={"branch_sync":<id>}`, then binds the
  task id before commit. Its body records the preserved `merge_sha`, failing
  `statusCheckRollup` names, and the fix-forward/no-rebase/no-force-push/no-merge-rewrite contract.
  The ordinary continuation path provisions the exact PR head and publishes under its SHA lease;
  the new head is stored in `pr_targets` while the sync row retains its original `merge_sha` for
  review scope. That stored fix head remains immutable through fresh reviewer provisioning and
  every sticky R1 re-review feed: a later PR head/ref/fork mismatch atomically fails the task and
  sync row before any reviewer or merge gains authority. R1 reviews only
  `git diff <merge_sha>..<exact-head>` and the existing authoritative
  branch-sync predicate skips R2. A worker failure or stale publication authority fails the task
  and sync row without an implementation retry and queues a sync-id-bearing comment on the open
  PR. Comment delivery admits at most three durable task-bound attempts with exponential backoff;
  a backed-off or exhausted row cannot starve later failed rows, and only an actually failed task
  is eligible for the worker-failure wording. Approval follows the normal merge path; post-merge
  ancestry verification marks the bound `ci_failed` row `done`.

### Ops
- `quorum status [--watch]` → read-only health snapshot. Alerts and critical messages are
  displayed and affect health only for 12 hours; they remain available through the feed until
  their normal message TTL expires. Live memory/swap and deduplicated DB/worktree filesystem
  capacity are sampled without persistence and appear in both the cockpit and additive JSON.
  **`--watch` opens a fresh short read per ~1–2s tick (connect→read→close), then performs the OS
  sample — never holds a transaction across ticks or resource syscalls** (else it pins the WAL;
  verified). Read-only; never blocks writers under WAL.
  `counted_graphs` (JSON) / the DECOMPOSITION section's `graphs N/limit` line (cockpit) names
  every graph counted toward `max_active_graphs` — materialized (`active`/`blocked`) or holding
  planning authority — not just one, reading the same `COUNTED_GRAPH_PREDICATE` the admission
  guard uses. A queued task on the planner route carries `hold_reason` once those counted graphs
  reach the resolved `max_active_graphs` limit, naming every graph filling it; below the limit
  there is room for another graph, so nothing is held. The limit is resolved the same
  best-effort way as the reviewer cap (repo config, else `DEFAULT_MAX_ACTIVE_GRAPHS`): when it
  cannot be resolved, `counted_graphs` still lists every counted graph but no `hold_reason` is
  computed, mirroring the existing `reviewer_cap: None` convention.
- `quorum sweep` → unbounded physical reclamation + `wal_checkpoint(TRUNCATE)` (optional;
  sweep-on-write covers normal use)
- `quorum init` → create `~/.quorum/`, DB, default config; open + migrate (idempotent)
- `quorum help-agent` → one-call cheat-sheet: full command list + the heredoc text-safety
  pattern + the exit-code table, as a single blob for an agent to re-orient

## Text safety (quotes / newlines / special chars)

1. **Shell never touches free text.** Bodies arrive via `--body-stdin` (recommended:
   quoted-heredoc `<<'EOF'` — disables all interpolation; the trailing `\n` is **preserved
   verbatim**, not stripped), `--body-file` (agent writes a temp file → zero shell
   involvement), or `--json-stdin`. Only constrained tokens are flags.
2. **Inside the process, bind as a SQLite parameter** (`VALUES (?)`) — never concatenate
   into SQL. No SQL injection; valid input stored verbatim.
3. **Output is JSON** — escaped on the way out; agents parse, never eyeball.

**Byte-exactness boundaries (TEXT + JSON can't carry arbitrary bytes — fail loud, per
fail-safe):**
- **Invalid UTF-8** from `--body-file`: rejected on input (exit 2), not silently mangled.
  Bodies must be UTF-8.
- **Embedded NUL (`\0`)**: rejected on input (exit 2) — TEXT columns truncate at NUL.

(If a future need arises for arbitrary bytes, store as BLOB + base64 in JSON — out of scope
for v1.)

## Repo layout & testing

Single Cargo crate (workspace-ready) in `~/dev/quorum`:
- `quorum-core` (lib): store + domain logic + PRAGMA setup + migrations; fully testable
  without any I/O harness. The credentialless agent MCP wraps its run-capability and durable
  GitHub-operation boundaries.
- `quorum` (bin): clap arg parsing, stdin/file input, JSON output, exit-code mapping,
  `status`/`watch`/`sweep`/`help-agent`.

Tests:
1. **Cross-process claim race** — the proven shell loop: spawn N concurrent `quorum claim
   --target pr#1` processes, `wait`, assert exactly one active row and exactly one exit-0.
2. **Task double-claim** — concurrent `task-claim` on one task → one wins, rest no-op exit-1.
3. **Error-branch mapping** — lost claim → `SQLITE_CONSTRAINT_UNIQUE` → exit 1, no `errors`
   row; post-timeout `BUSY` → exit 3 + `errors` row.
4. **TTL read-filter** — expired messages **and claims** invisible the instant `now >
   expires_at`, before any sweep.
5. **Reap-on-claim** — an expired claim is reclaimed by the next `claim` on that target.
6. **Holder-eviction** — `release`/`renew`/`task-update` by a non-holder fails loud (exit 1);
   `release` of already-expired own claim is idempotent.
7. **Monotonic cursor** — out-of-order `--ack-through` never decreases `last_seq`; re-delivery
   on no-ack.
8. **Text round-trip** — quotes/`$`/backticks/newlines/unicode store + re-emit byte-exact;
   **invalid-UTF-8 and NUL inputs rejected (exit 2)**.
9. **Migration** — `user_version` gate: fresh init migrates; concurrent `init` safe;
   binary < db_version refuses (exit 3).
10. **WAL health** — 500 short-lived writes leave `-wal` ≈ 0; `--watch` per-tick-fresh-read
    does not pin the WAL.

## Per-repo DB model

Each managed repository gets its own SQLite database. The DB path is computed from the
repo slug: `~/.quorum/repos/<owner>__<name>/quorum.db` (e.g. `ag2trust__quorum`).

**Resolution order** for the repo identity:
1. `QUORUM_REPO` env var — set by the daemon for spawned workers/reviewers.
2. cwd git detection — parse `origin` remote URL from the enclosing git checkout.
3. Neither → exit 2 with a clear error ("set QUORUM_REPO or run inside a git checkout").

**`quorum serve` requires `--repo`** (mandatory, no default). The daemon injects
`QUORUM_REPO=<repo>` into every worker/reviewer it spawns, so their CLI calls resolve
to the same per-repo DB without relying on cwd.

### Single-daemon-per-DB guard

On startup, `quorum serve` acquires an exclusive lease in the `daemon_lock` table
(one-row, stores pid + heartbeat timestamp + opaque instance identity). The instance
identity is a fresh UUID minted at daemon startup (`daemon_lock::new_instance_id`, 128
bits of entropy) and is the sole authority: `try_acquire`, `refresh`, and `release` are
all guarded by it. The stored PID is a human-readable diagnostic only — it is never
consulted for admission or ownership. The heartbeat is refreshed on every tick.

The check-and-acquire runs inside a single `BEGIN IMMEDIATE` transaction so two daemons
starting simultaneously can never both write. A second daemon on the same DB:

- **Live holder** (heartbeat fresh within 30s) under a **different instance identity**
  → exit 2 with error naming the stored holder PID for diagnostics. This holds even
  when the incoming numeric PID equals the stored one (PID namespaces, container
  restart, PID wraparound) and even when the stored PID is not locally visible
  (containers, remote host). Never a silent second daemon.
- **Live holder** under the **same instance identity** → idempotent reacquire (also
  refreshes the heartbeat). This is the normal restart of the same lifetime.
- **Stale holder** (heartbeat older than 30s) → take over the lease via UPSERT
  overwriting pid + instance, log it. Legacy pre-v70 rows with `instance_id IS NULL`
  fall through the same paths: fresh legacy rows fail closed (unknown identity), and
  stale legacy rows are treated as abandoned and taken over without manual edit.

The heartbeat freshness gate is the sole liveness input. `status` reports `Alive` while
the heartbeat is within `stale_secs` and `Stale` once it expires; a `pid_dead` flag
(populated by `kill(pid, 0)`) is surfaced on `Stale` verdicts as a diagnostic only and
never influences the verdict. This is namespace-safe: a live daemon whose PID is
locally invisible still reads `Alive`, and an expired heartbeat still reads `Stale`
even when the stored numeric PID happens to collide with an unrelated live process.

On clean shutdown the lease is released, guarded by the calling instance identity so a
superseded process cannot delete the current holder's row. A crash leaves the row
behind with the crashed instance identity. The consequence of dropping PID liveness
from the admission gate: a `SIGKILL` followed by an immediate restart within the 30s
stale window fails closed under the new (different) instance identity and exits 2
until the stored heartbeat expires. `scripts/serve-supervisor.sh` does not retry this
condition — the wrapper only loops on the drain/self-update exit code (75) and
propagates every other status, so `Held` (exit 2) causes the wrapper itself to exit.
The supported recovery is an external restart after the 30s heartbeat goes stale, at
which point the fresh process takes over the abandoned lease via UPSERT. This trades a
small self-recovery delay for the guarantee that no PID collision or PID-namespace
edge case can ever bypass the guard.

### Daemon limits and stall detection

Managed worker and reviewer processes use an idle-based stall guard. `max_idle_secs` is
the maximum time an active process may go without emitting an observable runner event;
each provider event resets the idle clock. The default is 900 seconds (15 minutes).
When the limit is exceeded, the daemon kills and reaps the process group, releases the
task authority, and handles the resulting failure through the normal lifecycle recovery
path. This detects a genuinely stalled process without treating a long, active turn as
stalled.

Claude stream-json liveness also includes `user` lines carrying `tool_result` blocks and
every `system` line (including the background-task records `task_started`,
`task_updated`, `task_notification`, and `background_tasks_changed`). The daemon tracks
outstanding work per persistent Claude child: `tool_use` ids without a matching
`tool_result`, and background tasks started but not finished. While any is outstanding,
both the in-turn and the between-turn idle watchdog use `max_busy_idle_secs` (default
3600, bounded to 1..=86400, never below the plain idle limit) instead of
`max_idle_secs`. Busy is never unbounded: a hung tool is reaped at the busy ceiling.

A persistent Claude child keeps running after its turn's `result` (background tasks
complete; the CLI may self-continue). The daemon keeps reading its stdout between turns,
with a bounded per-tick drain, to update liveness and outstanding-work tracking.
While work is outstanding or a self-continued turn is in progress, the between-turn idle
clock is anchored on the end of the last daemon-fed turn and the busy ceiling applies, so
self-continuation never extends it. Otherwise the plain `max_idle_secs` ceiling is
measured from the latest provider activity: the later of the fed-turn end, a
self-continued turn end, or outstanding work dropping to zero. Plain liveness lines do
not count as activity. A worker whose background task finishes late therefore gets the
full idle window to react to the completion. Because activity can only be recorded
while the slot is still under the busy ceiling, a persistent worker is reaped at most
about `max_busy_idle_secs + max_idle_secs` after its last daemon-fed turn. At most 8
self-continued turns are tolerated per daemon-fed turn.

The two between-turn reap reasons are distinct, and one classification decides both the
worker and reviewer watchdogs. A slot reaped while the busy ceiling was selected
(outstanding work or an open self-continued turn) is logged as
`WATCHDOG: worker X exceeded busy ceiling Ns on task #T (outstanding work: …)`, naming
the launching command when the provider reported it. Its end reason is `busy_ceiling`,
and its task note says the same. Only a plain-idle reap is a zombie (`idle_reaped`). A
worker `busy_ceiling` reap requeues without spending a recovery attempt while the task's
cumulative busy-ceiling slot time stays within `max_task_wall_secs`. That total is kept
in `refs.busy_ceiling_wall_secs`, decided in the same immediate transaction as the
`AgentFailed`, and cleared on the delivery handoff that also resets `recovery_attempts`.
Past that total, or with no `max_task_wall_secs` configured, the reap is an ordinary
charged failure, so the recovery budget still fails the task. When the next worker
resumes a `busy_ceiling` recover ref, its resume note quotes the predecessor's
outstanding command and elapsed time. It tells the worker to run that verification once
in the foreground.
A reviewer that already recorded its verdict and waits for its sticky re-review — task in
`rework` (worker rework or CI remediation), in `merging` (merge failure resumes the
reviewer), or `in-review` with the CI-gated `ResumeReviewer` still pending — is not an
idle zombie: the reviewer between-turn watchdog applies `max_busy_idle_secs` instead of
`max_idle_secs`. Past the busy ceiling it is reaped with a log line naming the sticky wait,
and the fresh-reviewer path reviews the reworked head. Reviewer slots do not count
against `cap`, so a waiting reviewer never blocks worker dispatch.
`max_task_wall_secs` is also checked between turns while the provider is acting on its
own. A `result` for a
turn the daemon did not feed never completes or fails a daemon turn, but its usage and
cost are charged to the slot's token/cost budgets; a breach becomes a pending watchdog
outcome and no further turn is fed. Every fed user turn
carries a fresh `uuid`. Once the CLI reports that command as `queued`, only a `result`
that arrives after its `started` record is attributed. If the command was never seen
queued, the first `result` after the feed is attributed, so a turn can never wedge.
Feeding a new turn clears the worker's previous reaction. Before
feeding a turn, the daemon drains and discards the stale stdout backlog. Submissions
arrive through the agent endpoint, so a self-continued worker that submits takes the
normal delivery path.

A persistent worker whose turn ends on an explicit `blocked`/`needs-info`/`failed`
reaction is parked through the same tasks-layer park as a turn-oriented runner exit
(`park_persistent_worker_reaction`), and its slot is torn down as `parked` without an
`AgentFailed` recovery attempt. It is not left to the idle reaper; the reaper itself
re-checks for a pending reaction and parks instead of reaping. A turn-oriented runner's
`failed` exit keeps its `AgentFailed` classification. A pending or recorded delivery
outranks any reaction.

`max_task_wall_secs` remains an optional hard wall-clock cap for one live worker,
reviewer, or remediation slot. It spans all turns and continuations handled by that
slot and is independent of event activity: a slot that continues emitting events still
fails when this ceiling is exceeded. The in-memory clock resets when the slot is
replaced, when the lifecycle moves to another slot, or when the daemon restarts, so this
setting is not an end-to-end wall-clock cap for the full task lifecycle.

`max_turn_wall_secs` is deprecated and is no longer enforced as a per-turn wall-clock
limit. Existing configurations may retain it as a compatibility alias for the idle
setting, but new configurations must use `max_idle_secs`.

### Managed process trees (`serve/proctree.rs`)

Every managed agent runs in its own process group, and per-agent teardown is an
immediate `killpg(SIGKILL)` of the spawn-time group. A descendant that calls `setsid` or
`setpgid` escapes that group. The process-tree module closes the gap without extra
privileges.

- **Marker.** Each spawn gets a fresh random tree token (a v4 UUID, lowercase hex),
  exported as `QUORUM_PROC_TREE`. Descendants inherit it across `fork`/`exec`,
  `setsid`/`setpgid`, and reparenting. The value is a `:`-separated list. An inherited
  marker keeps its valid tokens and the new token is appended, bounded at 16 entries with
  the outermost dropped first, so agents of a nested daemon stay attributable to the
  outer agent. A process belongs to a tree only when one list element equals the token
  exactly.
- **Discovery** is a bounded same-uid scan. Linux reads `/proc/<pid>/environ`, plus
  `/proc/<pid>/stat` for state and `ppid`. macOS uses `proc_listallpids`,
  `proc_pidinfo(PROC_PIDTBSDINFO)`, and `sysctl(KERN_PROCARGS2)`. Zombies are not members.
  `ppid` ancestry from a marked member is a reporting-only secondary signal: those
  processes are waited for or reported, but they are never signalled individually.
- **Kill.** `kill_tree_now` is synchronous, with no sleep and no wait. It `SIGKILL`s the
  spawn-time group only when the caller asks (the existing pgid-reuse guard stays with
  the caller). It then `SIGKILL`s every member whose marker re-verifies immediately
  before the signal. On Linux the check and the signal go through one pidfd, so a reused
  pid is never hit. It never signals the daemon pid, the daemon's process group,
  pid/pgid `<= 1`, or a process without this exact token, which covers every other
  agent.
- **Reap.** `reap_tree` repeats the marker kill and polls until no member remains. It is
  bounded by the caller's deadline and by `TREE_REAP_TIMEOUT` (5 s), the only post-kill
  wait bound. On timeout it logs the token, pgid, and survivor count and returns
  `TimedOut { survivors }` instead of an error.
- **No SIGTERM stage.** There is no per-agent grace delay. The daemon-level grace is
  unchanged: the first `SIGINT`/`SIGTERM` enters drain, then `drain_timeout_secs`, then
  force-kill.
- **Rejected alternatives.** A per-agent cgroup or systemd scope is exact but Linux-only
  and needs user-systemd delegation. A daemon-wide `PR_SET_CHILD_SUBREAPER` is
  Linux-only and loses per-agent attribution, because orphans reparent to the daemon
  anonymously.
- **Limitations.** A descendant that scrubs its entire environment **and** leaves the
  process group is not found once its marked ancestors are gone. A descendant whose
  environment the same uid cannot read (set-uid or non-dumpable) is neither found nor
  signalled. That is the fail-safe direction: an unverifiable process is never killed.

### Cutover recipe (lifecycle refactor)

The lifecycle refactor (parts 1–3) changed the task status vocabulary and eliminated
review tasks (`kind:review`) in favor of a single-task state machine. There is no data
migration — the per-repo DB is disposable.

1. Stop the running daemon: `kill <pid>` or Ctrl-C.
2. Delete the per-repo DB: `rm ~/.quorum/repos/<owner>__<name>/quorum.db*`
3. Rebuild and install: `./dev-install.sh`
4. Relaunch (recommended — supervised, with self-update):
   ```sh
   scripts/serve-supervisor.sh \
     --repo <owner>/<name> \
     --cap 4 \
     --self-update-drain \
     --names-file <path-to-names> \
     --repo-dir <path-to-checkout> \
     --worktree-base <path-to-worktrees>
   ```
5. Verify: `quorum status` from a git checkout shows the new schema version and
   no stale tasks.

## Task lifecycle state machine

**Source of truth:** `quorum-core/src/lifecycle.rs` — a pure function
`transition(TaskView, Event) → (Status, Vec<Effect>)` with no I/O.

### Status graph

```
open → working → in-review → merging → done
                     ↕                   ↑
                   rework ───────────────┘
                     ↓
                   failed (rework cap exceeded)

Terminals: done, failed, cancelled (cancelled is reachable from any non-terminal
only through an explicit outside request)
```

| Status | Wire format | Terminal | Meaning |
|---|---|---|---|
| Open | `open` | no | Unclaimed, available for work |
| Working | `working` | no | Claimed by a worker agent |
| InReview | `in-review` | no | Worker signaled done (PR posted), awaiting reviewer |
| Rework | `rework` | no | Reviewer requested changes; worker must fix and re-push |
| Merging | `merging` | no | Approved; merge in progress |
| Done | `done` | yes | Successfully merged |
| Failed | `failed` | yes | Work stopped fail-safe: rework cap exceeded or daemon parked after a bounded/unresolvable failure |
| Cancelled | `cancelled` | yes | Explicitly cancelled by the task creator or current assignee |

### Events

| Event | Payload | Trigger |
|---|---|---|
| `Claimed { agent }` | agent name | `task-claim` / daemon auto-pick |
| `SignaledDone { pr }` | PR number | `submit --pr N` (first delivery) |
| `ReviewerAttached { agent }` | reviewer name | `task-claim` on an in-review task |
| `VerdictApprove` | — | `submit --verdict approved --blocking 0` |
| `VerdictChanges` | — | `submit --verdict changes --feedback "..."` |
| `ChecksFailed { checks }` | failing check names | Daemon pre-review CI gate |
| `ReworkPushed` | — | `submit --pr N` when `rework_round > 0` |
| `MergeSucceeded` | — | Daemon after successful `gh pr merge` |
| `MergeFailed { reason }` | description | Daemon after merge failure |
| `MergeConflict` | — | Daemon: PR has conflicts with base branch |
| `LeaseExpired` | — | Lease reaper |
| `AgentFailed { reason }` | description | Worker/reviewer process died |
| `Cancelled { by }` | who | Explicit `task-update --status cancelled` caller request only |

### Effects

| Effect | Meaning |
|---|---|
| `SetAuthor { agent }` | Record who wrote the code |
| `SetReviewer { agent }` | Record who is reviewing |
| `SpawnReviewer` | Daemon provisions a new reviewer process |
| `ResumeWorker` / `ResumeReviewer` | Daemon feeds a new turn to the sticky agent |
| `MergePr { pr }` | Daemon initiates merge flow |
| `IncrementReworkRound` | Bump `rework_round += 1` |
| `NotifyOwner { reason }` | Alert the task creator |
| `ReleaseLease` | Deactivate the claims row |
| `PostFindingsNote` | Post the bounded findings/outcome as a task note (no-rework close) |

### Transition table

**From Open:**
- `Claimed { agent }` → Working · effects: SetAuthor
- `Cancelled { by }` → Cancelled · effects: ReleaseLease

**From Working:**
- `SignaledDone { pr }` → InReview · effects: SpawnReviewer
- `AgentFailed` / `LeaseExpired` with an existing PR and `rework_round > 0` → Rework ·
  effects: ReleaseLease, ResumeWorker, NotifyOwner. The daemon persists one exact-remediation
  recovery intent and provisions the replacement through the existing PR-bound remediation path.
  The PR, author, and round are retained; the reap does not increment `rework_round`.
  Recovery is bounded by the task's rework cap and recovery budget; cap- or budget-exhausted
  rows become Failed.
- Other `AgentFailed` / `LeaseExpired` → Open · effects: ReleaseLease (+NotifyOwner on failure).
  A PR-less first-round recovery also clears the author.
- `Cancelled { by }` → Cancelled · effects: ReleaseLease

**From InReview:**
- `ReviewerAttached { agent }` → InReview (stays) · effects: SetReviewer · **guard: agent ≠ author**
- `VerdictApprove` → Merging · effects: MergePr
- `VerdictChanges` → Rework · effects: IncrementReworkRound, ResumeWorker
- `ChecksFailed` → Rework · effects: IncrementReworkRound, ResumeWorker
- `MergeConflict` (pre-review: GitHub reports `DIRTY` for the recorded head) → Rework ·
  effects: IncrementReworkRound, ResumeWorker (at the rework cap → Failed · effects:
  NotifyOwner, ReleaseLease). Same cap accounting as the merge-time conflict.
- `VerdictChanges` (review_only=true) → Rework · effects: IncrementReworkRound,
  ResumeWorker (at the rework cap → Failed · effects: NotifyOwner, ReleaseLease)
- `VerdictChanges` / `ChecksFailed` / `MergeConflict` (no_rework=true) → **Done** · effects: ReleaseLease,
  PostFindingsNote, NotifyOwner. Takes precedence over the rework cap; never
  IncrementReworkRound or ResumeWorker. R1 changes therefore end the task before any R2.
- `VerdictChanges` (rework_round ≥ the task's stamped rework cap) → Failed · effects: NotifyOwner, ReleaseLease
- `AgentFailed` → InReview (**sticky**) · effects: ReleaseLease, NotifyOwner, SpawnReviewer
- `LeaseExpired` → InReview (**sticky**) · effects: ReleaseLease, SpawnReviewer
- `Cancelled { by }` → Cancelled · effects: ReleaseLease

**From Rework:**
- `ReworkPushed` → InReview · effects: ResumeReviewer
- `AgentFailed` / `LeaseExpired` with an existing PR and `rework_round > 0` → Rework ·
  effects: ReleaseLease, ResumeWorker, NotifyOwner. The exact-remediation recovery intent
  survives daemon restart and is consumed atomically with the replacement lease, so a
  recovered remediation never falls through to a fresh initial worker or reviewer. The PR,
  author, and round remain intact and no reap burns a rework round. Repeated reaps are bounded
  by the existing recovery budget; a round already at its rework cap (or an exhausted recovery
  budget) becomes Failed.
- Other `AgentFailed` / `LeaseExpired` → Open · effects: ReleaseLease (+NotifyOwner on failure).
  PR-less first-round recovery clears the author.
- `AgentFailed` / `LeaseExpired` (no_rework=true, from Working or Rework) → Failed ·
  effects: ReleaseLease, NotifyOwner. Defense in depth: a no-rework task has no worker
  phase, so observing one fails loudly instead of resuming remediation or reopening the PR.
- `Cancelled { by }` → Cancelled · effects: ReleaseLease

**From Merging:**
- `MergeSucceeded` → Done · effects: ReleaseLease
- `MergeFailed { reason }` → InReview · effects: NotifyOwner, ResumeReviewer
- `MergeConflict` → Rework · effects: IncrementReworkRound, ResumeWorker
  (at rework cap → Failed · effects: NotifyOwner, ReleaseLease)
- `MergeConflict` (no_rework=true) → **Done** · effects: ReleaseLease, PostFindingsNote,
  NotifyOwner. A retryable, non-conflict `MergeFailed` keeps the ordinary
  Merging → InReview re-review path (re-review is not rework).
- `Cancelled { by }` → Cancelled · effects: ReleaseLease

**Terminals (Done, Failed, Cancelled):** reject all events.

#### Review-only (no-rework) close

`task-create --review-only` selects "review, never rework": the verdict is the deliverable.
On any actionable-rework trigger — an R1 or R2 `changes` verdict, pre-review or merge-time
failed CI (`ChecksFailed`), or a merge conflict (`MergeConflict`, including the conflict the
`--review-pr` path would park as merge-blocked) — the daemon's lifecycle transaction moves
the task to terminal `done` and, atomically with that transition:

- records `refs.review_outcome` = `changes_requested` | `ci_failed` | `merge_conflict`, plus
  `review_outcome_at`, bounded `review_outcome_findings` (≤ 4096 bytes, UTF-8 safe) and, for
  `ci_failed`, bounded `review_outcome_checks` (≤ 20 names);
- posts the findings as a task note (`PostFindingsNote`), alerts the owner, and releases the
  lease; reviewer and worker slots are torn down by the observing site;
- enqueues the daemon-owned GitHub REQUEST_CHANGES review as a durable outbox entry
  (`refs.review_outcome_github=pending`). A tick phase ensures the review outside any DB
  transaction (the § REQUEST_CHANGES verification mechanism, `gh pr review
  --request-changes` unless one already exists), then consumes the entry (`posted`).
  Unconfirmed posts retry on later ticks up to 5 attempts, then the entry becomes `failed`
  and the owner is alerted; the findings remain in the note.

A no-rework close is not merge provenance (`completion_provenance` stays NULL), and status
reports it as `review-only: <outcome>`, never `merged`. It never increments `rework_round`
and never provisions a remediation worker. Defense in depth: the lifecycle never selects
Rework/Working for `no_rework=1`; the storage layer rejects such a transition; both guarded
remediation claims (`claim_remediation_rework*`, `claim_provider_retry_rework`) require
`no_rework=0`; and `spawn_remediation_worker` refuses the task before allocating a name,
lease, or worktree.

A no-rework close does **not** satisfy dependents: a dependency is satisfied only when it is
`done` **without** `refs.review_outcome` (`tasks::DEP_SATISFIED_PREDICATE`, shared by claim,
selection, readiness, the planner candidate, graph materialization, dependency merge-commit
admission, and status). A dependent of a review-only task that closed unmerged is simply not
executed: it stays `open`/`rework` as-is — never parked, failed, or cascaded
(`cascade_dead_deps` only acts on `failed`/`cancelled` deps). Status names the blocker
(`dependency #N is review-only closed without merge (<outcome>)` in the BLOCKED section and
the task-progress condition). `review_outcome` is daemon-owned and terminal, so the only
existing way to release such a dependent is editing its `depends_on` (`task-update`); an
approved-and-merged review-only task carries no `review_outcome` and satisfies dependents
normally.

### Guards and policies

- **Author/reviewer separation:** ReviewerAttached is rejected if the agent is the author.
  The daemon enforces #206: the deliverer (who signaled `submit`) cannot review.
- **Author-side preflight cache:** A full `preflight.sh` invocation always runs the
  branch-base gate, because it fetches and checks the moving `origin/main` reference.
  Gates 2–4 may instead use a task-local green cache at
  `target/preflight-timing/last-green.json`. Its deterministic fingerprint covers HEAD,
  porcelain status, the binary diff from HEAD, and the paths, modes, and contents of
  untracked inputs (including ignored inputs outside generated `target/`). Only an exact
  `{ fingerprint, exit: 0 }` record written after a green, unchanged gates-2–4 run may
  skip those gates. Missing, malformed, or unreadable cache entries and every fingerprint
  error are cache misses. Fingerprinting never writes the index or uses the network; the
  daemon does not use this optimization and merge CI remains the full backstop.
- **Author-side per-binary test cache:** When the whole-tree cache misses, fmt, clippy,
  and compile/no-run still run in full. Before direct test-binary execution, the collector
  hashes each produced executable's contents with SHA-256 and looks up the per-worktree,
  uncommitted `target/preflight-timing/test-results.json` cache. It maps a digest to exact
  `{ "exit": 0, "target_name": "..." }` green records. Only completed direct executions
  with exit zero and complete cleanup are atomically published (temporary file plus
  `os.replace`); failed, timed-out, interrupted, cancelled, incomplete-cleanup, and
  unlaunched binaries are never cached. Missing, malformed, unreadable, or invalid cache
  data and executable-hash failures are cache misses, so the binary runs; a write failure
  leaves no durable result and the next run executes it again. A cache hit is evidence, not
  an execution: its `timing.json` binary entry has `cached: true`, `cached_pass`, zero
  duration, and no cleanup object. `test_execution` and the summary/final full-pass line
  report executed versus cached counts (and `not_run` for partial fail-fast output). The
  key is the produced file, not inputs or build paths, so a changed executable always runs
  even through sccache. This deliberately reduces repeat concurrency-canary coverage for
  unchanged binaries; delete `target/preflight-timing/test-results.json` to force a full
  binary-execution pass. The daemon does not use this optimization and merge CI remains the
  full backstop.
- **Author-side inert diffs:** After a cache miss, the ordinary single-base author path
  still runs `cargo fmt`, but skips clippy and tests only when the union of
  `BASE_REF...HEAD` changed paths and porcelain working-tree paths is non-empty and every
  path is `docs/**`, a root-level `*.md`, `LICENSE*`, `README*`, or `.github/**`.
  Any `*.rs` path or `Cargo.toml`/`Cargo.lock` basename is a build input and overrides
  those directory/root patterns, retaining the full suite.
  Continuation and integration bases are deliberately ineligible because they compare
  compound histories. Any unresolved base, Git error, malformed path listing, or path
  outside that allowlist runs the full suite. In particular, this is not a broad
  `**/*.md` or `.claude/**` rule: `.claude/skills/quorum/SKILL.md`, `schema.sql`, and the
  served web assets are `include_str!` build inputs. The daemon's CI remains the
  unconditional full-suite backstop.
- **CI branch-base check:** the pre-push hook's branch-base gate also runs as the
  `branch-base` pull-request workflow (`.github/workflows/branch-base.yml` →
  `scripts/ci-branch-base.sh` → `preflight.sh --quick --pr-base`), so it still applies
  to pushes made without hooks. It reproduces the hook's ref tuple: `opened`/`reopened`
  judges the whole branch-owned range like a new-branch push; `synchronize` judges only
  that push as a continuation from the previous PR head with the PR base as continuation
  base. Commits on `origin/main` or `origin/develop` are excluded. Because a PR, unlike a
  push, has a target, a PR into `main` that carries `origin/develop` commits must be a
  develop→main sync (merge commits only outside both mainlines). Accepted gaps: the check
  is stateless and per push, so a later clean push turns a failed check green while the
  earlier push's commits remain; reopened or rewritten heads fall back to a whole-branch
  check that can fail a legitimate multi-session remediation PR; retargeting does not
  re-run it; and `pull_request` runs the PR's own copy of the workflow and scripts, so it
  catches mistakes, not attacks. The workflow has no concurrency group, so runs are never
  cancelled.
- **Rework cap:** per-task, configured, and frozen at daemon adoption. The serve
  config knob `max_rework` (validated `>= 1`; unset falls back to the compiled
  default `REWORK_CAP = 7`) is stamped onto each task inside the *same* write
  transaction that accepts its classification, so the accepted refs and the
  immutable adoption-time cap land or roll back together. All supported
  classification writers (the daemon classifier and `quorum classify --backfill`)
  stamp; the immutable-once `WHERE rework_cap IS NULL` guard means a later config
  change only affects newly-adopted tasks. Legacy rows that predate the migration
  and never re-enter classification stay `NULL` and resolve to the compiled
  default. When `rework_round >= <the task's stamped cap>` and an actionable
  rework event (VerdictChanges, ChecksFailed, or MergeConflict) fires, the task
  goes to Failed (not Rework). Rounds are consumed only by review verdicts, CI
  failures, and merge conflicts on delivered work — never by infrastructure
  failures (provisioning, worker death, lease lapse), which park the task instead.
- **Review-only entry:** `task-create --review-pr N` creates a task directly in `in-review`
  with `review_only=true`; `task-create --review-only N` creates the same row plus
  `no_rework=true`, whose actionable triggers close the task (§ Review-only (no-rework)
  close) instead of the remediation described here. For `--review-pr`, a blocking verdict
  enters normal bounded rework; it never falls
  through to generic implementation-worker provisioning, because remediation must retain
  the adopted PR target. Before reviewer provisioning, the daemon validates the live PR base
  against the task's immutable target branch, with configured-base fallback only for legacy
  targetless tasks. The daemon revalidates the live base before every reviewer feed and again
  before formal approval and merge, including restart recovery and policy retries. Review-only
  remediation integrates that same task target. Storage failures while resolving task authority
  remain abnormal daemon errors rather than ordinary target rejections or parked remediation.
- **Existing-PR implementation entry:** `task-create --continue-pr N` creates an `open`
  implementation intent and atomically rejects an already-owned PR. Before provisioning,
  the daemon resolves an open, same-repository, non-fork PR, rechecks exclusive nonterminal
  ownership, and persists its exact head branch and SHA. The daemon checks out and verifies
  that exact commit, then merges the freshly fetched configured base into the continuation
  branch before worker launch. The daemon explicitly overrides `merge.ff=only` for this operation;
  Git completes a clean integration (creating a merge commit when histories diverge), while a
  conflicting merge remains in progress for the worker to resolve and commit. This preserves the
  recorded PR head as an ancestor so later publication is
  fast-forward-only. The daemon supplies the configured base identity at the push boundary, and
  the publication gate attributes sessions only to commits reachable from the proposed tip but
  from neither the recorded PR head nor that freshly fetched base; inherited base commits do not
  become worker-owned. Before publication, the daemon revalidates the live PR as open and still
  targeting the configured base, then targets only its recorded branch under the recorded SHA
  lease. Ownership ambiguity, closure, base retargeting, branch replacement, or SHA movement fails
  closed; Quorum neither rebases onto the new
  head nor silently falls back to fresh implementation or a new PR. Existing same-task
  rework continues through the established PR association and does not create a new entry.
- **Entry authority:** task creators select exactly one of fresh implementation (no
  flag), review-only (`--review-pr`), reviewer-only/no-rework (`--review-only`), or
  existing-PR implementation (`--continue-pr`).
  They never choose a lifecycle status. Generic `refs.pr` is display/correlation metadata,
  not Proposed Change ownership or publication authority, and creator-supplied `refs.pr`
  is rejected. Only a successful daemon lifecycle transition may establish or update the
  authoritative PR association.
- **Sticky InReview:** reviewer crash/expiry does NOT leave InReview — the task stays and a
  new reviewer is spawned. Prevents review tasks from reverting to Open.
- **Resume semantics:** rework feeds a new turn to the existing worker (ResumeWorker);
  reviewer re-review feeds a new turn to the existing reviewer (ResumeReviewer). After the
  feed-boundary head/target checks, a sticky re-review passes the same pending-review
  publication barrier as reviewer provisioning and rebinds the live reviewer run's launch SHA
  to the gated head (its new-head attempt owns the publication slot) before the turn is fed.
- **Verdict attestation (#206):** `--verdict approved` requires `--blocking 0`; any blocking
  finding requires `--verdict changes --feedback`. Unattested approvals are demoted to
  changes by the daemon.
- **Dependency gating:** tasks with `depends_on` are only claimable when all deps are `done`
  (and, for a `--review-only` dep, closed without a `refs.review_outcome`, i.e. merged).
  A daemon-observed merge also records GitHub's immutable merge commit in
  `refs.merge_commit_sha`. Before **first** allocation of a dependent's branch, the daemon
  fetches its authoritative target branch and requires every dependency's recorded merge
  commit to be an ancestor of that fetched base SHA; a completed decomposition source instead
  contributes every active member of its accepted completed graph (recursively for a completed
  nested source). The source itself never receives fabricated PR or merge-SHA evidence. Any
  incomplete graph, non-done child, missing leaf provenance, or ambiguous membership fails
  closed through the same bounded dependency-base wait. That exact verified SHA is the
  allocation provenance. On **resume** (an existing `task_branches` row), the daemon
  instead verifies each dependency merge commit is an ancestor of the branch itself
  (local `refs/heads/<branch>`, falling back to `refs/remotes/origin/<branch>`); the
  stored provenance is preserved unchanged. Base staleness between allocation and resume
  is never a resume failure — it is resolved at merge time by the ordinary
  rebase/merge-in path. A just-merged commit absent from the fetched ref is a bounded,
  claim-free deferral (logged once); after three attempts, or when a completed dependency
  lacks its merge SHA, or when an existing dependent branch does not contain a
  dependency's merge commit, the task parks loudly with the named commit/dependency. If a
  completed dependency has `refs.pr` but no SHA (for example, it was manually closed after a
  recovery), the daemon resolves its merged PR outside the DB transaction, falling back to an
  exact GitHub merge subject match on `origin/<base>`, then conditionally stamps the
  still-missing ref under the write lock. The durable PR ref may be either an integer or a
  canonical decimal string. An open or unmerged PR parks the dependent with the named
  dependency and PR; no SHA is invented. The
  daemon never cuts the dependent branch from an unverifiable base, and never resumes
  onto a branch that does not already include every dependency's merge.
- **Concurrency cap:** `--cap N` limits the daemon to N concurrent tasks (≤ 2N agents:
  one worker + one reviewer per task).
- **No passive execution (v2).** External/interactive agents cannot claim, execute,
  review, or submit tasks. The v1 passive-agent path (a `submit` mailbox row from an
  agent not in the daemon's spawn roster) is removed in v2 (see § Daemon-only execution).
  External agents that need work reviewed file `task-create --review-pr N` and the daemon
  handles it through the normal lifecycle.

### Explicit cancellation and durable parking

`cancelled` is reserved for an explicit outside request through
`task-update --status cancelled`. Only the task creator or current assignee may make
that request, only from a nonterminal state. The operation is terminal, releases the
lease, emits `task_cancelled`, and the daemon tears down any active worker or reviewer.
No daemon, lifecycle-recovery, watchdog, merge, provisioning, dependency, or sweep path
may emit `Event::Cancelled` or write `status='cancelled'`.

Automatic conditions that cannot safely continue use the existing `failed` status as
a durable parked state. Parking atomically:

- writes the complete cause to a task note and `task_parked` event;
- stores `daemon_parked=true`, `daemon_parked_reason`, and the authoritative
  `daemon_resume_status` in task refs;
- releases the lease and clears the assignee so no process remains authoritative;
- preserves task ID, PR and branch refs, dependencies, approvals, author/reviewer
  provenance, and rework count;
- excludes the task from automatic worker/reviewer provisioning.

This applies to exhausted crash recovery, repeated instant worker death, merge-policy
blocks, reviewer repository mismatch, reviewer provision exhaustion, and genuinely
terminal not-done dependencies. Although parking retains `failed` as its storage
representation, `daemon_parked=true` plus a resume status is a logically distinct,
nonterminal hold. A dependent of such a task stays `open` but unready; it is never
cascade-parked merely because its prerequisite awaits `task-retry`, and it becomes
ready normally when that prerequisite reaches `done`.

The dependency cascade therefore considers only an unparked `failed` task or a
`cancelled` task terminal-not-done. It parks the dependent with resume status `open`.
A `cancelled` dependency is terminal-terminal — no path exists back to `done` without
a `depends_on` edit or closing the dependent — and wins over a genuinely failed
sibling because it drives the operator disposition. The park reason names the
specific terminal dependency, and the durable
`daemon_parked_unsatisfiable=true` bit records the distinction in refs. Every other
park path (`set_parked_refs`) clears any stale value so the marker is authoritative
for the current park only. `quorum status` includes `daemon_parked_unsatisfiable=1`
rows in the BLOCKED section with the cancelled dep in `deadlocked_on`, so the
operator sees the disposition queue without DB inspection.

Convergence when a dep transitions to `cancelled` runs in two coordinated
layers:

1. **Atomic at the cancellation:** `tasks::update` calls
   `converge_parked_dependents_of_cancelled` inside the cancel transaction.
   The transaction durably enqueues the cancelled task and examines one
   primary-key-ordered page of raw task rows. Matching non-classifier-policy
   daemon parks have their marker and reason upgraded before commit. The raw
   page bound, rather than a post-filter result limit, bounds examined history.
2. **Read-side inference in `stats::blocked_tasks`:** the BLOCKED section
   surfaces every `status='failed'` daemon-parked task whose `depends_on`
   currently contains any `cancelled` dep, regardless of the durable marker.
   This covers cancellation paths that do not route through `tasks::update`
   (decomposition-triggered cancels, direct test mutations, upgrade timing),
   and covers queued rows awaiting durable reconciliation and
   classifier-policy parks whose refs must not be overwritten
   (their durable `daemon_parked_reason` stays "classifier declined").

Bounded opportunistic write-sweeps advance one durable reconciliation cursor;
explicit `sweep_all` drains the queue. Thus dependents beyond the cancellation-
time page eventually receive durable refs through production paths. The v50
migration performs the same durable repair at upgrade time on
installed databases so pre-existing parks join the disposition queue
immediately. Both the migration and the runtime convergence skip
classifier-policy parks so the classifier cause is preserved; those rows
still surface via the read-side inference. Convergence emits
`task_parked_upgraded` and a task note; it does not duplicate the original
owner alert. Each periodic pass examines at most one indexed raw-ID page, so
mutation work is independent of retained failed-task history.

`quorum task-retry --task-id N --by <operator>` is the sole resume operation for a
daemon-parked task, a worker provider block, or the narrowly eligible exhausted
decomposition-planning state described below. For a daemon park it atomically validates
the marker, clears it (including the
unsatisfiable bit), resets only the crash recovery counter, and emits `task_retry`.
`open`, `rework`, and `in-review` restore directly. A `rework` retry also records
`daemon_rework_retry_requested=true`; startup recovery preserves it and the next
daemon tick atomically claims and spawns a replacement worker on the same task and
branch. A parked `merging` task restores to `merging` and records
`daemon_merge_retry=requested`. The daemon atomically advances one such intent to
`attempting` before network work, then revalidates the immutable task/PR association,
persisted target tuple, expected base, live head, exact task/role/SHA approvals, durable R2
sampling decision, and CI. Valid authority performs one merge replay without allocating a
reviewer; missing or stale authority is invalidated narrowly and returns to `in-review` for
the first missing role. Missing or task-mismatched sampling evidence cannot be replaced by
otherwise-valid R1/R2 rows: the daemon atomically removes that decision and R1, then normal
review recreates the decision from a fresh R1 while retaining an exact R2. If a durable skip
makes R2 optional but a stale extra R2 row exists, the daemon atomically removes only that row
and rereads the complete authority once under the same `attempting` marker; it never issues
more than the one merge call authorized by the owner retry. The exact approved head is carried
through the merge-executor boundary: the production executor rechecks it immediately before
formal approval and again afterward, then invokes GitHub merge with that SHA as the required
head. A force-push in the remaining call window is therefore rejected and returns to review
with stale approvals invalidated. Legacy tasks without an immutable `target_branch` cannot
directly replay approval; their approvals are invalidated and review is rebuilt against a
persisted base. A repeated policy/infrastructure failure parks again with approvals intact. A
worker-fixable replay result atomically consumes the `attempting` marker, invalidates approval
rows, records bounded remediation feedback, and transitions directly from `merging` to
`rework`; no intermediate `in-review` state can allocate a replacement reviewer or lose the
actionable turn. The ordinary live reviewed path also writes `attempting` immediately before
its first remote merge call, and must durably park a policy outcome before tearing down its
worker/reviewer. Final-role verdict persistence uses the head already validated against the
reviewer's launch SHA; it never refetches and binds the verdict to a later force-pushed head.
Startup never auto-replays a parked task; any interrupted `attempting` marker is parked for
another owner retry rather than issuing an uncertain duplicate call. A policy failure during
startup approval replay is likewise parked with exact-head approvals retained before generic
recovery, while a worker-fixable result invalidates those approvals, records
`daemon_rework_retry_requested=true`, and returns to rework. This marker survives the immediately
following generic recovery even when no worker journal or continuation exists, so the daemon
provisions the actionable remediation turn rather than resetting the task to `open`.
Retry does not change PR identity, approvals, dependencies, author/reviewer provenance, or
rework count, with one narrow exception recorded at park time as a structured
`daemon_publication_failure_kind` (pure DB decision — no reason-string parse, no network):
a `pr-closed` park (the pinned publication PR is closed unmerged, observed either at the
publication call or when the daemon re-provisions a retained rework intent whose live PR
has since closed) causes `retry_parked` to abandon the pinned `daemon_publication` intent in
the same UPDATE, retire a matching `continue_pr`, deallocate the branch, and write
`refs.abandoned_publication={pr,branch,local_sha,continue_pr}` so the orphaned PR remains
traceable; the next publication attempt mints a fresh branch/PR. A `pr-merged` park is
delivery evidence: `retry_parked` returns the clean-negative (`Ok(None)`, status stays
`failed`, no branch deallocation, no retry event) — the operator must investigate manually.
An unparked or terminal task is a clean negative (exit 1). One additional clean negative
(exit 1) fires when the parked task's `depends_on` still contains any `cancelled`
task id: silently restoring the dependent would just have the sweep re-park it on
the next tick while leaving the operator with no disposition signal. The CLI names
the cancelled dep(s) in the JSON payload; the operator resolves it by editing
`depends_on` (existing task-update guarded path) or closing the dependent. No
automatic cancellation cascade is added. This explicit gate prevents hot
respawn/provision loops: daemon ticks cannot retry a parked task until the operator
requests it.

Reviewer provision exhaustion has two durable bounds, and `task-retry` treats them
differently:

- **Per-head strikes.** `reviewer_provision_attempts` parks a role after
  `MAX_REVIEWER_PROVISION_STRIKES` (3) strikes at one head; a new head resets the count. A
  strike caused by a provider failure stores the bounded error in `last_provider_error`, and
  the park reason names it. That failure says nothing about the head, so an owner `task-retry`
  deletes this task's strike rows with a non-NULL `last_provider_error` in the transaction
  that restores the task, and the next provision pass allocates a reviewer. A provider that is
  still failing backs off and parks again at the same bound, so each owner retry grants one
  bounded budget. Strike rows with no provider error are kept, so a generic strike park behaves
  as before. A daemon-initiated retry (`reset_recovery_budget=false`) deletes nothing and
  cannot extend the bound.
- **Lifetime cap.** `MAX_TOTAL_REVIEWER_RUNS` (12) counts every reviewer run of a task except a
  `turn-error-unclassified` run that durably ended within `REVIEWER_NO_WORK_MAX_SECS` (60)
  with its PR and head recorded. Those runs did no review work and the per-head bound already
  covers them. The cap is not an owner-renewable budget: nothing resets the count. Both cap
  park sites resume to `in-review`, so `retry_parked` refuses inside its transaction when that
  resume status meets a count at the cap. The refusal is a clean negative (exit 1, no `errors`
  row) with JSON naming the cap; the task stays parked and no `task_retry` event or strike
  deletion is written. `reviewer_cap_retry_refusal` is the one side-effect-free predicate
  behind both the enforcement and the CLI reason. It is silent for the earlier merged-publication,
  policy-park, and planning-source decomposition-freeze outcomes, so those keep their existing results, and for
  other resume stages, which still have worker or merge work before any next review.

Daemon startup also reconciles bounded batches of legacy/corrupt terminal rows carrying
runnable remediation retry markers. `failed` parks retain their reason and explicit
owner-retry target but lose automatic retry/head-check authority; `done` and `cancelled`
rows lose all park/resume authority. The cleanup writes one audit note and is idempotent.
Before reconciliation, `quorum status` surfaces these rows as critical health alerts.

### Review responsibility boundary (agents author; Quorum mediates)

For PR-backed tasks, the GitHub PR is the source of truth for the review conversation:
findings (BLOCKING and advisory), advisory suggestions, author responses/pushback,
reviewer resolution of prior findings, and evidence. Quorum coordinates lifecycle,
provisioning, validated publication, the final formal review verdict, and merge. Agents author
the conversation through the run-bound GitHub collaboration MCP; Quorum preserves their
Markdown, anchors contributions to the authorized PR/revision, and never derives lifecycle
transitions from comment text.

The daemon's merge identity runs in one of two modes, detected per PR by probing the merge
credential's GitHub identity (`viewerDidAuthor`) rather than by static configuration:

- **Two-identity:** a merge credential distinct from the publishing identity (configured
  `merge_token_file`) that did not author the PR. The daemon posts the formal
  `APPROVE`/`REQUEST_CHANGES` review from that merge account, as described below.
- **One-identity:** no distinct merge credential is configured, or the merge credential
  authored the PR anyway. GitHub refuses a self-review, so the daemon posts a `COMMENT`
  review carrying the verdict text and a head-SHA-bound dedupe marker instead of a formal
  review. The marker only prevents a duplicate comment on retry; the daemon's `COMMENT` is
  never an approval or a request for changes in GitHub's own terms. The daemon merges on the
  combination of its own passed `COMMENT` verdict, GitHub's `reviewDecision`, and green
  required checks. When branch protection still reports `REVIEW_REQUIRED` — because it
  requires an approving review from someone other than the PR author, which the merge
  identity cannot give itself — the daemon parks the merge with a message that a person must
  approve the head SHA, rather than merging around that requirement.

Concretely:

- **Reviewer agents** complete their planned audit for the reviewed SHA before
  submitting a verdict: discovering one blocker does not end exploration. They
  post the complete discovered blocking and advisory set to one PR review
  summary (with inline comments where a specific file/line applies), and the
  `--blocking` count covers that complete blocker set. Before a verdict,
  reviewers derive a bounded, task-specific affected-path model from the
  embedded managed-task contract when provided and the mechanisms changed by
  the PR. That contract retains up to 16,000 task-body characters and at least
  4,096 characters from each of four recent recovery notes; a bounded database
  lookahead makes every cut visible with an explicit truncation marker. They
  choose a useful representation — a short matrix, checklist,
  state/event map, or equivalent — to review applicable related lifecycle and
  compatibility paths together and determine whether the proposed remedy
  closes each relevant path. This does not prescribe a fixed format, require
  speculative findings, or demand exhaustive proof over unrelated code.
  Re-reviews verify prior fixes and re-audit the full current diff and relevant
  sibling paths, rather than only the most recent remediation commit. A new
  blocker in unchanged behavior must explain why it was not reasonably
  discoverable in the prior complete audit. Reviewers respond to author
  pushback on the PR itself. Each re-review publishes a cumulative disposition
  section that lists prior BLOCKING findings, the author's claimed remedy or
  response, and the current reviewer's independently determined disposition:
  fixed, reaffirmed, downgraded/follow-up, overridden/accepted, or unresolved.
  Findings first discovered in the current review are listed separately and
  retain the late-blocker explanation requirement above. Because Quorum does
  not currently have reliable structured extraction of PR review threads, the
  daemon requires this standardized section rather than synthesizing finding
  status. A daemon-provided ledger may later serve only as navigation context;
  the PR discussion remains authoritative, and neither a pushed commit nor an
  author's claim resolves a finding without the reviewer's current disposition.
  Both prior and new sections have fixed entry limits, and each field has a
  fixed Unicode-scalar limit. Explicit entry and field truncation directs the
  reader to the PR for omitted authoritative history; omitted current blockers
  still count in the verdict.
  Encouraged GitHub operations are the injected MCP's normal comments, pending COMMENT review,
  inline comments, review summary, thread replies, and reviewer-only thread resolution. Formal
  APPROVE and REQUEST_CHANGES reviews remain daemon-owned
  because managed reviewers use the same GitHub account as PR authors.
  Reviewers classify technical impact independently from merge disposition. A
  concrete finding is BLOCKING only when merging the exact change would leave
  the assigned primary outcome false, violate an applicable repository
  invariant, or introduce/materially worsen supported behavior, and its
  assumptions fit the established operating/threat model. Each blocking finding
  explains why the PR cannot merge, names the exact repository invariant it
  violates (or the precise assigned outcome left false or supported behavior
  materially worsened), and describes the broader affected path left unsafe
  rather than only its local symptom. Real pre-existing,
  adjacent, defense-in-depth, future, or stronger-threat-model concerns are
  FOLLOW-UP unless an explicit current contract makes them blocking. For
  documentation changes, reviewers require the smallest accurate statement of
  supported behavior rather than an exhaustive inventory of implementation
  exceptions; pre-existing edge behavior merely revealed by the change stays
  FOLLOW-UP when the primary outcome can remain accurate without cataloguing or
  fixing it. Follow-ups are recorded on the PR but never increase `--blocking`
  or prevent an otherwise valid approval.
- **Author/rework agents** address findings on the PR. If disagreeing with a finding,
  the author replies to it on the PR with concrete evidence rather than silently
  ignoring it. The final PR history must let a later collector determine, for each
  finding: fixed, accepted, overridden with evidence, or unaddressed. Replies use the
  referenced review thread rather than creating unrelated top-level comments.
- **Lifecycle signal only:** reviewers signal state with
  `quorum submit --verdict approved|changes --blocking N [--feedback ...]`. The
  submit payload is a lifecycle signal, not a second review ledger — the ledger is
  the PR. The `--feedback` string is preserved as rework-turn context for the warm
  worker but is not the authoritative record.
- **Daemon retains:** the final formal approved-verdict review and `gh pr merge`.
  Two-identity mode posts `gh pr review --approve` from the merge account; one-identity
  mode posts a `COMMENT` review carrying the approved verdict and head-bound dedupe marker
  instead, because GitHub refuses a self-approval. Reviewer-owned APPROVE and merge remain
  forbidden either way.
- **Daemon writes** the formal REQUEST_CHANGES review from the merge account when a
  reviewer signals `changes`; in one-identity mode it writes a `COMMENT` review carrying the
  changes verdict and dedupe marker instead, because GitHub refuses `--request-changes` on
  your own PR. Either way this is lifecycle authority, not the findings ledger; the
  reviewer's inline and summary comments remain the source of truth, and the marker's only
  job is suppressing a duplicate comment on retry — it is never treated as an approval.

**Iterative verdict-context contract.** Any bounded Quorum loop in which one role produces an
artifact and another role reviews it preserves three distinct things across every permitted
iteration: the authoritative artifact identity (including its revision or SHA), the closed
verdict, and a bounded artifact-specific rationale explaining that verdict. The rationale is
review feedback, never lifecycle authority. The next producer iteration receives the applicable
rationale tied to the reviewed artifact, and a new review judges the new artifact rather than
silently reusing an old verdict. The authoritative ledger remains workflow-specific: GitHub PR
discussion is authoritative for worker/reviewer findings, while `decomposition_attempts` is the
durable planner/classifier/Arbiter iteration ledger. Sharing this contract does not require one
generic backing store or permit a lifecycle signal to become a second findings ledger.

This preserves #206 verdict attestation, reviewer separation, the rework cap, sticky
reviewer, the stale-SHA gate, and R1/R2 lifecycle. It shifts only who writes to the PR:
agents author the content and the daemon publishes it through run-scoped operations.

Initial daemon-created PRs render stable Outcome, Changes, Verification, Task, and optional
Notes sections. Task identity, accepted title, and accepted body come from daemon-owned task
state. Bounded worker delivery evidence fills the other sections; absent evidence is stated
explicitly. Existing-PR continuation and review-only entry do not overwrite an external body.

### R2 pre-merge review gate (#159, configurable sampling)

By default, every PR requires both R1 and R2 approval for the same head SHA
before merge. R2 sampling is opt-in: absent config resolves to
`r2_enabled = true`, `r2_target_per_stratum = 0`, and
`r2_steady_state_p = 1.0`, which preserves mandatory R2 exactly. Operators may
lower `r2_steady_state_p` (for example, to 0.30) and optionally set a per-stratum
coverage floor. A negative floor or probability outside `0.0..=1.0` is a usage
error; values are never clamped. `r2_enabled = false` disables sampling, not the
R2 safety gate, and therefore also leaves R2 mandatory. The one workflow-specific
exception is a daemon-created branch-sync judgment task: when its `branch_sync`
ref names the active `branch_syncs` row bound back to that task, R1 is the final
review gate and the decision is recorded as
`skipped: branch-sync judgment-only review`. A ref without that matching daemon
binding grants no authority, and every other task continues through the ordinary
R2 decision and gate.

For conflict-judgment R1, the review artifact is `git show --remerge-diff
<merge_sha>` for the merge commit recorded on the sync row, plus every commit
after that merge on the current sync-branch head. This preserves visibility into
the merge resolution instead of replacing it with a generic PR diff. For a
CI-failure fix task, the artifact is only `git diff <merge_sha>..<exact-head>`;
the preserved merge is the baseline rather than newly authored work. An R1
changes verdict uses the normal rework transition on the same sync branch,
including the stamped rework cap; each replacement R1 receives the matching
artifact through the current gated head.

R2 is skipped when R1 approves after `rework_round` has reached that task's
stamped rework cap (see the Rework cap bullet earlier in this document —
configured via `max_rework`, frozen per-task at daemon adoption, and falling
back to the compiled default only for legacy unstamped rows) and that PR head
has no prior decision. At that point no bounded rework round remains for an R2
changes verdict, so R1 approval is the final review gate. The skip is recorded
for that PR head through the same daemon-owned sampling-decision mechanism. A
prior decision requiring R2 remains authoritative if the branch later returns
to that head.

When R1 approves, Quorum records a sampling decision in a daemon-owned table,
keyed by both PR number and head SHA. Task refs are not otherwise consulted for
this gate because they are agent-writable metadata and cannot authorize a
merge-gate bypass. The narrow exception is the daemon-set `branch_sync` ref
described above, which is authoritative only when the referenced active sync row
is bound back to the same task; the ref alone is insufficient. Later rework heads
append rather than overwrite earlier decisions. The seed is derived only from
those stable values; the persisted decision prevents a restart, advancing
coverage count, or force-push back to a prior head from changing that head's
review requirement. Missing, unreadable, or task-mismatched persisted state
fails closed to mandatory R2. R1 and R2 both bind their approval to the head
captured when their review starts. A force-push during an R1-only sampled
review discards that stale verdict before it can write an approval or sampling
decision; reconciliation provisions a fresh R1 for the new head rather than
parking or merging an unreviewed diff. When sampling skips R2, the normal R1
approval path merges; when it requires R2, the following dual-review flow applies:

1. **Durable R1 approval** — the daemon records R1's approval in the `approvals`
   table keyed by `(pr_number, review_role='r1')` with `head_sha` and `blocking=0`.
2. **R1 teardown** — R1 is torn down (end reason `r2-superseded`). Task stays InReview.
3. **R2 spawn** — R2 is spawned with a `ReviewCounterpart` built from the worker
   slot if available, or resolved from the PR head ref via GitHub (allowing R2 to
   proceed even without a live worker). Before provisioning, the daemon applies the
   pre-review CI gate to the current head SHA; a moved head must become green again
   before R2 consumes a slot. R2 reviews independently before comparing against R1,
   then checks for any material gaps R1 did not surface, if such gaps exist. Agreement
   with R1 and no additional findings are valid outcomes; findings remain evidence-bound.
4. **Verdict flow** — R2's verdict drives lifecycle:
   - Approved → record R2 durable approval `(pr, 'r2')`. Merge proceeds only when
     `dual_approved(pr)` returns a common head SHA (both R1 and R2 approved with
     matching non-empty head SHAs and zero blocking findings).
   - Changes → fire VerdictChanges → invalidate both R1 and R2 approvals →
     rework → author pushes → ReworkPushed resumes R2 (not R1).
5. **Stale-SHA gate** — head SHA is recorded at each R1 and R2 spawn and refreshed
   on re-review. Before durable approval or sampling, the daemon rejects a verdict
   whose launch SHA no longer matches the live PR; before merge it checks again to
   cover a push during merge processing.
6. **Rework routing** — after R2-requested rework, `ReworkPushed` yields
   `ResumeReviewer` (not `SpawnReviewer`). The `r2_origin` flag on the slot
   ensures rework routes back to R2.
7. **REQUEST_CHANGES verification** — when any reviewer verdict is `changes` with
   blocking findings, the daemon verifies a GitHub REQUEST_CHANGES review exists
   on the PR. If not present, it posts one via `gh pr review --request-changes`.
   A `--review-only` (no-rework) close additionally ensures this review for CI and
   merge-conflict outcomes through the durable outbox in § Review-only (no-rework) close.
8. **Remediation workers** — when a `changes` verdict arrives and no worker exists
   (`--review-pr` tasks, adopted PRs, dead workers), the daemon spawns a managed
   remediation worker with the existing PR, blocking findings, and task context.
   The lifecycle's review-only early-fail path is removed; `--review-pr` tasks go through
   normal rework (rework cap still enforced). `--review-only` (no-rework) tasks never
   reach this step: R1 `changes` closes them as `done` before R2 is provisioned, and
   R2 `changes` closes them likewise.

No new lifecycle states were added. R2 uses the existing `InReview ⇄ Rework` transitions.

**Severity and disposition contract** — both R1 and R2 prompts classify
technical impact separately from merge disposition using the reviewer
classification contract above: a finding is BLOCKING only when merging the
exact change would leave the assigned primary outcome false, violate an
applicable repository invariant, or introduce/materially worsen supported
behavior. Concrete resource exhaustion, unbounded growth, network calls in
DB transactions, data loss, corruption, security-boundary failures, and
stuck paths are presumptively major or critical impact, but their category
alone never decides merge disposition.

### Daemon-owned pre-review CI gate

Every reviewer provisioning attempt, initial or after rework, is gated by the daemon
against the current PR head SHA. Reviewer agents do not poll CI, run local
test/build/fmt/lint commands, inspect CI status, or police PR-body verification evidence,
formatting, transcripts, links, headings, evidence tokens, or checklists. They review the
implementation and its tests as code. The daemon alone owns CI enforcement for reviewer
provisioning and merge.

- `Ready` plus all configured `required_jobs` at `SUCCESS` permits provisioning.
- `Pending`, `TimedOut`, and pending required jobs keep the task `in-review`. The daemon
  polls in a background blocking task, consumes no reviewer identity or process slot, and
  makes no lifecycle transition.
- A required job absent from the exact-head rollup is unregistered, not failed: GitHub can
  report `CLEAN` or an empty rollup seconds after a push, before CI registers its jobs.
  While no required job has a terminal non-`SUCCESS` conclusion, absence keeps the task
  `in-review` at the normal poll cadence with no worker feedback, rework round, or
  remediation attempt. If jobs stay unregistered for `merge_checks_timeout_secs` after the
  gate first saw that head, the daemon posts one metadata-only owner alert (task, PR, head,
  missing jobs) and keeps waiting; a new head restarts the window. The merge-time and
  branch-sync required-jobs gates keep treating absence as `NotReady`.
- `Failed` or a completed required-job result other than `SUCCESS` fires
  `ChecksFailed` from the daemon and enters the existing rework/remediation path without
  spawning a reviewer. A terminal failure fails even when other required jobs are absent.
- The gate is keyed by `(task, PR, head SHA)` and discarded after each provisioning
  attempt. R2 and sticky `ResumeReviewer` turns therefore recheck CI; a prior review
  cannot authorize any later review turn against a moved or newly failing head. A pending
  sticky resume is retained as lightweight daemon intent and retried without feeding the
  reviewer until the gate becomes ready.
- Immediately before acquiring or feeding a reviewer, the daemon re-resolves the
  authoritative PR head and requires it still equals the gated SHA. Reviewer worktree
  provisioning then verifies the fetched `HEAD` is that exact SHA. A mismatch discards
  the cached result and any persisted tuple for the disproven head, then restarts gating
  without spawning a reviewer or consuming a provisioning strike. This also covers a short
  propagation window where PR API metadata repeats the old SHA while the fetched branch is
  already newer. The SHA recorded for stale-verdict detection is the same SHA that passed
  both checks.
- Before `ChecksFailed` commits `in-review → rework`, the daemon atomically persists the
  exact CI remediation PR, head SHA, failing checks, feedback, and bounded provision
  attempt count in task refs. Reaper and restart recovery preserve this rework intent,
  clear only stale runtime ownership, and retry remediation on the existing PR branch.
  Provisioning exhaustion parks loudly in `failed` with a `rework` resume marker; it never
  degrades to a generic `open` task or a fresh implementation prompt.
  The remediation reconcilers (failed-CI and remediation retry) never claim a task that
  carries an un-retried worker provider block, and the guarded remediation claim refuses
  it even after the retained lease expires; only `task-retry` resumes it. A lost
  remediation claim for a task the daemon runs no worker for durably backs off
  (`remediation_claim_retry_after`, 15 s doubling to 300 s, cleared by a won claim or
  `task-retry`). When a live lease the daemon no longer runs caused the loss, it also
  spends one CI provision strike, so the existing strike limit parks the task instead of
  waiting on the orphaned lease. Neither path spends a rework round or recovery attempt.
- **Pre-review conflict.** GitHub runs no `pull_request` workflows on a conflicting PR,
  so its rollup stays empty and every required job reads `absent`. Before the gate starts
  or evaluates a wait, the shared per-PR mergeability read (same `pre_review_external_poll_due`
  cadence, one `gh pr view --json mergeStateStatus,state,headRefOid` call) is checked: only
  `DIRTY` reported for exactly the recorded head (the `pr_targets` publication baseline,
  else the head the gate tracks) is a conflict. `UNKNOWN`, `BLOCKED`, `BEHIND`, `UNSTABLE`,
  a failed read (fail-open `Mergeable`), and a `DIRTY` report for any other head keep the
  normal gate. On a conflict an implementation task fires `MergeConflict` from `in-review`
  with the merge-time `merge_base_remediation_message` feedback for its effective target
  branch, persisted as the same durable remediation intent as `ChecksFailed` (check label
  `merge-conflict`), so restart provisions exactly one remediation worker. A review-only
  task is not reworked: it is marked with the daemon-owned refs key
  `pre_review_merge_blocked` (the body, its review contract, is untouched) and resumes the
  normal gate once the PR is no longer conflicting (no approval exists to re-fire). While
  blocked, each mergeability read stamps the shared cadence, so a blocked task makes at
  most one GitHub read per `merge_checks_poll_secs` window. A
  `no_rework` task closes `done` with `review_outcome=merge_conflict`. As defense in depth,
  a gate failure whose required jobs are all `absent` re-reads head-bound mergeability once
  and routes a `DIRTY` exact head to the conflict path instead of CI feedback.
- Gate state is optimization-only memory. On shutdown it is dropped without mutating the
  task; restart finds the durable `in-review` task and polls again. Stateful lifecycle work
  is never raced inside `select!`.

The pre-merge checks wait remains as defense in depth for changes or check reruns that occur
after reviewer provisioning.

### Reviewer process bound (`reviewer_cap`)

`reviewer_cap` is a runtime serve-config key that bounds the number of concurrent reviewer
slots: R1, R2, and review-only reviews together. Unset resolves to `max(cap, 2)`. Values
outside `1..=32` are a usage error (exit 2) and are never clamped. The startup banner prints
the resolved value with its source. Worker `cap` and worker dispatch are unaffected.

- One gate covers every reviewer spawn path. `provision_reviewer` checks
  `available_reviewer_slots(reviewer_cap, reviewers.len())` before it takes the provisioning
  reservation. That covers initial review of a live worker's PR (Phase 5), restart-orphaned
  and review-only in-review tasks (Phase 5b), and the R1→R2 handoff. Phases 5 and 5b also
  check the gate before CI-gate bookkeeping, through one admission queue.
- Deferral writes nothing. When no slot is free, the task keeps its `in-review` status,
  recovery attempts, provision strikes, and reservation state. Nothing is written, and the
  task is retried on later ticks. The queue lives in daemon memory only, so a restart
  rebuilds it from durable `in-review` rows.
- Deferred work dispatches in a fixed order: R2 first, then oldest task id. A waiting task
  keeps its place across ticks. A younger task is admitted only when the free slots exceed
  the number of waiters ahead of it. An entry that stops reaching the gate (merged, closed,
  held, or backed off) is pruned after one pass.
- R2 policy: an R2 can never be deadlocked behind R1 slots.
  - In the R1→R2 handoff, the R2 inherits the approving R1's slot. That R1 is still in the
    reviewer set during the handoff and is torn down right after, so this R2 never waits
    behind its own R1. The two processes overlap only while the R1 is torn down in that
    same tick.
  - An R2 re-dispatched later (after a failed handoff, a restart, or a lowered cap) shares
    the bound. It is queued ahead of every R1, so queued R1 work cannot starve it. A held
    reviewer slot never waits on another reviewer slot. A sticky R1 waiting through rework
    waits only on its worker, and every slot ends through its verdict, teardown, or watchdog.
- Logging is bounded. A task logs once when it enters deferral and once when it is
  dispatched, never once per tick.
- Fallback paths do not add reviewer slots. Provider fallback replaces the process inside an
  existing slot. Startup `resume_pending_fallbacks` restores a slot that the previous daemon
  had already admitted. If the cap was lowered across a restart, these restored slots can
  briefly exceed it, and new admissions wait until the count falls below the cap.

### Daemon merge flow

After VerdictApprove (InReview → Merging):
1. Check stale SHA — if reviewer recorded a head SHA and it differs from current, fire
   MergeFailed → rework cycle (prevents stale approval from authorizing a changed diff).
2. Check mergeability — if conflicting, MergeConflict → rework cycle. The daemon checks out
   the exact published PR head and merges the current base before worker launch; a conflicting
   merge remains in progress for the worker to resolve and commit. The worker never rebases.
3. Wait for CI checks — outcome classified into Ready / Failed / TimedOut. See
   § Merge-wait vs. actionable-rework contract (#173) below for the full disposition.
4. Persist approval record (instance-independent, survives restart).
5. **Pre-merge mergeability recheck (#153):** recheck PR mergeability immediately before
   the merge attempt — the window from step 2 through the master-CI gate can span minutes.
   If conflicting, fire MergeConflict → rework cycle. If mergeable, proceed.
6. Execute `gh pr merge` — success → Done; policy-blocked → Failed with a durable
   `merging` resume marker while retaining the exact-SHA durable approvals (explicit retry
   consumes one daemon-owned replay intent after live revalidation); retryable failure →
   invalidate approvals and enter rework.
7. Self-update drain: if enabled, a successful merge triggers drain mode →
   exit 75 for the supervisor to rebuild and relaunch.
8. **Post-merge analytics collector** (#125) — fire-and-forget `tokio::spawn` runs
   after `MergeSucceeded`. Analytics-only; can never mutate lifecycle, verdict, or
   merge outcome. See below.

**Post-conflict review requirement (#153):** after a MergeConflict → rework → push cycle,
the task transitions ReworkPushed → InReview, requiring a fresh review of the new head.
The stale-SHA check (step 1) ensures a prior approval for a different head cannot
authorize the merge — no approval is reused across conflict resolution.

### Merge-wait vs. actionable-rework contract (#173)

**Origin:** ag2trust task #156 / PR #3734 — both reviews approved, but GitHub Actions
jobs remained QUEUED with zero steps. `ChecksOutcome::TimedOut` was converted to
`MergeFailed` + `VerdictChanges` + rework. The absent worker recovery stranded the task
because infrastructure-pending CI consumed rework budget without giving the worker anything
actionable to fix.

**Principle:** a merge-wait outcome is either *actionable* (a worker can fix something)
or *infrastructure-pending* (nothing is broken in the PR; the platform hasn't finished).
Only actionable outcomes consume rework budget, emit VerdictChanges/AgentFailed, or
allocate an agent. Infrastructure-pending outcomes stay in `merging` with metadata and
retry autonomously.

#### ChecksOutcome disposition table

| ChecksOutcome | Mergeability post-wait | Classification | Action |
|---|---|---|---|
| `Ready` | any | actionable (proceed) | Continue to step 4 (persist approval) and merge |
| `Failed { checks }` | any | actionable (code broken) | `MergeFailed` → InReview, then `VerdictChanges` → Rework (rework cap applies). Worker gets failing check names. |
| `TimedOut` | `Conflicting` | actionable (conflict) | `MergeConflict` → Rework directly (rework cap applies). Daemon prepares an ancestry-preserving base merge for the worker to resolve. |
| `TimedOut` | `Mergeable` | **infrastructure-pending** | **Durable merge-wait** — no VerdictChanges, no AgentFailed, no rework budget consumed. See retry/backoff below. |
| `TimedOut` | `AlreadyMerged` | resolved externally | `PrFoundMerged` → Done |
| `TimedOut` | `Closed` | resolved externally | `PrFoundClosed` → Failed |

The drain-interrupted timeout is a special case: the daemon preserves state (mailbox row
unconsumed, task stays `merging`) and returns `Ok(())` so restart recovery re-enters the
merge flow. This is unchanged.

#### No-CI contract (#181)

When GitHub returns a valid PR payload whose `statusCheckRollup` is a structurally valid
empty JSON array (`[]`), the repository may have no configured CI checks — or checks may
not have registered yet after a recent push (the ag2trust #3583 transient-empty race).

**Disambiguation via consecutive polls:** `parse_checks_json` returns `Option<Vec<...>>`
for checks — `Some(vec![])` for a valid empty array, `None` for a missing field,
non-array value, or malformed JSON. `checks_query_from_parsed` maps `Some(vec![])` →
`NoChecksConfigured` (distinct from `AllPassed`) and `None` → `Pending`.
`GhMergeExecutor::wait_for_checks` requires **2+ consecutive `NoChecksConfigured` polls**
before returning `Ready`. This protects against the transient-empty-after-push race: the
first empty poll sleeps `poll_interval_secs`, then re-queries. If checks have registered
by the second poll, the counter resets and normal waiting continues. If still empty, the
repo genuinely has no CI and the daemon proceeds to merge.

**Required jobs override:** if `required_jobs` is configured, `validate_required_jobs`
still gates on each named job — absent jobs from an empty rollup produce `NotReady`,
not `AllSucceeded`. The no-CI shortcut only applies to the general checks gate.

#### No new lifecycle state

The task remains in `merging` throughout infrastructure-pending waits. No new status is
added. The daemon holds blocker metadata in memory (or in the journal row's `agent_state`
field for restart recovery):

- `merge_wait_reason`: string — last observed blocker (e.g. "CI checks pending: 0 of 3
  completed after 300s")
- `merge_wait_started_at`: unix timestamp — when the first wait began
- `merge_wait_retries`: count — how many retry cycles have been attempted
- `merge_wait_next_poll_at`: unix timestamp — next scheduled retry

`quorum status` exposes these for observability: a `merging` task with
`merge_wait_reason` set displays the blocker inline. No additional CLI surface.

#### Bounded retry with exponential backoff

When a `TimedOut` + `Mergeable` outcome enters merge-wait:

1. **Increment `merge_wait_retries`** and compute the next poll delay:
   `delay = min(merge_checks_timeout_secs * 2^retries, merge_wait_max_interval_secs)`.
   Default `merge_wait_max_interval_secs = 1800` (30 min). The first retry re-polls after
   the configured `merge_checks_timeout_secs` (same as the initial wait).
2. **Owner alert** — post a `NotifyOwner` event on the first wait entry and again at
   each power-of-two retry (1, 2, 4, 8, ...) to avoid alert fatigue. The notification
   includes the PR number, retry count, and elapsed wall-clock time.
3. **Hard ceiling** — `merge_wait_max_retries` (default 48, ~24h at 30-min cap). When
   exceeded, fire `MergeFailed { reason: "merge-wait retry limit exceeded" }` and
   `VerdictChanges` → rework (or Failed if rework cap exceeded). This is the only path
   where infrastructure-pending eventually consumes rework budget.
4. **Early resolution** — on each retry poll:
   a. Re-query `check_mergeability`. If `AlreadyMerged` → `PrFoundMerged` → Done.
      If `Closed` → `PrFoundClosed` → Failed. If `Conflicting` → `MergeConflict` →
      Rework (actionable).
   b. Re-query `head_sha`. If head has moved since the reviewed SHA, the approval is
      stale — fire `MergeFailed` → InReview (reviewer re-reviews the new head). This
      is actionable: someone pushed to the branch.
   c. Re-query `wait_for_checks`:
      - `Ready` → exit wait, continue to step 4 (persist approval) and merge.
      - `Failed { checks }` → actionable rework (as above).
      - `TimedOut` again → stay in merge-wait, loop to step 1.

#### What merge-wait must NOT do

These are negative invariants — violation of any one is a regression:

1. **Must NOT emit `VerdictChanges`** — infrastructure-pending is not a reviewer verdict.
2. **Must NOT emit `AgentFailed`** — no agent has failed; the CI platform hasn't responded.
3. **Must NOT increment `rework_round`** — no rework is happening.
4. **Must NOT allocate or spawn a worker/reviewer** — nothing for them to do.
5. **Must NOT consume the mailbox row** until the wait resolves (merged, reworked, or
   ceiling-exceeded). The unconsumed row is the durable record that a merge is pending.
6. **Must NOT delete the approval record** for a policy, credential, infrastructure, or
   pending failure. Delete it only when the merge succeeds or worker-fixable remediation
   invalidates the reviewed code boundary.

#### Preserved state during merge-wait

The following must remain intact throughout the wait and across restarts:

| State | Location | Why |
|---|---|---|
| PR number | `tasks.pr` column | Identifies the merge target |
| Required durable role approvals | `approvals` table | Restart recovery reconstructs exact-head review authority |
| Durable sampled-R2 decision | `r2_sampling_decisions` table | Proves whether R2 is required for this task/PR/head |
| Reviewed head SHA | `approvals.approved_head_sha` | Head-change detection (step 4b above) |
| Branch provenance | `tasks.branch`, journal row | Worker/remediation needs the branch |
| Dependency blocking | `tasks.depends_on` | Already-done deps stay done; blocked deps stay blocked |
| Task status = `merging` | `tasks.status` column | Restart recovery recognizes this as merge-pending |
| Mailbox row (if still unconsumed) | `mailbox` table | Recoverable delivery signal only; durable approvals remain authoritative without it |
| Durable merge replay intent | `tasks.refs.daemon_merge_retry` | Bounds an owner retry or daemon-ready replay to one attempt |

#### Restart reconciliation

On daemon startup, before generic crash recovery:

1. **#228 approval recovery** runs first: scans `approvals` table, validates each role's
   verdict against the current PR head SHA via `next_missing_review_role(conn, pr, sha)`, and
   requires an exact task/PR/head row in `r2_sampling_decisions` before merge admission.
   If all roles approved for the current SHA → merge. If any role is missing or stale →
   defer to generic recovery (the approval is preserved or dropped per disposition).
   Before any network call the complete PR-wide row set must name one exact task and immutable
   author; mixed-task or mixed-author evidence is deferred fail-closed. Parked tasks and tasks
   carrying a merge-attempt marker are excluded: the former require owner authority, while the
   latter are handled by the bounded live retry reconciler or uncertain-attempt park. A policy
   failure from an unmarked startup replay is durably parked before recovery can run again;
   repeated starts therefore cannot create a merge loop. A worker-fixable replay result consumes
   its admitted boundary, invalidates approvals, and enters actionable rework with the durable
   remediation-retry marker that generic recovery preserves. Missing or differently-task-bound
   sampling evidence cannot be replaced by R1+R2 rows: startup atomically removes R1 plus the
   stale sampling row and returns a `merging` task to `in-review` for a fresh R1.
2. **Generic recovery** handles `merging` tasks: stays in `merging` only when
   `dual_approved()` confirms all required roles are approved for the same head SHA.
   Incomplete approval (e.g. R1 approved, R2 missing) resets the task to `in-review` via
   `AgentFailed`, so the tick loop provisions the first missing role (#191). The exception is a
   durable `daemon_merge_retry=requested`: generic recovery preserves `merging` even with
   incomplete evidence so the live reconciler can atomically consume the request, invalidate
   only stale evidence, and return to the first missing role without stranding the marker.
3. **Phase 5b** (orphan in-review tasks) checks for existing valid R1 approvals: if R1 is
   approved for the current PR SHA, it spawns R2 directly instead of re-running R1 (#191).
   Once pre-review CI is ready, a task whose required roles are all approved for that exact
   head atomically moves from `in-review` to `merging` and records
   `daemon_merge_retry=requested`; the bounded live merge reconciler consumes that request on a
   later tick without requiring a daemon restart. The transaction is guarded by task status, PR,
   and exact-head approval authority, while live PR/head/target authority, mergeability, merge-time
   CI, and the optional default-branch CI gate are revalidated outside the transaction before any
   GitHub merge call. Pending or timed-out pre-review CI never creates the request. Review-only
   tasks carrying `daemon:merge-blocked` retain their dedicated mergeability-retry path.
   A graceful drain that observes the committed `merging + requested` pair tears down an idle
   retained worker without changing either field, so restart can claim the replay instead of
   stranding its marker on an `in-review` task. Killing that worker demotes the task and removes
   an unconsumed `requested` marker in one transaction, so the retained approvals can queue a new
   handoff.
   Reviewer verdict persistence uses the task's durable author when no worker is live. When a
   repaired R1 returns and an exact task/author/head-bound R2 row was retained, that R2 is reused
   rather than provisioned again. Every persisted role remains bound to the launch-validated
   head even if the PR moves between that validation and the persistence write. Adoption of a
   stranded mailbox verdict likewise requires one unambiguous daemon-written `agent_runs`
   launch for the exact reviewer/task/PR and binds only to its immutable launch head; the current
   PR head is comparison input, never the SHA assigned to the approval.
4. **Durable merge replay** atomically claims at most one `requested` marker per tick, whether
   it came from an owner retry or the ready-CI Phase 5/5b handoff. A valid replay needs no live
   reviewer, mailbox row, or roster entry. Graceful shutdown lets an admitted call settle;
   startup parks an uncertain `attempting` marker without a second GitHub call and preserves its
   approvals for another explicit owner retry. If a worker-fixable replay enters `rework` while
   the original sticky or dormant worker slot is retained, Phase 4e reacquires that worker's
   remediation lease, validates the live PR baseline, and feeds the durable feedback immediately.
   If that handoff fails abnormally, the idle slot is released for durable remediation; the
   retained slot cannot suppress both that feed and replacement-worker provisioning.

A delivered respawn-per-turn worker is not an orphan while its review is pending. Its
`awaiting-review` journal row has no PID and durably binds the agent/task, provider and exact
continuation, worktree, local and publication branches, and PR. Startup preserves that row and
worktree, verifies the task ownership plus task/run/capability/publication bindings, atomically
restores an expired lease when no competing live holder exists, reserves the same name, and
reconstructs a dormant capacity slot without launching a provider turn. Missing or mismatched
identity is fatal recovery corruption; the row and name authority are not converted into a fresh
worker assignment. Startup accepts PID omission only for this explicit dormant shape.

Head-SHA invalidation on restart: the approval record stores `approved_head_sha`. On
re-entry, `head_sha()` is queried and compared. If different, the approval is stale —
`MergeFailed` fires and the task enters rework with a fresh review requirement. This
prevents a restart from merging code the reviewer never saw.

#### Actionable rework with no live worker

When an actionable outcome (Failed checks, MergeConflict, retryable merge failure, or a
blocking review verdict) enters `rework`, but no live worker exists for the task, the daemon
spawns a **remediation worker** (`spawn_remediation_worker` in `serve/mod.rs`). The
remediation worker:

- Gets the existing PR branch (resolved from GitHub via `resolve_pr_target`, which returns
  the authoritative head ref, SHA, and fork status; falls back to daemon branch convention
  when GitHub is unavailable)
- Gets the blocking findings / merge error as its rework prompt
- Is bounded by the same recovery policy as other workers (idle timeout, cost cap)
- Counts toward the worker cap and rework cap (`rework_round` was already incremented by
  lifecycle)

#### Workerless review-only Codex boundary

A review-only/adopted PR has no original managed worker by construction. (A `--review-only`
no-rework task never reaches remediation, so this boundary applies only to `--review-pr`.)
For Codex only,
the daemon therefore permits a fresh `codex exec` remediation turn **only** when durable
`agent_runs` show that the task has no original managed worker and the task remains
`review_only`. This is not a fallback for an implementation task or a lost continuation:

- Before the fresh turn, the daemon resolves and persists the PR target, provisions the
  exact verified branch/SHA worktree, atomically claims the rework, and issues the
  run-scoped worker capability.
- On `thread.started`, the provider-issued thread ID is persisted in task refs before any
  later turn can depend on it. A later remediation is an exact `codex exec resume` of that
  ID with the persisted model, effort, prompt, PR target, and worker role.
- If an original managed worker exists, a Codex remediation requires its exact persisted
  continuation ID. Missing or malformed identity is a fail-closed provisioning failure;
  Quorum never silently starts a fresh thread for that implementation task.
- Once a workerless fresh remediation has been started, it has become a managed worker for
  this purpose. A crash or shutdown before a durable thread ID exists is also fail-closed,
  rather than authorizing a replacement fresh turn.

Deterministic remediation provisioning/configuration failure (including branch, worktree,
provider, or missing required continuation identity) releases the lease, persists the
blocking feedback, and parks the task in `failed` with its `rework` resume marker. It does
not emit `AgentFailed` back to `in-review`, so unchanged code cannot repeatedly consume
reviewer slots or rework rounds. An owner may explicitly `task-retry`; review-only retries
use the same persisted PR target and feedback through a dedicated reconciliation path, not
generic worker provisioning, and that path may fill only the remaining `config.cap` worker
slots in a tick.

During controlled shutdown/drain no fresh remediation is started. A running fresh
remediation is reaped through the normal worker cleanup path; its persisted thread ID
supports exact continuation after restart. If no durable ID was observed, recovery remains
fail-closed and leaves the parked task for explicit operator action.

#### Code paths (current implementation references)

| Concept | Location |
|---|---|
| `ChecksOutcome` enum (Ready/Failed/TimedOut) | `quorum/src/serve/merge.rs:67-74` |
| `MergeFailureKind` enum (StaleAuthority/Retryable/PolicyPending/PolicyBlocked) | `quorum/src/serve/merge.rs` |
| Checks-wait timeout handling (current: fires rework) | `quorum/src/serve/mod.rs:2073` |
| Failed-checks rework path | `quorum/src/serve/mod.rs:1932` |
| PolicyPending retry loop | `quorum/src/serve/mod.rs:2638` |
| Lifecycle transition table | `quorum-core/src/lifecycle.rs:147` |
| Durable approval persist (#228) | `quorum/src/serve/mod.rs:2358` |
| Approval recovery on restart | `quorum/src/serve/mod.rs:959` |
| Remediation worker spawn | `quorum/src/serve/mod.rs:6567` |
| Drain-interrupted merge-wait | `quorum/src/serve/mod.rs:2061` |

#### Review target resolution (#189)

All reviewer and remediation provisioning resolves the PR's authoritative head ref, SHA,
and fork status from GitHub via `resolve_pr_target` (`PrTarget` struct in `serve/mod.rs`).
Worker branch conventions (`daemon/{agent}-t{task_id}`) are fetch hints only — when GitHub
is available, the resolved ref is used instead. After worktree provisioning, HEAD is
verified against the resolved SHA; a mismatch aborts the reviewer launch. Fork PRs are
fetched via `refs/pull/<pr>/head` (`WorktreeManager::fetch_pr_and_provision`). When GitHub
is unavailable, provisioning falls back to the worker branch convention without SHA
verification.

#### Acceptance tests

Each invariant below requires both a positive and a negative test. Tests marked
**(restart-spanning)** must exercise daemon stop/restart across the boundary.

**Pre-review CI gate:**

1. `pre_review_checks_pending_do_not_spawn_reviewer` — pending/not-yet-reported
   checks leave the task `in-review`, with no reviewer run or provision attempt.

2. `pre_review_checks_failed_enter_rework_without_reviewer` — failed checks fire
   the normal rework path with check names and no reviewer run.

3. `pre_review_checks_ready_spawn_reviewer` — green checks and successful configured
   required jobs permit R1 provisioning.

4. `pre_review_checks_restart_safe` **(restart-spanning)** — stop while the
   background check wait is pending, restart, and assert the durable `in-review`
   task is polled again before any reviewer spawns.

5. `r2_rechecks_current_head` — R1 approval followed by a moved or newly non-green
   head does not provision R2 until that current head is green.

**Infrastructure-pending (merge-wait):**

1. `pending_checks_stay_in_merging` — checks return `TimedOut`, PR is `Mergeable`.
   Assert: task stays `merging`, no `VerdictChanges` event, no `AgentFailed` event,
   `rework_round` unchanged, no worker/reviewer spawned. Mailbox row unconsumed.
   Approval record preserved.

2. `pending_checks_resolve_on_retry` — checks return `TimedOut` then `Ready` on
   retry. Assert: task transitions to `done` via normal merge path. Approval record
   deleted after merge.

3. `pending_checks_retry_ceiling_triggers_rework` — checks return `TimedOut`
   `merge_wait_max_retries + 1` times. Assert: `MergeFailed` + `VerdictChanges`
   fired, `rework_round` incremented, worker gets rework turn.

4. `pending_checks_head_moved_during_wait` — checks return `TimedOut`, retry
   detects head SHA change. Assert: `MergeFailed` fired (stale approval),
   task enters InReview for fresh review. No rework budget consumed for the wait
   itself.

5. `pending_checks_conflict_during_wait` — checks return `TimedOut`, retry
   detects `Conflicting`. Assert: `MergeConflict` → Rework. This IS actionable
   and DOES consume rework budget.

6. `pending_checks_pr_merged_during_wait` — checks return `TimedOut`, retry
   detects `AlreadyMerged`. Assert: `PrFoundMerged` → Done.

7. `pending_checks_pr_closed_during_wait` — checks return `TimedOut`, retry
   detects `Closed`. Assert: `PrFoundClosed` → Failed.

**Restart-spanning:**

8. `restart_resumes_merge_wait` **(restart-spanning)** — daemon stops while in
   merge-wait. Restart finds approval record + task in `merging`. Assert: merge
   flow re-entered, checks re-polled, eventually merges when checks pass.

9. `restart_detects_stale_head` **(restart-spanning)** — daemon stops while in
   merge-wait. Before restart, head SHA changes (external push). Assert: restart
   detects stale approval, fires `MergeFailed`, does NOT merge.

**Actionable rework (existing behavior, preserved):**

10. `failed_checks_trigger_rework` — checks return `Failed { checks }`. Assert:
    `MergeFailed` + `VerdictChanges` fired, worker gets rework turn with check names,
    `rework_round` incremented.

11. `conflict_during_checks_triggers_rework` — checks return `TimedOut`, mergeability
    is `Conflicting`. Assert: `MergeConflict` → Rework, daemon-prepared base merge preserves
    the published PR head, and the worker resolves it without rebasing.

12. `retryable_merge_failure_triggers_rework` — merge attempt fails with
    `MergeFailureKind::Retryable`. Assert: one atomic `merging` → `rework` transition
    consumes the attempt marker and approvals while persisting actionable feedback; no
    intermediate `in-review` event is visible.

13. `rework_no_worker_spawns_remediation` — actionable rework fires but no live worker.
    Assert: remediation worker spawned on existing PR branch. If spawn fails,
    `AgentFailed` fires (task stays InReview, not stranded).

**Negative paths (must NOT happen):**

14. `merge_wait_does_not_consume_rework_budget` — `TimedOut` + `Mergeable` repeated
    N times (N < ceiling). Assert: `rework_round` == 0 throughout.

15. `merge_wait_does_not_allocate_agent` — same scenario. Assert: no worker or
    reviewer spawn events in daemon log.

16. `merge_wait_does_not_delete_approval` — same scenario. Assert: approval record
    present in DB after each retry cycle.

17. `drain_interrupted_merge_wait_preserves_state` — drain signal during checks wait.
    Assert: mailbox row unconsumed, task stays `merging`, approval record intact.
    (Existing test `drain_timeout_honored_during_merge_checks` covers the timing;
    this test covers state preservation.)

**No-CI paths (#181):**

18. `parse_checks_empty_rollup_is_no_checks_configured` — `statusCheckRollup: []`
    with `mergeStateStatus: BLOCKED`. Assert: `ChecksQueryResult::NoChecksConfigured`
    (not `AllPassed` or `Pending`). Unit test.

19. `required_jobs_absent_from_empty_rollup` — `required_jobs` configured but
    `statusCheckRollup` is `[]`. Assert: `NotReady`, not `AllSucceeded`. Unit test.

20. `parse_checks_no_rollup_field_is_pending` — `statusCheckRollup` absent from JSON.
    Assert: `ChecksQueryResult::Pending`. Unit test.

21. `parse_checks_non_array_rollup_is_pending` — `statusCheckRollup` is a string/null.
    Assert: `ChecksQueryResult::Pending`. Unit test.

22. Consecutive-polls guard — `GhMergeExecutor::wait_for_checks` requires 2+
    consecutive `NoChecksConfigured` before returning `Ready`. Protects against
    transient-empty-after-push (#3583). Verified by unit test structure; E2E
    coverage deferred (requires gh-shim, see #181 PR review discussion).

### Post-merge review interpretation and follow-up planning (#125)

Every successful merge kicks off a detached `serve::collector::run_collection` task
that classifies the finished PR into structured `review_findings` and an immutable
set of evidence-backed Follow-up Artifacts. The collector runs **after**
`MergeSucceeded` fires — the task is already `done` and the verdict is final — so
nothing it does can undo the merge or change the originating task or Task Graph.
Follow-up Artifacts may later produce separate future Managed Tasks through the
Planning Agent and daemon-owned materialization described in
`docs/2026-08-07-review-followup-planning-technical-spec.md`.

**Pipeline:**
1. **Deterministic input assembly** (Rust code, not the model): fetches PR
   metadata, submitted reviews (`pulls/{pr}/reviews`), inline review comments
   with reply threads (`pulls/{pr}/comments`), conversation comments
   (`issues/{pr}/comments`), commits, `gh pr checks` summary, and diff stat.
   Each payload is capped at 64 KB. Task context (author, reviewer, rework
   round, agent runs, verdicts) is joined in from the local DB.
   - **List endpoints paginate:** reviews, review comments, issue comments, and
     commits are fetched with `gh api --paginate --slurp` so multi-page
     collections return every record as a single JSON array — GitHub cannot
     silently truncate at page 1. Single-object endpoints (`pulls/{pr}`) skip
     both flags.
   - **Repo targeting via `GH_REPO` env:** `--repo owner/name` overrides
     (from `quorum review-interpret --repo` or the daemon's per-repo context)
     are threaded into `GH_REPO` on the spawned `gh` child. `gh api` does not
     accept the `-R` shorthand and would exit 1 with `unknown shorthand flag: R`
     if it were passed. `gh pr view` / `gh pr checks` accept `-R` and retain it
     (belt + braces alongside `GH_REPO`).
   - **Fetch failures are loud:** if any sub-fetch errors (gh missing, HTTP
     failure, unauthenticated), the collector records a `failed` run and does
     NOT call `replace_for_pr` — prior good analytics are preserved verbatim
     until a subsequent successful run replaces them.
2. **Bounded classifier turn** — a Haiku-class agent (`CLASSIFIER_MODEL` /
   `CLASSIFIER_EFFORT`) is spawned with an EMPTY tool allowlist (no Bash,
   Read, Write, Edit, gh — response-only). 3-minute wall-clock cap and hard
   256 KiB provider-stdout / 64 KiB response-text caps apply before output is
   normalized, retained, repaired, or salvaged; a cap violation is a loud
   failure. A strict response parse failure gets exactly one separately bounded
   repair turn using the same model and original prompt, plus the previous
   response and exact parser error. No model call runs while a DB transaction
   is open.
3. **Structured output** — response must be
   `{"findings":[...],"followup_artifacts":[...]}` with each
   finding carrying `kind` (blocking/suggestion), `author_pushback`,
   `pushback_accepted` (true/false/null), `addressed_status`
   (addressed/unaddressed/partial/unclear), and an `evidence` array of
   `{kind,id}` pointers to GitHub review/comment ids. Each artifact carries
   technical impact, scope relationship, concrete concern, non-blocking reason,
   affected behavior, desired outcome, verification expectations, and evidence.
   Prose-only or evidence-free findings/artifacts are rejected by contract. If
   the repair response is still malformed but its envelope and each retained
   element still pass strict parsing (including duplicate-field rejection), the
   collector validates findings and artifacts independently, retaining only
   valid entries. An artifact whose source finding was dropped is also dropped.
   A salvaged run with at least one valid finding is stored as `success` with a
   bounded error text listing dropped indices and reasons; excess array entries
   are summarized after the per-type cap. No valid finding remains a loud failed
   run. Evidence fields remain required and must point to fetched records in
   both the normal and salvage paths.
4. **Atomic idempotent write** — one transaction replaces analytics, inserts the
   PR's immutable artifact batch only when absent, and UPSERTs the successful
   `review_collection_runs` row. Re-interpretation may refresh analytics but
   never rewrites, duplicates, or resurrects an existing artifact batch.
5. **Loud failure surface** — any pipeline error (fetch, classifier timeout,
   classifier `is_error=true`, response unparseable after its repair and
   unsalvageable, DB write) records a
   `review_collection_runs` row with `status='failed'` + error text and logs
   an `errors` row (`source='review-collector'`). The task lifecycle is
   NEVER touched on failure.

**Boundary invariants:**
- The classifier cannot post to GitHub (no gh in allowed tools; empty tool list).
- The classifier cannot mutate DB rows other than through the collector's own
  post-parse writes.
- Collection is scoped to `pr_number`; concurrent collections of different PRs
  don't interfere.
- `collector_model` and `collector_version` are stamped on every row so future
  analyses can filter by generation and re-interpretation replaces atomically.
- Collection and follow-up planning never change the originating review verdict,
  merge, task, or graph state. Reviewers and Planning Agents never create tasks;
  only the daemon may apply a complete validated Follow-up Assessment.

**Follow-up assessment:** ordinary merged tasks become eligible after successful
interpretation. Eligibility requires daemon-owned `completion_provenance=merged`; a
manual close or legacy/unknown NULL provenance remains ineligible even when `done` retains
`refs.pr`. `MergeSucceeded`, externally observed `PrFoundMerged`, and authoritative
merge-recovery closure are the only merged-provenance writers; migration performs no
speculative backfill. Generated-child artifacts wait and are assessed together only
after the Task Graph completes, or after cancellation preserves a merged subset,
and every merged PR in the batch has successful interpretation. A fresh bounded
Planning Agent turn receives durable Planning Lineage, all active tasks, bounded
related completed work, current instructions, and a read-only repository view. It
must create, link, dismiss, or defer every artifact exactly once. There is no
semantic fingerprint table: grouping and comparison are planner judgments, and
ordinary task classification provides a second duplicate/readiness assessment.
The daemon applies all dispositions and task creations atomically; any failure
creates nothing. Detailed storage, retry, recovery, and evidence contracts are in
the focused technical specification.

**Retry surface:** `quorum review-interpret --pr N [--task-id N] [--repo owner/name]`
re-runs the same pipeline manually. It calls `serve::collector::run_collection`
directly — the manual CLI path and the automatic post-merge path share one
ingestion implementation. Used for retrying recorded failures
(`SELECT * FROM review_collection_runs WHERE status='failed'`).

**No historical backfill (#157):** the daemon does NOT scan terminal tasks at
startup to infer missing interpretation jobs. Jobs enter the durable queue only
via the `MergeSucceeded` enqueue path. Already-enqueued rows from prior merges
are drained normally by the tick loop; historical tasks without a queue row are
left untouched.

**Prospective-only performance boundary (#158):** `quorum perf` only reports on
tasks that reached terminal status after the analytics rollout. The boundary is a
unix timestamp stored durably in the `perf_watermark` table (single row, id=1),
seeded once during the v27 schema migration and never updated. Tasks with
`updated_at < watermark` are excluded from the default report. `quorum perf --all`
bypasses the watermark for historical analysis. The boundary survives daemon
restarts and binary upgrades (persisted in SQLite, read on every `perf` call).
Historical collector artifacts (collection runs, findings, errors) created by a
prior backfill are retained as audit data but do not affect the default report.

**Risk-flag performance cut (#277):** `quorum perf --by risk-flag` is a
read-only cut over the classifier-owned risk flags exposed by the facts report.
An included intent contributes once to every known flag it carries; an intent
without a valid flag set contributes once to `untagged`. The report has at most
eight rows (the seven closed classifier flags plus `untagged`) and does not
further split these rows by model or effort. Each row reports verified merged
and irrecoverable failed intent counts from the facts cohort.

`late_blocker_count` and `late_blocker_rate` use the facts report's covered
review-quality evidence. An intent counts once per flag when its durable,
complete collector evidence contains a blocking finding and its facts rework
count is at least 2; the rate denominator is the row's intent count. The report
renders both late-blocker fields as a dash if any intent in the row lacks that
evidence. It never changes lifecycle or routing state.

**Performance facts report (#249):** `quorum perf --facts --json [--all]` is a
versioned, read-only evidence surface. `--facts` requires `--json` and conflicts
with the aggregate-report cut `--by`; invalid combinations are usage errors
(exit 2). It uses the same prospective-by-default cohort as `perf`, and `--all`
bypasses the watermark for historical inclusion.

The JSON report has the stable top-level shape
`{facts_version, cohort, query_limits, counts, coverage, excluded_reasons, intents}`
with `facts_version: "perf-facts-v1"`. `cohort` declares the watermark and
whether the request is prospective-only; `query_limits` declares the bounded
intent and contributing-task limits; `counts`, `coverage`, and
`excluded_reasons` make selection and evidence completeness auditable. Each
`intents` entry represents one ordinary managed terminal implementation task,
with its identity, contributing task IDs, inclusion reason, evidence fields,
and per-field coverage flags. Uncollected evidence is represented explicitly as
JSON `null` with a false coverage flag, rather than fabricated values.
Each intent also carries its root task's normalized `risk_flags`; absent or
malformed flag metadata is represented as `['untagged']`, matching the
aggregate risk-flag cut.

This report only reads durable task evidence. It is not a QPS calculation,
score or leaderboard, budget/weight definition, or durable analytics snapshot;
it performs no writes and does not establish any of those future contracts.

**Aggregate performance projection (#303):** the non-`--facts` human table and
aggregate JSON are projections of the included intents in `perf-facts-v1`, not
an independent task query. Complexity uses the root classifier's covered
`cx_est` value (1–5), with `untagged` reserved for absent evidence. Model and
effort use the first durably attributed worker attempt; `pending/pending` means
there is no worker attempt, while an attempt with a missing execution value is
shown as `unreported`. Reviewer cuts likewise use the first attributed reviewer
attempt. Consequently, each single-valued cut totals to the facts report's
included intent count; the multi-valued risk cut may count an intent once per
flag by design.

The table labels its token column `EFF_TOKENS` and sums the facts report's
`provisional_effective_token_total`. A dash means at least one intent in the row
lacks complete token coverage. The rework, wall-time, and reviewer metrics also
render a dash rather than a numeric zero when their facts evidence is
incomplete. Effective tokens are not a provider bill or USD estimate. The legacy
approval-rate, average-blocker, and journal-cost columns are omitted: the first
two were not backed by complete facts evidence and the journal cost was not
durable provider-reported cost. `perf-facts-v1` itself is unchanged.

## Coding runners: Claude, Codex, Grok Build, and External

**Date:** 2026-07-24 (provider-neutral launch and recovery state 2026-08-05)
**Status:** Approved design; Claude and Codex managed lifecycle active; Grok Build
is enabled for managed workers only. Planner and reviewer roles remain gated.

### Decision and boundary

Quorum supports exactly three built-in coding-CLI adapters in this design, plus one
data-declared fourth runner:

- `claude` preserves the existing persistent Claude Code stream-json behavior.
- `codex` uses the stable non-interactive Codex CLI JSONL interface.
- `grok` uses the official Grok Build CLI's native headless `streaming-json`
  interface for managed workers only. Planner and reviewer roles remain gated.
- `external` (2026-11-20) drives any headless CLI described by the `[external_runner]`
  serve config table: one fixed adapter in Quorum's code, parameterized by a validated
  declaration — there is no provider trait and no plugin loading, and at most one
  declaration per daemon. Unlike Grok, the external runner is not limited to workers:
  worker, reviewer, planner, classifier, arbiter, and collector roles may all route to
  it, with access level and blocked-outcome handling set by role (doctor stays
  non-external). Full contract:
  `docs/2026-11-20-external-cli-runner-technical-spec.md`.

This is a closed Rust enum, not a public provider trait or plugin API:

```rust
enum AgentKind {
    Claude,
    Codex,
    Grok,
    External,
}
```

The runner boundary exists only to keep coding-CLI process details out of the Git/PR
lifecycle. Supporting a protocol family beyond these four requires an explicit code,
test, configuration, and design change; fitting another CLI into the external
adapter's single declared protocol needs only configuration.

#### Runner identity

For `claude`, `codex`, and `grok`, the runner is still derived from the model string
(`AgentKind::for_model`) and checked against the routed profile's declared `runner` at
every launch entry point — a mismatch is refused. `external` is never derived this way:
the runner comes from the routed profile's `runner = "external"`, the model string
passes through verbatim to the CLI without a cross-check, and `LaunchRequest` carries
the routed `runner: AgentKind` explicitly, so every `RunnerProc` entry point dispatches
on it instead of re-deriving it from the model.

The daemon gives each managed run exactly one task and role, an isolated worktree and
branch, a run-scoped `QUORUM_RUN_ID`, model and effort selection, role instructions,
and the environment required to invoke `git`, `gh`, and `quorum`.

A runner may start or continue one coding turn, deliver a prompt, expose observable
assistant text and tool activity, report authoritative terminal success or failure,
return available usage, and be killed and reaped as a process group. A runner may not
select work, change lifecycle state directly, formally approve or merge, mark a task
done, or redefine review policy.

#### Managed-run environment

One policy, `runner::ManagedRunEnv`, is created per spawned provider process and is held
by its process wrapper for the child's lifetime. Every spawn path (Claude, Codex, Grok and
external) calls `ManagedRunEnv::apply` after the spec environment and every
provider-specific edit, including Grok's managed `HOME`/`XDG_CONFIG_HOME` remap. Nothing
changes the environment after that call except the process-tree marker. The policy does three things:

- It removes ambient GitHub, Quorum-home and operator authority
  (`MANAGED_RUN_REMOVED_ENV`).
- It sets `GH_CONFIG_DIR` to a fresh, empty, owner-only (0700) directory, so an ambient
  `gh` login is unusable.
- It sets `GIT_CONFIG_GLOBAL` to a run-private, owner-only copy of the daemon's effective
  global git config: a 0600 file inside a 0700 tempdir. A `git config --global` write from
  the agent changes only that copy and never the host file. Git reads `GIT_CONFIG_GLOBAL`
  ahead of `HOME`, so a provider `HOME` remap does not bypass the copy.

The copy is seeded at spawn, using git's own global lookup in the daemon environment. If
`GIT_CONFIG_GLOBAL` is set, only that file is read. Otherwise git reads
`$XDG_CONFIG_HOME/git/config` (or `~/.config/git/config`) and then `~/.gitconfig`, and
the copy contains both in that order because git loads both. Identity, `credential.helper`
and every other setting are copied verbatim, so host credential helpers keep working. Some
include directives depend on the file's location or on `HOME`, and these are rewritten to
absolute paths so the copy resolves them exactly as the original did:

- relative and `~/` values of `include.path` and `includeIf.*.path`;
- `./` and `~/` patterns in `includeIf "gitdir[/i]:…"` conditions.

Without this rewrite, an include such as `path = .gitconfig.local` would resolve inside the
run tempdir and would be skipped silently. A missing host file contributes nothing, and
having no source at all produces an empty run file. An unreadable or malformed host file
fails the spawn loudly; the run never falls back to the host file. Both private locations
are removed when the `ManagedRunEnv` drops at run cleanup. External runner specs may not
map either `GH_CONFIG_DIR` or `GIT_CONFIG_GLOBAL`.

### Internal run contract

Role orchestration starts a turn with the smallest provider-neutral request consumed by
the runner boundary:

```rust
enum LaunchMode {
    Normal,
    Restricted,
}

struct LaunchRequest<'a> {
    model: &'a str,
    effort: &'a str,
    worktree: &'a Path,
    prompt: &'a str,
    environment: &'a [(String, String)],
    mode: LaunchMode,
    continuation_id: Option<&'a str>,
}

enum AgentEvent {
    SessionStarted { id: String },
    AssistantText { text: String },
    Activity { kind: ActivityKind, summary: String },
    TurnCompleted { usage: Option<TokenUsage> },
    TurnFailed { message: String },
}
```

Before an authoritative managed-agent outcome, the runner boundary may also
attach one closed, provider-neutral failure disposition to proved startup or
early-exit evidence:

```rust
enum FailureDisposition {
    ProviderUnavailable, // authentication, account credit/quota, provider outage
    ProfileUnavailable,  // selected model/profile only
    RetryableSameRoute,  // transport/startup interruption
    NonFailover,         // execution/protocol boundary
    Unclassified,        // insufficient/internal evidence; fail safe
}
```

Provider adapters own any structured-code or bounded provider-specific message
classification. Unknown text remains `Unclassified`; conflicting evidence also
fails closed. Evidence is scoped to one managed turn even when Claude reuses a
persistent child: beginning a rework or re-review turn clears the prior turn's
success and failure observations. Once process exit is observed, the daemon
performs a bounded stdout drain and stderr-reader join before snapshotting the
disposition; failure to finalize either stream remains `Unclassified`. A terminal
provider success, managed completion/submission,
agent-reported failed/blocked/needs-info outcome, or review verdict prevents the
taxonomy from being applied. The disposition is evidence only at this stage: it
does not select a route, replace an assignment, consume an allocation, or change
lifecycle/recovery accounting.

The boundary resolves `model` through the closed `AgentKind` enum and explicitly
dispatches to one built-in adapter. It does not accept a caller-selected kind/model pair,
fall back between adapters, or expose a provider trait. Installed executable and existing
provider settings (`bare`/tool allowlist for Claude, sandbox for Codex, and the closed
Grok permission/sandbox profile) are adapter configuration, not part of turn identity.
`agent.rs`, `codex_agent.rs`, and `grok_agent.rs` alone translate the neutral request
into provider command specs, apply environment and execution mode, feed or embed the
initial prompt, and parse raw protocol lines. Restricted mode remains an explicit adapter
behavior: Claude uses `--setting-sources ""` to fully unload user/project settings, hooks,
and plugins (with the repo CLAUDE.md injected explicitly via
`--append-system-prompt-file` when present, and the planner's inline MCP server serving
normally), Codex uses its pinned read-only invocation without the normal sandbox bypass,
and Grok uses native `read-only` plus `dontAsk` with a reduced turn ceiling.

Do not mirror any CLI's complete schema. Preserve each raw JSON line in
`stream.jsonl`, parse only fields Quorum consumes, render a compact normalized
transcript, and ignore unknown events without advancing lifecycle state.

Task refs and dormant journal rows persist an opaque **runner continuation ID**. The journal's
`session_id` remains the daemon session identity; a dormant row uses the provider-tagged
`provider` and `continuation_id` fields so restart never infers one from the other:

- Claude receives a Quorum-generated UUID before spawn.
- Codex issues a thread ID in `thread.started`; Quorum persists it before relying on
  continuation.
- Grok issues a session ID in terminal `end`; Quorum emits and persists that identity
  immediately before terminal success and passes it back only through exact `--resume`.

Missing required continuation identity is an abnormal startup failure. Assistant
prose is never task completion.

A delivered turn-oriented worker remains a dormant logical slot while review is
in flight. If review requests rework, the daemon first atomically installs a new
task lease for that same agent, then revalidates the persisted continuation,
model/effort, worktree, PR, journal, prior run, and capability before launching
the next exact provider turn. Each resumed process receives a fresh agent-run row
and run capability; the completed turn's identities are retired. Codex resumes
only with `codex exec resume`. A missing or mismatched continuation never falls
back to a new thread, and launch failure stores the unchanged pending turn in the
existing durable provider-retry state before the slot is torn down.

Task refs persist runner recovery state as provider-tagged JSON objects. New writes use
`runner_continuation` (or the role-scoped `runner_reviewer_r1_continuation` /
`runner_reviewer_r2_continuation`), `runner_provider_block`, and `runner_retry`.
Continuation IDs are opaque. A retry records its provider, exact model and effort, raw
pending prompt, turn kind, optional continuation ID, and whether an operator requested
the retry. The block reason remains distinct from that pending-turn identity. A
provider/model mismatch, absent required continuation, or partial retry fails closed;
it never falls through to the generic initial prompt.

These refs are additive metadata, so no SQLite schema migration or backfill is required.
Readers continue accepting historical `codex_thread_id`, Codex reviewer thread keys,
and `codex_retry_*` / `codex_provider_*` records. Neutral records, when present, are
authoritative and must match the selected runner; historical assignments and evidence
are never rewritten merely to adopt the neutral representation.
Task creator APIs reject neutral `runner_*` and legacy `codex_*` provider-state refs;
creator and assignee metadata replacement also preserves existing refs in those namespaces.
Only the daemon-authoritative refs path may mutate or clear runner state. Managed dispatch
independently rejects any runner in an ineligible role recovered from durable state, so stale or
forged metadata cannot enable a planner, reviewer, classifier, or collector role.

### Claude behavior remains stable

The Claude runner preserves the production contract: one persistent child,
bidirectional stream-json, Quorum-generated session UUID, stdin-fed later turns,
`dontAsk`, Claude-only `allowedTools`, optional Claude-only `bare`, and terminal
`result` events with tokens and optional cumulative USD cost.

Existing Claude command construction, event semantics, defaults, prompts, real-CLI
contract tests, and recovery behavior must remain unchanged during extraction.
Claude-only capabilities stay isolated and receive no Codex emulation:

- `--allowedTools`;
- `--bare`;
- PostToolUse activity hooks;
- Claude-native Skill invocation;
- stream-provided cumulative USD cost.

### Reliable Codex surface

Use only `codex exec`. Do not use the experimental app server, experimental exec
server, TypeScript SDK, internal rollout files, or ephemeral mode.

First turn, conceptually:

```text
codex exec --json --ask-for-approval never --sandbox <mode>
  --cd <worktree> --model <model>
  -c model_reasoning_effort=<effort> -
```

Continuation, conceptually:

```text
codex exec resume <thread-id> --json --ask-for-approval never
  --sandbox <mode> --model <model>
  -c model_reasoning_effort=<effort> -
```

Exact flag placement is an executable contract pinned by tests against the installed
real CLI without spending model tokens.

Codex is turn-oriented: one process runs one turn and exits; a later process resumes
the returned thread ID. Quorum must not force Codex into Claude's persistent-stdin
model.

Consumed events:

| Codex event | Normalized meaning |
|---|---|
| `thread.started` | `SessionStarted` with opaque thread ID |
| completed `agent_message` item | `AssistantText` |
| command, file-change, or MCP item activity | `Activity` |
| `turn.completed` | terminal success plus available usage |
| `turn.failed` | terminal failure |
| top-level fatal `error` | terminal failure unless a later success is permitted by the pinned CLI contract |

An item-level error is observable activity, not independently authoritative failure:
Codex has emitted non-fatal item errors followed by `turn.completed` and exit 0.

Codex success requires both `turn.completed` and successful process exit. Failure
includes `turn.failed`, fatal top-level error, non-zero exit without authoritative
completion, EOF before a terminal event, missing thread identity, or idle/wall-clock
timeout.

Process termination is a runner fact, not an independent task-lifecycle event. Before
an exited managed process may produce `AgentFailed`, the daemon uses one immediate
transaction to classify the task phase, current owner, and matching mailbox outcome.
This contract covers initial workers, remediation workers, R1, and R2. Worker ownership
uses the same authority as submission: current task assignee or an active daemon-issued
task-scoped worker capability (including replacement/remediation workers whose preserved
`author` names the original branch author). Reviewer ownership requires the task to
remain `in-review` with that reviewer attached:

- a pending submission or verdict retains the slot until the mailbox row is consumed;
- a consumed submission/verdict after the phase advances is completed cleanup-only;
- transferred ownership or an already-advanced task makes a stale process exit
  cleanup-only;
- only a run that still owns its phase without a current submission/verdict produces
  `AgentFailed` (or, for a blocked turn-oriented worker, durable provider-block recovery).

Consumed mailbox history is not sufficient while the same sticky run owns a later
round: an old initial submission cannot excuse a missing rework push, and an old R1/R2
verdict cannot excuse a missing verdict after re-review. Exit status and provider stderr
are retained as diagnostics, never lifecycle authority. The daemon classifies before
using failure language or alerts. Cleanup records `completed` for a recorded outcome,
`ownership_transferred` for a stale run, `crashed` only for a genuine owner-without-
outcome failure, and `provider_blocked` only after durable runner retry state is stored.

This classification is intentionally independent of observation order. In particular,
`submit → in-review → exit`, `submit → exit → in-review`, and
`exit → late submission recovery` must converge on one lifecycle transition and one
reviewer spawn. An initial worker's null-PR submission is a durable pending outcome
because the daemon, not the worker, resolves or creates its PR; the same convergence
applies to R1/R2 verdicts and remediation submissions. Cleanup
must not emit a second `AgentFailed`, duplicate `task_in_review`/`task_rework`, release
the new owner's lease, or classify exit status 0 as a crash merely because the
turn-oriented provider process ended.

### Official Grok Build transport

The Grok adapter uses only the official CLI's one-shot, read-only stdout protocol. It
does not use the ACP server, internal session files, executable-name inference, or an
emulation of Claude `allowedTools`/`bare`/hooks or Codex flags.

First turn, conceptually:

```text
grok -p <prompt> --output-format streaming-json --model <grok-4.5|grok-4.6|grok-4.7>
  --reasoning-effort <low|medium|high>
  --permission-mode bypassPermissions --sandbox <off|workspace>
  --max-turns <1..256> --verbatim
```

Continuation, conceptually:

```text
grok --resume <session-id> -p <prompt> --output-format streaming-json
  --model <grok-4.5|grok-4.6|grok-4.7> --reasoning-effort <low|medium|high>
  --permission-mode bypassPermissions --sandbox <off|workspace>
  --max-turns <1..256> --verbatim
```

Exact argument order is pinned in fixtures and exercised against the installed binary.
Restricted launches are fresh turns using `read-only`, `dontAsk`, and at most eight
turns; restricted continuation is rejected. Normal configuration accepts only the
verified model, effort vocabulary, permission mode, sandbox profiles, and bounded turn
range. Unknown values and unverified safety combinations fail before spawn.

Managed MCP launches remap `HOME` to a private configuration directory so operator MCP
configuration cannot enter the run. Their Rustup, Cargo, and Docker config locations are
pinned to the requested or operator-home locations before that remap; Docker needs this
exception to discover its installed CLI plugins without exposing the rest of the operator
home.

Consumed events:

| Grok `streaming-json` event | Normalized meaning |
|---|---|
| non-empty `text.data` | `AssistantText` |
| `tool_call` | compact `Activity` using `toolName`/`rawInput` |
| `end` with non-empty `sessionId` | continuation identity, then terminal success with complete usage/cost when available |
| `end` without a session ID | terminal failure |
| `error` | terminal failure with complete usage/cost when available |
| all other, unknown, or malformed lines | preserved raw and lifecycle-inert |

Every complete valid-UTF-8 stdout line at or below the one-MiB line bound is returned
byte-for-byte apart from the line terminator and written through the existing raw JSONL
path. An oversized line becomes an explicit truncation record. Invalid UTF-8 becomes an
explicit `provider.stdout_invalid_utf8` record that carries only byte counts/offsets and
is lifecycle-inert; bytes are never repaired into provider JSON. Stdout retained during
teardown, stderr lines, and bytes within an individual stderr line are separately bounded.
The process runs in its own process group. The adapter retains that group ID independently
of the leader's reap state, so teardown kills descendants holding inherited pipes before it
drains bounded output and reaps the child.

An `end` event is the protocol's success marker, but managed worker success additionally
requires exit status zero. `error`, non-zero exit,
EOF without `end`, missing session identity, timeout, and forced termination are failure
paths; the adapter never fabricates a terminal event from EOF or exit alone. Grok emits
the session identity late, so no continuation may be relied on before `end`.

#### Grok discovery record

**Verified facts (2026-08-26):**

- The installed official executable resolved to `~/.grok/bin/grok` and reported
  `grok 1.0.5 (5115b46bc909)`. Its help exposes `-p`/`--single`,
  `--output-format streaming-json`, `--resume`, `--model`,
  `--reasoning-effort`, `--permission-mode`, `--sandbox`, and `--max-turns`.
- The installed catalog exposes `grok-4.7` (default), `grok-4.6`, and `grok-4.5`; its supported
  effort choices were `low`, `medium`, and `high` (`high` default). The adapter
  therefore treats both vocabularies as closed rather than forwarding future strings
  optimistically.
- Native `streaming-json` is newline-delimited, type-tagged JSON. Official source and
  documentation define `thought`, `text`, `tool_call`, `tool_call_update`, `usage`,
  lifecycle/activity events, terminal `end`, and `error`. The successful `end` line is
  last and carries `sessionId` and `requestId`.
- Official usage fields distinguish uncached input, cache-read input, cache-creation
  input, and output tokens. The adapter reports total input as the sum of all three input
  buckets. `usage_is_incomplete` means the aggregate is not authoritative.
- `total_cost_usd` is emitted only when server cost is complete. Its absence means
  unknown, never zero. `cost_is_partial` or `usage_is_incomplete` suppresses normalized
  USD cost; Quorum does not derive prices or sum incomplete per-model rows.
- The CLI stores interactive/device authentication itself and supports `XAI_API_KEY`.
  Official precedence is model-specific configured key/environment key, then cached
  interactive/OAuth credentials, then the `XAI_API_KEY` fallback. Quorum inherits the
  CLI environment and credential state and neither stores nor prints credential values.
- Native permission modes include `default`, `acceptEdits`, `auto`, `dontAsk`,
  `bypassPermissions`, and `plan`. Native sandbox profiles include `off`, `workspace`,
  `devbox`, `read-only`, and `strict`; resumed sessions reject a changed sandbox. Quorum
  enables only the combinations above because the others have not passed lifecycle
  canaries.
- Isolated-home real-binary probes produced a structured `error` for missing/invalid
  authentication, rejected an invalid permission value during argument parsing, and
  entered the headless protocol with the pinned initial and resume placement without a
  successful model call. Some authentication failures did not promptly terminate after
  emitting the error, so bounded group kill/reap is part of the transport contract.

**Verified facts (2026-09-28):**

- `~/.grok/bin/grok` reported `grok 1.0.40 (eb1a2256660d) [stable]`. A successful
  normal-mode worker invocation using the adapter's argument shape ended with a
  `streaming-json` `end` event whose `stopReason` was `end_turn` (with `sessionId`,
  `requestId`, usage, `num_turns`, and `total_cost_usd`). The adapter accepts this exact
  snake_case spelling alongside the older `EndTurn` spelling; other terminal reasons
  remain failures.

**Hypotheses and deliberately unverified behavior:**

- Grok has not passed attended real-CLI worker, remediation, R1, R2, restart, shutdown,
  mailbox, or cost-limit canaries. Unit/contract coverage enables worker routing only;
  production use remains gated on those canaries, and planner/reviewer roles remain disabled.
- Catalog additions, new reasoning efforts, `devbox`/`strict`/custom sandboxes, and
  permission modes other than the pinned profiles may become usable later, but are not
  accepted based on help text alone.
- Device login, cached interactive login, API-key success, and billable successful
  continuation were not executed in the zero-token transport probes. The adapter relies
  on the official CLI for those flows and makes no broader authentication or USD
  accounting claim.

### Capabilities and safety limits

Capabilities are fixed internal facts, not a negotiation framework:

| Capability | Claude | Codex | Grok Build |
|---|---:|---:|---:|
| resumable continuation | yes | yes | yes (workers only) |
| JSON event stream | yes | yes | yes |
| token usage | yes | yes | when complete |
| authoritative stream-provided USD cost | yes | no | no (not managed) |
| Quorum-managed CLI tool allowlist | yes | no | no |
| provider-native review skill | optional | not required | not enabled |

Never fabricate missing telemetry. Token, wall-clock, task-wall, and idle limits
continue when their data is observable. Codex does not expose reliable ChatGPT
subscription USD cost per turn. Grok workers use token and wall-clock bounds; no USD
pricing or cost accounting is enabled. If a Codex daemon is configured with a USD safety
limit, startup fails loudly rather than ignoring it or failing every completed turn.

Use the minimum Codex sandbox proven by the full lifecycle canary. Begin validation
with `danger-full-access` because runs use git, GitHub CLI, Quorum, repository hooks,
builds, and managed worktree paths. Use `workspace-write` plus explicit writable paths
only if worker, review, rework, and merge-signaling canaries pass without exceptions.
Approval policy is always `never`; no human exists inside a managed run.

### Worker work preservation (recover refs)

Workers commit but never push, so a daemon teardown that discards a worker worktree or
deletes its branch would destroy uncommitted edits and committed-but-unpushed commits.
Every such teardown (slot cleanup for every end reason, refused/failed launch cleanup,
remediation spawn failure, startup worktree GC, and decomposition cleanup `remove_exact`)
first pins committed work that would be lost into
`refs/quorum-recover/t<task_id>/<unix_millis>/<agent>/<reason>`, then *retires* the
worktree directory instead of removing it: the directory is renamed (no-replace) to
`<worktree_base>/.retired/<name>-<unix_millis>`, and `git worktree prune` in `repo_dir`
drops its registration. A registration that survives the prune (for example a locked
worktree) fails the teardown loudly; the directory stays retired. The `.retired/` root must
be a real directory (never a symlink) and is never a GC candidate. The namespace is outside
`refs/heads/`, so branch deletion, branch sweeps, and default pushes never touch it, and it
never collides with operator-made `recover/*` branches. Uncommitted state (tracked edits,
deletions, untracked files) is never snapshotted: running `git add` in a worker-writable
checkout would run the filters and attribute drivers planted there. It stays on disk in the
retired directory for a bounded time only: `serve` sweeps `.retired/` every 5 minutes on a
detached single-flight thread, deleting entries retired at least 1 hour ago (linked mode)
with the no-follow `untrusted_fs::remove_tree`, and with zero retention while the resource
monitor reports the worktree filesystem CRITICAL. Clone mode keeps its 7-day
`superseded_workspace_retention_secs` default, now also applied periodically. Both modes now retire
to `-<unix_millis>` (linked adds `-<n>` on a collision); the sweep also reads the
`-<unix_seconds>` suffix earlier clone-mode builds wrote, runs no git,
touches nothing outside `.retired/`, and leaves and logs an entry without a retirement time.
Committed work is pinned as-is only when no other ref (excluding the
deleted branch and the worker-writable recover namespace) reaches it. A worktree with
nothing unique creates no ref. Creation is a create-only `update-ref` CAS, under the
worktree-manager lock, ordered write ref → record `recover_refs` row → retire: if recording
fails nothing is retired. Racing teardowns of one worktree create one ref, and a daemon that
dies before retiring leaves the worktree in place. Snapshot refs of uncommitted state
recorded by earlier daemons (a recorded snapshot parent) remain resumable as described
below. Retired directories are not yet swept.

Trust: workers share the repository's ref store and can write any ref, so a recover ref is
never authority by name. Every ref the daemon creates is recorded in `recover_refs`
(schema v81: refname, SHA, task, kind, snapshot parent, tracked-only, agent, reason).
Resume uses only the newest recorded row for the task and re-verifies that the ref still
names the recorded SHA and, for a snapshot, that it is a single-parent `quorum-daemon`
commit on the recorded parent; anything else fails loudly and is not applied. Unrecorded
refs in a task's bucket are logged and ignored, never count as preserving a worker's
commits, and are not retention candidates. Task attribution comes only from
daemon-controlled provisioning records: the slot for teardown paths, the durable cleanup
intent for `remove_exact`, and for startup GC and a leftover checkout found when the next
worker is provisioned, a recorded allocation (`task_branches`, or the daemon-written worker
journal for run-unique remediation checkouts) whose worktree path AND branch both equal the
checkout's registered path and branch. Directory and branch names alone are
worker-forgeable and never attribute. Anything else goes to the
`unattributed` bucket (bounded, never resumed).

Fail-safe: if pinning fails, nothing is retired or deleted, and an `errors` row
(`source=worktree_recover`) plus at most one live owner alert per (task, subject) are
written. A kept registered checkout is retried by the next provisioning of the same task
(which owns the task after its atomic claim and so preserves and releases a leftover
registered checkout at its worktree path first) or by startup GC. An *unregistered*
directory at that path, left when a teardown's worktree removal failed midway, holds no git
state to pin. Startup GC leaves it. The next provisioning of the task removes it and logs the removal, then provisions
and resumes from the recover ref as usual. Removal is refused, which fails provisioning loudly,
unless the path is a real directory directly under `worktree_base`, is not a registered worktree,
is named by no journal row, and holds no `.git` directory or `.git` file whose gitdir still
exists. A provisioning failure parks after the strike threshold with reason
`provisioning failed N time(s) before agent start: <classified cause>`, not as an agent death.

Resume: when the daemon provisions the next worker for the task, the newest trusted recover
ref seeds it if it descends from the provisioning start: the kept task branch tip
(fast-forward only) or, if the branch was deleted, the allocation's provenance base; for
continuation and remediation checkouts, the verified PR head (before base integration).
Worker commits resume as commits. A snapshot's uncommitted state is restored as
uncommitted, unstaged working-tree changes (`cherry-pick --no-commit` then `reset`, after a
clean base integration), so no daemon commit lands on the branch or in the PR. If it does
not apply, the worktree is reset (`reset --hard`, plus `clean` of only the snapshot's added
paths) and verified clean before the worker launches; if it cannot be proven clean,
provisioning fails loudly. The snapshot stays in its ref. The daemon then writes a bounded
`daemon` task note naming the ref, the prior run's agent, the teardown reason, and the
restored new (untracked) paths (bounded list) so the next worker reviews them before
committing. A ref that no longer applies is left in place and noted once (deduplicated by
body); a ref already contained in the start is ignored. A task whose allocation row is gone
(a publication-reset retry, which means "start clean") never resumes an older snapshot; it
is noted and kept. Only the newest trusted ref is considered. Retention keeps the newest
`RECOVER_REFS_PER_TASK` (2) recorded refs per task, and the periodic publication-ref
housekeeping cadence retires all recover refs and rows of `done`/`cancelled` tasks once
they have been terminal for a 7-day grace period (bounded per pass), so an owner can still
recover work after a cancel. No ref outside the namespace is ever deleted by this mechanism.
Reviewer and branch-sync worktrees are out of scope: reviewers author no code and kept
sync merges are already preserved.

### Prompt composition

Prompts are the common Git delivery contract plus a worker/R1/R2 role contract plus a
small runner note. Complete task and verdict contracts remain inline; provider skills
are supplemental methodology, never lifecycle dependencies.

Workers must work only on the assigned task, branch, and worktree; implement, verify,
and commit the outcome; signal through `quorum submit`; and never push, open or update
a PR, merge, or mark the task done. The daemon publishes the exact committed SHA with
an explicit refspec. For an existing same-repository PR it durably copies the
spawn-time PR head into the publication intent, resolves the live authoritative target,
and pushes only when the live head still equals that immutable baseline. A live head
already equal to the exact source is the idempotent post-push crash case; any third SHA
parks instead of being adopted as a new lease expectation. The push uses
`--force-with-lease=<head-ref>:<spawn-head>` and rejects any stale, fork, unavailable,
lease-rejected, or post-push SHA mismatch; only after verification may it transition
lifecycle. All publication-owned GitHub subprocesses have kill-and-reap timeouts and
fixed stdout/stderr byte limits so a hung or continuously verbose CLI cannot pin the
daemon tick, shutdown, or memory; exceeding either limit kills and reaps the child. For
an initial delivery it verifies
the new daemon branch under a zero/nonexistent lease, creates the PR, and verifies the PR
binds that exact branch/SHA. Publication intent and the `intent → pushed → pr_created →
verified` stages are durable task metadata. Startup recovery reuses an identical remote
branch and a single existing PR, then folds the exact mailbox row only after verification.
For an ordinary crash replay, the publisher takes the intent's immutable source SHA and
uses that object in the refspec; a later mutable worktree `HEAD` cannot change what is
published. Before persisting the intent, the daemon pins that SHA under a task-scoped
local Git ref, so parking may safely remove the failed run's worktree and run-local branch.
An explicit retry of a parked rework publication is a new delivery round, not an ordinary
crash replay. Its spawn accepts only the recorded remote baseline or a live head already
equal to the exact pinned source (the post-push verification-failure state); every third
SHA parks. In the already-published case, one SQLite transaction advances both the
persisted PR target and the publication intent's expected remote SHA to that exact source
before provisioning. The replacement worktree starts from the accepted live head and
integrates the current base. On completion, the daemon pins the replacement `HEAD` before
overwriting the intent's source, preserving the advanced PR/head authority; a crash before
intent persistence can only leave a harmless newer pin that reconciliation restores to
the still-durable source. Successful existing-PR worker lifecycle transitions guard that
the persisted PR target still equals the intent's prior lease baseline or already equals
the exact published source, then rotate that target to the exact source and retire the
intent in the same SQLite transaction as the lifecycle event, including the late-mailbox
fold. This makes the newly published source the next remediation round's lease baseline
while preserving idempotent post-push crash replay. The reachability pin is removed
afterward with an exact-SHA guard. Startup and bounded periodic reconciliation
walk minimal task-id/SHA projections in fixed cursor batches, restore missing or
mismatched intent pins, and exact-SHA-delete no-intent or terminal-task pins without
scanning the full task history or Git ref namespace in one pass. A retry from `pr_created`
repeats the same authoritative
branch/SHA/base validation before any push. Initial PR reconciliation
also requires the PR base to equal the task's immutable target branch, falling back to the
configured base only for a legacy targetless task. Rejected or ambiguous
publication parks the task; persisted PR target data is never authority for a publish
retry. This is protocol ownership plus a best-effort worktree `pushurl` lockout. A local
permissive run sharing the operator's OS identity still does not claim physical credential
isolation: an agent that can reach the operator's independent GitHub credential may bypass local
Git configuration. The isolated-runtime profile enforces the separate credential boundary by
giving the runner no GitHub token, authenticated CLI configuration, SSH agent, credential helper,
or credentialed Repository Service endpoint; only the daemon/broker performs remote writes.

Reviewers must inspect the full diff and relevant surrounding behavior, follow
repository instructions, classify BLOCKING and advisory findings, put authoritative
findings on the PR, submit a matching verdict, and never formally approve, merge, or
review their own delivery.

Claude may invoke its built-in review skill. Codex follows `AGENTS.md` and available
Codex skills, but Quorum does not require a particular built-in skill. Shared prompts
say "repository instructions" instead of `CLAUDE.md`.

### Configuration and model routing

Model routing is a repository-wide hard cutover. Every executable choice is defined once as
a stable model profile containing an exact provider model, supported runner, and effort.
Every required role then names a routing pool. Pool entries use positive integer percentages
that total exactly 100; fixed `agent`, `provider`, `model`, `effort`, `worker_model`,
`review_model`, `classifier_model`, and `collector_model` selection is not accepted.

The same repository serve file configures observational host-resource diagnostics:

```toml
resource_poll_secs = 30             # 5..=3600
disk_warn_free_gib = 80
disk_critical_free_gib = 40         # positive and less than warning
memory_warn_available_pct = 15      # 1..=100
memory_critical_available_pct = 8   # positive and less than warning
```

The daemon samples on this cadence outside database transactions and logs only severity
transitions (including recovery). Sampling failures are fail-open and rate-limited. These
settings have no admission-control or lifecycle authority.

```toml
[model_profiles.terra]
runner = "codex"
model = "gpt-5.6-terra"
effort = "high"

[model_profiles.opus]
runner = "claude"
model = "claude-opus-5-5"
effort = "high"

[routing.classifier]
terra = 80
opus = 20
[routing.planner]
opus = 100
[routing.arbiter]
opus = 100
[routing.collector]
terra = 100
[routing.worker.1]
terra = 100
[routing.worker.2]
terra = 100
[routing.worker.3]
terra = 80
opus = 20
[routing.worker.4]
opus = 100
[routing.worker.5]
opus = 100
[routing.reviewer.1]
terra = 100
[routing.reviewer.2]
terra = 100
[routing.reviewer.3]
terra = 80
opus = 20
[routing.reviewer.4]
opus = 100
[routing.reviewer.5]
opus = 100
```

Grok worker adapter configuration:

```toml
[grok]
sandbox = "off"                    # off | workspace (default: off)
permission_mode = "bypassPermissions"
max_turns = 256                     # 1..=256
```

`sandbox = "off"` is the production-capable default. Quorum provisions every managed
worker as a linked Git worktree, so the worker must be able to write the linked
worktree's `.git/index.lock` and the common-dir `FETCH_HEAD`, run repository hooks and
preflight, and invoke the scoped daemon completion endpoint. The attended task #53
canary (2026-08-19) attempted the previous `workspace` default against the linked-worktree
layout: the worker completed the requested README edit but its `git add`/`git commit`
could not create the linked-worktree `index.lock`, preflight's `git fetch` could not
write the common-dir `FETCH_HEAD`, and the generated `quorum_managed_workspace` profile
granted only the Grok state root. The default is therefore `off`. Operators may still
explicitly set `sandbox = "workspace"` to exercise the existing managed workspace
profile for transport experiments; the profile, its extension of the native `workspace`
sandbox, and the Grok state-root read/write grant are preserved for that opt-in path.
Broader Grok lifecycle validation (remediation, R1, R2, restart, shutdown, mailbox, and
cost-limit canaries) remains outstanding as recorded below.

`grok-4.5`, `grok-4.6`, and `grok-4.7` may be selected only by worker routing pools. Planner,
arbiter, reviewer, classifier, and collector Grok selections are rejected at startup. The
`[routing.arbiter]` pool selects the plan-review Arbiter and defaults to the planner pool
when omitted, so an existing configuration without it keeps working. The `[grok]`
section pins the adapter safety profile for those managed worker launches.

Never infer runner kind from the executable filename. Existing top-level
`no_bare_agent` and `allowed_tools` remain backward-compatible Claude settings.
Runner-specific configuration is scoped under `[claude]`, `[codex]`, `[grok]`, or `[external_runner]`.

Each pool is materialized as a randomized 100-slot epoch containing exactly the configured
number of slots for each profile. The daemon persists the shuffled order and position before
use. Assignment creation and position advancement occur in one `BEGIN IMMEDIATE` transaction;
a restart cannot reroll the epoch or consume another slot. Pool membership or percentage
changes create a new policy generation and fresh epoch. Existing assignments retain their
profile snapshot. Allocation state is independent per repository, role, complexity pool, and
review stage: R1 and R2 use the same reviewer eligibility pool but separate bags and positions.

Classifier and collector turns fail over within their pool. Neither role holds a lease, run
capability, or provider continuation, so a retry is a fresh turn rather than an authority
rotation, and worker and reviewer fallback stay separate. A failed turn that the runner classifies
`provider-unavailable` or `profile-unavailable` records one immutable `routing_attempts` row for
the responsibility, excluding that provider or profile, and the next turn uses the
highest-percentage eligible profile with no backoff. Each failover adds an exclusion, so automatic
retries are bounded by the pool size per task revision, PR, or plan revision. Every other failure
keeps the role's existing retry: the task-classifier backoff (30 seconds doubling to 300 seconds),
the decomposition provider budget, or the collector retry queue. Task classification still
accepts one result per task revision through its guarded store, recording the model that produced
it. Planning classification keeps its accepted proposal across a failover and spends neither
planner nor provider budget. A collector run on an alternate route records that route's model
with a NULL `role_assignment_id`, because the assignment still names the failed route.

When no eligible profile remains the role is blocked: it raises one owner alert per role, policy
generation, and block kind (`single-provider` or `all-providers`) for each message TTL. Blocked
work then stays under the role's existing retry budget, so what it recovers from depends on the
role. Task classification has no cap: the task stays pending and visible, and it recovers once a
provider returns. Planning classification spends the decomposition provider budget: at
`MAX_PROVIDER_FAILURES` the graph is held and the source task fails until an operator runs
`task-retry`. Collection spends interpret-queue attempts: at `MAX_ATTEMPTS` the job dead-letters,
stops retrying, and stays recorded. Exclusions are never deleted, so while a blocked responsibility
is still retrying it probes one pool profile at a time, rotating through the pool under that
role's existing retry pacing. Failover uses the pool generation that created the
assignment, so an unfinished classifier or collector responsibility whose generation is stale
adopts the current pool through a generation-suffixed responsibility key. This is the one
exception to snapshot retention, and it is what lets a pool edit reach work already blocked.
Configure these pools with two providers: a single-provider pool has nowhere to fail over.

Startup fails before any claim when a profile is invalid, a required pool is absent or empty,
a profile is duplicated in a pool, a percentage is not a positive integer, a pool does not total
100, or legacy fixed-model routing is present. Never infer runner kind from an executable
filename. Runner-specific process options remain scoped under `[claude]`, `[codex]`, or
`[grok]`.

### Bounded task decomposition

A non-continuation, admission-ready, non-terminal-leaf implementation task is a decomposition
source only when it is L at `cx_est` 5 or XL at `cx_est` 4 or 5. After its dependencies are done,
the daemon serializes planning per repository: one graph plans at a time, and at most the
configured `max_active_graphs` (default 2) graphs are counted at once (see the admission limit
below). There is no drain
precondition: unrelated started work keeps running and merging while a graph plans. When the graph
moves from `draining` to `planning`, the daemon fetches the source task's target branch and reads
the fetched `origin/<target>` head (outside any DB transaction; see the planner view below) and
binds it as `frozen_base_sha` in one guarded `BEGIN IMMEDIATE` update (state
`draining`, freeze held, inactive, no base yet bound); a zero-row bind is an expected lost race.
That recorded SHA is the planner's base for the whole attempt, served through the read-only
snapshot archive described below, so later base movement is never visible to it. Generated
children still branch from the latest base when they are dispatched. S/M implementation tasks dispatch
normally regardless of complexity; non-continuation L tasks with `cx_est` 1–4 also dispatch
directly to one worker. Every `continue_pr` task dispatches directly because only the source task carries authority
to publish to the bound PR. Every review-only task dispatches directly to reviewer provisioning at
any classified size because it has no implementation work to decompose. A non-continuation XL task
with `cx_est` 1–3 violates the classification rubric and is parked with an explicit
reclassify-or-rescope reason.

**Counted admission limit (v84).** A graph is *counted* while it is `active` or `blocked` (or
carries `active=1`) or holds planning authority (`freeze_active=1`); a blocked graph counts. The
v35 global partial unique indexes `one_active_task_graph` and `one_planning_freeze` are dropped
by the forward-only, idempotent v84 migration (`DROP INDEX IF EXISTS`, no table rebuild, every
graph row preserved). In their place, every path that adds a graph to the counted set evaluates a
guarded count inside its own `BEGIN IMMEDIATE` transaction: `begin_planning` /
`begin_routed_planning` admit a source only while `(SELECT COUNT(*) … counted) < max_active_graphs`
and no other graph holds planning authority; `reacquire_freeze` applies the same guard counting
only *other* graphs; the materialization activation `UPDATE … RETURNING` counts only the other
counted graphs, so activating an already-counted planning graph never double-counts it. A lost
admission or activation race is zero guarded rows (or a false admission check) and maps to
`Ok(None)`/`Ok(false)`: a clean negative with no `errors` row; post-timeout `SQLITE_BUSY` stays an
internal failure. A limit lowered below the current counted set (for example across a restart
while a graph plans) admits nothing new until the count falls. It also refuses that planning
graph's activation: the transaction rolls back every child insert, and the daemon then holds the
graph and fails its source like any other materialization blocker, under the distinct hold code
`max-active-graphs-reached` (lost graph/source authority stays `materialization-authority-lost`).
The Arbiter-approved plan is not kept; the operator raises the limit or lets graphs complete,
then re-files or rescopes the source. Materialization checks the counted limit under the write
lock before inserting any child, so a refusal never leaves partial children or member rows; the
exhaustion-path terminal-leaf fallback, when refused the same way, therefore parks the graph as
`proposal-attempts-exhausted` exactly as when no fallback applies. The daemon's
`planning_candidate` selects sources by `priority DESC, id ASC` only while fewer than the limit
are counted; the core guard remains the authority. `max_active_graphs` is daemon configuration
threaded into each call, not stored in the database. `quorum status` reads the same
`COUNTED_GRAPH_PREDICATE` read-only to list every counted graph and, once they fill the
resolved limit, name all of them on the planner-routed queued task they hold (Ops, above).

The planning freeze (`freeze_active=1`) remains the one-planner-run-at-a-time sentinel, now
enforced by the guarded `NOT EXISTS (… freeze_active=1)` admission check rather than a unique
index, but its claim and retry authority is scoped to its own source
task (owner decision 2026-11-09). Inside the claim's `BEGIN IMMEDIATE` transaction, the
`status='open'` branch of both the by-id claim and the selector excludes only a task that is the
`source_task_id` of a graph with `freeze_active=1`; the source is additionally in `planning`, so
it is never claimed as an implementation task. Unrelated open standalone tasks and another graph's
ready children stay claimable while a graph plans, and lost races remain clean negatives with no `errors` row. Likewise
`task-retry` (`retry_parked`) refuses with a usage error only when restoring that planning source
to a non-terminal status; unrelated parked tasks retry normally. Reviewer attachment, rework, and
remediation continuation are never gated by the freeze.

Accepted plans materialize generated children as durable terminal leaves (`tasks.terminal_leaf=1`).
The child admission policy intentionally differs from the root policy: a complete S, M, or L child
classification is accepted at every valid complexity, including L at `cx_est` 4 or 5. An XL child
classification rejects the plan before materialization. A terminal leaf dispatches directly to a
worker under its graph claim guards, rather than through the root size-dispatch gate, and it is
excluded from planning-source selection even when its classification would otherwise qualify it
for decomposition. This is the one-level decomposition boundary; a terminal leaf never creates or
re-enters a decomposition graph.

Planning uses the profile selected from the planner routing pool. The planner receives a
read-only repository view and bounded source context but no network, database, coordination
command, or delivery authority. Planning is source-directed: repository inspection starts from
paths and symbols named by the source, follows observed calls by at most one hop, and has bounded
search/read guidance. The provider process has a 600-second wall-clock limit, a 128 KiB prompt
limit, a submitted-plan limit inside the endpoint's bounded frame, and a 16 MiB cumulative
streamed-stdout backstop; no provider spend ceiling is set. The response remains structurally
bounded to 8 KiB per text field and 32 list items. A separate planner spawn boundary enforces
those restrictions and accepts only one bounded, closed plan or blocker response; a provider whose
transport cannot be separated from model-generated network or filesystem access is refused
fail-closed. The view is an archive of the recorded frozen base SHA, built from the object store
regardless of the repository's current HEAD, so the base does not move during one planning attempt
even when unrelated merges advance the base branch. At planning start that SHA is bound from the
freshly fetched `origin/<target>` of the source task, verified to contain every dependency merge
commit through the same fetch workers use, never the daemon clone's checked-out `HEAD`; a fetch or
verification failure leaves the graph `draining` with no SHA, records a deduplicated
`decomposition_base_deferred` event on the source, and retries on a later tick. The view is
content-addressed by that commit and immutable for the attempt. Source-revision drift is still
rejected: an accepted source edit removes the pending aggregate, so the attempt's planner run no
longer resolves to a live graph and cannot submit or be accepted. A valid concrete blocker parks
the source immediately with no second opinion.

The planner reports its plan by calling the daemon-owned `submit_plan` tool exactly once, over
the same authorized agent endpoint workers and reviewers submit through; its transcript is never
parsed. One identity covers the whole attempt: the daemon mints one run id and, in a single
transaction before the spawn, issues that run's `planner` capability and records the same id as
the graph's live planner session. A submission is accepted only when the capability, the graph's
planner session, and the submitting run all agree. The endpoint validates the plan at call time
and returns its own validation message, so the planner corrects the cited defect and resubmits
within the same turn; rejected calls are bounded per run, the first accepted submission stands,
and the capability is revoked when the attempt ends. On process exit the coordinator reads what
was durably accepted: a submission is the outcome however the process then ended, and a turn that
ends with none is a provider failure — printing a perfect plan as text delivers nothing.

#### `planner_submissions` storage and the `submit_plan` call ledger

`planner_submissions` holds one row per run that recorded an outcome: `run_id`, `graph_id`, the
accepted `response_json`, `accepted_at`, and `rejections`. It is what the coordinator reads. Only
a validation rejection increments `rejections`, and it does so only while no response is stored,
so a rejection committing behind another call's acceptance leaves the count and the stored
response unchanged. Once `rejections` reaches `MAX_PLAN_SUBMIT_REJECTIONS`, further submissions
are refused without validating. A call refused for any other reason leaves `planner_submissions`
unchanged.

`planner_submission_calls` is the separate per-call ledger that makes a run with rejected calls
distinguishable from a run with no calls: `run_id`, `seq`, `received_at`, `accepted`, and
`rejection_category`. Each `submit_plan` call for an issued run writes exactly one row, with
`accepted = 1` and no category, or `accepted = 0` and one of the fixed categories below. `seq` is
allocated per run under `BEGIN IMMEDIATE` and starts at 1, so it is the order rows were written;
`received_at` is the endpoint clock when it took the call, and a call that spent longer in
validation can carry an earlier `received_at` than a lower `seq`.

| Category | Call |
|---|---|
| `validation` | The plan failed validation (`invalid_plan`). |
| `budget_exhausted` | The rejection budget was already spent (`submit_budget_exhausted`). |
| `already_submitted` | A plan already stands for the run. |
| `unauthorized` | The capability is issued but fails planner authority: wrong role, revoked, or its graph session moved on. |
| `unsupported_version` | The request carried the wrong protocol version with a well-shaped capability. |
| `timeout` | The read-and-validate phase passed its deadline. |
| `internal` | The read-and-validate phase failed, or a write transaction rolled back. |

The ledger holds no plan text and no validation message: the columns above are all it has, and
the category comes from a closed mapping over the endpoint's fixed failure codes. A row is written
in one of two ways. An outcome recorded by the write phase lands in the same transaction as
`record_rejection` or `record_accepted`, so the outcome and its row commit or roll back together;
when that transaction rolls back with `internal`, the call makes one attempt to write an `internal`
row in a transaction of its own. The acceptance write re-resolves authority, and a failure there
commits only its `unauthorized` row. A validation rejection does not re-resolve: it uses the
authority resolved during the read-and-validate phase, so a planner revoked or moved off its graph
while an invalid plan validates still records `validation` and can increment `rejections`, where a
valid plan with the same timing records `unauthorized`. A refusal from the read-and-validate
phase, including its timeout, and a version refusal write their row afterwards in their own
transaction: that phase stays read-only, so it can be abandoned at its deadline without producing
a second row. A ledger write that fails turns the call into the abnormal `internal` failure, never
a clean refusal or a success. Otherwise the ledger changes nothing the client sees. Rows are diagnostic: they neither read nor write
`rejections`, and they never cause a lifecycle transition.

No row is written in exactly these cases:

- Every failure before a capability is parsed: the `read_request` refusals `malformed_frame`,
  `request_too_large`, `malformed_request`, and read `timeout`, and any call that never reaches the
  endpoint.
- A capability refused by the shape check (empty, over 128 bytes, or containing NUL), or one
  matching no `run_capabilities` row, meaning unknown or never issued. A caller-supplied string
  therefore never enters the ledger.
- A storage or process failure that prevents the write from committing, which is reported as
  `internal` or ends the process and is never a silent success.

Operations other than `submit_plan` are out of ledger scope, including a version refusal for one.

Nothing prunes either table. The rejection budget bounds validation rejections, not calls: every
refused call still appends a ledger row, and no code path caps the rows per run.

Codex planning is supported only through its hardened planner-specific boundary: the CLI runs
read-only without coordination authority, and a bounded JSONL terminal response remains only a
candidate until stdout reaches EOF, final diagnostics are bounded and complete, and the process
exits successfully. Any contradictory or incomplete terminal evidence fails the turn. Grok
planning remains refused because Grok is enabled only for managed workers.

A plan contains 2–8 proposed implementation tasks and an acyclic prerequisite graph. Each child
names its concrete implementation delta, affected paths, and non-goals, and carries every
load-bearing source requirement forward faithfully in the child that owns it. Tasks follow
independently deliverable code or ownership seams; preserved
behavior and regression-only expectations remain criteria or non-goals rather than synthetic
implementation work. A child that changes a function/API signature or shared type, trait, or
struct shape must own every affected caller needed for its workspace build and preflight after
its prerequisites merge; a definition/signature child must not reserve those callers for a
sibling. A compile-closed seam that fits one terminal child classified S, M, or L remains one
child. The planner returns a `no_safe_split` blocker only when the closure cannot fit in one
terminal child, rather than manufacturing definition and wiring siblings.
Before any task row is created,
deterministic validation checks the closed shape, references, cycles, prohibited synthetic
integration work, mechanically visible compile-atomic signature-seam reservations, and the
structured deliverables manifest (below); it no longer requires a byte-exact echo of
source-marked literals. Plan
faithfulness — that every load-bearing source requirement and constraint is carried forward,
nothing is dropped or silently weakened, the children cover the source without overlap, and the
plan is coherent — is judged by the Arbiter plan-review gate (below), not by a deterministic
literal match. Once deterministic validation passes, the complete proposal is classified as one
closed-book batch (`preclassifying`) *before* the Arbiter reviews it (`validating`): the
classifier is cheap and rejects most oversized plans, so the expensive Arbiter run is spent only
on classifier-accepted proposals. Every child must be admission-ready, nonduplicate, and
classified S, M, or L at a valid complexity. XL rejects the entire proposal at plan acceptance.
This is deliberately not the root dispatch policy: materialization persists `terminal_leaf=1` for
every accepted child, the direct-dispatch predicate recognizes that marker, and planning-source
selection excludes it. The classifier receives each planned child's whole contract in a stable
order (delta, paths,
deliverables, non-goals, outcome, criteria, constraints, verification), bounded per field rather
than truncated as one blob, with every prerequisite rendered as its sibling or source title so
responsibilities delivered by dependencies are not counted against the child's own surface.
Admission readiness means the scope is sufficiently clear for delivery; it is distinct
from runtime readiness, which still requires dependencies to be done.
Every classifier verdict also carries a bounded `size_reason` tied to the exact classified child.
A completed batch preserves every rejected child's rationale with its child key and bounded
implementation context in one deterministic, globally bounded `decomposition_attempts` summary;
the next fresh planner attempt receives the complete applicable batch as structured rejection
feedback. Renaming or paraphrasing a rejected child is not scope reduction.

**Arbiter plan-review gate.** Between classification and materialization the daemon gates every
classifier-accepted proposal on a single-shot, stateless **Arbiter** — a model
reviewer spawned fresh per proposal in the same frozen read-only repository view the planner used,
selected from the `[routing.arbiter]` pool (defaulting to the planner pool). The Arbiter judges the
proposal against the authoritative source on five mandates — faithfulness, coverage and
non-overlap, coherence, compile closure, and decomposability — and emits exactly one closed verdict, parsed with the
planner's fail-closed discipline. The Arbiter only emits a verdict; the daemon alone transitions
lifecycle and materializes children (lifecycle authority stays with the daemon). Verdict mapping:
*approve* (or a *changes* verdict with no blocking finding) materializes the children directly
from `validating`, using the classifier batch that was durably accepted when the graph left
`preclassifying` (the classifier is never re-run after the Arbiter); *changes* with at least one
blocking finding records a normal `proposal` attempt whose summary is the Arbiter's findings and
returns the graph to `planning` so the planner re-proposes against those findings — the next
proposal is classified again before any Arbiter run; *reject_source* holds the graph and fails the source for a required
owner decision, materializing no children; and a malformed, absent, or provider/protocol-failed
verdict records a `provider` attempt (fail closed — never a silent approval), except that a
proposal's first malformed verdict takes one bounded format retry first (below). Every terminal
Arbiter outcome also writes exactly one additional `decomposition_attempts` row with
`kind='verdict'`: its reason code is `arbiter-approve`, `arbiter-changes`,
`arbiter-reject-source`, or `arbiter-provider`, and its bounded JSON summary contains the verdict,
findings (`severity` and `summary`), blocking count, duration, response bytes, assistant-event
and tool counts, plus provider, model, and effort. This observational verdict row neither changes
lifecycle nor consumes a budget; only `proposal` and `provider` attempts count toward their
existing limits. Its JSON stays valid while being reduced to the shared attempt-summary cap
(`ATTEMPT_SUMMARY_MAX_BYTES`, 8 KiB). When a terminal success result fails strict verdict parsing
(empty text, prose or other wrappers, trailing bytes, or a shape/semantic error — never a
timeout, output-cap, process/auth, or non-success terminal failure), the `arbiter-provider`
verdict row additionally carries `response_excerpt` (`head` and `tail`, each at most 512 bytes
of the raw response cut on UTF-8 boundaries, and `truncated` when bytes were omitted), the
`session_log_dir` directory name when a session log exists, and `format_retry` (`true` when
the failure was answered with the format retry instead of a charge, `false` when it was charged).
**Format retry:** the first such parse failure for a classified proposal does not record a
`provider` attempt. The daemon kills and reaps the Arbiter, writes only the observational
`arbiter-provider` verdict row with `format_retry: true`, keeps the durable proposal and
classification pair in `validating`, and spawns one fresh Arbiter whose prompt appends a fixed
corrective note (the previous reply contained text outside the single JSON object); the note never
echoes prior response text. If that re-run also fails to parse, it records exactly one `provider`
attempt as above. The bound is durable: the retry is pending exactly while the `format_retry:
true` verdict row is the newest attempt row for the graph's current source revision and operator
retry generation, so any later verdict, spawn/view failure, or re-plan supersedes it and gives a
later proposal its own single retry. A daemon restart during the retry resumes through the normal
`validating` path (still carrying the note) without granting a second retry or charging twice.
Timeout, output-cap, process/auth, and non-success terminal failures never take the format
retry. That parse-failure row is held to 2 KiB: the excerpt and then the
session-log name shrink before any envelope text, and any excerpt shrink sets `truncated`. The
excerpt is durable diagnostic evidence only and never enters a prompt; parsing stays strict with
no lenient extraction from prose. Every `arbiter-provider` `provider` attempt summary is prefixed
with `[session log: <dir>]` when a session log exists. A *changes* verdict consumes the existing three-per-revision proposal budget; a provider
failure consumes the separate provider budget. Approval is keyed on the guarded materialization
write, so a daemon restart that re-spawns and re-polls a fresh Arbiter cannot double-materialize.
Lifecycle order: `planning` -> `preclassifying` (classifier) -> `validating` (Arbiter) ->
`active`. A classifier rejection returns the proposal to `planning` from `preclassifying` and
never spawns an Arbiter; the accepted classification is persisted next to the accepted proposal
(`accepted_classifications_json`) and discarded with it on any rejection or reset. A restart
resumes the interrupted phase: `preclassifying` re-runs only the classifier, `validating` re-runs
only the Arbiter from the persisted classification, and a `validating` row without an accepted
classification steps back to `preclassifying` rather than reaching the Arbiter unclassified.

Each proposed child also carries a bounded structured deliverables manifest that distinguishes
requested writes from read-only contextual references. Deterministic validation rejects a write
using parent traversal or resolving outside the canonical managed repository, including an
in-repository symlink escape. External read-only references remain permitted because they grant no
write authority. Lexically external absolute writes cause no filesystem access. Required symlink
inspection runs off the serial daemon tick on at most one dedicated OS resolver thread with no
queued retry: a hard timeout fails closed, and the occupied resolver slot rejects later proposals
until the filesystem call actually returns. Resolver stalls therefore cannot consume Tokio's
shared blocking pool or delay database work. This admission check neither trusts planner
self-attestation nor redesigns the worker filesystem sandbox.

Semantic proposal rejections and provider/protocol failures have independent caps of three per
unchanged source revision. Semantic retries keep the repository freeze. Provider failure releases
the freeze during backoff and clears the frozen SHA; when backoff expires the graph reacquires the
freeze through the ordinary guarded path and binds the then-current fetched base head at its next
planning start. There is no provider-blocked release valve: unrelated provider-blocked work neither
holds planning nor delays reacquisition. Full prompts and transcripts are not persisted; only bounded
structured attempts, the accepted closed proposal and its accepted classification needed to resume
preclassification or validation, and final reasons are durable. Restart inspection never consumes a
semantic proposal attempt.

Exhausting either three-attempt planning budget holds the graph and fails the source; it never
retries automatically. `task-retry` may explicitly resume that same aggregate only while a single
`BEGIN IMMEDIATE` transaction proves the source revision is unchanged and unassigned, the graph
is held without active/freeze authority, the hold code and exhausted counter agree, the source is
neither review-only nor a continuation, and no accepted plan, member/child, process, run, PR, or
delivery/merge evidence exists. The winner restores the source to `planning`, clears only the
retryable hold/session/base fields, resets the exhausted current-generation counter, and places the
graph in provider backoff so the coordinator must reacquire planning authority through the
ordinary guarded, counted `reacquire_freeze` path. A planner blocker of category
`external_constraint` (the frozen base has since moved, or the source names work not merged yet)
is resumable the same way and under the same negative-evidence checks and operator retry cap: the
replayed attempt history must end the current generation in exactly one matching blocker recorded
after that generation's budget-bearing attempts. Because a blocker consumes neither budget, its
retry resets no counter; it clears the hold, frozen base, and planner session so the next planning
start binds a fresh fetched base and a new attempt starts with its own immutable frozen view. The
same transaction returns to `open` every dependent the cascade parked only because this source was
terminal-not-done (`open` resumes only; a `rework` resume keeps waiting for an explicit
`task-retry`); a resumed dependent stays unready until the source is `done`, and a renewed hold
parks it again. The `ambiguous_scope`, `missing_decision`, and `no_safe_split` blockers,
inconsistent holds, stale authority, materialization, delivery evidence, and racing callers are
clean negatives.

Coordinator snapshot selection always prioritizes the single `freeze_active=1` aggregate before
older provider-backoff aggregates. An explicitly retried graph therefore cannot shadow, stall, or
consume output from a later graph that already owns the planning freeze; backoff graphs resume in
ID order only when no freeze owner remains. A live planner or classifier slot also pins its
in-memory graph identity: any mismatch with the durable selected graph is a loud internal failure,
never permission to consume that process result for a different aggregate.

Each graph permits at most two operator planning retries. Attempts remain append-only: their
ordinals increase monotonically across the unchanged source revision and each row records the
operator retry generation (historical rows are generation zero). Thus each proposal/provider
ledger is bounded at nine rows per graph. A successful retry emits one durable
`decomposition_planning_retry` event naming the operator and generation; cap exhaustion is an
actionable clean negative. Status exposes the hold code, whether it is currently retryable, and the
retry count/cap without exposing planner transcripts.

Reviewer provisioning reserves task authority in `BEGIN IMMEDIATE` before external resolution or
process creation. The same transaction checks task phase, classification, and planning freeze;
planning freeze acquisition excludes live reservations. The daemon releases the reservation only
after reviewer attachment or complete failed-provision cleanup. A planning freeze pauses no
daemon phase: worker dispatch admits every implementation-ready open task and retried rework,
the ordinary classifier classifies every unclassified task (new `open` tasks included), and the
doctor and the post-merge collector retry queue keep running. Only the self-update drain pauses
those phases. The planning source stays non-dispatchable throughout: it is in `planning`, which
neither the open-task selector nor the classifier queue selects, and the claim SQL's
source-scoped freeze clause excludes it as defense in depth. Planning never waits on in-flight work, on
blocked, parked, or provider-blocked tasks, or on live-agent journal rows. There is no automatic
provider retry for a provider-blocked task; progress requires an operator `task-retry`. While
the block holds, `status` raises an alert naming the provider and its recorded reason
(for an exhausted fallback, the failed provider's own error followed by the routing outcome). Status
reports no repository-wide drain: it has no drain-stall projection, health does not count a
freeze phase as stalled, and a classification-pending reviewer wait carries no freeze context. The
coordinator settles a previous graph's cached view, marker, and proposal whenever the selected
planning aggregate changes; materialized graphs are never the coordinator's selection (see
*Multiple active graphs* below).

One `BEGIN IMMEDIATE` transaction creates the entire graph: every generated task with
`terminal_leaf=1`, classification, edge, membership/provenance row, source `planning ->
decomposed` transition, and active-graph record. It then releases the freeze. Partial
materialization is never visible. The activation write's guarded count keeps materialized plus
planning graphs within `max_active_graphs` per repository, and source uniqueness permits only one
graph aggregate per source. A startup recovery reset re-enters planning through the same counted
`reacquire_freeze`; when that loses, the graph waits in `freeze-requested` without authority and
the coordinator retries the guarded reacquire each tick until a slot frees.
Generated work is one level only and is immutable after materialization.

Generated tasks inherit the source task's immutable `target_branch` at materialization; a NULL
source target yields NULL child targets and preserves the legacy configured-base fallback.
Generated tasks retain ordinary independent implementation, review, rework, and protected merge.
As terminal leaves, they dispatch directly regardless of the root size-dispatch policy and cannot
be selected as decomposition sources. Their atomic claim additionally requires an active
decomposed source, done prerequisites, no hard-failed sibling or graph blocker, and fewer than
`max_graph_children_working` working implementation siblings. That serve-config key defaults to
the worker `cap`, must be `>= 1` (otherwise bad config, exit 2), and is effectively bounded by
`cap`; the dispatch listing and the claim transaction bind the same value. Eligible graph children sort before unrelated new work, but
reserve no idle capacity and never interrupt active unrelated work. Active siblings may finish
after another child hard-fails; no later child may start.

**Multiple active graphs.** Up to `max_active_graphs` materialized graphs execute side by side.
The decomposition coordinator owns only the single planning graph (one freeze); it never selects
or caches "the" active graph. Execution has no per-graph daemon state: every dispatch pass
re-reads one candidate listing on a short-lived connection (`priority DESC, id ASC`), and each
admission's claim runs in its own `BEGIN IMMEDIATE` transaction, so no read transaction spans
ticks and no provider call runs inside one. Graph scoping is per child: the listing, the claim,
the hard-failure hold (`block_graph_if_child_failed`), the reviewer graph blocker (`block_graph`),
and completion (`complete_graph_if_final_child` and its explicit-recovery variants) all resolve
the graph through the child's own active membership row and evaluate holds, hard-failed siblings,
the per-graph working limit, and final-child completion against that `graph_id` only. A held graph
withholds only its own children; another graph keeps dispatching and can complete. Children of
every graph share the worker `cap` and never exceed it in aggregate, which also bounds each pass
to at most `cap` admissions; each graph's `max_graph_children_working` limit applies on top.
Startup reconciliation likewise evaluates every `active`/`blocked` graph by its own id in
`id ASC` order, each in its own short transaction, and startup inspection considers every
non-terminal graph rather than one selected row.

Only a hard child failure holds the graph (`generated-child-failed`). A retryable daemon park of a
child — `status='failed'` with `refs.daemon_parked` and a `daemon_resume_status`, e.g. a
needs-info/blocked reaction, an exhausted recovery budget, a publication or dependency park —
neither holds the graph nor withholds sibling dispatch or review. One shared SQL predicate decides
"retryable park" for candidate selection, the claim transaction, and the graph-hold decision; parks
that `task-retry` refuses to resume (an unsatisfiable-dependency park or a publication park that
observed its PR merged) remain hard. A parked child is still not `done`, so the graph cannot
complete and the child's own dependents stay blocked until `task-retry` (which works under the
active graph) or `task-close` resolves it. Holds already persisted by an earlier daemon keep their
existing explicit recovery paths.

A reviewer may submit a capability-bound, closed graph-blocker verdict only for a genuine safety
or authority boundary violation where continuing the materialized graph would itself grant
authority, break restricted-role or phase isolation, escape the managed repository, or expose
secrets and no safe repair can be expressed on the current PR. A repairable source-code defect,
including one that could expose a secret if merged, receives a BLOCKING `changes` verdict and a
separate redacted critical owner notification; notification urgency never decides graph validity.
A correct, safe change that
requires a bounded edit outside a generated child's `write` deliverables, including a
`read_only_reference` path, instead receives a BLOCKING `changes` verdict. That feedback names the
specific required edit and explicitly authorizes the rework worker to make the minimal, justified
edit in the named file or files, treating the assigned file list as advisory for that remediation.
After validating a graph-blocker against the current run, head, membership, and evidence, the
daemon atomically fails the affected child and blocks the graph without consuming ordinary rework.
The source remains decomposed and the blocked graph remains active until source cancellation;
recovery requires a replacement source, not automatic replanning after delivery has begun. The
only exceptions are the explicit, evidence-bound adoptions of already merged continuations
described below: a `boundary-violation` hold naming the adopted child as its `affected_task`
completes an otherwise delivered graph, while a modern structured `generated-child-failed` hold
naming that child can restore the graph's existing sibling authority. Neither path replans or
grants new authority beyond the materialized graph.

A narrow incident-recovery primitive may adopt the exact merged delivery of a done managed
continuation task for a failed member of a live graph (`state` active or blocked, with `active=1`),
including while sibling children remain pending, or for the failed child named by a modern structured
`generated-child-failed` block while siblings remain. The automatic path's immediate transaction requires the same repository and PR,
creator-selected `continue_pr`, explicit `source_task` provenance, live daemon publication and
merge events (`expires_at > now`), immutable managed-review authority, and one consistent PR
target/approved head SHA. Its final assigned worker must be `completed` before the final target
resolves, `merged`, or a graceful cleanup with the same durable handoff rule used by explicit
adoption: `submitted` requires a live `task_in_review` event naming that worker within its run and
at or before target resolution; `awaiting_merge` additionally requires the later live
`task_merging` event within that run. Both adoption paths also require the recovery task's durable
top-level `refs.merge_commit_sha` to be a non-empty, NUL-free 40- or 64-hex Git SHA, then atomically
project that exact SHA to the adopted child's top-level `refs.merge_commit_sha`. Recovery provenance
retains the approved PR head separately and never substitutes it for the merge commit. Ordinary
adoption changes only the failed child and records recovery provenance while preserving the PR; on a
blocked graph it
leaves the graph blocked and active.
For a pre-provenance adoption that is already `done`, an explicit rerun may repair only a missing
top-level SHA after revalidating the exact stored recovery-task, PR, and approved-head pair; it
does not overwrite recovery provenance or emit another child/graph lifecycle transition.
Missing or expired evidence, replay, and losing concurrent callers are clean no-ops with no
events; the winner emits bounded child-completion events once.

For a coordinator/operator-selected incident pair, `quorum decomposition-adopt-recovery
--original-child-id <child> --recovery-task-id <continuation> --by <operator>` is the sole explicit
recovery-authority surface. The same `BEGIN IMMEDIATE` transaction rechecks active membership,
failed-child state,
repository and PR identity, creator-selected continuation authority,
and exact target/head agreement. It permits absent `source_task` metadata because the caller has
named the exact pair, but rejects conflicting metadata; normal `--continue-pr` creation stamps the
failed child's source provenance when that exact relationship is already known. Instead of expiring feed events it requires
the durable daemon chain: the final assigned worker run is either `completed` before the persisted
final PR target, `merged` (which may end after that target resolves), `submitted` with a
`task_in_review` event naming that worker within its run and at or before target resolution, or
`awaiting_merge` with that exact handoff plus its later `task_merging` event within the run. An
assigned approved reviewer bound to that exact target head and sampling decision, and merged
completion provenance, close the chain. Success writes the operator, source, child, recovery task, PR, and head to
the decomposition recovery ledger and child recovery projection before final-child completion. On
an active graph this is ordinary completion. On a blocked graph a `boundary-violation` hold is
eligible only when its JSON `affected_task` exactly equals the named failed child; the same
transaction clears that hold, completes the graph, and completes the source after confirming every
member is done. A modern structured `generated-child-failed` hold is also eligible only when its
JSON `affected_task` exactly equals that failed child. That exact adoption records the child
completion event and clears the hold in the same transaction; it reactivates the graph and emits
`task_graph_unblocked` if siblings remain, or completes the graph and source if the child was
final. A block for any other child, malformed hold, or any other hold code remains non-adoptable.
It does not discover candidates, infer equivalence, or weaken the automatic path's event rules. A
rejected pair, replay, or concurrent loser is a clean negative with no provenance or lifecycle
event.

One legacy prepublication shape is also eligible through that exact operator surface. It exists
only for a generated final child that an older retry reopened after daemon-owned publication had
already failed, leaving the live graph blocked by the corresponding legacy non-JSON
`generated-child-failed` summary. The child must be unassigned `open`, have no completion or PR
target, and retain a task-scoped `daemon_publication` intent with no PR, remote SHA, or resolved
target and with a valid preserved local commit SHA. The publication branch must match the exact
daemon-authored grammar `daemon/<author-slug>-t<child-id>`, where `<author-slug>` is a non-empty
lowercase ASCII `[a-z0-9-]+` run and `<child-id>` is the exact child ID. The hold must name that
exact child and branch; all siblings must be done. The operator-named managed continuation must
postdate the stale child, satisfy the ordinary durable worker, approved-head, sampling, and
merged-provenance chain, and be merged to the decomposition source's
immutable target branch. This is not a general open-task adoption path: any structured/current
hold, assigned child, advanced publication state, target mismatch, stale PR row, malformed
task-scoped branch (including non-daemon prefixes, empty slugs, nested paths, whitespace,
uppercase letters, dots, embedded NULs, and other invalid characters) or SHA is a clean negative.
Both branch and SHA reject embedded NULs before their length or character-class checks. Classifier duplicate hints grant no lifecycle
authority and are neither required nor sufficient. Success
records the preserved publication branch and SHA in both recovery audit projections, removes the
stale publication intent, completes the child, clears only that exact legacy hold, and completes
the graph and source in the same transaction.

After graph consistency reconciliation and before generic stateless lifecycle recovery or
provisioning, the daemon automatically discovers eligible event-backed deliveries at startup and
on ordinary ticks. Discovery
consumes at most eight physical rows from the durable lifecycle-event sequence in ascending `seq` order,
then resolves explicit `source_task`, graph membership, PR targets, and live publication/merge
evidence using short reads only. It never scans terminal-task history or performs network I/O.
A dedicated monotonic cursor is acknowledged only after every guarded adoption call and durable
retry-marker write in the page. If the short read observes an unfinished sibling and the core
remains a clean negative, the daemon records one idempotent, TTL-bounded marker for the exact
child/recovery pair. A later sibling `task_done` event drains live markers oldest-first through a
second monotonic cursor, with at most eight candidate applications per pass. If the marker batch
fills that capacity, the sibling trigger remains unacknowledged while the pending cursor advances,
so later pairs receive a bounded subsequent pass. Partial graphs consume the current sibling
trigger without advancing pending markers and wait for the next sibling completion. Every settled
page advances, so a stalled graph cannot starve later deliveries. A crash before application or
after the core, marker, or pending-cursor commit replays safely. Startup discovery failure is
logged and fail-open; tick failure
uses the ordinary tick error policy without advancing the cursor. The guarded transaction remains
the sole adoption authority. The complete predicate is specified in the decomposition technical
specification.

The final child merge marks the source and graph done in the same transaction that marks that
child done. Source dependents remain blocked until then. Cancelling a source atomically makes
the graph non-runnable, cancels unfinished children, revokes authority, and records idempotent
cleanup intents. The daemon then stops processes and closes/removes only unmerged, revocable
artifacts. Lifecycle history, reviews, and merged delivery records remain. Direct child
cancellation is rejected. Source cancellation is the universal terminal escape hatch: it accepts
any non-terminal graph state — including the pre-children planning states (`freeze-requested`,
`draining`, `planning`, `validating`, `preclassifying`, `provider-backoff`, `held`) as well as
`active` and `blocked` — and atomically clears any pending planner freeze/backoff/hold, tearing
down whatever is in flight. It refuses only on authority mismatch (creator/assignee), stale
`--expected-revision`, or an already-terminal graph (`completed`/`cancelled`); internal graph state
is never a cancellation gate. This preserves the wider invariant that a non-terminal task is always
cancellable by an authorized caller. Cleanup intent execution is a durable lease state machine
(`pending -> running -> done|pending|exhausted`) with a three-attempt cap. Startup returns an
interrupted running lease to pending below the cap and exhausts it at the cap. Claims are atomic,
require a cancelled inactive graph and current graph membership, and preserve per-task action
order: process, proposed change, worktree, then branch. Malformed, unknown, or oversized persisted
intents exhaust loudly without external execution; completion and failure are guarded by the
claimed attempt so stale workers cannot settle a newer lease.

Task revisions use compare-and-swap edits. An accepted pre-materialization edit invalidates
pending classification/planning and restarts admission; stale/replayed edits do not count. The
fourth accepted edit is rejected. Materialized source/child scope and graph dependencies cannot be
edited. Daemon-owned lifecycle evidence remains writable.

Decomposition reconciliation runs before merged-continuation adoption, ordinary recovery, and
provisioning. A durable freeze
resumes first. Complete graphs resume without recreation. Incomplete or inconsistent graphs start
nothing; an unstarted graph may reset and replan within budget through the normal freeze
path, while any delivery evidence requires cancellation and replacement except for the
evidence-complete exact-continuation case above. Its automatic daemon discovery is a bounded
reconciliation action on a consistent live graph. On a blocked graph it may only settle that exact
evidence-complete delivery; it leaves the graph blocked and source decomposed, grants no new work
authority, and does not complete the graph. The core transaction remains fail-closed and does not
broaden graph-blocker repair or replacement authority. Read-only status exposes bounded
membership, edges, progress, attempts, provenance, and blockers. The complete storage, protocol,
and recovery contract is in
`docs/2026-07-31-task-decomposition-technical-spec.md`.

**Classifier-owned per-run model selection.** Task creators describe the outcome,
constraints, and verification but have no routing authority. `task-create` rejects every
`complexity:*`, `tier:*`, and `effort:*` label with usage exit 2. Existing stored routing
labels are ignored.

- No managed worker or reviewer is dispatchable until the daemon classifier has persisted
  valid `cx_est` (1–5), `cx_size` (`S`, `M`, `L`, or `XL`), and `cx_ready` fields in task
  refs. A false readiness result carries a concrete `cx_not_ready_reason`; missing,
  partial, or malformed classification never falls back to worker or reviewer
  provisioning.
- Every newly accepted v3 classifier result also requires a nonempty, NUL-free, bounded
  `cx_size_reason` that identifies the concrete execution surfaces supporting its size verdict.
  The reason is preserved in refs for inspection and in generated-child refs after successful
  preclassification. Historical v2 classifications remain dispatch-compatible; absence of a
  reason on such a row means the older contract did not guarantee one, not that the daemon
  synthesized a rationale.
- The classifier is closed-book: it receives bounded task/dependency/recovery context but
  does not inspect source, Git, CI, or external systems. Readiness is permissive: ordinary
  repository discovery and bounded engineering choices are execution work, not a reason to
  reject the task.
- The classifier input envelope retains at least 4,096 characters from each authoritative root
  task body and recovery note. Database reads include one bounded lookahead character so any cut
  is rendered with an explicit truncation marker; structural titles, dependency labels, and
  duplicate-detection snippets keep their smaller independent bounds. Before provider launch the
  complete serialized prompt is limited to 512 KiB. An oversized prompt is rejected as a loud
  classifier error with its measured and allowed byte counts; requested tasks and duplicate
  context are never silently removed to make the batch fit.
- Direct dispatch and decomposition partition admission-ready implementation work. S/M root tasks
  dispatch directly for every valid `cx_est`; non-continuation L root tasks dispatch directly at
  `cx_est` 1–4 and decompose at 5; non-continuation XL root tasks decompose at 4–5 and park at
  1–3 as a rubric mismatch. In contrast, an accepted generated S/M/L child is a terminal leaf and
  dispatches directly at every valid complexity; XL rejects the plan before it can become a leaf.
  A terminal leaf never takes the decomposition route. A `continue_pr` task always takes the
  direct route and never the decomposition route, regardless of classified size. A review-only
  task likewise always takes the direct reviewer route at any classified size. The daemon
  atomically parks an unready classification. Parking writes the standard refs, note, and event
  with no claim, run, or error row; an explicit retry requests reclassification of remaining work
  and a newly dispatchable result restores the saved lifecycle status.
- A new worker assignment selects from the complexity-specific worker routing pool. Task
  creators cannot lower, raise, or choose an individual profile.
- `resolve_provider` maps the selected model to `AgentKind::Claude` (any `claude-*`
  model), `AgentKind::Codex` (known OpenAI models including `gpt-5*`), or the exact
  `AgentKind::Grok` models `grok-4.5`, `grok-4.6`, and `grok-4.7`. Managed worker resolution accepts
  Grok; planner, arbiter, reviewer, classifier, and collector routing reject it.
- The resolved provider, model, and effort are persisted in `agent_runs.provider`
  so continuation and recovery cannot switch providers mid-task.
- A new R1 or R2 assignment selects from the complexity-specific reviewer pool. Review
  stages retain independent bags, and allocation never changes which stages are required.

There is no cross-runner strength ladder. Eligibility and percentages are explicit in each
pool, and a profile's effort is part of its durable executable snapshot.

### Delivery sequence

1. **Extract the runner boundary.** Move current Claude spawn/parsing behind it,
   normalize consumed events, preserve raw JSONL, and prove Claude behavior unchanged.
2. **Add Codex parsing and commands.** Fixture-test consumed events, negative terminal
   paths, unknown events, command shapes, and zero-token real-CLI argument validation.
3. **Enable Codex workers.** Prove initial work, submit, rework continuation, restart,
   watchdogs, auth/quota failure, and unsupported-USD-limit rejection.
4. **Enable Codex R1 and R2.** Prove changes/rework/re-review, stale-head rejection,
   self-review prevention, daemon-owned CI wait, approval, and merge.
5. **Cut over configuration.** Require profiles and complete routing pools, reject legacy
   fixed-model keys, and install runner-appropriate Quorum guidance.

Classifier, doctor, review interpreter, and analytics collector are not initial Codex
parity requirements. They remain Claude-backed or disabled until the primary
worker → R1 → R2 → merge lifecycle is proven. Mixed-runner behavior is never inferred.

### Assignment continuity and evidence

A role assignment is created once for a new responsibility. Restart, continuation, retry,
re-review, and rework reuse its persisted profile and consume no allocation slot. Removing a
profile from current policy cannot make its existing assignments unrecoverable. Classifier,
planner, collector, worker, R1, and R2 outcomes extend the existing canonical run, usage,
review, and outcome evidence with assignment/profile identity; routing does not create a
parallel statistics subsystem. Unknown models, unavailable runners, missing continuation
metadata, or a profile snapshot that cannot be executed fail loudly through the existing
bounded retry or parked-task path, never by silent substitution.

Each distinct configured route attempted for a responsibility may add one immutable evidence
row linked to, but never replacing, the original role assignment. The row snapshots the exact
profile and optionally records the closed pre-authoritative failure disposition. Replay is
idempotent by assignment and profile, and the eligible pool bounds the total distinct rows.
Exclusions are derived rather than separately granted: `ProviderUnavailable` excludes every
profile on that provider for the responsibility, while `ProfileUnavailable` excludes only that
profile. `RetryableSameRoute`, `NonFailover`, `Unclassified`, and an attempt with no classified
runner failure grant no alternate-route authority. Recording does not advance allocation,
`rework_round`, task recovery attempts, or lifecycle state. For managed workers and R1/R2
reviewers, a pre-authoritative `ProviderUnavailable` or `ProfileUnavailable` failure installs and
launches the deterministic eligible alternate before the ordinary failure transition. The logical
agent, role assignment, task lease, worktree, exact pending prompt, and reviewer PR/head remain
fixed; the alternate uses a newly attributed run and capability and never receives the failed
provider's continuation. Installation revalidates lifecycle revision and lease under its write lock
and yields to a pending submission or verdict. Repeated failures either select the next eligible
route or converge on one provider-blocked outcome without spending rework or recovery budget.
Claude and Codex alternates support both initial and rework turns. A managed Grok worker may
fall back to either provider, but Grok is selectable as the alternate only for a fresh initial
worker turn; a rework turn cannot enter Grok without its provider-issued initial-session handoff.

The persisted launch intent protects the install-before-provider-call boundary. Startup replay of
an intent uses an atomically committed `fallback-pending` process-journal marker. Generic recovery
preserves that exact run, capability, lease, and worktree instead of revoking or resetting them;
the startup fallback pass then revalidates lifecycle and reviewer head authority and launches the
stored turn verbatim. A launch-time provider/profile failure is recorded like any later failure and
may advance to another bounded eligible route. Reviewer attachment transfers the task lease to the
reviewer, so fallback currency can never be borrowed from a prior worker or replacement reviewer.

Fallback identity is a per-failed-run generation. Each routing attempt, attributed alternate
`agent_runs` row, and durable fallback launch intent is keyed by the exact failed managed
`agent_runs.id` it replaces, not by the responsibility and profile pair alone. A second failure of
the same profile under the same role assignment therefore materializes its own routing-attempt
row, its own alternate agent_run and capability, and its own launch intent with the fresh
worktree/head instead of colliding with the first generation's persisted evidence. Replay of the
same failed run (same worktree/head) still resolves to the persisted intent so crash-restart
remains idempotent, and the pre-launch stale-evidence guard stays strict because it now only ever
compares against the intent for the exact failure being installed. The provider/profile exclusion
set continues to derive from every classified attempt, and route exhaustion is still bounded by
the count of distinct configured profiles in the eligible pool — not the total number of attempt
rows — so a repeated same-profile failure does not weaken or accelerate route exhaustion.

### Verification gates

Before Codex is production-selectable:

- all Claude tests and real-CLI contracts pass unchanged;
- Codex fixtures cover every consumed event and negative terminal path;
- a disposable repository completes worker → PR → R1 → R2 → checks → merge;
- a changes verdict resumes the same task and Proposed Change;
- restart preserves or safely reconstructs the run;
- shutdown and signals never mark work done;
- auth, quota, protocol, and timeout failures are loud and do not respawn-loop;
- concurrent workers remain isolated;
- the same approved PML Delivery Contract is verified with Claude and Codex, with
  provider/model recorded in evidence instead of the definition.

### Out of scope

- arbitrary runner plugins;
- direct OpenAI API integration independent of Codex CLI;
- Anthropic-compatible gateways or ChatGPT credential proxies;
- emulating Claude `bare`, tool allowlists, or activity hooks for Codex;
- exact subscription-dollar accounting;
- Codex cloud tasks or experimental servers;
- cross-runner session migration;
- per-task or mixed-provider selection initially;
- general agent orchestration.

## Daemon-only execution and lean interface (v2 boundary)

**Date:** 2026-07-16
**Status:** Specified, not yet implemented.
**Supersedes:** PR #375 v2 boundary (merged 2026-07-16). This section is the
corrected design of record. Where PR #375 text conflicts with this section,
this section governs. Specific superseded clauses are cited inline with
**(PR #375 §X — superseded)** markers.

The v1 command surface grew organically: 29 subcommands, several unused by any
caller, several that only the daemon should invoke but are freely available to
any process. This section defines the v2 responsibility boundary — which
commands are public (any named agent), which are daemon-internal (Rust
functions, not CLI commands), and which are operator/admin — and specifies the
revised message delivery, pin, and troubleshooting models.

### Design goal

Quorum's command surface should be **impossible to misuse by a well-behaved
agent** — not merely "documented as off-limits." The daemon drives execution
(task selection, claiming, lease management, lifecycle transitions, verdict
processing) through internal Rust functions in `quorum-core`, not through CLI
subcommands that could be invoked by anyone. External agents interact through a
small, safe surface: create work, describe it, annotate it, read state, and
send messages. Names are attribution, not execution authority.

**No passive execution.** External callers never claim, execute, review, or
submit tasks. **(PR #375 § "Passive agent support (preserved)" — superseded;
PR #375 § `task-submit-external` — superseded.)** The `task-submit-external`
command and `MailboxKind::ExternalSubmit` variant specified in PR #375 are
removed from the target interface. The implicit passive-submit path (v1) is
also removed. If an external/interactive agent needs work reviewed, they file
a `task-create --review-pr N` and the daemon handles it through the normal
lifecycle.

### Capability model: per-run identity

**(PR #375 § "Capability model: run identity" — superseded.)**

PR #375 specified a single shared `QUORUM_DAEMON_TOKEN` — one per-daemon-
instance secret injected into every spawned agent. This lets any worker
impersonate any other worker or reviewer by invoking daemon-only CLI commands
with the shared token. The v2 model replaces this with **immutable per-run
identity**.

| Context | How identified | What it can do |
|---|---|---|
| **Daemon-managed run** | `QUORUM_RUN_ID` env var set by `quorum serve` at spawn time. Each run ID is a unique opaque token tied to exactly one `(run_id, task_id, role)` triple. The daemon records it in `agent_runs`. | `submit`, `react`, and progress-note append for its own task only. The run ID is verified against `agent_runs` — a run can only signal or append a note on the task and role it was spawned for. All public commands are also available. |
| **External named caller** | Any invocation without `QUORUM_RUN_ID`. Identified by `--agent <name>`. | Public commands only (see table below). |
| **Operator / admin** | Human or privileged script. No special token — admin commands are inherently manual and loud. | Public + admin commands. |

The daemon generates a unique run ID (128-bit hex) for **each** spawned
worker/reviewer and injects `QUORUM_RUN_ID=<id>` into its environment. The
run ID is recorded in `agent_runs` with the associated `task_id` and `role`
(worker/r1/r2). CLI commands that require run identity (`submit`, `react`,
and note-only `task-update`) verify `QUORUM_RUN_ID` against `agent_runs` — a
worker for task #5 cannot submit or append a note on behalf of task #7.

The daemon-owned local endpoint accepts only bounded, framed JSON operations:
`submit`, `react`, `append_note`, and `submit_plan`. `append_note` accepts one
non-empty, NUL-free note plus the prompt-compatible task and agent identity
flags. Of those, a `planner` capability is honored by `submit_plan` alone; it is
also honored by the inventory query, which answers phase `planner` with an empty
operation list so the MCP shell advertises `submit_plan` and nothing else. Every
other operation rejects that role, and a worker or reviewer capability cannot
submit a plan. The
live run capability remains authoritative, and the endpoint rejects a flag
that does not agree with its derived task or agent. It does not expose task
field mutation, refs, dependencies, status, SQL, or arbitrary task updates. A
revoked, ended, unknown, mismatched, or phase-ineligible run is rejected
without a write.

**Why per-run, not per-daemon?** A shared daemon token is a process-tree
membership proof but not an authorization boundary — it proves "the daemon
spawned me" but grants the full daemon surface to every spawned agent. Per-run
identity is the minimal mechanism that ties capability to scope: one run, one
task, one role.

**Stale-run detection.** A run ID that does not appear in `agent_runs` (daemon
restarted, worker outlived its daemon) is rejected — exit 2, "unknown run."
No DB-stored daemon-wide secret to verify against.

### What managed agents can and cannot do

Managed agents (workers, reviewers) are spawned by the daemon. They receive
task context in their initial prompt — they do not discover or select tasks.
Their CLI surface is:

| Command | Purpose |
|---|---|
| `submit` | Signal task completion (`--pr N`) or emit review verdict (`--verdict approved\|changes`). Requires `QUORUM_RUN_ID`; verified against the run's task and role. |
| `react` | Signal non-terminal agent state (blocked/failed/needs-info). Requires `QUORUM_RUN_ID`. |
| `task-update --note-stdin\|--note-file` | Append one progress note through the scoped endpoint. The supplied task and agent flags are compatibility inputs, which must agree with the task and agent derived from the live run capability. |
| `post` | Post a feed message (public command, available to all). |
| All public commands | See table below. |

**Not available to managed agents as CLI commands:**

- `sync` — **(PR #375 § "Rationale for moving sync to daemon-only" —
  superseded.)** `sync` is not moved to daemon-only; it is removed from the
  v2 target interface entirely. The daemon already constructs context directly
  (prompts, rework turns, messages) via internal Rust functions, never via
  `quorum sync`. Managed agents receive context through stdin turns, not by
  polling. External agents use `task-list`, `task-get`, `read`, `pins`,
  `status`.
- `task-claim` — **(PR #375 daemon-only `task-claim` — superseded.)**
  `task-claim` is removed from the v2 target interface, not token-gated. The
  daemon performs atomic task selection and claiming through internal
  `quorum-core` functions (`tasks::claim`). Managed agents never invoke claim
  commands.
- `claim`/`release`/`renew`/`claims` (generic claims) — **(PR #375 § daemon-
  only claims and rationale — superseded.)** PR #375 asserted "Generic claims
  are used by the daemon to coordinate lock targets (PR branches, merge
  slots)." Verified: the daemon (`quorum/src/serve/`) never calls
  `claims::claim`/`release`/`renew` — all daemon lock coordination uses
  `tasks::claim`. Generic claims have no verified production caller. They are
  removed from the v2 target interface. The `claims` module and its tests
  remain in `quorum-core` as a reusable primitive; the CLI commands are
  retired.

### Command families

Commands are grouped into three families. The "Retiring" column names the
current (v1) command being replaced or removed.

#### Public commands (any named agent)

These are safe for any caller — external interactive sessions, scripts, or
daemon-managed agents. They cannot mutate lifecycle state, hold leases, or
emit verdicts.

| Command | Purpose | Retiring |
|---|---|---|
| `task-create` | Create a task (status: `open`). Unchanged. | — |
| `task-list` | List tasks with filters. Unchanged. | — |
| `task-get` | Full task record including notes. Unchanged. | — |
| `task-update` | Edit task metadata: title, body, labels, priority, refs, notes. **Cannot set status** (status-setting paths are removed from this command; see admin `task-close`/`cancel`). | v1 `task-update --status` (status-setting removed) |
| `task-close` | Terminal close with required reason. Unchanged. | — |
| `post` | Post a feed message. Unchanged. | — |
| `read` | Read feed messages (with optional `--ack-through`). Unchanged. | — |
| `peek` | Non-cursor feed read. Unchanged. | — |
| `log` | Read event log. Unchanged. | — |
| `pin` | Post a standing notice. **Default TTL: 24h** (see Pins below). | v1 `pin` (non-expiring only) |
| `unpin` | Remove a standing notice. Unchanged. | — |
| `pins` | List standing notices. Unchanged. | — |
| `inspect` | Deep read-only troubleshooting (see Inspect below). | — (new) |
| `status` | Compact health snapshot. Unchanged. | — |
| `tail` | Stream agent session log. Unchanged. | — |
| `perf` | Performance report. Prospective-only by default (`--all` for historical). | v1 `perf` (included all terminal tasks) |
| `roster` | Agent presence (migrated from `status --agents`). | `status --agents` |
| `help` | Cheat-sheet. Unchanged. | — |
| `init` | Create DB + config. Unchanged. | — |
| `sweep` | Reclaim expired rows + WAL checkpoint. Unchanged. | — |
| `upgrade` | Update embedded artifacts. Unchanged. | — |

#### Run-scoped commands (require `QUORUM_RUN_ID`)

These are the managed agent's interface to the lifecycle. The run ID is
verified against `agent_runs` to ensure the caller can only act on its own
task in its own role.

| Command | Purpose | Retiring |
|---|---|---|
| `submit` | Signal task completion or emit review verdict. Verified against run's `(task_id, role)`. | v1 `submit` (was unscoped) |
| `react` | Signal non-terminal agent state (blocked/failed/needs-info). Verified against run's task. | v1 `react` (was unscoped) |

#### Admin commands (operator / privileged)

Emergency and lifecycle controls. No token required — these are inherently
manual, loud, and recoverable.

| Command | Purpose | Retiring |
|---|---|---|
| `kill` | Hard-terminate a daemon-managed agent. Emergency only. | — |
| `serve` | Launch the daemon. | — |
| `classify` | Manual task classification backfill. | — |
| `review-interpret` | Manual review-findings extraction. | — |
| `session-register` | Activity hook registration (experimental). | — |
| `activity` | Activity hook event (experimental). | — |

**(PR #375 § admin `stop`/`resume`/`stops` — superseded.)** See § Stop and
kill below.

#### Removed commands (v2)

| Command | Reason | Replacement |
|---|---|---|
| `sync` | Daemon constructs context internally; agents receive via stdin. | Daemon-internal functions. External callers use `task-list`/`task-get`/`read`/`pins`/`status`. |
| `task-claim` | Daemon claims internally; agents receive task context in prompts. | Daemon-internal `tasks::claim`. |
| `claim`/`release`/`renew`/`claims` | No verified daemon caller (see above). | Removed. `claims` module retained in `quorum-core` as reusable primitive. |
| `task-submit-external` | **(PR #375 — superseded.)** Passive execution removed entirely. | `task-create --review-pr N` for external review requests. |
| `task-update --status <s>` | Status-setting bypasses lifecycle. | `task-close` (public) for manual terminal close; `task-update --status cancelled` remains as the one exception. |
| `done` (alias) | Deprecated alias for `submit`. | `submit` (run-scoped). Alias removed, not hidden. |
| `stop` | **(PR #375 § cooperative stop/resume — superseded.)** Agent-directed stop polling removed. | Ordinary stop requests are messages (see § Stop and kill). |
| `resume` | Complement to `stop`; removed with it. | — |
| `stops` | List active stops; removed with `stop`. | — |
| `message` (daemon-routed) | Replaced by unified message delivery model. | Feed messages (`post`/`read`) + daemon stdin delivery. |

### Messages: daemon-delivered, non-interrupting

**(PR #375 § "Messages: durable, non-interrupting turns" — partially
superseded.)** The feed (`post`/`read`/`peek`) remains unchanged for external
agents. The managed delivery model is corrected:

**For daemon-managed agents,** messages are not delivered via `sync` polling
(sync is removed). The daemon delivers messages through the same stdin session
the agent is already running in, at safe boundaries:

1. **Targeting.** A message targets a current active run (by run ID or agent
   name) or all current runs of a given role (all workers, all R1s, all R2s,
   or all managed runs). The daemon resolves targeting at delivery time.
2. **Queuing.** Messages posted while an agent is in an active turn are queued
   by the daemon. They are not dropped, not delivered mid-turn.
3. **Delivery.** At the next safe boundary (agent finishes its current turn,
   or between turn-producing operations), the daemon delivers queued messages
   as a stdin turn via `AgentProc::feed_turn()`. This is the same mechanism
   already used for rework turns and Phase 4c message delivery.
4. **Per-recipient state.** Delivery is tracked per-run. A message delivered
   to run A does not mark it delivered for run B on the same task.
5. **Lifecycle-inert.** Message content never triggers a lifecycle transition.
   A message saying "please cancel task #42" is informational; only `task-
   update --status cancelled` or `task-close` actually cancels.

**Retained feed semantics.** External agents use `post`/`read`/`peek` as
before. Feed messages retain cursor-based at-least-once delivery, TTL expiry
(default 48h), and the monotonic `MAX(last_seq, ?)` cursor advance. The three
delivery states (undelivered/delivered/expired) are unchanged.

**Retention.** Feed messages retain their existing TTL model (default 48h,
configurable). Daemon message queue rows are swept with the normal `done`-task
reclamation cycle.

### Pins: standing prompt context with default expiry

**(PR #375 § "Pins: standing prompt context with TTL" — partially
superseded.)** The pin model is corrected:

- `quorum pin --agent <id> [--ttl <duration>] --body-stdin` — **default TTL
  is 24h** (not optional-non-expiring). If `--ttl` is omitted, `expires_at =
  now + 24h`. Explicit `--ttl` overrides the default. Explicit `--ttl 0` or
  `--no-expire` is available for permanent pins but is the exception, not the
  default.
- The `pinned` table gains a nullable `expires_at INTEGER` column. Pins with
  `expires_at IS NULL` are treated as permanent. Pins with `expires_at <= now`
  are filtered out of reads (same boundary as messages/claims).
- `sweep` reclaims expired pins (same pattern as messages).
- **Delivery to managed agents.** Pins do not depend on `sync` (which is
  removed). Active pins are injected into daemon-managed agent prompts at
  safe boundaries: included in the initial spawn prompt, and new/changed pins
  are delivered as stdin turns between agent turns (same mechanism as
  messages). External agents read pins via `quorum pins`.
- **Longer TTL must be explicit and bounded.** Any pin TTL longer than 24h
  requires explicit `--ttl <duration>`. There is no path to unbounded-by-
  default permanent pins.

**Schema migration:** additive — `ALTER TABLE pinned ADD COLUMN expires_at
INTEGER` (nullable, no default). Existing pins have `expires_at = NULL` and
are treated as permanent (grandfathered). New pins get `expires_at = now +
24h` by default. Forward-only, idempotent.

### Inspect: deep read-only troubleshooting

`quorum inspect` is a new public command that consolidates deep read-only
queries that today require multiple commands or direct DB access. It does not
replace `status` (which remains compact) or `tail` (which remains streaming).
Inspect is aware of retained artifacts (review findings, collection runs,
agent runs).

| Subcommand | Purpose | Current equivalent |
|---|---|---|
| `inspect task <id>` | Full task record + all notes + event history + agent runs + mailbox rows + review findings | `task-get` + `log --refs task#N` + manual DB queries |
| `inspect agent <name>` | Agent presence + all current/recent tasks + run history + message cursor positions | `roster` + `task-list --assignee` + manual DB queries |
| `inspect mailbox [--agent <name>]` | Unconsumed mailbox rows (optionally filtered by agent) | No public equivalent (daemon-internal `poll_unconsumed`) |
| `inspect db` | Schema version, row counts per table, WAL size, last sweep timestamp | Manual `PRAGMA` queries |

All `inspect` subcommands are read-only (no locks, no side effects, no
presence bump). Output is JSON. Exit codes follow the standard contract.

### Stop and kill

**(PR #375 § "Cooperative stop/resume is preserved, not replaced" —
superseded.)**

PR #375 preserved agent-directed cooperative stop/resume as separate admin
commands (`stop`/`resume`/`stops`) where agents poll `sync` for a stop
signal and cheap-poll for resume. This model is removed:

- **Ordinary stop requests are messages.** An operator or external agent
  wanting to halt a managed agent sends a message (via `post` with a
  `kind:stop` or similar convention). The daemon delivers it at the next safe
  boundary. The agent acts on it as content — there is no special `sync`-
  driven stop signal. This keeps the stop path inside the unified message
  delivery model rather than requiring a separate polling protocol.
- **`kill` is emergency termination.** Unchanged from v1: the CLI writes a
  `MailboxKind::Kill` row, and the daemon consumes it by SIGTERM then SIGKILL
  of the target agent process, slot release, and post-mortem ladder on any
  held task. Use for zombie workers, stuck processes, or emergency abort.
- **Self-update drain remains separate.** The `--self-update-drain` mechanism
  is orthogonal to agent stop/kill and is unchanged. See "Self-update (exit 75
  contract)" below for the staleness trigger and exit path.

Daemon scheduling pause/resume (pausing the daemon's spawn loop without
stopping individual agents) is **out of scope for v2** — drain covers the
"stop spawning new work" use case.

### Self-update (exit 75 contract)

`quorum serve` never patches itself in place. It exits with a reserved code,
`EXIT_SELF_UPDATE = 75`, and `scripts/serve-supervisor.sh` (or an equivalent
supervisor) treats that code as an upgrade signal: fetch
`origin/<self_update_branch>`, fast-forward merge, rebuild via
`./dev-install.sh`, and relaunch. Any other exit code propagates and stops the
supervisor loop — a crash is not an upgrade signal.

`base_branch` and `self_update_branch` have separate responsibilities.
`base_branch` selects the task/PR base used for worktree provisioning, PR
publication and validation, and merge targeting. `self_update_branch` selects
only the daemon build-staleness poll and the supervisor's fetch/rebuild source.
For example, `base_branch = "develop"` with `self_update_branch = "main"`
creates and merges task PRs against `develop` while rebuilding the daemon from
`main`.

For backward compatibility, when both the `--self-update-branch` CLI flag and
the `self_update_branch` config key are omitted, the self-update branch is the
fully resolved `base_branch`; a config that only sets `base_branch =
"develop"` therefore polls `develop`. An explicit CLI
`--self-update-branch` or config `self_update_branch` decouples the two.

The bundled supervisor resolves its rebuild branch from
`QUORUM_SELF_UPDATE_BRANCH`; it passes that branch to daemon staleness checks
as well as fetching it after exit 75. `QUORUM_BASE_BRANCH` remains a legacy
fallback only when `QUORUM_SELF_UPDATE_BRANCH` is unset, and `main` is used
when neither is set. A caller-supplied `--self-update-branch` takes precedence
over either environment variable.

`EXIT_SELF_UPDATE` has three supported triggers:

1. **Build staleness.** With `--self-update-drain`, the tick loop periodically
   (`sha_poll_interval_secs`, default 600 seconds) runs bounded
   `git ls-remote origin refs/heads/<self_update_branch>` outside DB work, in
   the directory selected by `--self-update-source-dir` (default:
   `repo_dir`). Supplying a source dir other than `repo_dir` keeps the
   staleness comparison scoped to that directory's remote; the poll never
   reads or compares against a different, non-quorum-managed repository
   layered on top of the configured one. When the
   remote self-update SHA does not match the running build SHA, it requests a
   self-update drain. An unavailable remote or an unidentifiable build SHA is
   logged and leaves the daemon serving.
2. **Schema too new.** A tick reporting `QuorumError::SchemaTooNew` means the
   on-disk DB is newer than the binary can read. The daemon cannot safely
   perform DB-backed cleanup, so it force-kills its in-flight
   worker/reviewer/planner/classifier processes and exits 75 for a rebuild
   and relaunch.
3. **Normal-tick merge.** When both `self_update_drain` and `self_repo` are
   configured, a successful merge performed by the normal tick merge executor
   requests the same self-update drain immediately after `MergeSucceeded`.

A self-update drain is bounded and shallow: ordinary worker/reviewer
provisioning respects the drain state, and the daemon drains its
worker/reviewer roster without waiting for their tasks to finish. The daemon
exits 75 when that roster becomes empty or `drain_timeout_secs` expires; at
timeout it force-kills the remaining worker/reviewer/planner/classifier slots.
Restart recovery then applies the normal durable lifecycle rules. This is
deliberately not a guarantee that every task reaches a terminal state before
handoff.

The supervisor handles exit 75 by fetching `origin/<self_update_branch>`,
fast-forwarding the checkout, running `./dev-install.sh` (with its bounded
build timeout), and relaunching. A failed fast-forward or build alerts and
relaunches the existing binary; its restart-thrash guard is bounded. Other
daemon exit codes propagate and stop the supervisor, so a crash is never
treated as an upgrade signal.

`scripts/serve-supervisor.sh` forwards its own `REPO_DIR` to the daemon as
`--self-update-source-dir` unless the caller already supplied that flag, so
the daemon's staleness poll stays aligned with the checkout the supervisor
fetches, merges, and rebuilds. The same precedence applies to
`--self-update-branch`: a caller-supplied value passes through unchanged.

Several supervisor processes sharing one checkout serialize the
fetch/fast-forward-merge/`dev-install.sh` sequence under a lock scoped to
that checkout's git dir (`flock(1)` on `.git/quorum-self-update.lock`, or a
pid-file fallback at `.git/quorum-self-update.lock.pid` — created via the
shell's own `noclobber` `O_CREAT|O_EXCL` open, not an external `mkdir`, whose
behavior on racing `EEXIST` is unreliable across coreutils implementations —
when `flock` is unavailable). Acquisition waits up to `QUORUM_BUILD_TIMEOUT` seconds
(default 300); on timeout, the supervisor alerts and relaunches the old
binary without fetching or building — it does not retry until a new
self-update exit signals again. A no-op fast-forward merge (another
supervisor already advanced the tree) still proceeds to `dev-install.sh` so
this supervisor installs and verifies the binary it is about to relaunch.

### Run identity and capability enforcement

**(PR #375 § "Run identity and capability enforcement" — superseded.)**

**Implementation path for per-run identity:**

1. `quorum serve` generates a unique 128-bit hex run ID for **each** spawned
   agent (worker or reviewer) and injects `QUORUM_RUN_ID=<id>` into that
   agent's environment.
2. The run ID is recorded in `agent_runs` with the `task_id` and `role`
   (worker/r1/r2) at spawn time. This is an existing table — no new table
   needed.
3. Run-scoped commands (`submit`, `react`) read `QUORUM_RUN_ID` from the
   environment. If absent → exit 2 ("this command requires a daemon-managed
   run"). If present, verify against `agent_runs`: the run must exist, be
   active, and the command must be valid for the run's task and role.
   Mismatched task/role → exit 2.
4. Public commands ignore `QUORUM_RUN_ID` entirely.
5. No daemon-wide shared token. No `daemon_lock.token` column. **(PR #375 §
   `daemon_lock` token column — superseded.)**

**Schema:** no new columns. `agent_runs` already stores `run_id`, `task_id`,
`role`, and `status`. The only change is that `run_id` values are injected
as env vars at spawn time and verified by run-scoped CLI commands.

### Compatibility and removal sequencing

**(PR #375 § "Compatibility and removal sequencing" — superseded.)**

The transition from v1 to v2 is **not** a flag day. Commands are removed
incrementally:

1. **Phase 1 (additive):** Add per-run `QUORUM_RUN_ID` generation and env
   injection to `serve`. Add `expires_at` column to `pinned` (default 24h).
   Add `inspect` command. Add `roster` as standalone. All v1 commands continue
   to work — no breakage.
2. **Phase 2 (soft removal):** `sync`,
   `stop`/`resume`/`stops`, and
   `message` emit a deprecation warning (stderr). `submit` and `react` accept
   both the old unscoped path and the new `QUORUM_RUN_ID` path.
   *Note:* `task-claim` and generic claims (`claim`/`release`/`renew`/`claims`)
   were hard-removed in PR #85 and PR #161 (skipped soft-removal).
3. **Phase 3 (hard removal):** Deprecated commands exit 2. `submit` and
   `react` require `QUORUM_RUN_ID`. `done` alias removed. `task-update
   --status` restricted to `cancelled` only.
4. **Phase 4 (cleanup):** Remove `status --agents` (replaced by `roster`).
   Remove the implicit passive-agent path from `submit`. Remove
   `task-submit-external` if it was ever added in a partial PR #375
   implementation.

Each phase is a separate PR. Phase 1 can ship immediately.

**DB migration is forward-only and idempotent** (one `ALTER TABLE pinned ADD
COLUMN expires_at INTEGER`, nullable). No data migration. The per-repo DB
remains disposable.

### Code paths being retired

| Path | File | What changes |
|---|---|---|
| `task-update --status open\|working\|in-review\|...` | `quorum/src/main.rs` (TaskUpdate handler) | Status field restricted to `cancelled` only; all other status transitions go through lifecycle events. |
| `done` alias on `submit` | `quorum/src/cli.rs:362` | `#[command(alias = "done")]` removed. |
| `status --agents` | `quorum/src/cli.rs:308`, `quorum/src/main.rs` | Flag removed; `roster` becomes standalone. |
| `sync` CLI command | `quorum/src/cli.rs`, `quorum/src/main.rs`, `quorum-core/src/sync.rs` | CLI entry point removed. `sync.rs` module retained in `quorum-core` for any internal daemon use. |
| `task-claim` CLI command | `quorum/src/cli.rs`, `quorum/src/main.rs` | **Hard-removed (PR #161).** `tasks::claim` retained as internal function. |
| Generic claims CLI (`claim`/`release`/`renew`/`claims`) | `quorum/src/cli.rs`, `quorum/src/main.rs` | **Hard-removed (PR #85).** `quorum-core/src/claims.rs` module retained. |
| `stop`/`resume`/`stops` CLI | `quorum/src/cli.rs`, `quorum/src/main.rs`, `quorum-core/src/control.rs` | CLI entry points removed. Stop requests become messages. |
| `message` CLI | `quorum/src/cli.rs`, `quorum/src/main.rs` | CLI entry point removed. Feed `post` + daemon stdin delivery replace it. |
| Passive-submit detection | `quorum/src/serve/mod.rs` (Phase 2) | Removed entirely (no passive execution). |
| `task-submit-external` | (if partially implemented from PR #375) | Removed. |

### Summary of new/changed schema

| Table | Change | Migration |
|---|---|---|
| `pinned` | Add `expires_at INTEGER` (nullable) | `ALTER TABLE pinned ADD COLUMN expires_at INTEGER` |

**(PR #375 § `daemon_lock` token column and `MailboxKind::ExternalSubmit` —
superseded.)** No `daemon_lock.token` column. No `ExternalSubmit` mailbox
kind. Per-run identity uses the existing `agent_runs` table without schema
changes.

### Invariants (new, in addition to the existing 11)

12. **Per-run capability gate.** `submit`, `react`, and note-only managed
    `task-update` require `QUORUM_RUN_ID` matching an active row in
    `agent_runs` for the correct `(task_id, role)`. Absent or mismatched →
    exit 2. The run ID is per-spawn, immutable, and dies with the agent
    process.
13. **Message content is lifecycle-inert.** No feed message body, kind, or
    ref field triggers a lifecycle transition. Lifecycle transitions happen
    only through the mailbox (consumed by the daemon) or direct CLI commands
    (`task-update --status cancelled`, `task-close`).
14. **Pin expiry defaults to 24h.** Pins without explicit `--ttl` expire
    after 24 hours. `pinned.expires_at <= now` means expired (same boundary
    as claims/messages). `pinned.expires_at IS NULL` means permanent
    (grandfathered or explicit `--no-expire`). Sweep reclaims expired pins.
15. **No passive execution.** External callers cannot claim, execute, review,
    or submit tasks. Task creation and annotation are the external interface;
    execution is daemon-only.

## Decisions & non-goals

- **Trusted-local, no rate limit** — a looping agent could spam `post`; deliberate for v1.
- **Single-writer throughput ceiling** — fine for a handful of agents. Implicit presence
  piggybacks on writes that already happen (no dedicated heartbeat write stream).
  `busy_timeout` is not a fairness guarantee.
- **Config handling:** missing file → built-in defaults (don't fail); malformed → **fail
  loud** (exit 3); `init` writes a default file.
- **Orphan temp files** from a crash between writing `--body-file` and invoking `quorum` are
  the agent's responsibility.
- **Local web dashboard:** `quorum web` is a separate, read-only loopback-only process,
  never part of `serve`. It exposes no mutation endpoints and does not authenticate or
  permit remote binding; remote delivery requires a separately designed secure transport.
  Each request opens, reads, and closes SQLite before responding. Dashboard task and run
  pages are bounded, stream reads are byte-capped, and `--log-dir` selects the daemon's
  configured log root. Without that override, the web process loads the repository's serve
  configuration and uses its `log_dir`, falling back to `~/.quorum/logs` only when unset.
  Opening an active run starts at the current end of `stream.jsonl` and follows newly appended
  provider records; recorded history is an explicit replay action. Provider start records are
  visible immediately and a later completion record with the same item identity replaces the
  in-progress row. The daemon uses a short cancellation-safe readiness poll for quiet Claude and
  Codex streams so one inactive turn cannot delay event draining for the remaining active slots
  by seconds; Grok retains its longer terminal-evidence window.
- **Out of scope (YAGNI, v1):** general auth · multi-machine coordination · remote HTTP/MCP server ·
  message editing · threads beyond `topic` · PR/review mirroring · cross-repo bus ·
  presence-based claim eviction · arbitrary-byte (BLOB) payloads · **agent-name uniqueness
  enforcement** (v1 is caller-owned first-use-wins; same id silently merges — a v2 could
  reject re-use of an active name from a different session, or hand out names itself).

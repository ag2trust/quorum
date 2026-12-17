//! Database connection setup: mandatory PRAGMAs + schema migration-on-open.
//!
//! Every connection applies the same PRAGMAs (they are per-connection in SQLite) and runs
//! [`migrate`] before use, so any short-lived `quorum` process self-heals the schema.

use crate::error::{QuorumError, Result};
use rusqlite::{Connection, Error as SqlErr, ErrorCode, Transaction, TransactionBehavior};
use std::path::Path;
use std::time::Duration;

/// Schema version this binary understands. Bump when adding a migration.
pub const SCHEMA_VERSION: i64 = 86;

/// SQLite per-connection busy timeout: how long the engine sleeps on a held lock before
/// returning `SQLITE_BUSY`. 5s comfortably absorbs the BUSY window of any single in-process
/// write while still keeping pathological deadlocks from hanging the CLI indefinitely.
/// Load-bearing invariant: tests in [`tests::pragmas_are_set`] pin the deployed value.
pub const BUSY_TIMEOUT_MS: u32 = 5000;

/// Bounded retry budget for the first-open WAL-mode switch (see [`set_journal_wal`]). The
/// engine's busy-timeout handler doesn't cover journal-mode changes, so we re-try in
/// userspace. 100 × 20ms ≈ 2s — enough headroom for concurrent first-opens without making a
/// pathological lock hold a single command indefinitely.
const WAL_RETRY_MAX: usize = 100;
const WAL_RETRY_SLEEP: Duration = Duration::from_millis(20);

/// The full schema. Every statement is idempotent (`IF NOT EXISTS`).
const SCHEMA_SQL: &str = include_str!("schema.sql");

/// Apply the mandatory per-connection PRAGMAs (see design spec §Concurrency & atomicity).
pub fn apply_pragmas(conn: &Connection) -> Result<()> {
    // busy_timeout MUST be first so every subsequent lock acquisition honors it.
    conn.pragma_update(None, "busy_timeout", BUSY_TIMEOUT_MS)?;
    apply_persistent_pragmas(conn)
}

/// Apply the PRAGMAs that follow `busy_timeout`. Kept separate so open can
/// perform its read-only schema compatibility check before the persistent WAL
/// switch without moving that check ahead of the mandatory timeout.
fn apply_persistent_pragmas(conn: &Connection) -> Result<()> {
    set_journal_wal(conn)?;
    conn.pragma_update(None, "synchronous", "NORMAL")?;
    Ok(())
}

/// Begin a `BEGIN IMMEDIATE` transaction with BUSY-aware error mapping.
///
/// `BEGIN IMMEDIATE` takes the database's write lock up-front, so racing writers serialize on
/// the lock instead of discovering the contention at commit time. A post-timeout SQLITE_BUSY
/// here maps to [`QuorumError::Busy`] (clean exit 3, stable detail) rather than a raw
/// `Db(rusqlite::Error)` — every write path in the engine exits with the same string for the
/// same condition.
pub fn begin_immediate(conn: &mut Connection) -> Result<Transaction<'_>> {
    conn.transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(map_sql_err)
}

/// Map a raw SQLite error: a post-timeout BUSY becomes [`QuorumError::Busy`] (exit 3 with
/// stable detail at the CLI boundary); anything else stays a generic DB error.
pub(crate) fn map_sql_err(e: rusqlite::Error) -> QuorumError {
    if let rusqlite::Error::SqliteFailure(f, _) = &e {
        if f.code == ErrorCode::DatabaseBusy {
            return QuorumError::Busy;
        }
    }
    QuorumError::Db(e)
}

/// Switch the database to WAL mode, retrying briefly on transient lock contention.
///
/// Switching journal mode requires that no other connection is mid-switch, and the SQLite
/// busy-timeout handler does NOT cover journal-mode changes — so under concurrent
/// first-creation the switch can return `SQLITE_BUSY`/`SQLITE_LOCKED` even with the timeout
/// set. WAL is persistent on the file, so this race exists only on the very first switch;
/// a bounded retry resolves it. Subsequent opens see WAL already set (a no-op, no lock).
fn set_journal_wal(conn: &Connection) -> Result<()> {
    set_journal_wal_with(conn, WAL_RETRY_MAX, WAL_RETRY_SLEEP)
}

/// Inner: parameterized retry. Production uses (100, 20ms) → ~2s budget. Tests use tiny
/// values to deterministically hit the `Err(Busy)` exhaustion branch in <50ms without
/// changing the runtime semantics — extracting the constants is the smallest refactor that
/// makes the exhaustion path reachable from a unit test.
fn set_journal_wal_with(
    conn: &Connection,
    max_retries: usize,
    sleep: std::time::Duration,
) -> Result<()> {
    for _ in 0..max_retries {
        match conn.query_row("PRAGMA journal_mode=WAL", [], |r| r.get::<_, String>(0)) {
            Ok(mode) if mode.eq_ignore_ascii_case("wal") => return Ok(()),
            Ok(_) => {} // not yet WAL (another switch in flight) — retry
            Err(SqlErr::SqliteFailure(e, _))
                if matches!(e.code, ErrorCode::DatabaseBusy | ErrorCode::DatabaseLocked) => {}
            Err(e) => return Err(e.into()),
        }
        std::thread::sleep(sleep);
    }
    Err(QuorumError::Busy)
}

/// Migration outcome: what version the DB was at before this binary opened it, and what
/// version it is now. Returned by [`migrate`] so callers (e.g. `quorum init`) can report
/// whether a retrofit happened.
pub struct MigrateResult {
    pub migrated_from: i64,
    pub schema_version: i64,
}

/// Open the store at `path`, refusing an unsupported newer schema before applying
/// any persistent PRAGMA, then applying PRAGMAs and running migrations. The
/// returned connection is ready for use.
pub fn open(path: &Path) -> Result<Connection> {
    let conn = Connection::open(path)?;
    conn.pragma_update(None, "busy_timeout", BUSY_TIMEOUT_MS)?;
    ensure_schema_supported(&conn)?;
    apply_persistent_pragmas(&conn)?;
    migrate(&conn)?;
    Ok(conn)
}

/// Like [`open`], but also returns the migration outcome so callers can report what changed.
pub fn open_init(path: &Path) -> Result<(Connection, MigrateResult)> {
    let conn = Connection::open(path)?;
    conn.pragma_update(None, "busy_timeout", BUSY_TIMEOUT_MS)?;
    ensure_schema_supported(&conn)?;
    apply_persistent_pragmas(&conn)?;
    let info = migrate(&conn)?;
    Ok((conn, info))
}

/// Read the on-disk version and reject unsupported schemas without changing
/// connection or database state. This must run before
/// [`apply_persistent_pragmas`]: switching `journal_mode` to WAL is persistent
/// and would otherwise mutate a newer database that this binary has no
/// authority to open.
fn ensure_schema_supported(conn: &Connection) -> Result<i64> {
    let current: i64 = conn.query_row("PRAGMA user_version", [], |row| row.get(0))?;
    if current > SCHEMA_VERSION {
        return Err(QuorumError::SchemaTooNew {
            db: current,
            bin: SCHEMA_VERSION,
        });
    }
    Ok(current)
}

/// Bring the on-disk schema up to [`SCHEMA_VERSION`].
///
/// Forward-only and idempotent. Runs under `BEGIN IMMEDIATE` so concurrent first-runs are
/// safe. Refuses (fails loud) if the DB was written by a newer binary.
pub fn migrate(conn: &Connection) -> Result<MigrateResult> {
    let current = ensure_schema_supported(conn)?;
    if current == SCHEMA_VERSION {
        return Ok(MigrateResult {
            migrated_from: current,
            schema_version: SCHEMA_VERSION,
        });
    }
    // Foreign-key enforcement must be OFF while migrations run: the v57 rebuild DROPs
    // `role_assignments` while child tables (agent_runs, task_decompositions,
    // review_collection_runs, routing_attempts) hold FK references to it, which fails under
    // enforcement. rusqlite's bundled SQLite defaults `foreign_keys` ON, and `PRAGMA
    // foreign_keys` is a no-op inside a transaction, so the toggle must straddle the
    // `BEGIN IMMEDIATE` below. The v58 rebuilds (`decomposition_attempts`,
    // `token_usage_runs`) have no external FK children today, but reuse the same straddle
    // so future references would migrate safely. Capture the connection's prior state and
    // restore it on every exit path so we never leave enforcement disabled on a live
    // connection.
    let fk_prior: bool = conn.query_row("PRAGMA foreign_keys", [], |row| row.get(0))?;
    conn.pragma_update(None, "foreign_keys", false)?;
    let outcome = migrate_txn(conn, current, fk_prior);
    // Restore enforcement to the captured prior state regardless of success or failure, so a
    // failed migration never leaves enforcement disabled on a live connection. The integrity
    // guard runs INSIDE the transaction (see `migrate_txn`), not here, so a violation rolls
    // the migration back and leaves `user_version` unadvanced rather than committing v57 and
    // erroring only once.
    conn.pragma_update(None, "foreign_keys", fk_prior)?;
    outcome
}

/// Run the one atomic migration transaction. Foreign-key enforcement is disabled by the
/// caller before this runs (and restored after). SCHEMA_SQL is `CREATE TABLE IF NOT EXISTS`,
/// so it builds a fresh DB at the latest shape and is a no-op for existing tables — additive
/// column changes must therefore be ALTERed in below, guarded for idempotency since SQLite
/// has no `ADD COLUMN IF NOT EXISTS`. SCHEMA_VERSION is a compile-time constant
/// (injection-free). `BEGIN IMMEDIATE` keeps concurrent first-runs safe.
///
/// `fk_prior` is the enforcement state the caller captured: when it was ON, the closure runs
/// `PRAGMA foreign_key_check` as the final step (while the transaction is still
/// rollback-capable) and fails on any dangling reference, so the ROLLBACK path fires and
/// `user_version` stays at the prior version.
fn migrate_txn(conn: &Connection, current: i64, fk_prior: bool) -> Result<MigrateResult> {
    conn.execute_batch("BEGIN IMMEDIATE")?;
    let run = || -> Result<()> {
        conn.execute_batch(SCHEMA_SQL)?;
        if current < 2 && !column_exists(conn, "messages", "recipient")? {
            conn.execute("ALTER TABLE messages ADD COLUMN recipient TEXT", [])?;
        }
        // v3 = events table addition (new CREATE TABLE in SCHEMA_SQL — no ALTER needed).
        if current < 4 && !column_exists(conn, "tasks", "depends_on")? {
            // Issue #2: JSON array of task ids; NULL = no deps. Filled via task-create
            // --depends-on (validated at the boundary). The claim auto-pick and explicit
            // --task-id both gate on every dep being `closed`.
            conn.execute("ALTER TABLE tasks ADD COLUMN depends_on TEXT", [])?;
        }
        // v5 = control table addition (issue #6 emergency stop). New CREATE TABLE in
        // SCHEMA_SQL handles it on fresh DBs and upgrades alike — no ALTER needed.
        // v6 = review-as-task columns (issue #10): tasks.sticky_until + tasks.orig.
        if current < 6 && !column_exists(conn, "tasks", "sticky_until")? {
            conn.execute("ALTER TABLE tasks ADD COLUMN sticky_until INTEGER", [])?;
        }
        if current < 6 && !column_exists(conn, "tasks", "orig")? {
            conn.execute("ALTER TABLE tasks ADD COLUMN orig TEXT", [])?;
        }
        // v8 = persist agent tier (issue #82).
        if current < 8 && !column_exists(conn, "agents", "tier")? {
            conn.execute("ALTER TABLE agents ADD COLUMN tier TEXT", [])?;
        }
        // v9 = per-(task, project) branch allocations (issue #98). Net-new table — the
        // CREATE TABLE IF NOT EXISTS in SCHEMA_SQL handles fresh DBs and upgrades alike;
        // no ALTER needed.
        // v10 = agent-retirement state machine (issue #97). Two additive columns on
        // `agents`; both safe to apply to a populated table (pre-existing rows default to
        // `'active'` / NULL). Forward-only — once a row reaches `'retired'` it stays there.
        if current < 10 && !column_exists(conn, "agents", "retire_status")? {
            conn.execute(
                "ALTER TABLE agents ADD COLUMN retire_status TEXT NOT NULL DEFAULT 'active'",
                [],
            )?;
        }
        if current < 10 && !column_exists(conn, "agents", "retired_at")? {
            conn.execute("ALTER TABLE agents ADD COLUMN retired_at INTEGER", [])?;
        }
        // v11 = optional PostToolUse activity-hook stats (issue #101). Two net-new
        // tables (`agent_sessions`, `activity_events`) — the `CREATE TABLE IF NOT
        // EXISTS` in SCHEMA_SQL handles fresh DBs and upgrades alike; no ALTER
        // needed. EXPERIMENTAL / opt-in / stats-only — no existing query reads
        // these tables, so absence (or hook never installed) changes nothing.
        // v13 = M5 messaging + agent state: `journal.agent_state` column for daemon-
        // tracked agent reactions (blocked/failed/needs-info/note).
        if current < 13 && !column_exists(conn, "journal", "agent_state")? {
            conn.execute("ALTER TABLE journal ADD COLUMN agent_state TEXT", [])?;
        }
        // v14 = M6 logging: journal.cost_usd + journal.log_dir for live status display.
        if current < 14 && !column_exists(conn, "journal", "cost_usd")? {
            conn.execute(
                "ALTER TABLE journal ADD COLUMN cost_usd REAL NOT NULL DEFAULT 0.0",
                [],
            )?;
        }
        if current < 14 && !column_exists(conn, "journal", "log_dir")? {
            conn.execute("ALTER TABLE journal ADD COLUMN log_dir TEXT", [])?;
        }
        // v15 = M7 crash recovery: journal.pid, journal.pr, journal.rework_count
        // for process-group cleanup, PR tracking, and rework-limit enforcement
        // across daemon restarts.
        if current < 15 && !column_exists(conn, "journal", "pid")? {
            conn.execute("ALTER TABLE journal ADD COLUMN pid INTEGER", [])?;
        }
        if current < 15 && !column_exists(conn, "journal", "pr")? {
            conn.execute("ALTER TABLE journal ADD COLUMN pr INTEGER", [])?;
        }
        if current < 15 && !column_exists(conn, "journal", "rework_count")? {
            conn.execute(
                "ALTER TABLE journal ADD COLUMN rework_count INTEGER NOT NULL DEFAULT 0",
                [],
            )?;
        }
        // v16 = #190 instance-scoped recovery: journal.instance_id so a daemon
        // restart never kills/reclaims a sibling instance's in-flight workers.
        // Nullable — pre-v16 rows have NULL and recovery falls back to worktree-prefix
        // matching. Index accelerates the per-instance list_in_flight query. The
        // index is created here (not in SCHEMA_SQL) because SCHEMA_SQL runs BEFORE
        // this ALTER — an index on a not-yet-present column would fail there.
        if current < 16 {
            if !column_exists(conn, "journal", "instance_id")? {
                conn.execute("ALTER TABLE journal ADD COLUMN instance_id TEXT", [])?;
            }
            conn.execute(
                "CREATE INDEX IF NOT EXISTS journal_instance ON journal(instance_id)",
                [],
            )?;
        }
        // v17 = #228 durable, instance-independent approval record: the
        // `approvals` table lets a self-update-drain restart reconstruct
        // "merge this approved PR" from persisted state instead of stranding it.
        // Net-new table + index — the `CREATE TABLE IF NOT EXISTS` /
        // `CREATE INDEX IF NOT EXISTS` in SCHEMA_SQL (which runs above) handles
        // fresh DBs and upgrades alike, so no explicit ALTER is needed here.

        // v18 = per-repo DB refactor (2/3): strip repo columns from
        // task_branches and instance_id from journal. With one DB per repo,
        // these columns are dead. Recreate task_branches without `repo`;
        // recreate journal without `instance_id`.
        if current < 18 {
            // task_branches: drop `repo`, UNIQUE(task_id,repo) → UNIQUE(task_id),
            // UNIQUE(repo,branch) → UNIQUE(branch).
            if column_exists(conn, "task_branches", "repo")? {
                conn.execute_batch(
                    "CREATE TABLE task_branches_new (
                         id           INTEGER PRIMARY KEY AUTOINCREMENT,
                         task_id      INTEGER NOT NULL UNIQUE,
                         branch       TEXT NOT NULL UNIQUE,
                         worktree     TEXT NOT NULL,
                         allocated_by TEXT NOT NULL,
                         allocated_at INTEGER NOT NULL
                     );
                     INSERT INTO task_branches_new(id, task_id, branch, worktree, allocated_by, allocated_at)
                         SELECT id, task_id, branch, worktree, allocated_by, allocated_at
                         FROM task_branches;
                     DROP TABLE task_branches;
                     ALTER TABLE task_branches_new RENAME TO task_branches;
                     CREATE INDEX IF NOT EXISTS task_branches_task ON task_branches(task_id);",
                )?;
            }
            // journal: drop `instance_id` + its index.
            if column_exists(conn, "journal", "instance_id")? {
                conn.execute("DROP INDEX IF EXISTS journal_instance", [])?;
                // Build the SELECT dynamically: `expected_signal` was never
                // added via ALTER (only in SCHEMA_SQL) so pre-v17 upgrades
                // may lack it. Use NULL in that case.
                let has_expected_signal = column_exists(conn, "journal", "expected_signal")?;
                let es_expr = if has_expected_signal {
                    "expected_signal"
                } else {
                    "NULL"
                };
                conn.execute_batch(&format!(
                    "CREATE TABLE journal_new (
                         agent           TEXT PRIMARY KEY,
                         role            TEXT NOT NULL,
                         task_id         INTEGER,
                         session_id      TEXT NOT NULL,
                         worktree        TEXT,
                         branch          TEXT,
                         phase           TEXT NOT NULL,
                         expected_signal TEXT,
                         cost_tokens     INTEGER NOT NULL DEFAULT 0,
                         agent_state     TEXT,
                         cost_usd        REAL NOT NULL DEFAULT 0.0,
                         log_dir         TEXT,
                         pid             INTEGER,
                         pr              INTEGER,
                         rework_count    INTEGER NOT NULL DEFAULT 0,
                         updated_at      INTEGER NOT NULL
                     );
                     INSERT INTO journal_new(agent, role, task_id, session_id, worktree, branch,
                         phase, expected_signal, cost_tokens, agent_state, cost_usd, log_dir,
                         pid, pr, rework_count, updated_at)
                         SELECT agent, role, task_id, session_id, worktree, branch,
                             phase, {es_expr}, cost_tokens, agent_state, cost_usd, log_dir,
                             pid, pr, rework_count, updated_at
                         FROM journal;
                     DROP TABLE journal;
                     ALTER TABLE journal_new RENAME TO journal;"
                ))?;
            }
        }
        // v19 = single-daemon-per-DB guard. Net-new `daemon_lock` table — the
        // `CREATE TABLE IF NOT EXISTS` in SCHEMA_SQL handles fresh DBs and
        // upgrades alike; no ALTER needed.

        // v20 = lifecycle columns on tasks: author, reviewer, rework_round,
        // review_only. Additive — pre-existing rows default to NULL/0.
        if current < 20 {
            if !column_exists(conn, "tasks", "author")? {
                conn.execute("ALTER TABLE tasks ADD COLUMN author TEXT", [])?;
            }
            if !column_exists(conn, "tasks", "reviewer")? {
                conn.execute("ALTER TABLE tasks ADD COLUMN reviewer TEXT", [])?;
            }
            if !column_exists(conn, "tasks", "rework_round")? {
                conn.execute(
                    "ALTER TABLE tasks ADD COLUMN rework_round INTEGER NOT NULL DEFAULT 0",
                    [],
                )?;
            }
            if !column_exists(conn, "tasks", "review_only")? {
                conn.execute(
                    "ALTER TABLE tasks ADD COLUMN review_only INTEGER NOT NULL DEFAULT 0",
                    [],
                )?;
            }
        }
        // v23 = R2 review audits (#92): `review_audits` table (net-new, via
        // SCHEMA_SQL) + `agent_runs.sub_role` to distinguish R2 from R1 runs.
        if current < 23 && !column_exists(conn, "agent_runs", "sub_role")? {
            conn.execute("ALTER TABLE agent_runs ADD COLUMN sub_role TEXT", [])?;
        }
        // v24 = #125 automatic post-merge review analytics collector: additive
        // columns on `review_findings` for addressed-status + evidence ids +
        // collector model/version, plus the net-new `review_collection_runs`
        // table (via SCHEMA_SQL) for per-PR audit rows.
        //
        // v25 = #127 crash-safe collector retry: net-new `review_interpret_jobs`
        // table as a durable retry queue with attempt/backoff state. The table
        // is created by SCHEMA_SQL above (CREATE TABLE IF NOT EXISTS) — no
        // ALTER needed. Splitting v25 from v24 is load-bearing: origin/main
        // already shipped SCHEMA_VERSION=24, so a live daemon DB at
        // user_version=24 would short-circuit `migrate` (see the early return
        // above at `current == SCHEMA_VERSION`) and never run SCHEMA_SQL,
        // leaving the new table absent. Bumping to 25 forces the SCHEMA_SQL
        // pass on those DBs and the CREATE TABLE IF NOT EXISTS lands the
        // table cleanly (invariant #8 — repo-vs-running-file drift).
        if current < 24 {
            if !column_exists(conn, "review_findings", "addressed_status")? {
                conn.execute(
                    "ALTER TABLE review_findings ADD COLUMN addressed_status TEXT",
                    [],
                )?;
            }
            if !column_exists(conn, "review_findings", "evidence_ids")? {
                conn.execute(
                    "ALTER TABLE review_findings ADD COLUMN evidence_ids TEXT",
                    [],
                )?;
            }
            if !column_exists(conn, "review_findings", "collector_model")? {
                conn.execute(
                    "ALTER TABLE review_findings ADD COLUMN collector_model TEXT",
                    [],
                )?;
            }
            if !column_exists(conn, "review_findings", "collector_version")? {
                conn.execute(
                    "ALTER TABLE review_findings ADD COLUMN collector_version TEXT",
                    [],
                )?;
            }
        }
        // v26 = daemon-issued run capabilities (#130). Net-new
        // `run_capabilities` table via SCHEMA_SQL — no ALTER needed. Landing at
        // v26 (not v25) because main already shipped SCHEMA_VERSION=25 for the
        // post-merge review analytics collector (#127), and the `current ==
        // SCHEMA_VERSION` early-return above short-circuits SCHEMA_SQL — a live
        // DB stopped at user_version=25 would otherwise never see the new table.
        // v26 forces the migration path to run once.

        // v27 = prospective-only perf watermark (#158). Net-new
        // `perf_watermark` table via SCHEMA_SQL. On first migration past v26
        // we seed the single watermark row with the current unix timestamp —
        // every task that reached terminal status before this instant is
        // excluded from the default `quorum perf` report. INSERT OR IGNORE
        // is idempotent: re-running the migration (e.g. after a crash
        // between SCHEMA_SQL and the version stamp) never moves the boundary.
        if current < 27 {
            let now = crate::clock::now();
            conn.execute(
                "INSERT OR IGNORE INTO perf_watermark (id, watermark) VALUES (1, ?1)",
                [now],
            )?;
        }

        // v28 = mandatory dual-review approvals (#159). Recreate the approvals
        // table with a composite PK (pr_number, review_role) so R1 and R2
        // verdicts are stored independently. Existing single-row approvals
        // are migrated as role='r1'.
        if current < 28 {
            let has_old_approvals: bool = conn
                .query_row(
                    "SELECT count(*) > 0 FROM sqlite_master \
                     WHERE type='table' AND name='approvals'",
                    [],
                    |r| r.get(0),
                )
                .unwrap_or(false);
            if has_old_approvals && !column_exists(conn, "approvals", "review_role")? {
                conn.execute_batch(
                    "CREATE TABLE approvals_v28 (
                        pr_number         INTEGER NOT NULL,
                        review_role       TEXT NOT NULL DEFAULT 'r1',
                        task_id           INTEGER NOT NULL,
                        author            TEXT NOT NULL,
                        reviewer          TEXT NOT NULL,
                        verdict           TEXT NOT NULL,
                        blocking_count    INTEGER NOT NULL,
                        approved_head_sha TEXT NOT NULL,
                        created_at        INTEGER NOT NULL,
                        PRIMARY KEY (pr_number, review_role)
                    );
                    INSERT OR IGNORE INTO approvals_v28
                        (pr_number, review_role, task_id, author, reviewer, verdict,
                         blocking_count, approved_head_sha, created_at)
                        SELECT pr_number, 'r1', task_id, author, reviewer, verdict,
                               blocking_count, approved_head_sha, created_at
                        FROM approvals;
                    DROP TABLE approvals;
                    ALTER TABLE approvals_v28 RENAME TO approvals;
                    CREATE INDEX IF NOT EXISTS approvals_task ON approvals(task_id);",
                )?;
            }
        }

        // v29 = durable crash-recovery budget (#163). Additive column on
        // `tasks`; pre-existing rows default to 0 (no prior recovery attempts).
        if current < 29 && !column_exists(conn, "tasks", "recovery_attempts")? {
            conn.execute(
                "ALTER TABLE tasks ADD COLUMN recovery_attempts INTEGER NOT NULL DEFAULT 0",
                [],
            )?;
        }

        // v30 = durable reviewer-provision attempt tracking (#190). Net-new
        // `reviewer_provision_attempts` table via SCHEMA_SQL — no ALTER needed.
        // Landing at v30 because main shipped SCHEMA_VERSION=29 for the
        // recovery_attempts column; a live DB at user_version=29 would
        // short-circuit SCHEMA_SQL and miss the new table.

        // v31 = per-run provider column on agent_runs (#194). NULL for
        // pre-existing rows (implies Claude, the only prior provider).
        if current < 31 && !column_exists(conn, "agent_runs", "provider")? {
            conn.execute("ALTER TABLE agent_runs ADD COLUMN provider TEXT", [])?;
        }

        // v32 = durable PR target persistence (#201). Net-new `pr_targets`
        // table via SCHEMA_SQL — no ALTER needed. Landing at v32 because
        // main shipped SCHEMA_VERSION=31; a live DB at user_version=31
        // would short-circuit SCHEMA_SQL and miss the new table.

        // v33 = daemon-owned R2 sampling decisions (#224 remediation).
        // This table is intentionally separate from task refs: refs can be
        // supplied and updated through agent-facing task commands, whereas a
        // sampled R2 skip is merge-gate authority. Landing at v33 forces live
        // v32 databases through SCHEMA_SQL so the net-new table is present.

        // v34 = bounded REVIEWING status projection (#239). The partial index
        // matches each durable status and newest-first order. Status reads at
        // most REVIEWING_TASK_LIMIT candidates per status before merging, rather
        // than sorting every historical review-only task. Bumping is required
        // for live v33 databases, where SCHEMA_SQL would otherwise be skipped.

        // v36 reconciles the two independently shipped v35 additions: bounded task
        // decomposition and authoritative existing-PR implementation intent. Check
        // every column so a database created by either v35 lineage gains the other.
        // The aggregate/member/attempt/cleanup
        // tables are created by SCHEMA_SQL. Task revisions are additive so a
        // populated database preserves every existing task at revision 1 with
        // no accepted edits.
        if current < 36 {
            if !column_exists(conn, "tasks", "revision")? {
                conn.execute(
                    "ALTER TABLE tasks ADD COLUMN revision INTEGER NOT NULL DEFAULT 1",
                    [],
                )?;
            }
            if !column_exists(conn, "tasks", "edit_count")? {
                conn.execute(
                    "ALTER TABLE tasks ADD COLUMN edit_count INTEGER NOT NULL DEFAULT 0",
                    [],
                )?;
            }
            // Nullable preserves every historical task as ordinary/review-only;
            // the CLI/core boundary validates writes on upgraded databases.
            if !column_exists(conn, "tasks", "continue_pr")? {
                conn.execute("ALTER TABLE tasks ADD COLUMN continue_pr INTEGER", [])?;
            }
        }

        // v37 persists an accepted bounded proposal across daemon restarts.
        // The reservation table is created by SCHEMA_SQL.
        if current < 37 && !column_exists(conn, "task_decompositions", "accepted_proposal_json")? {
            conn.execute(
                "ALTER TABLE task_decompositions ADD COLUMN accepted_proposal_json TEXT",
                [],
            )?;
        }

        // v36 = indexed corrupt terminal retry candidates (#270). The two
        // partial indexes are created by SCHEMA_SQL: one supports the daemon's
        // oldest-first bounded reconciliation batch, and one supports the
        // newest-first bounded status projection. A live v35 database must run
        // SCHEMA_SQL once so both indexes are materialized.

        // v38 repairs the split v36 lineages. Decomposition's v36 added optimistic
        // task-edit columns, while main's independently shipped v36 did not. A main
        // database could therefore be stamped v37 by the integration binary without
        // receiving either column. Guard each ALTER independently so every historical
        // shape converges without changing existing task data.
        if current < 38 {
            if !column_exists(conn, "tasks", "revision")? {
                conn.execute(
                    "ALTER TABLE tasks ADD COLUMN revision INTEGER NOT NULL DEFAULT 1",
                    [],
                )?;
            }
            if !column_exists(conn, "tasks", "edit_count")? {
                conn.execute(
                    "ALTER TABLE tasks ADD COLUMN edit_count INTEGER NOT NULL DEFAULT 0",
                    [],
                )?;
            }
        }

        // v39 makes decomposition cleanup crash-recoverable. SQLite cannot
        // alter a CHECK constraint, so rebuild the table under the same write
        // lock. Historical `complete` rows remain terminal; historical
        // `failed` rows become retryable pending work.
        if current < 39 {
            conn.execute_batch(
                "CREATE TABLE decomposition_cleanup_v39 (
                     graph_id       INTEGER NOT NULL REFERENCES task_decompositions(id),
                     task_id        INTEGER NOT NULL REFERENCES tasks(id),
                     artifact_kind  TEXT NOT NULL,
                     artifact_ref   TEXT NOT NULL,
                     state          TEXT NOT NULL DEFAULT 'pending'
                                          CHECK(state IN ('pending','running','done','exhausted')),
                     attempts       INTEGER NOT NULL DEFAULT 0,
                     last_error     TEXT,
                     updated_at     INTEGER NOT NULL,
                     PRIMARY KEY (graph_id, task_id, artifact_kind, artifact_ref)
                 );
                 INSERT INTO decomposition_cleanup_v39(
                     graph_id,task_id,artifact_kind,artifact_ref,state,attempts,last_error,updated_at)
                 SELECT graph_id,task_id,artifact_kind,artifact_ref,
                        CASE state WHEN 'complete' THEN 'done'
                                   WHEN 'failed' THEN 'pending' ELSE state END,
                        attempts,last_error,updated_at
                 FROM decomposition_cleanup;
                 DROP TABLE decomposition_cleanup;
                 ALTER TABLE decomposition_cleanup_v39 RENAME TO decomposition_cleanup;",
            )?;
        }

        // v40 binds a task-owned branch allocation to the immutable commit it
        // was provisioned from. Historical allocations remain NULL and are
        // deliberately ineligible for destructive branch discovery.
        if current < 40 && !column_exists(conn, "task_branches", "provenance_sha")? {
            conn.execute(
                "ALTER TABLE task_branches ADD COLUMN provenance_sha TEXT",
                [],
            )?;
        }

        // v41 persists the immutable PR head assigned to an exact reviewer
        // capability. Restart recovery must never infer review authority from
        // a mutable worktree checkout.
        if current < 41 {
            if !column_exists(conn, "agent_runs", "review_cap_run_id")? {
                conn.execute(
                    "ALTER TABLE agent_runs ADD COLUMN review_cap_run_id TEXT",
                    [],
                )?;
            }
            if !column_exists(conn, "agent_runs", "review_pr")? {
                conn.execute("ALTER TABLE agent_runs ADD COLUMN review_pr INTEGER", [])?;
            }
            if !column_exists(conn, "agent_runs", "review_head_sha")? {
                conn.execute("ALTER TABLE agent_runs ADD COLUMN review_head_sha TEXT", [])?;
            }
        }
        conn.execute(
            "CREATE UNIQUE INDEX IF NOT EXISTS agent_runs_review_cap
             ON agent_runs(review_cap_run_id) WHERE review_cap_run_id IS NOT NULL",
            [],
        )?;

        // v42 = durable weighted model routing. Net-new authority tables are created by
        // SCHEMA_SQL; these nullable links extend existing canonical evidence without
        // reinterpreting historical rows.
        if current < 42 {
            if !column_exists(conn, "agent_runs", "role_assignment_id")? {
                conn.execute("ALTER TABLE agent_runs ADD COLUMN role_assignment_id INTEGER REFERENCES role_assignments(id)", [])?;
            }
            if !column_exists(conn, "task_decompositions", "planner_assignment_id")? {
                conn.execute("ALTER TABLE task_decompositions ADD COLUMN planner_assignment_id INTEGER REFERENCES role_assignments(id)", [])?;
            }
            if !column_exists(conn, "review_collection_runs", "role_assignment_id")? {
                conn.execute("ALTER TABLE review_collection_runs ADD COLUMN role_assignment_id INTEGER REFERENCES role_assignments(id)", [])?;
            }
            conn.execute_batch(
                "CREATE INDEX IF NOT EXISTS agent_runs_role_assignment
                     ON agent_runs(role_assignment_id);
                 CREATE INDEX IF NOT EXISTS review_collection_runs_role_assignment
                     ON review_collection_runs(role_assignment_id);
                 CREATE INDEX IF NOT EXISTS task_decompositions_planner_assignment
                     ON task_decompositions(planner_assignment_id);",
            )?;
        }

        // v43 adds dormant durable review follow-up batches and artifacts via
        // SCHEMA_SQL. The run-count column is additive; historical collection
        // rows retain the default zero without reinterpretation or backfill.
        if current < 43 && !column_exists(conn, "review_collection_runs", "followup_count")? {
            conn.execute(
                "ALTER TABLE review_collection_runs ADD COLUMN followup_count INTEGER NOT NULL DEFAULT 0",
                [],
            )?;
        }
        // v44 adds dormant follow-up assessment aggregates and artifact
        // membership via SCHEMA_SQL. v45 adds counter-bound and membership-
        // immutability triggers, also via SCHEMA_SQL. v46 adds a durable,
        // irreversible membership seal. Existing assessments are sealed by
        // default; only the atomic materializer explicitly creates an open row.
        if current < 46 && !column_exists(conn, "review_followup_assessments", "membership_sealed")?
        {
            conn.execute(
                "ALTER TABLE review_followup_assessments
                 ADD COLUMN membership_sealed INTEGER NOT NULL DEFAULT 1
                 CHECK(membership_sealed IN (0,1))",
                [],
            )?;
        }
        if current < 46 {
            conn.execute_batch(
                "CREATE TRIGGER IF NOT EXISTS review_followup_membership_insert_unsealed
                 BEFORE INSERT ON review_followup_assessment_artifacts
                 WHEN NOT EXISTS (
                     SELECT 1 FROM review_followup_assessments
                     WHERE id=NEW.assessment_id AND membership_sealed=0
                       AND state='pending' AND active=0
                 )
                 BEGIN
                     SELECT RAISE(ABORT, 'follow-up assessment membership is sealed');
                 END;

                 CREATE TRIGGER IF NOT EXISTS review_followup_membership_no_unseal
                 BEFORE UPDATE OF membership_sealed ON review_followup_assessments
                 WHEN OLD.membership_sealed=1 AND NEW.membership_sealed!=1
                 BEGIN
                     SELECT RAISE(ABORT, 'follow-up assessment membership seal is irreversible');
                 END;",
            )?;
        }
        // v47 records daemon-owned terminal provenance without reinterpreting
        // history. Existing done rows remain NULL: refs.pr alone cannot prove
        // whether task-close represented a merge, an external fix, or obsolescence.
        // The column check deliberately extends through v48: v47 was also used
        // by PR #565 before main's completion-provenance migration landed, so
        // either v47 shape must converge safely when the lineages merge.
        if current < 48 && !column_exists(conn, "tasks", "completion_provenance")? {
            conn.execute(
                "ALTER TABLE tasks ADD COLUMN completion_provenance TEXT
                 CHECK(completion_provenance IS NULL
                       OR completion_provenance IN ('merged','manual'))",
                [],
            )?;
        }
        // Guarded core write APIs remain dormant until later daemon activation
        // work.

        // v48 bounds sweep's REFERENCES tasks(id) guards (task #395). Schema 46
        // and main's independently shipped v47 left six durable FK columns
        // unindexed; sweep_on_write runs inside every mutation's write
        // transaction and would otherwise scan each retained provenance table
        // once per candidate task. SCHEMA_SQL (which runs at the top of
        // migrate) declares the six indexes and rotating sweep cursor so fresh
        // DBs get them, but the v39 block below drops+recreates
        // `decomposition_cleanup` via a rename that also drops its indexes;
        // recreate every durable-ref index here so both fresh and upgraded
        // databases end up with the same shape. `CREATE INDEX IF NOT EXISTS`
        // is idempotent so re-running the migration (crash between blocks) is
        // safe. Bumping SCHEMA_VERSION to 48 is load-bearing: the
        // `current == SCHEMA_VERSION` early-return above short-circuits
        // SCHEMA_SQL, so a live DB stopped at either v47 lineage would
        // otherwise retain an incomplete schema.
        if current < 48 {
            conn.execute_batch(
                "CREATE INDEX IF NOT EXISTS decomposition_cleanup_task
                     ON decomposition_cleanup(task_id);
                 CREATE INDEX IF NOT EXISTS review_followup_batches_task
                     ON review_followup_batches(task_id);
                 CREATE INDEX IF NOT EXISTS review_followup_batches_source_task
                     ON review_followup_batches(source_task_id);
                 CREATE INDEX IF NOT EXISTS review_followup_artifacts_linked_task
                     ON review_followup_artifacts(linked_task_id)
                     WHERE linked_task_id IS NOT NULL;
                 CREATE INDEX IF NOT EXISTS review_followup_artifacts_created_task
                     ON review_followup_artifacts(created_task_id)
                     WHERE created_task_id IS NOT NULL;
                 CREATE INDEX IF NOT EXISTS review_followup_assessments_source_task
                     ON review_followup_assessments(source_task_id);",
            )?;
        }
        // v49 adds immutable responsibility-scoped routing-attempt evidence.
        // The table, assignment guard, immutability triggers, and read index are
        // all additive and created idempotently by SCHEMA_SQL above.

        // v50 backfills task #473's durable `daemon_parked_unsatisfiable` bit
        // and the distinct "cancelled — unsatisfiable" reason onto rows already
        // parked before this binary shipped. Without this, live examples
        // (#308/#309, #313/#314, #318, #421/#422 in ag2trust/quorum on
        // 2026-08-15) stay hidden from the BLOCKED disposition queue and
        // indistinguishable from recoverable failed-dep parks — the exact
        // operator symptom task #473 was opened to fix. Idempotent: the guard
        // requires the marker to be missing/false, so a re-run at v50 is a
        // no-op. Data-only backfill; no schema shape change.
        // Run through v51 as well: task #426 independently shipped v50 for
        // dormant-worker journal identity, so that lineage has not applied
        // main's v50 data migration. The UPDATE remains idempotent by marker.
        if current < 52 && column_exists(conn, "tasks", "depends_on")? {
            conn.execute(
                "UPDATE tasks
                 SET refs = json_set(
                         refs,
                         '$.daemon_parked_unsatisfiable', json('true'),
                         '$.daemon_parked_reason',
                         'dependency #' ||
                         (SELECT j.value FROM json_each(tasks.depends_on) j
                          JOIN tasks d ON d.id = j.value
                          WHERE d.status IN ('cancelled')
                          ORDER BY j.value LIMIT 1)
                         || ' is cancelled — unsatisfiable'
                     )
                 WHERE status='failed'
                   AND depends_on IS NOT NULL
                   AND json_valid(refs)
                   AND json_extract(refs, '$.daemon_parked')=1
                   -- Same rule as `upgrade_stale_recoverable_parks` in
                   -- sweep.rs: classifier-policy parks own their own
                   -- lifecycle (reason 'classifier declined', retry stays
                   -- in `failed` as a reclassification request) and must
                   -- not be relabeled as unsatisfiable-dep parks.
                   -- Diverging here would make behavior depend on upgrade
                   -- timing.
                   AND COALESCE(
                       json_extract(refs, '$.classifier_policy_parked'), 0
                   ) != 1
                   AND COALESCE(
                       json_extract(refs, '$.daemon_parked_unsatisfiable'), 0
                   ) != 1
                   AND EXISTS (
                       SELECT 1 FROM json_each(tasks.depends_on) j
                       JOIN tasks d ON d.id = j.value
                       WHERE d.status IN ('cancelled')
                   )",
                [],
            )?;
        }
        // v51 adds a durable cursor queue for bounded cancelled-dependency
        // reconciliation. The idempotent table is declared in SCHEMA_SQL;
        // repeat it here to make the versioned shape explicit.
        if current < 51 {
            conn.execute_batch(
                "CREATE TABLE IF NOT EXISTS cancelled_dependency_reconciliation (
                     cancelled_task_id INTEGER PRIMARY KEY REFERENCES tasks(id),
                     task_cursor       INTEGER NOT NULL DEFAULT 0,
                     updated_at        INTEGER NOT NULL
                 );",
            )?;
        }
        // v52 converges main's v50/v51 migrations with task #426's
        // independently shipped v50 dormant-worker journal identity. Fresh
        // databases receive these nullable columns from SCHEMA_SQL; guarded
        // ALTERs upgrade either published lineage without rewriting history.
        if current < 52 {
            if !column_exists(conn, "journal", "provider")? {
                conn.execute("ALTER TABLE journal ADD COLUMN provider TEXT", [])?;
            }
            if !column_exists(conn, "journal", "continuation_id")? {
                conn.execute("ALTER TABLE journal ADD COLUMN continuation_id TEXT", [])?;
            }
            if !column_exists(conn, "journal", "local_branch")? {
                conn.execute("ALTER TABLE journal ADD COLUMN local_branch TEXT", [])?;
            }
        }
        // v53 = authoritative nullable target-branch on tasks. Resolved to
        // the daemon-configured base before first execution; immutable once
        // populated. NULL preserves every historical task without reinterpreting.
        if current < 53 && !column_exists(conn, "tasks", "target_branch")? {
            conn.execute("ALTER TABLE tasks ADD COLUMN target_branch TEXT", [])?;
        }
        // v54 = durable, per-invocation token usage. Both new tables are
        // created idempotently by SCHEMA_SQL; historic agent runs remain
        // untouched and no usage is fabricated during migration.
        // v55 makes exhausted decomposition planning explicitly and boundedly
        // operator-retryable. Existing attempts belong to generation zero.
        if current < 55 {
            if !column_exists(conn, "task_decompositions", "operator_retry_count")? {
                conn.execute(
                    "ALTER TABLE task_decompositions
                     ADD COLUMN operator_retry_count INTEGER NOT NULL DEFAULT 0",
                    [],
                )?;
            }
            if !column_exists(conn, "decomposition_attempts", "retry_generation")? {
                conn.execute(
                    "ALTER TABLE decomposition_attempts
                     ADD COLUMN retry_generation INTEGER NOT NULL DEFAULT 0",
                    [],
                )?;
            }
        }
        // v56 = nullable per-task rework ceiling. Existing rows stay NULL and
        // fall back to the compiled REWORK_CAP, preserving historic behaviour;
        // the daemon stamps the configured value onto tasks at adoption,
        // immutable once populated. Renumbered from v55 during the merge with
        // main's independently shipped v55 (decomposition operator retries)
        // so both additive migrations converge without reinterpreting history.
        if current < 56 && !column_exists(conn, "tasks", "rework_cap")? {
            conn.execute("ALTER TABLE tasks ADD COLUMN rework_cap INTEGER", [])?;
        }
        // v57 widens the immutable role-assignment role check to admit the new
        // managed `arbiter` plan-review role. SQLite cannot ALTER a CHECK, so
        // the table is rebuilt in place. `migrate` disables foreign-key
        // enforcement around this transaction, so the DROP succeeds while the
        // child references (agent_runs, task_decompositions,
        // review_collection_runs, routing_attempts) keep their integer values
        // across the rename; `migrate` re-checks integrity afterward. The
        // rebuild is guarded on the stored constraint text, so it is a no-op on
        // a fresh DB (SCHEMA_SQL already created the widened table) and on any
        // re-run.
        if current < 57 {
            let role_check_admits_arbiter: i64 = conn.query_row(
                "SELECT COALESCE(MAX(sql LIKE '%''arbiter''%'), 1) FROM sqlite_master
                 WHERE type='table' AND name='role_assignments'",
                [],
                |row| row.get(0),
            )?;
            if role_check_admits_arbiter == 0 {
                // `routing_attempts_assignment_guard` (created by SCHEMA_SQL
                // above) references role_assignments by name. legacy_alter_table
                // keeps the DROP+RENAME from re-parsing that trigger body while
                // the table is transiently absent; foreign keys are already off.
                conn.pragma_update(None, "legacy_alter_table", true)?;
                conn.execute_batch(
                    "CREATE TABLE role_assignments_new (
                         id                  INTEGER PRIMARY KEY AUTOINCREMENT,
                         responsibility_key  TEXT NOT NULL UNIQUE,
                         task_id             INTEGER,
                         pr_number           INTEGER,
                         role                TEXT NOT NULL CHECK(role IN
                                                 ('classifier','planner','arbiter','worker','reviewer','collector')),
                         review_stage        TEXT CHECK(review_stage IN ('r1','r2')),
                         complexity          TEXT,
                         profile_id          TEXT NOT NULL,
                         provider            TEXT NOT NULL,
                         runner              TEXT NOT NULL,
                         model               TEXT NOT NULL,
                         effort              TEXT NOT NULL,
                         pool_key            TEXT NOT NULL,
                         policy_generation   TEXT NOT NULL,
                         created_at          INTEGER NOT NULL,
                         CHECK((role = 'reviewer' AND review_stage IS NOT NULL) OR
                               (role != 'reviewer' AND review_stage IS NULL))
                     );
                     INSERT INTO role_assignments_new
                         SELECT id,responsibility_key,task_id,pr_number,role,review_stage,
                                complexity,profile_id,provider,runner,model,effort,pool_key,
                                policy_generation,created_at
                         FROM role_assignments;
                     DROP TABLE role_assignments;
                     ALTER TABLE role_assignments_new RENAME TO role_assignments;
                     CREATE INDEX IF NOT EXISTS role_assignments_task ON role_assignments(task_id);
                     CREATE INDEX IF NOT EXISTS role_assignments_pr ON role_assignments(pr_number);",
                )?;
                conn.pragma_update(None, "legacy_alter_table", false)?;
            }
        }
        // v58 widens two immutable CHECK constraints: decomposition_attempts.kind admits
        // 'verdict' alongside ('proposal','provider','blocker','recovery'), and
        // token_usage_runs.purpose admits 'planner' and 'arbiter' alongside
        // ('worker','reviewer','classifier','collector'). SQLite cannot ALTER a CHECK, so each
        // table is rebuilt in place following the v57 role_assignments precedent. Each rebuild
        // is guarded on stored constraint text so it is a no-op on a fresh DB (SCHEMA_SQL
        // already created the widened tables) and on any re-run. Foreign-key enforcement is
        // disabled by the outer `migrate` straddle so DROPs succeed even where later work adds
        // FK children; the in-transaction `PRAGMA foreign_key_check` above rolls back if any
        // reference ends up dangling.
        if current < 58 {
            let kind_admits_verdict: i64 = conn.query_row(
                "SELECT COALESCE(MAX(sql LIKE '%''verdict''%'), 1) FROM sqlite_master
                 WHERE type='table' AND name='decomposition_attempts'",
                [],
                |row| row.get(0),
            )?;
            if kind_admits_verdict == 0 {
                conn.execute_batch(
                    "CREATE TABLE decomposition_attempts_new (
                         id              INTEGER PRIMARY KEY AUTOINCREMENT,
                         graph_id         INTEGER NOT NULL REFERENCES task_decompositions(id),
                         source_revision  INTEGER NOT NULL,
                         kind             TEXT NOT NULL CHECK(kind IN
                                              ('proposal','provider','blocker','recovery','verdict')),
                         ordinal          INTEGER NOT NULL,
                         retry_generation INTEGER NOT NULL DEFAULT 0
                                              CHECK(retry_generation BETWEEN 0 AND 2),
                         reason_code      TEXT NOT NULL,
                         summary          TEXT NOT NULL,
                         created_at       INTEGER NOT NULL,
                         UNIQUE (graph_id, source_revision, kind, ordinal)
                     );
                     INSERT INTO decomposition_attempts_new
                         SELECT id,graph_id,source_revision,kind,ordinal,retry_generation,
                                reason_code,summary,created_at
                         FROM decomposition_attempts;
                     DROP TABLE decomposition_attempts;
                     ALTER TABLE decomposition_attempts_new RENAME TO decomposition_attempts;",
                )?;
            }
            let purpose_admits_planner: i64 = conn.query_row(
                "SELECT COALESCE(MAX(sql LIKE '%''planner''%'), 1) FROM sqlite_master
                 WHERE type='table' AND name='token_usage_runs'",
                [],
                |row| row.get(0),
            )?;
            if purpose_admits_planner == 0 {
                conn.execute_batch(
                    "CREATE TABLE token_usage_runs_new (
                         id                       INTEGER PRIMARY KEY AUTOINCREMENT,
                         agent_run_id             INTEGER UNIQUE,
                         purpose                  TEXT NOT NULL CHECK(purpose IN
                                                      ('worker','reviewer','classifier','collector','planner','arbiter')),
                         pr_number                INTEGER,
                         provider                 TEXT NOT NULL,
                         model                    TEXT NOT NULL,
                         effort                   TEXT NOT NULL,
                         uncached_input_tokens    INTEGER NOT NULL DEFAULT 0,
                         cached_input_tokens      INTEGER NOT NULL DEFAULT 0,
                         cache_write_input_tokens INTEGER NOT NULL DEFAULT 0,
                         output_tokens            INTEGER NOT NULL DEFAULT 0,
                         reasoning_tokens         INTEGER NOT NULL DEFAULT 0,
                         recorded_at              INTEGER NOT NULL
                     );
                     INSERT INTO token_usage_runs_new
                         SELECT id,agent_run_id,purpose,pr_number,provider,model,effort,
                                uncached_input_tokens,cached_input_tokens,
                                cache_write_input_tokens,output_tokens,reasoning_tokens,
                                recorded_at
                         FROM token_usage_runs;
                     DROP TABLE token_usage_runs;
                     ALTER TABLE token_usage_runs_new RENAME TO token_usage_runs;
                     CREATE INDEX IF NOT EXISTS token_usage_runs_pr
                         ON token_usage_runs(pr_number);
                     CREATE INDEX IF NOT EXISTS token_usage_runs_recorded
                         ON token_usage_runs(recorded_at);",
                )?;
            }
        }
        // v59 = planner `submit_plan` MCP tool storage (`planner_submissions`). Net-new
        // table — the `CREATE TABLE IF NOT EXISTS` in SCHEMA_SQL (which runs above) handles
        // fresh DBs and upgrades alike; no ALTER needed.
        // v60 widens run_capabilities.role to admit 'planner' alongside
        // ('worker','reviewer'), so the daemon can issue a planner-scoped run capability
        // ahead of a `submit_plan` MCP call. SQLite cannot ALTER a CHECK, so the table is
        // rebuilt in place following the v57/v58 precedent. Guarded on stored constraint
        // text so it is a no-op on a fresh DB (SCHEMA_SQL already creates the widened
        // table) and on any re-run. No table holds a foreign key into run_capabilities, so
        // the rebuild has no dangling-reference risk.
        if current < 60 {
            let role_admits_planner: i64 = conn.query_row(
                "SELECT COALESCE(MAX(sql LIKE '%''planner''%'), 1) FROM sqlite_master
                 WHERE type='table' AND name='run_capabilities'",
                [],
                |row| row.get(0),
            )?;
            if role_admits_planner == 0 {
                conn.execute_batch(
                    "CREATE TABLE run_capabilities_new (
                         run_id      TEXT PRIMARY KEY,
                         task_id     INTEGER NOT NULL,
                         agent       TEXT NOT NULL,
                         role        TEXT NOT NULL CHECK(role IN ('worker','reviewer','planner')),
                         created_at  INTEGER NOT NULL,
                         revoked_at  INTEGER
                     );
                     INSERT INTO run_capabilities_new
                         SELECT run_id,task_id,agent,role,created_at,revoked_at
                         FROM run_capabilities;
                     DROP TABLE run_capabilities;
                     ALTER TABLE run_capabilities_new RENAME TO run_capabilities;
                     CREATE INDEX IF NOT EXISTS run_capabilities_agent
                         ON run_capabilities(agent) WHERE revoked_at IS NULL;",
                )?;
            }
        }
        // v61 = durable GitHub collaboration attempt, operation-outbox, and pending-review
        // publication-slot storage. These are net-new tables, so SCHEMA_SQL's idempotent
        // CREATE TABLE / constraint indexes handle both fresh databases and v60 upgrades.
        // This migration intentionally adds no executor, claim, MCP, or GitHub behavior.

        // v62 = canonical GitHub operation immutability plus reconciliation of the retired
        // parallel-v61 table family. The legacy tables were never backed by an executor, so
        // only the exact empty pair is safe to remove. A partial pair or any row fails before
        // dropping anything: durable attempt/operation identities must never be discarded.
        if current < 62 {
            let legacy_attempts_present = table_exists(conn, "collaboration_attempts")?;
            let legacy_operations_present = table_exists(conn, "github_operations")?;
            match (legacy_attempts_present, legacy_operations_present) {
                (false, false) => {}
                (true, true) => {
                    let legacy_attempts_have_rows = conn
                        .prepare("SELECT 1 FROM collaboration_attempts LIMIT 1")?
                        .exists([])?;
                    let legacy_operations_have_rows = conn
                        .prepare("SELECT 1 FROM github_operations LIMIT 1")?
                        .exists([])?;
                    if legacy_attempts_have_rows || legacy_operations_have_rows {
                        return Err(QuorumError::Db(rusqlite::Error::SqliteFailure(
                            rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_CONSTRAINT),
                            Some(
                                "legacy v61 collaboration storage contains rows; refusing to remove it"
                                    .into(),
                            ),
                        )));
                    }
                    // Drop the child first. SQLite drops indexes and triggers owned by each table.
                    conn.execute_batch(
                        "DROP TABLE github_operations;
                         DROP TABLE collaboration_attempts;",
                    )?;
                }
                _ => {
                    return Err(QuorumError::Db(rusqlite::Error::SqliteFailure(
                        rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_CONSTRAINT),
                        Some(
                            "legacy v61 collaboration storage is incomplete; refusing to remove it"
                                .into(),
                        ),
                    )));
                }
            }
            conn.execute_batch(
                "CREATE TRIGGER IF NOT EXISTS github_agent_operations_request_immutable
                 BEFORE UPDATE OF operation_id, client_request_id, attempt_id, created_by_run_id,
                                  task_id, agent, role, pr_number, head_sha, kind, request_json,
                                  github_marker, created_at ON github_agent_operations
                 BEGIN
                     SELECT RAISE(ABORT, 'github operation request is immutable after enqueue');
                 END;",
            )?;
        }
        // v63 persists the daemon-resolved provider-turn binding for every
        // newly admitted collaboration attempt. Existing rows deliberately
        // remain NULL rather than receiving a guessed continuation; that
        // makes legacy resumptions fail closed until a new attempt is issued.
        if current < 63 {
            if !column_exists(conn, "github_collaboration_attempts", "turn_provider")? {
                conn.execute(
                    "ALTER TABLE github_collaboration_attempts ADD COLUMN turn_provider TEXT",
                    [],
                )?;
            }
            if !column_exists(
                conn,
                "github_collaboration_attempts",
                "turn_continuation_id",
            )? {
                conn.execute(
                    "ALTER TABLE github_collaboration_attempts
                     ADD COLUMN turn_continuation_id TEXT",
                    [],
                )?;
            }
            if !column_exists(conn, "github_collaboration_attempts", "pending_turn_json")? {
                conn.execute(
                    "ALTER TABLE github_collaboration_attempts ADD COLUMN pending_turn_json TEXT",
                    [],
                )?;
            }
        }
        // v64 = outbox revalidation / claim-sentinel columns on
        // `github_agent_operations`, plus the guarded active-claim partial
        // UNIQUE index the claim child will enforce. SCHEMA_SQL creates the
        // index unconditionally (IF NOT EXISTS), but SQLite's CREATE TABLE
        // IF NOT EXISTS is a no-op for the existing table, so each new column
        // must be ALTERed in. The `active` sentinel is NOT NULL with DEFAULT 0
        // so existing v61-vintage rows backfill to inactive without touching
        // any of the immutable request columns the row trigger guards.
        if current < 64 {
            for (col, ddl) in [
                (
                    "lifecycle_generation",
                    "ALTER TABLE github_agent_operations ADD COLUMN \
                     lifecycle_generation INTEGER",
                ),
                (
                    "reviewer_launch_sha",
                    "ALTER TABLE github_agent_operations ADD COLUMN \
                     reviewer_launch_sha TEXT",
                ),
                (
                    "group_key",
                    "ALTER TABLE github_agent_operations ADD COLUMN group_key TEXT",
                ),
                (
                    "claimed_at",
                    "ALTER TABLE github_agent_operations ADD COLUMN claimed_at INTEGER",
                ),
                (
                    "execution_started_at",
                    "ALTER TABLE github_agent_operations ADD COLUMN \
                     execution_started_at INTEGER",
                ),
                (
                    "active",
                    "ALTER TABLE github_agent_operations ADD COLUMN active \
                     INTEGER NOT NULL DEFAULT 0 CHECK(active IN (0,1))",
                ),
            ] {
                if !column_exists(conn, "github_agent_operations", col)? {
                    conn.execute(ddl, [])?;
                }
            }
            // The partial UNIQUE index references `active`, so it must be
            // created after the ALTER above rather than in SCHEMA_SQL, which
            // executes before any migration block. `IF NOT EXISTS` keeps
            // re-runs idempotent on already-migrated databases.
            conn.execute_batch(
                "CREATE UNIQUE INDEX IF NOT EXISTS github_agent_operations_one_active
                     ON github_agent_operations(operation_id) WHERE active = 1;",
            )?;
            // v62's trigger predates the revalidation snapshots. Replace it
            // after adding the v64 columns so upgraded databases enforce the
            // same immutable request boundary as fresh databases.
            conn.execute_batch(
                "DROP TRIGGER IF EXISTS github_agent_operations_request_immutable;
                 CREATE TRIGGER github_agent_operations_request_immutable
                 BEFORE UPDATE OF operation_id, client_request_id, attempt_id, created_by_run_id,
                                  task_id, agent, role, pr_number, head_sha, kind, request_json,
                                  github_marker, lifecycle_generation, reviewer_launch_sha, group_key,
                                  created_at ON github_agent_operations
                 BEGIN
                     SELECT RAISE(ABORT, 'github operation request is immutable after enqueue');
                 END;",
            )?;
        }
        // v65 stores the configured route actually used by an alternate agent
        // run. Original-route and historical rows intentionally remain NULL;
        // the guarded attribution API that writes these fields lands separately.
        if current < 65 {
            if !column_exists(conn, "agent_runs", "configured_profile_id")? {
                conn.execute(
                    "ALTER TABLE agent_runs ADD COLUMN configured_profile_id TEXT",
                    [],
                )?;
            }
            if !column_exists(conn, "agent_runs", "configured_provider")? {
                conn.execute(
                    "ALTER TABLE agent_runs ADD COLUMN configured_provider TEXT",
                    [],
                )?;
            }
            if !column_exists(conn, "agent_runs", "configured_model")? {
                conn.execute(
                    "ALTER TABLE agent_runs ADD COLUMN configured_model TEXT",
                    [],
                )?;
            }
            if !column_exists(conn, "agent_runs", "configured_effort")? {
                conn.execute(
                    "ALTER TABLE agent_runs ADD COLUMN configured_effort TEXT",
                    [],
                )?;
            }
        }
        // v66 enforces at most one attributed alternate agent_run per
        // (role_assignment_id, configured_profile_id). Partial `WHERE
        // configured_profile_id IS NOT NULL` leaves every historical and
        // original-route row (all NULL today) outside the index, so the migration
        // is a no-op for existing rows. `CREATE UNIQUE INDEX IF NOT EXISTS` is
        // idempotent for re-run under the same migration transaction and matches
        // the shape SCHEMA_SQL applies to a fresh DB.
        if current < 66 {
            // v79 later widens this index to include `failed_agent_run_id`;
            // when migrating from a schema at or below v66 that column does
            // not yet exist, so create the v66-shaped index first and let the
            // v79 block below DROP+RECREATE it with the wider key.
            conn.execute_batch(
                "CREATE UNIQUE INDEX IF NOT EXISTS agent_runs_configured_route
                     ON agent_runs(role_assignment_id, configured_profile_id)
                     WHERE configured_profile_id IS NOT NULL",
            )?;
        }
        // v67 binds a freshly issued fallback capability to exactly one
        // attributed agent run. Legacy and ordinary capabilities intentionally
        // retain NULL, so this additive link neither rewrites history nor
        // changes their existing resolver behavior.
        if current < 67 {
            if !column_exists(conn, "run_capabilities", "agent_run_id")? {
                conn.execute(
                    "ALTER TABLE run_capabilities
                     ADD COLUMN agent_run_id INTEGER REFERENCES agent_runs(id)",
                    [],
                )?;
            }
            conn.execute_batch(
                "CREATE UNIQUE INDEX IF NOT EXISTS run_capabilities_agent_run
                     ON run_capabilities(agent_run_id)
                     WHERE agent_run_id IS NOT NULL",
            )?;
        }
        // v68 persists the classifier's accepted verdicts alongside the accepted
        // proposal so the Arbiter phase (which now follows classification) and a
        // restart inside it materialize from the classification that was actually
        // reviewed, never a re-run. Plain nullable TEXT like v37; the write bound
        // is enforced by `decomposition::accept_classifications`.
        if current < 68
            && !column_exists(conn, "task_decompositions", "accepted_classifications_json")?
        {
            conn.execute(
                "ALTER TABLE task_decompositions ADD COLUMN accepted_classifications_json TEXT",
                [],
            )?;
        }
        // v69 = restart-safe fallback launch intent. This is a net-new,
        // append-only table, so SCHEMA_SQL's idempotent CREATE TABLE handles
        // both fresh databases and upgrades from v68 without backfilling or
        // inferring any historical provider continuation.
        // v70 = nullable instance_id on daemon_lock. CREATE TABLE IF NOT EXISTS
        // is a no-op for an existing table, so the column must be ALTERed in.
        // Existing rows stay NULL (no backfill); the column_exists guard keeps
        // the ALTER idempotent under the migrate_txn write lock.
        if current < 70 && !column_exists(conn, "daemon_lock", "instance_id")? {
            conn.execute("ALTER TABLE daemon_lock ADD COLUMN instance_id TEXT", [])?;
        }
        // v71 backfills the immutable target branch only for children that are
        // still active members of a decomposition graph. Before v71,
        // materialization omitted the source target, so main-hotfix children
        // could incorrectly fall back to the configured base. NULL and empty
        // source targets retain the legacy fallback, and an already-populated
        // child target is never overwritten.
        if current < 71 && column_exists(conn, "task_decompositions", "source_task_id")? {
            conn.execute(
                "UPDATE tasks AS child
                 SET target_branch=(
                     SELECT source.target_branch
                     FROM task_graph_members member
                     JOIN task_decompositions graph ON graph.id=member.graph_id
                     JOIN tasks source ON source.id=graph.source_task_id
                     WHERE member.task_id=child.id
                       AND member.active=1
                       AND source.target_branch IS NOT NULL
                       AND source.target_branch!=''
                 )
                 WHERE child.target_branch IS NULL
                   AND EXISTS (
                       SELECT 1
                       FROM task_graph_members member
                       JOIN task_decompositions graph ON graph.id=member.graph_id
                       JOIN tasks source ON source.id=graph.source_task_id
                       WHERE member.task_id=child.id
                         AND member.active=1
                         AND source.target_branch IS NOT NULL
                         AND source.target_branch!=''
                   )",
                [],
            )?;
        }
        // v72 = per-attempt decomposition-eligibility + fewest-L rank columns.
        // Additive/observational; no backfill. `CREATE TABLE IF NOT EXISTS` in
        // SCHEMA_SQL is a no-op for existing tables, so each column must be
        // ALTERed in with a `column_exists` guard for idempotency.
        for column in [
            "eligible",
            "oversized_count",
            "max_oversized_cx",
            "total_children",
        ] {
            if current < 72 && !column_exists(conn, "decomposition_attempts", column)? {
                conn.execute(
                    &format!("ALTER TABLE decomposition_attempts ADD COLUMN {column} INTEGER"),
                    [],
                )?;
            }
        }
        if current < 72 && !column_exists(conn, "decomposition_attempts", "submission_id")? {
            conn.execute(
                "ALTER TABLE decomposition_attempts ADD COLUMN submission_id TEXT",
                [],
            )?;
        }
        // v73 marks generated decomposition children as terminal leaves. This is
        // additive: historic tasks remain ordinary roots, while new materialized
        // children opt into the one-level decomposition boundary explicitly.
        if current < 73 && !column_exists(conn, "tasks", "terminal_leaf")? {
            conn.execute(
                "ALTER TABLE tasks ADD COLUMN terminal_leaf INTEGER NOT NULL DEFAULT 0",
                [],
            )?;
        }
        // v74 persists the classified proposal payload alongside each per-attempt
        // eligibility record so the terminal-leaf best-attempt fallback can
        // materialize a prior attempt directly without re-running the planner or
        // classifier. Additive/observational; NULL on every historical row.
        if current < 74 && !column_exists(conn, "decomposition_attempts", "plan_snapshot_json")? {
            conn.execute(
                "ALTER TABLE decomposition_attempts ADD COLUMN plan_snapshot_json TEXT
                     CHECK(plan_snapshot_json IS NULL
                           OR length(CAST(plan_snapshot_json AS BLOB)) <= 131072)",
                [],
            )?;
        }
        // v75 indexes the durable planner submission lookup used by the facts
        // reader. Without a graph_id-leading index, a source with no submission
        // could scan retained submissions for unrelated graphs before its
        // bounded prefix/probe LIMIT applies.
        if current < 75 {
            conn.execute_batch(
                "CREATE INDEX IF NOT EXISTS planner_submissions_graph_id
                     ON planner_submissions(graph_id)",
            )?;
        }
        // v76 = durable branch synchronization rows. The table, its partial
        // active-pair unique index, and task-reference lookup index are new
        // schema objects, so SCHEMA_SQL creates them for fresh databases and
        // upgrades alike. No data backfill is needed.
        //
        // v77 = restart-safe bounded branch-sync CI waits. These additive
        // columns preserve the finite attempt budget, scheduled retry time,
        // and pre-network admission boundary across daemon restarts; the
        // partial due index keeps the scheduler's checks scan bounded.
        if current < 77 {
            if !column_exists(conn, "branch_syncs", "ci_attempts")? {
                conn.execute(
                    "ALTER TABLE branch_syncs
                     ADD COLUMN ci_attempts INTEGER NOT NULL DEFAULT 0
                     CHECK(ci_attempts >= 0)",
                    [],
                )?;
            }
            if !column_exists(conn, "branch_syncs", "ci_next_attempt_at")? {
                conn.execute(
                    "ALTER TABLE branch_syncs ADD COLUMN ci_next_attempt_at INTEGER",
                    [],
                )?;
            }
            if !column_exists(conn, "branch_syncs", "ci_wait_inflight")? {
                conn.execute(
                    "ALTER TABLE branch_syncs
                     ADD COLUMN ci_wait_inflight INTEGER NOT NULL DEFAULT 0
                     CHECK(ci_wait_inflight IN (0,1))",
                    [],
                )?;
            }
            conn.execute_batch(
                "CREATE INDEX IF NOT EXISTS branch_syncs_checks_due
                     ON branch_syncs(ci_next_attempt_at, updated_at, id)
                     WHERE active = 1 AND phase = 'checks'",
            )?;
        }
        // v78 indexes the second durable FK into agent_runs. Opportunistic
        // sweep probes this column for each bounded raw run candidate, so the
        // lookup must not scan the retained fallback-intent ledger. This is
        // v78 on develop because that line had already shipped schema v77
        // before the main hotfix was synchronized.
        if current < 78 {
            conn.execute_batch(
                "CREATE INDEX IF NOT EXISTS fallback_launch_intents_agent_run
                     ON fallback_launch_intents(agent_run_id)",
            )?;
        }
        // v79 keys fallback launch identity to the exact failed agent_run.
        // Before v79 the routing_attempts UNIQUE(role_assignment_id,
        // profile_id) collapsed a second same-profile failure into a replay of
        // the first attempt, and fallback_launch_intents.UNIQUE(responsibility
        // _key, routing_attempt_id) returned that first generation's intent,
        // whose stale worktree/head then failed `replay_matches`. v79 adds a
        // nullable `failed_agent_run_id` column to both tables and widens the
        // routing_attempts UNIQUE to include it, so a distinct failed run gets
        // its own attempt and its own fallback launch intent. Existing rows
        // grandfather to NULL and remain readable, immutable evidence.
        //
        // routing_attempts requires a table rebuild because the UNIQUE
        // constraint is inline (an implicit index) and SQLite cannot ALTER a
        // UNIQUE. Foreign-key enforcement is already disabled by the outer
        // `migrate` straddle; `fallback_launch_intents.routing_attempt_id`
        // preserves its integer values across the rename because the DROP+
        // RENAME does not renumber rows. The `no_update` and `no_delete`
        // triggers are recreated by SCHEMA_SQL when re-entering the migration,
        // but SCHEMA_SQL runs before this block, so re-issue them explicitly
        // here (their `IF NOT EXISTS` guard makes the recreation idempotent).
        if current < 79 && !column_exists(conn, "routing_attempts", "failed_agent_run_id")? {
            conn.pragma_update(None, "legacy_alter_table", true)?;
            conn.execute_batch(
                "CREATE TABLE routing_attempts_new (
                     id                    INTEGER PRIMARY KEY AUTOINCREMENT,
                     role_assignment_id    INTEGER NOT NULL REFERENCES role_assignments(id),
                     responsibility_key    TEXT NOT NULL,
                     profile_id            TEXT NOT NULL,
                     provider              TEXT NOT NULL,
                     runner                TEXT NOT NULL,
                     model                 TEXT NOT NULL,
                     effort                TEXT NOT NULL,
                     pool_key              TEXT NOT NULL,
                     policy_generation     TEXT NOT NULL,
                     failure_disposition   TEXT CHECK(failure_disposition IS NULL OR
                                               failure_disposition IN (
                                                   'provider-unavailable',
                                                   'profile-unavailable',
                                                   'retryable-same-route',
                                                   'non-failover',
                                                   'unclassified')),
                     failed_agent_run_id   INTEGER REFERENCES agent_runs(id),
                     recorded_at           INTEGER NOT NULL,
                     UNIQUE(role_assignment_id, profile_id, failed_agent_run_id)
                 );
                 INSERT INTO routing_attempts_new(
                     id, role_assignment_id, responsibility_key, profile_id, provider,
                     runner, model, effort, pool_key, policy_generation,
                     failure_disposition, failed_agent_run_id, recorded_at)
                     SELECT id, role_assignment_id, responsibility_key, profile_id, provider,
                            runner, model, effort, pool_key, policy_generation,
                            failure_disposition, NULL, recorded_at
                     FROM routing_attempts;
                 DROP TABLE routing_attempts;
                 ALTER TABLE routing_attempts_new RENAME TO routing_attempts;
                 CREATE INDEX IF NOT EXISTS routing_attempts_responsibility
                     ON routing_attempts(responsibility_key, id);
                 CREATE TRIGGER IF NOT EXISTS routing_attempts_assignment_guard
                 BEFORE INSERT ON routing_attempts
                 WHEN NOT EXISTS (
                     SELECT 1 FROM role_assignments AS assignment
                     WHERE assignment.id=NEW.role_assignment_id
                       AND assignment.responsibility_key=NEW.responsibility_key
                       AND assignment.pool_key=NEW.pool_key
                       AND assignment.policy_generation=NEW.policy_generation
                 )
                 BEGIN
                     SELECT RAISE(ABORT, 'routing attempt does not match role assignment');
                 END;
                 CREATE TRIGGER IF NOT EXISTS routing_attempts_no_update
                 BEFORE UPDATE ON routing_attempts
                 BEGIN
                     SELECT RAISE(ABORT, 'routing attempt evidence is immutable');
                 END;
                 CREATE TRIGGER IF NOT EXISTS routing_attempts_no_delete
                 BEFORE DELETE ON routing_attempts
                 BEGIN
                     SELECT RAISE(ABORT, 'routing attempt evidence is immutable');
                 END;",
            )?;
            conn.pragma_update(None, "legacy_alter_table", false)?;
        }
        if current < 79 && !column_exists(conn, "fallback_launch_intents", "failed_agent_run_id")? {
            conn.execute(
                "ALTER TABLE fallback_launch_intents
                     ADD COLUMN failed_agent_run_id INTEGER REFERENCES agent_runs(id)",
                [],
            )?;
        }
        // The alternate agent_run is likewise keyed by the failed run it
        // replaces. The v66 partial UNIQUE index that enforces one alternate
        // per (assignment, profile) is dropped and replaced by one that also
        // includes `failed_agent_run_id`, so distinct failed runs get their
        // own alternate row while legacy (assignment, profile) reuse remains
        // idempotent for NULL rows.
        if current < 79 && !column_exists(conn, "agent_runs", "failed_agent_run_id")? {
            conn.execute(
                "ALTER TABLE agent_runs
                     ADD COLUMN failed_agent_run_id INTEGER REFERENCES agent_runs(id)",
                [],
            )?;
        }
        if current < 79 {
            conn.execute_batch(
                "DROP INDEX IF EXISTS agent_runs_configured_route;
                 CREATE UNIQUE INDEX IF NOT EXISTS agent_runs_configured_route
                     ON agent_runs(role_assignment_id, configured_profile_id, failed_agent_run_id)
                     WHERE configured_profile_id IS NOT NULL;
                 CREATE INDEX IF NOT EXISTS fallback_launch_intents_failed_agent_run
                     ON fallback_launch_intents(failed_agent_run_id);
                 CREATE INDEX IF NOT EXISTS routing_attempts_failed_agent_run
                     ON routing_attempts(failed_agent_run_id);
                 CREATE INDEX IF NOT EXISTS agent_runs_failed_agent_run
                     ON agent_runs(failed_agent_run_id)",
            )?;
        }
        // v80 adds the owner-selected review-only/no-rework mode. Additive: every
        // historical row keeps `0`, so existing `--review-pr` tasks retain their
        // review + remediation lifecycle.
        if current < 80 && !column_exists(conn, "tasks", "no_rework")? {
            conn.execute(
                "ALTER TABLE tasks ADD COLUMN no_rework INTEGER NOT NULL DEFAULT 0",
                [],
            )?;
        }
        // v81 = recover_refs (new CREATE TABLE IF NOT EXISTS in SCHEMA_SQL; additive,
        // so fresh DBs and upgrades alike materialize it above — no ALTER needed).
        // v82 = planner_submission_calls, the per-call `submit_plan` ledger. Net-new
        // table — the `CREATE TABLE IF NOT EXISTS` in SCHEMA_SQL (which runs above)
        // handles fresh DBs and upgrades alike; no ALTER or backfill needed.
        // v83 records the provider error behind a reviewer provision strike. Additive:
        // existing rows keep their counts and read NULL, meaning no recorded error.
        if current < 83
            && !column_exists(conn, "reviewer_provision_attempts", "last_provider_error")?
        {
            conn.execute(
                "ALTER TABLE reviewer_provision_attempts ADD COLUMN last_provider_error TEXT",
                [],
            )?;
        }
        // v84 replaces global decomposition uniqueness with counted admission
        // (`max_active_graphs`, guarded inside BEGIN IMMEDIATE). Dropping the two
        // partial unique indexes is idempotent and keeps every graph row.
        if current < 84 {
            conn.execute_batch(
                "DROP INDEX IF EXISTS one_active_task_graph;
                 DROP INDEX IF EXISTS one_planning_freeze;",
            )?;
        }
        // v85 adds durable clone-workspace state to `task_branches`, the existing per-task
        // allocation row (sandboxed-workspace plan slice 9). Additive only: every historical
        // row keeps its branch/worktree data and reads NULL/0 defaults for the new fields
        // until a later slice writes them.
        if current < 85 && !column_exists(conn, "task_branches", "seeded_base_sha")? {
            conn.execute(
                "ALTER TABLE task_branches ADD COLUMN seeded_base_sha TEXT",
                [],
            )?;
        }
        if current < 85 && !column_exists(conn, "task_branches", "seeded_upstream_sha")? {
            conn.execute(
                "ALTER TABLE task_branches ADD COLUMN seeded_upstream_sha TEXT",
                [],
            )?;
        }
        if current < 85 && !column_exists(conn, "task_branches", "imported_head_sha")? {
            conn.execute(
                "ALTER TABLE task_branches ADD COLUMN imported_head_sha TEXT",
                [],
            )?;
        }
        if current < 85 && !column_exists(conn, "task_branches", "consecutive_rejections")? {
            conn.execute(
                "ALTER TABLE task_branches ADD COLUMN consecutive_rejections
                     INTEGER NOT NULL DEFAULT 0",
                [],
            )?;
        }
        if current < 85 && !column_exists(conn, "task_branches", "last_rule_code")? {
            conn.execute(
                "ALTER TABLE task_branches ADD COLUMN last_rule_code TEXT",
                [],
            )?;
        }
        // v86 records the daemon-seeded reviewer head SHA on the journal row, replacing
        // the workspace `git rev-parse HEAD` read in reviewer verdict recovery. Additive
        // and not backfilled: legacy rows read NULL, which recovery treats as "no
        // recoverable reviewed head" and answers with a fresh review.
        if current < 86 && !column_exists(conn, "journal", "seeded_head_sha")? {
            conn.execute("ALTER TABLE journal ADD COLUMN seeded_head_sha TEXT", [])?;
        }
        conn.execute_batch(&format!("PRAGMA user_version = {SCHEMA_VERSION}"))?;
        // Integrity safety net, run while the transaction is still rollback-capable. The v57
        // rebuild preserves ids/data via INSERT…SELECT, so no reference should dangle; if one
        // does (or a DB carried a pre-existing dangling reference), fail here so the ROLLBACK
        // below fires and `user_version` stays unadvanced — a later open re-attempts the
        // migration instead of taking the `current == SCHEMA_VERSION` early return over a
        // corrupt schema. `PRAGMA foreign_key_check` reports violations regardless of the
        // (disabled) enforcement pragma; gated on `fk_prior` so we only enforce integrity
        // when the connection itself would.
        if fk_prior {
            let mut check = conn.prepare("PRAGMA foreign_key_check")?;
            if check.exists([])? {
                return Err(QuorumError::Db(rusqlite::Error::SqliteFailure(
                    rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_CONSTRAINT_FOREIGNKEY),
                    Some("migration left dangling foreign-key references".into()),
                )));
            }
        }
        Ok(())
    };
    match run() {
        Ok(()) => match conn.execute_batch("COMMIT") {
            Ok(()) => Ok(MigrateResult {
                migrated_from: current,
                schema_version: SCHEMA_VERSION,
            }),
            Err(e) => {
                // A failing COMMIT (e.g. post-timeout SQLITE_BUSY) can leave the transaction
                // active; roll it back explicitly so the caller's `foreign_keys` restore is a
                // real connection-level pragma and not a silent no-op inside a live txn.
                let _ = conn.execute_batch("ROLLBACK");
                Err(map_sql_err(e))
            }
        },
        Err(e) => {
            let _ = conn.execute_batch("ROLLBACK");
            Err(e)
        }
    }
}

fn column_exists(conn: &Connection, table: &str, col: &str) -> Result<bool> {
    let mut stmt = conn.prepare("SELECT 1 FROM pragma_table_info(?1) WHERE name = ?2")?;
    Ok(stmt.exists(rusqlite::params![table, col])?)
}

fn table_exists(conn: &Connection, table: &str) -> Result<bool> {
    let mut stmt = conn.prepare("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?1")?;
    Ok(stmt.exists([table])?)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pragmas_are_set() {
        let dir = tempfile::tempdir().unwrap();
        let c = open(&dir.path().join("q.db")).unwrap();
        let jm: String = c
            .query_row("PRAGMA journal_mode", [], |r| r.get(0))
            .unwrap();
        assert_eq!(jm.to_lowercase(), "wal");
        let bt: i64 = c
            .query_row("PRAGMA busy_timeout", [], |r| r.get(0))
            .unwrap();
        assert_eq!(bt, i64::from(BUSY_TIMEOUT_MS));
    }

    #[test]
    fn migrate_creates_tables_idempotently() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("q.db");
        {
            let _ = open(&p).unwrap();
        }
        let c = open(&p).unwrap(); // second open must not error
        for t in [
            "agents",
            "messages",
            "cursors",
            "claims",
            "tasks",
            "branch_syncs",
            "errors",
            "events",
            "task_notes",
            "task_branches",
            "mailbox",
            "journal",
            "daemon_lock",
            "agent_runs",
            "token_usage_runs",
            "token_usage_run_tasks",
            "role_assignments",
            "routing_cursors",
            "routing_attempts",
            "fallback_launch_intents",
            "task_messages",
            "task_message_deliveries",
        ] {
            let n: i64 = c
                .query_row(
                    "SELECT count(*) FROM sqlite_master WHERE type='table' AND name=?1",
                    [t],
                    |r| r.get(0),
                )
                .unwrap();
            assert_eq!(n, 1, "table {t} missing");
        }
        // partial unique index exists
        let idx: i64 = c
            .query_row(
                "SELECT count(*) FROM sqlite_master WHERE type='index' AND name='claims_one_active'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(idx, 1);
        for column in [
            "configured_profile_id",
            "configured_provider",
            "configured_model",
            "configured_effort",
        ] {
            assert!(column_exists(&c, "agent_runs", column).unwrap());
        }
        assert!(column_exists(&c, "run_capabilities", "agent_run_id").unwrap());
        assert!(column_exists(&c, "daemon_lock", "instance_id").unwrap());
        assert!(column_exists(&c, "tasks", "terminal_leaf").unwrap());
        for column in [
            "eligible",
            "oversized_count",
            "max_oversized_cx",
            "total_children",
            "submission_id",
            "plan_snapshot_json",
        ] {
            assert!(
                column_exists(&c, "decomposition_attempts", column).unwrap(),
                "decomposition_attempts column {column} must exist after two opens"
            );
        }
        let v: i64 = c
            .query_row("PRAGMA user_version", [], |r| r.get(0))
            .unwrap();
        assert_eq!(v, SCHEMA_VERSION);
    }

    /// A v71 database (schema fixed at `PRAGMA user_version=71` before v72's
    /// eligibility columns landed) migrates forward on open. The migration
    /// must remain idempotent across a second open on the same file so a
    /// mid-migration crash or a supervisor restart never re-ALTERs an already
    /// migrated column.
    #[test]
    fn v71_to_v72_adds_nullable_eligibility_columns_and_is_idempotent() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("v71-eligibility.db");
        // First open lands the shipped SCHEMA_VERSION; wind PRAGMA back to 71
        // and drop the new columns so the v72 branch has to run.
        {
            let raw = Connection::open(&path).unwrap();
            apply_pragmas(&raw).unwrap();
            migrate(&raw).unwrap();
            raw.execute_batch(
                "ALTER TABLE decomposition_attempts DROP COLUMN eligible;
                 ALTER TABLE decomposition_attempts DROP COLUMN oversized_count;
                 ALTER TABLE decomposition_attempts DROP COLUMN max_oversized_cx;
                 ALTER TABLE decomposition_attempts DROP COLUMN total_children;
                 ALTER TABLE decomposition_attempts DROP COLUMN submission_id;
                 PRAGMA user_version=71;",
            )
            .unwrap();
        }
        let migrated = open(&path).unwrap();
        assert_eq!(
            migrated
                .query_row("PRAGMA user_version", [], |row| row.get::<_, i64>(0))
                .unwrap(),
            SCHEMA_VERSION
        );
        for column in [
            "eligible",
            "oversized_count",
            "max_oversized_cx",
            "total_children",
            "submission_id",
        ] {
            assert!(column_exists(&migrated, "decomposition_attempts", column).unwrap());
        }
        // Second open must not re-ALTER (idempotent).
        drop(migrated);
        let reopened = open(&path).unwrap();
        for column in [
            "eligible",
            "oversized_count",
            "max_oversized_cx",
            "total_children",
            "submission_id",
        ] {
            assert!(column_exists(&reopened, "decomposition_attempts", column).unwrap());
        }
    }

    /// A v79 database predates the review-only/no-rework mode. Upgrading adds
    /// `tasks.no_rework` with a zero default for existing rows (so historical
    /// `--review-pr` tasks keep remediation), and a second open is a no-op.
    #[test]
    fn v79_to_v80_adds_no_rework_column_idempotently() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("v79-no-rework.db");
        {
            let raw = Connection::open(&path).unwrap();
            apply_pragmas(&raw).unwrap();
            migrate(&raw).unwrap();
            raw.execute_batch(
                "INSERT INTO tasks(title, status, created_by, created_at, updated_at, review_only)
                     VALUES ('legacy review', 'in-review', 'owner', 1, 1, 1);
                 ALTER TABLE tasks DROP COLUMN no_rework;
                 PRAGMA user_version=79;",
            )
            .unwrap();
            assert!(!column_exists(&raw, "tasks", "no_rework").unwrap());
        }
        let migrated = open(&path).unwrap();
        assert_eq!(
            migrated
                .query_row("PRAGMA user_version", [], |row| row.get::<_, i64>(0))
                .unwrap(),
            SCHEMA_VERSION
        );
        assert!(column_exists(&migrated, "tasks", "no_rework").unwrap());
        let (review_only, no_rework): (i64, i64) = migrated
            .query_row(
                "SELECT review_only, no_rework FROM tasks WHERE title='legacy review'",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!((review_only, no_rework), (1, 0));
        drop(migrated);
        let reopened = open(&path).unwrap();
        assert!(column_exists(&reopened, "tasks", "no_rework").unwrap());
        assert_eq!(
            reopened
                .query_row("PRAGMA user_version", [], |row| row.get::<_, i64>(0))
                .unwrap(),
            SCHEMA_VERSION
        );
    }

    /// A v73 database (schema fixed at `PRAGMA user_version=73` before v74's
    /// per-attempt plan snapshot column landed) migrates forward on open and
    /// the ALTER stays idempotent across a second open on the same file.
    #[test]
    fn v73_to_v74_adds_nullable_plan_snapshot_column_and_is_idempotent() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("v73-plan-snapshot.db");
        {
            let raw = Connection::open(&path).unwrap();
            apply_pragmas(&raw).unwrap();
            migrate(&raw).unwrap();
            raw.execute_batch(
                "ALTER TABLE decomposition_attempts DROP COLUMN plan_snapshot_json;
                 PRAGMA user_version=73;",
            )
            .unwrap();
        }
        let migrated = open(&path).unwrap();
        assert_eq!(
            migrated
                .query_row("PRAGMA user_version", [], |row| row.get::<_, i64>(0))
                .unwrap(),
            SCHEMA_VERSION
        );
        assert!(column_exists(&migrated, "decomposition_attempts", "plan_snapshot_json").unwrap());
        drop(migrated);
        let reopened = open(&path).unwrap();
        assert!(column_exists(&reopened, "decomposition_attempts", "plan_snapshot_json").unwrap());
    }

    /// A v74 database predates the planner graph lookup index. Upgrade it in
    /// place without touching the durable planner submission history, and keep
    /// the index present on the next ordinary open too.
    #[test]
    fn v74_to_v75_adds_planner_submission_graph_index_idempotently() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("v74-planner-submission-index.db");
        {
            let raw = Connection::open(&path).unwrap();
            apply_pragmas(&raw).unwrap();
            migrate(&raw).unwrap();
            raw.execute_batch(
                "DROP INDEX planner_submissions_graph_id;
                 PRAGMA user_version=74;",
            )
            .unwrap();
        }

        let migrated = open(&path).unwrap();
        let index_exists: bool = migrated
            .query_row(
                "SELECT EXISTS(
                     SELECT 1 FROM sqlite_master
                     WHERE type='index' AND name='planner_submissions_graph_id'
                 )",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert!(index_exists);
        assert_eq!(
            migrated
                .query_row("PRAGMA user_version", [], |row| row.get::<_, i64>(0))
                .unwrap(),
            SCHEMA_VERSION
        );

        drop(migrated);
        let reopened = open(&path).unwrap();
        assert!(reopened
            .query_row(
                "SELECT EXISTS(
                         SELECT 1 FROM sqlite_master
                         WHERE type='index' AND name='planner_submissions_graph_id'
                     )",
                [],
                |row| row.get::<_, bool>(0),
            )
            .unwrap());
    }

    /// A v81 database predates the `submit_plan` call ledger. Upgrading must
    /// create it without touching durable planner submissions, and a later
    /// ordinary open must preserve ledger rows.
    #[test]
    fn v81_to_v82_adds_planner_submission_calls_idempotently() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("v81-planner-submission-calls.db");
        {
            let raw = Connection::open(&path).unwrap();
            apply_pragmas(&raw).unwrap();
            migrate(&raw).unwrap();
            raw.execute_batch(
                "DROP TABLE planner_submission_calls;
                 INSERT INTO planner_submissions(run_id, graph_id, response_json, rejections,
                                                 accepted_at)
                     VALUES ('run-seeded', 7, '{\"kind\":\"plan\"}', 2, 100);
                 PRAGMA user_version=81;",
            )
            .unwrap();
        }

        let seeded = |conn: &Connection| -> (i64, String, i64, i64) {
            conn.query_row(
                "SELECT graph_id, response_json, rejections, accepted_at
                 FROM planner_submissions WHERE run_id='run-seeded'",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )
            .unwrap()
        };
        let expected = (7, "{\"kind\":\"plan\"}".to_string(), 2, 100);

        let migrated = open(&path).unwrap();
        assert_eq!(seeded(&migrated), expected);
        assert_eq!(
            migrated
                .query_row("PRAGMA user_version", [], |row| row.get::<_, i64>(0))
                .unwrap(),
            SCHEMA_VERSION
        );
        // The table exists because this insert succeeds against its full shape.
        migrated
            .execute(
                "INSERT INTO planner_submission_calls
                     (run_id, seq, received_at, accepted, rejection_category)
                 VALUES ('run-seeded', 1, 200, 0, 'validation')",
                [],
            )
            .unwrap();

        drop(migrated);
        let reopened = open(&path).unwrap();
        let ledger_row: (i64, i64, i64, String) = reopened
            .query_row(
                "SELECT seq, received_at, accepted, rejection_category
                 FROM planner_submission_calls WHERE run_id='run-seeded'",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )
            .unwrap();
        assert_eq!(ledger_row, (1, 200, 0, "validation".to_string()));
        assert_eq!(seeded(&reopened), expected);
        assert_eq!(
            migrate(&reopened).unwrap().migrated_from,
            SCHEMA_VERSION,
            "a current database re-enters migrate as a no-op"
        );
    }

    /// A v83 database carries the global `one_active_task_graph` and
    /// `one_planning_freeze` unique indexes. Upgrading with a live active graph
    /// must drop both, keep the graph row, and a forced rerun must be a no-op.
    #[test]
    fn v83_to_v84_drops_global_graph_uniqueness_and_keeps_active_graph() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("v83-graph-uniqueness.db");
        {
            let raw = Connection::open(&path).unwrap();
            apply_pragmas(&raw).unwrap();
            migrate(&raw).unwrap();
            raw.execute_batch(
                "CREATE UNIQUE INDEX one_active_task_graph
                     ON task_decompositions(active) WHERE active = 1;
                 CREATE UNIQUE INDEX one_planning_freeze
                     ON task_decompositions(freeze_active) WHERE freeze_active = 1;
                 INSERT INTO tasks(id,title,status,created_by,created_at,updated_at)
                     VALUES (1,'source','decomposed','owner',1,1);
                 INSERT INTO task_decompositions(id,source_task_id,state,active,freeze_active,
                     planned_source_revision,accepted_plan_revision,created_at,updated_at)
                     VALUES (9,1,'active',1,0,1,1,1,2);
                 PRAGMA user_version=83;",
            )
            .unwrap();
        }
        let indexes = |conn: &Connection| -> Vec<String> {
            let mut stmt = conn
                .prepare(
                    "SELECT name FROM sqlite_master WHERE type='index'
                     AND name IN ('one_active_task_graph','one_planning_freeze') ORDER BY name",
                )
                .unwrap();
            stmt.query_map([], |row| row.get(0))
                .unwrap()
                .collect::<rusqlite::Result<_>>()
                .unwrap()
        };
        let graph = |conn: &Connection| -> (i64, String, i64, i64) {
            conn.query_row(
                "SELECT source_task_id,state,active,accepted_plan_revision
                 FROM task_decompositions WHERE id=9",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )
            .unwrap()
        };
        {
            let raw = Connection::open(&path).unwrap();
            assert_eq!(indexes(&raw).len(), 2, "fixture carries the v83 indexes");
        }

        let migrated = open(&path).unwrap();
        assert!(indexes(&migrated).is_empty());
        assert_eq!(graph(&migrated), (1, "active".into(), 1, 1));
        assert_eq!(
            migrated
                .query_row("PRAGMA user_version", [], |row| row.get::<_, i64>(0))
                .unwrap(),
            SCHEMA_VERSION
        );

        // Force the v84 branch to run again over the already-dropped indexes.
        migrated.execute_batch("PRAGMA user_version=83;").unwrap();
        drop(migrated);
        let reopened = open(&path).unwrap();
        assert!(indexes(&reopened).is_empty());
        assert_eq!(graph(&reopened), (1, "active".into(), 1, 1));
        assert_eq!(
            migrate(&reopened).unwrap().migrated_from,
            SCHEMA_VERSION,
            "a current database re-enters migrate as a no-op"
        );
    }

    /// A v82 database predates the stored provider error. Upgrading must add the
    /// column without disturbing strike rows, and rerunning the migration must
    /// not re-ALTER or clobber a stored error.
    #[test]
    fn v82_to_v83_adds_provider_error_column_idempotently() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("v82-provider-error.db");
        {
            let raw = Connection::open(&path).unwrap();
            apply_pragmas(&raw).unwrap();
            migrate(&raw).unwrap();
            raw.execute_batch(
                "ALTER TABLE reviewer_provision_attempts DROP COLUMN last_provider_error;
                 INSERT INTO reviewer_provision_attempts
                     (task_id, pr_number, role, head_sha, attempts, last_attempt_at)
                     VALUES (7, 42, 'r1', 'sha-seeded', 2, 100);
                 PRAGMA user_version=82;",
            )
            .unwrap();
        }

        let seeded = |conn: &Connection| -> (String, i64, i64, Option<String>) {
            conn.query_row(
                "SELECT head_sha, attempts, last_attempt_at, last_provider_error
                 FROM reviewer_provision_attempts
                 WHERE task_id=7 AND pr_number=42 AND role='r1'",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )
            .unwrap()
        };

        let mut migrated = open(&path).unwrap();
        assert_eq!(seeded(&migrated), ("sha-seeded".to_string(), 2, 100, None));
        assert_eq!(
            migrated
                .query_row("PRAGMA user_version", [], |row| row.get::<_, i64>(0))
                .unwrap(),
            SCHEMA_VERSION
        );
        // The surviving row keeps counting toward the same budget.
        assert_eq!(
            crate::provision_attempts::record_provider_failure(
                &mut migrated,
                7,
                42,
                "r1",
                "sha-seeded",
                "boom"
            )
            .unwrap(),
            3
        );

        // Force the v83 branch to run again over the already-added column.
        migrated.execute_batch("PRAGMA user_version=82;").unwrap();
        drop(migrated);
        let reopened = open(&path).unwrap();
        let after_rerun = seeded(&reopened);
        assert_eq!(after_rerun.1, 3);
        assert_eq!(after_rerun.3.as_deref(), Some("boom"));
        assert_eq!(
            migrate(&reopened).unwrap().migrated_from,
            SCHEMA_VERSION,
            "a current database re-enters migrate as a no-op"
        );
    }

    /// A v84 database predates clone-workspace state. Upgrading must add the five
    /// additive `task_branches` columns without disturbing the existing
    /// branch/worktree row, and rerunning the migration must not re-ALTER or
    /// clobber values written through the `workspace_state` accessors.
    #[test]
    fn v84_to_v85_adds_workspace_state_columns_idempotently() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("v84-workspace-state.db");
        {
            let raw = Connection::open(&path).unwrap();
            apply_pragmas(&raw).unwrap();
            migrate(&raw).unwrap();
            raw.execute_batch(
                "ALTER TABLE task_branches DROP COLUMN seeded_base_sha;
                 ALTER TABLE task_branches DROP COLUMN seeded_upstream_sha;
                 ALTER TABLE task_branches DROP COLUMN imported_head_sha;
                 ALTER TABLE task_branches DROP COLUMN consecutive_rejections;
                 ALTER TABLE task_branches DROP COLUMN last_rule_code;
                 INSERT INTO tasks(id,title,status,created_by,created_at,updated_at)
                     VALUES (1,'source','in_progress','owner',1,1);
                 INSERT INTO task_branches(task_id,branch,worktree,allocated_by,allocated_at)
                     VALUES (1,'daemon/x-t1','/wt/x-t1','owner',1);
                 PRAGMA user_version=84;",
            )
            .unwrap();
        }

        let seeded =
            |conn: &Connection| -> (String, String, Option<String>, i64, Option<String>) {
                conn.query_row(
                "SELECT branch, worktree, seeded_base_sha, consecutive_rejections, last_rule_code
                 FROM task_branches WHERE task_id=1",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?)),
            )
            .unwrap()
            };

        let migrated = open(&path).unwrap();
        let (branch, worktree, base_sha, rejections, rule_code) = seeded(&migrated);
        assert_eq!(branch, "daemon/x-t1");
        assert_eq!(worktree, "/wt/x-t1");
        assert_eq!(base_sha, None);
        assert_eq!(rejections, 0);
        assert_eq!(rule_code, None);
        assert_eq!(
            migrated
                .query_row("PRAGMA user_version", [], |row| row.get::<_, i64>(0))
                .unwrap(),
            SCHEMA_VERSION
        );

        // Round-trip through the accessors.
        let sha = "a".repeat(40);
        crate::workspace_state::set_seeded_base_sha(&migrated, 1, &sha).unwrap();
        crate::workspace_state::record_rejection(&migrated, 1, 1, "oversized-bundle").unwrap();

        // Force the v85 branch to run again over the already-added columns.
        migrated.execute_batch("PRAGMA user_version=84;").unwrap();
        drop(migrated);
        let reopened = open(&path).unwrap();
        let (_, _, base_sha, rejections, rule_code) = seeded(&reopened);
        assert_eq!(base_sha.as_deref(), Some(sha.as_str()));
        assert_eq!(rejections, 1);
        assert_eq!(rule_code.as_deref(), Some("oversized-bundle"));
        assert_eq!(
            migrate(&reopened).unwrap().migrated_from,
            SCHEMA_VERSION,
            "a current database re-enters migrate as a no-op"
        );
    }

    /// A v85 journal has no seeded reviewer head. Upgrading adds the nullable
    /// column without backfill (legacy rows read NULL), re-running the v86
    /// branch over the existing column is a no-op that keeps written values,
    /// and a DB one version newer than the binary is still refused.
    #[test]
    fn v85_to_v86_adds_journal_seeded_head_sha_idempotently() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("v85-journal-seed.db");
        {
            let raw = Connection::open(&path).unwrap();
            apply_pragmas(&raw).unwrap();
            migrate(&raw).unwrap();
            raw.execute_batch(
                "ALTER TABLE journal DROP COLUMN seeded_head_sha;
                 INSERT INTO journal(agent,role,task_id,session_id,worktree,phase,pr,updated_at)
                     VALUES ('legacy','reviewer',7,'s','/wt/r','reviewing',9,1);
                 PRAGMA user_version=85;",
            )
            .unwrap();
        }
        let seed = |conn: &Connection| -> Option<String> {
            conn.query_row(
                "SELECT seeded_head_sha FROM journal WHERE agent='legacy'",
                [],
                |row| row.get(0),
            )
            .unwrap()
        };

        let migrated = open(&path).unwrap();
        assert!(column_exists(&migrated, "journal", "seeded_head_sha").unwrap());
        assert_eq!(seed(&migrated), None, "legacy rows are not backfilled");
        assert_eq!(
            crate::journal::seeded_head_sha(&migrated, "legacy", 7, 9).unwrap(),
            None
        );
        assert_eq!(
            migrated
                .query_row("PRAGMA user_version", [], |row| row.get::<_, i64>(0))
                .unwrap(),
            SCHEMA_VERSION
        );

        migrated
            .execute(
                "UPDATE journal SET seeded_head_sha='abc' WHERE agent='legacy'",
                [],
            )
            .unwrap();
        migrated.execute_batch("PRAGMA user_version=85;").unwrap();
        drop(migrated);
        let reopened = open(&path).unwrap();
        assert_eq!(seed(&reopened).as_deref(), Some("abc"));
        assert_eq!(
            reopened
                .query_row("PRAGMA user_version", [], |row| row.get::<_, i64>(0))
                .unwrap(),
            SCHEMA_VERSION
        );

        reopened
            .execute_batch(&format!("PRAGMA user_version={};", SCHEMA_VERSION + 1))
            .unwrap();
        drop(reopened);
        assert!(matches!(
            open(&path),
            Err(QuorumError::SchemaTooNew { db, bin: SCHEMA_VERSION }) if db == SCHEMA_VERSION + 1
        ));
    }

    /// A v75 database predates branch synchronization storage. Upgrading must
    /// create both the durable rows and the partial active-pair guard, and a
    /// later ordinary open must be a no-op.
    #[test]
    fn v75_to_v76_adds_branch_syncs_table_and_index_idempotently() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("v75-branch-syncs.db");
        {
            let raw = Connection::open(&path).unwrap();
            apply_pragmas(&raw).unwrap();
            migrate(&raw).unwrap();
            raw.execute_batch(
                "DROP INDEX branch_syncs_one_active_pair;
                 DROP TABLE branch_syncs;
                 PRAGMA user_version=75;",
            )
            .unwrap();
        }

        let migrated = open(&path).unwrap();
        for column in [
            "id",
            "source_branch",
            "target_branch",
            "source_sha",
            "target_sha",
            "sync_branch",
            "merge_sha",
            "pr",
            "phase",
            "ci_attempts",
            "ci_next_attempt_at",
            "ci_wait_inflight",
            "task_id",
            "active",
            "requested_by",
            "last_error",
            "created_at",
            "updated_at",
        ] {
            assert!(
                column_exists(&migrated, "branch_syncs", column).unwrap(),
                "branch_syncs column {column} missing after v75 upgrade"
            );
        }
        for index in [
            "branch_syncs_one_active_pair",
            "branch_syncs_task_id",
            "branch_syncs_checks_due",
        ] {
            assert!(migrated
                .query_row(
                    "SELECT EXISTS(
                         SELECT 1 FROM sqlite_master
                         WHERE type='index' AND name=?1
                     )",
                    [index],
                    |row| row.get::<_, bool>(0),
                )
                .unwrap());
        }
        assert_eq!(
            migrated
                .query_row("PRAGMA user_version", [], |row| row.get::<_, i64>(0))
                .unwrap(),
            SCHEMA_VERSION
        );

        drop(migrated);
        let reopened = open(&path).unwrap();
        assert!(column_exists(&reopened, "branch_syncs", "active").unwrap());
    }

    /// v76 had durable branch-sync rows but no restart-safe bounded CI wait
    /// evidence. The upgrade must add all retry fields and its due index
    /// without changing prior row semantics.
    #[test]
    fn v76_to_v77_adds_durable_branch_sync_ci_retry_state() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("v76-branch-sync-ci-retry.db");
        {
            let raw = Connection::open(&path).unwrap();
            apply_pragmas(&raw).unwrap();
            migrate(&raw).unwrap();
            raw.execute_batch(
                "DROP INDEX branch_syncs_checks_due;
                 ALTER TABLE branch_syncs DROP COLUMN ci_wait_inflight;
                 ALTER TABLE branch_syncs DROP COLUMN ci_next_attempt_at;
                 ALTER TABLE branch_syncs DROP COLUMN ci_attempts;
                 PRAGMA user_version=76;",
            )
            .unwrap();
        }

        let migrated = open(&path).unwrap();
        for column in ["ci_attempts", "ci_next_attempt_at", "ci_wait_inflight"] {
            assert!(
                column_exists(&migrated, "branch_syncs", column).unwrap(),
                "branch_syncs column {column} missing after v76 upgrade"
            );
        }
        let defaults: (i64, Option<i64>, bool) = migrated
            .query_row(
                "INSERT INTO branch_syncs(
                     source_branch,target_branch,phase,requested_by,created_at,updated_at
                 ) VALUES ('main','develop','requested','owner',1,1)
                 RETURNING ci_attempts,ci_next_attempt_at,ci_wait_inflight",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .unwrap();
        assert_eq!(defaults, (0, None, false));
        assert!(migrated
            .query_row(
                "SELECT EXISTS(
                     SELECT 1 FROM sqlite_master
                     WHERE type='index' AND name='branch_syncs_checks_due'
                 )",
                [],
                |row| row.get::<_, bool>(0),
            )
            .unwrap());
    }

    #[test]
    fn v64_to_v65_adds_nullable_configured_route_snapshot_without_rewriting_runs() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("v64-configured-route.db");
        {
            let conn = open(&path).unwrap();
            conn.execute(
                "INSERT INTO agent_runs(
                     task_id,agent_name,role,model,effort,provider,spawned_at)
                 VALUES (7,'legacy','worker','opus','high','claude',1)",
                [],
            )
            .unwrap();
        }
        {
            let raw = Connection::open(&path).unwrap();
            // Drop the v62 partial index before removing its columns; SQLite
            // refuses a DROP COLUMN that leaves a live index referencing it.
            raw.execute_batch(
                "DROP INDEX IF EXISTS agent_runs_configured_route;
                 ALTER TABLE agent_runs DROP COLUMN configured_effort;
                 ALTER TABLE agent_runs DROP COLUMN configured_model;
                 ALTER TABLE agent_runs DROP COLUMN configured_provider;
                 ALTER TABLE agent_runs DROP COLUMN configured_profile_id;
                 PRAGMA user_version=64;",
            )
            .unwrap();
        }

        let upgraded = open(&path).unwrap();
        for column in [
            "configured_profile_id",
            "configured_provider",
            "configured_model",
            "configured_effort",
        ] {
            assert!(column_exists(&upgraded, "agent_runs", column).unwrap());
        }
        let legacy = crate::agent_runs::latest_for_task(&upgraded, 7)
            .unwrap()
            .unwrap();
        assert_eq!(legacy.agent, "legacy");
        assert_eq!(legacy.provider.as_deref(), Some("claude"));
        assert_eq!(legacy.model, "opus");
        assert_eq!(legacy.effort, "high");
        assert_eq!(legacy.role_assignment_id, None);
        assert_eq!(legacy.configured_profile_id, None);
        assert_eq!(legacy.configured_provider, None);
        assert_eq!(legacy.configured_model, None);
        assert_eq!(legacy.configured_effort, None);
        drop(upgraded);

        let reopened = open(&path).unwrap();
        assert_eq!(
            reopened
                .query_row("PRAGMA user_version", [], |row| row.get::<_, i64>(0))
                .unwrap(),
            SCHEMA_VERSION
        );
        assert_eq!(
            crate::agent_runs::latest_for_task(&reopened, 7)
                .unwrap()
                .unwrap()
                .configured_profile_id,
            None
        );
    }

    #[test]
    fn v65_to_v66_adds_configured_route_unique_partial_index_without_touching_null_rows() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("v61-configured-route-index.db");
        {
            let conn = open(&path).unwrap();
            conn.execute(
                "INSERT INTO tasks(id,title,status,created_by,created_at,updated_at)
                 VALUES (7,'migration fixture','working','test',1,1)",
                [],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO role_assignments(
                     id,responsibility_key,task_id,role,complexity,profile_id,provider,runner,
                     model,effort,pool_key,policy_generation,created_at)
                 VALUES (42,'worker:task:7',7,'worker','M','opus','claude','claude',
                         'opus','high','worker.M','gen-1',1)",
                [],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO agent_runs(
                     task_id,agent_name,role,model,effort,provider,spawned_at,
                     role_assignment_id)
                 VALUES (7,'legacy','worker','opus','high','claude',1,NULL),
                        (7,'original','worker','opus','high','claude',2,42)",
                [],
            )
            .unwrap();
        }
        {
            let raw = Connection::open(&path).unwrap();
            raw.execute_batch(
                "DROP INDEX IF EXISTS agent_runs_configured_route;
                 PRAGMA user_version=65;",
            )
            .unwrap();
        }

        let upgraded = open(&path).unwrap();
        assert_eq!(
            upgraded
                .query_row("PRAGMA user_version", [], |row| row.get::<_, i64>(0))
                .unwrap(),
            SCHEMA_VERSION
        );
        let index_exists: i64 = upgraded
            .query_row(
                "SELECT count(*) FROM sqlite_master
                 WHERE type='index' AND name='agent_runs_configured_route'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(index_exists, 1);
        assert_eq!(
            upgraded
                .query_row(
                    "SELECT count(*) FROM agent_runs WHERE configured_profile_id IS NULL",
                    [],
                    |row| row.get::<_, i64>(0),
                )
                .unwrap(),
            2,
            "NULL configured routes must remain readable after the migration"
        );

        // A second run is a no-op: idempotent.
        drop(upgraded);
        let reopened = open(&path).unwrap();
        assert_eq!(
            reopened
                .query_row("PRAGMA user_version", [], |row| row.get::<_, i64>(0))
                .unwrap(),
            SCHEMA_VERSION
        );

        // Original-route rows (NULL configured_profile_id) can coexist without
        // conflict; the partial index only spans populated rows.
        reopened
            .execute(
                "INSERT INTO agent_runs(
                     task_id,agent_name,role,model,effort,provider,spawned_at,
                     role_assignment_id)
                 VALUES (7,'another-original','worker','opus','high','claude',3,42)",
                [],
            )
            .unwrap();

        // Two alternates for the same (assignment, profile) authorized by
        // distinct failed managed runs are permitted post-v79. A duplicate
        // (assignment, profile, failed_agent_run_id) is still rejected.
        reopened
            .execute(
                "INSERT INTO agent_runs(
                     task_id,agent_name,role,model,effort,provider,spawned_at,
                     role_assignment_id,configured_profile_id,configured_provider,
                     configured_model,configured_effort,failed_agent_run_id)
                 VALUES (7,'alt-1','worker','sol','high','codex',4,42,
                         'sol','codex','sol','high',1)",
                [],
            )
            .unwrap();
        reopened
            .execute(
                "INSERT INTO agent_runs(
                     task_id,agent_name,role,model,effort,provider,spawned_at,
                     role_assignment_id,configured_profile_id,configured_provider,
                     configured_model,configured_effort,failed_agent_run_id)
                 VALUES (7,'alt-2','worker','sol','high','codex',5,42,
                         'sol','codex','sol','high',2)",
                [],
            )
            .unwrap();
        let dup = reopened.execute(
            "INSERT INTO agent_runs(
                 task_id,agent_name,role,model,effort,provider,spawned_at,
                 role_assignment_id,configured_profile_id,configured_provider,
                 configured_model,configured_effort,failed_agent_run_id)
             VALUES (7,'alt-3','worker','sol','high','codex',6,42,
                     'sol','codex','sol','high',1)",
            [],
        );
        assert!(
            dup.is_err(),
            "duplicate (assignment, profile, failed_agent_run_id) must fail closed"
        );
    }

    #[test]
    fn v66_to_v67_adds_nullable_capability_run_link_without_rewriting_history() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("v62-attributed-capability.db");
        {
            let mut conn = open(&path).unwrap();
            crate::capabilities::issue(&mut conn, "legacy-cap", 7, "Legacy", "worker", 1).unwrap();
        }
        {
            let raw = Connection::open(&path).unwrap();
            raw.execute_batch(
                "CREATE TABLE run_capabilities_v62 (
                     run_id      TEXT PRIMARY KEY,
                     task_id     INTEGER NOT NULL,
                     agent       TEXT NOT NULL,
                     role        TEXT NOT NULL CHECK(role IN ('worker','reviewer','planner')),
                     created_at  INTEGER NOT NULL,
                     revoked_at  INTEGER
                 );
                 INSERT INTO run_capabilities_v62
                     SELECT run_id,task_id,agent,role,created_at,revoked_at
                     FROM run_capabilities;
                 DROP TABLE run_capabilities;
                 ALTER TABLE run_capabilities_v62 RENAME TO run_capabilities;
                 CREATE INDEX run_capabilities_agent
                     ON run_capabilities(agent) WHERE revoked_at IS NULL;
                 PRAGMA user_version=66;",
            )
            .unwrap();
        }

        let upgraded = open(&path).unwrap();
        assert!(column_exists(&upgraded, "run_capabilities", "agent_run_id").unwrap());
        assert_eq!(
            upgraded
                .query_row(
                    "SELECT agent_run_id FROM run_capabilities WHERE run_id='legacy-cap'",
                    [],
                    |row| row.get::<_, Option<i64>>(0),
                )
                .unwrap(),
            None,
            "legacy capabilities must remain unlinked rather than being inferred"
        );
        let index_exists: i64 = upgraded
            .query_row(
                "SELECT count(*) FROM sqlite_master
                 WHERE type='index' AND name='run_capabilities_agent_run'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(index_exists, 1);
        drop(upgraded);

        let reopened = open(&path).unwrap();
        assert_eq!(
            reopened
                .query_row("PRAGMA user_version", [], |row| row.get::<_, i64>(0))
                .unwrap(),
            SCHEMA_VERSION
        );
    }

    #[test]
    fn v67_to_v68_adds_nullable_accepted_classifications_without_touching_proposals() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("v63-accepted-classifications.db");
        {
            let conn = open(&path).unwrap();
            conn.execute(
                "INSERT INTO tasks(title,status,created_by,created_at,updated_at)
                 VALUES ('large','planning','owner',1,1)",
                [],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO task_decompositions(
                    source_task_id,state,freeze_active,planned_source_revision,
                    accepted_proposal_json,created_at,updated_at)
                 VALUES (1,'validating',1,1,'[]',2,2)",
                [],
            )
            .unwrap();
        }
        {
            let raw = Connection::open(&path).unwrap();
            raw.execute_batch(
                "ALTER TABLE task_decompositions DROP COLUMN accepted_classifications_json;
                 PRAGMA user_version=67;",
            )
            .unwrap();
        }

        let mut upgraded = open(&path).unwrap();
        assert!(column_exists(
            &upgraded,
            "task_decompositions",
            "accepted_classifications_json"
        )
        .unwrap());
        let preserved: (String, Option<String>, Option<String>) = upgraded
            .query_row(
                "SELECT state,accepted_proposal_json,accepted_classifications_json
                 FROM task_decompositions WHERE id=1",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .unwrap();
        assert_eq!(
            preserved,
            ("validating".into(), Some("[]".into()), None),
            "a pre-v64 validating row keeps its proposal and gains no inferred classification"
        );

        // The write bound is enforced by the guarded core write, mirroring v37.
        upgraded
            .execute(
                "UPDATE task_decompositions SET state='preclassifying' WHERE id=1",
                [],
            )
            .unwrap();
        let exact = format!("\"{}\"", "a".repeat(65_534));
        assert_eq!(exact.len(), 65_536);
        assert!(crate::decomposition::accept_classifications(&mut upgraded, 1, &exact, 3).unwrap());
        upgraded
            .execute(
                "UPDATE task_decompositions
                 SET state='preclassifying',accepted_classifications_json=NULL WHERE id=1",
                [],
            )
            .unwrap();
        let over = format!("\"{}\"", "é".repeat(32_768));
        assert!(over.len() > 65_536);
        assert!(crate::decomposition::accept_classifications(&mut upgraded, 1, &over, 4).is_err());
        drop(upgraded);

        let reopened = open(&path).unwrap();
        assert_eq!(
            reopened
                .query_row("PRAGMA user_version", [], |row| row.get::<_, i64>(0))
                .unwrap(),
            SCHEMA_VERSION
        );
    }

    #[test]
    fn v68_to_v69_creates_fallback_launch_intents_idempotently() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("v68-fallback-launch-intents.db");
        {
            let conn = open(&path).unwrap();
            let table_exists: i64 = conn
                .query_row(
                    "SELECT count(*) FROM sqlite_master
                     WHERE type='table' AND name='fallback_launch_intents'",
                    [],
                    |row| row.get(0),
                )
                .unwrap();
            assert_eq!(table_exists, 1);
        }
        {
            let raw = Connection::open(&path).unwrap();
            raw.execute_batch(
                "DROP TABLE fallback_launch_intents;
                 PRAGMA user_version=68;",
            )
            .unwrap();
        }

        let upgraded = open(&path).unwrap();
        assert_eq!(
            upgraded
                .query_row("PRAGMA user_version", [], |row| row.get::<_, i64>(0))
                .unwrap(),
            SCHEMA_VERSION
        );
        let unique_key: i64 = upgraded
            .query_row(
                "SELECT count(*) FROM pragma_index_list('fallback_launch_intents')
                 WHERE [unique] = 1",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(unique_key, 1);
        drop(upgraded);

        let reopened = open(&path).unwrap();
        assert_eq!(
            reopened
                .query_row("PRAGMA user_version", [], |row| row.get::<_, i64>(0))
                .unwrap(),
            SCHEMA_VERSION,
            "a second migration-open must be a no-op"
        );
    }

    #[test]
    fn v77_to_v78_indexes_fallback_intent_agent_run_references() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("v77-fallback-agent-run-index.db");
        {
            let conn = open(&path).unwrap();
            conn.execute_batch(
                "DROP INDEX fallback_launch_intents_agent_run;
                 PRAGMA user_version=77;",
            )
            .unwrap();
        }

        let upgraded = open(&path).unwrap();
        let indexed_column: String = upgraded
            .query_row(
                "SELECT name FROM pragma_index_info('fallback_launch_intents_agent_run')
                 WHERE seqno=0",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(indexed_column, "agent_run_id");
        assert_eq!(
            upgraded
                .query_row("PRAGMA user_version", [], |row| row.get::<_, i64>(0))
                .unwrap(),
            SCHEMA_VERSION
        );
        drop(upgraded);

        let reopened = open(&path).unwrap();
        assert_eq!(
            reopened
                .query_row(
                    "SELECT count(*) FROM pragma_index_info(
                         'fallback_launch_intents_agent_run'
                     ) WHERE seqno=0 AND name='agent_run_id'",
                    [],
                    |row| row.get::<_, i64>(0),
                )
                .unwrap(),
            1,
            "a second migration-open must preserve the lookup index"
        );
    }

    #[test]
    fn v69_to_v70_adds_nullable_daemon_lock_instance_id_without_backfill() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("v69-daemon-lock-instance-id.db");
        {
            let conn = open(&path).unwrap();
            conn.execute(
                "INSERT INTO daemon_lock(id, pid, heartbeat_at) VALUES (1, 1234, 100)",
                [],
            )
            .unwrap();
        }
        {
            let raw = Connection::open(&path).unwrap();
            raw.execute_batch(
                "ALTER TABLE daemon_lock DROP COLUMN instance_id;
                 PRAGMA user_version=69;",
            )
            .unwrap();
            assert!(
                !column_exists(&raw, "daemon_lock", "instance_id").unwrap(),
                "pre-upgrade fixture must lack instance_id"
            );
            let version: i64 = raw
                .query_row("PRAGMA user_version", [], |row| row.get(0))
                .unwrap();
            assert_eq!(version, 69);
        }

        let upgraded = open(&path).unwrap();
        assert!(column_exists(&upgraded, "daemon_lock", "instance_id").unwrap());
        let (pid, heartbeat_at, instance_id): (i64, i64, Option<String>) = upgraded
            .query_row(
                "SELECT pid, heartbeat_at, instance_id FROM daemon_lock WHERE id = 1",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .unwrap();
        assert_eq!(pid, 1234);
        assert_eq!(heartbeat_at, 100);
        assert_eq!(
            instance_id, None,
            "legacy pre-upgrade rows must retain NULL instance_id"
        );
        assert_eq!(
            upgraded
                .query_row("PRAGMA user_version", [], |row| row.get::<_, i64>(0))
                .unwrap(),
            SCHEMA_VERSION
        );
        drop(upgraded);

        // Re-running migrate is a no-op: column stays, version stays, row stays NULL.
        let reopened = open(&path).unwrap();
        assert!(column_exists(&reopened, "daemon_lock", "instance_id").unwrap());
        assert_eq!(
            reopened
                .query_row("PRAGMA user_version", [], |row| row.get::<_, i64>(0))
                .unwrap(),
            SCHEMA_VERSION,
            "a second migration-open must be a no-op"
        );
        let still_null: Option<String> = reopened
            .query_row(
                "SELECT instance_id FROM daemon_lock WHERE id = 1",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(still_null, None);
    }

    #[test]
    fn v70_to_v71_backfills_only_active_graph_children_from_nonempty_source_targets() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("v70-generated-child-target-branch.db");
        {
            let _ = open(&path).unwrap();
        }
        {
            let raw = Connection::open(&path).unwrap();
            raw.execute_batch(
                "INSERT INTO tasks(
                     id,title,status,created_by,created_at,updated_at,target_branch)
                 VALUES
                     (1,'main source','decomposed','owner',1,1,'main'),
                     (2,'active main child','open','owner',1,1,NULL),
                     (3,'inactive main child','open','owner',1,1,NULL),
                     (4,'unrelated task','open','owner',1,1,NULL),
                     (5,'legacy source','decomposed','owner',1,1,NULL),
                     (6,'legacy child','open','owner',1,1,NULL);
                 INSERT INTO task_decompositions(
                     id,source_task_id,state,active,planned_source_revision,created_at,updated_at)
                 VALUES
                     (10,1,'blocked',1,1,1,1),
                     (11,5,'completed',0,1,1,1);
                 INSERT INTO task_graph_members(graph_id,task_id,local_key,plan_revision,active)
                 VALUES
                     (10,2,'active-main',1,1),
                     (10,3,'inactive-main',1,0),
                     (11,6,'legacy',1,1);
                 PRAGMA user_version=70;",
            )
            .unwrap();
        }

        let upgraded = open(&path).unwrap();
        let branches: Vec<(i64, Option<String>)> = [1, 2, 3, 4, 5, 6]
            .into_iter()
            .map(|id| {
                upgraded
                    .query_row(
                        "SELECT id,target_branch FROM tasks WHERE id=?1",
                        [id],
                        |row| Ok((row.get(0)?, row.get(1)?)),
                    )
                    .unwrap()
            })
            .collect();
        assert_eq!(
            branches,
            vec![
                (1, Some("main".into())),
                (2, Some("main".into())),
                (3, None),
                (4, None),
                (5, None),
                (6, None),
            ]
        );
        assert_eq!(
            upgraded
                .query_row("PRAGMA user_version", [], |row| row.get::<_, i64>(0))
                .unwrap(),
            SCHEMA_VERSION
        );

        let rerun = migrate(&upgraded).unwrap();
        assert_eq!(rerun.migrated_from, SCHEMA_VERSION);
        assert_eq!(rerun.schema_version, SCHEMA_VERSION);
        let branches_after_rerun: Vec<(i64, Option<String>)> = [1, 2, 3, 4, 5, 6]
            .into_iter()
            .map(|id| {
                upgraded
                    .query_row(
                        "SELECT id,target_branch FROM tasks WHERE id=?1",
                        [id],
                        |row| Ok((row.get(0)?, row.get(1)?)),
                    )
                    .unwrap()
            })
            .collect();
        assert_eq!(branches_after_rerun, branches);
    }

    #[test]
    fn v72_to_v73_adds_terminal_leaf_once_with_default_zero() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("v72-terminal-leaf.db");
        {
            let conn = open(&path).unwrap();
            conn.execute(
                "INSERT INTO tasks(title,status,created_by,created_at,updated_at)
                 VALUES ('legacy task','open','owner',1,1)",
                [],
            )
            .unwrap();
        }
        {
            let raw = Connection::open(&path).unwrap();
            raw.execute_batch(
                "ALTER TABLE tasks DROP COLUMN terminal_leaf;
                 PRAGMA user_version=72;",
            )
            .unwrap();
            assert!(!column_exists(&raw, "tasks", "terminal_leaf").unwrap());
        }

        let upgraded = open(&path).unwrap();
        assert!(column_exists(&upgraded, "tasks", "terminal_leaf").unwrap());
        assert_eq!(
            upgraded
                .query_row("SELECT terminal_leaf FROM tasks WHERE id=1", [], |row| {
                    row.get::<_, i64>(0)
                })
                .unwrap(),
            0,
            "migration must not reinterpret historic tasks as leaves"
        );
        assert_eq!(
            upgraded
                .query_row("PRAGMA user_version", [], |row| row.get::<_, i64>(0))
                .unwrap(),
            SCHEMA_VERSION
        );
        drop(upgraded);

        let reopened = open(&path).unwrap();
        assert!(column_exists(&reopened, "tasks", "terminal_leaf").unwrap());
        assert_eq!(
            reopened
                .query_row("PRAGMA user_version", [], |row| row.get::<_, i64>(0))
                .unwrap(),
            SCHEMA_VERSION,
            "the second open must be a migration no-op"
        );
    }

    #[test]
    fn migrates_v54_adds_decomposition_retry_generations_without_rewriting_attempts() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("v54.db");
        {
            let conn = open(&path).unwrap();
            conn.execute(
                "INSERT INTO tasks(title,status,created_by,created_at,updated_at)
                 VALUES ('source','failed','owner',1,1)",
                [],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO task_decompositions(
                     source_task_id,state,planned_source_revision,provider_failures,
                     hold_code,created_at,updated_at)
                 VALUES (1,'held',1,3,'provider-attempts-exhausted',1,1)",
                [],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO decomposition_attempts(
                     graph_id,source_revision,kind,ordinal,reason_code,summary,created_at)
                 VALUES (1,1,'provider',1,'provider','preserved',1)",
                [],
            )
            .unwrap();
        }
        {
            let raw = Connection::open(&path).unwrap();
            raw.execute_batch(
                "ALTER TABLE task_decompositions DROP COLUMN operator_retry_count;
                 ALTER TABLE decomposition_attempts DROP COLUMN retry_generation;
                 PRAGMA user_version=54;",
            )
            .unwrap();
        }
        let conn = open(&path).unwrap();
        let values: (i64, i64, String) = conn
            .query_row(
                "SELECT d.operator_retry_count,a.retry_generation,a.summary
                 FROM task_decompositions d
                 JOIN decomposition_attempts a ON a.graph_id=d.id",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .unwrap();
        assert_eq!(values, (0, 0, "preserved".into()));
    }

    #[test]
    fn populated_v53_to_v54_preserves_history_and_adds_empty_usage_tables() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("populated-v53.db");
        {
            let mut conn = open(&path).unwrap();
            let task_id = crate::tasks::create(
                &mut conn,
                "owner",
                "historic task",
                Some("historic body"),
                0,
                None,
                None,
                None,
                None,
                10,
            )
            .unwrap();
            let run_id = crate::agent_runs::insert(
                &conn, task_id, "Historic", "worker", "gpt", "high", "codex", 11,
            )
            .unwrap();
            crate::agent_runs::close(&conn, run_id, 12, "done").unwrap();
            conn.execute_batch(
                "DROP TABLE token_usage_run_tasks;
                 DROP TABLE token_usage_runs;
                 PRAGMA user_version=53;",
            )
            .unwrap();
        }

        let conn = open(&path).unwrap();
        assert_eq!(
            conn.query_row("PRAGMA user_version", [], |row| row.get::<_, i64>(0))
                .unwrap(),
            SCHEMA_VERSION
        );
        assert_eq!(
            conn.query_row(
                "SELECT title || ':' || body FROM tasks WHERE id=1",
                [],
                |row| row.get::<_, String>(0),
            )
            .unwrap(),
            "historic task:historic body"
        );
        assert_eq!(
            conn.query_row(
                "SELECT end_reason FROM agent_runs WHERE task_id=1",
                [],
                |row| row.get::<_, String>(0),
            )
            .unwrap(),
            "done"
        );
        for table in ["token_usage_runs", "token_usage_run_tasks"] {
            assert_eq!(
                conn.query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |row| row
                    .get::<_, i64>(0),)
                    .unwrap(),
                0,
                "migration must not fabricate historical usage in {table}"
            );
        }
    }

    #[test]
    fn main_v49_migration_adds_dormant_journal_identity_without_backfill() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("main-v49-dormant-journal.db");
        {
            let conn = open(&path).unwrap();
            conn.execute(
                "INSERT INTO journal(agent,role,task_id,session_id,phase,updated_at)
                 VALUES ('legacy','worker',7,'session','working',1)",
                [],
            )
            .unwrap();
            conn.execute_batch(
                "ALTER TABLE journal DROP COLUMN provider;
                 ALTER TABLE journal DROP COLUMN continuation_id;
                 ALTER TABLE journal DROP COLUMN local_branch;
                 PRAGMA user_version=49;",
            )
            .unwrap();
        }

        let conn = open(&path).unwrap();
        for column in ["provider", "continuation_id", "local_branch"] {
            assert!(column_exists(&conn, "journal", column).unwrap());
        }
        let legacy: (Option<String>, Option<String>, Option<String>) = conn
            .query_row(
                "SELECT provider,continuation_id,local_branch FROM journal WHERE agent='legacy'",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .unwrap();
        assert_eq!(legacy, (None, None, None));
        assert_eq!(
            conn.query_row("PRAGMA user_version", [], |row| row.get::<_, i64>(0))
                .unwrap(),
            SCHEMA_VERSION
        );
    }

    #[test]
    fn dormant_worker_v49_migration_adds_immutable_routing_attempts_idempotently() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("dormant-worker-v49.db");
        {
            let conn = Connection::open(&path).unwrap();
            apply_pragmas(&conn).unwrap();
            conn.execute_batch(
                "CREATE TABLE role_assignments (
                     id INTEGER PRIMARY KEY AUTOINCREMENT,
                     responsibility_key TEXT NOT NULL UNIQUE,
                     task_id INTEGER,
                     pr_number INTEGER,
                     role TEXT NOT NULL,
                     review_stage TEXT,
                     complexity TEXT,
                     profile_id TEXT NOT NULL,
                     provider TEXT NOT NULL,
                     runner TEXT NOT NULL,
                     model TEXT NOT NULL,
                     effort TEXT NOT NULL,
                     pool_key TEXT NOT NULL,
                     policy_generation TEXT NOT NULL,
                     created_at INTEGER NOT NULL
                 );
                 INSERT INTO role_assignments(
                     id,responsibility_key,task_id,role,complexity,profile_id,provider,
                     runner,model,effort,pool_key,policy_generation,created_at)
                 VALUES (9,'worker:task:9',9,'worker','M','opus','claude','claude',
                         'claude-opus-4-8','high','worker.M','generation-1',10);
                 PRAGMA user_version=49;",
            )
            .unwrap();
        }

        let conn = open(&path).unwrap();
        assert_eq!(
            conn.query_row("PRAGMA user_version", [], |row| row.get::<_, i64>(0))
                .unwrap(),
            SCHEMA_VERSION
        );
        assert_eq!(
            conn.query_row(
                "SELECT responsibility_key,profile_id FROM role_assignments WHERE id=9",
                [],
                |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)),
            )
            .unwrap(),
            ("worker:task:9".into(), "opus".into())
        );
        for object in [
            "routing_attempts",
            "routing_attempts_responsibility",
            "routing_attempts_assignment_guard",
            "routing_attempts_no_update",
            "routing_attempts_no_delete",
        ] {
            assert_eq!(
                conn.query_row(
                    "SELECT count(*) FROM sqlite_master WHERE name=?1",
                    [object],
                    |row| row.get::<_, i64>(0),
                )
                .unwrap(),
                1,
                "missing migrated object {object}"
            );
        }
        drop(conn);
        let reopened = open(&path).unwrap();
        assert_eq!(
            reopened
                .query_row("PRAGMA user_version", [], |row| row.get::<_, i64>(0))
                .unwrap(),
            SCHEMA_VERSION
        );
        assert_eq!(
            reopened
                .query_row("SELECT count(*) FROM role_assignments", [], |row| row
                    .get::<_, i64>(0))
                .unwrap(),
            1
        );
    }

    #[test]
    fn migrates_v56_widens_role_assignment_check_to_admit_arbiter() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("arbiter-role-v56.db");
        {
            let conn = Connection::open(&path).unwrap();
            apply_pragmas(&conn).unwrap();
            // Faithfully mirror the runtime: rusqlite's bundled SQLite defaults
            // foreign_keys ON, and it is that enforcement that made the v57 DROP
            // fail on real databases. Enable it explicitly so this seed models
            // the production connection state that triggers the bug.
            conn.pragma_update(None, "foreign_keys", true).unwrap();
            // A pre-v57 role_assignments with the narrow role CHECK and one
            // historical worker row that must survive the rebuild — plus a child
            // table holding a real FK reference to that row. The v57 rebuild
            // DROPs role_assignments; with a live child reference this fails
            // unless enforcement is disabled around the migration.
            conn.execute_batch(
                "CREATE TABLE role_assignments (
                     id                  INTEGER PRIMARY KEY AUTOINCREMENT,
                     responsibility_key  TEXT NOT NULL UNIQUE,
                     task_id             INTEGER,
                     pr_number           INTEGER,
                     role                TEXT NOT NULL CHECK(role IN
                                             ('classifier','planner','worker','reviewer','collector')),
                     review_stage        TEXT CHECK(review_stage IN ('r1','r2')),
                     complexity          TEXT,
                     profile_id          TEXT NOT NULL,
                     provider            TEXT NOT NULL,
                     runner              TEXT NOT NULL,
                     model               TEXT NOT NULL,
                     effort              TEXT NOT NULL,
                     pool_key            TEXT NOT NULL,
                     policy_generation   TEXT NOT NULL,
                     created_at          INTEGER NOT NULL,
                     CHECK((role = 'reviewer' AND review_stage IS NOT NULL) OR
                           (role != 'reviewer' AND review_stage IS NULL))
                 );
                 CREATE INDEX IF NOT EXISTS role_assignments_task ON role_assignments(task_id);
                 CREATE INDEX IF NOT EXISTS role_assignments_pr ON role_assignments(pr_number);
                 -- Child table referencing role_assignments(id): mirrors the FK
                 -- children (agent_runs, task_decompositions, …) that make the
                 -- DROP fail under enforcement.
                 CREATE TABLE ra_child (
                     id                 INTEGER PRIMARY KEY AUTOINCREMENT,
                     role_assignment_id INTEGER REFERENCES role_assignments(id)
                 );
                 INSERT INTO role_assignments(
                     id,responsibility_key,task_id,role,complexity,profile_id,provider,
                     runner,model,effort,pool_key,policy_generation,created_at)
                 VALUES (9,'worker:task:9',9,'worker','M','opus','claude','claude',
                         'claude-opus-4-8','high','worker.M','generation-1',10);
                 INSERT INTO ra_child(id,role_assignment_id) VALUES (1,9);
                 PRAGMA user_version=56;",
            )
            .unwrap();
            // The narrow constraint really rejects an arbiter row.
            assert!(conn
                .execute(
                    "INSERT INTO role_assignments(
                         responsibility_key,role,profile_id,provider,runner,model,effort,
                         pool_key,policy_generation,created_at)
                     VALUES ('arbiter:pre',?1,'p','codex','codex','gpt-5.6-sol','high',
                             'arbiter','g',1)",
                    ["arbiter"],
                )
                .is_err());
        }

        let conn = open(&path).unwrap();
        // open() leaves foreign-key enforcement in its default (ON) state.
        assert_eq!(
            conn.query_row("PRAGMA foreign_keys", [], |row| row.get::<_, i64>(0))
                .unwrap(),
            1
        );
        assert_eq!(
            conn.query_row("PRAGMA user_version", [], |row| row.get::<_, i64>(0))
                .unwrap(),
            SCHEMA_VERSION
        );
        // The historical worker assignment survived the rebuild unchanged.
        assert_eq!(
            conn.query_row("SELECT role FROM role_assignments WHERE id=9", [], |row| {
                row.get::<_, String>(0)
            },)
                .unwrap(),
            "worker"
        );
        // The child row still points at the preserved parent id (no dangling
        // reference across the DROP+RENAME).
        assert_eq!(
            conn.query_row(
                "SELECT role_assignment_id FROM ra_child WHERE id=1",
                [],
                |row| row.get::<_, i64>(0)
            )
            .unwrap(),
            9
        );
        // Integrity is intact: no dangling foreign-key references remain.
        assert!(!conn
            .prepare("PRAGMA foreign_key_check")
            .unwrap()
            .exists([])
            .unwrap());
        // The widened CHECK now admits an arbiter assignment.
        conn.execute(
            "INSERT INTO role_assignments(
                 responsibility_key,role,profile_id,provider,runner,model,effort,
                 pool_key,policy_generation,created_at)
             VALUES ('arbiter:graph:1',?1,'p','codex','codex','gpt-5.6-sol','high',
                     'arbiter','g',2)",
            ["arbiter"],
        )
        .unwrap();

        // Migration is idempotent across reopen (no double rebuild, rows kept).
        drop(conn);
        let reopened = open(&path).unwrap();
        assert_eq!(
            reopened
                .query_row("SELECT count(*) FROM role_assignments", [], |row| row
                    .get::<_, i64>(0))
                .unwrap(),
            2
        );
    }

    #[test]
    fn migrates_v57_widens_decomposition_attempts_and_token_usage_runs_checks() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("v57-widen-checks.db");
        {
            // Open fresh at the latest shape, then seed the two tables in a narrow
            // (pre-v58) form so we can verify the rebuild widens both CHECKs. Mirrors
            // the pattern in `populated_v53_to_v54_preserves_history_and_adds_empty_usage_tables`.
            let conn = open(&path).unwrap();
            conn.pragma_update(None, "foreign_keys", true).unwrap();
            conn.execute_batch(
                "INSERT INTO tasks(id,title,status,created_by,created_at,updated_at)
                 VALUES (1,'src','failed','owner',1,1);
                 INSERT INTO task_decompositions(
                     id,source_task_id,state,planned_source_revision,created_at,updated_at)
                 VALUES (10,1,'held',1,1,1);
                 -- Rebuild decomposition_attempts with the narrow v57 CHECK, preserving
                 -- the FK to task_decompositions so foreign_key_check still has a live
                 -- child reference to validate after the v58 rebuild. FKs are ON here,
                 -- so we DROP the child first (there are no rows yet), then recreate.
                 DROP TABLE decomposition_attempts;
                 CREATE TABLE decomposition_attempts (
                     id              INTEGER PRIMARY KEY AUTOINCREMENT,
                     graph_id         INTEGER NOT NULL REFERENCES task_decompositions(id),
                     source_revision  INTEGER NOT NULL,
                     kind             TEXT NOT NULL CHECK(kind IN
                                          ('proposal','provider','blocker','recovery')),
                     ordinal          INTEGER NOT NULL,
                     retry_generation INTEGER NOT NULL DEFAULT 0
                                          CHECK(retry_generation BETWEEN 0 AND 2),
                     reason_code      TEXT NOT NULL,
                     summary          TEXT NOT NULL,
                     created_at       INTEGER NOT NULL,
                     UNIQUE (graph_id, source_revision, kind, ordinal)
                 );
                 INSERT INTO decomposition_attempts(
                     id,graph_id,source_revision,kind,ordinal,retry_generation,
                     reason_code,summary,created_at)
                 VALUES (7,10,1,'provider',1,0,'provider','preserved',1);
                 DROP TABLE token_usage_run_tasks;
                 DROP TABLE token_usage_runs;
                 CREATE TABLE token_usage_runs (
                     id                       INTEGER PRIMARY KEY AUTOINCREMENT,
                     agent_run_id             INTEGER UNIQUE,
                     purpose                  TEXT NOT NULL CHECK(purpose IN
                                                  ('worker','reviewer','classifier','collector')),
                     pr_number                INTEGER,
                     provider                 TEXT NOT NULL,
                     model                    TEXT NOT NULL,
                     effort                   TEXT NOT NULL,
                     uncached_input_tokens    INTEGER NOT NULL DEFAULT 0,
                     cached_input_tokens      INTEGER NOT NULL DEFAULT 0,
                     cache_write_input_tokens INTEGER NOT NULL DEFAULT 0,
                     output_tokens            INTEGER NOT NULL DEFAULT 0,
                     reasoning_tokens         INTEGER NOT NULL DEFAULT 0,
                     recorded_at              INTEGER NOT NULL
                 );
                 INSERT INTO token_usage_runs(
                     id,agent_run_id,purpose,pr_number,provider,model,effort,recorded_at)
                 VALUES (5,NULL,'worker',NULL,'claude','claude-opus-4-8','high',1);
                 PRAGMA user_version=57;",
            )
            .unwrap();
            // The narrow constraints really reject the widened values.
            assert!(conn
                .execute(
                    "INSERT INTO decomposition_attempts(
                         graph_id,source_revision,kind,ordinal,reason_code,summary,created_at)
                     VALUES (10,1,'verdict',2,'r','pre-widening',1)",
                    [],
                )
                .is_err());
            assert!(conn
                .execute(
                    "INSERT INTO token_usage_runs(
                         purpose,provider,model,effort,recorded_at)
                     VALUES ('planner','codex','gpt-5.6-sol','high',1)",
                    [],
                )
                .is_err());
        }

        let conn = open(&path).unwrap();
        assert_eq!(
            conn.query_row("PRAGMA foreign_keys", [], |row| row.get::<_, i64>(0))
                .unwrap(),
            1
        );
        assert_eq!(
            conn.query_row("PRAGMA user_version", [], |row| row.get::<_, i64>(0))
                .unwrap(),
            SCHEMA_VERSION
        );
        // Historical rows survived the rebuilds unchanged, and the child FK reference
        // (decomposition_attempts.graph_id → task_decompositions.id) still resolves.
        assert_eq!(
            conn.query_row(
                "SELECT id,graph_id,kind,summary FROM decomposition_attempts",
                [],
                |row| Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, i64>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, String>(3)?,
                )),
            )
            .unwrap(),
            (7, 10, "provider".into(), "preserved".into())
        );
        assert_eq!(
            conn.query_row("SELECT id,purpose FROM token_usage_runs", [], |row| Ok((
                row.get::<_, i64>(0)?,
                row.get::<_, String>(1)?
            )),)
                .unwrap(),
            (5, "worker".into())
        );
        // Integrity intact: no dangling FK references after the rebuild.
        assert!(!conn
            .prepare("PRAGMA foreign_key_check")
            .unwrap()
            .exists([])
            .unwrap());
        // The widened CHECKs now admit the new values.
        conn.execute(
            "INSERT INTO decomposition_attempts(
                 graph_id,source_revision,kind,ordinal,reason_code,summary,created_at)
             VALUES (10,1,'verdict',1,'r','post-widening',2)",
            [],
        )
        .unwrap();
        for purpose in ["planner", "arbiter"] {
            conn.execute(
                "INSERT INTO token_usage_runs(
                     purpose,provider,model,effort,recorded_at)
                 VALUES (?1,'codex','gpt-5.6-sol','high',2)",
                [purpose],
            )
            .unwrap();
        }

        // Idempotent across reopen: no double rebuild, no row loss.
        drop(conn);
        let reopened = open(&path).unwrap();
        assert_eq!(
            reopened
                .query_row("SELECT count(*) FROM decomposition_attempts", [], |row| row
                    .get::<_, i64>(0))
                .unwrap(),
            2
        );
        assert_eq!(
            reopened
                .query_row("SELECT count(*) FROM token_usage_runs", [], |row| row
                    .get::<_, i64>(0))
                .unwrap(),
            3
        );
    }

    #[test]
    fn migrates_v58_to_v59_adds_planner_submissions_table() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("v58-planner-submissions.db");
        {
            // Open fresh at the latest shape (SCHEMA_SQL already creates
            // `planner_submissions` unconditionally), then drop it and stamp
            // user_version=58 to simulate a pre-v59 DB missing the table.
            let conn = open(&path).unwrap();
            conn.execute_batch(
                "DROP TABLE planner_submissions;
                 PRAGMA user_version=58;",
            )
            .unwrap();
        }

        let conn = open(&path).unwrap();
        assert_eq!(
            conn.query_row("PRAGMA user_version", [], |row| row.get::<_, i64>(0))
                .unwrap(),
            SCHEMA_VERSION
        );
        assert_eq!(
            conn.query_row(
                "SELECT COUNT(*) FROM sqlite_master WHERE name='planner_submissions'",
                [],
                |row| row.get::<_, i64>(0),
            )
            .unwrap(),
            1
        );

        // Idempotency that actually re-enters `migrate_txn` (not the
        // `current == SCHEMA_VERSION` early return above): re-stamp
        // user_version=58 WITHOUT dropping the table this time, so migrate
        // reruns SCHEMA_SQL and the v59 step over a DB that already has
        // `planner_submissions`. Seed a row first so a non-idempotent v59
        // step (e.g. a bare `CREATE TABLE` instead of `IF NOT EXISTS`) fails
        // loud, and the row's survival proves the rerun doesn't
        // destructively rebuild the table.
        conn.execute(
            "INSERT INTO planner_submissions(run_id, graph_id) VALUES ('idempotent-check', 1)",
            [],
        )
        .unwrap();
        conn.execute_batch("PRAGMA user_version=58;").unwrap();
        drop(conn);

        let reopened = open(&path).unwrap();
        assert_eq!(
            reopened
                .query_row("PRAGMA user_version", [], |row| row.get::<_, i64>(0))
                .unwrap(),
            SCHEMA_VERSION
        );
        assert_eq!(
            reopened
                .query_row(
                    "SELECT COUNT(*) FROM sqlite_master WHERE name='planner_submissions'",
                    [],
                    |row| row.get::<_, i64>(0),
                )
                .unwrap(),
            1
        );
        assert_eq!(
            reopened
                .query_row(
                    "SELECT graph_id FROM planner_submissions WHERE run_id='idempotent-check'",
                    [],
                    |row| row.get::<_, i64>(0),
                )
                .unwrap(),
            1
        );
    }

    #[test]
    fn migrates_v60_widens_run_capabilities_role_check() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("v60-widen-run-capabilities.db");
        {
            // Open fresh at the latest shape, then rebuild run_capabilities in the narrow
            // (pre-v60) form so we can verify the rebuild widens the CHECK and preserves
            // existing rows. Mirrors `migrates_v57_widens_decomposition_attempts_and_token_usage_runs_checks`
            // and, for the FK straddle, `migrates_v56_widens_role_assignment_check_to_admit_arbiter`.
            let conn = open(&path).unwrap();
            conn.pragma_update(None, "foreign_keys", true).unwrap();
            conn.execute_batch(
                "INSERT INTO tasks(id,title,status,created_by,created_at,updated_at)
                 VALUES (1,'src','working','owner',1,1);
                 DROP TABLE run_capabilities;
                 CREATE TABLE run_capabilities (
                     run_id      TEXT PRIMARY KEY,
                     task_id     INTEGER NOT NULL,
                     agent       TEXT NOT NULL,
                     role        TEXT NOT NULL CHECK(role IN ('worker','reviewer')),
                     created_at  INTEGER NOT NULL,
                     revoked_at  INTEGER
                 );
                 INSERT INTO run_capabilities(run_id,task_id,agent,role,created_at)
                 VALUES ('worker-run',1,'Worker','worker',1);
                 -- Child table referencing run_capabilities(run_id): mirrors the real FK
                 -- children pattern (ra_child, decomposition_attempts, …) that makes the
                 -- DROP fail under enforcement unless the outer migrate() straddle
                 -- disables foreign_keys around the rebuild.
                 CREATE TABLE rc_child (
                     id     INTEGER PRIMARY KEY,
                     run_id TEXT REFERENCES run_capabilities(run_id)
                 );
                 INSERT INTO rc_child(id,run_id) VALUES (1,'worker-run');
                 PRAGMA user_version=58;",
            )
            .unwrap();
            // The narrow constraint really rejects 'planner'.
            assert!(conn
                .execute(
                    "INSERT INTO run_capabilities(run_id,task_id,agent,role,created_at)
                     VALUES ('planner-run',1,'Planner','planner',1)",
                    [],
                )
                .is_err());
        }

        let conn = open(&path).unwrap();
        // open() leaves foreign-key enforcement in its default (ON) state.
        assert_eq!(
            conn.query_row("PRAGMA foreign_keys", [], |row| row.get::<_, i64>(0))
                .unwrap(),
            1
        );
        assert_eq!(
            conn.query_row("PRAGMA user_version", [], |row| row.get::<_, i64>(0))
                .unwrap(),
            SCHEMA_VERSION
        );
        // Historical row survived the rebuild unchanged.
        assert_eq!(
            conn.query_row(
                "SELECT run_id,task_id,agent,role FROM run_capabilities",
                [],
                |row| Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, i64>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, String>(3)?,
                )),
            )
            .unwrap(),
            ("worker-run".into(), 1, "Worker".into(), "worker".into())
        );
        // The child row still points at the preserved parent (no dangling reference
        // across the DROP+RENAME).
        assert_eq!(
            conn.query_row("SELECT run_id FROM rc_child WHERE id=1", [], |row| row
                .get::<_, String>(
                0
            ))
            .unwrap(),
            "worker-run"
        );
        // Integrity is intact: no dangling foreign-key references remain.
        assert!(!conn
            .prepare("PRAGMA foreign_key_check")
            .unwrap()
            .exists([])
            .unwrap());
        // The recreated index survived the rebuild (DROP TABLE destroys it; the
        // migration's CREATE INDEX IF NOT EXISTS must recreate it).
        assert_eq!(
            conn.query_row(
                "SELECT count(*) FROM sqlite_master
                 WHERE type='index' AND name='run_capabilities_agent'",
                [],
                |row| row.get::<_, i64>(0)
            )
            .unwrap(),
            1
        );
        // The widened CHECK now admits 'planner'.
        conn.execute(
            "INSERT INTO run_capabilities(run_id,task_id,agent,role,created_at)
             VALUES ('planner-run',1,'Planner','planner',2)",
            [],
        )
        .unwrap();

        // Idempotent across reopen: no double rebuild, no row loss.
        drop(conn);
        let reopened = open(&path).unwrap();
        assert_eq!(
            reopened
                .query_row("SELECT count(*) FROM run_capabilities", [], |row| row
                    .get::<_, i64>(0))
                .unwrap(),
            2
        );
    }

    // Exact parallel storage DDL from the original v61 Task 108 lineage. It remains test-only:
    // v62 converges on the canonical github_* family instead.
    const LEGACY_PARALLEL_V61_SCHEMA: &str = r#"
CREATE TABLE collaboration_attempts (
    attempt_id             TEXT PRIMARY KEY
                           CHECK(length(CAST(attempt_id AS BLOB)) BETWEEN 1 AND 128
                                 AND instr(CAST(attempt_id AS BLOB), X'00') = 0),
    task_id                INTEGER NOT NULL REFERENCES tasks(id),
    agent                  TEXT NOT NULL
                           CHECK(length(CAST(agent AS BLOB)) BETWEEN 1 AND 256
                                 AND instr(CAST(agent AS BLOB), X'00') = 0),
    role                   TEXT NOT NULL CHECK(role IN ('worker','reviewer')),
    pr_number              INTEGER NOT NULL CHECK(pr_number > 0),
    head_sha               TEXT
                           CHECK(head_sha IS NULL OR
                                 (length(CAST(head_sha AS BLOB)) BETWEEN 1 AND 128
                                  AND instr(CAST(head_sha AS BLOB), X'00') = 0)),
    lifecycle_generation   INTEGER NOT NULL CHECK(lifecycle_generation >= 0),
    active_run_id          TEXT REFERENCES run_capabilities(run_id),
    review_owner_marker    TEXT UNIQUE
                           CHECK(review_owner_marker IS NULL OR
                                 (length(CAST(review_owner_marker AS BLOB)) BETWEEN 1 AND 512
                                  AND instr(CAST(review_owner_marker AS BLOB), X'00') = 0)),
    state                  TEXT NOT NULL
                           CHECK(state IN ('active','awaiting_resume','completed','revoked')),
    active                 INTEGER NOT NULL DEFAULT 0 CHECK(active IN (0,1)),
    review_sealed          INTEGER NOT NULL DEFAULT 0 CHECK(review_sealed IN (0,1)),
    next_review_sequence   INTEGER NOT NULL DEFAULT 0 CHECK(next_review_sequence >= 0),
    created_at             INTEGER NOT NULL,
    updated_at             INTEGER NOT NULL,
    expires_at             INTEGER NOT NULL,
    retention_started_at   INTEGER,
    CHECK((role = 'reviewer' AND head_sha IS NOT NULL)
          OR (role = 'worker' AND head_sha IS NULL)),
    UNIQUE(active_run_id)
);
CREATE UNIQUE INDEX collaboration_attempts_one_active_binding
    ON collaboration_attempts(
        task_id, agent, role, pr_number, lifecycle_generation, COALESCE(head_sha, '')
    ) WHERE active = 1;
CREATE INDEX collaboration_attempts_task_expires
    ON collaboration_attempts(task_id, expires_at);

CREATE TABLE github_operations (
    id                    INTEGER PRIMARY KEY AUTOINCREMENT,
    operation_id          TEXT NOT NULL UNIQUE
                          CHECK(length(CAST(operation_id AS BLOB)) BETWEEN 1 AND 128
                                AND instr(CAST(operation_id AS BLOB), X'00') = 0),
    client_request_id     TEXT NOT NULL
                          CHECK(length(CAST(client_request_id AS BLOB)) BETWEEN 1 AND 128
                                AND instr(CAST(client_request_id AS BLOB), X'00') = 0),
    attempt_id            TEXT NOT NULL REFERENCES collaboration_attempts(attempt_id),
    created_by_run_id     TEXT NOT NULL REFERENCES run_capabilities(run_id),
    task_id               INTEGER NOT NULL REFERENCES tasks(id),
    agent                 TEXT NOT NULL
                          CHECK(length(CAST(agent AS BLOB)) BETWEEN 1 AND 256
                                AND instr(CAST(agent AS BLOB), X'00') = 0),
    role                  TEXT NOT NULL CHECK(role IN ('worker','reviewer')),
    pr_number             INTEGER NOT NULL CHECK(pr_number > 0),
    head_sha              TEXT
                          CHECK(head_sha IS NULL OR
                                (length(CAST(head_sha AS BLOB)) BETWEEN 1 AND 128
                                 AND instr(CAST(head_sha AS BLOB), X'00') = 0)),
    kind                  TEXT NOT NULL CHECK(kind IN (
                              'pull_request_read',
                              'add_issue_comment',
                              'pull_request_review_write',
                              'add_comment_to_pending_review',
                              'add_reply_to_pull_request_comment',
                              'resolve_review_thread'
                          )),
    request_json          TEXT NOT NULL CHECK(
                              json_valid(request_json)
                              AND json_type(request_json) = 'object'
                              AND length(CAST(request_json AS BLOB)) <= 65536
                          ),
    state                 TEXT NOT NULL DEFAULT 'queued'
                          CHECK(state IN ('queued','running','succeeded','failed','cancelled')),
    send_state            TEXT NOT NULL DEFAULT 'not_started'
                          CHECK(send_state IN ('not_started','definitely_unsent',
                                               'ambiguous','confirmed')),
    attempts              INTEGER NOT NULL DEFAULT 0 CHECK(attempts BETWEEN 0 AND 8),
    next_attempt_at       INTEGER,
    deadline_at           INTEGER NOT NULL,
    review_sequence       INTEGER CHECK(review_sequence IS NULL OR review_sequence >= 0),
    github_marker         TEXT UNIQUE
                          CHECK(github_marker IS NULL OR
                                (length(CAST(github_marker AS BLOB)) BETWEEN 1 AND 512
                                 AND instr(CAST(github_marker AS BLOB), X'00') = 0)),
    remote_object_id      TEXT
                          CHECK(remote_object_id IS NULL OR
                                (length(CAST(remote_object_id AS BLOB)) BETWEEN 1 AND 256
                                 AND instr(CAST(remote_object_id AS BLOB), X'00') = 0)),
    response_json         TEXT CHECK(response_json IS NULL OR
                              (json_valid(response_json)
                               AND length(CAST(response_json AS BLOB)) <= 65536)),
    error_kind            TEXT CHECK(error_kind IS NULL OR
                              (length(CAST(error_kind AS BLOB)) BETWEEN 1 AND 64
                               AND instr(CAST(error_kind AS BLOB), X'00') = 0)),
    error_summary         TEXT CHECK(error_summary IS NULL OR
                              (length(CAST(error_summary AS BLOB)) <= 2048
                               AND instr(CAST(error_summary AS BLOB), X'00') = 0)),
    completed_after_revocation INTEGER NOT NULL DEFAULT 0
                               CHECK(completed_after_revocation IN (0,1)),
    created_at            INTEGER NOT NULL,
    enqueued_at           INTEGER NOT NULL,
    updated_at            INTEGER NOT NULL,
    expires_at            INTEGER NOT NULL,
    CHECK((role = 'reviewer' AND head_sha IS NOT NULL)
          OR (role = 'worker' AND head_sha IS NULL)),
    UNIQUE(attempt_id, client_request_id),
    UNIQUE(attempt_id, review_sequence)
);
CREATE INDEX github_operations_attempt_state
    ON github_operations(attempt_id, state, next_attempt_at);
CREATE INDEX github_operations_task_expires
    ON github_operations(task_id, expires_at);
CREATE INDEX github_operations_expires ON github_operations(expires_at);
CREATE TRIGGER github_operations_request_immutable
BEFORE UPDATE OF operation_id, client_request_id, attempt_id, created_by_run_id,
                 task_id, agent, role, pr_number, head_sha, kind, request_json,
                 github_marker, created_at, enqueued_at ON github_operations
BEGIN
    SELECT RAISE(ABORT, 'github operation request is immutable after enqueue');
END;
"#;

    fn prepare_legacy_parallel_v61_db(path: &Path, with_rows: bool) {
        let conn = open(path).unwrap();
        conn.execute_batch(
            "DROP TRIGGER IF EXISTS github_agent_operations_request_immutable;
             DROP TABLE github_review_publication_slots;
             DROP TABLE github_agent_operations;
             DROP TABLE github_collaboration_attempts;",
        )
        .unwrap();
        conn.execute_batch(LEGACY_PARALLEL_V61_SCHEMA).unwrap();
        if with_rows {
            conn.execute_batch(
                "INSERT INTO tasks(id,title,status,created_by,created_at,updated_at)
                     VALUES (1,'legacy collaboration','working','owner',1,1);
                 INSERT INTO run_capabilities(run_id,task_id,agent,role,created_at)
                     VALUES ('legacy-run',1,'Worker','worker',1);
                 INSERT INTO collaboration_attempts(
                     attempt_id,task_id,agent,role,pr_number,lifecycle_generation,active_run_id,
                     state,active,created_at,updated_at,expires_at
                 ) VALUES ('legacy-attempt',1,'Worker','worker',7,1,'legacy-run',
                           'active',1,1,1,999);
                 INSERT INTO github_operations(
                     operation_id,client_request_id,attempt_id,created_by_run_id,
                     task_id,agent,role,pr_number,kind,request_json,state,
                     deadline_at,created_at,enqueued_at,updated_at,expires_at
                 ) VALUES ('legacy-operation','legacy-request','legacy-attempt','legacy-run',
                           1,'Worker','worker',7,'pull_request_read','{}','queued',
                           999,1,1,1,999);",
            )
            .unwrap();
        }
        conn.execute_batch("PRAGMA user_version=61;").unwrap();
    }

    fn assert_legacy_parallel_objects_absent(conn: &Connection) {
        for object in [
            ("table", "collaboration_attempts"),
            ("table", "github_operations"),
            ("index", "collaboration_attempts_one_active_binding"),
            ("index", "collaboration_attempts_task_expires"),
            ("index", "github_operations_attempt_state"),
            ("index", "github_operations_task_expires"),
            ("index", "github_operations_expires"),
            ("trigger", "github_operations_request_immutable"),
        ] {
            assert_eq!(
                conn.query_row(
                    "SELECT COUNT(*) FROM sqlite_master WHERE type=?1 AND name=?2",
                    object,
                    |row| row.get::<_, i64>(0),
                )
                .unwrap(),
                0,
                "legacy {} {} must be removed",
                object.0,
                object.1
            );
        }
    }

    fn prepare_v60_github_collaboration_db(path: &Path) {
        let conn = open(path).unwrap();
        conn.execute_batch(
            "DROP TABLE github_review_publication_slots;
             DROP TABLE github_agent_operations;
             DROP TABLE github_collaboration_attempts;
             PRAGMA user_version=60;",
        )
        .unwrap();
    }

    fn assert_github_collaboration_constraints(conn: &Connection) {
        conn.execute_batch(
            "INSERT INTO tasks(id,title,status,created_by,created_at,updated_at)
                 VALUES (1,'task','working','owner',1,1);
             INSERT INTO run_capabilities(run_id,task_id,agent,role,created_at)
                 VALUES ('run-1',1,'Worker','worker',1);
             INSERT INTO github_collaboration_attempts(
                 attempt_id,task_id,agent,role,pr_number,lifecycle_generation,active_run_id,
                 state,created_at,updated_at,expires_at)
                 VALUES ('attempt-1',1,'Worker','worker',7,1,'run-1','active',1,1,999);
             INSERT INTO github_agent_operations(
                 operation_id,client_request_id,attempt_id,created_by_run_id,task_id,agent,
                 role,pr_number,kind,request_json,state,deadline_at,created_at,updated_at,
                 expires_at)
                 VALUES ('operation-1','client-1','attempt-1','run-1',1,'Worker','worker',7,
                         'comment','{}','queued',999,1,1,999);
             INSERT INTO github_review_publication_slots(
                 publisher_scope,pr_number,task_id,attempt_id,state,created_at,updated_at)
                 VALUES ('scope-1',7,1,'attempt-1','owned',1,1);",
        )
        .unwrap();

        macro_rules! assert_rejected {
            ($sql:expr, $message:literal) => {
                assert!(conn.execute_batch($sql).is_err(), $message);
            };
        }

        assert_rejected!(
            "INSERT INTO github_collaboration_attempts(
                 attempt_id,task_id,agent,role,pr_number,lifecycle_generation,state,
                 created_at,updated_at,expires_at)
             VALUES ('attempt-invalid-role',1,'Worker','invalid',7,1,'active',1,1,999);",
            "attempt role CHECK must reject unknown roles"
        );
        assert_rejected!(
            "INSERT INTO github_collaboration_attempts(
                 attempt_id,task_id,agent,role,pr_number,lifecycle_generation,state,
                 created_at,updated_at,expires_at)
             VALUES ('attempt-invalid-state',1,'Worker','worker',7,1,'invalid',1,1,999);",
            "attempt state CHECK must reject unknown states"
        );
        assert_rejected!(
            "INSERT INTO github_collaboration_attempts(
                 attempt_id,task_id,agent,role,pr_number,lifecycle_generation,active_run_id,
                 state,created_at,updated_at,expires_at)
             VALUES ('attempt-duplicate-run',1,'Worker','worker',7,1,'run-1','active',1,1,999);",
            "active run identity must be unique per attempt"
        );
        assert_rejected!(
            "INSERT INTO github_collaboration_attempts(
                 attempt_id,task_id,agent,role,pr_number,lifecycle_generation,state,
                 review_sealed,created_at,updated_at,expires_at)
             VALUES ('attempt-invalid-sealed',1,'Worker','worker',7,1,'active',2,1,1,999);",
            "review_sealed must remain a boolean"
        );

        assert_rejected!(
            "INSERT INTO github_agent_operations(
                 operation_id,client_request_id,attempt_id,created_by_run_id,task_id,agent,
                 role,pr_number,kind,request_json,state,deadline_at,created_at,updated_at,expires_at)
             VALUES ('operation-invalid-role','client-invalid-role','attempt-1','run-1',1,
                     'Worker','invalid',7,'comment','{}','queued',999,1,1,999);",
            "operation role CHECK must reject unknown roles"
        );
        assert_rejected!(
            "INSERT INTO github_agent_operations(
                 operation_id,client_request_id,attempt_id,created_by_run_id,task_id,agent,
                 role,pr_number,kind,request_json,state,deadline_at,created_at,updated_at,expires_at)
             VALUES ('operation-invalid-state','client-invalid-state','attempt-1','run-1',1,
                     'Worker','worker',7,'comment','{}','invalid',999,1,1,999);",
            "operation state CHECK must reject unknown states"
        );
        assert_rejected!(
            "INSERT INTO github_agent_operations(
                 operation_id,client_request_id,attempt_id,created_by_run_id,task_id,agent,
                 role,pr_number,kind,request_json,state,send_state,deadline_at,created_at,updated_at,expires_at)
             VALUES ('operation-invalid-send','client-invalid-send','attempt-1','run-1',1,
                     'Worker','worker',7,'comment','{}','queued','invalid',999,1,1,999);",
            "operation send-state CHECK must reject unknown states"
        );
        assert_rejected!(
            "INSERT INTO github_agent_operations(
                 operation_id,client_request_id,attempt_id,created_by_run_id,task_id,agent,
                 role,pr_number,kind,request_json,state,deadline_at,created_at,updated_at,expires_at)
             VALUES ('operation-duplicate-client','client-1','attempt-1','run-1',1,
                     'Worker','worker',7,'comment','{}','queued',999,1,1,999);",
            "client request identity must be unique within an attempt"
        );
        conn.execute_batch(
            "INSERT INTO github_agent_operations(
                 operation_id,client_request_id,attempt_id,created_by_run_id,task_id,agent,
                 role,pr_number,kind,request_json,state,deadline_at,review_sequence,created_at,
                 updated_at,expires_at)
             VALUES ('operation-sequence-1','client-sequence-1','attempt-1','run-1',1,
                     'Worker','worker',7,'comment','{}','queued',999,1,1,1,999);",
        )
        .unwrap();
        assert_rejected!(
            "INSERT INTO github_agent_operations(
                 operation_id,client_request_id,attempt_id,created_by_run_id,task_id,agent,
                 role,pr_number,kind,request_json,state,deadline_at,review_sequence,created_at,
                 updated_at,expires_at)
             VALUES ('operation-sequence-duplicate','client-sequence-2','attempt-1','run-1',1,
                     'Worker','worker',7,'comment','{}','queued',999,1,1,1,999);",
            "review sequence must be unique within an attempt"
        );

        assert_rejected!(
            "INSERT INTO github_review_publication_slots(
                 publisher_scope,pr_number,task_id,state,created_at,updated_at)
             VALUES ('scope-invalid-state',7,1,'invalid',1,1);",
            "publication-slot state CHECK must reject unknown states"
        );
        assert_rejected!(
            "INSERT INTO github_review_publication_slots(
                 publisher_scope,pr_number,task_id,state,create_send_state,created_at,updated_at)
             VALUES ('scope-invalid-send',7,1,'probing','invalid',1,1);",
            "publication-slot send-state CHECK must reject unknown states"
        );
        assert_rejected!(
            "INSERT INTO github_review_publication_slots(
                 publisher_scope,pr_number,task_id,state,created_at,updated_at)
             VALUES ('scope-1',7,1,'probing',1,1);",
            "publication slots must be unique per publisher scope and PR"
        );
        assert_rejected!(
            "INSERT INTO github_review_publication_slots(
                 publisher_scope,pr_number,task_id,attempt_id,state,created_at,updated_at)
             VALUES ('scope-2',8,1,'attempt-1','owned',1,1);",
            "an attempt may own only one publication slot"
        );
    }

    #[test]
    fn migrates_v60_adds_github_collaboration_storage_with_closed_states() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("v60-github-collaboration.db");
        prepare_v60_github_collaboration_db(&path);

        let conn = open(&path).unwrap();
        assert_eq!(
            conn.query_row("PRAGMA user_version", [], |row| row.get::<_, i64>(0))
                .unwrap(),
            SCHEMA_VERSION
        );
        for table in [
            "github_collaboration_attempts",
            "github_agent_operations",
            "github_review_publication_slots",
        ] {
            assert_eq!(
                conn.query_row(
                    "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name=?1",
                    [table],
                    |row| row.get::<_, i64>(0),
                )
                .unwrap(),
                1,
                "{table} must be created by the v60 migration"
            );
        }
        assert_github_collaboration_constraints(&conn);
    }

    #[test]
    fn fresh_schema_github_collaboration_storage_matches_migrated_constraints() {
        let dir = tempfile::tempdir().unwrap();
        let conn = open(&dir.path().join("fresh-github-collaboration.db")).unwrap();
        assert_eq!(
            conn.query_row(
                "SELECT COUNT(*) FROM sqlite_master
                 WHERE type='trigger' AND name='github_agent_operations_request_immutable'",
                [],
                |row| row.get::<_, i64>(0),
            )
            .unwrap(),
            1
        );
        assert_github_collaboration_constraints(&conn);
    }

    #[test]
    fn migrates_v62_adds_collaboration_turn_binding_columns_without_backfill() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("v62-collaboration-turn-binding.db");
        let conn = open(&path).unwrap();
        conn.execute_batch(
            "DROP TABLE github_review_publication_slots;
             DROP TABLE github_agent_operations;
             DROP TABLE github_collaboration_attempts;
             CREATE TABLE github_collaboration_attempts (
                 attempt_id TEXT PRIMARY KEY,
                 task_id INTEGER NOT NULL REFERENCES tasks(id),
                 agent TEXT NOT NULL,
                 role TEXT NOT NULL CHECK(role IN ('worker','reviewer')),
                 pr_number INTEGER NOT NULL,
                 head_sha TEXT,
                 lifecycle_generation INTEGER NOT NULL,
                 active_run_id TEXT REFERENCES run_capabilities(run_id),
                 review_owner_marker TEXT UNIQUE,
                 state TEXT NOT NULL
                     CHECK(state IN ('active','awaiting_resume','completed','revoked')),
                 review_sealed INTEGER NOT NULL DEFAULT 0 CHECK(review_sealed IN (0,1)),
                 next_review_sequence INTEGER NOT NULL DEFAULT 0,
                 created_at INTEGER NOT NULL,
                 updated_at INTEGER NOT NULL,
                 expires_at INTEGER NOT NULL,
                 UNIQUE(active_run_id)
             );
             PRAGMA user_version=62;",
        )
        .unwrap();
        drop(conn);

        let migrated = open(&path).unwrap();
        assert_eq!(
            migrated
                .query_row("PRAGMA user_version", [], |row| row.get::<_, i64>(0))
                .unwrap(),
            SCHEMA_VERSION
        );
        for column in ["turn_provider", "turn_continuation_id", "pending_turn_json"] {
            assert!(
                column_exists(&migrated, "github_collaboration_attempts", column).unwrap(),
                "v63 must add {column} without guessing a legacy turn binding"
            );
        }
    }

    #[test]
    fn migrates_v63_to_v64_adds_outbox_revalidation_and_active_claim_columns() {
        // Regression guard for the "already-at-latest short-circuit" trap:
        // a v63 daemon DB stopped at user_version=63 must actually re-enter
        // the migration and gain the six revalidation/claim columns plus the
        // guarded active-claim partial UNIQUE index. Seed an in-flight v63
        // operation row so a destructive rebuild (e.g. table drop) would be
        // caught by its disappearance from the migrated database.
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("v63-outbox-active-claim.db");
        {
            let conn = open(&path).unwrap();
            conn.execute_batch(
                "INSERT INTO tasks(id,title,status,created_by,created_at,updated_at)
                 VALUES (1,'src','working','owner',1,1);
                 INSERT INTO run_capabilities(run_id,task_id,agent,role,created_at)
                 VALUES ('run-legacy',1,'Worker','worker',1);
                 INSERT INTO github_collaboration_attempts(
                     attempt_id,task_id,agent,role,pr_number,lifecycle_generation,
                     active_run_id,state,created_at,updated_at,expires_at
                 ) VALUES ('att-legacy',1,'Worker','worker',7,1,'run-legacy',
                           'active',1,1,999);
                 INSERT INTO github_agent_operations(
                     operation_id,client_request_id,attempt_id,created_by_run_id,
                     task_id,agent,role,pr_number,kind,request_json,
                     state,send_state,deadline_at,created_at,updated_at,expires_at
                 ) VALUES ('op-legacy','req-legacy','att-legacy','run-legacy',
                           1,'Worker','worker',7,'pull_request_read','{}',
                           'queued','not_started',999,1,1,999);",
            )
            .unwrap();
            // The v63 trigger and index must go before their v64 dependencies
            // can be dropped from this otherwise-current schema fixture.
            conn.execute_batch(
                "DROP TRIGGER github_agent_operations_request_immutable;
                 DROP INDEX IF EXISTS github_agent_operations_one_active;",
            )
            .unwrap();
            for col in [
                "lifecycle_generation",
                "reviewer_launch_sha",
                "group_key",
                "claimed_at",
                "execution_started_at",
                "active",
            ] {
                let dropped = conn.execute(
                    &format!("ALTER TABLE github_agent_operations DROP COLUMN {col}"),
                    [],
                );
                assert!(
                    dropped.is_ok(),
                    "seed drop for {col} must succeed: {dropped:?}"
                );
            }
            conn.execute_batch(
                "CREATE TRIGGER github_agent_operations_request_immutable
                 BEFORE UPDATE OF operation_id, client_request_id, attempt_id, created_by_run_id,
                                  task_id, agent, role, pr_number, head_sha, kind, request_json,
                                  github_marker, created_at ON github_agent_operations
                 BEGIN
                     SELECT RAISE(ABORT, 'github operation request is immutable after enqueue');
                 END;
                 PRAGMA user_version=63;",
            )
            .unwrap();
        }

        let migrated = open(&path).unwrap();
        assert_eq!(
            migrated
                .query_row("PRAGMA user_version", [], |row| row.get::<_, i64>(0))
                .unwrap(),
            SCHEMA_VERSION
        );
        for col in [
            "lifecycle_generation",
            "reviewer_launch_sha",
            "group_key",
            "claimed_at",
            "execution_started_at",
            "active",
        ] {
            assert!(
                column_exists(&migrated, "github_agent_operations", col).unwrap(),
                "v64 must add github_agent_operations.{col}"
            );
        }
        // The seed row survives — v64 is additive, not a destructive rebuild.
        let seeded: i64 = migrated
            .query_row(
                "SELECT COUNT(*) FROM github_agent_operations WHERE operation_id='op-legacy'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(seeded, 1, "legacy operation row must survive v64 migration");
        // Backfill: pre-existing rows inherit active=0 so the claim child sees
        // them as unclaimed rather than mis-detecting them as live claims.
        let active: i64 = migrated
            .query_row(
                "SELECT active FROM github_agent_operations WHERE operation_id='op-legacy'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(active, 0);
        // The guarded partial UNIQUE index must be present after migration.
        let idx: i64 = migrated
            .query_row(
                "SELECT COUNT(*) FROM sqlite_master
                 WHERE type='index' AND name='github_agent_operations_one_active'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(idx, 1);

        for (column, value) in [
            ("lifecycle_generation", "2"),
            ("reviewer_launch_sha", "'different-sha'"),
            ("group_key", "'different-group'"),
        ] {
            assert!(
                migrated
                    .execute_batch(&format!(
                        "UPDATE github_agent_operations SET {column}={value} \
                         WHERE operation_id='op-legacy'"
                    ))
                    .is_err(),
                "v64 revalidation field {column} must be immutable after migration"
            );
        }

        // Idempotency: re-entering `migrate_txn` (not the early return) with
        // the columns/index already present must be a no-op — stamp
        // user_version=63 back without touching the schema so the migration
        // re-runs against an already-migrated table.
        migrated.execute_batch("PRAGMA user_version=63;").unwrap();
        drop(migrated);
        let reopened = open(&path).unwrap();
        assert_eq!(
            reopened
                .query_row("PRAGMA user_version", [], |row| row.get::<_, i64>(0))
                .unwrap(),
            SCHEMA_VERSION
        );
        let seeded_again: i64 = reopened
            .query_row(
                "SELECT COUNT(*) FROM github_agent_operations WHERE operation_id='op-legacy'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(seeded_again, 1);
    }

    #[test]
    fn concurrent_v60_github_collaboration_migration_is_idempotent() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("concurrent-v60-github-collaboration.db");
        prepare_v60_github_collaboration_db(&path);

        let contenders = 8;
        let concurrently_open = || {
            let barrier = std::sync::Arc::new(std::sync::Barrier::new(contenders));
            let mut joins = Vec::with_capacity(contenders);
            for _ in 0..contenders {
                let path = path.clone();
                let barrier = barrier.clone();
                joins.push(std::thread::spawn(move || {
                    barrier.wait();
                    open(&path)
                }));
            }
            for join in joins {
                drop(join.join().unwrap().unwrap());
            }
        };
        concurrently_open();

        // Re-enter the v60 path with all three tables already present: SCHEMA_SQL must stay
        // idempotent under another concurrent open race, not merely after the latest-version
        // short circuit.
        let raw = Connection::open(&path).unwrap();
        raw.execute_batch("PRAGMA user_version=60;").unwrap();
        drop(raw);
        concurrently_open();

        let conn = open(&path).unwrap();
        assert_eq!(
            conn.query_row("PRAGMA user_version", [], |row| row.get::<_, i64>(0))
                .unwrap(),
            SCHEMA_VERSION
        );
        assert_eq!(
            conn.query_row(
                "SELECT COUNT(*) FROM sqlite_master
                 WHERE type='table' AND name='github_agent_operations'",
                [],
                |row| row.get::<_, i64>(0),
            )
            .unwrap(),
            1
        );
    }

    #[test]
    fn migrates_v61_to_v62_adds_canonical_operation_immutability_trigger_idempotently() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("v61-github-collaboration.db");
        prepare_v60_github_collaboration_db(&path);

        let conn = open(&path).unwrap();
        conn.execute_batch(
            "DROP TRIGGER github_agent_operations_request_immutable;
             PRAGMA user_version=61;",
        )
        .unwrap();
        drop(conn);

        let migrated = open(&path).unwrap();
        assert_eq!(
            migrated
                .query_row("PRAGMA user_version", [], |row| row.get::<_, i64>(0))
                .unwrap(),
            SCHEMA_VERSION
        );
        assert_eq!(
            migrated
                .query_row(
                    "SELECT COUNT(*) FROM sqlite_master
                     WHERE type='trigger' AND name='github_agent_operations_request_immutable'",
                    [],
                    |row| row.get::<_, i64>(0),
                )
                .unwrap(),
            1
        );
        migrated
            .execute_batch(
                "INSERT INTO tasks(id,title,status,created_by,created_at,updated_at)
                     VALUES (1,'collaboration','in-review','owner',1,1);
                 INSERT INTO run_capabilities(run_id,task_id,agent,role,created_at)
                     VALUES ('reviewer-run',1,'Reviewer','reviewer',1);
                 INSERT INTO github_collaboration_attempts(
                     attempt_id,task_id,agent,role,pr_number,lifecycle_generation,active_run_id,
                     state,created_at,updated_at,expires_at
                 ) VALUES ('attempt-v61',1,'Reviewer','reviewer',42,3,'reviewer-run',
                           'active',10,10,1000);
                 INSERT INTO github_agent_operations(
                     operation_id,client_request_id,attempt_id,created_by_run_id,
                     task_id,agent,role,pr_number,kind,request_json,state,
                     deadline_at,created_at,updated_at,expires_at
                 ) VALUES ('operation-v61','request-v61','attempt-v61','reviewer-run',
                           1,'Reviewer','reviewer',42,'add_issue_comment','{\"body\":\"hello\"}',
                           'queued',100,10,10,1000);",
            )
            .unwrap();
        assert!(
            migrated
                .execute(
                    "UPDATE github_agent_operations SET request_json='{\"body\":\"mutated\"}'
                     WHERE operation_id='operation-v61'",
                    [],
                )
                .is_err(),
            "enqueued canonical GitHub request payload must be immutable"
        );
        assert_eq!(
            migrated
                .query_row(
                    "SELECT request_json FROM github_agent_operations WHERE operation_id='operation-v61'",
                    [],
                    |row| row.get::<_, String>(0),
                )
                .unwrap(),
            r#"{"body":"hello"}"#
        );

        // Re-enter the v62 migration with the trigger and data already present.
        migrated.execute_batch("PRAGMA user_version=61;").unwrap();
        drop(migrated);
        let reopened = open(&path).unwrap();
        assert_eq!(
            reopened
                .query_row("PRAGMA user_version", [], |row| row.get::<_, i64>(0))
                .unwrap(),
            SCHEMA_VERSION
        );
        assert_eq!(
            reopened
                .query_row(
                    "SELECT COUNT(*) FROM sqlite_master
                     WHERE type='trigger' AND name='github_agent_operations_request_immutable'",
                    [],
                    |row| row.get::<_, i64>(0),
                )
                .unwrap(),
            1
        );
        assert_eq!(
            reopened
                .query_row(
                    "SELECT request_json FROM github_agent_operations WHERE operation_id='operation-v61'",
                    [],
                    |row| row.get::<_, String>(0),
                )
                .unwrap(),
            r#"{"body":"hello"}"#
        );
    }

    #[test]
    fn migrates_empty_legacy_parallel_v61_to_canonical_v62_idempotently() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("legacy-parallel-v61.db");
        prepare_legacy_parallel_v61_db(&path, false);

        let migrated = open(&path).unwrap();
        assert_eq!(
            migrated
                .query_row("PRAGMA user_version", [], |row| row.get::<_, i64>(0))
                .unwrap(),
            SCHEMA_VERSION
        );
        assert_legacy_parallel_objects_absent(&migrated);
        for table in [
            "github_collaboration_attempts",
            "github_agent_operations",
            "github_review_publication_slots",
        ] {
            assert_eq!(
                migrated
                    .query_row(
                        "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name=?1",
                        [table],
                        |row| row.get::<_, i64>(0),
                    )
                    .unwrap(),
                1,
                "{table} must exist after legacy-v61 reconciliation"
            );
        }
        assert_eq!(
            migrated
                .query_row(
                    "SELECT COUNT(*) FROM sqlite_master
                     WHERE type='trigger' AND name='github_agent_operations_request_immutable'",
                    [],
                    |row| row.get::<_, i64>(0),
                )
                .unwrap(),
            1
        );

        migrated.execute_batch("PRAGMA user_version=61;").unwrap();
        drop(migrated);
        let reopened = open(&path).unwrap();
        assert_eq!(
            reopened
                .query_row("PRAGMA user_version", [], |row| row.get::<_, i64>(0))
                .unwrap(),
            SCHEMA_VERSION
        );
        assert_legacy_parallel_objects_absent(&reopened);
        assert_eq!(
            reopened
                .query_row(
                    "SELECT COUNT(*) FROM sqlite_master
                     WHERE type='trigger' AND name='github_agent_operations_request_immutable'",
                    [],
                    |row| row.get::<_, i64>(0),
                )
                .unwrap(),
            1
        );
    }

    #[test]
    fn legacy_parallel_v61_rows_fail_loudly_without_loss() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("legacy-parallel-v61-rows.db");
        prepare_legacy_parallel_v61_db(&path, true);

        let error = open(&path).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("legacy v61 collaboration storage contains rows"),
            "migration must fail loudly rather than discard legacy rows: {error}"
        );

        let raw = Connection::open(&path).unwrap();
        assert_eq!(
            raw.query_row("PRAGMA user_version", [], |row| row.get::<_, i64>(0))
                .unwrap(),
            61,
            "a failed reconciliation must leave the migration unadvanced"
        );
        for table in ["collaboration_attempts", "github_operations"] {
            assert_eq!(
                raw.query_row(
                    "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name=?1",
                    [table],
                    |row| row.get::<_, i64>(0),
                )
                .unwrap(),
                1,
                "{table} must remain after a loud migration failure"
            );
        }
        assert_eq!(
            raw.query_row("SELECT COUNT(*) FROM collaboration_attempts", [], |row| row
                .get::<_, i64>(0))
                .unwrap(),
            1
        );
        assert_eq!(
            raw.query_row("SELECT COUNT(*) FROM github_operations", [], |row| row
                .get::<_, i64>(0))
                .unwrap(),
            1
        );
        assert_eq!(
            raw.query_row(
                "SELECT COUNT(*) FROM sqlite_master
                 WHERE type='table' AND name='github_agent_operations'",
                [],
                |row| row.get::<_, i64>(0),
            )
            .unwrap(),
            0,
            "the failed transaction must roll back canonical table creation"
        );
    }

    #[test]
    fn incomplete_legacy_parallel_v61_fails_loudly_without_loss() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("incomplete-legacy-parallel-v61.db");
        prepare_legacy_parallel_v61_db(&path, true);

        let raw = Connection::open(&path).unwrap();
        raw.execute_batch("DROP TABLE github_operations;").unwrap();
        drop(raw);

        let error = open(&path).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("legacy v61 collaboration storage is incomplete"),
            "migration must fail loudly rather than remove a partial legacy pair: {error}"
        );

        let raw = Connection::open(&path).unwrap();
        assert_eq!(
            raw.query_row("PRAGMA user_version", [], |row| row.get::<_, i64>(0))
                .unwrap(),
            61,
            "a failed incomplete-pair reconciliation must leave the migration unadvanced"
        );
        assert_eq!(
            raw.query_row("SELECT COUNT(*) FROM collaboration_attempts", [], |row| row
                .get::<_, i64>(0))
                .unwrap(),
            1,
            "the surviving legacy table and its row must be preserved"
        );
        assert_eq!(
            raw.query_row(
                "SELECT COUNT(*) FROM sqlite_master
                 WHERE type='table' AND name='github_agent_operations'",
                [],
                |row| row.get::<_, i64>(0),
            )
            .unwrap(),
            0,
            "the failed transaction must roll back canonical table creation"
        );
    }

    #[test]
    fn migration_refuses_newer_than_v62_database() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("newer-than-v62.db");
        let raw = Connection::open(&path).unwrap();
        raw.execute_batch(&format!("PRAGMA user_version={};", SCHEMA_VERSION + 1))
            .unwrap();
        drop(raw);

        assert!(matches!(
            open(&path),
            Err(QuorumError::SchemaTooNew {
                db,
                bin: SCHEMA_VERSION
            }) if db == SCHEMA_VERSION + 1
        ));
    }

    #[test]
    fn migration_integrity_check_rolls_back_and_stays_unadvanced_on_dangling_ref() {
        // A v56 DB carrying a PRE-EXISTING dangling child reference must not silently
        // migrate. The in-transaction foreign_key_check must fail the migration so it rolls
        // back, `user_version` stays 56, and every subsequent open fails identically instead
        // of taking the `current == SCHEMA_VERSION` early return over a corrupt schema.
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("dangling-ref-v56.db");
        {
            let conn = Connection::open(&path).unwrap();
            apply_pragmas(&conn).unwrap();
            conn.pragma_update(None, "foreign_keys", true).unwrap();
            // Narrow (pre-v57) role_assignments plus a child table whose row points at a
            // role_assignments id that does not exist — a dangling reference seeded with
            // enforcement briefly off (as it would be on a corrupted real DB).
            conn.execute_batch(
                "CREATE TABLE role_assignments (
                     id                  INTEGER PRIMARY KEY AUTOINCREMENT,
                     responsibility_key  TEXT NOT NULL UNIQUE,
                     task_id             INTEGER,
                     pr_number           INTEGER,
                     role                TEXT NOT NULL CHECK(role IN
                                             ('classifier','planner','worker','reviewer','collector')),
                     review_stage        TEXT CHECK(review_stage IN ('r1','r2')),
                     complexity          TEXT,
                     profile_id          TEXT NOT NULL,
                     provider            TEXT NOT NULL,
                     runner              TEXT NOT NULL,
                     model               TEXT NOT NULL,
                     effort              TEXT NOT NULL,
                     pool_key            TEXT NOT NULL,
                     policy_generation   TEXT NOT NULL,
                     created_at          INTEGER NOT NULL,
                     CHECK((role = 'reviewer' AND review_stage IS NOT NULL) OR
                           (role != 'reviewer' AND review_stage IS NULL))
                 );
                 CREATE TABLE ra_child (
                     id                 INTEGER PRIMARY KEY AUTOINCREMENT,
                     role_assignment_id INTEGER REFERENCES role_assignments(id)
                 );
                 PRAGMA foreign_keys=OFF;
                 INSERT INTO ra_child(id, role_assignment_id) VALUES (1, 999);
                 PRAGMA foreign_keys=ON;
                 PRAGMA user_version=56;",
            )
            .unwrap();
        }

        // Helper: read the on-disk version without going through migrate().
        let version = |p: &std::path::Path| -> i64 {
            let raw = Connection::open(p).unwrap();
            raw.query_row("PRAGMA user_version", [], |row| row.get(0))
                .unwrap()
        };

        // First open fails loud; the migration rolled back, so the version stays 56.
        let err1 = open(&path).unwrap_err();
        assert!(
            format!("{err1}").contains("dangling foreign-key references"),
            "unexpected error: {err1}"
        );
        assert_eq!(version(&path), 56, "user_version must not advance past 56");

        // A SECOND identical open must ALSO fail — never silently succeed by taking the
        // `current == SCHEMA_VERSION` early return over the still-corrupt schema.
        let err2 = open(&path).unwrap_err();
        assert!(
            format!("{err2}").contains("dangling foreign-key references"),
            "second open unexpectedly did not fail the same way: {err2}"
        );
        assert_eq!(
            version(&path),
            56,
            "user_version must still be 56 after retry"
        );
    }

    #[test]
    fn fresh_schema_has_exact_dormant_review_followup_shape_and_constraints() {
        fn columns(
            conn: &Connection,
            table: &str,
        ) -> Vec<(String, String, i64, Option<String>, i64)> {
            let mut stmt = conn
                .prepare(
                    "SELECT name,type,\"notnull\",dflt_value,pk
                     FROM pragma_table_info(?1) ORDER BY cid",
                )
                .unwrap();
            stmt.query_map([table], |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                ))
            })
            .unwrap()
            .collect::<std::result::Result<Vec<_>, _>>()
            .unwrap()
        }

        fn foreign_keys(conn: &Connection, table: &str) -> Vec<(String, String, String)> {
            let mut stmt = conn
                .prepare(
                    "SELECT \"from\",\"table\",\"to\"
                     FROM pragma_foreign_key_list(?1) ORDER BY \"from\"",
                )
                .unwrap();
            stmt.query_map([table], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
                .unwrap()
                .collect::<std::result::Result<Vec<_>, _>>()
                .unwrap()
        }

        let dir = tempfile::tempdir().unwrap();
        let conn = open(&dir.path().join("followups.db")).unwrap();
        conn.pragma_update(None, "foreign_keys", true).unwrap();

        assert_eq!(
            columns(&conn, "review_followup_batches"),
            vec![
                ("pr_number".into(), "INTEGER".into(), 0, None, 1),
                ("task_id".into(), "INTEGER".into(), 1, None, 0),
                ("graph_id".into(), "INTEGER".into(), 0, None, 0),
                ("source_task_id".into(), "INTEGER".into(), 1, None, 0),
                ("collector_version".into(), "TEXT".into(), 1, None, 0),
                ("artifact_count".into(), "INTEGER".into(), 1, None, 0),
                ("state".into(), "TEXT".into(), 1, None, 0),
                ("created_at".into(), "INTEGER".into(), 1, None, 0),
                ("updated_at".into(), "INTEGER".into(), 1, None, 0),
            ]
        );
        assert_eq!(
            columns(&conn, "review_followup_artifacts"),
            vec![
                ("id".into(), "INTEGER".into(), 0, None, 1),
                ("pr_number".into(), "INTEGER".into(), 1, None, 0),
                ("ordinal".into(), "INTEGER".into(), 1, None, 0),
                ("technical_impact".into(), "TEXT".into(), 1, None, 0),
                ("scope_relationship".into(), "TEXT".into(), 1, None, 0),
                ("concern".into(), "TEXT".into(), 1, None, 0),
                ("non_blocking_reason".into(), "TEXT".into(), 1, None, 0),
                ("affected_behavior".into(), "TEXT".into(), 1, None, 0),
                ("desired_outcome".into(), "TEXT".into(), 1, None, 0),
                (
                    "verification_expectations".into(),
                    "TEXT".into(),
                    1,
                    None,
                    0,
                ),
                ("evidence_ids".into(), "TEXT".into(), 1, None, 0),
                ("disposition".into(), "TEXT".into(), 0, None, 0),
                ("disposition_reason".into(), "TEXT".into(), 0, None, 0),
                ("linked_task_id".into(), "INTEGER".into(), 0, None, 0),
                ("created_task_id".into(), "INTEGER".into(), 0, None, 0),
                ("created_at".into(), "INTEGER".into(), 1, None, 0),
                ("updated_at".into(), "INTEGER".into(), 1, None, 0),
            ]
        );
        assert_eq!(
            foreign_keys(&conn, "review_followup_batches"),
            vec![
                ("graph_id".into(), "task_decompositions".into(), "id".into()),
                ("source_task_id".into(), "tasks".into(), "id".into()),
                ("task_id".into(), "tasks".into(), "id".into()),
            ]
        );
        assert_eq!(
            foreign_keys(&conn, "review_followup_artifacts"),
            vec![
                ("created_task_id".into(), "tasks".into(), "id".into()),
                ("linked_task_id".into(), "tasks".into(), "id".into()),
                (
                    "pr_number".into(),
                    "review_followup_batches".into(),
                    "pr_number".into(),
                ),
            ]
        );
        assert_eq!(
            conn.query_row(
                "SELECT type,\"notnull\",dflt_value
                 FROM pragma_table_info('review_collection_runs')
                 WHERE name='followup_count'",
                [],
                |row| Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, i64>(1)?,
                    row.get::<_, String>(2)?
                )),
            )
            .unwrap(),
            ("INTEGER".into(), 1, "0".into())
        );

        conn.execute_batch(
            "INSERT INTO tasks(id,title,status,created_by,created_at,updated_at) VALUES
                 (1,'source','done','owner',1,1),
                 (2,'linked','open','owner',1,1),
                 (3,'created','open','owner',1,1);
             INSERT INTO task_decompositions(
                 id,source_task_id,state,active,freeze_active,planned_source_revision,
                 created_at,updated_at)
             VALUES (10,1,'completed',0,0,1,1,1);",
        )
        .unwrap();

        let insert_batch = |pr_number: i64,
                            task_id: i64,
                            graph_id: Option<i64>,
                            source_task_id: i64,
                            state: &str| {
            conn.execute(
                "INSERT INTO review_followup_batches(
                     pr_number,task_id,graph_id,source_task_id,collector_version,
                     artifact_count,state,created_at,updated_at)
                 VALUES (?1,?2,?3,?4,'followups-v1',6,?5,1,1)",
                rusqlite::params![pr_number, task_id, graph_id, source_task_id, state],
            )
        };
        insert_batch(100, 1, Some(10), 1, "collected").unwrap();
        conn.execute(
            "UPDATE review_followup_batches SET state='assessing' WHERE pr_number=100",
            [],
        )
        .unwrap();
        conn.execute(
            "UPDATE review_followup_batches SET state='resolved' WHERE pr_number=100",
            [],
        )
        .unwrap();
        assert!(insert_batch(101, 1, None, 1, "invalid").is_err());
        assert!(insert_batch(102, 999, None, 1, "collected").is_err());
        assert!(insert_batch(103, 1, Some(999), 1, "collected").is_err());
        assert!(insert_batch(104, 1, None, 999, "collected").is_err());

        let insert_artifact = |ordinal: i64,
                               impact: &str,
                               scope: &str,
                               disposition: Option<&str>,
                               linked_task_id: Option<i64>,
                               created_task_id: Option<i64>| {
            conn.execute(
                "INSERT INTO review_followup_artifacts(
                     pr_number,ordinal,technical_impact,scope_relationship,concern,
                     non_blocking_reason,affected_behavior,desired_outcome,
                     verification_expectations,evidence_ids,disposition,
                     disposition_reason,linked_task_id,created_task_id,created_at,updated_at)
                 VALUES (100,?1,?2,?3,'concern','reason','behavior','outcome',
                         '[\"verify\"]','[1]',?4,NULL,?5,?6,1,1)",
                rusqlite::params![
                    ordinal,
                    impact,
                    scope,
                    disposition,
                    linked_task_id,
                    created_task_id
                ],
            )
        };

        for (ordinal, impact, scope, disposition, linked, created) in [
            (0, "critical", "pre_existing", None, None, None),
            (1, "major", "out_of_scope", Some("linked"), Some(2), None),
            (
                2,
                "minor",
                "threat_model_expansion",
                Some("created"),
                None,
                Some(3),
            ),
            (3, "nit", "defense_in_depth", Some("dismissed"), None, None),
            (
                4,
                "critical",
                "future_requirement",
                Some("deferred"),
                None,
                None,
            ),
            (5, "major", "design_debt", None, None, None),
        ] {
            insert_artifact(ordinal, impact, scope, disposition, linked, created).unwrap();
        }

        assert!(insert_artifact(6, "invalid", "pre_existing", None, None, None).is_err());
        assert!(insert_artifact(6, "major", "invalid", None, None, None).is_err());
        assert!(insert_artifact(6, "major", "pre_existing", Some("invalid"), None, None).is_err());
        assert!(insert_artifact(6, "major", "pre_existing", None, Some(2), None).is_err());
        assert!(insert_artifact(6, "major", "pre_existing", Some("linked"), None, None).is_err());
        assert!(insert_artifact(
            6,
            "major",
            "pre_existing",
            Some("created"),
            Some(2),
            Some(3)
        )
        .is_err());
        assert!(
            insert_artifact(6, "major", "pre_existing", Some("dismissed"), None, Some(3)).is_err()
        );
        assert!(
            insert_artifact(6, "major", "pre_existing", Some("linked"), Some(999), None).is_err()
        );
        assert!(insert_artifact(0, "major", "pre_existing", None, None, None).is_err());
        assert!(conn
            .execute(
                "INSERT INTO review_followup_artifacts(
                     pr_number,ordinal,technical_impact,scope_relationship,concern,
                     non_blocking_reason,affected_behavior,desired_outcome,
                     verification_expectations,evidence_ids,created_at,updated_at)
                 VALUES (999,0,'major','pre_existing','c','r','b','o','[]','[]',1,1)",
                [],
            )
            .is_err());
    }

    #[test]
    fn populated_v42_migration_adds_dormant_followups_without_changing_history() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("v42-followups.db");
        {
            let conn = open(&path).unwrap();
            conn.execute_batch(
                "INSERT INTO tasks(id,title,body,status,priority,labels,assignee,created_by,
                     created_at,updated_at,refs,author,reviewer,rework_round,review_only)
                 VALUES (41,'historical task','body','done',7,'[\"old\"]','worker','owner',
                         10,20,'{\"pr\":410}','worker','reviewer',2,0);
                 INSERT INTO review_findings(
                     id,pr_number,task_id,reviewer,kind,author_pushback,pushback_accepted,
                     severity,text,source_endpoint,created_at,addressed_status,evidence_ids,
                     collector_model,collector_version)
                 VALUES (51,410,41,'reviewer','suggestion',1,0,'minor','historical finding',
                         'pulls',30,'unaddressed','[{\"kind\":\"review\",\"id\":1}]',
                         'old-model','old-v1');
                 INSERT INTO review_collection_runs(
                     pr_number,task_id,status,error,collector_model,collector_version,
                     findings_count,attempted_at,completed_at,role_assignment_id)
                 VALUES (410,41,'success',NULL,'old-model','old-v1',1,30,31,NULL);
                 DROP TABLE review_followup_artifacts;
                 DROP TABLE review_followup_batches;
                 ALTER TABLE review_collection_runs DROP COLUMN followup_count;
                 PRAGMA user_version=42;",
            )
            .unwrap();
        }

        let conn = open(&path).unwrap();
        assert!(column_exists(&conn, "review_collection_runs", "followup_count").unwrap());
        for table in ["review_followup_batches", "review_followup_artifacts"] {
            assert!(conn
                .query_row(
                    "SELECT EXISTS(
                         SELECT 1 FROM sqlite_master WHERE type='table' AND name=?1)",
                    [table],
                    |row| row.get::<_, bool>(0),
                )
                .unwrap());
        }
        let historical_json = |sql| {
            conn.query_row(sql, [], |row| row.get::<_, String>(0))
                .unwrap()
        };
        assert_eq!(
            historical_json(
                "SELECT json_array(id,title,body,status,priority,labels,assignee,created_by,
                        created_at,updated_at,refs,author,reviewer,rework_round,review_only)
                 FROM tasks WHERE id=41"
            ),
            r#"[41,"historical task","body","done",7,"[\"old\"]","worker","owner",10,20,"{\"pr\":410}","worker","reviewer",2,0]"#
        );
        assert_eq!(
            historical_json(
                "SELECT json_array(id,pr_number,task_id,reviewer,kind,author_pushback,
                        pushback_accepted,severity,text,source_endpoint,created_at,
                        addressed_status,evidence_ids,collector_model,collector_version)
                 FROM review_findings WHERE id=51"
            ),
            r#"[51,410,41,"reviewer","suggestion",1,0,"minor","historical finding","pulls",30,"unaddressed","[{\"kind\":\"review\",\"id\":1}]","old-model","old-v1"]"#
        );
        assert_eq!(
            historical_json(
                "SELECT json_array(pr_number,task_id,status,error,collector_model,
                        collector_version,findings_count,followup_count,attempted_at,
                        completed_at,role_assignment_id)
                 FROM review_collection_runs WHERE pr_number=410"
            ),
            r#"[410,41,"success",null,"old-model","old-v1",1,0,30,31,null]"#
        );
        assert_eq!(
            conn.query_row("PRAGMA user_version", [], |row| row.get::<_, i64>(0))
                .unwrap(),
            SCHEMA_VERSION
        );
        drop(conn);

        let reopened = open(&path).unwrap();
        assert_eq!(
            reopened
                .query_row(
                    "SELECT findings_count,followup_count FROM review_collection_runs
                     WHERE pr_number=410",
                    [],
                    |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?)),
                )
                .unwrap(),
            (1, 0)
        );
    }

    #[test]
    fn populated_v43_migration_adds_assessment_tables_and_enforces_all_authority() {
        fn unique_indexes(conn: &Connection, table: &str) -> Vec<(String, bool, Vec<String>)> {
            let mut stmt = conn
                .prepare("SELECT name,partial FROM pragma_index_list(?1) WHERE \"unique\"=1")
                .unwrap();
            let indexes = stmt
                .query_map([table], |row| {
                    Ok((row.get::<_, String>(0)?, row.get::<_, bool>(1)?))
                })
                .unwrap()
                .collect::<std::result::Result<Vec<_>, _>>()
                .unwrap();
            indexes
                .into_iter()
                .map(|(name, partial)| {
                    let columns = conn
                        .prepare("SELECT name FROM pragma_index_info(?1) ORDER BY seqno")
                        .unwrap()
                        .query_map([&name], |row| row.get::<_, String>(0))
                        .unwrap()
                        .collect::<std::result::Result<Vec<_>, _>>()
                        .unwrap();
                    (name, partial, columns)
                })
                .collect()
        }

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("v43-assessments.db");
        {
            let conn = open(&path).unwrap();
            conn.pragma_update(None, "foreign_keys", true).unwrap();
            conn.execute_batch(
                "INSERT INTO tasks(id,title,status,created_by,created_at,updated_at) VALUES
                     (1,'source one','done','owner',1,1),
                     (2,'source two','done','owner',1,1);
                 INSERT INTO review_followup_batches(
                     pr_number,task_id,source_task_id,collector_version,
                     artifact_count,state,created_at,updated_at)
                 VALUES (100,1,1,'followups-v1',2,'collected',1,1);
                 INSERT INTO review_followup_artifacts(
                     id,pr_number,ordinal,technical_impact,scope_relationship,concern,
                     non_blocking_reason,affected_behavior,desired_outcome,
                     verification_expectations,evidence_ids,created_at,updated_at)
                 VALUES
                     (11,100,0,'major','out_of_scope','one','reason','behavior','outcome',
                      '[\"verify\"]','[{\"kind\":\"review\",\"id\":1}]',1,1),
                     (12,100,1,'minor','design_debt','two','reason','behavior','outcome',
                      '[\"verify\"]','[{\"kind\":\"review\",\"id\":2}]',1,1);
                 DROP TABLE review_followup_assessment_artifacts;
                 DROP TABLE review_followup_assessments;
                 PRAGMA user_version=43;",
            )
            .unwrap();
        }

        let conn = open(&path).unwrap();
        conn.pragma_update(None, "foreign_keys", true).unwrap();
        for table in [
            "review_followup_assessments",
            "review_followup_assessment_artifacts",
        ] {
            assert!(conn
                .query_row(
                    "SELECT EXISTS(
                         SELECT 1 FROM sqlite_master WHERE type='table' AND name=?1)",
                    [table],
                    |row| row.get::<_, bool>(0),
                )
                .unwrap());
        }

        let assessment_indexes = unique_indexes(&conn, "review_followup_assessments");
        assert!(assessment_indexes
            .iter()
            .any(|(_, partial, columns)| !partial && columns == &["scope_kind", "scope_id"]));
        assert!(assessment_indexes.iter().any(|(name, partial, columns)| {
            name == "one_active_followup_assessment" && *partial && columns == &["target"]
        }));
        let membership_indexes = unique_indexes(&conn, "review_followup_assessment_artifacts");
        assert!(membership_indexes
            .iter()
            .any(|(_, _, columns)| columns == &["artifact_id"]));

        let insert_assessment = |id: i64,
                                 target: &str,
                                 scope_kind: &str,
                                 scope_id: i64,
                                 source_task_id: i64,
                                 active: i64| {
            conn.execute(
                "INSERT INTO review_followup_assessments(
                     id,target,scope_kind,scope_id,source_task_id,state,active,
                     membership_sealed,created_at,updated_at)
                 VALUES (?1,?2,?3,?4,?5,'pending',?6,0,1,1)",
                rusqlite::params![id, target, scope_kind, scope_id, source_task_id, active],
            )
        };
        insert_assessment(21, "shared-authority", "task", 1, 1, 0).unwrap();
        assert!(insert_assessment(22, "another-target", "task", 1, 1, 0).is_err());
        insert_assessment(22, "shared-authority", "graph", 10, 1, 1).unwrap();
        assert!(conn
            .execute(
                "UPDATE review_followup_assessments SET active=1 WHERE id=21",
                [],
            )
            .is_err());
        insert_assessment(23, "followup:task:2", "task", 2, 2, 0).unwrap();
        assert!(insert_assessment(24, "invalid-scope", "repo", 3, 1, 0).is_err());
        assert!(conn
            .execute(
                "INSERT INTO review_followup_assessments(
                     id,target,scope_kind,scope_id,source_task_id,state,active,
                     created_at,updated_at)
                 VALUES (24,'invalid-state','graph',11,1,'retrying',0,1,1)",
                [],
            )
            .is_err());

        conn.execute(
            "INSERT INTO review_followup_assessment_artifacts(assessment_id,artifact_id)
             VALUES (21,11)",
            [],
        )
        .unwrap();
        assert!(conn
            .execute(
                "INSERT INTO review_followup_assessment_artifacts(assessment_id,artifact_id)
                 VALUES (23,11)",
                [],
            )
            .is_err());
        conn.execute(
            "INSERT INTO review_followup_assessment_artifacts(assessment_id,artifact_id)
             VALUES (23,12)",
            [],
        )
        .unwrap();
        conn.execute(
            "UPDATE review_followup_assessments SET membership_sealed=1
             WHERE id IN (21,23)",
            [],
        )
        .unwrap();
        assert!(conn
            .execute(
                "UPDATE review_followup_assessments SET membership_sealed=0 WHERE id=21",
                [],
            )
            .is_err());
        assert_eq!(
            conn.query_row("PRAGMA user_version", [], |row| row.get::<_, i64>(0))
                .unwrap(),
            SCHEMA_VERSION
        );
    }

    #[test]
    fn populated_v44_migration_seals_existing_membership_and_bounds_counters() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("v44-assessment-guards.db");
        {
            let conn = open(&path).unwrap();
            conn.execute_batch(
                "DROP TRIGGER review_followup_membership_no_update;
                 DROP TRIGGER review_followup_membership_no_delete;
                 DROP TRIGGER review_followup_assessment_counter_insert_bound;
                 DROP TRIGGER review_followup_assessment_counter_update_bound;
                 DROP TRIGGER review_followup_membership_insert_unsealed;
                 DROP TRIGGER review_followup_membership_no_unseal;
                 ALTER TABLE review_followup_assessments DROP COLUMN membership_sealed;
                 INSERT INTO tasks(id,title,status,created_by,created_at,updated_at)
                 VALUES (1,'source','done','owner',1,1),
                        (2,'other','done','owner',1,1);
                 INSERT INTO review_followup_batches(
                     pr_number,task_id,source_task_id,collector_version,
                     artifact_count,state,created_at,updated_at)
                 VALUES (100,1,1,'followups-v1',1,'collected',1,1),
                        (200,2,2,'followups-v1',1,'collected',1,1);
                 INSERT INTO review_followup_artifacts(
                     id,pr_number,ordinal,technical_impact,scope_relationship,concern,
                     non_blocking_reason,affected_behavior,desired_outcome,
                     verification_expectations,evidence_ids,created_at,updated_at)
                 VALUES
                     (11,100,0,'major','out_of_scope','one','reason','behavior','outcome',
                      '[\"verify\"]','[{\"kind\":\"review\",\"id\":1}]',1,1),
                     (12,200,0,'minor','design_debt','two','reason','behavior','outcome',
                      '[\"verify\"]','[{\"kind\":\"review\",\"id\":2}]',1,1);
                 INSERT INTO review_followup_assessments(
                     id,target,scope_kind,scope_id,source_task_id,state,active,
                     proposal_attempts,provider_failures,created_at,updated_at)
                 VALUES (21,'followup:task:1','task',1,1,'pending',0,2,1,2,2);
                 INSERT INTO review_followup_assessment_artifacts(assessment_id,artifact_id)
                 VALUES (21,11);
                 PRAGMA user_version=44;",
            )
            .unwrap();
        }

        let conn = open(&path).unwrap();
        assert_eq!(
            conn.query_row(
                "SELECT state,membership_sealed,proposal_attempts,provider_failures,
                        (SELECT artifact_id FROM review_followup_assessment_artifacts
                         WHERE assessment_id=21)
                 FROM review_followup_assessments WHERE id=21",
                [],
                |row| Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, i64>(1)?,
                    row.get::<_, i64>(2)?,
                    row.get::<_, i64>(3)?,
                    row.get::<_, i64>(4)?,
                )),
            )
            .unwrap(),
            ("pending".into(), 1, 2, 1, 11)
        );
        assert_eq!(
            conn.query_row(
                "SELECT count(*) FROM sqlite_master
                 WHERE type='trigger' AND name IN (
                     'review_followup_membership_no_update',
                     'review_followup_membership_no_delete',
                     'review_followup_assessment_counter_insert_bound',
                     'review_followup_assessment_counter_update_bound',
                     'review_followup_membership_insert_unsealed',
                     'review_followup_membership_no_unseal')",
                [],
                |row| row.get::<_, i64>(0),
            )
            .unwrap(),
            6
        );
        assert!(conn
            .execute(
                "UPDATE review_followup_assessment_artifacts
                 SET artifact_id=12 WHERE assessment_id=21",
                [],
            )
            .is_err());
        assert!(conn
            .execute(
                "DELETE FROM review_followup_assessment_artifacts WHERE assessment_id=21",
                [],
            )
            .is_err());
        assert!(conn
            .execute(
                "INSERT INTO review_followup_assessment_artifacts(assessment_id,artifact_id)
                 VALUES (21,12)",
                [],
            )
            .is_err());
        assert!(conn
            .execute(
                "UPDATE review_followup_assessments SET membership_sealed=0 WHERE id=21",
                [],
            )
            .is_err());
        assert!(conn
            .execute(
                "UPDATE review_followup_assessments SET proposal_attempts=4 WHERE id=21",
                [],
            )
            .is_err());
        assert_eq!(
            conn.query_row("PRAGMA user_version", [], |row| row.get::<_, i64>(0))
                .unwrap(),
            SCHEMA_VERSION
        );
    }

    #[test]
    fn populated_v46_migration_adds_closed_completion_provenance_without_backfill() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("v46-completion-provenance.db");
        {
            let conn = open(&path).unwrap();
            conn.execute_batch(
                "INSERT INTO tasks(
                     id,title,status,created_by,created_at,updated_at,refs,
                     completion_provenance)
                 VALUES
                     (71,'legacy done with PR','done','owner',1,1,'{\"pr\":701}','merged'),
                     (72,'legacy open','open','owner',1,1,NULL,NULL);
                 ALTER TABLE tasks DROP COLUMN completion_provenance;
                 PRAGMA user_version=46;",
            )
            .unwrap();
        }

        let conn = open(&path).unwrap();
        assert!(column_exists(&conn, "tasks", "completion_provenance").unwrap());
        assert_eq!(
            conn.query_row(
                "SELECT completion_provenance FROM tasks WHERE id=71",
                [],
                |row| row.get::<_, Option<String>>(0),
            )
            .unwrap(),
            None,
            "migration must not infer merge provenance from legacy done + refs.pr"
        );
        conn.execute(
            "UPDATE tasks SET completion_provenance='merged' WHERE id=71",
            [],
        )
        .unwrap();
        conn.execute(
            "UPDATE tasks SET completion_provenance='manual' WHERE id=72",
            [],
        )
        .unwrap();
        assert!(conn
            .execute(
                "UPDATE tasks SET completion_provenance='unknown' WHERE id=72",
                [],
            )
            .is_err());
        assert_eq!(
            conn.query_row("PRAGMA user_version", [], |row| row.get::<_, i64>(0))
                .unwrap(),
            SCHEMA_VERSION
        );
        drop(conn);

        let reopened = open(&path).unwrap();
        assert_eq!(
            reopened
                .query_row(
                    "SELECT json_array(
                         (SELECT completion_provenance FROM tasks WHERE id=71),
                         (SELECT completion_provenance FROM tasks WHERE id=72))",
                    [],
                    |row| row.get::<_, String>(0),
                )
                .unwrap(),
            r#"["merged","manual"]"#
        );
    }

    #[test]
    fn v47_split_lineages_converge_on_complete_v48_schema() {
        // Main and PR #565 independently used schema version 47: main added
        // completion_provenance, while the PR added the durable-reference
        // indexes later consumed by the rotating task-sweep cursor. Model
        // both deployed shapes and prove either one upgrades to the complete
        // merged schema instead of short-circuiting at the shared version.
        let dir = tempfile::tempdir().unwrap();
        let main_v47 = dir.path().join("main-v47.db");
        {
            let conn = open(&main_v47).unwrap();
            conn.execute_batch(
                "DROP TABLE sweep_cursors;
                 DROP INDEX decomposition_cleanup_task;
                 DROP INDEX review_followup_batches_task;
                 DROP INDEX review_followup_batches_source_task;
                 DROP INDEX review_followup_artifacts_linked_task;
                 DROP INDEX review_followup_artifacts_created_task;
                 DROP INDEX review_followup_assessments_source_task;
                 PRAGMA user_version=47;",
            )
            .unwrap();
            assert!(column_exists(&conn, "tasks", "completion_provenance").unwrap());
        }

        let pr_v47 = dir.path().join("pr-v47.db");
        {
            let conn = open(&pr_v47).unwrap();
            conn.execute_batch(
                "ALTER TABLE tasks DROP COLUMN completion_provenance;
                 PRAGMA user_version=47;",
            )
            .unwrap();
        }

        for path in [&main_v47, &pr_v47] {
            let conn = open(path).unwrap();
            assert!(column_exists(&conn, "tasks", "completion_provenance").unwrap());
            assert_eq!(
                conn.query_row(
                    "SELECT count(*) FROM sqlite_master
                     WHERE type='table' AND name='sweep_cursors'",
                    [],
                    |row| row.get::<_, i64>(0),
                )
                .unwrap(),
                1
            );
            assert_eq!(
                conn.query_row(
                    "SELECT count(*) FROM sqlite_master
                     WHERE type='index' AND name IN (
                         'decomposition_cleanup_task',
                         'review_followup_batches_task',
                         'review_followup_batches_source_task',
                         'review_followup_artifacts_linked_task',
                         'review_followup_artifacts_created_task',
                         'review_followup_assessments_source_task')",
                    [],
                    |row| row.get::<_, i64>(0),
                )
                .unwrap(),
                6
            );
            assert_eq!(
                conn.query_row("PRAGMA user_version", [], |row| row.get::<_, i64>(0))
                    .unwrap(),
                SCHEMA_VERSION
            );
            drop(conn);

            // The converged schema is stable on the normal equal-version path.
            assert_eq!(
                open(path)
                    .unwrap()
                    .query_row("PRAGMA user_version", [], |row| row.get::<_, i64>(0))
                    .unwrap(),
                SCHEMA_VERSION
            );
        }
    }

    #[test]
    fn v38_to_v42_migration_adds_routing_authority_and_nullable_evidence_links() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("v38.db");
        {
            let conn = Connection::open(&path).unwrap();
            conn.execute_batch(
                "CREATE TABLE agent_runs(
                    id INTEGER PRIMARY KEY AUTOINCREMENT, task_id INTEGER NOT NULL,
                    agent_name TEXT NOT NULL, role TEXT NOT NULL, model TEXT NOT NULL,
                    effort TEXT NOT NULL, spawned_at INTEGER NOT NULL, ended_at INTEGER,
                    end_reason TEXT, sub_role TEXT, provider TEXT
                 );
                 CREATE TABLE task_decompositions(
                    id INTEGER PRIMARY KEY, active INTEGER NOT NULL DEFAULT 0,
                    freeze_active INTEGER NOT NULL DEFAULT 0,
                    accepted_proposal_json TEXT
                 );
                 CREATE TABLE review_collection_runs(
                    pr_number INTEGER PRIMARY KEY, task_id INTEGER, status TEXT,
                    error TEXT, collector_model TEXT, collector_version TEXT,
                    findings_count INTEGER, attempted_at INTEGER, completed_at INTEGER
                 );
                 INSERT INTO agent_runs(task_id,agent_name,role,model,effort,provider,spawned_at)
                    VALUES (1,'old-worker','worker','old-model','high','codex',2);
                 PRAGMA user_version=38;",
            )
            .unwrap();
        }

        let conn = open(&path).unwrap();
        for table in ["role_assignments", "routing_cursors"] {
            assert!(conn
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name=?1)",
                    [table],
                    |row| row.get::<_, bool>(0),
                )
                .unwrap());
        }
        assert!(column_exists(&conn, "agent_runs", "role_assignment_id").unwrap());
        assert!(column_exists(&conn, "task_decompositions", "planner_assignment_id").unwrap());
        assert!(column_exists(&conn, "review_collection_runs", "role_assignment_id").unwrap());
        let historical: (String, Option<i64>) = conn
            .query_row(
                "SELECT model,role_assignment_id FROM agent_runs WHERE id=1",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!(historical, ("old-model".into(), None));
        assert_eq!(
            conn.query_row("PRAGMA user_version", [], |row| row.get::<_, i64>(0))
                .unwrap(),
            SCHEMA_VERSION
        );
    }

    #[test]
    fn v34_migration_adds_nullable_continue_pr_without_reinterpreting_history() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("v34.db");
        {
            let conn = Connection::open(&path).unwrap();
            conn.execute_batch(
                "CREATE TABLE tasks (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    title TEXT NOT NULL, body TEXT, status TEXT NOT NULL,
                    priority INTEGER NOT NULL DEFAULT 0, labels TEXT, assignee TEXT,
                    created_by TEXT NOT NULL, created_at INTEGER NOT NULL,
                    updated_at INTEGER NOT NULL, refs TEXT, depends_on TEXT,
                    sticky_until INTEGER, orig TEXT, author TEXT, reviewer TEXT,
                    rework_round INTEGER NOT NULL DEFAULT 0,
                    review_only INTEGER NOT NULL DEFAULT 0,
                    recovery_attempts INTEGER NOT NULL DEFAULT 0
                 );
                 INSERT INTO tasks
                    (title,status,created_by,created_at,updated_at,refs)
                    VALUES ('historical','failed','boss',1,1,'{\"pr\":19}');
                 PRAGMA user_version = 34;",
            )
            .unwrap();
        }

        let conn = open(&path).unwrap();
        let version: i64 = conn
            .query_row("PRAGMA user_version", [], |row| row.get(0))
            .unwrap();
        assert_eq!(version, SCHEMA_VERSION);
        let continue_pr: Option<i64> = conn
            .query_row("SELECT continue_pr FROM tasks WHERE id=1", [], |row| {
                row.get(0)
            })
            .unwrap();
        assert_eq!(continue_pr, None);
        drop(conn);

        let reopened = open(&path).unwrap();
        assert!(column_exists(&reopened, "tasks", "continue_pr").unwrap());
    }

    #[test]
    fn migrates_v35_to_v36_adds_bounded_terminal_retry_indexes() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("v35.db");
        {
            let conn = Connection::open(&path).unwrap();
            apply_pragmas(&conn).unwrap();
            conn.execute_batch(
                "BEGIN;
                 CREATE TABLE tasks (
                     id INTEGER PRIMARY KEY AUTOINCREMENT,
                     title TEXT NOT NULL,
                     status TEXT NOT NULL,
                     priority INTEGER NOT NULL DEFAULT 0,
                     created_by TEXT NOT NULL,
                     created_at INTEGER NOT NULL,
                     updated_at INTEGER NOT NULL,
                     refs TEXT
                 );
                 INSERT INTO tasks(title,status,created_by,created_at,updated_at,refs)
                     VALUES
                     ('clean terminal','done','boss',1,1,'{\"pr\":1}'),
                     ('corrupt terminal','failed','boss',2,2,
                      '{\"daemon_rework_retry_requested\":true}'),
                     ('malformed refs','cancelled','boss',3,3,'{');
                 PRAGMA user_version = 35;
                 COMMIT;",
            )
            .unwrap();
        }

        let conn = open(&path).unwrap();
        let version: i64 = conn
            .query_row("PRAGMA user_version", [], |row| row.get(0))
            .unwrap();
        assert_eq!(version, SCHEMA_VERSION);
        let index_count: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM sqlite_master
                 WHERE type='index'
                   AND name IN ('tasks_terminal_retry_id',
                                'tasks_terminal_retry_recent')",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(
            index_count, 2,
            "v35 database must gain both candidate indexes"
        );

        let predicate = "status IN ('done','failed','cancelled')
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
             )";
        let plan = |sql: &str| {
            conn.prepare(sql)
                .unwrap()
                .query_map([], |row| row.get::<_, String>(3))
                .unwrap()
                .collect::<rusqlite::Result<Vec<_>>>()
                .unwrap()
                .join(" | ")
        };
        let reconcile_plan = plan(&format!(
            "EXPLAIN QUERY PLAN
             SELECT id FROM tasks INDEXED BY tasks_terminal_retry_id
             WHERE {predicate} ORDER BY id LIMIT 8"
        ));
        assert!(
            reconcile_plan.contains("tasks_terminal_retry_id"),
            "reconciliation must use its candidate-only index: {reconcile_plan}"
        );
        assert!(
            !reconcile_plan.contains("USE TEMP B-TREE"),
            "reconciliation must not sort the candidate set: {reconcile_plan}"
        );

        let status_plan = plan(&format!(
            "EXPLAIN QUERY PLAN
             SELECT id,status,updated_at
             FROM tasks INDEXED BY tasks_terminal_retry_recent
             WHERE {predicate}
             ORDER BY updated_at DESC,id DESC LIMIT 10"
        ));
        assert!(
            status_plan.contains("tasks_terminal_retry_recent"),
            "status must use its candidate-only index: {status_plan}"
        );
        assert!(
            !status_plan.contains("USE TEMP B-TREE"),
            "status must not sort the candidate set: {status_plan}"
        );

        let candidates: Vec<i64> = conn
            .prepare(&format!(
                "SELECT id FROM tasks INDEXED BY tasks_terminal_retry_id
                 WHERE {predicate} ORDER BY id"
            ))
            .unwrap()
            .query_map([], |row| row.get(0))
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap();
        assert_eq!(
            candidates,
            vec![2],
            "clean terminal history stays outside the index"
        );
    }

    #[test]
    fn migrates_split_lineage_v37_adds_task_revision_authority() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("split-v37.db");
        {
            let conn = Connection::open(&path).unwrap();
            apply_pragmas(&conn).unwrap();
            conn.execute_batch(
                "BEGIN;
                 CREATE TABLE tasks (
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
                     continue_pr INTEGER
                 );
                 INSERT INTO tasks(
                     title,body,status,priority,created_by,created_at,updated_at,refs
                 ) VALUES ('preserved','body','done',7,'owner',10,11,'{\"pr\":493}');
                 PRAGMA user_version = 37;
                 COMMIT;",
            )
            .unwrap();
        }

        let conn = open(&path).unwrap();
        let row: (String, String, i64, i64, i64) = conn
            .query_row(
                "SELECT title,status,priority,revision,edit_count FROM tasks WHERE id=1",
                [],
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
        assert_eq!(row, ("preserved".into(), "done".into(), 7, 1, 0));
        assert_eq!(
            conn.query_row("PRAGMA user_version", [], |row| row.get::<_, i64>(0))
                .unwrap(),
            SCHEMA_VERSION
        );

        drop(conn);
        let reopened = open(&path).unwrap();
        assert!(column_exists(&reopened, "tasks", "revision").unwrap());
        assert!(column_exists(&reopened, "tasks", "edit_count").unwrap());
    }

    #[test]
    fn migrates_v39_branch_allocations_with_nullable_provenance() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("v39-branch-provenance.db");
        {
            let conn = Connection::open(&path).unwrap();
            conn.execute_batch(
                "CREATE TABLE task_branches (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    task_id INTEGER NOT NULL UNIQUE,
                    branch TEXT NOT NULL UNIQUE,
                    worktree TEXT NOT NULL,
                    allocated_by TEXT NOT NULL,
                    allocated_at INTEGER NOT NULL
                 );
                 INSERT INTO task_branches(
                    task_id,branch,worktree,allocated_by,allocated_at)
                 VALUES (7,'daemon/legacy-t7','/tmp/legacy-t7','legacy',10);
                 PRAGMA user_version = 39;",
            )
            .unwrap();
        }

        let conn = open(&path).unwrap();
        let row: (i64, String, String, Option<String>) = conn
            .query_row(
                "SELECT task_id,branch,worktree,provenance_sha FROM task_branches WHERE task_id=7",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )
            .unwrap();
        assert_eq!(
            row,
            (7, "daemon/legacy-t7".into(), "/tmp/legacy-t7".into(), None)
        );
        assert_eq!(
            conn.query_row("PRAGMA user_version", [], |row| row.get::<_, i64>(0))
                .unwrap(),
            SCHEMA_VERSION
        );
        drop(conn);
        let reopened = open(&path).unwrap();
        assert!(column_exists(&reopened, "task_branches", "provenance_sha").unwrap());
        assert!(reopened
            .query_row(
                "SELECT provenance_sha IS NULL FROM task_branches WHERE task_id=7",
                [],
                |row| row.get::<_, bool>(0),
            )
            .unwrap());
    }

    #[test]
    fn migrates_v1_messages_to_v2_recipient_column() {
        // Simulate a pre-existing v1 DB (no `recipient` column, user_version=1) with one
        // row, then re-open with the current binary and verify the column is added without
        // losing the row.
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("q.db");
        {
            let c = Connection::open(&p).unwrap();
            apply_pragmas(&c).unwrap();
            c.execute_batch(
                "BEGIN IMMEDIATE;
                 CREATE TABLE messages (
                    seq INTEGER PRIMARY KEY AUTOINCREMENT,
                    ts INTEGER NOT NULL,
                    author TEXT NOT NULL,
                    topic TEXT NOT NULL,
                    kind TEXT NOT NULL,
                    body TEXT NOT NULL,
                    refs TEXT,
                    expires_at INTEGER NOT NULL
                 );
                 INSERT INTO messages(ts, author, topic, kind, body, refs, expires_at)
                 VALUES (1, 'A', 'hub', 'info', 'pre-migration', NULL, 9999);
                 PRAGMA user_version = 1;
                 COMMIT;",
            )
            .unwrap();
        }
        let c = open(&p).unwrap();
        let v: i64 = c
            .query_row("PRAGMA user_version", [], |r| r.get(0))
            .unwrap();
        assert_eq!(v, SCHEMA_VERSION);
        assert!(column_exists(&c, "messages", "recipient").unwrap());
        // recipient is NULL for the pre-existing row (treated as a broadcast).
        let (body, recipient): (String, Option<String>) = c
            .query_row(
                "SELECT body, recipient FROM messages WHERE seq=1",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!(body, "pre-migration");
        assert!(recipient.is_none());
    }

    #[test]
    fn migrates_v2_to_v3_adds_events_table() {
        // Simulate a v2 DB (pre-events) with the v2 messages shape, then re-open and verify
        // the new `events` table is created without losing any existing rows.
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("q.db");
        {
            let c = Connection::open(&p).unwrap();
            apply_pragmas(&c).unwrap();
            c.execute_batch(
                "BEGIN IMMEDIATE;
                 CREATE TABLE messages (
                    seq INTEGER PRIMARY KEY AUTOINCREMENT,
                    ts INTEGER NOT NULL,
                    author TEXT NOT NULL,
                    topic TEXT NOT NULL,
                    kind TEXT NOT NULL,
                    body TEXT NOT NULL,
                    refs TEXT,
                    expires_at INTEGER NOT NULL,
                    recipient TEXT
                 );
                 INSERT INTO messages(ts, author, topic, kind, body, refs, expires_at)
                 VALUES (1, 'A', 'hub', 'info', 'pre-events', NULL, 9999);
                 PRAGMA user_version = 2;
                 COMMIT;",
            )
            .unwrap();
        }
        let c = open(&p).unwrap();
        let v: i64 = c
            .query_row("PRAGMA user_version", [], |r| r.get(0))
            .unwrap();
        assert_eq!(v, SCHEMA_VERSION);
        // events table exists and is empty
        let n: i64 = c
            .query_row("SELECT count(*) FROM events", [], |r| r.get(0))
            .unwrap();
        assert_eq!(n, 0);
        // existing message still there
        let body: String = c
            .query_row("SELECT body FROM messages WHERE seq=1", [], |r| r.get(0))
            .unwrap();
        assert_eq!(body, "pre-events");
    }

    #[test]
    fn migration_is_idempotent_when_already_at_latest() {
        // Calling open() twice must not re-run ALTER (which would fail on duplicate column).
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("q.db");
        let _ = open(&p).unwrap();
        let c = open(&p).unwrap();
        assert!(column_exists(&c, "messages", "recipient").unwrap());
        assert!(column_exists(&c, "tasks", "depends_on").unwrap());
        // v6 review-as-task columns are added by ALTER on upgrades and by SCHEMA_SQL on fresh.
        assert!(column_exists(&c, "tasks", "sticky_until").unwrap());
        assert!(column_exists(&c, "tasks", "orig").unwrap());
        // v5 control table is created via SCHEMA_SQL on every open — verify it exists.
        let n: i64 = c
            .query_row(
                "SELECT count(*) FROM sqlite_master WHERE type='table' AND name='control'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(n, 1, "control table missing");
    }

    #[test]
    fn migrates_v5_to_v6_adds_review_columns_without_disturbing_existing_rows() {
        // Simulate a v5 DB (control table present, sticky_until + orig absent, user_version=5)
        // with seeded rows; re-open and verify the new columns land NULL without losing data.
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("q.db");
        {
            let c = Connection::open(&p).unwrap();
            apply_pragmas(&c).unwrap();
            // v5 tasks shape: depends_on present, sticky_until/orig absent.
            c.execute_batch(
                "BEGIN IMMEDIATE;
                 CREATE TABLE tasks (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    title TEXT NOT NULL, body TEXT, status TEXT NOT NULL,
                    priority INTEGER NOT NULL DEFAULT 0, labels TEXT, assignee TEXT,
                    created_by TEXT NOT NULL, created_at INTEGER NOT NULL,
                    updated_at INTEGER NOT NULL, refs TEXT, depends_on TEXT
                 );
                 INSERT INTO tasks(title, status, priority, created_by, created_at, updated_at)
                 VALUES ('pre-review-cols', 'open', 5, 'boss', 1, 1);
                 PRAGMA user_version = 5;
                 COMMIT;",
            )
            .unwrap();
        }
        let c = open(&p).unwrap();
        let v: i64 = c
            .query_row("PRAGMA user_version", [], |r| r.get(0))
            .unwrap();
        assert_eq!(v, SCHEMA_VERSION);
        assert!(column_exists(&c, "tasks", "sticky_until").unwrap());
        assert!(column_exists(&c, "tasks", "orig").unwrap());
        // Pre-existing row: new columns are NULL, original data preserved.
        let (title, priority, sticky, orig): (String, i64, Option<i64>, Option<String>) = c
            .query_row(
                "SELECT title, priority, sticky_until, orig FROM tasks WHERE id=1",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
            .unwrap();
        assert_eq!(title, "pre-review-cols");
        assert_eq!(priority, 5);
        assert!(sticky.is_none());
        assert!(orig.is_none());
    }

    #[test]
    fn migrates_v4_to_v5_adds_control_table_without_disturbing_existing_rows() {
        // Simulate a v4 DB (depends_on present, no control table, user_version=4) with a
        // seeded task + message; re-open and verify the control table is created and the
        // existing rows are preserved.
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("q.db");
        {
            let c = Connection::open(&p).unwrap();
            apply_pragmas(&c).unwrap();
            c.execute_batch(
                "BEGIN IMMEDIATE;
                 CREATE TABLE messages (
                    seq INTEGER PRIMARY KEY AUTOINCREMENT,
                    ts INTEGER NOT NULL, author TEXT NOT NULL, topic TEXT NOT NULL,
                    kind TEXT NOT NULL, body TEXT NOT NULL, refs TEXT,
                    expires_at INTEGER NOT NULL, recipient TEXT
                 );
                 CREATE TABLE tasks (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    title TEXT NOT NULL, body TEXT, status TEXT NOT NULL,
                    priority INTEGER NOT NULL DEFAULT 0, labels TEXT, assignee TEXT,
                    created_by TEXT NOT NULL, created_at INTEGER NOT NULL,
                    updated_at INTEGER NOT NULL, refs TEXT, depends_on TEXT
                 );
                 INSERT INTO messages(ts, author, topic, kind, body, expires_at)
                 VALUES (1, 'A', 'hub', 'info', 'pre-control', 9999);
                 INSERT INTO tasks(title, status, priority, created_by, created_at, updated_at)
                 VALUES ('pre-control-task', 'open', 0, 'boss', 1, 1);
                 PRAGMA user_version = 4;
                 COMMIT;",
            )
            .unwrap();
        }
        let c = open(&p).unwrap();
        let v: i64 = c
            .query_row("PRAGMA user_version", [], |r| r.get(0))
            .unwrap();
        assert_eq!(v, SCHEMA_VERSION);
        // control table now exists and starts empty.
        let n: i64 = c
            .query_row("SELECT count(*) FROM control", [], |r| r.get(0))
            .unwrap();
        assert_eq!(n, 0);
        // Pre-existing rows untouched.
        let body: String = c
            .query_row("SELECT body FROM messages WHERE seq=1", [], |r| r.get(0))
            .unwrap();
        assert_eq!(body, "pre-control");
        let title: String = c
            .query_row("SELECT title FROM tasks WHERE id=1", [], |r| r.get(0))
            .unwrap();
        assert_eq!(title, "pre-control-task");
    }

    #[test]
    fn migrates_v3_to_v4_adds_depends_on_column() {
        // Simulate a v3 DB (events table present, tasks.depends_on absent, user_version=3)
        // with a pre-existing task row; re-open and verify the column lands without losing
        // the row.
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("q.db");
        {
            let c = Connection::open(&p).unwrap();
            apply_pragmas(&c).unwrap();
            // v3 shape: tasks WITHOUT depends_on. Re-CREATE at the v3 shape + seed.
            c.execute_batch(
                "BEGIN IMMEDIATE;
                 CREATE TABLE tasks (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    title TEXT NOT NULL, body TEXT,
                    status TEXT NOT NULL,
                    priority INTEGER NOT NULL DEFAULT 0,
                    labels TEXT, assignee TEXT,
                    created_by TEXT NOT NULL,
                    created_at INTEGER NOT NULL,
                    updated_at INTEGER NOT NULL,
                    refs TEXT
                 );
                 INSERT INTO tasks(title, status, priority, created_by, created_at, updated_at)
                 VALUES ('pre-existing', 'open', 0, 'boss', 1, 1);
                 PRAGMA user_version = 3;
                 COMMIT;",
            )
            .unwrap();
        }
        let c = open(&p).unwrap();
        let v: i64 = c
            .query_row("PRAGMA user_version", [], |r| r.get(0))
            .unwrap();
        assert_eq!(v, SCHEMA_VERSION);
        assert!(column_exists(&c, "tasks", "depends_on").unwrap());
        // depends_on is NULL for the pre-existing row (treated as no-deps → ready).
        let (title, deps): (String, Option<String>) = c
            .query_row("SELECT title, depends_on FROM tasks WHERE id=1", [], |r| {
                Ok((r.get(0)?, r.get(1)?))
            })
            .unwrap();
        assert_eq!(title, "pre-existing");
        assert!(deps.is_none());
    }

    #[test]
    fn migrates_v4_to_v5_adds_task_notes_table() {
        // Simulate a v4 DB (events + depends_on present, but task_notes absent,
        // user_version=4) with a pre-existing task; re-open and verify the new table is
        // created without losing data.
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("q.db");
        {
            let c = Connection::open(&p).unwrap();
            apply_pragmas(&c).unwrap();
            c.execute_batch(
                "BEGIN IMMEDIATE;
                 CREATE TABLE tasks (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    title TEXT NOT NULL, body TEXT,
                    status TEXT NOT NULL,
                    priority INTEGER NOT NULL DEFAULT 0,
                    labels TEXT, assignee TEXT,
                    created_by TEXT NOT NULL,
                    created_at INTEGER NOT NULL,
                    updated_at INTEGER NOT NULL,
                    refs TEXT,
                    depends_on TEXT
                 );
                 INSERT INTO tasks(title, status, priority, created_by, created_at, updated_at)
                 VALUES ('pre-notes', 'open', 0, 'boss', 1, 1);
                 PRAGMA user_version = 4;
                 COMMIT;",
            )
            .unwrap();
        }
        let c = open(&p).unwrap();
        let v: i64 = c
            .query_row("PRAGMA user_version", [], |r| r.get(0))
            .unwrap();
        assert_eq!(v, SCHEMA_VERSION);
        // task_notes table now exists and is empty.
        let n: i64 = c
            .query_row("SELECT count(*) FROM task_notes", [], |r| r.get(0))
            .unwrap();
        assert_eq!(n, 0);
        // existing task still there
        let title: String = c
            .query_row("SELECT title FROM tasks WHERE id=1", [], |r| r.get(0))
            .unwrap();
        assert_eq!(title, "pre-notes");
    }

    #[test]
    fn migrates_v7_to_v8_adds_agents_tier_column_without_disturbing_existing_rows() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("q.db");
        {
            let c = Connection::open(&p).unwrap();
            apply_pragmas(&c).unwrap();
            c.execute_batch(
                "BEGIN IMMEDIATE;
                 CREATE TABLE agents (
                    id TEXT PRIMARY KEY,
                    first_seen INTEGER NOT NULL,
                    last_seen INTEGER NOT NULL
                 );
                 INSERT INTO agents(id, first_seen, last_seen) VALUES ('pre-tier', 100, 200);
                 PRAGMA user_version = 7;
                 COMMIT;",
            )
            .unwrap();
        }
        let c = open(&p).unwrap();
        let v: i64 = c
            .query_row("PRAGMA user_version", [], |r| r.get(0))
            .unwrap();
        assert_eq!(v, SCHEMA_VERSION);
        assert!(column_exists(&c, "agents", "tier").unwrap());
        let (id, tier): (String, Option<String>) = c
            .query_row("SELECT id, tier FROM agents WHERE id='pre-tier'", [], |r| {
                Ok((r.get(0)?, r.get(1)?))
            })
            .unwrap();
        assert_eq!(id, "pre-tier");
        assert!(tier.is_none(), "tier must default NULL for existing rows");
    }

    #[test]
    fn migrates_v8_to_v9_adds_task_branches_table_without_disturbing_existing_rows() {
        // Issue #98: v9 is a net-new `task_branches` table. The migration is satisfied
        // entirely by SCHEMA_SQL's `CREATE TABLE IF NOT EXISTS` running on every open; no
        // ALTER is needed. Verify (a) the table exists post-open, (b) PRAGMA user_version
        // is bumped to SCHEMA_VERSION, and (c) a pre-existing v8 `tasks` row is untouched.
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("q.db");
        {
            let c = Connection::open(&p).unwrap();
            apply_pragmas(&c).unwrap();
            // Minimal v8 shape: just enough for a tasks row to round-trip.
            c.execute_batch(
                "BEGIN IMMEDIATE;
                 CREATE TABLE tasks (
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
                    orig TEXT
                 );
                 INSERT INTO tasks(title, status, created_by, created_at, updated_at)
                 VALUES ('pre-v9', 'open', 'boss', 100, 100);
                 PRAGMA user_version = 8;
                 COMMIT;",
            )
            .unwrap();
        }
        let c = open(&p).unwrap();
        let v: i64 = c
            .query_row("PRAGMA user_version", [], |r| r.get(0))
            .unwrap();
        assert_eq!(v, SCHEMA_VERSION);
        // (a) task_branches table now exists.
        let n: i64 = c
            .query_row(
                "SELECT count(*) FROM sqlite_master WHERE type='table' AND name='task_branches'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(
            n, 1,
            "task_branches table must exist after v8 → v9 migration"
        );
        // (b) UNIQUE constraints present (the load-bearing invariants of #98).
        // After v18 migration, task_branches has UNIQUE(task_id) + UNIQUE(branch)
        // as inline column constraints, plus the explicit task_branches_task index.
        let idx_count: i64 = c
            .query_row(
                "SELECT count(*) FROM sqlite_master WHERE type='index' AND tbl_name='task_branches'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert!(
            idx_count >= 1,
            "expected ≥1 index on task_branches; got {idx_count}"
        );
        // (c) Pre-existing tasks row untouched.
        let (title, status): (String, String) = c
            .query_row("SELECT title, status FROM tasks WHERE id=1", [], |r| {
                Ok((r.get(0)?, r.get(1)?))
            })
            .unwrap();
        assert_eq!(title, "pre-v9");
        assert_eq!(status, "open");
    }

    #[test]
    fn set_journal_wal_returns_busy_when_lock_held() {
        // Exercises the previously-untested exhaustion branch (`db.rs::set_journal_wal_with`
        // returning `Err(QuorumError::Busy)`). A held EXCLUSIVE transaction on a second
        // connection blocks the WAL switch on the first, so the bounded retry loop drains
        // and returns `Err(Busy)` — the contract the production set_journal_wal relies on
        // when the 100×20ms budget is exceeded under genuinely-pathological contention.
        //
        // Uses a 3×1ms retry budget so the test runs in <50ms. Production semantics are
        // unchanged — set_journal_wal still calls set_journal_wal_with(100, 20ms).
        use std::time::Duration;
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("q.db");

        // Conn A: hold an EXCLUSIVE transaction. busy_timeout=0 so the BEGIN is immediate.
        let conn_a = Connection::open(&p).unwrap();
        conn_a.pragma_update(None, "busy_timeout", 0).unwrap();
        conn_a.execute_batch("BEGIN EXCLUSIVE").unwrap();

        // Conn B: tries to switch to WAL — can't acquire the exclusive lock A holds, every
        // retry sees BUSY/LOCKED, exhausts the budget, returns Err(Busy).
        let conn_b = Connection::open(&p).unwrap();
        conn_b.pragma_update(None, "busy_timeout", 0).unwrap();
        let result = set_journal_wal_with(&conn_b, 3, Duration::from_millis(1));

        // Cleanup: release A's lock so tempdir drops cleanly.
        let _ = conn_a.execute_batch("COMMIT");

        match result {
            Err(QuorumError::Busy) => {} // expected — the contract this test pins
            other => panic!("expected Err(QuorumError::Busy), got {other:?}"),
        }
    }

    #[test]
    fn refuses_newer_db() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("q.db");
        {
            let c = Connection::open(&p).unwrap();
            c.execute_batch(&format!(
                "CREATE TABLE newer_marker(value TEXT NOT NULL);
                 INSERT INTO newer_marker(value) VALUES ('untouched');
                 PRAGMA user_version={};",
                SCHEMA_VERSION + 1
            ))
            .unwrap();
            assert_eq!(
                c.query_row("PRAGMA journal_mode", [], |row| row.get::<_, String>(0))
                    .unwrap(),
                "delete"
            );
        }
        let bytes_before = std::fs::read(&p).unwrap();
        match open(&p) {
            Err(QuorumError::SchemaTooNew { db, bin }) => {
                assert_eq!(db, SCHEMA_VERSION + 1);
                assert_eq!(bin, SCHEMA_VERSION);
            }
            other => panic!("expected SchemaTooNew, got {other:?}"),
        }
        assert_eq!(
            std::fs::read(&p).unwrap(),
            bytes_before,
            "newer-schema refusal must not modify the database file"
        );
        let c = Connection::open(&p).unwrap();
        assert_eq!(
            c.query_row("PRAGMA journal_mode", [], |row| row.get::<_, String>(0))
                .unwrap(),
            "delete",
            "newer-schema refusal must not persistently switch journal mode"
        );
        assert_eq!(
            c.query_row("PRAGMA user_version", [], |row| row.get::<_, i64>(0))
                .unwrap(),
            SCHEMA_VERSION + 1
        );
        assert_eq!(
            c.query_row("SELECT value FROM newer_marker", [], |row| {
                row.get::<_, String>(0)
            })
            .unwrap(),
            "untouched"
        );
        for table in [
            "review_followup_assessments",
            "review_followup_assessment_artifacts",
        ] {
            assert!(!c
                .query_row(
                    "SELECT EXISTS(
                         SELECT 1 FROM sqlite_master WHERE type='table' AND name=?1)",
                    [table],
                    |row| row.get::<_, bool>(0),
                )
                .unwrap());
        }
    }

    /// Issue #97: simulate a DB at v9 (current main's shape) and verify that the v10
    /// migration applies — adding both `agents.retire_status` and `agents.retired_at`,
    /// and bumping `user_version` to 10. This pins the fix for Gravel-m38's Critical
    /// review finding: an earlier draft of this PR declared v9 alongside main's #98
    /// branch-allocations v9, so the `if current < 9` guard never fired on existing
    /// databases and the retirement columns were silently skipped.
    #[test]
    fn migrates_v9_to_v10_adds_retire_columns() {
        use rusqlite::Connection;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("q.db");

        // Hand-craft a v9 database: the v9 `agents` table shape (no retire columns yet)
        // plus the branch-allocations table from PR #98, then stamp user_version=9.
        let raw = Connection::open(&path).unwrap();
        apply_pragmas(&raw).unwrap();
        raw.execute_batch(
            "BEGIN;
             CREATE TABLE agents (
                 id         TEXT PRIMARY KEY,
                 first_seen INTEGER NOT NULL,
                 last_seen  INTEGER NOT NULL,
                 tier       TEXT
             );
             CREATE TABLE branch_allocations (
                 task_id INTEGER NOT NULL,
                 project TEXT NOT NULL,
                 branch  TEXT NOT NULL,
                 PRIMARY KEY (task_id, project)
             );
             INSERT INTO agents(id, first_seen, last_seen, tier)
                 VALUES ('Veteran', 100, 100, 'tier:opus-46');
             PRAGMA user_version = 9;
             COMMIT;",
        )
        .unwrap();
        drop(raw);

        // Now open via the production path — migrate() must lift v9 → SCHEMA_VERSION
        // (currently 11 after #101's activity-hook tables landed) and ALTER the
        // agents table along the way to add retire_status + retired_at.
        let c = open(&path).unwrap();
        let v: i64 = c
            .query_row("PRAGMA user_version", [], |r| r.get(0))
            .unwrap();
        assert_eq!(
            v, SCHEMA_VERSION,
            "user_version must advance to current SCHEMA_VERSION (this test specifically pins the v9→v10 retire-columns ALTER)"
        );
        assert!(
            column_exists(&c, "agents", "retire_status").unwrap(),
            "retire_status column missing — v9→v10 migration silently skipped"
        );
        assert!(
            column_exists(&c, "agents", "retired_at").unwrap(),
            "retired_at column missing — v9→v10 migration silently skipped"
        );

        // The pre-existing row must default to active / NULL.
        let (status, retired_at): (String, Option<i64>) = c
            .query_row(
                "SELECT retire_status, retired_at FROM agents WHERE id='Veteran'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!(status, "active");
        assert!(retired_at.is_none());
    }

    #[test]
    fn migrates_v12_to_v13_adds_journal_agent_state() {
        use rusqlite::Connection;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("q.db");

        // Hand-craft a v12 database with a journal table missing agent_state.
        let raw = Connection::open(&path).unwrap();
        apply_pragmas(&raw).unwrap();
        raw.execute_batch(
            "BEGIN;
             CREATE TABLE journal (
                 agent      TEXT PRIMARY KEY,
                 role       TEXT NOT NULL,
                 task_id    INTEGER,
                 session_id TEXT NOT NULL,
                 worktree   TEXT,
                 branch     TEXT,
                 phase      TEXT NOT NULL DEFAULT 'working',
                 cost_tokens INTEGER NOT NULL DEFAULT 0,
                 updated_at INTEGER NOT NULL
             );
             INSERT INTO journal(agent, role, task_id, session_id, phase, cost_tokens, updated_at)
                 VALUES ('W1', 'worker', 42, 'sess-1', 'working', 1000, 100);
             PRAGMA user_version = 12;
             COMMIT;",
        )
        .unwrap();
        drop(raw);

        let c = open(&path).unwrap();
        let v: i64 = c
            .query_row("PRAGMA user_version", [], |r| r.get(0))
            .unwrap();
        assert_eq!(v, SCHEMA_VERSION);
        assert!(
            column_exists(&c, "journal", "agent_state").unwrap(),
            "agent_state column missing — v12→v13 migration silently skipped"
        );

        let state: Option<String> = c
            .query_row(
                "SELECT agent_state FROM journal WHERE agent='W1'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert!(state.is_none(), "pre-existing row must default to NULL");
    }

    #[test]
    fn migrates_v13_to_v14_adds_journal_cost_usd_and_log_dir() {
        use rusqlite::Connection;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("q.db");

        let raw = Connection::open(&path).unwrap();
        apply_pragmas(&raw).unwrap();
        raw.execute_batch(
            "BEGIN;
             CREATE TABLE journal (
                 agent      TEXT PRIMARY KEY,
                 role       TEXT NOT NULL,
                 task_id    INTEGER,
                 session_id TEXT NOT NULL,
                 worktree   TEXT,
                 branch     TEXT,
                 phase      TEXT NOT NULL DEFAULT 'working',
                 expected_signal TEXT,
                 cost_tokens INTEGER NOT NULL DEFAULT 0,
                 agent_state TEXT,
                 updated_at INTEGER NOT NULL
             );
             INSERT INTO journal(agent, role, task_id, session_id, phase, cost_tokens, updated_at)
                 VALUES ('W1', 'worker', 42, 'sess-1', 'working', 1000, 100);
             PRAGMA user_version = 13;
             COMMIT;",
        )
        .unwrap();
        drop(raw);

        let c = open(&path).unwrap();
        let v: i64 = c
            .query_row("PRAGMA user_version", [], |r| r.get(0))
            .unwrap();
        assert_eq!(v, SCHEMA_VERSION);
        assert!(
            column_exists(&c, "journal", "cost_usd").unwrap(),
            "cost_usd column missing — v13→v14 migration silently skipped"
        );
        assert!(
            column_exists(&c, "journal", "log_dir").unwrap(),
            "log_dir column missing — v13→v14 migration silently skipped"
        );

        let (cost_usd, log_dir): (f64, Option<String>) = c
            .query_row(
                "SELECT cost_usd, log_dir FROM journal WHERE agent='W1'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert!(
            (cost_usd - 0.0).abs() < f64::EPSILON,
            "pre-existing row defaults to 0.0"
        );
        assert!(log_dir.is_none(), "pre-existing row must default to NULL");
    }

    #[test]
    fn migrates_v14_to_v15_adds_journal_m7_columns() {
        use rusqlite::Connection;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("q.db");

        let raw = Connection::open(&path).unwrap();
        apply_pragmas(&raw).unwrap();
        raw.execute_batch(
            "BEGIN;
             CREATE TABLE journal (
                 agent      TEXT PRIMARY KEY,
                 role       TEXT NOT NULL,
                 task_id    INTEGER,
                 session_id TEXT NOT NULL,
                 worktree   TEXT,
                 branch     TEXT,
                 phase      TEXT NOT NULL DEFAULT 'working',
                 expected_signal TEXT,
                 cost_tokens INTEGER NOT NULL DEFAULT 0,
                 agent_state TEXT,
                 cost_usd   REAL NOT NULL DEFAULT 0.0,
                 log_dir    TEXT,
                 updated_at INTEGER NOT NULL
             );
             INSERT INTO journal(agent, role, task_id, session_id, phase, cost_tokens, updated_at)
                 VALUES ('W1', 'worker', 42, 'sess-1', 'working', 1000, 100);
             PRAGMA user_version = 14;
             COMMIT;",
        )
        .unwrap();
        drop(raw);

        let c = open(&path).unwrap();
        let v: i64 = c
            .query_row("PRAGMA user_version", [], |r| r.get(0))
            .unwrap();
        assert_eq!(v, SCHEMA_VERSION);
        assert!(
            column_exists(&c, "journal", "pid").unwrap(),
            "pid column missing — v14→v15 migration silently skipped"
        );
        assert!(
            column_exists(&c, "journal", "pr").unwrap(),
            "pr column missing — v14→v15 migration silently skipped"
        );
        assert!(
            column_exists(&c, "journal", "rework_count").unwrap(),
            "rework_count column missing — v14→v15 migration silently skipped"
        );

        let (pid, pr, rework_count): (Option<i32>, Option<i64>, i32) = c
            .query_row(
                "SELECT pid, pr, rework_count FROM journal WHERE agent='W1'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .unwrap();
        assert!(pid.is_none(), "pre-existing row must default pid to NULL");
        assert!(pr.is_none(), "pre-existing row must default pr to NULL");
        assert_eq!(
            rework_count, 0,
            "pre-existing row must default rework_count to 0"
        );
    }

    #[test]
    fn migrates_v16_to_v17_adds_approvals_table() {
        // #228: a v16 DB (no `approvals` table, user_version=16) with a seeded
        // journal row must gain the durable approvals table on open, without
        // disturbing existing data.
        use rusqlite::Connection;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("q.db");

        let raw = Connection::open(&path).unwrap();
        apply_pragmas(&raw).unwrap();
        raw.execute_batch(
            "BEGIN;
             CREATE TABLE journal (
                 agent TEXT PRIMARY KEY, role TEXT NOT NULL, task_id INTEGER,
                 session_id TEXT NOT NULL, worktree TEXT, branch TEXT,
                 phase TEXT NOT NULL DEFAULT 'working', expected_signal TEXT,
                 cost_tokens INTEGER NOT NULL DEFAULT 0, agent_state TEXT,
                 cost_usd REAL NOT NULL DEFAULT 0.0, log_dir TEXT, pid INTEGER,
                 pr INTEGER, rework_count INTEGER NOT NULL DEFAULT 0,
                 instance_id TEXT, updated_at INTEGER NOT NULL
             );
             INSERT INTO journal(agent, role, session_id, phase, updated_at)
                 VALUES ('W1', 'worker', 'sess-1', 'awaiting-review', 100);
             PRAGMA user_version = 16;
             COMMIT;",
        )
        .unwrap();
        drop(raw);

        let c = open(&path).unwrap();
        let v: i64 = c
            .query_row("PRAGMA user_version", [], |r| r.get(0))
            .unwrap();
        assert_eq!(v, SCHEMA_VERSION);
        // approvals table now exists and starts empty.
        let n: i64 = c
            .query_row("SELECT count(*) FROM approvals", [], |r| r.get(0))
            .unwrap();
        assert_eq!(n, 0);
        // Pre-existing journal row untouched.
        let phase: String = c
            .query_row("SELECT phase FROM journal WHERE agent='W1'", [], |r| {
                r.get(0)
            })
            .unwrap();
        assert_eq!(phase, "awaiting-review");
    }

    #[test]
    fn migrates_v17_to_v18_strips_repo_and_instance_id() {
        // Per-repo DB refactor (2/3): a v17 DB must drop task_branches.repo
        // and journal.instance_id on open, preserving existing data.
        use rusqlite::Connection;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("q.db");

        let raw = Connection::open(&path).unwrap();
        apply_pragmas(&raw).unwrap();
        raw.execute_batch(
            "BEGIN;
             CREATE TABLE task_branches (
                 id INTEGER PRIMARY KEY AUTOINCREMENT,
                 task_id INTEGER NOT NULL,
                 repo TEXT NOT NULL,
                 branch TEXT NOT NULL,
                 worktree TEXT NOT NULL,
                 allocated_by TEXT NOT NULL,
                 allocated_at INTEGER NOT NULL,
                 UNIQUE(task_id, repo),
                 UNIQUE(repo, branch)
             );
             INSERT INTO task_branches(task_id, repo, branch, worktree, allocated_by, allocated_at)
                 VALUES (1, 'ag2trust/quorum', 'feat/thing-w1', '/tmp/wt/thing-w1', 'W1', 100);
             CREATE TABLE journal (
                 agent TEXT PRIMARY KEY, role TEXT NOT NULL, task_id INTEGER,
                 session_id TEXT NOT NULL, worktree TEXT, branch TEXT,
                 phase TEXT NOT NULL DEFAULT 'working', expected_signal TEXT,
                 cost_tokens INTEGER NOT NULL DEFAULT 0, agent_state TEXT,
                 cost_usd REAL NOT NULL DEFAULT 0.0, log_dir TEXT, pid INTEGER,
                 pr INTEGER, rework_count INTEGER NOT NULL DEFAULT 0,
                 instance_id TEXT, updated_at INTEGER NOT NULL
             );
             INSERT INTO journal(agent, role, session_id, phase, instance_id, updated_at)
                 VALUES ('W1', 'worker', 'sess-1', 'working', '/tmp/wt', 100);
             PRAGMA user_version = 17;
             COMMIT;",
        )
        .unwrap();
        drop(raw);

        let c = open(&path).unwrap();
        let v: i64 = c
            .query_row("PRAGMA user_version", [], |r| r.get(0))
            .unwrap();
        assert_eq!(v, SCHEMA_VERSION);

        // task_branches: repo column gone, data preserved.
        assert!(
            !column_exists(&c, "task_branches", "repo").unwrap(),
            "repo column must be dropped from task_branches"
        );
        let (branch, worktree): (String, String) = c
            .query_row(
                "SELECT branch, worktree FROM task_branches WHERE task_id=1",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!(branch, "feat/thing-w1");
        assert_eq!(worktree, "/tmp/wt/thing-w1");

        // UNIQUE(task_id) enforced: duplicate task_id rejected.
        let dup = c.execute(
            "INSERT INTO task_branches(task_id, branch, worktree, allocated_by, allocated_at)
             VALUES (1, 'feat/other', '/tmp/wt/other', 'W2', 200)",
            [],
        );
        assert!(dup.is_err(), "UNIQUE(task_id) must reject duplicate");

        // UNIQUE(branch) enforced: duplicate branch rejected.
        let dup = c.execute(
            "INSERT INTO task_branches(task_id, branch, worktree, allocated_by, allocated_at)
             VALUES (2, 'feat/thing-w1', '/tmp/wt/other2', 'W2', 200)",
            [],
        );
        assert!(dup.is_err(), "UNIQUE(branch) must reject duplicate");

        // journal: instance_id column gone, data preserved.
        assert!(
            !column_exists(&c, "journal", "instance_id").unwrap(),
            "instance_id column must be dropped from journal"
        );
        let phase: String = c
            .query_row("SELECT phase FROM journal WHERE agent='W1'", [], |r| {
                r.get(0)
            })
            .unwrap();
        assert_eq!(phase, "working");
    }

    #[test]
    fn migrates_v19_to_v20_adds_lifecycle_columns() {
        use rusqlite::Connection;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("q.db");

        let raw = Connection::open(&path).unwrap();
        apply_pragmas(&raw).unwrap();
        raw.execute_batch(
            "BEGIN;
             CREATE TABLE tasks (
                 id          INTEGER PRIMARY KEY AUTOINCREMENT,
                 title       TEXT NOT NULL,
                 body        TEXT,
                 status      TEXT NOT NULL,
                 priority    INTEGER NOT NULL DEFAULT 0,
                 labels      TEXT,
                 assignee    TEXT,
                 created_by  TEXT NOT NULL,
                 created_at  INTEGER NOT NULL,
                 updated_at  INTEGER NOT NULL,
                 refs        TEXT,
                 depends_on  TEXT,
                 sticky_until INTEGER,
                 orig        TEXT
             );
             INSERT INTO tasks(title, status, created_by, created_at, updated_at)
                 VALUES ('seed task', 'open', 'test-agent', 100, 100);
             PRAGMA user_version = 19;
             COMMIT;",
        )
        .unwrap();
        drop(raw);

        let c = open(&path).unwrap();
        let v: i64 = c
            .query_row("PRAGMA user_version", [], |r| r.get(0))
            .unwrap();
        assert_eq!(v, SCHEMA_VERSION);

        assert!(column_exists(&c, "tasks", "author").unwrap());
        assert!(column_exists(&c, "tasks", "reviewer").unwrap());
        assert!(column_exists(&c, "tasks", "rework_round").unwrap());
        assert!(column_exists(&c, "tasks", "review_only").unwrap());

        let (author, reviewer, rework_round, review_only): (
            Option<String>,
            Option<String>,
            i64,
            i64,
        ) = c
            .query_row(
                "SELECT author, reviewer, rework_round, review_only FROM tasks WHERE id=1",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
            .unwrap();
        assert!(author.is_none(), "author default must be NULL");
        assert!(reviewer.is_none(), "reviewer default must be NULL");
        assert_eq!(rework_round, 0, "rework_round default must be 0");
        assert_eq!(review_only, 0, "review_only default must be 0");

        let title: String = c
            .query_row("SELECT title FROM tasks WHERE id=1", [], |r| r.get(0))
            .unwrap();
        assert_eq!(title, "seed task");
    }

    #[test]
    fn migrates_v22_to_v23_adds_sub_role_and_review_audits() {
        use rusqlite::Connection;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("q.db");

        let raw = Connection::open(&path).unwrap();
        apply_pragmas(&raw).unwrap();
        raw.execute_batch(
            "BEGIN;
             CREATE TABLE agent_runs (
                 id INTEGER PRIMARY KEY AUTOINCREMENT,
                 task_id INTEGER NOT NULL,
                 agent_name TEXT NOT NULL,
                 role TEXT NOT NULL CHECK(role IN ('worker','reviewer')),
                 model TEXT NOT NULL,
                 effort TEXT NOT NULL,
                 spawned_at INTEGER NOT NULL,
                 ended_at INTEGER,
                 end_reason TEXT
             );
             INSERT INTO agent_runs(task_id, agent_name, role, model, effort, spawned_at)
                 VALUES (1, 'Alice', 'worker', 'opus-46', 'high', 100);
             PRAGMA user_version = 22;
             COMMIT;",
        )
        .unwrap();
        drop(raw);

        let c = open(&path).unwrap();
        let v: i64 = c
            .query_row("PRAGMA user_version", [], |r| r.get(0))
            .unwrap();
        assert_eq!(v, SCHEMA_VERSION);

        assert!(
            column_exists(&c, "agent_runs", "sub_role").unwrap(),
            "sub_role column missing — v22→v23 migration silently skipped"
        );

        let sub_role: Option<String> = c
            .query_row("SELECT sub_role FROM agent_runs WHERE id=1", [], |r| {
                r.get(0)
            })
            .unwrap();
        assert!(sub_role.is_none(), "pre-existing row must default to NULL");

        let n: i64 = c
            .query_row(
                "SELECT count(*) FROM sqlite_master WHERE type='table' AND name='review_audits'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(
            n, 1,
            "review_audits table must exist after v22→v23 migration"
        );
    }

    /// v23→v24: covers BOTH #125 (analytics collector — additive columns on
    /// `review_findings` + `review_collection_runs` table) and #127 (retry
    /// queue — `review_interpret_jobs` table). Pre-existing findings round-trip
    /// untouched and default to NULL for every new column.
    #[test]
    fn migrates_v23_to_v24_adds_collector_columns_and_new_tables() {
        use rusqlite::Connection;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("q.db");

        let raw = Connection::open(&path).unwrap();
        apply_pragmas(&raw).unwrap();
        raw.execute_batch(
            "BEGIN;
             CREATE TABLE review_findings (
                 id INTEGER PRIMARY KEY AUTOINCREMENT,
                 pr_number INTEGER NOT NULL,
                 task_id INTEGER,
                 reviewer TEXT NOT NULL,
                 kind TEXT NOT NULL,
                 author_pushback INTEGER NOT NULL DEFAULT 0,
                 pushback_accepted INTEGER,
                 severity TEXT,
                 text TEXT NOT NULL,
                 source_endpoint TEXT NOT NULL,
                 created_at INTEGER NOT NULL
             );
             INSERT INTO review_findings(pr_number, task_id, reviewer, kind, text,
                 source_endpoint, created_at)
                 VALUES (99, 5, 'rev', 'blocking', 'pre-v24 finding', 'pulls', 100);
             PRAGMA user_version = 23;
             COMMIT;",
        )
        .unwrap();
        drop(raw);

        let c = open(&path).unwrap();
        let v: i64 = c
            .query_row("PRAGMA user_version", [], |r| r.get(0))
            .unwrap();
        assert_eq!(v, SCHEMA_VERSION);

        for col in [
            "addressed_status",
            "evidence_ids",
            "collector_model",
            "collector_version",
        ] {
            assert!(
                column_exists(&c, "review_findings", col).unwrap(),
                "column '{col}' missing — v23→v24 migration silently skipped"
            );
        }

        // Pre-existing row must default to NULL for every new column.
        let (addr, ev, cm, cv): (
            Option<String>,
            Option<String>,
            Option<String>,
            Option<String>,
        ) = c
            .query_row(
                "SELECT addressed_status, evidence_ids, collector_model, collector_version
                 FROM review_findings WHERE id=1",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
            .unwrap();
        assert!(addr.is_none() && ev.is_none() && cm.is_none() && cv.is_none());

        for tbl in ["review_collection_runs", "review_interpret_jobs"] {
            let n: i64 = c
                .query_row(
                    "SELECT count(*) FROM sqlite_master WHERE type='table' AND name=?1",
                    [tbl],
                    |r| r.get(0),
                )
                .unwrap();
            assert_eq!(n, 1, "{tbl} must exist after v23→v24 migration");
        }
        let count: i64 = c
            .query_row("SELECT count(*) FROM review_interpret_jobs", [], |r| {
                r.get(0)
            })
            .unwrap();
        assert_eq!(count, 0);
    }

    /// v24→v25 (#127 rebased): the real upgrade path for a daemon whose DB
    /// already shipped SCHEMA_VERSION=24 (from #125 before #127 rebased on
    /// top). The blast radius of getting this wrong: `migrate` early-returns
    /// on `current == SCHEMA_VERSION` WITHOUT running SCHEMA_SQL, so a v24
    /// DB would never learn about the net-new `review_interpret_jobs` table
    /// and every tick's Phase 7.5 (`list_all` / `list_ready`) would raise
    /// "no such table" out of the daemon loop. Bumping to v25 forces the
    /// SCHEMA_SQL pass on those DBs and the CREATE TABLE IF NOT EXISTS
    /// lands the table cleanly (invariant #8 — repo-vs-running-file drift).
    #[test]
    fn migrates_v24_to_v25_adds_review_interpret_jobs_table() {
        use rusqlite::Connection;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("q.db");

        // Seed a minimal v24-shaped DB: only the surface the new table
        // reads/writes (task rows) needs to exist for the migration itself
        // to succeed; the SCHEMA_SQL pass creates every missing table.
        let raw = Connection::open(&path).unwrap();
        apply_pragmas(&raw).unwrap();
        raw.execute_batch(
            "BEGIN;
             CREATE TABLE review_collection_runs (
                 pr_number INTEGER PRIMARY KEY,
                 task_id INTEGER,
                 status TEXT NOT NULL,
                 error TEXT,
                 collector_model TEXT NOT NULL,
                 collector_version TEXT NOT NULL,
                 findings_count INTEGER NOT NULL DEFAULT 0,
                 attempted_at INTEGER NOT NULL,
                 completed_at INTEGER
             );
             PRAGMA user_version = 24;
             COMMIT;",
        )
        .unwrap();
        drop(raw);

        // Pin the pre-open state: table is absent.
        let raw = Connection::open(&path).unwrap();
        let pre: i64 = raw
            .query_row(
                "SELECT count(*) FROM sqlite_master
                 WHERE type='table' AND name='review_interpret_jobs'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(pre, 0, "seed must not include the new table");
        drop(raw);

        // Open through the production path — migration runs.
        let c = open(&path).unwrap();
        let v: i64 = c
            .query_row("PRAGMA user_version", [], |r| r.get(0))
            .unwrap();
        assert_eq!(v, SCHEMA_VERSION);

        // Net-new table must exist and be usable.
        let n: i64 = c
            .query_row(
                "SELECT count(*) FROM sqlite_master
                 WHERE type='table' AND name='review_interpret_jobs'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(
            n, 1,
            "review_interpret_jobs must exist after v24→v25 migration \
             — otherwise every daemon tick's Phase 7.5 raises 'no such table'"
        );
        // A read against it must succeed (not just the existence check).
        let count: i64 = c
            .query_row("SELECT count(*) FROM review_interpret_jobs", [], |r| {
                r.get(0)
            })
            .unwrap();
        assert_eq!(count, 0);
    }

    #[test]
    fn migrates_v25_to_v26_adds_run_capabilities_table() {
        // Regression guard for the "already-at-latest short-circuit" trap:
        // main shipped SCHEMA_VERSION=25 without `run_capabilities`, so a
        // daemon DB stopped at user_version=25 would silently skip SCHEMA_SQL
        // if this PR reused v25. Landing at v26 forces the migration path.
        use rusqlite::Connection;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("q.db");

        let raw = Connection::open(&path).unwrap();
        apply_pragmas(&raw).unwrap();
        raw.execute_batch(
            "BEGIN;
             CREATE TABLE review_interpret_jobs (
                 pr_number INTEGER PRIMARY KEY,
                 task_id INTEGER NOT NULL,
                 repo TEXT,
                 interpreter_version TEXT NOT NULL,
                 attempts INTEGER NOT NULL DEFAULT 0,
                 last_attempt_at INTEGER,
                 last_error TEXT,
                 created_at INTEGER NOT NULL
             );
             PRAGMA user_version = 25;
             COMMIT;",
        )
        .unwrap();
        drop(raw);

        let raw = Connection::open(&path).unwrap();
        let pre: i64 = raw
            .query_row(
                "SELECT count(*) FROM sqlite_master
                 WHERE type='table' AND name='run_capabilities'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(pre, 0, "seed must not include run_capabilities");
        drop(raw);

        // Production path: this is what the daemon does on every open.
        let c = open(&path).unwrap();
        let v: i64 = c
            .query_row("PRAGMA user_version", [], |r| r.get(0))
            .unwrap();
        assert_eq!(v, SCHEMA_VERSION);

        let n: i64 = c
            .query_row(
                "SELECT count(*) FROM sqlite_master
                 WHERE type='table' AND name='run_capabilities'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(
            n, 1,
            "run_capabilities must exist after v25→v26 migration \
             — otherwise capability issue/validate raise 'no such table'"
        );
        // The table must be writable via the module API (round-trip proves
        // the CHECK constraint and columns match the code path).
        let mut c = c;
        crate::capabilities::issue(&mut c, "run-v26", 1, "Agent-Upgrade", "worker", 1_000).unwrap();
        let cap = crate::capabilities::validate(&c, "run-v26", "Agent-Upgrade", "worker", Some(1))
            .unwrap();
        assert_eq!(cap.agent, "Agent-Upgrade");
    }

    #[test]
    fn migrates_v26_to_v27_adds_perf_watermark_table() {
        use rusqlite::Connection;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("q.db");

        let raw = Connection::open(&path).unwrap();
        apply_pragmas(&raw).unwrap();
        raw.execute_batch(
            "BEGIN;
             CREATE TABLE run_capabilities (
                 run_id TEXT PRIMARY KEY, task_id INTEGER NOT NULL,
                 agent TEXT NOT NULL, role TEXT NOT NULL CHECK(role IN ('worker','reviewer')),
                 created_at INTEGER NOT NULL, revoked_at INTEGER
             );
             PRAGMA user_version = 26;
             COMMIT;",
        )
        .unwrap();
        drop(raw);

        // Verify table absent before migration.
        let raw = Connection::open(&path).unwrap();
        let pre: i64 = raw
            .query_row(
                "SELECT count(*) FROM sqlite_master
                 WHERE type='table' AND name='perf_watermark'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(pre, 0, "seed must not include perf_watermark");
        drop(raw);

        let c = open(&path).unwrap();
        let v: i64 = c
            .query_row("PRAGMA user_version", [], |r| r.get(0))
            .unwrap();
        assert_eq!(v, SCHEMA_VERSION);

        let n: i64 = c
            .query_row(
                "SELECT count(*) FROM sqlite_master
                 WHERE type='table' AND name='perf_watermark'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(n, 1, "perf_watermark must exist after v26→v27 migration");

        // Watermark row seeded with a real timestamp.
        let wm: i64 = c
            .query_row(
                "SELECT watermark FROM perf_watermark WHERE id = 1",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert!(
            wm > 1_700_000_000,
            "watermark should be a recent unix timestamp, got {wm}"
        );
    }

    #[test]
    fn perf_watermark_idempotent_on_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("q.db");
        let wm1: i64;
        {
            let c = open(&path).unwrap();
            wm1 = c
                .query_row(
                    "SELECT watermark FROM perf_watermark WHERE id = 1",
                    [],
                    |r| r.get(0),
                )
                .unwrap();
        }
        // Reopen — INSERT OR IGNORE must not overwrite.
        let c = open(&path).unwrap();
        let wm2: i64 = c
            .query_row(
                "SELECT watermark FROM perf_watermark WHERE id = 1",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(wm1, wm2, "watermark must not change on reopen");
    }

    #[test]
    fn migrates_v28_to_v29_adds_recovery_attempts_column() {
        use rusqlite::Connection;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("q.db");

        let raw = Connection::open(&path).unwrap();
        apply_pragmas(&raw).unwrap();
        raw.execute_batch(
            "BEGIN;
             CREATE TABLE tasks (
                 id INTEGER PRIMARY KEY AUTOINCREMENT,
                 title TEXT NOT NULL, body TEXT, status TEXT NOT NULL,
                 priority INTEGER NOT NULL DEFAULT 0, labels TEXT, assignee TEXT,
                 created_by TEXT NOT NULL, created_at INTEGER NOT NULL,
                 updated_at INTEGER NOT NULL, refs TEXT, depends_on TEXT,
                 sticky_until INTEGER, orig TEXT,
                 author TEXT, reviewer TEXT,
                 rework_round INTEGER NOT NULL DEFAULT 0,
                 review_only INTEGER NOT NULL DEFAULT 0
             );
             INSERT INTO tasks(title, status, created_by, created_at, updated_at)
                 VALUES ('pre-v29', 'open', 'boss', 100, 100);
             PRAGMA user_version = 28;
             COMMIT;",
        )
        .unwrap();
        drop(raw);

        let c = open(&path).unwrap();
        let v: i64 = c
            .query_row("PRAGMA user_version", [], |r| r.get(0))
            .unwrap();
        assert_eq!(v, SCHEMA_VERSION);
        assert!(
            column_exists(&c, "tasks", "recovery_attempts").unwrap(),
            "recovery_attempts column missing — v28→v29 migration silently skipped"
        );

        let ra: i64 = c
            .query_row("SELECT recovery_attempts FROM tasks WHERE id=1", [], |r| {
                r.get(0)
            })
            .unwrap();
        assert_eq!(ra, 0, "pre-existing row must default to 0");

        let title: String = c
            .query_row("SELECT title FROM tasks WHERE id=1", [], |r| r.get(0))
            .unwrap();
        assert_eq!(title, "pre-v29");
    }

    #[test]
    fn migrates_v29_to_v30_adds_reviewer_provision_attempts_table() {
        use rusqlite::Connection;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("q.db");

        let raw = Connection::open(&path).unwrap();
        apply_pragmas(&raw).unwrap();
        raw.execute_batch(
            "BEGIN;
             CREATE TABLE tasks (
                 id INTEGER PRIMARY KEY AUTOINCREMENT,
                 title TEXT NOT NULL, body TEXT, status TEXT NOT NULL,
                 priority INTEGER NOT NULL DEFAULT 0, labels TEXT, assignee TEXT,
                 created_by TEXT NOT NULL, created_at INTEGER NOT NULL,
                 updated_at INTEGER NOT NULL, refs TEXT, depends_on TEXT,
                 sticky_until INTEGER, orig TEXT,
                 author TEXT, reviewer TEXT,
                 rework_round INTEGER NOT NULL DEFAULT 0,
                 review_only INTEGER NOT NULL DEFAULT 0,
                 recovery_attempts INTEGER NOT NULL DEFAULT 0
             );
             INSERT INTO tasks(title, status, created_by, created_at, updated_at)
                 VALUES ('pre-v30', 'open', 'boss', 100, 100);
             PRAGMA user_version = 29;
             COMMIT;",
        )
        .unwrap();
        drop(raw);

        let c = open(&path).unwrap();
        let v: i64 = c
            .query_row("PRAGMA user_version", [], |r| r.get(0))
            .unwrap();
        assert_eq!(v, SCHEMA_VERSION);

        let n: i64 = c
            .query_row(
                "SELECT count(*) FROM sqlite_master WHERE type='table' AND name='reviewer_provision_attempts'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(
            n, 1,
            "reviewer_provision_attempts table missing after v29→v30 migration"
        );

        let title: String = c
            .query_row("SELECT title FROM tasks WHERE id=1", [], |r| r.get(0))
            .unwrap();
        assert_eq!(title, "pre-v30");
    }

    #[test]
    fn migrates_v31_to_v32_adds_pr_targets_table() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("q.db");

        let raw = Connection::open(&path).unwrap();
        apply_pragmas(&raw).unwrap();
        raw.execute_batch(
            "BEGIN;
             CREATE TABLE tasks (
                 id INTEGER PRIMARY KEY AUTOINCREMENT,
                 title TEXT NOT NULL, body TEXT, status TEXT NOT NULL,
                 priority INTEGER NOT NULL DEFAULT 0, labels TEXT, assignee TEXT,
                 created_by TEXT NOT NULL, created_at INTEGER NOT NULL,
                 updated_at INTEGER NOT NULL, refs TEXT, depends_on TEXT,
                 sticky_until INTEGER, orig TEXT,
                 author TEXT, reviewer TEXT,
                 rework_round INTEGER NOT NULL DEFAULT 0,
                 review_only INTEGER NOT NULL DEFAULT 0,
                 recovery_attempts INTEGER NOT NULL DEFAULT 0
             );
             INSERT INTO tasks(title, status, created_by, created_at, updated_at)
                 VALUES ('pre-v32', 'open', 'boss', 100, 100);
             PRAGMA user_version = 31;
             COMMIT;",
        )
        .unwrap();
        drop(raw);

        let c = open(&path).unwrap();
        let v: i64 = c
            .query_row("PRAGMA user_version", [], |r| r.get(0))
            .unwrap();
        assert_eq!(v, SCHEMA_VERSION);

        let n: i64 = c
            .query_row(
                "SELECT count(*) FROM sqlite_master WHERE type='table' AND name='pr_targets'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(n, 1, "pr_targets table missing after v31→v32 migration");

        let title: String = c
            .query_row("SELECT title FROM tasks WHERE id=1", [], |r| r.get(0))
            .unwrap();
        assert_eq!(title, "pre-v32");
    }

    #[test]
    fn migrates_v32_to_v33_adds_daemon_owned_r2_sampling_decisions() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("q.db");

        let raw = Connection::open(&path).unwrap();
        apply_pragmas(&raw).unwrap();
        raw.execute_batch(
            "BEGIN;
             CREATE TABLE tasks (
                 id INTEGER PRIMARY KEY AUTOINCREMENT,
                 title TEXT NOT NULL, body TEXT, status TEXT NOT NULL,
                 priority INTEGER NOT NULL DEFAULT 0, labels TEXT, assignee TEXT,
                 created_by TEXT NOT NULL, created_at INTEGER NOT NULL,
                 updated_at INTEGER NOT NULL, refs TEXT, depends_on TEXT,
                 sticky_until INTEGER, orig TEXT,
                 author TEXT, reviewer TEXT,
                 rework_round INTEGER NOT NULL DEFAULT 0,
                 review_only INTEGER NOT NULL DEFAULT 0,
                 recovery_attempts INTEGER NOT NULL DEFAULT 0
             );
             INSERT INTO tasks(title, status, created_by, created_at, updated_at)
                 VALUES ('pre-v33', 'open', 'boss', 100, 100);
             PRAGMA user_version = 32;
             COMMIT;",
        )
        .unwrap();
        drop(raw);

        let c = open(&path).unwrap();
        let v: i64 = c
            .query_row("PRAGMA user_version", [], |r| r.get(0))
            .unwrap();
        assert_eq!(v, SCHEMA_VERSION);
        let n: i64 = c
            .query_row(
                "SELECT count(*) FROM sqlite_master \
                 WHERE type='table' AND name='r2_sampling_decisions'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(
            n, 1,
            "r2_sampling_decisions table missing after v32→v33 migration"
        );
    }

    #[test]
    fn migrates_v33_to_v34_adds_reviewing_newest_index() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("q.db");
        let raw = Connection::open(&path).unwrap();
        apply_pragmas(&raw).unwrap();
        raw.execute_batch(
            "BEGIN;
             CREATE TABLE tasks (
                 id INTEGER PRIMARY KEY AUTOINCREMENT,
                 title TEXT NOT NULL,
                 status TEXT NOT NULL,
                 priority INTEGER NOT NULL DEFAULT 0,
                 created_by TEXT NOT NULL,
                 created_at INTEGER NOT NULL,
                 updated_at INTEGER NOT NULL,
                 refs TEXT
             );
             INSERT INTO tasks(title, status, created_by, created_at, updated_at)
                 VALUES ('pre-v34', 'in-review', 'boss', 100, 100);
             PRAGMA user_version = 33;
             COMMIT;",
        )
        .unwrap();
        drop(raw);

        let c = open(&path).unwrap();
        let version: i64 = c
            .query_row("PRAGMA user_version", [], |r| r.get(0))
            .unwrap();
        assert_eq!(version, SCHEMA_VERSION);
        let index: i64 = c
            .query_row(
                "SELECT count(*) FROM sqlite_master \
                 WHERE type='index' AND name='tasks_reviewing_newest'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(index, 1, "v33 database must gain the REVIEWING index");

        let plan = c
            .prepare(
                "EXPLAIN QUERY PLAN
                 SELECT id, title, status, refs FROM (
                     SELECT id, title, status, refs, updated_at FROM (
                         SELECT id, title, status, refs, updated_at FROM tasks
                         WHERE status='in-review'
                         ORDER BY updated_at DESC, id DESC LIMIT 20
                     )
                     UNION ALL
                     SELECT id, title, status, refs, updated_at FROM (
                         SELECT id, title, status, refs, updated_at FROM tasks
                         WHERE status='merging'
                         ORDER BY updated_at DESC, id DESC LIMIT 20
                     )
                 )
                 ORDER BY updated_at DESC, id DESC LIMIT 20",
            )
            .unwrap()
            .query_map([], |row| row.get::<_, String>(3))
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap()
            .join("\n");
        assert_eq!(
            plan.matches("tasks_reviewing_newest").count(),
            2,
            "plan: {plan}"
        );
    }

    #[test]
    fn migrates_v34_to_v35_adds_decomposition_authority_without_backfill() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("q.db");
        let raw = Connection::open(&path).unwrap();
        apply_pragmas(&raw).unwrap();
        raw.execute_batch(
            "BEGIN;
             CREATE TABLE tasks (
                 id INTEGER PRIMARY KEY AUTOINCREMENT,
                 title TEXT NOT NULL, body TEXT, status TEXT NOT NULL,
                 priority INTEGER NOT NULL DEFAULT 0, labels TEXT, assignee TEXT,
                 created_by TEXT NOT NULL, created_at INTEGER NOT NULL,
                 updated_at INTEGER NOT NULL, refs TEXT, depends_on TEXT,
                 sticky_until INTEGER, orig TEXT, author TEXT, reviewer TEXT,
                 rework_round INTEGER NOT NULL DEFAULT 0,
                 review_only INTEGER NOT NULL DEFAULT 0,
                 recovery_attempts INTEGER NOT NULL DEFAULT 0
             );
             INSERT INTO tasks(title,status,created_by,created_at,updated_at)
                 VALUES ('existing', 'open', 'owner', 100, 100);
             PRAGMA user_version = 34;
             COMMIT;",
        )
        .unwrap();
        drop(raw);

        let conn = open(&path).unwrap();
        let task: (i64, i64) = conn
            .query_row(
                "SELECT revision,edit_count FROM tasks WHERE id=1",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!(task, (1, 0));
        for table in [
            "task_decompositions",
            "task_graph_members",
            "decomposition_attempts",
            "decomposition_cleanup",
            "reviewer_provision_reservations",
        ] {
            let present: bool = conn
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name=?1)",
                    [table],
                    |row| row.get(0),
                )
                .unwrap();
            assert!(present, "{table} missing after v34 migration");
        }
        assert!(column_exists(&conn, "task_decompositions", "accepted_proposal_json").unwrap());
        let version: i64 = conn
            .query_row("PRAGMA user_version", [], |row| row.get(0))
            .unwrap();
        assert_eq!(version, SCHEMA_VERSION);
    }

    #[test]
    fn populated_v36_to_v37_preserves_graph_and_matches_proposal_write_bound() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("v36.db");
        {
            let conn = open(&path).unwrap();
            conn.execute(
                "INSERT INTO tasks(title,status,created_by,created_at,updated_at)
                 VALUES ('large','open','owner',1,1)",
                [],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO task_decompositions(
                    source_task_id,state,freeze_active,planned_source_revision,
                    planner_provider,planner_model,created_at,updated_at)
                 VALUES (1,'planning',1,1,'claude','opus',2,2)",
                [],
            )
            .unwrap();
        }
        {
            let raw = Connection::open(&path).unwrap();
            raw.execute_batch(
                "ALTER TABLE task_decompositions DROP COLUMN accepted_proposal_json;
                 PRAGMA user_version=36;",
            )
            .unwrap();
        }

        let mut upgraded = open(&path).unwrap();
        assert!(column_exists(&upgraded, "task_decompositions", "accepted_proposal_json").unwrap());
        let preserved: (String, String, String, i64) = upgraded
            .query_row(
                "SELECT state,planner_provider,planner_model,planned_source_revision
                 FROM task_decompositions WHERE id=1",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )
            .unwrap();
        assert_eq!(
            preserved,
            ("planning".into(), "claude".into(), "opus".into(), 1)
        );

        let exact = format!("\"{}\"", "a".repeat(65_534));
        assert_eq!(exact.len(), 65_536);
        assert!(crate::decomposition::accept_proposal(&mut upgraded, 1, &exact, 3).unwrap());
        upgraded
            .execute(
                "UPDATE task_decompositions SET state='planning',accepted_proposal_json=NULL WHERE id=1",
                [],
            )
            .unwrap();
        let over = format!("\"{}\"", "é".repeat(32_768));
        assert!(over.len() > 65_536);
        assert!(crate::decomposition::accept_proposal(&mut upgraded, 1, &over, 4).is_err());
        drop(upgraded);

        let reopened = open(&path).unwrap();
        assert_eq!(
            reopened
                .query_row("PRAGMA user_version", [], |row| row.get::<_, i64>(0))
                .unwrap(),
            SCHEMA_VERSION
        );
        drop(reopened);

        let newer_path = dir.path().join("newer.db");
        let newer = Connection::open(&newer_path).unwrap();
        newer
            .execute_batch(&format!("PRAGMA user_version={}", SCHEMA_VERSION + 1))
            .unwrap();
        drop(newer);
        assert!(matches!(
            open(&newer_path),
            Err(QuorumError::SchemaTooNew { .. })
        ));
    }

    #[test]
    fn populated_v40_to_v41_adds_immutable_review_launch_authority_idempotently() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("v40-review-launch.db");
        {
            let conn = open(&path).unwrap();
            conn.execute(
                "INSERT INTO agent_runs(task_id,agent_name,role,model,effort,provider,spawned_at)
                 VALUES (7,'historical','reviewer','model','high','codex',1)",
                [],
            )
            .unwrap();
            conn.execute_batch(
                "DROP INDEX IF EXISTS agent_runs_review_cap;
                 ALTER TABLE agent_runs DROP COLUMN review_cap_run_id;
                 ALTER TABLE agent_runs DROP COLUMN review_pr;
                 ALTER TABLE agent_runs DROP COLUMN review_head_sha;
                 PRAGMA user_version=40;",
            )
            .unwrap();
        }
        let conn = open(&path).unwrap();
        for column in ["review_cap_run_id", "review_pr", "review_head_sha"] {
            assert!(column_exists(&conn, "agent_runs", column).unwrap());
        }
        assert!(
            crate::agent_runs::review_launch_for_capability(&conn, "historical")
                .unwrap()
                .is_none()
        );
        let first =
            crate::agent_runs::insert(&conn, 7, "R1", "reviewer", "model", "high", "codex", 2)
                .unwrap();
        assert!(crate::agent_runs::bind_review_launch(
            &conn,
            first,
            "cap",
            71,
            "0123456789abcdef0123456789abcdef01234567"
        )
        .unwrap());
        let second =
            crate::agent_runs::insert(&conn, 8, "R2", "reviewer", "model", "high", "codex", 3)
                .unwrap();
        assert!(crate::agent_runs::bind_review_launch(
            &conn,
            second,
            "cap",
            72,
            "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
        )
        .is_err());
        drop(conn);
        let reopened = open(&path).unwrap();
        assert_eq!(
            reopened
                .query_row("PRAGMA user_version", [], |r| r.get::<_, i64>(0))
                .unwrap(),
            SCHEMA_VERSION
        );
        assert_eq!(
            crate::agent_runs::review_launch_for_capability(&reopened, "cap")
                .unwrap()
                .unwrap()
                .pr,
            71
        );
    }

    /// Task #473: rows parked before this binary shipped carry the legacy
    /// `terminal-not-done` reason and lack the new `daemon_parked_unsatisfiable`
    /// bit, so `stats::blocked_tasks` (which requires the bit) would hide the
    /// exact operator disposition queue the task was opened to surface. The
    /// v50 migration must backfill both refs onto the pre-existing rows,
    /// leave recoverable failed-dep parks untouched, and be idempotent.
    #[test]
    fn migrates_v49_to_v50_backfills_cancelled_dependency_park_marker() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("v49-backfill.db");
        {
            let conn = open(&path).unwrap();
            conn.execute_batch(
                "INSERT INTO tasks(id,title,status,created_by,created_at,updated_at)
                     VALUES
                         (1,'cancelled-dep','cancelled','owner',1,1),
                         (2,'failed-dep','failed','owner',1,1),
                         (3,'legacy park cancelled','failed','owner',1,1),
                         (4,'legacy park failed only','failed','owner',1,1),
                         (5,'legacy park no deps','failed','owner',1,1),
                         (6,'open with cancelled dep','open','owner',1,1),
                         (7,'v49 policy park cancelled dep','failed','owner',1,1);
                 UPDATE tasks SET depends_on='[1,2]',
                     refs='{\"daemon_parked\": true,
                             \"daemon_parked_reason\": \"dependency #1 is terminal-not-done\",
                             \"daemon_resume_status\": \"open\"}'
                     WHERE id=3;
                 UPDATE tasks SET depends_on='[2]',
                     refs='{\"daemon_parked\": true,
                             \"daemon_parked_reason\": \"dependency #2 is terminal-not-done\",
                             \"daemon_resume_status\": \"open\"}'
                     WHERE id=4;
                 UPDATE tasks SET refs='{\"daemon_parked\": true,
                             \"daemon_parked_reason\": \"other reason\",
                             \"daemon_resume_status\": \"open\"}'
                     WHERE id=5;
                 UPDATE tasks SET depends_on='[1]' WHERE id=6;
                 UPDATE tasks SET depends_on='[1]',
                     refs='{\"daemon_parked\": true,
                             \"daemon_parked_reason\": \"classifier declined\",
                             \"daemon_resume_status\": \"open\",
                             \"classifier_policy_parked\": true}'
                     WHERE id=7;
                 PRAGMA user_version=49;",
            )
            .unwrap();
        }

        let conn = open(&path).unwrap();
        assert_eq!(
            conn.query_row("PRAGMA user_version", [], |r| r.get::<_, i64>(0))
                .unwrap(),
            SCHEMA_VERSION
        );
        let refs3: String = conn
            .query_row("SELECT refs FROM tasks WHERE id=3", [], |r| r.get(0))
            .unwrap();
        let v3: serde_json::Value = serde_json::from_str(&refs3).unwrap();
        assert_eq!(v3["daemon_parked_unsatisfiable"], true);
        assert_eq!(
            v3["daemon_parked_reason"],
            "dependency #1 is cancelled — unsatisfiable"
        );

        // Recoverable failed-only park stays untouched: no marker, original
        // terminal-not-done reason preserved so operators still see the
        // recoverable text.
        let refs4: String = conn
            .query_row("SELECT refs FROM tasks WHERE id=4", [], |r| r.get(0))
            .unwrap();
        let v4: serde_json::Value = serde_json::from_str(&refs4).unwrap();
        assert!(v4.get("daemon_parked_unsatisfiable").is_none());
        assert_eq!(
            v4["daemon_parked_reason"],
            "dependency #2 is terminal-not-done"
        );

        // Parks without any depends_on aren't touched.
        let refs5: String = conn
            .query_row("SELECT refs FROM tasks WHERE id=5", [], |r| r.get(0))
            .unwrap();
        let v5: serde_json::Value = serde_json::from_str(&refs5).unwrap();
        assert!(v5.get("daemon_parked_unsatisfiable").is_none());
        assert_eq!(v5["daemon_parked_reason"], "other reason");

        // Open (non-failed) rows aren't touched by the parked-only backfill;
        // the cascade will park them via the new production path.
        let refs6: Option<String> = conn
            .query_row("SELECT refs FROM tasks WHERE id=6", [], |r| r.get(0))
            .unwrap();
        assert!(refs6.is_none());

        // Classifier-policy parks with a cancelled dep are NOT relabeled:
        // the migration and the runtime convergence pass must apply one
        // coherent rule, and policy parks own their own lifecycle.
        let refs7: String = conn
            .query_row("SELECT refs FROM tasks WHERE id=7", [], |r| r.get(0))
            .unwrap();
        let v7: serde_json::Value = serde_json::from_str(&refs7).unwrap();
        assert!(v7.get("daemon_parked_unsatisfiable").is_none());
        assert_eq!(v7["daemon_parked_reason"], "classifier declined");
        assert_eq!(v7["classifier_policy_parked"], true);

        // Idempotent: re-opening from the migrated DB does not double-write.
        drop(conn);
        let reopened = open(&path).unwrap();
        let refs3_again: String = reopened
            .query_row("SELECT refs FROM tasks WHERE id=3", [], |r| r.get(0))
            .unwrap();
        assert_eq!(refs3_again, refs3);
    }

    #[test]
    fn migrates_colliding_v50_to_v52_with_backfill_queue_and_journal_identity() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("colliding-v50.db");
        {
            let conn = open(&path).unwrap();
            conn.execute_batch(
                "INSERT INTO tasks(id,title,status,created_by,created_at,updated_at)
                     VALUES
                         (1,'cancelled','cancelled','owner',1,1),
                         (2,'legacy park','failed','owner',1,1);
                 UPDATE tasks SET depends_on='[1]',
                     refs='{\"daemon_parked\": true,
                             \"daemon_parked_reason\": \"dependency #1 is terminal-not-done\",
                             \"daemon_resume_status\": \"open\"}'
                     WHERE id=2;
                 DROP TABLE cancelled_dependency_reconciliation;
                 PRAGMA user_version=50;",
            )
            .unwrap();
        }

        let conn = open(&path).unwrap();
        assert_eq!(
            conn.query_row("PRAGMA user_version", [], |row| row.get::<_, i64>(0))
                .unwrap(),
            SCHEMA_VERSION
        );
        let refs: String = conn
            .query_row("SELECT refs FROM tasks WHERE id=2", [], |row| row.get(0))
            .unwrap();
        let refs: serde_json::Value = serde_json::from_str(&refs).unwrap();
        assert_eq!(refs["daemon_parked_unsatisfiable"], true);
        for column in ["provider", "continuation_id", "local_branch"] {
            assert!(column_exists(&conn, "journal", column).unwrap());
        }
        conn.execute(
            "INSERT INTO cancelled_dependency_reconciliation(
                 cancelled_task_id,task_cursor,updated_at
             ) VALUES (1,64,2)",
            [],
        )
        .unwrap();
        assert_eq!(
            conn.query_row(
                "SELECT task_cursor FROM cancelled_dependency_reconciliation
                 WHERE cancelled_task_id=1",
                [],
                |row| row.get::<_, i64>(0),
            )
            .unwrap(),
            64
        );
    }
}

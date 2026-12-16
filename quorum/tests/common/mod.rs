#![allow(dead_code)]

pub mod timing;

use std::ffi::OsStr;
use std::path::Path;
use std::process::{Child, Command};
use std::sync::mpsc;
use std::time::{Duration, Instant};

pub enum WaitState<T> {
    Ready(T),
    Pending(String),
}

pub const TEST_TICK_PACING_MS: &str = "25";

/// Short SHA compiled into the `quorum` binary (`quorum <ver> (<sha_short>)`).
///
/// Self-update drain compares origin to this identity, not to worktree HEAD.
pub fn compiled_build_sha_short() -> String {
    let output = Command::new(assert_cmd::cargo::cargo_bin("quorum"))
        .arg("--version")
        .output()
        .expect("run quorum --version");
    assert!(
        output.status.success(),
        "quorum --version failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    parse_quorum_version_build_sha(
        String::from_utf8(output.stdout)
            .expect("quorum --version stdout")
            .trim(),
    )
}

/// Parse the parenthesized short SHA from `quorum --version` text.
pub fn parse_quorum_version_build_sha(version: &str) -> String {
    let open = version
        .rfind('(')
        .unwrap_or_else(|| panic!("quorum --version missing SHA: {version:?}"));
    let close_rel = version[open + 1..]
        .find(')')
        .unwrap_or_else(|| panic!("quorum --version missing SHA: {version:?}"));
    let sha = version[open + 1..open + 1 + close_rel].trim();
    assert!(
        sha.len() >= 7 && sha.len() <= 64 && sha.bytes().all(|b| b.is_ascii_hexdigit()),
        "quorum --version SHA is not a commit: {version:?}"
    );
    sha.to_string()
}

/// Full object id of the compiled build SHA in the source repository.
///
/// `git fetch <url> <short-sha>` looks up a ref name, so callers that need a
/// real origin/main object must fetch this expanded id.
pub fn compiled_build_object_id() -> String {
    let short = compiled_build_sha_short();
    let source = Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("quorum crate has repository parent");
    let output = Command::new("git")
        .args([
            "-C",
            &source.to_string_lossy(),
            "rev-parse",
            "--verify",
            &format!("{}^{{commit}}", short),
        ])
        .output()
        .expect("git rev-parse compiled SHA");
    assert!(
        output.status.success(),
        "compiled SHA {short} is not a commit in {}: {}",
        source.display(),
        String::from_utf8_lossy(&output.stderr)
    );
    let full = String::from_utf8(output.stdout).expect("git rev-parse stdout");
    let full = full.trim();
    assert!(
        (full.len() == 40 || full.len() == 64)
            && full.bytes().all(|b| b.is_ascii_hexdigit())
            && full.starts_with(&short),
        "compiled SHA expanded unexpectedly: {short} -> {full}"
    );
    full.to_string()
}

/// Construct a daemon command with the debug-build test pacing override and
/// its temp dir scoped to the test's own `home` directory.
///
/// Tests routinely SIGKILL their daemon, which skips the agent endpoint's
/// `Drop` and the run-private config `TempDir`s. With `TMPDIR` pointing at
/// `home` (std::env::temp_dir and tempfile honour it), those artifacts are
/// removed with the test's `TempDir` instead of accumulating in the shared
/// system temp dir. Use [`daemon_agent_endpoint`] for the matching locator.
pub fn test_daemon_command(program: impl AsRef<OsStr>, home: impl AsRef<Path>) -> Command {
    let mut command = Command::new(program);
    command
        .env("QUORUM_TEST_TICK_PACING_MS", TEST_TICK_PACING_MS)
        .env("TMPDIR", home.as_ref());
    command
}

/// The agent endpoint socket `quorum serve` derives for `db` when spawned by
/// [`test_daemon_command`] with this `home` (mirrors `agent_endpoint::locator`).
pub fn daemon_agent_endpoint(home: &Path, db: &Path) -> std::path::PathBuf {
    use std::hash::{Hash, Hasher};
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    db.hash(&mut hasher);
    home.join(format!("quorum-agent-{:016x}", hasher.finish()))
        .join("endpoint.sock")
}

/// Poll an observable test state until it is ready or fail with the last value seen.
///
/// Integration tests use this for SQLite and process state, where no notification
/// primitive crosses the daemon boundary. Keeping the deadline here makes every
/// wait bounded and gives timeouts a useful missing-state diagnostic.
pub fn wait_until<T>(
    description: &str,
    timeout: Duration,
    mut observe: impl FnMut() -> WaitState<T>,
) -> T {
    let deadline = Instant::now() + timeout;

    loop {
        let last_observation = match observe() {
            WaitState::Ready(value) => return value,
            WaitState::Pending(observation) => observation,
        };

        let now = Instant::now();
        if now >= deadline {
            panic!(
                "timed out after {timeout:?} waiting for {description}; \\
                 last observation: {last_observation}"
            );
        }
        std::thread::park_timeout((deadline - now).min(Duration::from_millis(25)));
    }
}

pub fn record_process_state(child: &mut Child, lines: &mut Vec<String>, context: &str) {
    let state = match child.try_wait() {
        Ok(Some(status)) => format!("exited with {status}"),
        Ok(None) => "still running".to_string(),
        Err(error) => format!("status unavailable: {error}"),
    };
    lines.push(format!("[test diagnostic] {context}; daemon {state}"));
}

pub fn drain_pending_lines(rx: &mpsc::Receiver<String>, lines: &mut Vec<String>) {
    while let Ok(line) = rx.try_recv() {
        lines.push(line);
    }
}

pub fn wait_for_count(
    child: &mut Child,
    rx: &mpsc::Receiver<String>,
    lines: &mut Vec<String>,
    needle: &str,
    count: usize,
    timeout_secs: u64,
) -> bool {
    let deadline = std::time::Instant::now() + Duration::from_secs(timeout_secs);
    loop {
        drain_pending_lines(rx, lines);
        if lines.iter().filter(|line| line.contains(needle)).count() >= count {
            return true;
        }
        let now = std::time::Instant::now();
        if now >= deadline {
            record_process_state(child, lines, "output-count wait deadline elapsed");
            return false;
        }
        match rx.recv_timeout(deadline - now) {
            Ok(line) => lines.push(line),
            Err(mpsc::RecvTimeoutError::Timeout) => {
                record_process_state(child, lines, "output-count wait timed out");
                return false;
            }
            Err(mpsc::RecvTimeoutError::Disconnected) => {
                record_process_state(child, lines, "stderr disconnected");
                return false;
            }
        }
    }
}

pub fn wait_for_daemon_state<F>(
    child: &mut Child,
    rx: &mpsc::Receiver<String>,
    lines: &mut Vec<String>,
    description: &str,
    timeout_secs: u64,
    mut ready: F,
) where
    F: FnMut() -> bool,
{
    let deadline = std::time::Instant::now() + Duration::from_secs(timeout_secs);
    loop {
        drain_pending_lines(rx, lines);
        if ready() {
            return;
        }
        let now = std::time::Instant::now();
        if now >= deadline {
            record_process_state(child, lines, "observable-state wait deadline elapsed");
            panic!("timed out waiting for {description}; process/output diagnostics: {lines:?}");
        }
        match rx.recv_timeout((deadline - now).min(Duration::from_millis(50))) {
            Ok(line) => lines.push(line),
            Err(mpsc::RecvTimeoutError::Timeout) => {}
            Err(mpsc::RecvTimeoutError::Disconnected) => {
                record_process_state(child, lines, "stderr disconnected");
                panic!(
                    "daemon exited while waiting for {description}; process/output diagnostics: {lines:?}"
                );
            }
        }
    }
}

/// Erase any surviving `daemon_lock` row from a SIGKILLed previous run.
/// Under instance-identity authority (task #179), a fresh row from a
/// different instance blocks the next `serve` acquire even when the numeric
/// PID is dead — a live daemon in another namespace would look identical. A
/// real supervisor either waits `stale_secs` or clears the lock explicitly;
/// tests that model a hard crash followed by an immediate restart do the
/// latter to keep runtime tight.
pub fn clear_daemon_lock(db_path: &Path) {
    let conn = quorum_core::db::open(db_path).expect("open db to clear daemon_lock");
    conn.execute("DELETE FROM daemon_lock WHERE id = 1", [])
        .expect("delete daemon_lock row");
}

pub fn terminate_and_drain(
    child: &mut Child,
    rx: &mpsc::Receiver<String>,
    lines: &mut Vec<String>,
) {
    if child.try_wait().unwrap().is_none() {
        unsafe {
            libc::kill(child.id() as libc::pid_t, libc::SIGKILL);
        }
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        let status = loop {
            if let Some(status) = child.try_wait().expect("poll terminated daemon") {
                break status;
            }
            let now = std::time::Instant::now();
            if now >= deadline {
                drain_pending_lines(rx, lines);
                panic!("daemon did not terminate within 5s after SIGKILL; output: {lines:?}");
            }
            match rx.recv_timeout((deadline - now).min(Duration::from_millis(50))) {
                Ok(line) => lines.push(line),
                Err(mpsc::RecvTimeoutError::Timeout) => {}
                Err(mpsc::RecvTimeoutError::Disconnected) => {}
            }
        };
        lines.push(format!("[test diagnostic] daemon terminated with {status}"));
    }

    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    loop {
        match rx.recv_timeout(deadline.saturating_duration_since(std::time::Instant::now())) {
            Ok(line) => lines.push(line),
            Err(mpsc::RecvTimeoutError::Disconnected) => return,
            Err(mpsc::RecvTimeoutError::Timeout) => {
                panic!("timed out draining daemon stderr after termination: {lines:?}");
            }
        }
    }
}

fn now() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64
}

fn open_db(home: &Path) -> rusqlite::Connection {
    let db = home.join("repos/test__repo/quorum.db");
    std::fs::create_dir_all(db.parent().unwrap()).unwrap();
    quorum_core::db::open(&db).unwrap()
}

fn classify_claim_candidates(conn: &mut rusqlite::Connection, task_id: Option<i64>) {
    let ids = if let Some(id) = task_id {
        vec![id]
    } else {
        let mut stmt = conn
            .prepare("SELECT id FROM tasks WHERE status IN ('open','in-review','rework')")
            .unwrap();
        stmt.query_map([], |row| row.get(0))
            .unwrap()
            .collect::<rusqlite::Result<Vec<i64>>>()
            .unwrap()
    };
    let classifications = ids
        .into_iter()
        .map(|task_id| quorum_core::classify::TaskClassification {
            task_id,
            cx_est: 3,
            size: "M".into(),
            size_reason: "bounded test classification rationale".into(),
            ready: true,
            not_ready_reason: None,
            duplicate_of: vec![],
            risk_flags: vec![],
        })
        .collect::<Vec<_>>();
    quorum_core::classify::store_classifications(
        conn,
        &classifications,
        "integration-test:v2",
        now(),
    )
    .unwrap();
}

pub fn classify_open_tasks(home: &Path) {
    let mut conn = open_db(home);
    classify_claim_candidates(&mut conn, None);
}

pub fn claim_task(home: &Path, agent: &str, task_id: Option<i64>, ttl_secs: i64) {
    let mut conn = open_db(home);
    classify_claim_candidates(&mut conn, task_id);
    let result =
        quorum_core::tasks::claim(&mut conn, agent, task_id, &[], ttl_secs, now()).unwrap();
    assert!(result.is_some(), "claim_task expected to win");
}

pub fn claim_task_with_labels(
    home: &Path,
    agent: &str,
    match_labels: &[&str],
    ttl_secs: i64,
) -> Option<quorum_core::tasks::Task> {
    let mut conn = open_db(home);
    classify_claim_candidates(&mut conn, None);
    quorum_core::tasks::claim(&mut conn, agent, None, match_labels, ttl_secs, now()).unwrap()
}

pub fn try_claim_task(
    home: &Path,
    agent: &str,
    task_id: Option<i64>,
    ttl_secs: i64,
) -> Option<quorum_core::tasks::Task> {
    let mut conn = open_db(home);
    classify_claim_candidates(&mut conn, task_id);
    quorum_core::tasks::claim(&mut conn, agent, task_id, &[], ttl_secs, now()).unwrap()
}

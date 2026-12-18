//! Durable clone-workspace state per task (sandboxed-workspace plan slice 9).
//!
//! The fields live as additive columns on `task_branches`, the existing per-task
//! allocation row (branch name, workspace path), per
//! docs/2026-11-12-sandboxed-workspace-technical-spec.md, "Private repository: Workspace
//! state per task": the first seed (`seeded_base_sha`), the `origin/<base>` tip given to
//! the current workspace (`seeded_upstream_sha`), the last verified imported commit
//! (`imported_head_sha`), and a consecutive-rejection counter with the last rule code.
//!
//! This module is accessors only. Nothing here decides when a rejection streak
//! continues or resets, or wires these fields into a run — that is later-slice
//! lifecycle work.

use crate::error::{QuorumError, Result};
use crate::git::validate_sha;
use rusqlite::{params, Connection, OptionalExtension};

/// Generous headroom for `last_rule_code`: rejection rule codes are short fixed
/// identifiers (e.g. `"oversized-bundle"`, `"bundle-rejected:fsck-failed"`), never
/// free-form prose.
const MAX_RULE_CODE_BYTES: usize = 256;

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct WorkspaceState {
    pub seeded_base_sha: Option<String>,
    pub seeded_upstream_sha: Option<String>,
    pub imported_head_sha: Option<String>,
    pub consecutive_rejections: i64,
    pub last_rule_code: Option<String>,
}

fn validate_rule_code(code: &str) -> Result<()> {
    if code.is_empty() || code.len() > MAX_RULE_CODE_BYTES || code.contains('\0') {
        return Err(QuorumError::Usage(format!("invalid rule code {code:?}")));
    }
    Ok(())
}

/// Read the workspace state for a task's allocation row. `None` means the task has no
/// `task_branches` row yet (branch/workspace not allocated).
pub fn get(conn: &Connection, task_id: i64) -> Result<Option<WorkspaceState>> {
    conn.query_row(
        "SELECT seeded_base_sha, seeded_upstream_sha, imported_head_sha,
                consecutive_rejections, last_rule_code
         FROM task_branches WHERE task_id = ?1",
        params![task_id],
        |r| {
            Ok(WorkspaceState {
                seeded_base_sha: r.get(0)?,
                seeded_upstream_sha: r.get(1)?,
                imported_head_sha: r.get(2)?,
                consecutive_rejections: r.get(3)?,
                last_rule_code: r.get(4)?,
            })
        },
    )
    .optional()
    .map_err(Into::into)
}

/// Record the first seed for a task's workspace (`refs/quorum/tasks/<id>/base`).
/// Returns `false` if the task has no allocation row.
pub fn set_seeded_base_sha(conn: &Connection, task_id: i64, sha: &str) -> Result<bool> {
    validate_sha(sha)?;
    Ok(conn.execute(
        "UPDATE task_branches SET seeded_base_sha = ?1 WHERE task_id = ?2",
        params![sha, task_id],
    )? == 1)
}

/// Record the `origin/<base>` tip given to the current workspace.
/// Returns `false` if the task has no allocation row.
pub fn set_seeded_upstream_sha(conn: &Connection, task_id: i64, sha: &str) -> Result<bool> {
    validate_sha(sha)?;
    Ok(conn.execute(
        "UPDATE task_branches SET seeded_upstream_sha = ?1 WHERE task_id = ?2",
        params![sha, task_id],
    )? == 1)
}

/// Record the last verified, imported task commit.
/// Returns `false` if the task has no allocation row.
pub fn set_imported_head_sha(conn: &Connection, task_id: i64, sha: &str) -> Result<bool> {
    validate_sha(sha)?;
    Ok(conn.execute(
        "UPDATE task_branches SET imported_head_sha = ?1 WHERE task_id = ?2",
        params![sha, task_id],
    )? == 1)
}

/// Record a bundle rejection. The caller supplies the new consecutive-rejection
/// count; this module does not decide whether a rejection continues or breaks a
/// streak with the prior rule. Returns `false` if the task has no allocation row.
pub fn record_rejection(
    conn: &Connection,
    task_id: i64,
    consecutive_rejections: i64,
    rule_code: &str,
) -> Result<bool> {
    if consecutive_rejections < 0 {
        return Err(QuorumError::Usage("negative rejection count".into()));
    }
    validate_rule_code(rule_code)?;
    Ok(conn.execute(
        "UPDATE task_branches SET consecutive_rejections = ?1, last_rule_code = ?2
         WHERE task_id = ?3",
        params![consecutive_rejections, rule_code, task_id],
    )? == 1)
}

/// Clear the rejection streak, e.g. after a successful import.
/// Returns `false` if the task has no allocation row.
pub fn clear_rejections(conn: &Connection, task_id: i64) -> Result<bool> {
    Ok(conn.execute(
        "UPDATE task_branches SET consecutive_rejections = 0, last_rule_code = NULL
         WHERE task_id = ?1",
        params![task_id],
    )? == 1)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db;
    use rusqlite::params as sql_params;

    fn open_tmp() -> (tempfile::TempDir, Connection) {
        let dir = tempfile::tempdir().unwrap();
        let c = db::open(&dir.path().join("q.db")).unwrap();
        (dir, c)
    }

    /// Minimal `task_branches` row, bypassing the `branches` allocator since these
    /// tests only need a row to attach workspace state to.
    fn allocate(conn: &Connection, task_id: i64) {
        conn.execute(
            "INSERT INTO task_branches (task_id, branch, worktree, allocated_by, allocated_at)
             VALUES (?1, ?2, ?3, 'tester', 0)",
            sql_params![
                task_id,
                format!("branch-{task_id}"),
                format!("wt-{task_id}")
            ],
        )
        .unwrap();
    }

    const SHA_A: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    const SHA_B: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
    const SHA_C: &str = "cccccccccccccccccccccccccccccccccccccccc";

    #[test]
    fn get_missing_task_returns_none() {
        let (_d, c) = open_tmp();
        assert!(get(&c, 999).unwrap().is_none());
    }

    #[test]
    fn get_allocated_task_defaults() {
        let (_d, c) = open_tmp();
        allocate(&c, 1);
        let got = get(&c, 1).unwrap().unwrap();
        assert_eq!(got, WorkspaceState::default());
    }

    #[test]
    fn setters_round_trip() {
        let (_d, c) = open_tmp();
        allocate(&c, 1);

        assert!(set_seeded_base_sha(&c, 1, SHA_A).unwrap());
        assert!(set_seeded_upstream_sha(&c, 1, SHA_B).unwrap());
        assert!(set_imported_head_sha(&c, 1, SHA_C).unwrap());

        let got = get(&c, 1).unwrap().unwrap();
        assert_eq!(got.seeded_base_sha.as_deref(), Some(SHA_A));
        assert_eq!(got.seeded_upstream_sha.as_deref(), Some(SHA_B));
        assert_eq!(got.imported_head_sha.as_deref(), Some(SHA_C));
    }

    #[test]
    fn setters_on_missing_task_return_false() {
        let (_d, c) = open_tmp();
        assert!(!set_seeded_base_sha(&c, 404, SHA_A).unwrap());
        assert!(!set_seeded_upstream_sha(&c, 404, SHA_A).unwrap());
        assert!(!set_imported_head_sha(&c, 404, SHA_A).unwrap());
        assert!(!record_rejection(&c, 404, 1, "oversized-bundle").unwrap());
        assert!(!clear_rejections(&c, 404).unwrap());
    }

    #[test]
    fn invalid_sha_is_rejected() {
        let (_d, c) = open_tmp();
        allocate(&c, 1);
        assert!(set_seeded_base_sha(&c, 1, "not-a-sha").is_err());
        assert!(set_seeded_base_sha(&c, 1, "").is_err());
        // Uppercase hex is not a valid git object name (lowercase only).
        assert!(set_seeded_base_sha(&c, 1, &SHA_A.to_ascii_uppercase()).is_err());
        assert_eq!(get(&c, 1).unwrap().unwrap().seeded_base_sha, None);
    }

    #[test]
    fn record_and_clear_rejections() {
        let (_d, c) = open_tmp();
        allocate(&c, 1);

        assert!(record_rejection(&c, 1, 1, "oversized-bundle").unwrap());
        let got = get(&c, 1).unwrap().unwrap();
        assert_eq!(got.consecutive_rejections, 1);
        assert_eq!(got.last_rule_code.as_deref(), Some("oversized-bundle"));

        assert!(record_rejection(&c, 1, 2, "oversized-bundle").unwrap());
        assert_eq!(get(&c, 1).unwrap().unwrap().consecutive_rejections, 2);

        assert!(clear_rejections(&c, 1).unwrap());
        let got = get(&c, 1).unwrap().unwrap();
        assert_eq!(got.consecutive_rejections, 0);
        assert_eq!(got.last_rule_code, None);
    }

    #[test]
    fn rule_code_text_safety() {
        let (_d, c) = open_tmp();
        allocate(&c, 1);
        assert!(record_rejection(&c, 1, 1, "").is_err());
        assert!(record_rejection(&c, 1, 1, "bad\0rule").is_err());
        assert!(record_rejection(&c, 1, 1, &"x".repeat(MAX_RULE_CODE_BYTES + 1)).is_err());
        assert!(get(&c, 1).unwrap().unwrap().last_rule_code.is_none());
    }

    #[test]
    fn negative_rejection_count_is_rejected() {
        let (_d, c) = open_tmp();
        allocate(&c, 1);
        assert!(record_rejection(&c, 1, -1, "oversized-bundle").is_err());
    }

    #[test]
    fn different_tasks_independent() {
        let (_d, c) = open_tmp();
        allocate(&c, 1);
        allocate(&c, 2);

        set_seeded_base_sha(&c, 1, SHA_A).unwrap();
        record_rejection(&c, 2, 1, "fsck-failed").unwrap();

        let a = get(&c, 1).unwrap().unwrap();
        let b = get(&c, 2).unwrap().unwrap();
        assert_eq!(a.seeded_base_sha.as_deref(), Some(SHA_A));
        assert_eq!(a.consecutive_rejections, 0);
        assert_eq!(b.seeded_base_sha, None);
        assert_eq!(b.consecutive_rejections, 1);
    }
}

//! Error type with a stable mapping to process exit codes.
//!
//! A *clean lost race* (claim already held, task already taken) is NOT an error — it is a
//! successful `Ok(...)` outcome that the CLI maps to exit 1 without logging. Only genuine
//! failures flow through [`QuorumError`].

#[derive(thiserror::Error, Debug)]
pub enum QuorumError {
    /// Caller is not the current active holder/assignee. Exit 1 (expected, not logged).
    #[error("not the current holder")]
    NotHolder,
    /// A `task-update` edit was refused for a reason other than authority: stale
    /// `--expected-revision`, edit limit reached, or no effective change. State is
    /// untouched; the message names the actual cause. Exit 1 (expected clean negative).
    #[error("edit rejected: {0}")]
    EditRejected(String),
    /// Bad usage / arguments. Exit 2.
    #[error("usage: {0}")]
    Usage(String),
    /// Bad input payload (invalid UTF-8, embedded NUL). Exit 2.
    #[error("bad input: {0}")]
    BadInput(String),
    /// Genuine `SQLITE_BUSY` after the busy_timeout elapsed. Exit 3.
    #[error("database busy after timeout")]
    Busy,
    /// On-disk schema is newer than this binary understands. Exit 3.
    #[error("db schema version {db} is newer than this binary ({bin})")]
    SchemaTooNew { db: i64, bin: i64 },
    /// A fallback launch replay contradicts immutable committed evidence.
    /// Lifecycle code must surface this rather than retrying the same install.
    #[error("fallback launch intent replay conflicts with immutable evidence")]
    FallbackInstallConflict,
    /// A provider-issued terminal session identity failed validation against
    /// the durable run, assignment, task, or handoff record. This is a
    /// delivery failure for that run, not a storage failure: callers classify
    /// it structurally instead of parsing the message. Exit 3.
    #[error("terminal identity rejected: {0}")]
    TerminalIdentityRejected(String),
    /// Underlying SQLite error. Exit 3.
    #[error(transparent)]
    Db(#[from] rusqlite::Error),
    /// I/O failure (stdin/file/fs). Exit 3.
    #[error("io: {0}")]
    Io(String),
    /// A read-only workspace export failed for a classified reason
    /// ([`ExportFailure`]); the caller parks or retries on `failure` alone,
    /// never on the message. Any other export failure is [`QuorumError::Io`].
    /// Exit 3.
    #[error("{}: {detail}", .failure.as_str())]
    Export {
        failure: ExportFailure,
        detail: String,
    },
}

/// Why `Workspace::export_tree` failed (technical spec, "Read-only roles get
/// no `.git`", "Bounds").
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExportFailure {
    /// The archive stream exceeded the caller's `max_export_bytes`. A tree
    /// that large does not shrink on retry: non-retryable.
    TooLarge,
    /// The extractor refused an entry (absolute or `..` path, `.git`
    /// component, path through a symlink or onto an existing entry, or an
    /// entry type other than file, directory, or symlink). Non-retryable.
    UnsafePath,
    /// The export process exceeded its timeout: a retryable infrastructure
    /// failure.
    Timeout,
}

impl ExportFailure {
    /// Stable machine-readable name.
    pub fn as_str(self) -> &'static str {
        match self {
            ExportFailure::TooLarge => "export-too-large",
            ExportFailure::UnsafePath => "export-unsafe-path",
            ExportFailure::Timeout => "export-timeout",
        }
    }

    /// Whether retrying the same export can succeed.
    pub fn retryable(self) -> bool {
        matches!(self, ExportFailure::Timeout)
    }
}

impl QuorumError {
    /// Stable process exit code. Agents branch on this without parsing JSON.
    pub fn exit_code(&self) -> i32 {
        match self {
            QuorumError::NotHolder | QuorumError::EditRejected(_) => 1,
            QuorumError::Usage(_) | QuorumError::BadInput(_) => 2,
            _ => 3,
        }
    }
}

pub type Result<T> = std::result::Result<T, QuorumError>;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exit_codes_are_stable() {
        assert_eq!(QuorumError::NotHolder.exit_code(), 1);
        assert_eq!(QuorumError::Usage("x".into()).exit_code(), 2);
        assert_eq!(QuorumError::BadInput("x".into()).exit_code(), 2);
        assert_eq!(QuorumError::Busy.exit_code(), 3);
        assert_eq!(QuorumError::SchemaTooNew { db: 2, bin: 1 }.exit_code(), 3);
        assert_eq!(QuorumError::FallbackInstallConflict.exit_code(), 3);
        assert_eq!(
            QuorumError::TerminalIdentityRejected("x".into()).exit_code(),
            3
        );
        assert_eq!(QuorumError::Io("x".into()).exit_code(), 3);
        for failure in [
            ExportFailure::TooLarge,
            ExportFailure::UnsafePath,
            ExportFailure::Timeout,
        ] {
            let error = QuorumError::Export {
                failure,
                detail: "x".into(),
            };
            assert_eq!(error.exit_code(), 3);
            assert_eq!(error.to_string(), format!("{}: x", failure.as_str()));
        }
    }

    #[test]
    fn export_failures_separate_parks_from_retries() {
        assert_eq!(ExportFailure::TooLarge.as_str(), "export-too-large");
        assert_eq!(ExportFailure::UnsafePath.as_str(), "export-unsafe-path");
        assert!(!ExportFailure::TooLarge.retryable());
        assert!(!ExportFailure::UnsafePath.retryable());
        assert!(ExportFailure::Timeout.retryable());
    }
}

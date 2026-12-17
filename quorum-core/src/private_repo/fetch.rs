//! Hardened transport fetches into the private repository (technical spec,
//! "Private repository" ref namespaces and "Command-line configuration";
//! plan §7).
//!
//! Every fetch runs through the existing [`TransportGit`] profile under the
//! configured [`TransportConfig`], against a `remote_url` that passed
//! [`validate_remote_url`](super::validate_remote_url) (the [`RemoteUrl`]
//! type) and the URL-rewrite check the constructor runs. The fixed `-c` list
//! keeps `transfer.fsckObjects` and `fetch.fsckObjects` on; each
//! `git_fsck_ignore` message ID becomes `-c fetch.fsck.<id>=ignore` on these
//! transport fetches only.
//!
//! Git updates the destination ref only after the received pack passed fsck
//! and the connectivity check, and `--atomic` makes the ref update all or
//! nothing, so a rejected fetch creates no ref. `FETCH_HEAD` is never
//! written: the fetched tip is resolved from the destination ref.

use std::path::PathBuf;
use std::sync::MutexGuard;
use std::time::Duration;

use super::{failed, PrivateRepo, OUTPUT_LIMIT};
use crate::error::{QuorumError, Result};
use crate::git::{validate_ref_name, HardenedGit, TransportConfig, TransportGit};

use super::url::RemoteUrl;

/// Timeout for one transport command (`run_git`'s fetch timeout).
pub(super) const FETCH_TIMEOUT: Duration = Duration::from_secs(60);

/// Options on every transport fetch: no tags, no `FETCH_HEAD`, no automatic
/// maintenance, no submodules, and an all-or-nothing ref update.
const FETCH_OPTIONS: &[&str] = &[
    "--quiet",
    "--no-tags",
    "--no-write-fetch-head",
    "--no-auto-maintenance",
    "--no-recurse-submodules",
    "--atomic",
];

/// The remote side of a fetch or push: the transport profile against
/// `remote_url` for one private repository, plus the `git_fsck_ignore`
/// message IDs (fetches only). Publication ([`super::publish`]) pushes and
/// runs `ls-remote` through the same handle.
#[derive(Debug)]
pub struct FetchSource {
    pub(super) transport: TransportGit,
    repo: PathBuf,
    fsck_ignore: Vec<String>,
}

impl FetchSource {
    /// Build the transport profile for `repo` against `remote_url`. The
    /// constructor refuses a rewritten URL (exit 2); an invalid
    /// `git_fsck_ignore` entry is refused here too (exit 2), before any fetch.
    pub fn new(
        hardened: &HardenedGit,
        repo: &PrivateRepo,
        remote_url: &RemoteUrl,
        config: TransportConfig,
        fsck_ignore: &[String],
    ) -> Result<Self> {
        let transport = hardened.transport(
            repo.path(),
            repo.object_format(),
            remote_url.as_str(),
            config,
        )?;
        // Validate every message ID now rather than at the first fetch.
        transport.fetch(fsck_ignore)?;
        Ok(FetchSource {
            transport,
            repo: repo.path().to_path_buf(),
            fsck_ignore: fsck_ignore.to_vec(),
        })
    }

    pub fn remote_url(&self) -> &str {
        self.transport.remote_url()
    }

    /// Refuse a source built for another private repository (exit 3).
    pub(super) fn check_repo(&self, repo: &PrivateRepo) -> Result<()> {
        if self.repo != repo.path() {
            return Err(QuorumError::Io(format!(
                "remote handle was built for {}, not {}",
                self.repo.display(),
                repo.path().display()
            )));
        }
        Ok(())
    }
}

impl PrivateRepo {
    /// Fetch `refs/heads/<branch>` from `source` into
    /// `refs/remotes/origin/<branch>` and return the fetched commit.
    pub fn fetch_branch(&self, source: &FetchSource, branch: &str) -> Result<String> {
        let remote = format!("refs/heads/{branch}");
        validate_ref_name(&remote)?;
        self.fetch_into(source, &remote, &format!("refs/remotes/origin/{branch}"))
    }

    /// Fetch `refs/pull/<number>/head` from `source` into
    /// `refs/quorum/pr/<number>` and return the fetched commit.
    pub fn fetch_pr_head(&self, source: &FetchSource, number: u64) -> Result<String> {
        if number == 0 {
            return Err(QuorumError::BadInput(
                "pull request number must be positive".into(),
            ));
        }
        self.fetch_into(
            source,
            &format!("refs/pull/{number}/head"),
            &format!("refs/quorum/pr/{number}"),
        )
    }

    /// Fetch `remote` into `local` with a forced, single-ref refspec, then
    /// resolve `local` to a commit, all under one hold of the manager mutex.
    fn fetch_into(&self, source: &FetchSource, remote: &str, local: &str) -> Result<String> {
        let guard = self.guard();
        self.fetch_into_locked(&guard, source, remote, local)
    }

    /// [`PrivateRepo::fetch_into`] under a held manager mutex.
    pub(super) fn fetch_into_locked(
        &self,
        guard: &MutexGuard<'_, ()>,
        source: &FetchSource,
        remote: &str,
        local: &str,
    ) -> Result<String> {
        source.check_repo(self)?;
        validate_ref_name(local)?;
        let command = source
            .transport
            .fetch(&source.fsck_ignore)?
            .args(FETCH_OPTIONS)
            .data(source.transport.remote_url())
            .data(format!("+{remote}:{local}"));
        let output = command.output_bounded(None, OUTPUT_LIMIT, FETCH_TIMEOUT)?;
        if !output.status.success() {
            return Err(failed(&format!("fetch {remote}"), &output));
        }
        let oid = self.resolve_locked(guard, &format!("{local}^{{commit}}"))?;
        oid.ok_or_else(|| {
            QuorumError::Io(format!(
                "fetch {remote} succeeded but {local} names no commit"
            ))
        })
    }
}

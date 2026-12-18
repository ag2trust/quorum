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

    /// Attach `token` to every fetch, push, and `ls-remote` through this
    /// source ([`TransportGit::with_credential_env`]): environment-only
    /// configuration scoped to the `https` origin of `remote_url`. Refuses a
    /// non-`https` remote or an invalid token (exit 2).
    pub fn with_credential_env(mut self, token: &str) -> Result<Self> {
        self.transport = self.transport.with_credential_env(token)?;
        Ok(self)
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::git::{credential_config_env, ObjectFormat, WorkspaceMode};
    use crate::private_repo::validate_remote_url;

    fn env_pairs(command: &crate::git::GitCommand) -> Vec<(String, String)> {
        command
            .env()
            .iter()
            .map(|(k, v)| (k.to_str().unwrap().into(), v.to_str().unwrap().into()))
            .collect()
    }

    #[test]
    fn credential_env_rides_on_every_transport_command() {
        let root = tempfile::tempdir().unwrap();
        let state = root.path().join("state");
        std::fs::create_dir(&state).unwrap();
        let mut env = vec![("HOME".into(), root.path().as_os_str().to_owned())];
        if let Some(path) = std::env::var_os("PATH") {
            env.push(("PATH".into(), path));
        }
        let hardened =
            HardenedGit::startup_with_env("git", &state, WorkspaceMode::Clone, env).unwrap();
        let repo = PrivateRepo::create(&hardened, state.join("repository.git"), ObjectFormat::Sha1)
            .unwrap();
        let url = validate_remote_url("https://git.example:8443/owner/name.git").unwrap();
        let token = "tok-123";
        let credential = credential_config_env("https://git.example:8443/", token).unwrap();
        for config in [TransportConfig::Hermetic, TransportConfig::Inherit] {
            let ignore = ["missingEmail".to_string()];
            let plain = FetchSource::new(&hardened, &repo, &url, config, &ignore).unwrap();
            let authed = FetchSource::new(&hardened, &repo, &url, config, &ignore)
                .unwrap()
                .with_credential_env(token)
                .unwrap();
            let pairs = [
                (
                    plain.transport.fetch(&plain.fsck_ignore).unwrap(),
                    authed.transport.fetch(&authed.fsck_ignore).unwrap(),
                ),
                (
                    plain.transport.command("push"),
                    authed.transport.command("push"),
                ),
                (
                    plain.transport.command("ls-remote"),
                    authed.transport.command("ls-remote"),
                ),
            ];
            for (before, after) in pairs {
                assert_eq!(after.argv(), before.argv());
                let mut expected = env_pairs(&before);
                expected.extend(
                    credential
                        .iter()
                        .map(|(k, v)| (k.to_str().unwrap().into(), v.to_str().unwrap().into())),
                );
                assert_eq!(env_pairs(&after), expected);
                assert!(before.env_value("GIT_CONFIG_COUNT").is_none());
            }
            assert!(!format!("{authed:?}").contains("dG9rLTEyMw"));
            assert!(!format!("{authed:?}").contains(token));
        }

        let ssh = validate_remote_url("ssh://git@git.example/owner/name.git").unwrap();
        let error = FetchSource::new(&hardened, &repo, &ssh, TransportConfig::Hermetic, &[])
            .unwrap()
            .with_credential_env(token)
            .unwrap_err();
        assert_eq!(error.exit_code(), 2);
    }
}

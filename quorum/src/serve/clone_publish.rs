//! Clone-mode publication of an imported task head from the private
//! repository (technical spec, "Workspace lifecycle" §7 Publish and "Git
//! LFS").
//!
//! The clone-mode counterpart of the push half of linked-mode
//! `publish_worker_completion`: no PR creation and no lifecycle transition.
//! In order, [`publish_imported_head`]
//!
//! 1. refuses an LFS base or delivered tree with an `lfs-unsupported` error
//!    before anything is pinned or pushed;
//! 2. pins the imported tip as the publication source;
//! 3. pushes it with [`PrivateRepo::push_new_branch`] for a first delivery, or
//!    [`PrivateRepo::push_to_pr_head`] (lease, fast-forward, and `ls-remote`
//!    checks) for rework.
//!
//! Every git command runs on the private repository's hardened profiles, so
//! no repository hook, filter, driver, textconv, fsmonitor, signature
//! program, or repository/global configuration runs. A remote rejection is
//! returned as git's and the remote's own text
//! ([`quorum_core::git::push_rejection`]), unprefixed, so
//! `publication_park_reason` and the push-rejection park path apply
//! unchanged.

use quorum_core::error::QuorumError;
use quorum_core::private_repo::{FetchSource, PrivateRepo};

use super::lfs_detect;

/// Publish the imported `tip` of task `task_id` from `repo` to `branch` on
/// `remote` and return the published SHA. `base_ref` names the base branch
/// in `repo` (for example `refs/remotes/origin/<base>`). `pr_head` is the
/// authoritative PR head SHA when a PR already exists (rework), or `None` for
/// a first delivery. Each git command blocks the calling thread, as other
/// private-repository operations do.
///
/// `Err` starting with `lfs-unsupported` is an LFS refusal; every error
/// leaves the remote unchanged unless the push itself was accepted and only
/// its verification failed.
#[allow(dead_code)] // no clone-mode publication caller yet
pub(crate) async fn publish_imported_head(
    repo: &PrivateRepo,
    remote: &FetchSource,
    task_id: i64,
    branch: &str,
    base_ref: &str,
    tip: &str,
    pr_head: Option<&str>,
) -> Result<String, String> {
    lfs_detect::ensure_no_lfs_in_private_repo(repo, base_ref, tip).await?;
    repo.pin_publication_source(task_id, tip)
        .map_err(error_text)?;
    match pr_head {
        None => repo.push_new_branch(remote, branch, tip),
        Some(expected) => repo.push_to_pr_head(remote, branch, expected, tip),
    }
    .map_err(error_text)
}

/// The error text without the `io: ` display prefix, so a push rejection
/// reads exactly as linked mode's [`quorum_core::git::push_rejection`] text.
fn error_text(error: QuorumError) -> String {
    match error {
        QuorumError::Io(message) => message,
        other => other.to_string(),
    }
}

#[cfg(unix)]
#[cfg(test)]
mod tests {
    use super::*;
    use crate::serve::hostile_git::{
        file_url, fixture_git, git, plant_operator, real_git, write_executable, Tripwire,
        HOSTILE_ATTRIBUTES,
    };
    use crate::serve::{publication_failure_kind_from_error, publication_park_reason};
    use quorum_core::git::{HardenedGit, ObjectFormat, TransportConfig, WorkspaceMode};
    use quorum_core::private_repo::{publication_ref, task_head_ref, validate_remote_url};
    use quorum_core::tasks::PublicationFailureKind;
    use std::ffi::OsString;
    use std::path::{Path, PathBuf};

    const TASK: i64 = 11;
    const BRANCH: &str = "daemon/clone-t11";
    const BASE_REF: &str = "refs/remotes/origin/main";
    const POINTER: &[u8] = b"version https://git-lfs.github.com/spec/v1\n\
        oid sha256:4d7a214614ab2935c943f9e0ff69d22eadbb8f32b1258daaa5e2ca24d17e2393\n\
        size 12345\n";

    /// A private repository on the hardened clone-mode profile whose daemon
    /// `HOME` holds the shared fixture's hostile operator configuration, a
    /// bare `file://` remote with `main` at the base, and a clean work
    /// repository the fixture builds commits in.
    struct Scene {
        root: tempfile::TempDir,
        tripwire: Tripwire,
        home: PathBuf,
        work: PathBuf,
        remote_dir: PathBuf,
        repo: PrivateRepo,
        remote: FetchSource,
        base: String,
    }

    impl Scene {
        /// `main` holds `base` plus a marker unique to this scene, so its
        /// base tree is never shared with another test through the LFS
        /// detector's base cache.
        fn new(base: &[(&str, &[u8])], config: TransportConfig) -> Self {
            let root = tempfile::tempdir().unwrap();
            let tripwire = Tripwire::new(root.path());
            let home = root.path().join("home");
            let work = root.path().join("work");
            let remote_dir = root.path().join("remote.git");
            let state = root.path().join("state");
            std::fs::create_dir_all(&work).unwrap();
            std::fs::create_dir_all(&state).unwrap();
            git(&work, &["init", "-q", "-b", "main"]);
            git(
                root.path(),
                &["init", "-q", "--bare", remote_dir.to_str().unwrap()],
            );
            // A `file://` remote's receive-pack inherits the push's `HOME`;
            // its own hooks directory keeps the operator's global hooks path
            // from standing in for the remote's policy.
            let hooks = remote_dir.join("hooks");
            git(
                &remote_dir,
                &["config", "core.hooksPath", hooks.to_str().unwrap()],
            );
            git(&remote_dir, &["config", "core.alternateRefsCommand", ""]);
            let remote_url = file_url(&remote_dir);
            plant_operator(&home, &tripwire, &remote_url, &[]);
            let path = std::env::join_paths([
                real_git().parent().unwrap().to_path_buf(),
                PathBuf::from("/usr/bin"),
                PathBuf::from("/bin"),
            ])
            .unwrap();
            let env: Vec<(OsString, OsString)> =
                vec![("PATH".into(), path), ("HOME".into(), home.clone().into())];
            let hardened =
                HardenedGit::startup_with_env(real_git(), &state, WorkspaceMode::Clone, env)
                    .unwrap();
            let repo =
                PrivateRepo::create(&hardened, state.join("repository.git"), ObjectFormat::Sha1)
                    .unwrap();
            let url = validate_remote_url(&remote_url).unwrap();
            let remote = FetchSource::new(&hardened, &repo, &url, config, &[]).unwrap();
            let mut scene = Scene {
                root,
                tripwire,
                home,
                work,
                remote_dir,
                repo,
                remote,
                base: String::new(),
            };
            let marker = scene.root.path().display().to_string();
            let mut files: Vec<(&str, &[u8])> = vec![("marker.txt", marker.as_bytes())];
            files.extend_from_slice(base);
            scene.base = scene.commit(None, &files);
            scene.copy(&scene.remote_dir, "refs/heads/main", "refs/heads/main");
            scene.copy(scene.repo.path(), "refs/heads/main", BASE_REF);
            scene
        }

        /// Commit `files` on top of `parent` (on branch `work`) in the work
        /// repository; `None` commits the base on the unborn `main`.
        fn commit(&self, parent: Option<&str>, files: &[(&str, &[u8])]) -> String {
            if let Some(parent) = parent {
                git(&self.work, &["checkout", "-q", "-B", "work", parent]);
            }
            for (path, content) in files {
                let full = self.work.join(path);
                std::fs::create_dir_all(full.parent().unwrap()).unwrap();
                std::fs::write(full, content).unwrap();
            }
            git(&self.work, &["add", "-A"]);
            git(&self.work, &["commit", "-q", "-m", "commit"]);
            git(&self.work, &["rev-parse", "HEAD"])
        }

        /// Copy the work repository's `from` ref into `to_repo` as `to`.
        fn copy(&self, to_repo: &Path, from: &str, to: &str) {
            git(
                to_repo,
                &[
                    "fetch",
                    "-q",
                    "--no-write-fetch-head",
                    self.work.to_str().unwrap(),
                    &format!("+{from}:{to}"),
                ],
            );
        }

        /// A delivery of `files` on `parent`, imported as the task head.
        fn deliver(&self, parent: &str, files: &[(&str, &[u8])]) -> String {
            let tip = self.commit(Some(parent), files);
            self.copy(self.repo.path(), "refs/heads/work", &task_head_ref(TASK));
            tip
        }

        async fn publish(&self, tip: &str, pr_head: Option<&str>) -> Result<String, String> {
            publish_imported_head(
                &self.repo,
                &self.remote,
                TASK,
                BRANCH,
                BASE_REF,
                tip,
                pr_head,
            )
            .await
        }

        fn remote_branch(&self) -> Option<String> {
            rev(&self.remote_dir, &format!("refs/heads/{BRANCH}"))
        }

        fn pin(&self) -> Option<String> {
            rev(self.repo.path(), &publication_ref(TASK))
        }
    }

    fn rev(dir: &Path, name: &str) -> Option<String> {
        let output = fixture_git(dir)
            .args(["rev-parse", "--verify", "-q", name])
            .output()
            .unwrap();
        output
            .status
            .success()
            .then(|| String::from_utf8(output.stdout).unwrap().trim().to_string())
    }

    /// The error parks with its own reason through the existing path.
    fn assert_lfs_refusal(error: &str, detail: &str) {
        assert_eq!(error, format!("lfs-unsupported: {detail}"));
        assert_eq!(
            publication_park_reason("daemon-owned publication failed", error),
            error
        );
        assert_eq!(
            publication_failure_kind_from_error(error),
            PublicationFailureKind::Other
        );
    }

    #[tokio::test]
    async fn first_publish_creates_the_branch_and_rework_fast_forwards() {
        let scene = Scene::new(&[], TransportConfig::Hermetic);
        let first = scene.deliver(&scene.base, &[("a.txt", b"a\n")]);
        assert_eq!(scene.publish(&first, None).await.unwrap(), first);
        assert_eq!(scene.remote_branch(), Some(first.clone()));
        assert_eq!(scene.pin(), Some(first.clone()));
        // A replayed first delivery of the same tip is not a second push.
        assert_eq!(scene.publish(&first, None).await.unwrap(), first);

        let rework = scene.deliver(&first, &[("b.txt", b"b\n")]);
        assert_eq!(scene.publish(&rework, Some(&first)).await.unwrap(), rework);
        assert_eq!(scene.remote_branch(), Some(rework.clone()));
        assert_eq!(scene.pin(), Some(rework.clone()));
        git(
            &scene.remote_dir,
            &["merge-base", "--is-ancestor", &first, &rework],
        );

        // A rework that rewrites the published head is refused unpushed.
        let rewrite = scene.deliver(&scene.base, &[("c.txt", b"c\n")]);
        let error = scene.publish(&rewrite, Some(&rework)).await.unwrap_err();
        assert!(error.contains("rewrites published PR head"), "{error}");
        assert_eq!(scene.remote_branch(), Some(rework));
        scene.tripwire.assert_empty();
    }

    #[tokio::test]
    async fn remote_pre_receive_rejection_parks_through_the_push_rejection_path() {
        let scene = Scene::new(&[], TransportConfig::Hermetic);
        let first = scene.deliver(&scene.base, &[("a.txt", b"a\n")]);
        let hook = scene.remote_dir.join("hooks/pre-receive");
        write_executable(
            &hook,
            "#!/bin/sh\necho 'REMOTE: FAIL known remote marker' >&2\nexit 1\n",
        );
        let initial = scene.publish(&first, None).await.unwrap_err();
        assert_eq!(scene.remote_branch(), None);

        std::fs::remove_file(&hook).unwrap();
        scene.publish(&first, None).await.unwrap();
        let rework = scene.deliver(&first, &[("b.txt", b"b\n")]);
        write_executable(
            &hook,
            "#!/bin/sh\necho 'REMOTE: FAIL known remote marker' >&2\nexit 1\n",
        );
        let rework_error = scene.publish(&rework, Some(&first)).await.unwrap_err();
        assert_eq!(scene.remote_branch(), Some(first));

        for (error, target) in [
            (initial, format!("new branch refs/heads/{BRANCH}")),
            (rework_error, format!("refs/heads/{BRANCH}")),
        ] {
            assert!(
                error.starts_with(&format!("daemon push to {target} rejected:\nstderr:\n")),
                "{error}"
            );
            assert!(
                error.contains("REMOTE: FAIL known remote marker"),
                "{error}"
            );
            assert!(error.contains("failed to push some refs"), "{error}");
            assert!(!error.contains("hook-stdout"), "{error}");
            assert_eq!(
                publication_park_reason("daemon-owned publication failed", &error),
                format!("daemon-owned publication failed: {error}")
            );
            assert_eq!(
                publication_failure_kind_from_error(&error),
                PublicationFailureKind::Other
            );
        }
        scene.tripwire.assert_empty();
    }

    #[tokio::test]
    async fn lfs_base_is_refused_before_any_pin_or_push() {
        let scene = Scene::new(
            &[(
                "assets/.gitattributes",
                b"*.bin filter=lfs diff=lfs merge=lfs -text\n",
            )],
            TransportConfig::Hermetic,
        );
        let tip = scene.deliver(&scene.base, &[("src.txt", b"code\n")]);
        let error = scene.publish(&tip, None).await.unwrap_err();
        assert_lfs_refusal(&error, "filter=lfs in \"assets/.gitattributes\"");
        assert_eq!(scene.remote_branch(), None);
        assert_eq!(scene.pin(), None);
        scene.tripwire.assert_empty();
    }

    #[tokio::test]
    async fn delivered_pointer_without_attribute_is_refused_unpushed() {
        let scene = Scene::new(&[("docs/readme.md", b"plain\n")], TransportConfig::Hermetic);
        let pointer = scene.deliver(&scene.base, &[("data/model.bin", POINTER)]);
        let error = scene.publish(&pointer, None).await.unwrap_err();
        assert_lfs_refusal(&error, "pointer file \"data/model.bin\"");
        assert_eq!(scene.remote_branch(), None);

        let first = scene.deliver(&scene.base, &[("a.txt", b"a\n")]);
        scene.publish(&first, None).await.unwrap();
        let pointer = scene.deliver(&first, &[("model.bin", POINTER)]);
        let error = scene.publish(&pointer, Some(&first)).await.unwrap_err();
        assert_lfs_refusal(&error, "pointer file \"model.bin\"");
        assert_eq!(scene.remote_branch(), Some(first.clone()));
        assert_eq!(scene.pin(), Some(first));
        scene.tripwire.assert_empty();
    }

    /// The operator's global configuration sets `core.hooksPath` (plus every
    /// other hostile key) and the delivered tree carries `.githooks/pre-push`
    /// and hostile attributes. Both publications succeed and nothing planted
    /// runs.
    #[tokio::test]
    async fn planted_pre_push_and_global_hooks_path_never_run() {
        for config in [TransportConfig::Inherit, TransportConfig::Hermetic] {
            let scene = Scene::new(&[], config);
            // Fixture git adds the untracked tripwire to the delivery.
            scene.tripwire.install(
                &scene.work.join(".githooks/pre-push"),
                "delivered-githooks-pre-push",
            );
            let first = scene.deliver(
                &scene.base,
                &[(".gitattributes", HOSTILE_ATTRIBUTES.as_bytes())],
            );

            // Control: the operator's global hooks path is live for an
            // ordinary hook run on the private repository.
            let control = std::process::Command::new(real_git())
                .env_clear()
                .env("PATH", "/usr/bin:/bin")
                .env("HOME", &scene.home)
                .current_dir(scene.root.path())
                .arg(format!("--git-dir={}", scene.repo.path().display()))
                .args(["hook", "run", "pre-push"])
                .output()
                .unwrap();
            assert!(control.status.success(), "{control:?}");
            let fired = scene.tripwire.fired();
            assert!(
                fired.iter().any(|name| name.ends_with("hook-pre-push")),
                "{fired:?}"
            );
            for name in fired {
                std::fs::remove_file(scene.tripwire.dir.join(name)).unwrap();
            }

            assert_eq!(scene.publish(&first, None).await.unwrap(), first);
            let rework = scene.deliver(&first, &[("b.txt", b"b\n")]);
            assert_eq!(scene.publish(&rework, Some(&first)).await.unwrap(), rework);
            assert_eq!(scene.remote_branch(), Some(rework.clone()));
            git(
                &scene.remote_dir,
                &["cat-file", "-e", &format!("{rework}:.githooks/pre-push")],
            );
            scene.tripwire.assert_empty();
        }
    }
}

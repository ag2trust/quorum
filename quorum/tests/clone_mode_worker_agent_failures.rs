//! Agent-driven clone-mode worker delivery failures (sandboxed-workspace plan
//! §12), through a real `quorum serve --incomplete-clone-mode` with a
//! `file://` remote, a fake `gh`, and `fake_agent` behind the shared
//! `support/clone_serve.rs` wrapper.
//!
//! Each case drives `fake_agent` into a delivery shape the wrapper's default
//! commit-and-exit mode does not produce, through the env-triggered modes
//! documented in `quorum/src/bin/fake_agent.rs`:
//!
//! - a hostile workspace, planted into the worker's own clone before its
//!   commit, publishes end to end with no daemon-side tripwire entry;
//! - no commit, and a commit on another branch only, both leave the task
//!   branch untouched — `no-delivery`, charged to the worker retry budget
//!   until it parks;
//! - a remote pre-receive rejection parks through the existing
//!   push-rejection path;
//! - an LFS base, and a delivered pointer file with no `.gitattributes`
//!   entry, both park with `lfs-unsupported` before anything is pushed.
//!
//! Every case asserts the task's DB state (status, `daemon_parked_reason`,
//! `recovery_attempts`) and the remote's ref state, not log lines.

#[path = "support/clone_serve.rs"]
mod clone_serve;
mod common;
#[path = "support/hostile_git.rs"]
mod hostile_git;

use clone_serve::{CloneServe, ReviewerAction, ServeGuard};
use hostile_git::{file_url, git, plant_workspace, write_executable, Tripwire};
use quorum_core::tasks::{
    extract_pr_number, MAX_RECOVERY_ATTEMPTS, PARKED_REASON_REF, PARKED_REF,
    PARKED_RESUME_STATUS_REF,
};
use std::path::Path;
use std::sync::{Mutex, MutexGuard};

/// A spec v1 LFS pointer, short enough to be a detection candidate.
const LFS_POINTER: &str = "version https://git-lfs.github.com/spec/v1\n\
    oid sha256:4d7a214614ab2935c943f9e0ff69d22eadbb8f32b1258daaa5e2ca24d17e2393\n\
    size 12345\n";

/// Serializes every test that sets `FAKE_AGENT_*` process environment:
/// `quorum serve`'s agent spawn inherits this test binary's ambient
/// environment unchanged (`support/clone_serve.rs` strips none of it), so
/// two tests setting different modes at once would race.
static ENV_LOCK: Mutex<()> = Mutex::new(());

/// Sets `vars` for its lifetime, serialized against every other holder, and
/// removes them again before the lock is released.
struct FakeAgentEnv<'a> {
    _lock: MutexGuard<'a, ()>,
    names: Vec<&'static str>,
}

impl FakeAgentEnv<'_> {
    fn set(vars: &[(&'static str, &str)]) -> Self {
        let lock = ENV_LOCK.lock().unwrap_or_else(|poison| poison.into_inner());
        for (name, value) in vars {
            std::env::set_var(name, value);
        }
        FakeAgentEnv {
            _lock: lock,
            names: vars.iter().map(|(name, _)| *name).collect(),
        }
    }
}

impl Drop for FakeAgentEnv<'_> {
    fn drop(&mut self) {
        for name in &self.names {
            std::env::remove_var(name);
        }
    }
}

/// Wait for the task to park (`status` becomes `failed`) and return its
/// parsed `refs`.
fn wait_parked(scene: &CloneServe, guard: &mut ServeGuard, id: i64) -> serde_json::Value {
    scene.wait(guard, "the task to park", |s| {
        let task = s.task(id);
        (task.status == "failed")
            .then(|| serde_json::from_str(task.refs.as_deref().unwrap_or("{}")).unwrap())
    })
}

fn parked_reason(refs: &serde_json::Value) -> String {
    refs[PARKED_REASON_REF]
        .as_str()
        .unwrap_or_default()
        .to_string()
}

/// Asserts a park that was never charged to the worker retry budget (push
/// rejection, LFS): zero recovery attempts and nothing pushed on the task's
/// allocated branch.
fn assert_uncharged_park(scene: &CloneServe, id: i64) {
    let task = scene.task(id);
    assert_eq!(
        task.recovery_attempts, 0,
        "a publication-failure park must not spend the retry budget: {task:?}"
    );
    let (branch, _) = scene
        .allocation(id)
        .expect("a branch is allocated before publication is attempted");
    assert_eq!(
        scene.remote_tip(&branch),
        None,
        "nothing should have been pushed"
    );
}

#[test]
fn no_commit_charges_the_retry_budget_then_parks() {
    let _env = FakeAgentEnv::set(&[("FAKE_AGENT_NO_COMMIT", "1")]);
    let scene = CloneServe::new();
    let id = scene.create_task();
    let mut guard = scene.serve(ReviewerAction::Silent);

    let refs = wait_parked(&scene, &mut guard, id);
    assert_eq!(parked_reason(&refs), "no-delivery", "{refs}");
    assert_eq!(refs[PARKED_REF], true, "{refs}");
    assert_eq!(refs[PARKED_RESUME_STATUS_REF], "open", "{refs}");
    let task = scene.task(id);
    assert_eq!(
        task.recovery_attempts, MAX_RECOVERY_ATTEMPTS,
        "every retry reproduces the same no-delivery failure: {task:?}"
    );
    if let Some((branch, _)) = scene.allocation(id) {
        assert_eq!(scene.remote_tip(&branch), None, "nothing should be pushed");
    }
    drop(guard);
}

#[test]
fn commit_on_another_branch_only_charges_the_retry_budget_then_parks() {
    let _env = FakeAgentEnv::set(&[("FAKE_AGENT_COMMIT_BRANCH", "elsewhere")]);
    let scene = CloneServe::new();
    let id = scene.create_task();
    let mut guard = scene.serve(ReviewerAction::Silent);

    let refs = wait_parked(&scene, &mut guard, id);
    assert_eq!(parked_reason(&refs), "no-delivery", "{refs}");
    assert_eq!(refs[PARKED_RESUME_STATUS_REF], "open", "{refs}");
    let task = scene.task(id);
    assert_eq!(
        task.recovery_attempts, MAX_RECOVERY_ATTEMPTS,
        "every retry reproduces the same no-delivery failure: {task:?}"
    );
    if let Some((branch, _)) = scene.allocation(id) {
        assert_eq!(
            scene.remote_tip(&branch),
            None,
            "the task branch was never touched, so nothing should be pushed"
        );
    }
    drop(guard);
}

#[test]
fn remote_pre_receive_rejection_parks_through_the_push_rejection_path() {
    // No FAKE_AGENT_* mode of its own, but still serialized: without the
    // lock this could observe another test's transiently set env vars.
    let _env = FakeAgentEnv::set(&[]);
    let scene = CloneServe::new();
    write_executable(
        scene.remote.join("hooks/pre-receive"),
        "#!/bin/sh\necho 'REMOTE: FAIL known remote marker' >&2\nexit 1\n",
    );
    let id = scene.create_task();
    let mut guard = scene.serve(ReviewerAction::Silent);

    let refs = wait_parked(&scene, &mut guard, id);
    let reason = parked_reason(&refs);
    assert!(
        reason.starts_with("daemon-owned publication failed: daemon push to"),
        "{reason}"
    );
    assert!(
        reason.contains("REMOTE: FAIL known remote marker"),
        "{reason}"
    );
    assert!(reason.contains("failed to push some refs"), "{reason}");
    assert_eq!(refs[PARKED_RESUME_STATUS_REF], "open", "{refs}");
    assert_uncharged_park(&scene, id);
    drop(guard);
}

#[test]
fn lfs_base_parks_with_lfs_unsupported() {
    // No FAKE_AGENT_* mode of its own, but still serialized: without the
    // lock this could observe another test's transiently set env vars.
    let _env = FakeAgentEnv::set(&[]);
    let scene = CloneServe::new();
    let work_root = tempfile::tempdir().unwrap();
    let work = work_root.path().join("work");
    git(
        work_root.path(),
        &[
            "clone",
            "-q",
            &file_url(&scene.remote),
            work.to_str().unwrap(),
        ],
    );
    // The bare remote's own `HEAD` symref may not point at `main` (it is
    // never set explicitly), so the clone cannot be relied on to have
    // checked out a local branch of that name.
    git(&work, &["checkout", "-q", "-B", "main", "origin/main"]);
    std::fs::write(
        work.join(".gitattributes"),
        "*.bin filter=lfs diff=lfs merge=lfs -text\n",
    )
    .unwrap();
    git(&work, &["add", "-A"]);
    git(
        &work,
        &["commit", "-q", "-m", "add an lfs attribute to the base"],
    );
    git(&work, &["push", "-q", "origin", "main"]);

    let id = scene.create_task();
    let mut guard = scene.serve(ReviewerAction::Silent);

    let refs = wait_parked(&scene, &mut guard, id);
    let reason = parked_reason(&refs);
    assert!(
        reason.starts_with("lfs-unsupported: filter=lfs in"),
        "{reason}"
    );
    assert!(reason.contains(".gitattributes"), "{reason}");
    assert_uncharged_park(&scene, id);
    drop(guard);
}

#[test]
fn delivered_pointer_file_without_an_attribute_parks_with_lfs_unsupported() {
    let _env = FakeAgentEnv::set(&[
        ("FAKE_AGENT_COMMIT_PATH", "model.bin"),
        ("FAKE_AGENT_COMMIT_CONTENT", LFS_POINTER),
    ]);
    let scene = CloneServe::new();
    let id = scene.create_task();
    let mut guard = scene.serve(ReviewerAction::Silent);

    let refs = wait_parked(&scene, &mut guard, id);
    let reason = parked_reason(&refs);
    assert!(
        reason.starts_with("lfs-unsupported: pointer file"),
        "{reason}"
    );
    assert!(reason.contains("model.bin"), "{reason}");
    assert_uncharged_park(&scene, id);
    drop(guard);
}

#[test]
fn hostile_workspace_publishes_with_no_daemon_side_tripwire() {
    let scene = CloneServe::new();
    let tripwire = Tripwire::new(scene.root.path());
    let self_exe = std::env::current_exe().unwrap();
    let helper = scene.root.path().join("plant-workspace-helper");
    write_executable(
        &helper,
        format!(
            "#!/bin/sh\nexec '{}' --exact plant_workspace_into_cwd --test-threads 1 --nocapture\n",
            self_exe.display()
        ),
    );
    let _env = FakeAgentEnv::set(&[
        ("FAKE_AGENT_BEFORE_COMMIT", helper.to_str().unwrap()),
        (
            "QUORUM_HOSTILE_WORKSPACE_ROOT",
            scene.root.path().to_str().unwrap(),
        ),
    ]);
    let id = scene.create_task();
    let mut guard = scene.serve(ReviewerAction::Silent);

    scene.wait(&mut guard, "the task to enter review", |s| {
        (s.task(id).status == "in-review").then_some(())
    });
    let task = scene.task(id);
    assert_eq!(
        extract_pr_number(&task.refs),
        Some(id),
        "the PR must have been published"
    );
    let daemon_side: Vec<String> = tripwire
        .fired()
        .into_iter()
        .filter(|name| !name.starts_with("workspace"))
        .collect();
    assert!(daemon_side.is_empty(), "{daemon_side:?}");
    drop(guard);
}

/// Helper entry point, re-executed by
/// `hostile_workspace_publishes_with_no_daemon_side_tripwire` through
/// `FAKE_AGENT_BEFORE_COMMIT`: plants the shared adversarial fixture into
/// the current directory — the worker's own workspace — before its commit,
/// reusing [`hostile_git::plant_workspace`] instead of reimplementing it. A
/// no-op outside that re-exec, so it is harmless as an ordinary test in this
/// binary's own run.
#[test]
fn plant_workspace_into_cwd() {
    let Ok(root) = std::env::var("QUORUM_HOSTILE_WORKSPACE_ROOT") else {
        return;
    };
    let tripwire = Tripwire::new(Path::new(&root));
    let cwd = std::env::current_dir().unwrap();
    plant_workspace(&cwd, &tripwire);
}

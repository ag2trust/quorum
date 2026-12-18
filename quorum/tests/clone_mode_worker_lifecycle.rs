//! Clone-mode worker lifecycle (sandboxed-workspace plan §12) through a real
//! `quorum serve --incomplete-clone-mode` with a `file://` remote, a fake
//! `gh`, and `fake_agent` (see `support/clone_serve.rs`).
//!
//! - Happy path: the worker's workspace is seeded from the private
//!   repository, the run's commit is exported, imported, and published, the
//!   PR is created from the imported head, and the task enters review.
//! - Rework: after a `changes` verdict, the rework run reuses the same
//!   workspace (same path and inode, no reseed) and its push fast-forwards
//!   the first.
//!
//! Asserts DB rows (task status, PR ref, `task_branches` workspace state),
//! remote refs and reflog, and the workspace on disk, not log lines.

#[path = "support/clone_serve.rs"]
mod clone_serve;
mod common;
#[path = "support/hostile_git.rs"]
mod hostile_git;

use clone_serve::{CloneServe, ReviewerAction};
use hostile_git::git;
use std::path::Path;

/// `<canonical path> <inode>` as the agent wrapper records a worker run.
fn run_record(workspace: &Path) -> String {
    use std::os::unix::fs::MetadataExt;
    let canonical = std::fs::canonicalize(workspace).unwrap();
    let inode = std::fs::metadata(&canonical).unwrap().ino();
    format!("{} {inode}", canonical.display())
}

/// Names under `<worktree_base>/.retired` (reviewer workspaces retire there).
fn retired(scene: &CloneServe) -> Vec<String> {
    match std::fs::read_dir(scene.worktrees.join(".retired")) {
        Ok(entries) => entries
            .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
            .collect(),
        Err(_) => Vec::new(),
    }
}

fn staging_is_empty(scene: &CloneServe) -> bool {
    std::fs::read_dir(scene.worktrees.join(".staging"))
        .map(|mut entries| entries.next().is_none())
        .unwrap_or(true)
}

#[test]
fn worker_delivery_is_imported_published_and_enters_review() {
    let scene = CloneServe::new();
    let id = scene.create_task();
    let mut guard = scene.serve(ReviewerAction::Silent);

    let (branch, workspace) = scene.wait(&mut guard, "the task to enter review", |s| {
        (s.task(id).status == "in-review")
            .then(|| s.allocation(id))
            .flatten()
    });

    let state = scene.workspace_state(id);
    let imported = state
        .imported_head_sha
        .clone()
        .expect("an imported head is recorded");
    // The PR branch on the remote is exactly the verified imported head.
    assert_eq!(scene.remote_tip(&branch), Some(imported.clone()));
    assert_eq!(scene.remote_history(&branch), vec![imported.clone()]);
    // The PR was created for that branch and recorded on the task.
    let task = scene.task(id);
    assert_eq!(quorum_core::tasks::extract_pr_number(&task.refs), Some(id));
    // The first run was seeded from the fetched base.
    assert_eq!(state.seeded_base_sha.as_deref(), Some(scene.base.as_str()));
    assert_eq!(
        state.seeded_upstream_sha.as_deref(),
        Some(scene.base.as_str())
    );
    assert_eq!(
        (state.consecutive_rejections, state.last_rule_code),
        (0, None)
    );
    // The published commit is the run's one commit on top of the base.
    assert_eq!(
        git(&scene.remote, &["rev-parse", &format!("{imported}^")]),
        scene.base
    );
    let delivered = git(
        &scene.remote,
        &["show", &format!("{imported}:fake-agent.txt")],
    );
    assert!(delivered.starts_with("fake-agent turn 1"), "{delivered}");

    // The worker ran once, in the seeded clone at the allocated path, which
    // holds the delivered commit and has no remote.
    assert_eq!(scene.worker_runs(), vec![run_record(&workspace)]);
    assert!(workspace.join(".git").is_dir());
    assert_eq!(git(&workspace, &["rev-parse", "HEAD"]), imported);
    assert_eq!(git(&workspace, &["remote"]), "");
    assert!(staging_is_empty(&scene));
    drop(guard);
}

#[test]
fn rework_run_reuses_the_workspace_and_fast_forwards() {
    let scene = CloneServe::new();
    let id = scene.create_task();
    let mut guard = scene.serve(ReviewerAction::RequestChangesOnce { pr: id });

    // The rework delivery: a second imported head, pushed, and the task back
    // in review.
    let (branch, workspace, second) = scene.wait(
        &mut guard,
        "the rework delivery to publish and re-enter review",
        |s| {
            let (branch, workspace) = s.allocation(id)?;
            let head = s.workspace_state(id).imported_head_sha?;
            let history = s.remote_history(&branch);
            (history.len() == 2
                && history.last() == Some(&head)
                && s.task(id).status == "in-review")
                .then_some((branch, workspace, head))
        },
    );

    // The branch went from the first delivery to the second, and the second
    // push was a fast-forward: the rework commit's parent is the first head.
    let history = scene.remote_history(&branch);
    let first = history[0].clone();
    assert_ne!(first, second);
    assert_eq!(scene.remote_tip(&branch), Some(second.clone()));
    assert_eq!(
        git(&scene.remote, &["rev-parse", &format!("{second}^")]),
        first
    );
    assert_eq!(
        git(&scene.remote, &["rev-parse", &format!("{first}^")]),
        scene.base
    );
    let delivered = git(
        &scene.remote,
        &["show", &format!("{second}:fake-agent.txt")],
    );
    assert_eq!(delivered.lines().count(), 2, "{delivered}");

    // Both runs worked in the same directory (same path and inode): the
    // rework reused the workspace instead of reseeding it, and nothing was
    // retired or staged for it.
    let record = run_record(&workspace);
    assert_eq!(scene.worker_runs(), vec![record.clone(), record]);
    let name = workspace
        .file_name()
        .unwrap()
        .to_string_lossy()
        .into_owned();
    assert!(
        retired(&scene)
            .iter()
            .all(|entry| !entry.starts_with(&name)),
        "{:?}",
        retired(&scene)
    );
    assert!(staging_is_empty(&scene));
    assert_eq!(git(&workspace, &["rev-parse", "HEAD"]), second);

    // The seeded SHAs are the first seed's; only the imported head moved.
    let state = scene.workspace_state(id);
    assert_eq!(state.seeded_base_sha.as_deref(), Some(scene.base.as_str()));
    assert_eq!(
        state.seeded_upstream_sha.as_deref(),
        Some(scene.base.as_str())
    );
    assert_eq!(state.imported_head_sha.as_deref(), Some(second.as_str()));
    drop(guard);
}

//! Hostile clone-mode outboxes and bundles, end to end (sandboxed-workspace
//! plan §12): a real `quorum serve --incomplete-clone-mode` with a `file://`
//! remote, a fake `gh`, and `fake_agent` (`support/clone_serve.rs`), whose
//! export is tampered after the fact by a `git` wrapper first on `PATH`
//! (`support/export_tamper.rs`).
//!
//! Every armed tamper applies to every run of the task, so each refusal
//! repeats until the same-code streak parks the task at the spec cap. Each
//! test asserts, from the DB and the remote: the rule code
//! (`task_branches.last_rule_code` and the park reason), the task state
//! (parked, nothing imported), and that the remote refs are unchanged.

#[path = "support/clone_serve.rs"]
mod clone_serve;
mod common;
#[path = "support/export_tamper.rs"]
mod export_tamper;
#[path = "support/hostile_git.rs"]
mod hostile_git;

use clone_serve::{CloneServe, ReviewerAction, ServeGuard};
use export_tamper::{ExportTamper, Tamper};
use hostile_git::git;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

/// The same-code rejection streak that parks a task: the worker retry budget
/// (`clone_delivery::REJECTION_STREAK_CAP`).
const CAP: i64 = quorum_core::tasks::MAX_RECOVERY_ATTEMPTS;
/// Lowered `[workspace_limits] max_bundle_bytes` for the oversized case.
const MAX_BUNDLE_BYTES: u64 = 64 * 1024;

struct Scene {
    serve: CloneServe,
    tamper: ExportTamper,
}

impl Scene {
    fn new() -> Self {
        let serve = CloneServe::new();
        let tamper = ExportTamper::install(serve.root.path());
        Scene { serve, tamper }
    }

    fn start(&self, extra_config: &str) -> ServeGuard {
        self.serve.serve_with(
            ReviewerAction::Silent,
            extra_config,
            std::slice::from_ref(&self.tamper.bin),
        )
    }

    /// Every ref on the remote with its value.
    fn remote_refs(&self) -> String {
        git(
            &self.serve.remote,
            &["for-each-ref", "--format=%(objectname) %(refname)"],
        )
    }

    /// `<state dir>/imports/`, located through the tampered outboxes.
    fn imports(&self) -> PathBuf {
        self.tamper
            .state_dir()
            .expect("no export was tampered")
            .join("imports")
    }

    /// Every regular file under `imports/` with its bytes.
    fn imported_files(&self) -> Vec<(PathBuf, Vec<u8>)> {
        fn walk(dir: &Path, out: &mut Vec<(PathBuf, Vec<u8>)>) {
            let Ok(entries) = std::fs::read_dir(dir) else {
                return;
            };
            for entry in entries {
                let path = entry.unwrap().path();
                let meta = std::fs::symlink_metadata(&path).unwrap();
                if meta.is_dir() {
                    walk(&path, out);
                } else if meta.is_file() {
                    out.push((path.clone(), std::fs::read(&path).unwrap()));
                }
            }
        }
        let mut out = Vec::new();
        walk(&self.imports(), &mut out);
        out
    }

    /// Wait for task `id` to park and return its park reason. `each_poll`
    /// runs on every poll while the task is not yet parked.
    fn wait_parked(
        &self,
        guard: &mut ServeGuard,
        id: i64,
        mut each_poll: impl FnMut(&CloneServe),
    ) -> String {
        self.serve.wait(guard, "the task to park", |s| {
            let task = s.task(id);
            let reason = (task.status == "failed")
                .then(|| parked_reason(&task))
                .flatten();
            if reason.is_none() {
                each_poll(s);
            }
            reason
        })
    }

    /// The common end state of a refused task: parked at the cap on `code`,
    /// every run tampered and refused, nothing imported, and the remote
    /// exactly `refs_before`.
    fn assert_refused(&self, id: i64, reason: &str, code: &str, refs_before: &str) {
        assert_eq!(
            reason,
            format!("{code}: rejected on {CAP} consecutive runs"),
            "park reason"
        );
        let task = self.serve.task(id);
        assert_eq!(task.status, "failed");
        assert_eq!(task.assignee, None);
        let state = self.serve.workspace_state(id);
        assert_eq!(state.last_rule_code.as_deref(), Some(code));
        assert_eq!(state.consecutive_rejections, CAP);
        assert_eq!(state.imported_head_sha, None);
        assert_eq!(self.tamper.applied().len() as i64, CAP);
        // Nothing was pushed: no ref on the remote moved or appeared.
        assert_eq!(self.remote_refs(), refs_before);
        let (branch, _) = self.serve.allocation(id).expect("an allocation row");
        assert_eq!(self.serve.remote_tip(&branch), None);
        assert!(self.serve.remote_history(&branch).is_empty());
    }
}

fn parked_reason(task: &quorum_core::tasks::Task) -> Option<String> {
    let refs: serde_json::Value = serde_json::from_str(task.refs.as_deref()?).ok()?;
    refs.get(quorum_core::tasks::PARKED_REASON_REF)?
        .as_str()
        .map(str::to_string)
}

/// `quorum status --json` exits 0 within `bound`, killing it otherwise.
fn status_answers(serve: &CloneServe, bound: Duration) {
    let mut child = clone_serve::quorum(&serve.home)
        .args(["status", "--json"])
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
        .unwrap();
    let started = Instant::now();
    loop {
        if let Some(status) = child.try_wait().unwrap() {
            assert!(status.success(), "quorum status failed: {status}");
            return;
        }
        if started.elapsed() > bound {
            let _ = child.kill();
            let _ = child.wait();
            panic!("quorum status did not answer within {bound:?}");
        }
        std::thread::sleep(Duration::from_millis(20));
    }
}

#[test]
fn bundle_symlinked_to_the_db_is_unsafe_and_the_db_never_reaches_imports() {
    let scene = Scene::new();
    let db = scene.serve.db();
    scene.tamper.arm(&Tamper::SymlinkBundle(db.clone()));
    let refs_before = scene.remote_refs();
    let id = scene.serve.create_task();
    let mut guard = scene.start("");

    let reason = scene.wait_parked(&mut guard, id, |_| {});
    scene.assert_refused(id, &reason, "unsafe-file", &refs_before);
    // Every run's bundle was the link to the DB, and no staged file holds
    // the DB's bytes (its SQLite header included).
    for bundle in scene.tamper.applied() {
        assert_eq!(
            std::fs::read_link(&bundle).ok(),
            None,
            "the run directory was not removed"
        );
    }
    let db_bytes = std::fs::read(&db).unwrap();
    for (path, bytes) in scene.imported_files() {
        assert!(
            !bytes.starts_with(b"SQLite format 3\0") && bytes != db_bytes,
            "{} holds DB bytes",
            path.display()
        );
    }
    drop(guard);
}

#[test]
fn outbox_symlinked_to_another_outbox_is_unsafe() {
    let scene = Scene::new();
    scene.tamper.arm(&Tamper::SymlinkOutbox);
    let refs_before = scene.remote_refs();
    let id = scene.serve.create_task();
    let mut guard = scene.start("");

    let reason = scene.wait_parked(&mut guard, id, |_| {});
    scene.assert_refused(id, &reason, "unsafe-file", &refs_before);
    // The valid bundles behind the links were never staged.
    assert!(scene.imported_files().is_empty());
    drop(guard);
}

#[test]
fn fifo_bundle_is_unsafe_and_the_daemon_keeps_answering() {
    let scene = Scene::new();
    scene.tamper.arm(&Tamper::Fifo);
    let refs_before = scene.remote_refs();
    let id = scene.serve.create_task();
    let mut guard = scene.start("");

    // Status keeps answering throughout, including while a FIFO sits in an
    // outbox; a tick blocked on opening it would never park the task.
    let mut probes = 0;
    let reason = scene.wait_parked(&mut guard, id, |s| {
        status_answers(s, Duration::from_secs(10));
        probes += 1;
    });
    assert!(probes > 0);
    status_answers(&scene.serve, Duration::from_secs(10));
    scene.assert_refused(id, &reason, "unsafe-file", &refs_before);
    assert!(scene.imported_files().is_empty());
    drop(guard);
}

#[test]
fn oversized_bundle_is_refused_and_imports_stays_under_the_cap() {
    let scene = Scene::new();
    scene.tamper.arm(&Tamper::Grow(4 * MAX_BUNDLE_BYTES));
    let refs_before = scene.remote_refs();
    let id = scene.serve.create_task();
    let mut guard = scene.start(&format!(
        "[workspace_limits]\nmax_bundle_bytes = {MAX_BUNDLE_BYTES}\n"
    ));

    let mut largest = 0u64;
    let reason = scene.wait_parked(&mut guard, id, |_| {
        if scene.tamper.state_dir().is_some() {
            let total: u64 = scene
                .imported_files()
                .iter()
                .map(|(_, bytes)| bytes.len() as u64)
                .sum();
            largest = largest.max(total);
        }
    });
    scene.assert_refused(id, &reason, "oversized-bundle", &refs_before);
    let total: u64 = scene
        .imported_files()
        .iter()
        .map(|(_, bytes)| bytes.len() as u64)
        .sum();
    assert!(
        largest.max(total) < MAX_BUNDLE_BYTES,
        "imports/ reached {} bytes",
        largest.max(total)
    );
    drop(guard);
}

#[test]
fn foreign_object_bundle_is_rejected_and_nothing_is_pushed() {
    let scene = Scene::new();
    // Another task delivers first, so its blob is in the private repository
    // but unreachable from the base.
    let other = scene.serve.create_task();
    let mut guard = scene.start("");
    let (other_branch, _) = scene
        .serve
        .wait(&mut guard, "the other task in review", |s| {
            (s.task(other).status == "in-review")
                .then(|| s.allocation(other))
                .flatten()
        });
    let other_head = scene.serve.remote_tip(&other_branch).unwrap();
    let foreign_blob = git(
        &scene.serve.remote,
        &["rev-parse", &format!("{other_head}:fake-agent.txt")],
    );
    let readme = git(
        &scene.serve.remote,
        &["rev-parse", &format!("{}:README.md", scene.serve.base)],
    );
    scene
        .tamper
        .arm_foreign_blob(&scene.serve.base, &readme, &other_head, &foreign_blob);
    let refs_before = scene.remote_refs();

    let id = scene.serve.create_task();
    let reason = scene.wait_parked(&mut guard, id, |_| {});
    scene.assert_refused(id, &reason, "bundle-rejected:foreign-object", &refs_before);
    // The other task is untouched by the refusal.
    assert_eq!(scene.serve.task(other).status, "in-review");
    assert!(scene.imported_files().is_empty());
    drop(guard);
}

#[test]
fn the_same_rejection_on_consecutive_runs_parks_at_the_cap() {
    let scene = Scene::new();
    scene.tamper.arm(&Tamper::SymlinkOutbox);
    let refs_before = scene.remote_refs();
    let id = scene.serve.create_task();
    let mut guard = scene.start("");

    let reason = scene.wait_parked(&mut guard, id, |_| {});
    scene.assert_refused(id, &reason, "unsafe-file", &refs_before);
    assert!(reason.starts_with("unsafe-file"), "{reason}");
    // Exactly the cap's worth of worker runs, each refused, and no run after
    // the park.
    assert_eq!(scene.serve.worker_runs().len() as i64, CAP);
    std::thread::sleep(Duration::from_secs(3));
    scene.serve.check_alive(&mut guard);
    assert_eq!(scene.serve.worker_runs().len() as i64, CAP);
    assert_eq!(scene.tamper.applied().len() as i64, CAP);
    assert_eq!(scene.serve.task(id).status, "failed");
    drop(guard);
}

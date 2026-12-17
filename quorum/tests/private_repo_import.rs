//! End-to-end `PrivateRepo::import_bundle` (sandboxed-workspace technical
//! spec, "Import and verify", "Bundle verification rules" 4–16, and
//! "Promotion"; implementation plan §8 test cases).
//!
//! Every rejection asserts the five plan §8 properties through
//! [`Fixture::assert_rejected`]: the exact rule code, no
//! `refs/quorum/tasks/*` ref moved, no quarantine directory left, the private
//! repository's object set (`cat-file --batch-all-objects --batch-check`) and
//! pack directory unchanged, and the staged copy deleted.
//!
//! The daemon's git binary is a wrapper script that appends each argv to a
//! call log (so a test can assert git was not spawned) and, when the control
//! file says `enospc`, fails `index-pack` with git's `ENOSPC` die; otherwise
//! it execs real git.

#[path = "support/hostile_git.rs"]
mod hostile_git;

use hostile_git::*;
use quorum_core::bundle::{parse_header, Rejection, RuleCode};
use quorum_core::git::{HardenedGit, ObjectFormat, WorkspaceMode};
use quorum_core::pack::{prescan, PrescanLimits};
use quorum_core::private_repo::import::FailPoint;
use quorum_core::private_repo::quarantine::QUARANTINE_ROOT;
use quorum_core::private_repo::{
    task_head_ref, Expectation, ImportLimits, ImportOutcome, PrivateRepo, VerifyPaths,
};
use std::cell::Cell;
use std::collections::BTreeSet;
use std::ffi::OsString;
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::path::{Path, PathBuf};
use tempfile::TempDir;

const BRANCH: &str = "quorum/task-595";
const TASK: i64 = 595;
const FORMATS: [ObjectFormat; 2] = [ObjectFormat::Sha1, ObjectFormat::Sha256];

struct Fixture {
    root: TempDir,
    format: ObjectFormat,
    hardened: HardenedGit,
    repo: PrivateRepo,
    scene: BundleScene,
    tripwire: Tripwire,
    runs: Cell<u32>,
}

/// What a rejection must leave untouched.
#[derive(Debug, PartialEq, Eq)]
struct Snapshot {
    objects: String,
    task_refs: String,
    packs: Vec<String>,
}

impl Fixture {
    fn new(format: ObjectFormat) -> Self {
        Self::build(format, false)
    }

    /// A private repository seeded with the scene's `start` (this task's
    /// base) and `foreign` (another task's unpublished head). With `planted`,
    /// the daemon's environment carries `plant_parent_env` and its `HOME`
    /// holds `plant_operator`'s global configuration.
    fn build(format: ObjectFormat, planted: bool) -> Self {
        let root = tempfile::tempdir().unwrap();
        let state = root.path().join("state");
        let home = root.path().join("home");
        let log = root.path().join("log");
        for dir in [&state, &home, &log, &state.join("imports")] {
            std::fs::create_dir_all(dir).unwrap();
        }
        let tripwire = Tripwire::new(root.path());
        let scene = bundle_scene(root.path(), format, BRANCH);
        let wrapper = root.path().join("bin/git");
        write_executable(
            &wrapper,
            &format!(
                "#!/bin/sh\n\
                 printf '%s\\n' \"$*\" >> '{log}/calls'\n\
                 if [ \"$(/bin/cat '{ctrl}' 2>/dev/null)\" = enospc ]; then\n\
                 \x20 for arg in \"$@\"; do\n\
                 \x20   if [ \"$arg\" = index-pack ]; then\n\
                 \x20     echo 'fatal: unable to write file: No space left on device' >&2; exit 128\n\
                 \x20   fi\n\
                 \x20 done\n\
                 fi\n\
                 exec '{real}' \"$@\"\n",
                log = log.display(),
                ctrl = root.path().join("mode").display(),
                real = real_git().display(),
            ),
        );
        let path = std::env::join_paths([
            real_git().parent().unwrap().to_path_buf(),
            PathBuf::from("/usr/bin"),
            PathBuf::from("/bin"),
        ])
        .unwrap();
        let mut env: Vec<(OsString, OsString)> =
            vec![("PATH".into(), path), ("HOME".into(), home.clone().into())];
        if planted {
            plant_operator(&home, &tripwire, &file_url(&scene.dir), &["insteadOf"]);
            env.extend(
                plant_parent_env(root.path(), &tripwire)
                    .into_iter()
                    .map(|(key, value)| (key.into(), value)),
            );
        }
        let hardened =
            HardenedGit::startup_with_env(&wrapper, &state, WorkspaceMode::Clone, env).unwrap();
        let repo = PrivateRepo::create(&hardened, state.join("repository.git"), format).unwrap();
        let fx = Fixture {
            root,
            format,
            hardened,
            repo,
            scene,
            tripwire,
            runs: Cell::new(0),
        };
        fx.seed(&fx.scene.start, &format!("refs/quorum/tasks/{TASK}/base"));
        fx.seed(&fx.scene.foreign, "refs/quorum/tasks/2/head");
        fx
    }

    fn path(&self) -> &Path {
        self.root.path()
    }

    /// Fetch scene commit `sha` into the private repository as `refname`.
    fn seed(&self, sha: &str, refname: &str) {
        git(&self.scene.dir, &["update-ref", "refs/seed/tmp", sha]);
        self.repo_git(&[
            "fetch",
            "-q",
            self.scene.dir.to_str().unwrap(),
            &format!("+refs/seed/tmp:{refname}"),
        ]);
    }

    /// A fixture git command on the private repository.
    fn repo_git(&self, args: &[&str]) -> String {
        let mut full = vec!["--git-dir", self.repo.path().to_str().unwrap()];
        full.extend_from_slice(args);
        git(self.path(), &full)
    }

    /// Whether the private repository holds `oid`.
    fn has_object(&self, oid: &str) -> bool {
        fixture_git(self.path())
            .args(["--git-dir", self.repo.path().to_str().unwrap()])
            .args(["cat-file", "-e", oid])
            .status()
            .unwrap()
            .success()
    }

    fn head(&self) -> Option<String> {
        let out = self.repo_git(&[
            "for-each-ref",
            "--format=%(objectname)",
            &task_head_ref(TASK),
        ]);
        (!out.is_empty()).then_some(out)
    }

    fn snapshot(&self) -> Snapshot {
        let mut packs: Vec<String> = std::fs::read_dir(self.repo.path().join("objects/pack"))
            .unwrap()
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .collect();
        packs.sort();
        Snapshot {
            objects: self.repo_git(&["cat-file", "--batch-all-objects", "--batch-check"]),
            task_refs: self.repo_git(&["for-each-ref", "refs/quorum/tasks/"]),
            packs,
        }
    }

    fn object_ids(&self) -> BTreeSet<String> {
        self.snapshot()
            .objects
            .lines()
            .map(|line| line.split(' ').next().unwrap().to_string())
            .collect()
    }

    fn quarantines(&self) -> Vec<String> {
        match std::fs::read_dir(self.repo.path().join(QUARANTINE_ROOT)) {
            Ok(entries) => entries
                .map(|entry| entry.unwrap().file_name().into_string().unwrap())
                .collect(),
            Err(_) => Vec::new(),
        }
    }

    /// Lines the git wrapper has logged so far.
    fn git_calls(&self) -> usize {
        std::fs::read_to_string(self.path().join("log/calls"))
            .map(|text| text.lines().count())
            .unwrap_or(0)
    }

    fn set_mode(&self, mode: &str) {
        std::fs::write(self.path().join("mode"), mode).unwrap();
    }

    fn expect(&self, starts: &[&str], exclude: &[&str]) -> Expectation {
        let run = self.runs.get() + 1;
        self.runs.set(run);
        Expectation {
            task_id: TASK,
            run_id: format!("run-{run}"),
            branch: BRANCH.to_string(),
            starts: starts.iter().map(|s| s.to_string()).collect(),
            exclude: exclude.iter().map(|s| s.to_string()).collect(),
            limits: ImportLimits::default(),
        }
    }

    /// A first-run expectation: start and exclude are the seeded base.
    fn first_run(&self) -> Expectation {
        self.expect(&[&self.scene.start], &[&self.scene.start])
    }

    /// Copy `bundle` to the daemon's staged-copy name for `expectation`.
    fn stage(&self, bundle: &Path, expectation: &Expectation) -> PathBuf {
        let staged = self
            .path()
            .join("state/imports")
            .join(format!("{}.bundle", expectation.run_id));
        std::fs::copy(bundle, &staged).unwrap();
        staged
    }

    /// Import `bundle` and assert every plan §8 rejection property.
    fn assert_rejected(
        &self,
        bundle: &Path,
        expectation: Expectation,
        code: RuleCode,
    ) -> Rejection {
        let staged = self.stage(bundle, &expectation);
        let before = self.snapshot();
        let outcome = self.repo.import_bundle(&staged, &expectation).unwrap();
        let ImportOutcome::Rejected(rejection) = outcome else {
            panic!("{}: expected {code}, got {outcome:?}", bundle.display());
        };
        assert_eq!(rejection.code, code, "{}: {rejection}", bundle.display());
        let after = self.snapshot();
        assert_eq!(after.task_refs, before.task_refs, "a task ref moved");
        assert_eq!(after.objects, before.objects, "the object set changed");
        assert_eq!(after.packs, before.packs, "objects/pack changed");
        assert!(self.quarantines().is_empty(), "{:?}", self.quarantines());
        assert!(!staged.exists(), "the staged copy must be deleted");
        rejection
    }

    /// Import `bundle` and assert it promoted `tip`.
    fn assert_imported(&self, bundle: &Path, expectation: Expectation, tip: &str) {
        let staged = self.stage(bundle, &expectation);
        let outcome = self.repo.import_bundle(&staged, &expectation).unwrap();
        assert_eq!(
            outcome,
            ImportOutcome::Imported {
                tip: tip.to_string()
            }
        );
        assert_eq!(self.head().as_deref(), Some(tip));
        assert!(self.quarantines().is_empty(), "{:?}", self.quarantines());
        assert!(!staged.exists(), "the staged copy must be deleted");
    }

    /// A daemon restart: a fresh handle on the private repository after
    /// startup verification (which removes leftover quarantines).
    fn restart(&self) -> PrivateRepo {
        let paths = VerifyPaths {
            repo_dir: self.path().join("checkout"),
            worktree_base: self.path().join("worktrees"),
            log_dir: self.path().join("log"),
            staging_dir: self.path().join("worktrees/.staging"),
        };
        for dir in [&paths.repo_dir, &paths.staging_dir] {
            std::fs::create_dir_all(dir).unwrap();
        }
        let repo = PrivateRepo::open(&self.hardened, self.repo.path(), self.format);
        repo.verify(&paths).unwrap();
        repo
    }

    /// Each `objects/pack` entry's inode: a rename onto a name gives it a new
    /// inode, so an unchanged map proves no file was promoted again.
    fn pack_inodes(&self) -> Vec<(String, u64)> {
        self.snapshot()
            .packs
            .into_iter()
            .map(|name| {
                let path = self.repo.path().join("objects/pack").join(&name);
                let ino = std::fs::symlink_metadata(path).unwrap().ino();
                (name, ino)
            })
            .collect()
    }

    /// Every `.idx` in `objects/pack` has its `.pack`, and `fsck` is clean.
    fn assert_consistent(&self) {
        let packs = self.snapshot().packs;
        for idx in packs.iter().filter_map(|name| name.strip_suffix(".idx")) {
            assert!(
                packs.contains(&format!("{idx}.pack")),
                "{idx}.idx without its pack: {packs:?}"
            );
        }
        self.repo_git(&["fsck", "--strict", "--no-dangling"]);
    }

    /// A thin delivery on a seeded base, as the export command writes it:
    /// `(base, tip, bundle)`.
    fn thin_delivery(&self) -> (String, String, PathBuf) {
        let text: String = (0..500)
            .map(|i| format!("line {i} of the base\n"))
            .collect();
        let (base, _, _) = self.commit(
            &[&self.scene.start],
            &[("file.txt", text.as_bytes())],
            "base",
        );
        self.seed(&base, &format!("refs/quorum/tasks/{TASK}/base"));
        let changed = text + "one more line\n";
        let (tip, _, _) = self.commit(&[&base], &[("file.txt", changed.as_bytes())], "tip");
        let file = self.export("thin", &tip, &[&base]);
        (base, tip, file)
    }

    fn start_tree(&self) -> String {
        git(
            &self.scene.dir,
            &["rev-parse", &format!("{}^{{tree}}", self.scene.start)],
        )
    }

    /// A commit with `parents` whose tree is `README.md` plus `files`
    /// (`(name, content)`). Returns `(commit, tree, blobs)`.
    fn commit(
        &self,
        parents: &[&str],
        files: &[(&str, &[u8])],
        message: &str,
    ) -> (String, String, Vec<String>) {
        let blobs: Vec<String> = files
            .iter()
            .map(|(_, data)| self.scene.blob(data))
            .collect();
        let mut entries = vec![("README.md", self.scene.start_blob.as_str())];
        entries.extend(
            files
                .iter()
                .zip(&blobs)
                .map(|((name, _), oid)| (*name, oid.as_str())),
        );
        let tree = self.scene.tree(&entries);
        (self.scene.commit(&tree, parents, message), tree, blobs)
    }

    fn lead(&self) -> Vec<String> {
        match self.format {
            ObjectFormat::Sha1 => vec!["# v2 git bundle".into()],
            ObjectFormat::Sha256 => vec!["# v3 git bundle".into(), "@object-format=sha256".into()],
        }
    }

    /// A task bundle carrying exactly `objects`.
    fn bundle(&self, name: &str, prerequisites: &[&str], tip: &str, objects: &[&str]) -> PathBuf {
        let pack = self.scene.pack_objects(objects);
        self.scene
            .write_bundle(
                name,
                &self.lead(),
                prerequisites,
                &[(tip, &format!("refs/heads/{BRANCH}"))],
                &pack,
            )
            .path
    }

    /// A one-commit delivery on `start`: `(tip, bundle)`.
    fn feature(&self, name: &str, prerequisites: &[&str]) -> (String, PathBuf) {
        let (commit, tree, blobs) = self.commit(
            &[&self.scene.start],
            &[(&format!("{name}.txt"), b"feature\n")],
            name,
        );
        let bundle = self.bundle(name, prerequisites, &commit, &[&commit, &tree, &blobs[0]]);
        (commit, bundle)
    }

    /// The fixed export command from the scene repository: `refs/heads/<task
    /// branch>` at `tip`, excluding `exclude`.
    fn export(&self, name: &str, tip: &str, exclude: &[&str]) -> PathBuf {
        git(
            &self.scene.dir,
            &["update-ref", &format!("refs/heads/{BRANCH}"), tip],
        );
        let file = self.scene.out.join(format!("{name}.bundle"));
        let mut args = vec![
            "-c".to_string(),
            "gc.auto=0".into(),
            "bundle".into(),
            "create".into(),
            "-q".into(),
            "--version=3".into(),
            file.to_str().unwrap().into(),
            format!("refs/heads/{BRANCH}"),
            "--not".into(),
        ];
        args.extend(exclude.iter().map(|s| s.to_string()));
        let args: Vec<&str> = args.iter().map(String::as_str).collect();
        git(&self.scene.dir, &args);
        file
    }
}

#[test]
fn foreign_objects_and_delta_bases_are_rejected() {
    for format in FORMATS {
        let fx = Fixture::new(format);

        let bundle = fx.scene.foreign_blob();
        let rejection = fx.assert_rejected(&bundle.path, fx.first_run(), RuleCode::ForeignObject);
        assert!(
            rejection.detail.contains(&fx.scene.foreign_blob),
            "{rejection}"
        );
        // Not readable through any new ref: no task ref moved (asserted
        // above) and the stealing commit never reached the repository.
        assert!(!fx.has_object(&bundle.tip));
        assert_eq!(fx.head(), None);

        let bundle = fx.scene.foreign_merge_parent();
        fx.assert_rejected(&bundle.path, fx.first_run(), RuleCode::ForeignObject);
        assert!(!fx.has_object(&bundle.tip));

        let bundle = fx.scene.foreign_ref_delta();
        let rejection =
            fx.assert_rejected(&bundle.path, fx.first_run(), RuleCode::ForeignDeltaBase);
        assert!(
            rejection.detail.contains(&fx.scene.foreign_blob),
            "{rejection}"
        );
        assert!(!fx.has_object(&fx.scene.foreign_delta_target()));
        fx.tripwire.assert_empty();
    }
}

#[test]
fn legitimate_thin_bundle_imports_and_promotes_in_order() {
    for format in FORMATS {
        let fx = Fixture::new(format);
        let text: String = (0..500)
            .map(|i| format!("line {i} of the base\n"))
            .collect();
        let (base, _, base_blobs) =
            fx.commit(&[&fx.scene.start], &[("file.txt", text.as_bytes())], "base");
        fx.seed(&base, &format!("refs/quorum/tasks/{TASK}/base"));
        let changed = text.clone() + "one more line\n";
        let (tip, tip_tree, tip_blobs) =
            fx.commit(&[&base], &[("file.txt", changed.as_bytes())], "tip");
        let file = fx.export("thin", &tip, &[&base]);

        // The export is thin: its pack deltas against the seeded base blob.
        let bytes = std::fs::read(&file).unwrap();
        let header = parse_header(&mut &bytes[..], format, BRANCH).unwrap();
        let report = prescan(
            &mut &bytes[header.pack_offset as usize..],
            format,
            &PrescanLimits::default(),
        )
        .unwrap();
        assert_eq!(report.ref_delta_bases, vec![base_blobs[0].clone()]);

        let before = fx.snapshot();
        let objects_before = fx.object_ids();
        fx.assert_imported(&file, fx.expect(&[&base], &[&base]), &tip);

        // Exactly the received objects are new; the appended base was
        // already present and is not counted as received.
        let added: BTreeSet<String> = fx
            .object_ids()
            .difference(&objects_before)
            .cloned()
            .collect();
        let expected: BTreeSet<String> = [&tip, &tip_tree, &tip_blobs[0]]
            .into_iter()
            .cloned()
            .collect();
        assert_eq!(added, expected, "{format:?}");

        // Promotion: one new pack with its index (and reverse index when git
        // wrote one) under the same name, nothing else.
        let after = fx.snapshot();
        let new: Vec<&String> = after
            .packs
            .iter()
            .filter(|name| !before.packs.contains(name))
            .collect();
        let stem = new
            .iter()
            .find_map(|name| name.strip_suffix(".pack"))
            .expect("a promoted .pack");
        let mut want = vec![format!("{stem}.idx"), format!("{stem}.pack")];
        if new.len() == 3 {
            want.push(format!("{stem}.rev"));
        }
        assert_eq!(new, want.iter().collect::<Vec<_>>(), "{format:?}");
        assert_eq!(
            fx.repo_git(&[
                "cat-file",
                "-p",
                &format!("{}:file.txt", task_head_ref(TASK))
            ]),
            changed.trim_end()
        );
        fx.repo_git(&["fsck", "--strict", "--no-dangling"]);

        // A rework run moves the head from the imported tip (expected-old
        // is the existing ref, not the null id).
        let next_text = changed + "rework\n";
        let (next, _, _) = fx.commit(&[&tip], &[("file.txt", next_text.as_bytes())], "rework");
        let file = fx.export("rework", &next, &[&tip, &base]);
        fx.assert_imported(&file, fx.expect(&[&tip], &[&tip, &base]), &next);
        fx.tripwire.assert_empty();
    }
}

#[test]
fn a_large_import_rejected_late_leaves_none_of_its_objects() {
    let fx = Fixture::new(ObjectFormat::Sha1);
    let mut tip = fx.scene.start.clone();
    let mut objects = Vec::new();
    for i in 0..40 {
        let content = format!("commit {i}\n");
        let (commit, tree, blobs) =
            fx.commit(&[&tip], &[("chain.txt", content.as_bytes())], &content);
        objects.extend([commit.clone(), tree, blobs[0].clone()]);
        tip = commit;
    }
    assert!(objects.len() > 100);
    let refs: Vec<&str> = objects.iter().map(String::as_str).collect();
    let bundle = fx.bundle("chain", &[&fx.scene.start], &tip, &refs);
    let mut expectation = fx.first_run();
    expectation.limits.max_commits = 3;
    fx.assert_rejected(&bundle, expectation, RuleCode::TooManyCommits);
    for oid in &objects {
        assert!(!fx.has_object(oid), "{oid} reached the private repository");
    }

    // max_commits + 1 is the boundary: the same chain at its exact count passes.
    let mut expectation = fx.first_run();
    expectation.limits.max_commits = 39;
    fx.assert_rejected(&bundle, expectation, RuleCode::TooManyCommits);
    let mut expectation = fx.first_run();
    expectation.limits.max_commits = 40;
    fx.assert_imported(&bundle, expectation, &tip);
}

#[test]
fn delta_bomb_and_zlib_overrun_are_refused_before_git_runs() {
    let fx = Fixture::new(ObjectFormat::Sha1);
    let calls = fx.git_calls();
    let bundle = fx.scene.delta_bomb();
    fx.assert_rejected(&bundle.path, fx.first_run(), RuleCode::OversizedObject);
    // assert_rejected's snapshots use fixture git, not the daemon's wrapper.
    assert_eq!(fx.git_calls(), calls, "the daemon spawned git");

    let bundle = fx.scene.zlib_overrun();
    fx.assert_rejected(&bundle.path, fx.first_run(), RuleCode::MalformedPack);
    assert_eq!(fx.git_calls(), calls, "the daemon spawned git");
}

#[cfg(target_os = "linux")]
#[test]
fn index_pack_over_a_lowered_rlimit_as_is_resource() {
    let fx = Fixture::new(ObjectFormat::Sha1);
    // A 15 MB blob (under core.bigFileThreshold) that index-pack inflates in
    // memory; the pack is a few KiB and passes the pre-scan.
    let data = vec![b'a'; 15_000_000];
    let (commit, tree, blobs) = fx.commit(&[&fx.scene.start], &[("big.bin", &data)], "big");
    let bundle = fx.bundle(
        "rlimit-as",
        &[&fx.scene.start],
        &commit,
        &[&commit, &tree, &blobs[0]],
    );
    let mut expectation = fx.first_run();
    expectation.limits.rlimits.address_space = 20 << 20;
    let rejection = fx.assert_rejected(&bundle, expectation, RuleCode::Resource);
    assert!(rejection.detail.contains("Out of memory"), "{rejection}");

    // The same bundle imports under the default limits.
    fx.assert_imported(&bundle, fx.first_run(), &commit);
}

#[test]
fn enospc_and_spawn_failure_are_infrastructure_and_keep_the_staged_copy() {
    let fx = Fixture::new(ObjectFormat::Sha1);
    let (tip, bundle) = fx.feature("feature", &[&fx.scene.start]);
    let expectation = fx.first_run();
    let staged = fx.stage(&bundle, &expectation);
    let before = fx.snapshot();

    fx.set_mode("enospc");
    let outcome = fx.repo.import_bundle(&staged, &expectation).unwrap();
    let ImportOutcome::Infrastructure { detail } = &outcome else {
        panic!("expected infrastructure, got {outcome:?}");
    };
    assert!(detail.contains("No space left on device"), "{detail}");
    assert_eq!(outcome.rule_code(), None);
    assert!(
        staged.exists(),
        "an infrastructure failure keeps the staged copy"
    );
    assert_eq!(fx.snapshot(), before);
    assert!(fx.quarantines().is_empty());

    let wrapper = fx.path().join("bin/git");
    fx.set_mode("");
    std::fs::set_permissions(&wrapper, std::fs::Permissions::from_mode(0o644)).unwrap();
    let outcome = fx.repo.import_bundle(&staged, &expectation).unwrap();
    assert!(
        matches!(&outcome, ImportOutcome::Infrastructure { detail } if detail.contains("spawn")),
        "{outcome:?}"
    );
    assert!(staged.exists());
    assert_eq!(fx.snapshot(), before);
    assert!(fx.quarantines().is_empty());

    // The kept copy imports on retry.
    std::fs::set_permissions(&wrapper, std::fs::Permissions::from_mode(0o755)).unwrap();
    let outcome = fx.repo.import_bundle(&staged, &expectation).unwrap();
    assert_eq!(outcome, ImportOutcome::Imported { tip: tip.clone() });
    assert_eq!(fx.head(), Some(tip));
    assert!(!staged.exists());
}

#[test]
fn any_ref_but_the_task_branch_is_unexpected_refs() {
    let fx = Fixture::new(ObjectFormat::Sha1);
    let (feature, _) = fx.feature("feature", &[&fx.scene.start]);
    let scene = &fx.scene.dir;
    git(scene, &["update-ref", "refs/heads/main", &fx.scene.start]);
    git(
        scene,
        &["update-ref", &format!("refs/heads/{BRANCH}"), &feature],
    );
    git(scene, &["update-ref", "refs/heads/other", &feature]);

    let all = fx.scene.out.join("all.bundle");
    git(
        scene,
        &["bundle", "create", "-q", all.to_str().unwrap(), "--all"],
    );
    fx.assert_rejected(&all, fx.first_run(), RuleCode::UnexpectedRefs);

    let other = fx.scene.out.join("other.bundle");
    git(
        scene,
        &[
            "bundle",
            "create",
            "-q",
            other.to_str().unwrap(),
            "refs/heads/other",
            "--not",
            &fx.scene.start,
        ],
    );
    fx.assert_rejected(&other, fx.first_run(), RuleCode::UnexpectedRefs);

    for bundle in [fx.scene.tag(), fx.scene.head_ref(), fx.scene.extra_refs()] {
        fx.assert_rejected(&bundle.path, fx.first_run(), RuleCode::UnexpectedRefs);
    }
}

#[test]
fn prerequisite_rules() {
    let fx = Fixture::new(ObjectFormat::Sha1);
    fx.assert_rejected(
        &fx.scene.no_prerequisite().path,
        fx.first_run(),
        RuleCode::NoPrerequisite,
    );

    // Present in the private repository (another task's head) but unseeded,
    // and absent: one code and byte-identical text.
    let present = fx.assert_rejected(
        &fx.scene.unseeded_prerequisite(&fx.scene.foreign).path,
        fx.first_run(),
        RuleCode::BadPrerequisite,
    );
    let absent = fx.assert_rejected(
        &fx.feature("absent", &[&fx.scene.stray]).1,
        fx.first_run(),
        RuleCode::BadPrerequisite,
    );
    assert_eq!(present.to_string(), absent.to_string());
    assert!(!present.detail.contains(&fx.scene.foreign));
    assert!(!absent.detail.contains(&fx.scene.stray));

    let (tip, tree, blobs) = fx.commit(&[&fx.scene.start], &[("many.txt", b"many\n")], "many");
    let pack = fx.scene.pack_objects(&[&tip, &tree, &blobs[0]]);
    let fakes: Vec<String> = (1..=65).map(|i| format!("{i:040x}")).collect();
    let mut prerequisites: Vec<&str> = vec![&fx.scene.start];
    prerequisites.extend(fakes.iter().map(String::as_str).take(64));
    assert_eq!(prerequisites.len(), 65);
    let bundle = fx.scene.write_bundle(
        "too-many-prerequisites",
        &fx.lead(),
        &prerequisites,
        &[(&tip, &format!("refs/heads/{BRANCH}"))],
        &pack,
    );
    fx.assert_rejected(&bundle.path, fx.first_run(), RuleCode::MalformedHeader);
}

#[test]
fn history_rules() {
    let fx = Fixture::new(ObjectFormat::Sha1);
    let start = fx.scene.start.clone();

    // An unrelated root merged in.
    let blob = fx.scene.blob(b"unrelated\n");
    let tree = fx.scene.tree(&[("unrelated.txt", &blob)]);
    let root = fx.scene.commit(&tree, &[], "unrelated root");
    let merge = fx
        .scene
        .commit(&fx.start_tree(), &[&start, &root], "merge root");
    let bundle = fx.bundle(
        "new-root",
        &[&start],
        &merge,
        &[&merge, &root, &tree, &blob],
    );
    fx.assert_rejected(&bundle, fx.first_run(), RuleCode::NewRoot);

    // Rewritten history on rework.
    let (head, head_tree, head_blobs) = fx.commit(&[&start], &[("work.txt", b"v1\n")], "work");
    let first = fx.bundle(
        "work",
        &[&start],
        &head,
        &[&head, &head_tree, &head_blobs[0]],
    );
    fx.assert_imported(&first, fx.first_run(), &head);
    let (rewritten, tree, blobs) = fx.commit(&[&start], &[("work.txt", b"v2\n")], "rewritten");
    let bundle = fx.bundle(
        "rewritten",
        &[&start],
        &rewritten,
        &[&rewritten, &tree, &blobs[0]],
    );
    fx.assert_rejected(
        &bundle,
        fx.expect(&[&head], &[&head, &start]),
        RuleCode::UnrelatedHistory,
    );

    // A conflicting-variant delivery that drops <theirs>.
    let (theirs, _, _) = fx.commit(&[&start], &[("theirs.txt", b"theirs\n")], "theirs");
    fx.seed(&theirs, "refs/quorum/upstream");
    let (dropped, tree, blobs) = fx.commit(
        &[&head],
        &[("work.txt", b"v1\n"), ("resolved.txt", b"resolved\n")],
        "drop theirs",
    );
    let bundle = fx.bundle("dropped", &[&head], &dropped, &[&dropped, &tree, &blobs[1]]);
    fx.assert_rejected(
        &bundle,
        fx.expect(&[&head, &theirs], &[&head, &theirs, &start]),
        RuleCode::MergeNotCompleted,
    );

    // A tip equal to the start.
    let bundle = fx.bundle("equal", &[&head], &head, &[]);
    fx.assert_rejected(
        &bundle,
        fx.expect(&[&head], &[&head, &start]),
        RuleCode::NoNewCommits,
    );
    assert_eq!(fx.head(), Some(head));
}

#[test]
fn size_rules() {
    let fx = Fixture::new(ObjectFormat::Sha1);
    let (_, bundle) = fx.feature("sized", &[&fx.scene.start]);
    let size = std::fs::metadata(&bundle).unwrap().len();
    let calls = fx.git_calls();
    let mut expectation = fx.first_run();
    expectation.limits.max_bundle_bytes = size - 1;
    fx.assert_rejected(&bundle, expectation, RuleCode::OversizedBundle);
    assert_eq!(fx.git_calls(), calls, "the daemon spawned git");

    // A real, highly compressible 200 MiB blob packed by git: a small pack
    // whose entry declares 200 MiB.
    let big = fx.path().join("big.bin");
    std::fs::File::create(&big)
        .unwrap()
        .set_len(200 << 20)
        .unwrap();
    let blob = git(&fx.scene.dir, &["hash-object", "-w", big.to_str().unwrap()]);
    std::fs::remove_file(&big).unwrap();
    let tree = fx
        .scene
        .tree(&[("README.md", &fx.scene.start_blob), ("big.bin", &blob)]);
    let commit = fx.scene.commit(&tree, &[&fx.scene.start], "big");
    let bundle = fx.bundle(
        "200mib",
        &[&fx.scene.start],
        &commit,
        &[&commit, &tree, &blob],
    );
    assert!(std::fs::metadata(&bundle).unwrap().len() < 1 << 20);
    fx.assert_rejected(&bundle, fx.first_run(), RuleCode::OversizedObject);
    assert_eq!(fx.git_calls(), calls, "the daemon spawned git");
}

#[test]
fn header_rules() {
    let fx = Fixture::new(ObjectFormat::Sha1);
    let (tip, tree, blobs) = fx.commit(&[&fx.scene.start], &[("h.txt", b"h\n")], "header");
    let pack = fx.scene.pack_objects(&[&tip, &tree, &blobs[0]]);
    let branch_ref = format!("refs/heads/{BRANCH}");
    let start = fx.scene.start.as_str();
    let write = |name: &str, lead: &[&str], prerequisites: &[&str], refs: &[(&str, &str)]| {
        let lead: Vec<String> = lead.iter().map(|s| s.to_string()).collect();
        fx.scene
            .write_bundle(name, &lead, prerequisites, refs, &pack)
            .path
    };
    let long_name = format!("refs/heads/{}", "x".repeat(70 * 1024));
    let nul_ref = format!("{branch_ref}\0evil");
    let bad_hex = "g".repeat(40);
    let malformed = [
        write("v1", &["# v1 git bundle"], &[start], &[(&tip, &branch_ref)]),
        write("v4", &["# v4 git bundle"], &[start], &[(&tip, &branch_ref)]),
        write(
            "oversized",
            &["# v2 git bundle"],
            &[start],
            &[(&tip, &long_name)],
        ),
        write(
            "nul-ref",
            &["# v2 git bundle"],
            &[start],
            &[(&tip, &nul_ref)],
        ),
        write(
            "bad-hex",
            &["# v2 git bundle"],
            &[&bad_hex],
            &[(&tip, &branch_ref)],
        ),
        write(
            "bad-hex-ref",
            &["# v2 git bundle"],
            &[start],
            &[(&bad_hex, &branch_ref)],
        ),
    ];
    for bundle in malformed {
        fx.assert_rejected(&bundle, fx.first_run(), RuleCode::MalformedHeader);
    }
    for bundle in [fx.scene.v3_filter(), fx.scene.format_mismatch()] {
        fx.assert_rejected(&bundle.path, fx.first_run(), RuleCode::UnsupportedBundle);
    }

    // v2 in a SHA-256 repository.
    let fx = Fixture::new(ObjectFormat::Sha256);
    let (tip, tree, blobs) = fx.commit(&[&fx.scene.start], &[("h.txt", b"h\n")], "header");
    let pack = fx.scene.pack_objects(&[&tip, &tree, &blobs[0]]);
    let bundle = fx.scene.write_bundle(
        "v2-sha256",
        &["# v2 git bundle".to_string()],
        &[&fx.scene.start],
        &[(&tip, &format!("refs/heads/{BRANCH}"))],
        &pack,
    );
    fx.assert_rejected(&bundle.path, fx.first_run(), RuleCode::UnsupportedBundle);
}

#[test]
fn strict_fsck_failures_are_fsck_failed() {
    let fx = Fixture::new(ObjectFormat::Sha1);
    let start = fx.scene.start.clone();

    let gitmodules = fx
        .scene
        .blob(b"[submodule \"x\"]\n\tpath = x\n\turl = -evil\n");
    let tree = fx.scene.tree(&[
        ("README.md", &fx.scene.start_blob),
        (".gitmodules", &gitmodules),
    ]);
    let commit = fx.scene.commit(&tree, &[&start], "dash url");
    let bundle = fx.bundle(
        "dash-url",
        &[&start],
        &commit,
        &[&commit, &tree, &gitmodules],
    );
    let rejection = fx.assert_rejected(&bundle, fx.first_run(), RuleCode::FsckFailed);
    assert!(rejection.detail.contains("gitmodulesUrl"), "{rejection}");

    let blob = fx.scene.blob(b"[core]\n");
    let tree = fx
        .scene
        .tree(&[("README.md", &fx.scene.start_blob), (".git", &blob)]);
    let commit = fx.scene.commit(&tree, &[&start], "dot git");
    let bundle = fx.bundle("dot-git", &[&start], &commit, &[&commit, &tree, &blob]);
    let rejection = fx.assert_rejected(&bundle, fx.first_run(), RuleCode::FsckFailed);
    assert!(rejection.detail.contains("hasDotgit"), "{rejection}");
}

#[test]
fn planted_operator_config_and_parent_env_do_not_fire_during_import() {
    let fx = Fixture::build(ObjectFormat::Sha1, true);
    let (tip, bundle) = fx.feature("planted", &[&fx.scene.start]);
    fx.assert_imported(&bundle, fx.first_run(), &tip);
    let bundle = fx.scene.foreign_blob();
    fx.assert_rejected(&bundle.path, fx.first_run(), RuleCode::ForeignObject);
    fx.tripwire.assert_empty();
}

/// The `objects/pack` entries in `after` but not in `before`.
fn new_packs(before: &Snapshot, after: &Snapshot) -> Vec<String> {
    after
        .packs
        .iter()
        .filter(|name| !before.packs.contains(name))
        .cloned()
        .collect()
}

#[test]
fn replaying_a_staged_copy_promotes_once() {
    for format in FORMATS {
        let fx = Fixture::new(format);
        let (base, tip, file) = fx.thin_delivery();
        let expectation = fx.expect(&[&base], &[&base]);
        let before = fx.snapshot();
        fx.assert_imported(&file, expectation.clone(), &tip);
        let imported = fx.snapshot();
        let inodes = fx.pack_inodes();
        let promoted = new_packs(&before, &imported);
        assert_eq!(
            promoted
                .iter()
                .filter(|name| name.ends_with(".pack"))
                .count(),
            1,
            "{promoted:?}"
        );

        // The same staged copy again (a crash after update-ref and before
        // the staged copy's deletion): no second promotion, no ref move.
        fx.assert_imported(&file, expectation.clone(), &tip);
        assert_eq!(fx.snapshot(), imported, "{format:?}");
        assert_eq!(fx.pack_inodes(), inodes, "a second promotion");

        // A crash after the .idx rename and before update-ref: the pack is
        // already promoted, so a replay only moves the ref from the null id.
        fx.repo_git(&["update-ref", "-d", &task_head_ref(TASK)]);
        fx.assert_imported(&file, expectation, &tip);
        assert_eq!(fx.snapshot(), imported, "{format:?}");
        assert_eq!(fx.pack_inodes(), inodes, "a second promotion");
        fx.assert_consistent();
        fx.tripwire.assert_empty();
    }
}

#[test]
fn a_crash_between_the_pack_and_idx_renames_recovers_and_reimports_idempotently() {
    for format in FORMATS {
        let fx = Fixture::new(format);
        let (base, tip, file) = fx.thin_delivery();
        let expectation = fx.expect(&[&base], &[&base]);
        let staged = fx.stage(&file, &expectation);
        let before = fx.snapshot();

        let outcome = fx
            .repo
            .import_bundle_with_fail_point(&staged, &expectation, Some(FailPoint::CrashBeforeIdx))
            .unwrap();
        assert!(
            matches!(&outcome, ImportOutcome::Infrastructure { detail } if detail.contains("fail point")),
            "{outcome:?}"
        );
        // The crash left the .pack (and .rev) promoted without the .idx, the
        // quarantine, and the staged copy; no ref moved.
        let crashed = fx.snapshot();
        let partial = new_packs(&before, &crashed);
        assert!(
            partial.iter().any(|name| name.ends_with(".pack")),
            "{partial:?}"
        );
        assert!(
            !partial.iter().any(|name| name.ends_with(".idx")),
            "{partial:?}"
        );
        assert_eq!(
            crashed.objects, before.objects,
            "an orphaned pack is invisible"
        );
        assert_eq!(crashed.task_refs, before.task_refs);
        assert_eq!(fx.quarantines(), std::slice::from_ref(&expectation.run_id));
        assert!(staged.exists());

        // Restart: startup verification removes the quarantine and the
        // repository is consistent.
        let repo = fx.restart();
        assert!(fx.quarantines().is_empty(), "{:?}", fx.quarantines());
        fx.assert_consistent();
        assert_eq!(fx.head(), None);

        // The re-import completes the promotion: one pack for the run, with
        // the .idx last.
        let outcome = repo.import_bundle(&staged, &expectation).unwrap();
        assert_eq!(outcome, ImportOutcome::Imported { tip: tip.clone() });
        assert_eq!(fx.head().as_deref(), Some(tip.as_str()));
        assert!(!staged.exists());
        assert!(fx.quarantines().is_empty());
        let imported = fx.snapshot();
        let promoted = new_packs(&before, &imported);
        let stem = partial
            .iter()
            .find_map(|name| name.strip_suffix(".pack"))
            .unwrap();
        let mut want: Vec<String> = partial.clone();
        want.push(format!("{stem}.idx"));
        want.sort();
        assert_eq!(promoted, want, "{format:?}");
        assert_eq!(
            fx.repo_git(&["rev-parse", &format!("{}^{{commit}}", task_head_ref(TASK))]),
            tip
        );
        fx.assert_consistent();

        // A further replay is idempotent.
        let inodes = fx.pack_inodes();
        let staged = fx.stage(&file, &expectation);
        let outcome = repo.import_bundle(&staged, &expectation).unwrap();
        assert_eq!(outcome, ImportOutcome::Imported { tip: tip.clone() });
        assert_eq!(fx.snapshot(), imported, "{format:?}");
        assert_eq!(fx.pack_inodes(), inodes, "a second promotion");
        assert!(!staged.exists());
        fx.tripwire.assert_empty();
    }
}

#[test]
fn the_fail_point_is_inert_unless_set() {
    let fx = Fixture::new(ObjectFormat::Sha1);
    let (tip, bundle) = fx.feature("inert", &[&fx.scene.start]);
    let expectation = fx.first_run();
    let staged = fx.stage(&bundle, &expectation);
    let outcome = fx
        .repo
        .import_bundle_with_fail_point(&staged, &expectation, None)
        .unwrap();
    assert_eq!(outcome, ImportOutcome::Imported { tip: tip.clone() });
    assert_eq!(fx.head(), Some(tip));
    assert!(fx.quarantines().is_empty());
    assert!(!staged.exists());
    fx.assert_consistent();
}

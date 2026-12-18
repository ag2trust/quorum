//! Provenance, object-membership, and history checks over an import
//! quarantine (sandboxed-workspace technical spec, "Bundle verification
//! rules" rules 10–15).
//!
//! Each case parses and pre-scans a bundle built in the hostile_bundle scene,
//! indexes its pack into a real quarantine of a real private repository, and
//! asserts the exact rule code the check functions return.

#[path = "support/hostile_git.rs"]
mod hostile_git;

use hostile_git::*;
use quorum_core::bundle::{parse_header, BundleHeader, RuleCode};
use quorum_core::git::{HardenedGit, ObjectFormat, WorkspaceMode};
use quorum_core::pack::{prescan, PrescanLimits, PrescanReport};
use quorum_core::private_repo::quarantine::default_import_limits;
use quorum_core::private_repo::{
    CheckInputs, Checked, IndexOutcome, IndexedPack, PrivateRepo, Quarantine, Received,
};
use std::cell::Cell;
use std::ffi::OsString;
use std::path::{Path, PathBuf};
use tempfile::TempDir;

const BRANCH: &str = "quorum/task-594";
const MAX_BUNDLE_BYTES: u64 = 256 << 20;
const MAX_COMMITS: u64 = 2_000;
const MAX_BLOB_BYTES: u64 = 100 << 20;
const FORMATS: [ObjectFormat; 2] = [ObjectFormat::Sha1, ObjectFormat::Sha256];

struct Fixture {
    root: TempDir,
    format: ObjectFormat,
    repo: PrivateRepo,
    scene: BundleScene,
    runs: Cell<u32>,
}

/// A bundle indexed into a quarantine, with its parsed header and pre-scan.
struct Imported {
    quarantine: Quarantine,
    pack: IndexedPack,
    header: BundleHeader,
    prescan: PrescanReport,
}

/// The daemon's record of the seed: starts, exclude set, and caps.
struct Expect {
    starts: Vec<String>,
    exclude: Vec<String>,
    max_commits: u64,
    max_blob_bytes: u64,
}

impl Expect {
    fn new(starts: &[&str], exclude: &[&str]) -> Self {
        Expect {
            starts: starts.iter().map(|s| s.to_string()).collect(),
            exclude: exclude.iter().map(|s| s.to_string()).collect(),
            max_commits: MAX_COMMITS,
            max_blob_bytes: MAX_BLOB_BYTES,
        }
    }
}

impl Fixture {
    /// A private repository seeded with the scene's `start` (this task's
    /// base) and `foreign` (another task's unpublished head).
    fn new(format: ObjectFormat) -> Self {
        let root = tempfile::tempdir().unwrap();
        let state = root.path().join("state");
        let home = root.path().join("home");
        for dir in [&state, &home] {
            std::fs::create_dir_all(dir).unwrap();
        }
        let env: Vec<(OsString, OsString)> = vec![
            ("PATH".into(), "/usr/bin:/bin".into()),
            ("HOME".into(), home.into()),
        ];
        let hardened =
            HardenedGit::startup_with_env(real_git(), &state, WorkspaceMode::Clone, env).unwrap();
        let repo = PrivateRepo::create(&hardened, state.join("repository.git"), format).unwrap();
        let scene = bundle_scene(root.path(), format, BRANCH);
        let fx = Fixture {
            root,
            format,
            repo,
            scene,
            runs: Cell::new(0),
        };
        fx.seed(&fx.scene.start, "refs/quorum/tasks/594/base");
        fx.seed(&fx.scene.foreign, "refs/quorum/tasks/2/head");
        fx
    }

    /// Fetch scene commit `sha` into the private repository as `refname`.
    fn seed(&self, sha: &str, refname: &str) {
        git(&self.scene.dir, &["update-ref", "refs/seed/tmp", sha]);
        git(
            self.root.path(),
            &[
                "--git-dir",
                self.repo.path().to_str().unwrap(),
                "fetch",
                "-q",
                self.scene.dir.to_str().unwrap(),
                &format!("+refs/seed/tmp:{refname}"),
            ],
        );
    }

    /// Parse, pre-scan, and index `bundle` into a fresh quarantine.
    fn index(&self, bundle: &Path) -> Imported {
        let bytes = std::fs::read(bundle).unwrap();
        let header = parse_header(&mut &bytes[..], self.format, BRANCH).unwrap();
        let pack = &bytes[header.pack_offset as usize..];
        let prescan = prescan(&mut &pack[..], self.format, &PrescanLimits::default()).unwrap();
        let run = self.runs.get() + 1;
        self.runs.set(run);
        let file = self.root.path().join(format!("run-{run}.pack"));
        std::fs::write(&file, pack).unwrap();
        let outcome = self
            .repo
            .index_quarantined(
                &format!("run-{run}"),
                std::fs::File::open(&file).unwrap(),
                MAX_BUNDLE_BYTES,
                &default_import_limits(MAX_BUNDLE_BYTES),
            )
            .unwrap();
        let IndexOutcome::Indexed { quarantine, pack } = outcome else {
            panic!("{}: not indexed: {outcome:?}", bundle.display());
        };
        Imported {
            quarantine,
            pack,
            header,
            prescan,
        }
    }

    fn check(&self, imported: &Imported, expect: &Expect) -> Checked {
        self.repo
            .check_import(&imported.quarantine, &inputs(imported, expect))
            .unwrap()
    }

    fn received(&self, imported: &Imported, expect: &Expect) -> Received {
        self.repo
            .received_objects(&imported.quarantine, &inputs(imported, expect))
            .unwrap()
    }

    /// A first-run expectation: start and exclude are the seeded base.
    fn first_run(&self) -> Expect {
        Expect::new(&[&self.scene.start], &[&self.scene.start])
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

    /// A task bundle carrying exactly `objects`.
    fn bundle(&self, name: &str, prerequisites: &[&str], tip: &str, objects: &[&str]) -> PathBuf {
        let lead: Vec<String> = match self.format {
            ObjectFormat::Sha1 => vec!["# v2 git bundle".into()],
            ObjectFormat::Sha256 => vec!["# v3 git bundle".into(), "@object-format=sha256".into()],
        };
        let pack = self.scene.pack_objects(objects);
        self.scene
            .write_bundle(
                name,
                &lead,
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
            &[("feature.txt", b"feature\n")],
            "feature",
        );
        let bundle = self.bundle(name, prerequisites, &commit, &[&commit, &tree, &blobs[0]]);
        (commit, bundle)
    }
}

fn inputs<'a>(imported: &'a Imported, expect: &'a Expect) -> CheckInputs<'a> {
    CheckInputs {
        header: &imported.header,
        prescan: &imported.prescan,
        pack: &imported.pack,
        starts: &expect.starts,
        exclude: &expect.exclude,
        max_commits: expect.max_commits,
        max_blob_bytes: expect.max_blob_bytes,
    }
}

fn code(checked: &Checked) -> Option<RuleCode> {
    checked.as_ref().err().map(|rejection| rejection.code)
}

#[test]
fn foreign_blob_is_a_foreign_object() {
    for format in FORMATS {
        let fx = Fixture::new(format);
        let bundle = fx.scene.foreign_blob();
        let imported = fx.index(&bundle.path);
        let expect = fx.first_run();
        let input = inputs(&imported, &expect);
        let q = &imported.quarantine;
        assert_eq!(fx.repo.check_provenance(q, &input).unwrap(), Ok(()));
        let received = fx.received(&imported, &expect);
        assert!(!received.objects.contains(&fx.scene.foreign_blob));
        let checked = fx.repo.check_membership(q, &input, &received).unwrap();
        assert_eq!(code(&checked), Some(RuleCode::ForeignObject), "{format:?}");
        assert!(checked.unwrap_err().detail.contains(&fx.scene.foreign_blob));
        assert_eq!(
            code(&fx.check(&imported, &expect)),
            Some(RuleCode::ForeignObject)
        );
    }
}

#[test]
fn foreign_merge_parent_is_a_foreign_object_though_history_holds() {
    for format in FORMATS {
        let fx = Fixture::new(format);
        let bundle = fx.scene.foreign_merge_parent();
        let imported = fx.index(&bundle.path);
        let expect = fx.first_run();
        let input = inputs(&imported, &expect);
        let q = &imported.quarantine;
        let received = fx.received(&imported, &expect);
        // Ancestry from the start holds and no new root is introduced: the
        // history rules alone accept it.
        assert_eq!(fx.repo.check_history(q, &input, &received).unwrap(), Ok(()));
        let checked = fx.repo.check_membership(q, &input, &received).unwrap();
        assert_eq!(code(&checked), Some(RuleCode::ForeignObject), "{format:?}");
        assert_eq!(
            code(&fx.check(&imported, &expect)),
            Some(RuleCode::ForeignObject)
        );
    }
}

#[test]
fn ref_delta_against_a_foreign_blob_is_a_foreign_delta_base() {
    for format in FORMATS {
        let fx = Fixture::new(format);
        let bundle = fx.scene.foreign_ref_delta();
        let imported = fx.index(&bundle.path);
        assert_eq!(
            imported.prescan.ref_delta_bases,
            vec![fx.scene.foreign_blob.clone()]
        );
        let expect = fx.first_run();
        let received = fx.received(&imported, &expect);
        // `--fix-thin` appended the foreign base; the delta's result was received.
        assert!(received.appended.contains(&fx.scene.foreign_blob));
        assert!(!received.objects.contains(&fx.scene.foreign_blob));
        assert!(received.objects.contains(&fx.scene.foreign_delta_target()));
        let checked = fx.check(&imported, &expect);
        assert_eq!(
            code(&checked),
            Some(RuleCode::ForeignDeltaBase),
            "{format:?}"
        );
        assert!(checked.unwrap_err().detail.contains(&fx.scene.foreign_blob));
    }
}

#[test]
fn legitimate_thin_bundle_passes_without_counting_its_appended_base() {
    for format in FORMATS {
        let fx = Fixture::new(format);
        let text: String = (0..500)
            .map(|i| format!("line {i} of the base\n"))
            .collect();
        let (base, _, base_blobs) =
            fx.commit(&[&fx.scene.start], &[("file.txt", text.as_bytes())], "base");
        fx.seed(&base, "refs/quorum/tasks/594/base");
        let changed = text + "one more line\n";
        let (tip, _, tip_blobs) = fx.commit(&[&base], &[("file.txt", changed.as_bytes())], "tip");
        // The fixed export command.
        git(
            &fx.scene.dir,
            &["update-ref", &format!("refs/heads/{BRANCH}"), &tip],
        );
        let file = fx.scene.out.join("thin.bundle");
        git(
            &fx.scene.dir,
            &[
                "bundle",
                "create",
                "-q",
                file.to_str().unwrap(),
                &format!("refs/heads/{BRANCH}"),
                "--not",
                &base,
            ],
        );
        let imported = fx.index(&file);
        assert_eq!(imported.header.prerequisites, vec![base.clone()]);
        assert_eq!(
            imported.prescan.ref_delta_bases,
            vec![base_blobs[0].clone()]
        );
        let expect = Expect::new(&[&base], &[&base]);
        let received = fx.received(&imported, &expect);
        assert_eq!(
            received.appended.iter().collect::<Vec<_>>(),
            vec![&base_blobs[0]],
            "{format:?}"
        );
        assert!(!received.objects.contains(&base_blobs[0]));
        assert!(received.objects.contains(&tip));
        assert!(received.objects.contains(&tip_blobs[0]));
        assert_eq!(received.objects.len(), 3);
        assert_eq!(fx.check(&imported, &expect), Ok(()), "{format:?}");
    }
}

#[test]
fn unseeded_and_absent_prerequisites_are_indistinguishable() {
    for format in FORMATS {
        let fx = Fixture::new(format);
        let expect = fx.first_run();

        // Present in the private repository (another task's head), not seeded.
        let present = fx.index(&fx.scene.unseeded_prerequisite(&fx.scene.foreign).path);
        let present = fx
            .repo
            .check_provenance(&present.quarantine, &inputs(&present, &expect))
            .unwrap()
            .unwrap_err();

        // Absent from the private repository.
        let absent = fx.index(&fx.feature("absent", &[&fx.scene.stray]).1);
        let absent = fx
            .repo
            .check_provenance(&absent.quarantine, &inputs(&absent, &expect))
            .unwrap()
            .unwrap_err();

        assert_eq!(present.code, RuleCode::BadPrerequisite);
        assert_eq!(absent.code, RuleCode::BadPrerequisite);
        assert_eq!(present.detail.as_bytes(), absent.detail.as_bytes());
        assert_eq!(present.to_string(), absent.to_string());
        assert!(!present.detail.contains(&fx.scene.foreign));
        assert!(!absent.detail.contains(&fx.scene.stray));

        // A prerequisite that is a seeded commit's blob, not a commit.
        let blob = fx.index(&fx.feature("blob-prerequisite", &[&fx.scene.start_blob]).1);
        let blob = fx.check(&blob, &expect).unwrap_err();
        assert_eq!(blob.code, RuleCode::BadPrerequisite);
        assert_eq!(blob.detail, present.detail);

        // The same delivery on the seeded start passes.
        let good = fx.index(&fx.feature("seeded", &[&fx.scene.start]).1);
        assert_eq!(fx.check(&good, &expect), Ok(()), "{format:?}");
    }
}

#[test]
fn an_unrelated_root_merged_in_is_a_new_root() {
    for format in FORMATS {
        let fx = Fixture::new(format);
        let blob = fx.scene.blob(b"unrelated\n");
        let tree = fx.scene.tree(&[("unrelated.txt", &blob)]);
        let root = fx.scene.commit(&tree, &[], "unrelated root");
        let merge = fx
            .scene
            .commit(&fx.start_tree(), &[&fx.scene.start, &root], "merge root");
        let bundle = fx.bundle(
            "new-root",
            &[&fx.scene.start],
            &merge,
            &[&merge, &root, &tree, &blob],
        );
        let imported = fx.index(&bundle);
        let checked = fx.check(&imported, &fx.first_run());
        assert_eq!(code(&checked), Some(RuleCode::NewRoot), "{format:?}");
        assert!(checked.unwrap_err().detail.contains(&root));
    }
}

#[test]
fn rewritten_history_on_rework_is_unrelated_history() {
    for format in FORMATS {
        let fx = Fixture::new(format);
        let (head, _, _) = fx.commit(&[&fx.scene.start], &[("work.txt", b"v1\n")], "work");
        fx.seed(&head, "refs/quorum/tasks/594/head");
        let rework = Expect::new(&[&head], &[&head, &fx.scene.start]);

        let (rewritten, tree, blobs) =
            fx.commit(&[&fx.scene.start], &[("work.txt", b"v2\n")], "rewritten");
        let bundle = fx.bundle(
            "rewritten",
            &[&fx.scene.start],
            &rewritten,
            &[&rewritten, &tree, &blobs[0]],
        );
        let checked = fx.check(&fx.index(&bundle), &rework);
        assert_eq!(
            code(&checked),
            Some(RuleCode::UnrelatedHistory),
            "{format:?}"
        );

        // Building on the imported head passes.
        let (next, tree, blobs) = fx.commit(&[&head], &[("work.txt", b"v3\n")], "more work");
        let bundle = fx.bundle("rework", &[&head], &next, &[&next, &tree, &blobs[0]]);
        assert_eq!(fx.check(&fx.index(&bundle), &rework), Ok(()));
    }
}

#[test]
fn dropping_theirs_is_merge_not_completed() {
    for format in FORMATS {
        let fx = Fixture::new(format);
        let (ours, _, ours_blobs) =
            fx.commit(&[&fx.scene.start], &[("ours.txt", b"ours\n")], "ours");
        let (theirs, _, theirs_blobs) =
            fx.commit(&[&fx.scene.start], &[("theirs.txt", b"theirs\n")], "theirs");
        fx.seed(&ours, "refs/quorum/tasks/594/head");
        fx.seed(&theirs, "refs/quorum/upstream");
        let conflict = Expect::new(&[&ours, &theirs], &[&ours, &theirs, &fx.scene.start]);

        let (dropped, tree, blobs) = fx.commit(
            &[&ours],
            &[("ours.txt", b"ours\n"), ("resolved.txt", b"resolved\n")],
            "drop theirs",
        );
        let bundle = fx.bundle("dropped", &[&ours], &dropped, &[&dropped, &tree, &blobs[1]]);
        let checked = fx.check(&fx.index(&bundle), &conflict);
        assert_eq!(
            code(&checked),
            Some(RuleCode::MergeNotCompleted),
            "{format:?}"
        );

        // Unrelated to both starts is unrelated history.
        let (_, bundle) = fx.feature("neither", &[&fx.scene.start]);
        assert_eq!(
            code(&fx.check(&fx.index(&bundle), &conflict)),
            Some(RuleCode::UnrelatedHistory)
        );

        // The completed merge passes.
        let entries = [
            ("README.md", fx.scene.start_blob.as_str()),
            ("ours.txt", ours_blobs[0].as_str()),
            ("theirs.txt", theirs_blobs[0].as_str()),
        ];
        let tree = fx.scene.tree(&entries);
        let merge = fx.scene.commit(&tree, &[&ours, &theirs], "merge");
        let bundle = fx.bundle("merged", &[&ours, &theirs], &merge, &[&merge, &tree]);
        assert_eq!(
            fx.check(&fx.index(&bundle), &conflict),
            Ok(()),
            "{format:?}"
        );
    }
}

#[test]
fn a_tip_without_new_commits_is_no_new_commits() {
    for format in FORMATS {
        let fx = Fixture::new(format);
        let start = fx.scene.start.clone();
        let bundle = fx.bundle("equal", &[&start], &start, &[]);
        let checked = fx.check(&fx.index(&bundle), &fx.first_run());
        assert_eq!(code(&checked), Some(RuleCode::NoNewCommits), "{format:?}");

        // A tip that is another exclude SHA descends from the start and
        // differs from it, but adds no commit either.
        let (upstream, _, _) = fx.commit(&[&start], &[("up.txt", b"up\n")], "upstream");
        fx.seed(&upstream, "refs/quorum/upstream");
        let bundle = fx.bundle("upstream", &[&start], &upstream, &[]);
        let checked = fx.check(
            &fx.index(&bundle),
            &Expect::new(&[&start], &[&start, &upstream]),
        );
        assert_eq!(code(&checked), Some(RuleCode::NoNewCommits), "{format:?}");
    }
}

#[test]
fn more_than_max_commits_is_too_many_commits() {
    for format in FORMATS {
        let fx = Fixture::new(format);
        let mut tip = fx.scene.start.clone();
        let mut objects = Vec::new();
        for i in 0..4 {
            let content = format!("commit {i}\n");
            let (commit, tree, blobs) =
                fx.commit(&[&tip], &[("chain.txt", content.as_bytes())], &content);
            objects.extend([commit.clone(), tree, blobs[0].clone()]);
            tip = commit;
        }
        let objects: Vec<&str> = objects.iter().map(String::as_str).collect();
        let bundle = fx.bundle("chain", &[&fx.scene.start], &tip, &objects);
        let imported = fx.index(&bundle);
        let mut expect = fx.first_run();
        expect.max_commits = 3;
        let checked = fx.check(&imported, &expect);
        assert_eq!(code(&checked), Some(RuleCode::TooManyCommits), "{format:?}");
        expect.max_commits = 4;
        assert_eq!(fx.check(&imported, &expect), Ok(()));
    }
}

#[test]
fn a_blob_over_max_blob_bytes_is_an_oversized_blob() {
    for format in FORMATS {
        let fx = Fixture::new(format);
        let data = vec![b'x'; 1000];
        let (commit, tree, blobs) = fx.commit(&[&fx.scene.start], &[("big.bin", &data)], "big");
        let bundle = fx.bundle(
            "big",
            &[&fx.scene.start],
            &commit,
            &[&commit, &tree, &blobs[0]],
        );
        let imported = fx.index(&bundle);
        let mut expect = fx.first_run();
        expect.max_blob_bytes = 999;
        let checked = fx.check(&imported, &expect);
        assert_eq!(code(&checked), Some(RuleCode::OversizedBlob), "{format:?}");
        assert!(checked.unwrap_err().detail.contains(&blobs[0]));
        expect.max_blob_bytes = 1000;
        assert_eq!(fx.check(&imported, &expect), Ok(()));
    }
}

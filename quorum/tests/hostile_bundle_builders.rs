//! Smoke test for the shared `hostile_bundle` builders (sandboxed-workspace
//! plan, slice 8): each builder produces its named shape. Header and pre-scan
//! cases are rejected by `bundle::parse_header` / `pack::prescan` with the
//! expected rule code; the other cases parse and pre-scan cleanly, so later
//! import rules must catch them.

#[path = "support/hostile_git.rs"]
mod hostile_git;

use hostile_git::*;
use quorum_core::bundle::{parse_header, BundleHeader, RuleCode, ScanError};
use quorum_core::git::ObjectFormat;
use quorum_core::pack::{prescan, PrescanLimits, PrescanReport};
use std::io::BufReader;

const BRANCH: &str = "quorum/task-7";
const FORMATS: [ObjectFormat; 2] = [ObjectFormat::Sha1, ObjectFormat::Sha256];

fn scan(
    bundle: &HostileBundle,
    format: ObjectFormat,
) -> Result<(BundleHeader, PrescanReport), ScanError> {
    let mut reader = BufReader::new(std::fs::File::open(&bundle.path).unwrap());
    let header = parse_header(&mut reader, format, BRANCH)?;
    let report = prescan(&mut reader, format, &PrescanLimits::default())?;
    Ok((header, report))
}

fn rejected(bundle: &HostileBundle, format: ObjectFormat) -> ScanError {
    match scan(bundle, format) {
        Ok(_) => panic!("{} was accepted", bundle.path.display()),
        Err(error) => error,
    }
}

fn clean(bundle: &HostileBundle, format: ObjectFormat) -> (BundleHeader, PrescanReport) {
    let (header, report) =
        scan(bundle, format).unwrap_or_else(|e| panic!("{} rejected: {e}", bundle.path.display()));
    assert_eq!(header.prerequisites, bundle.prerequisites);
    assert_eq!(header.tip, bundle.tip);
    (header, report)
}

/// `git bundle verify` in the attacker repository accepts the header.
fn git_verifies(scene: &BundleScene, bundle: &HostileBundle) {
    git(
        &scene.dir,
        &["bundle", "verify", "-q", bundle.path.to_str().unwrap()],
    );
}

fn parents(scene: &BundleScene, commit: &str) -> Vec<String> {
    git(&scene.dir, &["cat-file", "-p", commit])
        .lines()
        .filter_map(|line| line.strip_prefix("parent "))
        .map(str::to_string)
        .collect()
}

#[test]
fn header_and_prescan_builders_are_rejected_with_their_rule() {
    for format in FORMATS {
        let root = tempfile::tempdir().unwrap();
        let scene = bundle_scene(root.path(), format, BRANCH);

        for bundle in [scene.extra_refs(), scene.tag(), scene.head_ref()] {
            assert_eq!(
                rejected(&bundle, format).code(),
                Some(RuleCode::UnexpectedRefs),
                "{}",
                bundle.path.display()
            );
        }
        assert_eq!(
            rejected(&scene.no_prerequisite(), format).code(),
            Some(RuleCode::NoPrerequisite)
        );
        for bundle in [scene.v3_filter(), scene.format_mismatch()] {
            assert_eq!(
                rejected(&bundle, format).code(),
                Some(RuleCode::UnsupportedBundle),
                "{}",
                bundle.path.display()
            );
        }

        let bomb = scene.delta_bomb();
        let size = std::fs::metadata(&bomb.path).unwrap().len();
        assert!(size < 16 * 1024, "delta bomb is {size} bytes");
        match rejected(&bomb, format) {
            ScanError::Rejected(r) => {
                assert_eq!(r.code, RuleCode::OversizedObject);
                assert!(
                    r.detail.contains(&DELTA_BOMB_RESULT.to_string()),
                    "{}",
                    r.detail
                );
            }
            other => panic!("{other}"),
        }

        match rejected(&scene.zlib_overrun(), format) {
            ScanError::Rejected(r) => {
                assert_eq!(r.code, RuleCode::MalformedPack);
                assert!(r.detail.contains("inflates past"), "{}", r.detail);
            }
            other => panic!("{other}"),
        }
    }
}

#[test]
fn foreign_and_unseeded_builders_pass_header_and_prescan() {
    for format in FORMATS {
        let root = tempfile::tempdir().unwrap();
        let scene = bundle_scene(root.path(), format, BRANCH);

        // Foreign blob: commit + tree only; the tree names the omitted blob.
        let bundle = scene.foreign_blob();
        let (_, report) = clean(&bundle, format);
        assert_eq!(report.object_count, 2);
        assert!(report.ref_delta_bases.is_empty());
        let tree = git(&scene.dir, &["ls-tree", &bundle.tip]);
        assert!(tree.contains(&scene.foreign_blob), "{tree}");
        git_verifies(&scene, &bundle);

        // Foreign merge parent: one merge commit on `start` and `foreign`.
        let bundle = scene.foreign_merge_parent();
        let (_, report) = clean(&bundle, format);
        assert_eq!(report.object_count, 1);
        assert_eq!(
            parents(&scene, &bundle.tip),
            [scene.start.clone(), scene.foreign.clone()]
        );
        git_verifies(&scene, &bundle);

        // Foreign REF_DELTA base: `foreign_blob`, not in the pack.
        let bundle = scene.foreign_ref_delta();
        let (_, report) = clean(&bundle, format);
        assert_eq!(
            report.ref_delta_bases,
            std::slice::from_ref(&scene.foreign_blob)
        );
        git_verifies(&scene, &bundle);
        // git resolves the delta against `foreign_blob` to the intended blob.
        let target = scene.foreign_delta_target();
        assert!(fixture_git(&scene.dir)
            .args(["cat-file", "-e", &target])
            .output()
            .unwrap()
            .status
            .code()
            .is_some_and(|c| c != 0));
        git(
            &scene.dir,
            &["bundle", "unbundle", bundle.path.to_str().unwrap()],
        );
        git(&scene.dir, &["cat-file", "-e", &target]);

        // Unseeded prerequisite: present-elsewhere and attacker-only.
        for prerequisite in [&scene.foreign, &scene.stray] {
            let bundle = scene.unseeded_prerequisite(prerequisite);
            let (header, _) = clean(&bundle, format);
            assert_eq!(header.prerequisites, std::slice::from_ref(prerequisite));
            assert_eq!(
                parents(&scene, &bundle.tip),
                std::slice::from_ref(prerequisite)
            );
            git_verifies(&scene, &bundle);
        }
    }
}

/// Spliced packs carry a correct count and trailing checksum: git indexes one.
#[test]
fn spliced_pack_is_indexable_by_git() {
    for format in FORMATS {
        let root = tempfile::tempdir().unwrap();
        let scene = bundle_scene(root.path(), format, BRANCH);
        let data = b"spliced blob\n";
        let mut entry = entry_header(3, data.len() as u64);
        entry.extend(zlib(data));
        let pack = splice_pack(format, &scene.pack_objects(&[&scene.start]), &[entry]);
        let path = root.path().join("spliced.pack");
        std::fs::write(&path, &pack).unwrap();
        git(&scene.dir, &["index-pack", path.to_str().unwrap()]);
        let listed = git(&scene.dir, &["verify-pack", "-v", path.to_str().unwrap()]);
        assert!(
            listed.contains(&scene.missing_blob(data)),
            "spliced blob missing: {listed}"
        );
    }
}

//! Quarantined, resource-bounded `index-pack` and startup quarantine cleanup
//! (sandboxed-workspace technical spec, "Bundle verification rules" rules 9
//! and 16).
//!
//! The daemon's git binary is a wrapper script: for `index-pack` it records
//! its argv and environment, and a control file can make it hang with a
//! grandchild (timeout) or fail with `ENOSPC`; otherwise it execs real git.

#[path = "support/hostile_git.rs"]
mod hostile_git;

use hostile_git::*;
use quorum_core::git::{HardenedGit, ImportLimits, ObjectFormat, WorkspaceMode};
use quorum_core::private_repo::quarantine::{default_import_limits, QUARANTINE_ROOT};
use quorum_core::private_repo::{IndexOutcome, PrivateRepo, VerifyPaths};
use std::ffi::OsString;
use std::io::Write;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::{Duration, Instant};
use tempfile::TempDir;

const MAX_BUNDLE_BYTES: u64 = 256 << 20;
const FORMATS: [ObjectFormat; 2] = [ObjectFormat::Sha1, ObjectFormat::Sha256];

struct Fixture {
    root: TempDir,
    format: ObjectFormat,
    repo: PrivateRepo,
}

impl Fixture {
    fn new(format: ObjectFormat) -> Self {
        let root = tempfile::tempdir().unwrap();
        let state = root.path().join("state");
        let home = root.path().join("home");
        let log = root.path().join("log");
        for dir in [&state, &home, &log] {
            std::fs::create_dir_all(dir).unwrap();
        }
        let wrapper = root.path().join("bin/git");
        write_executable(
            &wrapper,
            &format!(
                "#!/bin/sh\n\
                 for arg in \"$@\"; do\n\
                 \x20 if [ \"$arg\" = index-pack ]; then\n\
                 \x20   printf '%s\\n' \"$@\" > '{log}/argv'\n\
                 \x20   env > '{log}/env'\n\
                 \x20   case \"$(cat '{ctrl}' 2>/dev/null)\" in\n\
                 \x20     sleep) sleep 1000 </dev/null >/dev/null 2>&1 & echo $! > '{log}/grandchild'; exec sleep 1000;;\n\
                 \x20     enospc) echo 'fatal: unable to write file: No space left on device' >&2; exit 128;;\n\
                 \x20   esac\n\
                 \x20 fi\n\
                 done\n\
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
        let env: Vec<(OsString, OsString)> = vec![
            ("PATH".into(), path),
            ("HOME".into(), home.into()),
            ("GH_TOKEN".into(), SENTINEL_SECRET.into()),
        ];
        let hardened =
            HardenedGit::startup_with_env(&wrapper, &state, WorkspaceMode::Clone, env).unwrap();
        let repo = PrivateRepo::create(&hardened, state.join("repository.git"), format).unwrap();
        Fixture { root, format, repo }
    }

    fn path(&self) -> &Path {
        self.root.path()
    }

    fn quarantine_root(&self) -> PathBuf {
        self.repo.path().join(QUARANTINE_ROOT)
    }

    fn set_mode(&self, mode: &str) {
        std::fs::write(self.path().join("mode"), mode).unwrap();
    }

    fn log(&self, name: &str) -> String {
        std::fs::read_to_string(self.path().join("log").join(name)).unwrap()
    }

    fn paths(&self) -> VerifyPaths {
        VerifyPaths {
            repo_dir: self.path().join("checkout"),
            worktree_base: self.path().join("worktrees"),
            log_dir: self.path().join("logs"),
            staging_dir: self.path().join("worktrees/.staging"),
        }
    }

    /// The private repository's object set, without any quarantine.
    fn objects(&self) -> String {
        git(
            self.path(),
            &[
                "--git-dir",
                self.repo.path().to_str().unwrap(),
                "cat-file",
                "--batch-all-objects",
                "--batch-check",
            ],
        )
    }

    fn index(&self, run_id: &str, pack: &[u8], limits: &ImportLimits) -> IndexOutcome {
        let file = self.path().join(format!("{run_id}.pack"));
        std::fs::write(&file, pack).unwrap();
        self.repo
            .index_quarantined(
                run_id,
                std::fs::File::open(&file).unwrap(),
                MAX_BUNDLE_BYTES,
                limits,
            )
            .unwrap()
    }

    /// A work repository in this fixture's format.
    fn work(&self) -> PathBuf {
        let work = self.path().join("work");
        std::fs::create_dir_all(&work).unwrap();
        git(
            &work,
            &[
                "init",
                "-q",
                "-b",
                "main",
                &format!("--object-format={}", format_name(self.format)),
            ],
        );
        work
    }

    /// Fetch `branch` of `work` into the private repository.
    fn seed(&self, work: &Path, branch: &str) {
        git(
            self.path(),
            &[
                "--git-dir",
                self.repo.path().to_str().unwrap(),
                "fetch",
                "-q",
                work.to_str().unwrap(),
                &format!("refs/heads/{branch}:refs/quorum/seed"),
            ],
        );
    }
}

/// Run a fixture git command with `stdin` and return raw stdout.
fn git_bytes(dir: &Path, args: &[&str], stdin: &[u8]) -> Vec<u8> {
    let mut child = fixture_git(dir)
        .args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    child.stdin.take().unwrap().write_all(stdin).unwrap();
    let output = child.wait_with_output().unwrap();
    assert!(output.status.success(), "{args:?}: {}", stderr(&output));
    output.stdout
}

fn commit_file(work: &Path, name: &str, content: &[u8], message: &str) -> String {
    std::fs::write(work.join(name), content).unwrap();
    git(work, &["add", name]);
    git(work, &["commit", "-q", "-m", message]);
    git(work, &["rev-parse", "HEAD"])
}

/// `pack-objects --revs --stdout` of `revs` (one per line).
fn pack_revs(work: &Path, revs: &str, thin: bool) -> Vec<u8> {
    let mut args = vec!["pack-objects", "--revs", "--stdout", "-q"];
    if thin {
        args.push("--thin");
    }
    git_bytes(work, &args, revs.as_bytes())
}

/// A full pack of one commit holding one file of `content`.
fn blob_pack(fx: &Fixture, content: &[u8]) -> Vec<u8> {
    let work = fx.work();
    commit_file(&work, "big.bin", content, "big");
    pack_revs(&work, "HEAD\n", false)
}

/// Deterministic incompressible bytes.
fn noise(len: usize) -> Vec<u8> {
    let mut state: u64 = 0x9e37_79b9_7f4a_7c15;
    (0..len)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state as u8
        })
        .collect()
}

fn assert_removed(fx: &Fixture, run_id: &str) {
    let dir = fx.quarantine_root().join(run_id);
    assert!(
        std::fs::symlink_metadata(&dir).is_err(),
        "{} must be removed",
        dir.display()
    );
}

#[test]
fn thin_pack_indexes_in_quarantine_without_changing_the_object_set() {
    for format in FORMATS {
        let fx = Fixture::new(format);
        let work = fx.work();
        let text: String = (0..500)
            .map(|i| format!("line {i} of the base\n"))
            .collect();
        let base = commit_file(&work, "file.txt", text.as_bytes(), "base");
        git(&work, &["branch", "base"]);
        let tip = commit_file(
            &work,
            "file.txt",
            (text.clone() + "one more line\n").as_bytes(),
            "tip",
        );
        fx.seed(&work, "base");
        let pack = pack_revs(&work, &format!("{tip}\n^{base}\n"), true);
        let before = fx.objects();
        assert_eq!(fx.repo.resolve(&tip).unwrap(), None);

        let outcome = fx.index("run-1", &pack, &default_import_limits(MAX_BUNDLE_BYTES));
        let IndexOutcome::Indexed {
            quarantine,
            pack: indexed,
        } = outcome
        else {
            panic!("{format:?}: expected indexed, got {outcome:?}");
        };

        // The private repository's object set is unchanged.
        assert_eq!(fx.objects(), before, "{format:?}");
        assert_eq!(fx.repo.resolve(&tip).unwrap(), None);

        // The quarantine holds the pack and resolves the tip.
        let qdir = fx.quarantine_root().join("run-1");
        assert_eq!(quarantine.path(), qdir);
        for path in [&indexed.pack, &indexed.idx] {
            assert!(path.starts_with(qdir.join("pack")), "{}", path.display());
            assert!(path.is_file(), "{}", path.display());
        }
        assert_eq!(
            indexed.pack.file_name().unwrap().to_str().unwrap(),
            format!("pack-{}.pack", indexed.checksum)
        );
        let bytes = std::fs::read(&indexed.pack).unwrap();
        let trailer = &bytes[bytes.len() - raw_oid_len(format)..];
        let trailer: String = trailer.iter().map(|b| format!("{b:02x}")).collect();
        assert_eq!(trailer, indexed.checksum);
        if let Some(rev) = &indexed.rev {
            assert!(rev.is_file() && rev.starts_with(qdir.join("pack")));
        }
        let present = quarantine
            .command("cat-file")
            .unwrap()
            .arg("-e")
            .sha(&tip)
            .unwrap()
            .output_bounded(None, 1024, Duration::from_secs(30))
            .unwrap();
        assert!(present.status.success(), "{}", stderr(&present));

        // The pack was thin: --fix-thin appended the external base.
        let listed = quarantine
            .command("show-index")
            .unwrap()
            .output_bounded(
                Some(std::fs::read(&indexed.idx).unwrap()),
                1 << 20,
                Duration::from_secs(30),
            )
            .unwrap();
        assert!(listed.status.success(), "{}", stderr(&listed));
        let indexed_count = String::from_utf8(listed.stdout).unwrap().lines().count();
        let sent_count = u32::from_be_bytes(pack[8..12].try_into().unwrap()) as usize;
        assert!(
            indexed_count > sent_count,
            "{format:?}: {indexed_count} indexed vs {sent_count} sent"
        );

        // The exact hardened command line and quarantine environment.
        let argv: Vec<String> = fx.log("argv").lines().map(str::to_string).collect();
        let expected_git_dir = format!("--git-dir={}", fx.repo.path().display());
        assert_eq!(argv[0], expected_git_dir);
        let at = argv.iter().position(|a| a == "index-pack").unwrap();
        assert_eq!(
            argv[at..],
            [
                "index-pack".to_string(),
                "--strict".into(),
                "--fix-thin".into(),
                "--stdin".into(),
                format!("--max-input-size={MAX_BUNDLE_BYTES}"),
            ]
        );
        for setting in [
            "core.bigFileThreshold=16m",
            "core.deltaBaseCacheLimit=32m",
            "pack.threads=1",
        ] {
            assert!(
                argv[..at].iter().any(|a| a == setting),
                "{setting}: {argv:?}"
            );
        }
        assert!(!argv.iter().any(|a| a == "-C"), "{argv:?}");
        let env = fx.log("env");
        assert!(
            env.lines()
                .any(|l| l == format!("GIT_OBJECT_DIRECTORY={}", qdir.display())),
            "{env}"
        );
        assert!(
            env.lines().any(|l| l
                == format!(
                    "GIT_ALTERNATE_OBJECT_DIRECTORIES={}",
                    fx.repo.path().join("objects").display()
                )),
            "{env}"
        );
        assert!(!env.contains(SENTINEL_SECRET), "{env}");

        quarantine.remove().unwrap();
        assert_removed(&fx, "run-1");
        assert_eq!(fx.objects(), before);
    }
}

#[test]
fn strict_fsck_rejection_is_fsck_failed_and_removes_the_quarantine() {
    let fx = Fixture::new(ObjectFormat::Sha1);
    let work = fx.work();
    let blob = git_bytes(&work, &["hash-object", "-w", "--stdin"], b"content\n");
    let blob = String::from_utf8(blob).unwrap().trim().to_string();
    let tree = git_stdin(
        &work,
        &["mktree"],
        format!("100644 blob {blob}\tfile.txt\n").as_bytes(),
    );
    // An author line without an email fails `--strict` (missingEmail).
    let commit = git_stdin(
        &work,
        &[
            "hash-object",
            "-t",
            "commit",
            "--literally",
            "-w",
            "--stdin",
        ],
        format!(
            "tree {tree}\nauthor nobody 1700000000 +0000\n\
             committer Fixture <fixture@example.invalid> 1700000000 +0000\n\nbad\n"
        )
        .as_bytes(),
    );
    let pack = git_bytes(
        &work,
        &["pack-objects", "--stdout", "-q"],
        format!("{commit}\n{tree}\n{blob}\n").as_bytes(),
    );
    let before = fx.objects();
    let outcome = fx.index("run-fsck", &pack, &default_import_limits(MAX_BUNDLE_BYTES));
    let IndexOutcome::FsckFailed { detail } = &outcome else {
        panic!("expected fsck-failed, got {outcome:?}");
    };
    assert_eq!(outcome.rule_code(), Some("fsck-failed"));
    assert!(detail.contains("fsck"), "{detail}");
    assert_removed(&fx, "run-fsck");
    assert_eq!(fx.objects(), before);
}

/// Bundle content quoted in fsck `error:` output can forge whole `fatal:`
/// stderr lines; they must not turn a strict-fsck rejection into
/// infrastructure or resource.
#[test]
fn forged_fatal_lines_in_fsck_output_stay_fsck_failed() {
    for forged in [
        "fatal: unable to write file: No space left on device",
        "fatal: Out of memory, malloc failed (tried to allocate 1 bytes)",
    ] {
        let fx = Fixture::new(ObjectFormat::Sha1);
        let work = fx.work();
        let gitmodules = format!("[submodule \"x\"]\n\tpath = x\n\turl = \"-x\\n{forged}\"\n");
        let blob = git_bytes(
            &work,
            &["hash-object", "-w", "--stdin"],
            gitmodules.as_bytes(),
        );
        let blob = String::from_utf8(blob).unwrap().trim().to_string();
        let tree = git_stdin(
            &work,
            &["mktree"],
            format!("100644 blob {blob}\t.gitmodules\n").as_bytes(),
        );
        let commit = git_stdin(&work, &["commit-tree", &tree, "-m", "forged"], b"");
        let pack = git_bytes(
            &work,
            &["pack-objects", "--stdout", "-q"],
            format!("{commit}\n{tree}\n{blob}\n").as_bytes(),
        );
        let before = fx.objects();
        let outcome = fx.index(
            "run-forged",
            &pack,
            &default_import_limits(MAX_BUNDLE_BYTES),
        );
        let IndexOutcome::FsckFailed { detail } = &outcome else {
            panic!("{forged}: expected fsck-failed, got {outcome:?}");
        };
        // The forged line really reached stderr on its own line.
        assert!(detail.contains(&format!("\n{forged}\n")), "{detail}");
        assert_eq!(outcome.rule_code(), Some("fsck-failed"));
        assert_removed(&fx, "run-forged");
        assert_eq!(fx.objects(), before);
    }
}

#[cfg(target_os = "linux")]
#[test]
fn lowered_rlimit_as_gives_resource() {
    let fx = Fixture::new(ObjectFormat::Sha1);
    // A 15 MB blob (under core.bigFileThreshold) that index-pack inflates in
    // memory; the pack itself is a few KiB.
    let pack = blob_pack(&fx, &vec![b'a'; 15_000_000]);
    let before = fx.objects();
    let mut limits = default_import_limits(MAX_BUNDLE_BYTES);
    limits.address_space = 20 << 20;
    let outcome = fx.index("run-as", &pack, &limits);
    let IndexOutcome::Resource { detail } = &outcome else {
        panic!("expected resource, got {outcome:?}");
    };
    assert_eq!(outcome.rule_code(), Some("resource"));
    assert!(detail.contains("Out of memory"), "{detail}");
    assert_removed(&fx, "run-as");
    assert_eq!(fx.objects(), before);

    // The same pack indexes under the default limits.
    let outcome = fx.index(
        "run-as-control",
        &pack,
        &default_import_limits(MAX_BUNDLE_BYTES),
    );
    assert!(
        matches!(outcome, IndexOutcome::Indexed { .. }),
        "{outcome:?}"
    );
}

#[cfg(target_os = "linux")]
#[test]
fn lowered_rlimit_fsize_gives_resource() {
    let fx = Fixture::new(ObjectFormat::Sha1);
    let pack = blob_pack(&fx, &noise(3 << 20));
    let mut limits = default_import_limits(MAX_BUNDLE_BYTES);
    limits.file_size = 1 << 20;
    let outcome = fx.index("run-fsize", &pack, &limits);
    let IndexOutcome::Resource { detail } = &outcome else {
        panic!("expected resource, got {outcome:?}");
    };
    assert!(
        detail.contains(&format!("signal {}", libc::SIGXFSZ)) || detail.contains("File too large"),
        "{detail}"
    );
    assert_removed(&fx, "run-fsize");
    let outcome = fx.index(
        "run-fsize-control",
        &pack,
        &default_import_limits(MAX_BUNDLE_BYTES),
    );
    assert!(
        matches!(outcome, IndexOutcome::Indexed { .. }),
        "{outcome:?}"
    );
}

#[test]
fn timeout_kills_and_reaps_the_process_group() {
    let fx = Fixture::new(ObjectFormat::Sha1);
    let pack = blob_pack(&fx, b"small\n");
    fx.set_mode("sleep");
    let mut limits = default_import_limits(MAX_BUNDLE_BYTES);
    limits.timeout = Duration::from_secs(1);
    let started = Instant::now();
    let outcome = fx.index("run-timeout", &pack, &limits);
    assert!(started.elapsed() < Duration::from_secs(20));
    let IndexOutcome::Resource { detail } = &outcome else {
        panic!("expected resource, got {outcome:?}");
    };
    assert!(detail.contains("timed out"), "{detail}");
    assert_removed(&fx, "run-timeout");

    // The backgrounded grandchild was in the group and is gone.
    let grandchild: libc::pid_t = fx.log("grandchild").trim().parse().unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let alive = match std::fs::read_to_string(format!("/proc/{grandchild}/stat")) {
            Ok(stat) => stat.rsplit(')').next().unwrap().trim_start().as_bytes()[0] != b'Z',
            Err(_) if cfg!(target_os = "linux") => false,
            Err(_) => (unsafe { libc::kill(grandchild, 0) }) == 0,
        };
        if !alive {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "grandchild {grandchild} survived the group kill"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
}

#[test]
fn spawn_failure_and_enospc_are_infrastructure() {
    let fx = Fixture::new(ObjectFormat::Sha1);
    let pack = blob_pack(&fx, b"small\n");

    fx.set_mode("enospc");
    let outcome = fx.index(
        "run-enospc",
        &pack,
        &default_import_limits(MAX_BUNDLE_BYTES),
    );
    let IndexOutcome::Infrastructure { detail } = &outcome else {
        panic!("expected infrastructure, got {outcome:?}");
    };
    assert_eq!(outcome.rule_code(), None);
    assert!(detail.contains("No space left on device"), "{detail}");
    assert_removed(&fx, "run-enospc");

    let wrapper = fx.path().join("bin/git");
    std::fs::set_permissions(&wrapper, std::fs::Permissions::from_mode(0o644)).unwrap();
    let outcome = fx.index("run-spawn", &pack, &default_import_limits(MAX_BUNDLE_BYTES));
    let IndexOutcome::Infrastructure { detail } = &outcome else {
        panic!("expected infrastructure, got {outcome:?}");
    };
    assert!(detail.contains("spawn git index-pack"), "{detail}");
    assert_removed(&fx, "run-spawn");
}

#[test]
fn an_existing_quarantine_is_refused_and_kept() {
    let fx = Fixture::new(ObjectFormat::Sha1);
    let pack = blob_pack(&fx, b"small\n");
    let limits = default_import_limits(MAX_BUNDLE_BYTES);
    let IndexOutcome::Indexed { quarantine, .. } = fx.index("run-dup", &pack, &limits) else {
        panic!("first index must succeed");
    };
    let outcome = fx.index("run-dup", &pack, &limits);
    assert!(
        matches!(&outcome, IndexOutcome::Infrastructure { detail } if detail.contains("exists")),
        "{outcome:?}"
    );
    assert!(quarantine.path().join("pack").is_dir());
    assert!(fx
        .repo
        .index_quarantined(
            "../escape",
            std::fs::File::open(fx.path().join("run-dup.pack")).unwrap(),
            MAX_BUNDLE_BYTES,
            &limits,
        )
        .is_err());
}

#[test]
fn startup_verification_deletes_leftover_quarantines() {
    let fx = Fixture::new(ObjectFormat::Sha1);
    let pack = blob_pack(&fx, b"small\n");
    let before = fx.objects();
    // A crash after indexing leaves a real quarantine behind.
    let IndexOutcome::Indexed { quarantine, .. } = fx.index(
        "run-crashed",
        &pack,
        &default_import_limits(MAX_BUNDLE_BYTES),
    ) else {
        panic!("index must succeed");
    };
    drop(quarantine);
    let root = fx.quarantine_root();
    std::fs::create_dir_all(root.join("run-partial/pack/nested")).unwrap();
    std::fs::write(root.join("stray-file"), "x").unwrap();
    let outside = fx.path().join("outside");
    std::fs::create_dir_all(&outside).unwrap();
    std::fs::write(outside.join("keep"), "keep").unwrap();
    std::os::unix::fs::symlink(&outside, root.join("run-link")).unwrap();

    fx.repo.verify(&fx.paths()).unwrap();

    assert_eq!(std::fs::read_dir(&root).unwrap().count(), 0);
    assert_eq!(
        std::fs::read_to_string(outside.join("keep")).unwrap(),
        "keep"
    );
    assert_eq!(fx.objects(), before);
    // Idempotent on a clean repository.
    assert_eq!(fx.repo.remove_leftover_quarantines().unwrap(), 0);
    fx.repo.verify(&fx.paths()).unwrap();
}

#[test]
fn leftovers_are_deleted_before_a_tampered_state_is_still_refused() {
    let fx = Fixture::new(ObjectFormat::Sha1);
    let root = fx.quarantine_root();
    std::fs::create_dir_all(root.join("run-left/pack")).unwrap();
    std::fs::create_dir(fx.repo.path().join("hooks")).unwrap();
    let error = fx
        .repo
        .verify(&fx.paths())
        .expect_err("hooks must be refused");
    assert_eq!(error.exit_code(), 3);
    assert!(error.to_string().contains("hooks"), "{error}");
    assert!(!root.join("run-left").exists());
}

#[test]
fn a_symlinked_quarantine_root_is_refused() {
    let fx = Fixture::new(ObjectFormat::Sha1);
    let outside = fx.path().join("outside");
    std::fs::create_dir_all(outside.join("run-x")).unwrap();
    std::os::unix::fs::symlink(&outside, fx.quarantine_root()).unwrap();
    let error = fx
        .repo
        .verify(&fx.paths())
        .expect_err("symlinked root must be refused");
    assert_eq!(error.exit_code(), 3);
    assert!(error.to_string().contains("tampered"), "{error}");
    assert!(outside.join("run-x").is_dir());
    let pack = blob_pack(&fx, b"small\n");
    let outcome = fx.index("run-y", &pack, &default_import_limits(MAX_BUNDLE_BYTES));
    assert!(
        matches!(outcome, IndexOutcome::Infrastructure { .. }),
        "{outcome:?}"
    );
    assert!(!outside.join("run-y").exists());
}

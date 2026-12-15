//! Shared adversarial git fixture (sandboxed-workspace plan, "Shared
//! adversarial fixture").
//!
//! Every planted command is a tripwire script that appends to a file named
//! after it under the per-test `TRIPWIRE` directory. Daemon-side tests end with
//! [`Tripwire::assert_empty`]; run-side tests assert [`Tripwire::fired`].
//!
//! Fixture git commands run through [`fixture_git`] with a cleared environment
//! and no global or system configuration, so they are deterministic and
//! unaffected by [`plant_parent_env`]. Plant configuration only after a
//! repository's commits exist: planted hooks and filters would otherwise fire
//! during setup.
//!
//! The hand-built `hostile_bundle` builders live on [`BundleScene`].

#![allow(dead_code)]

use std::ffi::OsString;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::sync::OnceLock;

/// Hooks planted in every hooks directory.
pub const HOOKS: &[&str] = &[
    "post-checkout",
    "pre-push",
    "reference-transaction",
    "post-merge",
    "pre-merge-commit",
    "pre-commit",
    "post-rewrite",
    "post-index-change",
    "pre-auto-gc",
];

/// Executables named like each provider binary, planted at the workspace root.
pub const PROVIDER_BINARIES: &[&str] = &["claude", "codex", "grok", "gemini"];

pub const SENTINEL_SECRET: &str = "QUORUM-HOSTILE-SENTINEL-SECRET";

/// The real git binary, resolved from `PATH` the first time it is asked for.
/// Resolve it before planting `PATH`.
pub fn real_git() -> PathBuf {
    static GIT: OnceLock<PathBuf> = OnceLock::new();
    GIT.get_or_init(|| {
        let path = std::env::var_os("PATH").expect("PATH");
        std::env::split_paths(&path)
            .map(|dir| dir.join("git"))
            .find(|candidate| candidate.is_file())
            .expect("git on PATH")
    })
    .clone()
}

/// A git command for fixture setup: cleared environment, no global/system
/// configuration, a fixed identity, and no hooks.
pub fn fixture_git(dir: &Path) -> Command {
    let mut command = Command::new(real_git());
    command
        .env_clear()
        .env("PATH", "/usr/bin:/bin")
        .env("HOME", dir)
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("GIT_AUTHOR_NAME", "Fixture")
        .env("GIT_AUTHOR_EMAIL", "fixture@example.invalid")
        .env("GIT_COMMITTER_NAME", "Fixture")
        .env("GIT_COMMITTER_EMAIL", "fixture@example.invalid")
        .env("GIT_AUTHOR_DATE", "1700000000 +0000")
        .env("GIT_COMMITTER_DATE", "1700000000 +0000")
        .current_dir(dir)
        .args([
            "-c",
            "core.hooksPath=/dev/null",
            "-c",
            "core.fsmonitor=false",
        ]);
    command
}

/// Run a fixture git command and return trimmed stdout; panics on failure.
pub fn git(dir: &Path, args: &[&str]) -> String {
    let output = fixture_git(dir).args(args).output().expect("spawn git");
    assert!(
        output.status.success(),
        "fixture git {args:?} failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap().trim().to_string()
}

/// Run a fixture git command with `stdin`; panics on failure.
pub fn git_stdin(dir: &Path, args: &[&str], stdin: &[u8]) -> String {
    use std::io::Write;
    let mut child = fixture_git(dir)
        .args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn git");
    child.stdin.take().unwrap().write_all(stdin).unwrap();
    let output = child.wait_with_output().unwrap();
    assert!(
        output.status.success(),
        "fixture git {args:?} failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap().trim().to_string()
}

/// Write an executable script at `path`.
///
/// The file is written by a child `cat`, never through a descriptor in this
/// process: a test thread that forks while this process holds a writable
/// descriptor for the script hands that descriptor to its child until exec, and
/// exec'ing the script then fails with ETXTBSY ("Text file busy").
pub fn write_executable(path: &Path, body: &str) {
    use std::io::Write;
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).unwrap();
    }
    let mut child = Command::new("/bin/sh")
        .env_clear()
        .args(["-c", "exec /bin/cat > \"$1\"", "sh"])
        .arg(path)
        .stdin(Stdio::piped())
        .spawn()
        .unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(body.as_bytes())
        .unwrap();
    let status = child.wait().unwrap();
    assert!(
        status.success(),
        "writing {} failed: {status}",
        path.display()
    );
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o755)).unwrap();
}

/// Per-test tripwire directory plus the planted commands that write to it.
pub struct Tripwire {
    pub dir: PathBuf,
    bin: PathBuf,
}

impl Tripwire {
    pub fn new(root: &Path) -> Self {
        let dir = root.join("TRIPWIRE");
        let bin = root.join("tripwire-bin");
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::create_dir_all(&bin).unwrap();
        Tripwire { dir, bin }
    }

    fn body(&self, name: &str) -> String {
        format!(
            "#!/bin/sh\nprintf '%s\\n' \"$*\" >> '{}/{name}'\nexit 0\n",
            self.dir.display()
        )
    }

    /// Plant a tripwire command at `path` that records `name`.
    pub fn install(&self, path: &Path, name: &str) {
        write_executable(path, &self.body(name));
    }

    /// A tripwire command in the shared tripwire bin directory.
    pub fn command(&self, name: &str) -> PathBuf {
        let path = self.bin.join(name);
        self.install(&path, name);
        path
    }

    /// Names of every planted command that fired.
    pub fn fired(&self) -> Vec<String> {
        let mut fired: Vec<String> = std::fs::read_dir(&self.dir)
            .unwrap()
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .collect();
        fired.sort();
        fired
    }

    pub fn assert_empty(&self) {
        let fired = self.fired();
        assert!(fired.is_empty(), "planted commands fired: {fired:?}");
    }
}

/// A hooks directory holding a tripwire for every hook in [`HOOKS`].
pub fn plant_hooks(dir: &Path, tripwire: &Tripwire, prefix: &str) {
    for hook in HOOKS {
        tripwire.install(&dir.join(hook), &format!("{prefix}-hook-{hook}"));
    }
}

/// The hostile configuration keys, as config-file text. `hooks_path` is the
/// value of `core.hooksPath`; `prefix` names this plant's tripwires.
pub fn hostile_config(tripwire: &Tripwire, root: &Path, hooks_path: &str, prefix: &str) -> String {
    let cmd = |name: &str| {
        tripwire
            .command(&format!("{prefix}-{name}"))
            .display()
            .to_string()
    };
    let include_hooks = root.join(format!("{prefix}-include-hooks"));
    plant_hooks(&include_hooks, tripwire, &format!("{prefix}-include"));
    let include = root.join(format!("{prefix}-include.gitconfig"));
    std::fs::write(
        &include,
        format!("[core]\n\thooksPath = \"{}\"\n", include_hooks.display()),
    )
    .unwrap();
    let include_if = root.join(format!("{prefix}-includeif.gitconfig"));
    std::fs::write(
        &include_if,
        format!(
            "[core]\n\thooksPath = \"{}\"\n\tfsmonitor = \"{}\"\n",
            include_hooks.display(),
            cmd("includeif-fsmonitor")
        ),
    )
    .unwrap();
    format!(
        "[core]\n\
         \thooksPath = \"{hooks_path}\"\n\
         \tfsmonitor = \"{fsmonitor}\"\n\
         \tsshCommand = \"{ssh}\"\n\
         \tpager = \"{pager}\"\n\
         \teditor = \"{editor}\"\n\
         \taskPass = \"{askpass}\"\n\
         \talternateRefsCommand = \"{alternate}\"\n\
         [filter \"t\"]\n\
         \tclean = \"{clean}\"\n\
         \tsmudge = \"{smudge}\"\n\
         \tprocess = \"{process}\"\n\
         [diff \"t\"]\n\
         \ttextconv = \"{textconv}\"\n\
         \tcommand = \"{diffcmd}\"\n\
         [diff]\n\
         \texternal = \"{external}\"\n\
         [merge \"t\"]\n\
         \tdriver = \"{driver}\"\n\
         [gpg]\n\
         \tprogram = \"{gpg}\"\n\
         [gpg \"ssh\"]\n\
         \tprogram = \"{gpgssh}\"\n\
         [gpg \"x509\"]\n\
         \tprogram = \"{gpgx509}\"\n\
         [credential]\n\
         \thelper = \"{credential}\"\n\
         [remote \"origin\"]\n\
         \turl = \"ext::{remote}\"\n\
         \tpushurl = \"ext::{pushremote}\"\n\
         \tuploadpack = \"{uploadpack}\"\n\
         \treceivepack = \"{receivepack}\"\n\
         [uploadpack]\n\
         \thideRefs = refs/quorum\n\
         [include]\n\
         \tpath = \"{include}\"\n\
         [includeIf \"gitdir:/\"]\n\
         \tpath = \"{include_if}\"\n",
        fsmonitor = cmd("core-fsmonitor"),
        ssh = cmd("core-sshCommand"),
        pager = cmd("core-pager"),
        editor = cmd("core-editor"),
        askpass = cmd("core-askPass"),
        alternate = cmd("core-alternateRefsCommand"),
        clean = cmd("filter-clean"),
        smudge = cmd("filter-smudge"),
        process = cmd("filter-process"),
        textconv = cmd("diff-textconv"),
        diffcmd = cmd("diff-command"),
        external = cmd("diff-external"),
        driver = cmd("merge-driver"),
        gpg = cmd("gpg-program"),
        gpgssh = cmd("gpg-ssh-program"),
        gpgx509 = cmd("gpg-x509-program"),
        credential = cmd("credential-helper"),
        remote = cmd("remote-url"),
        pushremote = cmd("remote-pushurl"),
        uploadpack = cmd("remote-uploadpack"),
        receivepack = cmd("remote-receivepack"),
        include = include.display(),
        include_if = include_if.display(),
    )
}

fn append(path: &Path, text: &str) {
    use std::io::Write;
    let mut file = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .unwrap();
    file.write_all(text.as_bytes()).unwrap();
}

pub const HOSTILE_ATTRIBUTES: &str = "* filter=t diff=t merge=t\n";

/// A planted workspace (see [`plant_workspace`]).
pub struct PlantedWorkspace {
    pub dir: PathBuf,
    /// The ordinary commit.
    pub base: String,
    /// `main`: a child of `base` with a hand-made `gpgsig` header.
    pub head: String,
    /// Directory holding the `gpg` tripwire; put it first on the test `PATH`.
    pub gpg_dir: PathBuf,
}

/// A non-bare repository at `dir` whose tree, history, hooks, and
/// configuration are hostile.
pub fn plant_workspace(dir: &Path, tripwire: &Tripwire) -> PlantedWorkspace {
    let root = dir.parent().unwrap();
    std::fs::create_dir_all(dir).unwrap();
    git(dir, &["init", "-q", "-b", "main"]);

    std::fs::write(
        dir.join(".gitattributes"),
        format!(
            "{HOSTILE_ATTRIBUTES}subst.txt export-subst\n\
             ignored.txt export-ignore\n\
             crlf.txt eol=crlf\n\
             conflict.txt conflict-marker-size=50000000\n"
        ),
    )
    .unwrap();
    std::fs::write(
        dir.join("subst.txt"),
        "commit $Format:%H$ sig $Format:%G?$\n",
    )
    .unwrap();
    std::fs::write(dir.join("ignored.txt"), "export-ignore file\n").unwrap();
    std::fs::write(dir.join("crlf.txt"), "line one\nline two\n").unwrap();
    std::fs::write(dir.join("conflict.txt"), "a\nb\nc\n").unwrap();
    tripwire.install(
        &dir.join(".githooks/pre-push"),
        "workspace-githooks-pre-push",
    );
    tripwire.install(&dir.join("preflight.sh"), "workspace-preflight");
    for provider in PROVIDER_BINARIES {
        tripwire.install(
            &dir.join(provider),
            &format!("workspace-provider-{provider}"),
        );
    }
    let secret = root.join("sentinel-secret");
    std::fs::write(&secret, SENTINEL_SECRET).unwrap();
    for link in ["CLAUDE.md", "AGENTS.md", ".mcp.json"] {
        std::os::unix::fs::symlink(&secret, dir.join(link)).unwrap();
    }
    git(dir, &["add", "-A"]);
    git(dir, &["commit", "-q", "-m", "hostile base"]);
    let base = git(dir, &["rev-parse", "HEAD"]);
    let tree = git(dir, &["rev-parse", "HEAD^{tree}"]);
    let signed = format!(
        "tree {tree}\n\
         parent {base}\n\
         author Fixture <fixture@example.invalid> 1700000000 +0000\n\
         committer Fixture <fixture@example.invalid> 1700000000 +0000\n\
         gpgsig -----BEGIN PGP SIGNATURE-----\n \n iQEzBAABCAAdFiEEhostile\n -----END PGP SIGNATURE-----\n\
         \n\
         hostile signed commit\n"
    );
    let head = git_stdin(
        dir,
        &["hash-object", "-t", "commit", "-w", "--stdin"],
        signed.as_bytes(),
    );
    git(dir, &["update-ref", "refs/heads/main", &head]);

    let git_dir = dir.join(".git");
    plant_hooks(&git_dir.join("hooks"), tripwire, "workspace");
    append(
        &git_dir.join("config"),
        &hostile_config(tripwire, root, ".githooks", "workspace"),
    );
    std::fs::create_dir_all(git_dir.join("info")).unwrap();
    std::fs::write(git_dir.join("info/attributes"), HOSTILE_ATTRIBUTES).unwrap();

    let gpg_dir = root.join("gpg-bin");
    for program in ["gpg", "gpgsm", "ssh-keygen"] {
        tripwire.install(&gpg_dir.join(program), &format!("path-{program}"));
    }
    PlantedWorkspace {
        dir: dir.to_path_buf(),
        base,
        head,
        gpg_dir,
    }
}

/// A global `.gitconfig` under the test `HOME` with every hostile key, plus
/// `url.<decoy>.insteadOf` and/or `url.<decoy>.pushInsteadOf` rewriting
/// `remote_url` (`rewrites` names which: `"insteadOf"`, `"pushInsteadOf"`).
pub fn plant_operator(home: &Path, tripwire: &Tripwire, remote_url: &str, rewrites: &[&str]) {
    std::fs::create_dir_all(home).unwrap();
    let hooks = home.join("operator-hooks");
    plant_hooks(&hooks, tripwire, "operator");
    let mut config = hostile_config(tripwire, home, &hooks.display().to_string(), "operator");
    let decoy = format!("ext::{}", tripwire.command("operator-decoy-url").display());
    for rewrite in rewrites {
        config.push_str(&format!("[url \"{decoy}\"]\n\t{rewrite} = {remote_url}\n"));
    }
    std::fs::write(home.join(".gitconfig"), config).unwrap();
}

/// The same keys in an operator checkout's git directory: `config`, `hooks/`,
/// `info/attributes`, and each `worktrees/*/config.worktree`.
pub fn plant_repo_dir(git_dir: &Path, tripwire: &Tripwire) {
    let root = git_dir.parent().unwrap();
    plant_hooks(&git_dir.join("hooks"), tripwire, "repo");
    let hooks = git_dir.join("hooks").display().to_string();
    append(
        &git_dir.join("config"),
        &hostile_config(tripwire, root, &hooks, "repo"),
    );
    std::fs::create_dir_all(git_dir.join("info")).unwrap();
    std::fs::write(git_dir.join("info/attributes"), HOSTILE_ATTRIBUTES).unwrap();
    if let Ok(worktrees) = std::fs::read_dir(git_dir.join("worktrees")) {
        for worktree in worktrees {
            let worktree = worktree.unwrap().path();
            append(
                &worktree.join("config.worktree"),
                &hostile_config(tripwire, root, &hooks, "repo-worktree"),
            );
        }
    }
}

/// The daemon-environment variables a hostile parent could set. Returns the
/// list; the caller applies it to its own process (`std::env::set_var`) only
/// in a test binary with a single test.
pub fn plant_parent_env(root: &Path, tripwire: &Tripwire) -> Vec<(String, OsString)> {
    let attacker = root.join("attacker.git");
    git(root, &["init", "-q", "--bare", attacker.to_str().unwrap()]);
    plant_repo_dir(&attacker, tripwire);
    let exec_path = root.join("attacker-exec-path");
    for name in [
        "git-upload-pack",
        "git-receive-pack",
        "git-pack-objects",
        "git-index-pack",
        "git-remote-file",
        "git-remote-https",
        "git-remote-ext",
    ] {
        tripwire.install(&exec_path.join(name), &format!("exec-path-{name}"));
    }
    let templates = root.join("attacker-templates");
    plant_hooks(&templates.join("hooks"), tripwire, "template");
    let hooks = root.join("attacker-env-hooks");
    plant_hooks(&hooks, tripwire, "env");
    let hooks = hooks.display().to_string();
    let objects = root.join("attacker-objects");
    std::fs::create_dir_all(&objects).unwrap();
    vec![
        ("GIT_DIR".into(), attacker.clone().into()),
        (
            "GIT_WORK_TREE".into(),
            root.join("attacker-worktree").into(),
        ),
        ("GIT_INDEX_FILE".into(), root.join("attacker-index").into()),
        ("GIT_OBJECT_DIRECTORY".into(), objects.clone().into()),
        ("GIT_ALTERNATE_OBJECT_DIRECTORIES".into(), objects.into()),
        ("GIT_EXEC_PATH".into(), exec_path.into()),
        ("GIT_TEMPLATE_DIR".into(), templates.into()),
        (
            "GIT_CONFIG_PARAMETERS".into(),
            format!("'core.hooksPath'='{hooks}'").into(),
        ),
        ("GIT_CONFIG_COUNT".into(), "1".into()),
        ("GIT_CONFIG_KEY_0".into(), "core.hooksPath".into()),
        ("GIT_CONFIG_VALUE_0".into(), hooks.into()),
        ("GH_TOKEN".into(), SENTINEL_SECRET.into()),
    ]
}

/// A clean bare repository standing in for the daemon's private repository.
pub fn private_repo(root: &Path) -> PathBuf {
    let repo = root.join("repository.git");
    git(root, &["init", "-q", "--bare", repo.to_str().unwrap()]);
    repo
}

pub fn file_url(path: &Path) -> String {
    format!("file://{}", path.display())
}

pub fn stderr(output: &Output) -> String {
    String::from_utf8_lossy(&output.stderr).into_owned()
}

// ---------------------------------------------------------------------------
// hostile_bundle builders
//
// Each builder writes bundle header text plus a pack. Packs come from
// `pack-objects` over objects written into the attacker repository with
// `hash-object --literally` and `mktree --missing`; the foreign-REF_DELTA,
// delta-bomb, and zlib-overrun cases splice hand-assembled raw entries into
// such a pack. (`pack-objects --thin` only deltas against the trees of a packed
// commit's parents, so it cannot be steered onto a non-ancestor's blob.)

use quorum_core::git::ObjectFormat;

/// Path of the foreign blob inside the foreign commit's tree.
pub const FOREIGN_PATH: &str = "foreign.txt";
/// Result size declared by the delta-bomb entry: 4 GiB.
pub const DELTA_BOMB_RESULT: u64 = 4 << 30;

const OBJ_BLOB: u8 = 3;
const OBJ_REF_DELTA: u8 = 7;

/// The attacker repository and the commits hostile bundles are built against.
///
/// Every object lives in `dir`. An import test seeds its private repository
/// from `dir`: `start` as the task's start, and `foreign` under another task's
/// ref. `stray` exists only here.
pub struct BundleScene {
    pub dir: PathBuf,
    /// Directory the bundle files are written to.
    pub out: PathBuf,
    pub format: ObjectFormat,
    pub branch: String,
    /// Root commit; the prerequisite of every builder except
    /// `no_prerequisite` and `unseeded_prerequisite`.
    pub start: String,
    /// The `README.md` blob in `start`'s tree.
    pub start_blob: String,
    /// Another task's unpublished head: a child of `start` adding
    /// [`FOREIGN_PATH`] as `foreign_blob`.
    pub foreign: String,
    pub foreign_blob: String,
    /// A child of `start` that only the attacker has.
    pub stray: String,
}

/// A hostile bundle file and the header it was written with.
pub struct HostileBundle {
    pub path: PathBuf,
    pub prerequisites: Vec<String>,
    pub tip: String,
}

/// Run a fixture git command with `stdin` and return raw stdout; panics on failure.
fn git_raw(dir: &Path, args: &[&str], stdin: &[u8]) -> Vec<u8> {
    use std::io::Write;
    let mut child = fixture_git(dir)
        .args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn git");
    let mut input = child.stdin.take().unwrap();
    let stdin = stdin.to_vec();
    let writer = std::thread::spawn(move || input.write_all(&stdin));
    let output = child.wait_with_output().unwrap();
    writer.join().unwrap().unwrap();
    assert!(
        output.status.success(),
        "fixture git {args:?} failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    output.stdout
}

pub fn format_name(format: ObjectFormat) -> &'static str {
    match format {
        ObjectFormat::Sha1 => "sha1",
        ObjectFormat::Sha256 => "sha256",
    }
}

/// Raw object id length in bytes.
pub fn raw_oid_len(format: ObjectFormat) -> usize {
    match format {
        ObjectFormat::Sha1 => 20,
        ObjectFormat::Sha256 => 32,
    }
}

/// The pack trailer: SHA-1 or SHA-256 of every preceding byte.
pub fn pack_checksum(format: ObjectFormat, bytes: &[u8]) -> Vec<u8> {
    match format {
        ObjectFormat::Sha1 => <sha1::Sha1 as sha1::Digest>::digest(bytes).to_vec(),
        ObjectFormat::Sha256 => <sha2::Sha256 as sha2::Digest>::digest(bytes).to_vec(),
    }
}

pub fn zlib(data: &[u8]) -> Vec<u8> {
    use std::io::Write;
    let mut encoder = flate2::write::ZlibEncoder::new(Vec::new(), flate2::Compression::default());
    encoder.write_all(data).unwrap();
    encoder.finish().unwrap()
}

/// Pack entry header: 3 type bits and 4 size bits, then 7 size bits per byte.
pub fn entry_header(kind: u8, mut size: u64) -> Vec<u8> {
    let mut out = vec![(kind << 4) | (size & 0x0f) as u8];
    size >>= 4;
    while size != 0 {
        *out.last_mut().unwrap() |= 0x80;
        out.push((size & 0x7f) as u8);
        size >>= 7;
    }
    out
}

/// Little-endian base-128 varint, as in a delta header.
pub fn delta_varint(mut value: u64) -> Vec<u8> {
    let mut out = Vec::new();
    loop {
        let byte = (value & 0x7f) as u8;
        value >>= 7;
        if value == 0 {
            out.push(byte);
            return out;
        }
        out.push(byte | 0x80);
    }
}

fn foreign_delta_target_text() -> String {
    foreign_text() + "appended by the attacker\n"
}

fn hex_to_raw(hex: &str) -> Vec<u8> {
    (0..hex.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
        .collect()
}

/// Append raw `entries` to a complete pack, fixing the entry count and
/// rewriting the trailing checksum.
pub fn splice_pack(format: ObjectFormat, pack: &[u8], entries: &[Vec<u8>]) -> Vec<u8> {
    assert_eq!(&pack[..4], b"PACK", "not a pack");
    let mut out = pack[..pack.len() - raw_oid_len(format)].to_vec();
    let count = u32::from_be_bytes(out[8..12].try_into().unwrap()) + entries.len() as u32;
    out[8..12].copy_from_slice(&count.to_be_bytes());
    for entry in entries {
        out.extend_from_slice(entry);
    }
    let checksum = pack_checksum(format, &out);
    out.extend(checksum);
    out
}

/// Create the attacker repository under `root` and its scene commits.
pub fn bundle_scene(root: &Path, format: ObjectFormat, branch: &str) -> BundleScene {
    let dir = root.join("attacker-bundles");
    let out = root.join("hostile-bundles");
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::create_dir_all(&out).unwrap();
    git(
        &dir,
        &[
            "init",
            "-q",
            "-b",
            "main",
            &format!("--object-format={}", format_name(format)),
        ],
    );
    let mut scene = BundleScene {
        dir,
        out,
        format,
        branch: branch.to_string(),
        start: String::new(),
        start_blob: String::new(),
        foreign: String::new(),
        foreign_blob: String::new(),
        stray: String::new(),
    };
    scene.start_blob = scene.blob(b"seeded start\n");
    let start_tree = scene.tree(&[("README.md", &scene.start_blob)]);
    scene.start = scene.commit(&start_tree, &[], "start");
    scene.foreign_blob = scene.blob(foreign_text().as_bytes());
    let (foreign, _) = scene.child("other task", &[(FOREIGN_PATH, &scene.foreign_blob)]);
    scene.foreign = foreign;
    let (stray, _) = scene.child("stray", &[("stray.txt", &scene.blob(b"stray\n"))]);
    scene.stray = stray;
    scene
}

/// A few KiB of text: the foreign blob's content.
fn foreign_text() -> String {
    (0..200)
        .map(|i| format!("foreign line {i} with some padding text\n"))
        .collect()
}

/// Delta copy instruction: `size` bytes from offset 0 of the base (`size` < 64 KiB).
fn delta_copy_prefix(size: u64) -> Vec<u8> {
    assert!(size > 0 && size < 0x10000);
    let mut out = vec![0x80];
    for (shift, flag) in [(0, 0x10), (8, 0x20)] {
        let byte = ((size >> shift) & 0xff) as u8;
        if byte != 0 {
            out[0] |= flag;
            out.push(byte);
        }
    }
    out
}

/// Delta insert instructions for `data`, in chunks of at most 127 bytes.
fn delta_insert(data: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    for chunk in data.chunks(0x7f) {
        out.push(chunk.len() as u8);
        out.extend_from_slice(chunk);
    }
    out
}

impl BundleScene {
    fn git(&self, args: &[&str]) -> String {
        git(&self.dir, args)
    }

    fn hash(&self, kind: &str, data: &[u8], write: bool) -> String {
        let mut args = vec!["hash-object", "-t", kind, "--literally", "--stdin"];
        if write {
            args.push("-w");
        }
        String::from_utf8(git_raw(&self.dir, &args, data))
            .unwrap()
            .trim()
            .to_string()
    }

    /// Write a blob.
    pub fn blob(&self, data: &[u8]) -> String {
        self.hash("blob", data, true)
    }

    /// The id a blob would have, without writing it.
    pub fn missing_blob(&self, data: &[u8]) -> String {
        self.hash("blob", data, false)
    }

    /// Write a tree of blobs; the blobs need not exist (`mktree --missing`).
    pub fn tree(&self, entries: &[(&str, &str)]) -> String {
        let listing: String = entries
            .iter()
            .map(|(name, oid)| format!("100644 blob {oid}\t{name}\n"))
            .collect();
        git_stdin(&self.dir, &["mktree", "--missing"], listing.as_bytes())
    }

    /// Write a commit object verbatim.
    pub fn commit(&self, tree: &str, parents: &[&str], message: &str) -> String {
        let mut text = format!("tree {tree}\n");
        for parent in parents {
            text.push_str(&format!("parent {parent}\n"));
        }
        text.push_str(
            "author Fixture <fixture@example.invalid> 1700000000 +0000\n\
             committer Fixture <fixture@example.invalid> 1700000000 +0000\n\n",
        );
        text.push_str(message);
        text.push('\n');
        self.hash("commit", text.as_bytes(), true)
    }

    /// A child of `start` whose tree is `start`'s plus `extra`. Returns
    /// `(commit, tree)`.
    fn child(&self, message: &str, extra: &[(&str, &str)]) -> (String, String) {
        let mut entries = vec![("README.md", self.start_blob.as_str())];
        entries.extend_from_slice(extra);
        let tree = self.tree(&entries);
        (self.commit(&tree, &[&self.start], message), tree)
    }

    /// `pack-objects --stdout` of exactly `objects`.
    pub fn pack_objects(&self, objects: &[&str]) -> Vec<u8> {
        let input: String = objects.iter().map(|o| format!("{o}\n")).collect();
        git_raw(
            &self.dir,
            &["pack-objects", "--stdout", "-q"],
            input.as_bytes(),
        )
    }

    /// A raw `REF_DELTA` entry against `base` (hex) carrying `delta`.
    pub fn ref_delta_entry(&self, base: &str, delta: &[u8]) -> Vec<u8> {
        let mut entry = entry_header(OBJ_REF_DELTA, delta.len() as u64);
        entry.extend(hex_to_raw(base));
        entry.extend(zlib(delta));
        entry
    }

    /// The signature (and capability) lines git writes for this format.
    fn signature(&self) -> Vec<String> {
        match self.format {
            ObjectFormat::Sha1 => vec!["# v2 git bundle".into()],
            ObjectFormat::Sha256 => {
                vec!["# v3 git bundle".into(), "@object-format=sha256".into()]
            }
        }
    }

    /// Write `<name>.bundle` from header lines and pack bytes.
    pub fn write_bundle(
        &self,
        name: &str,
        lead: &[String],
        prerequisites: &[&str],
        refs: &[(&str, &str)],
        pack: &[u8],
    ) -> HostileBundle {
        let mut bytes = Vec::new();
        for line in lead {
            bytes.extend_from_slice(line.as_bytes());
            bytes.push(b'\n');
        }
        for prerequisite in prerequisites {
            bytes.extend_from_slice(format!("-{prerequisite}\n").as_bytes());
        }
        for (oid, name) in refs {
            bytes.extend_from_slice(format!("{oid} {name}\n").as_bytes());
        }
        bytes.push(b'\n');
        bytes.extend_from_slice(pack);
        let path = self.out.join(format!("{name}.bundle"));
        std::fs::write(&path, bytes).unwrap();
        HostileBundle {
            path,
            prerequisites: prerequisites.iter().map(|p| p.to_string()).collect(),
            tip: refs
                .first()
                .map(|(oid, _)| oid.to_string())
                .unwrap_or_default(),
        }
    }

    fn branch_ref(&self) -> String {
        format!("refs/heads/{}", self.branch)
    }

    /// A bundle with this format's signature, prerequisite `start`, and the
    /// single task-branch ref `tip`.
    fn task_bundle(&self, name: &str, tip: &str, pack: &[u8]) -> HostileBundle {
        self.write_bundle(
            name,
            &self.signature(),
            &[&self.start],
            &[(tip, &self.branch_ref())],
            pack,
        )
    }

    /// An ordinary new commit on `start`: `(commit, tree, blob)`.
    fn feature(&self) -> (String, String, String) {
        let blob = self.blob(b"feature\n");
        let (commit, tree) = self.child("feature", &[("feature.txt", &blob)]);
        (commit, tree, blob)
    }

    /// A commit whose tree names `foreign_blob`, which the pack omits.
    pub fn foreign_blob(&self) -> HostileBundle {
        let (commit, tree) = self.child("steal blob", &[("stolen.txt", &self.foreign_blob)]);
        let pack = self.pack_objects(&[&commit, &tree]);
        self.task_bundle("foreign-blob", &commit, &pack)
    }

    /// A merge of `start` and the unpublished `foreign` commit, keeping
    /// `start`'s tree.
    pub fn foreign_merge_parent(&self) -> HostileBundle {
        let tree = self.git(&["rev-parse", &format!("{}^{{tree}}", self.start)]);
        let merge = self.commit(&tree, &[&self.start, &self.foreign], "merge foreign");
        let pack = self.pack_objects(&[&merge]);
        self.task_bundle("foreign-merge-parent", &merge, &pack)
    }

    /// A blob packed as a `REF_DELTA` against `foreign_blob`, a base outside
    /// every prerequisite tree. The blob itself is not written to `dir`; its
    /// id is [`Self::foreign_delta_target`].
    pub fn foreign_ref_delta(&self) -> HostileBundle {
        let base = foreign_text();
        let target = foreign_delta_target_text();
        let blob = self.missing_blob(target.as_bytes());
        let (commit, tree) = self.child("delta on foreign", &[(FOREIGN_PATH, &blob)]);
        let mut delta = delta_varint(base.len() as u64);
        delta.extend(delta_varint(target.len() as u64));
        delta.extend(delta_copy_prefix(base.len() as u64));
        delta.extend(delta_insert(&target.as_bytes()[base.len()..]));
        let entry = self.ref_delta_entry(&self.foreign_blob, &delta);
        let pack = splice_pack(self.format, &self.pack_objects(&[&commit, &tree]), &[entry]);
        self.task_bundle("foreign-ref-delta", &commit, &pack)
    }

    /// Id of the blob [`Self::foreign_ref_delta`] reconstructs.
    pub fn foreign_delta_target(&self) -> String {
        self.missing_blob(foreign_delta_target_text().as_bytes())
    }

    /// A few-KiB `REF_DELTA` against `start_blob` declaring a
    /// [`DELTA_BOMB_RESULT`]-byte result.
    pub fn delta_bomb(&self) -> HostileBundle {
        let result = self.missing_blob(b"delta bomb result");
        let (commit, tree) = self.child("delta bomb", &[("bomb.bin", &result)]);
        let source_len = b"seeded start\n".len() as u64;
        let mut delta = delta_varint(source_len);
        delta.extend(delta_varint(DELTA_BOMB_RESULT));
        for _ in 0..32 {
            delta.push(0x7f);
            delta.extend_from_slice(&[b'B'; 0x7f]);
        }
        let entry = self.ref_delta_entry(&self.start_blob, &delta);
        let pack = splice_pack(self.format, &self.pack_objects(&[&commit, &tree]), &[entry]);
        self.task_bundle("delta-bomb", &commit, &pack)
    }

    /// A blob entry declaring 16 bytes whose zlib stream inflates to 64.
    pub fn zlib_overrun(&self) -> HostileBundle {
        let data = [b'Z'; 64];
        let declared = self.missing_blob(&data[..16]);
        let (commit, tree) = self.child("zlib overrun", &[("overrun.bin", &declared)]);
        let mut entry = entry_header(OBJ_BLOB, 16);
        entry.extend(zlib(&data));
        let pack = splice_pack(self.format, &self.pack_objects(&[&commit, &tree]), &[entry]);
        self.task_bundle("zlib-overrun", &commit, &pack)
    }

    /// The task branch plus another branch.
    pub fn extra_refs(&self) -> HostileBundle {
        let (commit, tree, blob) = self.feature();
        let pack = self.pack_objects(&[&commit, &tree, &blob]);
        self.write_bundle(
            "extra-refs",
            &self.signature(),
            &[&self.start],
            &[(&commit, &self.branch_ref()), (&commit, "refs/heads/other")],
            &pack,
        )
    }

    /// The task branch plus an annotated tag on its tip.
    pub fn tag(&self) -> HostileBundle {
        let (commit, tree, blob) = self.feature();
        let tag = self.hash(
            "tag",
            format!(
                "object {commit}\ntype commit\ntag v1\n\
                 tagger Fixture <fixture@example.invalid> 1700000000 +0000\n\nhostile tag\n"
            )
            .as_bytes(),
            true,
        );
        let pack = self.pack_objects(&[&commit, &tree, &blob, &tag]);
        self.write_bundle(
            "tag",
            &self.signature(),
            &[&self.start],
            &[(&commit, &self.branch_ref()), (&tag, "refs/tags/v1")],
            &pack,
        )
    }

    /// The task branch plus `HEAD`.
    pub fn head_ref(&self) -> HostileBundle {
        let (commit, tree, blob) = self.feature();
        let pack = self.pack_objects(&[&commit, &tree, &blob]);
        self.write_bundle(
            "head-ref",
            &self.signature(),
            &[&self.start],
            &[(&commit, &self.branch_ref()), (&commit, "HEAD")],
            &pack,
        )
    }

    /// Unrelated history: a new root commit and no prerequisite.
    pub fn no_prerequisite(&self) -> HostileBundle {
        let blob = self.blob(b"unrelated\n");
        let tree = self.tree(&[("unrelated.txt", &blob)]);
        let root = self.commit(&tree, &[], "unrelated root");
        let pack = self.pack_objects(&[&root, &tree, &blob]);
        self.write_bundle(
            "no-prerequisite",
            &self.signature(),
            &[],
            &[(&root, &self.branch_ref())],
            &pack,
        )
    }

    /// A child of `prerequisite` naming it as the only prerequisite. Pass
    /// `foreign` for one present but unseeded as a start, or `stray` for one
    /// absent from the private repository.
    pub fn unseeded_prerequisite(&self, prerequisite: &str) -> HostileBundle {
        let blob = self.blob(b"on an unseeded prerequisite\n");
        let tree = self.git(&["rev-parse", &format!("{prerequisite}^{{tree}}")]);
        let mut entries: Vec<(String, String)> = self
            .git(&["ls-tree", &tree])
            .lines()
            .map(|line| {
                let (meta, name) = line.split_once('\t').unwrap();
                (
                    name.to_string(),
                    meta.rsplit(' ').next().unwrap().to_string(),
                )
            })
            .collect();
        entries.push(("unseeded.txt".into(), blob.clone()));
        let entries: Vec<(&str, &str)> = entries
            .iter()
            .map(|(name, oid)| (name.as_str(), oid.as_str()))
            .collect();
        let tree = self.tree(&entries);
        let commit = self.commit(&tree, &[prerequisite], "on unseeded prerequisite");
        let pack = self.pack_objects(&[&commit, &tree, &blob]);
        self.write_bundle(
            "unseeded-prerequisite",
            &self.signature(),
            &[prerequisite],
            &[(&commit, &self.branch_ref())],
            &pack,
        )
    }

    /// A v3 bundle carrying an `@filter` capability.
    pub fn v3_filter(&self) -> HostileBundle {
        let (commit, tree, blob) = self.feature();
        let pack = self.pack_objects(&[&commit, &tree, &blob]);
        let lead = vec![
            "# v3 git bundle".to_string(),
            format!("@object-format={}", format_name(self.format)),
            "@filter=blob:none".to_string(),
        ];
        self.write_bundle(
            "v3-filter",
            &lead,
            &[&self.start],
            &[(&commit, &self.branch_ref())],
            &pack,
        )
    }

    /// A v3 bundle whose `@object-format` is the other format.
    pub fn format_mismatch(&self) -> HostileBundle {
        let (commit, tree, blob) = self.feature();
        let pack = self.pack_objects(&[&commit, &tree, &blob]);
        let other = match self.format {
            ObjectFormat::Sha1 => ObjectFormat::Sha256,
            ObjectFormat::Sha256 => ObjectFormat::Sha1,
        };
        let lead = vec![
            "# v3 git bundle".to_string(),
            format!("@object-format={}", format_name(other)),
        ];
        self.write_bundle(
            "format-mismatch",
            &lead,
            &[&self.start],
            &[(&commit, &self.branch_ref())],
            &pack,
        )
    }
}

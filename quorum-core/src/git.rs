//! Shared Git process construction.
//!
//! [`git_command`] is the legacy constructor every daemon Git call uses today.
//! [`HardenedGit`], [`LocalGit`], and [`TransportGit`] are the hardened
//! profiles from the sandboxed-workspace specification ("Hardened git
//! invocation"): a cleared environment, `--git-dir` only, a daemon-owned empty
//! working directory, a fixed `-c` list, and `--end-of-options` before data.
//! [`EmptyDir`] and [`process_empty_dir`] provide the empty working directory
//! and nonexistent `GIT_DIR` for repository-less git (EMPTY-DIR rows);
//! `tasks::validate_target_branch` (E11) is the first caller ported to the
//! local profile.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::ffi::{OsStr, OsString};
use std::io::{ErrorKind, Read, Write};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use crate::error::{QuorumError, Result};

/// Command-line configuration every [`git_command`] carries, in order.
///
/// - `core.fsmonitor=false`: a repository-local fsmonitor daemon can be hung or
///   misconfigured, so Quorum-owned git stays bounded.
/// - `core.hooksPath=/dev/null`: no repository, worktree, or operator hook
///   runs. A literal empty value resolves hooks to `/<hook>` at the filesystem
///   root; `/dev/null/<hook>` can never exist.
/// - `protocol.allow=never` plus explicit allows for `file` and the transport
///   schemes [`remote_url_scheme`] accepts (`https`, `ssh`). `ext` and `fd`
///   stay refused.
/// - Signing and signature-verification programs set to `false`, so no
///   configured gpg/ssh/x509 program runs.
pub const GIT_COMMAND_CONFIG: &[&str] = &[
    "core.fsmonitor=false",
    "core.hooksPath=/dev/null",
    "protocol.allow=never",
    "protocol.file.allow=always",
    "protocol.https.allow=always",
    "protocol.ssh.allow=always",
    "gpg.program=false",
    "gpg.ssh.program=false",
    "gpg.x509.program=false",
];

/// Construct a Git command with the shared [`GIT_COMMAND_CONFIG`] overrides:
/// filesystem monitoring and hooks disabled, the protocol allowlist, and
/// signing programs set to `false`. Applies in every workspace mode.
pub fn git_command(bin: impl AsRef<OsStr>) -> Command {
    let mut command = Command::new(bin);
    for setting in GIT_COMMAND_CONFIG {
        command.arg("-c").arg(setting);
    }
    command
}

/// Set `GIT_ATTR_SOURCE` on `command` to the empty tree of `format`, so git
/// reads no `.gitattributes` from the working tree or index. For callers that
/// do not check out files; a checkout needs the tree's own attributes.
pub fn set_empty_attr_source(command: &mut Command, format: ObjectFormat) -> &mut Command {
    command.env("GIT_ATTR_SOURCE", format.empty_tree())
}

/// Lowest git release the hardened constructor supports. `GIT_ATTR_SOURCE`
/// arrived in 2.41 and `merge-tree --write-tree` with an attribute source was
/// unreliable before 2.43.
pub const GIT_FLOOR: GitVersion = GitVersion {
    major: 2,
    minor: 43,
    patch: 0,
};
/// The empty tree in a SHA-1 repository.
pub const EMPTY_TREE_SHA1: &str = "4b825dc642cb6eb9a060e54bf8d69288fbee4904";
/// The empty tree in a SHA-256 repository.
pub const EMPTY_TREE_SHA256: &str =
    "6ef19b41225c5369f1c104d45d8d85efa9b057b53b14b4b9b939dd74decc5321";
/// Total `.gitattributes` input [`AttrTree::sanitized`] reads before it falls
/// back to the empty tree.
pub const ATTR_TREE_INPUT_LIMIT: u64 = 1024 * 1024;
/// Number of `.gitattributes` files [`AttrTree::sanitized`] reads before it
/// falls back to the empty tree. Bounds the `hash-object`/`mktree` processes.
pub const ATTR_TREE_FILE_LIMIT: usize = 256;
/// Number of directories (one `mktree` each) [`AttrTree::sanitized`] builds
/// before it falls back to the empty tree.
pub const ATTR_TREE_DIR_LIMIT: usize = 1024;
/// Output bound for the tree listing [`AttrTree::sanitized`] reads.
const ATTR_TREE_LISTING_LIMIT: usize = 16 * 1024 * 1024;
/// One deadline for every process [`AttrTree::sanitized`] runs.
const ATTR_TREE_TIMEOUT: Duration = Duration::from_secs(60);
const VERSION_TIMEOUT: Duration = Duration::from_secs(30);
const STARTUP_TIMEOUT: Duration = Duration::from_secs(30);
const STARTUP_OUTPUT_LIMIT: usize = 64 * 1024;
/// Git ignores `.gitattributes` lines longer than this.
const ATTR_MAX_LINE_LENGTH: usize = 2048;
const ATTR_BLANK: &[u8] = b" \t\r\n";
/// Variables the `inherit` transport profile copies from the daemon, besides
/// every `LC_*`. Never tokens, `QUORUM_*`, or any `GIT_*`.
const INHERIT_ALLOWLIST: &[&str] = &[
    "PATH",
    "HOME",
    "USER",
    "LOGNAME",
    "TMPDIR",
    "LANG",
    "SSH_AUTH_SOCK",
];
/// Subcommands that produce diffs and therefore always get
/// `--no-ext-diff --no-textconv --no-color`.
const DIFF_SUBCOMMANDS: &[&str] = &["diff", "diff-tree", "diff-index", "show", "log"];

/// Object format of the repository a [`LocalGit`] or [`TransportGit`] names.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ObjectFormat {
    Sha1,
    Sha256,
}

impl ObjectFormat {
    pub fn empty_tree(self) -> &'static str {
        match self {
            ObjectFormat::Sha1 => EMPTY_TREE_SHA1,
            ObjectFormat::Sha256 => EMPTY_TREE_SHA256,
        }
    }

    fn hex_len(self) -> usize {
        match self {
            ObjectFormat::Sha1 => 40,
            ObjectFormat::Sha256 => 64,
        }
    }
}

/// Workspace mode that decides how the git floor is enforced at startup.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WorkspaceMode {
    /// Below the floor: a warning, and startup continues (best-effort hardening).
    LinkedWorktree,
    /// Below the floor: startup fails with exit 2.
    Clone,
}

/// Which configuration files the transport profile reads.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TransportConfig {
    /// The operator's global and system git configuration (credential
    /// helpers, SSH configuration), guarded against URL rewriting.
    Inherit,
    /// No configuration outside the repository named by `--git-dir`.
    Hermetic,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct GitVersion {
    pub major: u32,
    pub minor: u32,
    pub patch: u32,
}

impl GitVersion {
    /// Parse `git --version` output such as `git version 2.43.0` or
    /// `git version 2.39.5 (Apple Git-154)`.
    pub fn parse(output: &str) -> Option<Self> {
        let version = output.trim().strip_prefix("git version ")?;
        let version = version.split_whitespace().next()?;
        let mut parts = version.split('.');
        let number = |part: Option<&str>| -> Option<u32> {
            let digits: String = part?.chars().take_while(char::is_ascii_digit).collect();
            digits.parse().ok()
        };
        let major = number(parts.next())?;
        let minor = number(parts.next())?;
        let patch = number(parts.next()).unwrap_or(0);
        Some(GitVersion {
            major,
            minor,
            patch,
        })
    }
}

impl std::fmt::Display for GitVersion {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}.{}.{}", self.major, self.minor, self.patch)
    }
}

/// Validate a full object name: 40 or 64 lowercase hex characters.
pub fn validate_sha(sha: &str) -> Result<()> {
    if (sha.len() == 40 || sha.len() == 64)
        && sha.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
    {
        Ok(())
    } else {
        Err(QuorumError::Usage(format!("invalid object name {sha:?}")))
    }
}

/// Validate a full ref name (`refs/...`) with git's `check-ref-format` rules,
/// in Rust, before it reaches git.
pub fn validate_ref_name(name: &str) -> Result<()> {
    let invalid = || QuorumError::Usage(format!("invalid ref name {name:?}"));
    if name.len() > 1024 || !name.starts_with("refs/") {
        return Err(invalid());
    }
    if name.ends_with('/')
        || name.ends_with('.')
        || name.contains("..")
        || name.contains("@{")
        || name.contains("//")
    {
        return Err(invalid());
    }
    if name.chars().any(|c| {
        c.is_ascii_control() || matches!(c, ' ' | '~' | '^' | ':' | '?' | '*' | '[' | '\\')
    }) {
        return Err(invalid());
    }
    for component in name.split('/') {
        if component.is_empty() || component.starts_with('.') || component.ends_with(".lock") {
            return Err(invalid());
        }
    }
    Ok(())
}

/// Validate one `git_fsck_ignore` entry: an fsck message ID such as
/// `missingEmail` (ASCII letters and digits, at most 64 bytes). `skipList`
/// names a file, not a message, and is refused. Git skips an unknown ID with
/// a warning, so a typo never disables a check.
pub fn validate_fsck_msg_id(id: &str) -> Result<()> {
    if id.is_empty()
        || id.len() > 64
        || !id.bytes().all(|b| b.is_ascii_alphanumeric())
        || id.eq_ignore_ascii_case("skipList")
    {
        return Err(QuorumError::Usage(format!(
            "git_fsck_ignore: invalid fsck message ID {id:?}"
        )));
    }
    Ok(())
}

/// Validate `remote_url` and return the protocol scheme it uses.
///
/// Accepts `https://`, `ssh://`, scp-like `user@host:path`, and `file://`.
/// Rejects transport-helper syntax (`<name>::`), a leading `-`, control
/// characters, and embedded credentials.
pub fn remote_url_scheme(url: &str) -> Result<&'static str> {
    let reject = |why: &str| Err(QuorumError::Usage(format!("remote_url {url:?}: {why}")));
    if url.is_empty() || url.starts_with('-') {
        return reject("must be a URL");
    }
    if url.chars().any(char::is_control) {
        return reject("contains control characters");
    }
    if let Some(index) = url.find("::") {
        if url[..index]
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'+' | b'-' | b'.'))
        {
            return reject("transport-helper syntax is not allowed");
        }
    }
    let authority = |rest: &str| rest.split('/').next().unwrap_or("").to_string();
    if let Some(rest) = url.strip_prefix("https://") {
        let authority = authority(rest);
        if authority.is_empty() {
            return reject("has no host");
        }
        if authority.contains('@') {
            return reject("embeds credentials");
        }
        return Ok("https");
    }
    if let Some(rest) = url.strip_prefix("ssh://") {
        let authority = authority(rest);
        if authority.is_empty() {
            return reject("has no host");
        }
        if let Some((userinfo, _)) = authority.rsplit_once('@') {
            if userinfo.contains(':') {
                return reject("embeds credentials");
            }
        }
        return Ok("ssh");
    }
    if let Some(rest) = url.strip_prefix("file://") {
        if !rest.starts_with('/') {
            return reject("file URL must name an absolute path");
        }
        return Ok("file");
    }
    if url.contains("://") {
        return reject("unsupported scheme");
    }
    // scp-like: [user@]host:path, where the host part has no '/'.
    match url.split_once(':') {
        Some((host, path)) if !host.is_empty() && !host.contains('/') && !path.is_empty() => {
            if path.split('/').next().unwrap_or("").contains('@') {
                return reject("embeds credentials");
            }
            Ok("ssh")
        }
        _ => reject("unsupported scheme"),
    }
}

/// The origin (`https://host[:port]/`) of an `https` remote URL, the scope
/// of the credential header [`credential_config_env`] builds. Refuses every
/// other scheme and every URL [`remote_url_scheme`] refuses (exit 2).
pub fn https_origin(remote_url: &str) -> Result<String> {
    let reject = |why: &str| {
        Err(QuorumError::Usage(format!(
            "remote_url {remote_url:?}: {why}"
        )))
    };
    if remote_url_scheme(remote_url)? != "https" {
        return reject("credentials attach only to https remotes");
    }
    let authority = remote_url["https://".len()..]
        .split('/')
        .next()
        .unwrap_or("");
    if authority
        .bytes()
        .any(|b| matches!(b, b'?' | b'#' | b'\\') || b.is_ascii_whitespace())
    {
        return reject("has an invalid host");
    }
    Ok(format!("https://{}/", authority.to_ascii_lowercase()))
}

/// Environment-only git configuration that authenticates one child against
/// `origin` (as returned by [`https_origin`]) with `token`:
///
/// - entry 0 resets `credential.helper` to empty, so no operator or global
///   helper (and no `~/.git-credentials` store) is consulted;
/// - entry 1 sets `http.<origin>.extraHeader` to
///   `Authorization: Basic base64("x-access-token:" + token)`, scoped to the
///   origin;
/// - entry 2 sets `http.followRedirects=false`: git rewrites its base URL after
///   a followed redirect and would send the header to the new host.
///
/// Returned as `GIT_CONFIG_COUNT` / `GIT_CONFIG_KEY_<n>` / `GIT_CONFIG_VALUE_<n>`
/// pairs numbered from 0. The token never reaches argv, a URL, or a config
/// file. Refuses a non-origin, an empty token, or a token with control
/// characters (exit 2).
pub fn credential_config_env(origin: &str, token: &str) -> Result<Vec<(OsString, OsString)>> {
    if https_origin(origin)? != origin {
        return Err(QuorumError::Usage(format!(
            "{origin:?} is not an https origin (https://host[:port]/)"
        )));
    }
    let mut env = Vec::new();
    append_config_env(&mut env, &credential_config(origin, token)?.0);
    Ok(env)
}

/// The [`credential_config_env`] entries for `origin`, unvalidated.
fn credential_config(origin: &str, token: &str) -> Result<CredentialConfig> {
    if token.is_empty() || token.chars().any(char::is_control) {
        return Err(QuorumError::Usage(
            "credential token must be non-empty without control characters".into(),
        ));
    }
    let basic = base64_encode(format!("x-access-token:{token}").as_bytes());
    Ok(CredentialConfig(vec![
        ("credential.helper".into(), String::new()),
        (
            format!("http.{origin}.extraHeader"),
            format!("Authorization: Basic {basic}"),
        ),
        ("http.followRedirects".into(), "false".into()),
    ]))
}

/// Append `entries` to `env` as `GIT_CONFIG_KEY_<n>`/`GIT_CONFIG_VALUE_<n>`,
/// numbered after any `GIT_CONFIG_COUNT` entries `env` already carries, and
/// set `GIT_CONFIG_COUNT` to the new total.
///
/// # Panics
/// If `env` carries a `GIT_CONFIG_COUNT` that is not a count: the profile
/// environment is daemon-built, so that is a construction bug.
fn append_config_env(env: &mut Vec<(OsString, OsString)>, entries: &[(String, String)]) {
    let existing = env.iter().position(|(key, _)| key == "GIT_CONFIG_COUNT");
    let start = existing.map_or(0, |index| {
        env[index]
            .1
            .to_str()
            .and_then(|count| count.parse::<usize>().ok())
            .expect("profile GIT_CONFIG_COUNT is a count")
    });
    for (offset, (key, value)) in entries.iter().enumerate() {
        let n = start + offset;
        env.push((format!("GIT_CONFIG_KEY_{n}").into(), key.into()));
        env.push((format!("GIT_CONFIG_VALUE_{n}").into(), value.into()));
    }
    let count = OsString::from((start + entries.len()).to_string());
    match existing {
        Some(index) => env[index].1 = count,
        None => env.push(("GIT_CONFIG_COUNT".into(), count)),
    }
}

/// Standard base64 with padding (RFC 4648 §4).
fn base64_encode(input: &[u8]) -> String {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
    for chunk in input.chunks(3) {
        let bytes = [
            chunk[0],
            *chunk.get(1).unwrap_or(&0),
            *chunk.get(2).unwrap_or(&0),
        ];
        let group = (u32::from(bytes[0]) << 16) | (u32::from(bytes[1]) << 8) | u32::from(bytes[2]);
        for i in 0..4 {
            if i <= chunk.len() {
                out.push(char::from(ALPHABET[(group >> (18 - 6 * i)) as usize & 63]));
            } else {
                out.push('=');
            }
        }
    }
    out
}

/// Credential configuration entries attached to a [`TransportGit`]. `Debug`
/// redacts the values: they carry the token.
#[derive(Clone)]
struct CredentialConfig(Vec<(String, String)>);

impl std::fmt::Debug for CredentialConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_list()
            .entries(self.0.iter().map(|(key, _)| (key, "<redacted>")))
            .finish()
    }
}

/// Startup context shared by every hardened git command: the git binary, the
/// daemon state directory, and the environment captured from the daemon.
#[derive(Clone, Debug)]
pub struct HardenedGit {
    git_bin: PathBuf,
    state_dir: PathBuf,
    path: Option<OsString>,
    inherit_env: Vec<(OsString, OsString)>,
    version: GitVersion,
    floor_warning: Option<String>,
}

impl HardenedGit {
    /// Startup checks, applied wherever the constructors run: creates or
    /// verifies `<state dir>/empty` and `<state dir>/empty-hooks` (mode 0500,
    /// empty), then checks `git --version` against [`GIT_FLOOR`].
    ///
    /// Below the floor, [`WorkspaceMode::Clone`] fails with exit 2 and
    /// [`WorkspaceMode::LinkedWorktree`] records a warning (see
    /// [`HardenedGit::floor_warning`]) for the caller to log.
    pub fn startup(
        git_bin: impl Into<PathBuf>,
        state_dir: impl Into<PathBuf>,
        mode: WorkspaceMode,
    ) -> Result<Self> {
        Self::startup_with_env(git_bin, state_dir, mode, std::env::vars_os())
    }

    /// [`HardenedGit::startup`] with an explicit daemon environment snapshot.
    pub fn startup_with_env(
        git_bin: impl Into<PathBuf>,
        state_dir: impl Into<PathBuf>,
        mode: WorkspaceMode,
        parent_env: impl IntoIterator<Item = (OsString, OsString)>,
    ) -> Result<Self> {
        let mut git = Self::unchecked(git_bin.into(), state_dir.into(), parent_env);
        prepare_empty_dir(&git.empty_dir())?;
        prepare_empty_dir(&git.hooks_dir())?;
        let output = git
            .base_command(ObjectFormat::Sha1.empty_tree(), "file", false)
            .arg("--version")
            .output_bounded(None, STARTUP_OUTPUT_LIMIT, VERSION_TIMEOUT)?;
        let stdout = String::from_utf8_lossy(&output.stdout);
        if !output.status.success() {
            return Err(QuorumError::Io(format!(
                "git --version failed: {}",
                String::from_utf8_lossy(&output.stderr).trim()
            )));
        }
        git.version = GitVersion::parse(&stdout).ok_or_else(|| {
            QuorumError::Io(format!("unrecognized git --version output {stdout:?}"))
        })?;
        if git.version < GIT_FLOOR {
            let found = git.version;
            match mode {
                WorkspaceMode::Clone => {
                    return Err(QuorumError::Usage(format!(
                        "git {found} is below the required floor {}.{} for clone workspace mode",
                        GIT_FLOOR.major, GIT_FLOOR.minor
                    )));
                }
                WorkspaceMode::LinkedWorktree => {
                    git.floor_warning = Some(format!(
                        "git {found} is below the hardened-git floor {}.{}; attribute isolation \
                         is inactive",
                        GIT_FLOOR.major, GIT_FLOOR.minor
                    ));
                }
            }
        }
        Ok(git)
    }

    fn unchecked(
        git_bin: PathBuf,
        state_dir: PathBuf,
        parent_env: impl IntoIterator<Item = (OsString, OsString)>,
    ) -> Self {
        let mut path = None;
        let mut inherit_env = Vec::new();
        for (key, value) in parent_env {
            if key == "PATH" {
                path = Some(value.clone());
            }
            let allowed = key
                .to_str()
                .is_some_and(|key| INHERIT_ALLOWLIST.contains(&key) || key.starts_with("LC_"));
            if allowed {
                inherit_env.push((key, value));
            }
        }
        inherit_env.sort();
        HardenedGit {
            git_bin,
            state_dir,
            path,
            inherit_env,
            version: GIT_FLOOR,
            floor_warning: None,
        }
    }

    pub fn version(&self) -> GitVersion {
        self.version
    }

    /// The below-floor warning a linked-worktree startup must log.
    pub fn floor_warning(&self) -> Option<&str> {
        self.floor_warning.as_deref()
    }

    /// `<state dir>/empty`: the working directory of every hardened command.
    pub fn empty_dir(&self) -> PathBuf {
        self.state_dir.join("empty")
    }

    /// `<state dir>/empty-hooks`: the only `core.hooksPath` git sees.
    pub fn hooks_dir(&self) -> PathBuf {
        self.state_dir.join("empty-hooks")
    }

    /// The local profile for the repository at `git_dir`.
    pub fn local(&self, git_dir: impl Into<PathBuf>, format: ObjectFormat) -> LocalGit {
        LocalGit {
            ctx: self.clone(),
            git_dir: git_dir.into(),
            format,
        }
    }

    /// The transport profile against `remote_url`. Validates the URL and, for
    /// every configuration mode, runs the URL-rewrite check before returning.
    pub fn transport(
        &self,
        git_dir: impl Into<PathBuf>,
        format: ObjectFormat,
        remote_url: &str,
        config: TransportConfig,
    ) -> Result<TransportGit> {
        let scheme = remote_url_scheme(remote_url)?;
        let transport = TransportGit {
            ctx: self.clone(),
            git_dir: git_dir.into(),
            format,
            remote_url: remote_url.to_string(),
            scheme,
            config,
            credential: None,
        };
        transport.verify_remote_url()?;
        Ok(transport)
    }

    /// Environment shared by every profile after the inherited variables.
    fn git_env(&self, attr_source: &str, scheme: &str, read_config: bool) -> Vec<(&str, OsString)> {
        let mut env: Vec<(&str, OsString)> = Vec::new();
        if !read_config {
            env.push(("GIT_CONFIG_NOSYSTEM", "1".into()));
            env.push(("GIT_CONFIG_GLOBAL", "/dev/null".into()));
        }
        env.extend([
            ("GIT_ATTR_NOSYSTEM", "1".into()),
            ("GIT_ATTR_SOURCE", attr_source.into()),
            ("GIT_ALLOW_PROTOCOL", scheme.into()),
            ("GIT_CEILING_DIRECTORIES", self.state_dir.clone().into()),
            ("GIT_TERMINAL_PROMPT", "0".into()),
            ("GIT_OPTIONAL_LOCKS", "0".into()),
            ("GIT_NO_REPLACE_OBJECTS", "1".into()),
            ("GIT_EDITOR", "false".into()),
            ("GIT_SEQUENCE_EDITOR", "false".into()),
            ("GIT_PAGER", "cat".into()),
        ]);
        env
    }

    /// A command with the profile environment and no repository or `-c` list.
    /// `inherit` selects the `inherit` transport environment.
    fn base_command(&self, attr_source: &str, scheme: &str, inherit: bool) -> GitCommand {
        let mut env: Vec<(OsString, OsString)> = Vec::new();
        if inherit {
            env.extend(self.inherit_env.iter().cloned());
        } else {
            if let Some(path) = &self.path {
                env.push(("PATH".into(), path.clone()));
            }
            env.push(("HOME".into(), self.empty_dir().into()));
            env.push(("LC_ALL".into(), "C".into()));
            env.push(("TZ".into(), "UTC".into()));
        }
        env.extend(
            self.git_env(attr_source, scheme, inherit)
                .into_iter()
                .map(|(key, value)| (OsString::from(key), value)),
        );
        GitCommand {
            program: self.git_bin.clone(),
            cwd: self.empty_dir(),
            env,
            argv: Vec::new(),
            data_started: false,
        }
    }

    /// `--git-dir`, the `-c` list, the subcommand, and its mandatory options.
    fn repo_command(
        &self,
        git_dir: &Path,
        sub: &'static str,
        attr_source: &str,
        scheme: &str,
        config: Option<TransportConfig>,
        extra_config: Vec<String>,
    ) -> GitCommand {
        let inherit = config == Some(TransportConfig::Inherit);
        let mut command = self.base_command(attr_source, scheme, inherit);
        let mut git_dir_arg = OsString::from("--git-dir=");
        git_dir_arg.push(git_dir);
        command.argv.push(git_dir_arg);
        for setting in self
            .config_args(scheme, inherit)
            .into_iter()
            .chain(extra_config)
        {
            command.argv.push("-c".into());
            command.argv.push(setting.into());
        }
        command.argv.push(sub.into());
        if sub == "archive" {
            command.argv.push("--worktree-attributes".into());
        }
        if DIFF_SUBCOMMANDS.contains(&sub) {
            for flag in ["--no-ext-diff", "--no-textconv", "--no-color"] {
                command.argv.push(flag.into());
            }
        }
        command
    }

    /// The spec's command-line configuration, in order.
    fn config_args(&self, scheme: &str, inherit: bool) -> Vec<String> {
        let mut hooks = String::from("core.hooksPath=");
        hooks.push_str(&self.hooks_dir().to_string_lossy());
        let mut args = vec![
            hooks,
            "core.fsmonitor=false".into(),
            "core.untrackedCache=false".into(),
            "core.alternateRefsCommand=".into(),
            "core.alternateRefsPrefixes=".into(),
            "core.protectHFS=true".into(),
            "core.protectNTFS=true".into(),
            "protocol.allow=never".into(),
            format!("protocol.{scheme}.allow=always"),
            "transfer.fsckObjects=true".into(),
            "fetch.fsckObjects=true".into(),
            "receive.fsckObjects=true".into(),
            "submodule.recurse=false".into(),
            "fetch.recurseSubmodules=false".into(),
            "push.recurseSubmodules=no".into(),
            "gc.auto=0".into(),
            "maintenance.auto=false".into(),
            "fetch.writeCommitGraph=false".into(),
            "core.bigFileThreshold=16m".into(),
            "core.deltaBaseCacheLimit=32m".into(),
            "pack.threads=1".into(),
            "commit.gpgSign=false".into(),
            "tag.gpgSign=false".into(),
            "push.gpgSign=false".into(),
            "gpg.program=false".into(),
            "gpg.ssh.program=false".into(),
            "gpg.x509.program=false".into(),
            "diff.external=".into(),
            "core.pager=cat".into(),
        ];
        if !inherit {
            args.push("credential.helper=".into());
        }
        args
    }
}

/// Local profile: every command that reads or writes objects. Allows only the
/// `file` protocol and reads no configuration outside `--git-dir`.
#[derive(Clone, Debug)]
pub struct LocalGit {
    ctx: HardenedGit,
    git_dir: PathBuf,
    format: ObjectFormat,
}

impl LocalGit {
    pub fn git_dir(&self) -> &Path {
        &self.git_dir
    }

    pub fn object_format(&self) -> ObjectFormat {
        self.format
    }

    /// `git <sub>` with `GIT_ATTR_SOURCE` set to the empty tree.
    pub fn command(&self, sub: &'static str) -> GitCommand {
        self.with_attr_source(sub, self.format.empty_tree())
    }

    /// `git <sub>` for the seeding checkout: the local profile without
    /// `GIT_ATTR_SOURCE`, so the checked-out tree's own `eol` and
    /// `working-tree-encoding` attributes apply (technical spec,
    /// "GIT_ATTR_SOURCE is not applied to the seeding checkout"). The profile
    /// reads no configuration that defines a filter or driver, so an attribute
    /// can select only built-in behavior.
    pub fn checkout_command(&self, sub: &'static str) -> GitCommand {
        let mut command = self.command(sub);
        command.env.retain(|(key, _)| key != "GIT_ATTR_SOURCE");
        command
    }

    /// `git merge-tree` reading the sanitized attribute tree of `<ours>`.
    pub fn merge_tree(&self, attrs: &AttrTree) -> GitCommand {
        self.with_attr_source("merge-tree", &attrs.sha)
    }

    /// `git show --remerge-diff` reading the sanitized attribute tree of the
    /// merge's first parent.
    pub fn remerge_diff(&self, attrs: &AttrTree) -> GitCommand {
        self.with_attr_source("show", &attrs.sha)
            .arg("--remerge-diff")
    }

    /// `git <sub>` against an import quarantine (technical spec, rule 9):
    /// `GIT_OBJECT_DIRECTORY` is `quarantine`, which must lie inside this
    /// repository's `objects/`, and `GIT_ALTERNATE_OBJECT_DIRECTORIES` is the
    /// repository's `objects/`. New objects land only in the quarantine;
    /// existing ones resolve through the alternate. Both paths must be
    /// absolute and free of the `:` alternates separator and of quoting.
    pub fn quarantine_command(&self, sub: &'static str, quarantine: &Path) -> Result<GitCommand> {
        let objects = self.git_dir.join("objects");
        for path in [&objects, &quarantine.to_path_buf()] {
            let bytes = path.as_os_str().as_bytes();
            if !path.is_absolute() || bytes.contains(&b':') || bytes.contains(&b'"') {
                return Err(QuorumError::Io(format!(
                    "quarantine path {} must be absolute and contain no ':' or '\"'",
                    path.display()
                )));
            }
        }
        if quarantine
            .parent()
            .is_none_or(|parent| !parent.starts_with(&objects))
            || quarantine
                .components()
                .any(|c| matches!(c, std::path::Component::ParentDir))
        {
            return Err(QuorumError::Io(format!(
                "quarantine {} is not inside {}",
                quarantine.display(),
                objects.display()
            )));
        }
        let mut command = self.command(sub);
        command
            .env
            .push(("GIT_OBJECT_DIRECTORY".into(), quarantine.into()));
        command
            .env
            .push(("GIT_ALTERNATE_OBJECT_DIRECTORIES".into(), objects.into()));
        Ok(command)
    }

    fn with_attr_source(&self, sub: &'static str, attr_source: &str) -> GitCommand {
        self.ctx
            .repo_command(&self.git_dir, sub, attr_source, "file", None, Vec::new())
    }
}

/// Default `RLIMIT_AS` of an import git process (technical spec, rule 16).
pub const IMPORT_ADDRESS_SPACE_LIMIT: u64 = 2 << 30;
/// Default `RLIMIT_CPU` of an import git process, in seconds.
pub const IMPORT_CPU_LIMIT_SECS: u64 = 120;

/// Resource bounds of one import git process (technical spec, rule 16). The
/// rlimits apply on Linux only; elsewhere the pre-scan and the timeout bound
/// the process.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ImportLimits {
    /// `RLIMIT_AS`, bytes.
    pub address_space: u64,
    /// `RLIMIT_CPU`, seconds.
    pub cpu_secs: u64,
    /// `RLIMIT_FSIZE`, bytes.
    pub file_size: u64,
    /// Wall-clock bound; the process group is killed and reaped past it.
    pub timeout: Duration,
}

impl ImportLimits {
    /// The spec defaults: 2 GiB, 120 s, and `2 × max_bundle_bytes`.
    pub fn new(max_bundle_bytes: u64, timeout: Duration) -> Self {
        ImportLimits {
            address_space: IMPORT_ADDRESS_SPACE_LIMIT,
            cpu_secs: IMPORT_CPU_LIMIT_SECS,
            file_size: max_bundle_bytes.saturating_mul(2),
            timeout,
        }
    }
}

/// How one [`GitCommand::run_import`] process ended.
#[derive(Debug)]
pub struct ImportRun {
    pub status: std::process::ExitStatus,
    pub stdout: Vec<u8>,
    pub stderr: Vec<u8>,
    /// Set when Quorum killed the process group: the timeout or an output
    /// bound was exceeded.
    pub killed: Option<String>,
}

/// Lower each import rlimit in the child, never above its current hard limit.
/// Runs between `fork` and `exec`: only async-signal-safe calls.
#[cfg(target_os = "linux")]
fn apply_import_rlimits(limits: &ImportLimits) -> std::io::Result<()> {
    for (resource, value) in [
        (libc::RLIMIT_AS, limits.address_space),
        (libc::RLIMIT_CPU, limits.cpu_secs),
        (libc::RLIMIT_FSIZE, limits.file_size),
    ] {
        let mut current = libc::rlimit {
            rlim_cur: 0,
            rlim_max: 0,
        };
        // SAFETY: getrlimit/setrlimit only read and write the local struct.
        if unsafe { libc::getrlimit(resource, &mut current) } != 0 {
            return Err(std::io::Error::last_os_error());
        }
        let value = (value as libc::rlim_t).min(current.rlim_max);
        let lowered = libc::rlimit {
            rlim_cur: value,
            rlim_max: value,
        };
        if unsafe { libc::setrlimit(resource, &lowered) } != 0 {
            return Err(std::io::Error::last_os_error());
        }
    }
    Ok(())
}

/// Whether child `pid` has exited, leaving it unreaped (`WNOWAIT`) so its
/// process group id cannot be reused before the group is swept.
fn exited_unreaped(pid: libc::pid_t) -> std::io::Result<bool> {
    // SAFETY: a zeroed siginfo_t is a valid out-parameter for waitid.
    let mut info: libc::siginfo_t = unsafe { std::mem::zeroed() };
    let rc = unsafe {
        libc::waitid(
            libc::P_PID,
            pid as libc::id_t,
            &mut info,
            libc::WEXITED | libc::WNOHANG | libc::WNOWAIT,
        )
    };
    if rc != 0 {
        return Err(std::io::Error::last_os_error());
    }
    // SAFETY: waitid filled (or left zeroed) the struct; si_pid reads it.
    Ok(unsafe { info.si_pid() } != 0)
}

/// Transport profile: fetch, push, and `ls-remote` against `remote_url`. Allows
/// only the protocol of `remote_url`.
#[derive(Clone, Debug)]
pub struct TransportGit {
    ctx: HardenedGit,
    git_dir: PathBuf,
    format: ObjectFormat,
    remote_url: String,
    scheme: &'static str,
    config: TransportConfig,
    credential: Option<CredentialConfig>,
}

impl TransportGit {
    pub fn remote_url(&self) -> &str {
        &self.remote_url
    }

    /// Attach `token` to every command this profile builds, as the
    /// [`credential_config_env`] entries for the origin of `remote_url`. The
    /// entries are appended to the child environment after the profile
    /// cleared it, numbered after any `GIT_CONFIG_COUNT` entries the profile
    /// sets. Refuses a non-`https` remote or an invalid token (exit 2).
    pub fn with_credential_env(mut self, token: &str) -> Result<Self> {
        let origin = https_origin(&self.remote_url)?;
        self.credential = Some(credential_config(&origin, token)?);
        Ok(self)
    }

    pub fn scheme(&self) -> &'static str {
        self.scheme
    }

    /// `git <sub>` under the transport profile.
    pub fn command(&self, sub: &'static str) -> GitCommand {
        self.with_config(sub, Vec::new())
    }

    /// `git fetch` under the transport profile, with `-c
    /// fetch.fsck.<id>=ignore` appended to the command-line configuration
    /// for each `git_fsck_ignore` message ID. Each ID is validated first
    /// ([`validate_fsck_msg_id`]); the fixed list keeps fetch-time fsck on.
    pub fn fetch(&self, fsck_ignore: &[String]) -> Result<GitCommand> {
        let mut extra = Vec::with_capacity(fsck_ignore.len());
        for id in fsck_ignore {
            validate_fsck_msg_id(id)?;
            extra.push(format!("fetch.fsck.{id}=ignore"));
        }
        Ok(self.with_config("fetch", extra))
    }

    fn with_config(&self, sub: &'static str, extra_config: Vec<String>) -> GitCommand {
        let mut command = self.ctx.repo_command(
            &self.git_dir,
            sub,
            self.format.empty_tree(),
            self.scheme,
            Some(self.config),
            extra_config,
        );
        if let Some(credential) = &self.credential {
            append_config_env(&mut command.env, &credential.0);
        }
        command
    }

    /// Refuse a rewritten remote URL (exit 2). Run before the first transport
    /// command and before every push:
    ///
    /// - `ls-remote --get-url` must print `remote_url` unchanged (`insteadOf`);
    /// - no `pushInsteadOf` prefix may match `remote_url`;
    /// - no `remote.<remote_url>.*` section may exist: git treats a URL that
    ///   names a configured remote as that remote, so its `pushurl`,
    ///   `receivepack`, or `uploadpack` would apply.
    pub fn verify_remote_url(&self) -> Result<()> {
        let output = self
            .command("ls-remote")
            .arg("--get-url")
            .data(&self.remote_url)
            .output_bounded(None, STARTUP_OUTPUT_LIMIT, STARTUP_TIMEOUT)?;
        if !output.status.success() {
            return Err(QuorumError::Io(format!(
                "ls-remote --get-url failed: {}",
                String::from_utf8_lossy(&output.stderr).trim()
            )));
        }
        let resolved = String::from_utf8_lossy(&output.stdout);
        let resolved = resolved.trim_end_matches('\n');
        if resolved != self.remote_url {
            return Err(QuorumError::Usage(format!(
                "remote_url {:?} is rewritten to {resolved:?} by url.*.insteadOf configuration",
                self.remote_url
            )));
        }
        let output = self
            .command("config")
            .args([
                "-z",
                "--get-regexp",
                r"^(url\..*\.(push)?insteadof|remote\..*\..*)$",
            ])
            .output_bounded(None, STARTUP_OUTPUT_LIMIT, STARTUP_TIMEOUT)?;
        match output.status.code() {
            Some(0) => {}
            Some(1) => return Ok(()),
            _ => {
                return Err(QuorumError::Io(format!(
                    "git config --get-regexp failed: {}",
                    String::from_utf8_lossy(&output.stderr).trim()
                )))
            }
        }
        for entry in output.stdout.split(|b| *b == 0).filter(|e| !e.is_empty()) {
            let entry = String::from_utf8_lossy(entry);
            let Some((key, prefix)) = entry.split_once('\n') else {
                continue;
            };
            if key.starts_with(&format!("remote.{}.", self.remote_url)) {
                return Err(QuorumError::Usage(format!(
                    "remote_url {:?} names a configured remote ({key})",
                    self.remote_url
                )));
            }
            if key.ends_with(".pushinsteadof") && self.remote_url.starts_with(prefix) {
                return Err(QuorumError::Usage(format!(
                    "remote_url {:?} is rewritten for push by {key} = {prefix:?}",
                    self.remote_url
                )));
            }
        }
        Ok(())
    }
}

/// One hardened git invocation. Daemon-owned options go through
/// [`GitCommand::arg`]; data (SHAs, ref names, URLs, refspecs) goes through
/// [`GitCommand::data`], [`GitCommand::sha`], or [`GitCommand::ref_name`],
/// which place it after `--end-of-options`.
pub struct GitCommand {
    program: PathBuf,
    cwd: PathBuf,
    env: Vec<(OsString, OsString)>,
    argv: Vec<OsString>,
    data_started: bool,
}

/// Redacts `GIT_CONFIG_VALUE_<n>`: environment configuration may carry a
/// credential ([`TransportGit::with_credential_env`]).
impl std::fmt::Debug for GitCommand {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let env: Vec<(&OsStr, &OsStr)> = self
            .env
            .iter()
            .map(|(key, value)| {
                let redact = key.as_bytes().starts_with(b"GIT_CONFIG_VALUE_");
                let value = if redact {
                    OsStr::new("<redacted>")
                } else {
                    value.as_os_str()
                };
                (key.as_os_str(), value)
            })
            .collect();
        f.debug_struct("GitCommand")
            .field("program", &self.program)
            .field("cwd", &self.cwd)
            .field("env", &env)
            .field("argv", &self.argv)
            .field("data_started", &self.data_started)
            .finish()
    }
}

impl GitCommand {
    /// Append a daemon-owned option.
    ///
    /// # Panics
    /// If data has already been appended: an option after `--end-of-options`
    /// would be read as data.
    pub fn arg(mut self, arg: impl AsRef<OsStr>) -> Self {
        assert!(
            !self.data_started,
            "git option appended after --end-of-options"
        );
        self.argv.push(arg.as_ref().to_owned());
        self
    }

    pub fn args<I, S>(self, args: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: AsRef<OsStr>,
    {
        args.into_iter().fold(self, GitCommand::arg)
    }

    /// Append untrusted data after `--end-of-options`.
    pub fn data(mut self, data: impl AsRef<OsStr>) -> Self {
        if !self.data_started {
            self.argv.push("--end-of-options".into());
            self.data_started = true;
        }
        self.argv.push(data.as_ref().to_owned());
        self
    }

    /// Append a validated full object name as data.
    pub fn sha(self, sha: &str) -> Result<Self> {
        validate_sha(sha)?;
        Ok(self.data(sha))
    }

    /// Append a validated full ref name as data.
    pub fn ref_name(self, name: &str) -> Result<Self> {
        validate_ref_name(name)?;
        Ok(self.data(name))
    }

    pub fn program(&self) -> &Path {
        &self.program
    }

    pub fn current_dir(&self) -> &Path {
        &self.cwd
    }

    /// Exact argument vector after the program name.
    pub fn argv(&self) -> &[OsString] {
        &self.argv
    }

    /// The complete child environment; nothing else is inherited.
    pub fn env(&self) -> &[(OsString, OsString)] {
        &self.env
    }

    /// Value of one variable in the child environment.
    pub fn env_value(&self, key: &str) -> Option<&OsStr> {
        self.env
            .iter()
            .find(|(k, _)| k == key)
            .map(|(_, v)| v.as_os_str())
    }

    /// A process with a cleared environment, the profile environment, and the
    /// empty working directory. Callers that need async execution convert it
    /// with `tokio::process::Command::from`.
    pub fn into_command(self) -> Command {
        let mut command = Command::new(&self.program);
        command
            .env_clear()
            .envs(self.env)
            .current_dir(self.cwd)
            .args(self.argv);
        command
    }

    /// Run to completion with `stdin`, each output pipe bounded to `limit`
    /// bytes and the whole run to `timeout`. Overflow or timeout kills and
    /// reaps the child and returns an error. A non-zero exit is returned in
    /// the output for the caller to classify.
    pub fn output_bounded(
        self,
        stdin: Option<Vec<u8>>,
        limit: usize,
        timeout: Duration,
    ) -> Result<Output> {
        let label = self.label();
        let mut command = self.into_command();
        command
            .stdin(if stdin.is_some() {
                Stdio::piped()
            } else {
                Stdio::null()
            })
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        let mut child = command
            .spawn()
            .map_err(|error| QuorumError::Io(format!("spawn git {label}: {error}")))?;
        let overflow = Arc::new(AtomicBool::new(false));
        let writer = match (stdin, child.stdin.take()) {
            (Some(bytes), Some(mut pipe)) => Some(std::thread::spawn(move || {
                // A child that exits early closes the pipe; its status reports why.
                let _ = pipe.write_all(&bytes);
            })),
            _ => None,
        };
        let stdout = spawn_bounded_reader(child.stdout.take(), limit, overflow.clone());
        let stderr = spawn_bounded_reader(child.stderr.take(), limit, overflow.clone());
        let deadline = Instant::now() + timeout;
        let status = loop {
            if let Some(status) = child
                .try_wait()
                .map_err(|error| QuorumError::Io(format!("wait git {label}: {error}")))?
            {
                break status;
            }
            let reason = if overflow.load(Ordering::SeqCst) {
                Some(format!("output exceeded {limit}-byte limit"))
            } else if Instant::now() >= deadline {
                Some(format!("timed out after {}s", timeout.as_secs()))
            } else {
                None
            };
            if let Some(reason) = reason {
                let _ = child.kill();
                let _ = child.wait();
                return Err(QuorumError::Io(format!("git {label}: {reason}")));
            }
            std::thread::sleep(Duration::from_millis(5));
        };
        if let Some(writer) = writer {
            let _ = writer.join();
        }
        let stdout = stdout.join().unwrap_or_default();
        let stderr = stderr.join().unwrap_or_default();
        if overflow.load(Ordering::SeqCst) {
            return Err(QuorumError::Io(format!(
                "git {label}: output exceeded {limit}-byte limit"
            )));
        }
        Ok(Output {
            status,
            stdout,
            stderr,
        })
    }

    /// Run one import process (technical spec, rule 16) with stdin from
    /// `stdin`, each output pipe bounded to `output_limit` bytes. The process
    /// runs in its own process group; on Linux, `pre_exec` lowers
    /// `RLIMIT_AS`, `RLIMIT_CPU`, and `RLIMIT_FSIZE` to `limits`. Past the
    /// timeout or an output bound the whole group is killed
    /// ([`ImportRun::killed`]). After the leader exits, any remaining group
    /// member is killed before the leader is reaped.
    ///
    /// An `Err` is an infrastructure failure: the process could not be
    /// spawned (including a failed `pre_exec`) or waited for.
    pub fn run_import(
        self,
        stdin: std::fs::File,
        limits: &ImportLimits,
        output_limit: usize,
    ) -> Result<ImportRun> {
        use std::os::unix::process::CommandExt;
        let label = self.label();
        let mut command = self.into_command();
        command
            .stdin(Stdio::from(stdin))
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .process_group(0);
        #[cfg(target_os = "linux")]
        {
            let limits = *limits;
            // SAFETY: the hook only calls getrlimit/setrlimit, which are
            // async-signal-safe, and allocates nothing.
            unsafe {
                command.pre_exec(move || apply_import_rlimits(&limits));
            }
        }
        let mut child = command
            .spawn()
            .map_err(|error| QuorumError::Io(format!("spawn git {label}: {error}")))?;
        let pgid = child.id() as libc::pid_t;
        let kill_group = || {
            // SAFETY: the leader is unreaped, so `pgid` still names its group.
            unsafe { libc::kill(-pgid, libc::SIGKILL) };
        };
        let overflow = Arc::new(AtomicBool::new(false));
        let stdout = spawn_bounded_reader(child.stdout.take(), output_limit, overflow.clone());
        let stderr = spawn_bounded_reader(child.stderr.take(), output_limit, overflow.clone());
        let deadline = Instant::now() + limits.timeout;
        let killed = loop {
            match exited_unreaped(pgid) {
                Ok(true) => break None,
                Ok(false) => {}
                Err(error) => {
                    kill_group();
                    let _ = child.wait();
                    return Err(QuorumError::Io(format!("wait git {label}: {error}")));
                }
            }
            if overflow.load(Ordering::SeqCst) {
                break Some(format!("output exceeded {output_limit}-byte limit"));
            }
            if Instant::now() >= deadline {
                break Some(format!("timed out after {}s", limits.timeout.as_secs_f64()));
            }
            std::thread::sleep(Duration::from_millis(5));
        };
        kill_group();
        let status = child
            .wait()
            .map_err(|error| QuorumError::Io(format!("wait git {label}: {error}")))?;
        let stdout = stdout.join().unwrap_or_default();
        let stderr = stderr.join().unwrap_or_default();
        let killed = killed.or_else(|| {
            overflow
                .load(Ordering::SeqCst)
                .then(|| format!("output exceeded {output_limit}-byte limit"))
        });
        Ok(ImportRun {
            status,
            stdout,
            stderr,
            killed: killed.map(|reason| format!("git {label}: {reason}")),
        })
    }

    /// The subcommand name for error messages.
    fn label(&self) -> String {
        self.argv
            .iter()
            .find(|arg| {
                let arg = arg.as_bytes();
                !arg.starts_with(b"-") && !arg.contains(&b'=')
            })
            .map(|arg| arg.to_string_lossy().into_owned())
            .unwrap_or_else(|| "git".into())
    }
}

fn spawn_bounded_reader(
    pipe: Option<impl Read + Send + 'static>,
    limit: usize,
    overflow: Arc<AtomicBool>,
) -> std::thread::JoinHandle<Vec<u8>> {
    std::thread::spawn(move || {
        let mut buf = Vec::new();
        let Some(pipe) = pipe else {
            return buf;
        };
        let mut pipe = pipe.take(limit as u64 + 1);
        if pipe.read_to_end(&mut buf).is_ok() && buf.len() > limit {
            overflow.store(true, Ordering::SeqCst);
            buf.truncate(limit);
        }
        buf
    })
}

/// Create `path` as an empty directory with mode 0500, or verify an existing
/// one is a real, empty directory and reset its mode to 0500.
fn prepare_empty_dir(path: &Path) -> Result<()> {
    ensure_empty_dir(path, 0o500, true)
}

/// Create `path` with `mode`, or verify an existing entry. A symlink, a
/// non-directory, or a non-empty directory is refused. `force` resets the mode
/// to `mode` every time; otherwise only a mode that grants group/other access
/// or lacks owner read/search is reset. A concurrent creator is tolerated: the
/// entry is inspected (never followed) after the create attempt either way.
fn ensure_empty_dir(path: &Path, mode: u32, force: bool) -> Result<()> {
    let io = |what: &str, error: std::io::Error| {
        QuorumError::Io(format!("{what} {}: {error}", path.display()))
    };
    let mut created = false;
    match std::fs::DirBuilder::new().mode(mode).create(path) {
        Ok(()) => created = true,
        Err(error) if error.kind() == ErrorKind::AlreadyExists => {}
        Err(error) => return Err(io("create", error)),
    }
    let meta = std::fs::symlink_metadata(path).map_err(|error| io("inspect", error))?;
    if !meta.file_type().is_dir() {
        return Err(QuorumError::Io(format!(
            "{} must be a directory, not a file or symlink",
            path.display()
        )));
    }
    let current = meta.permissions().mode() & 0o7777;
    if created || force || current & 0o077 != 0 || current & 0o500 != 0o500 {
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode))
            .map_err(|error| io("chmod", error))?;
    }
    verify_empty_dir(path)
}

/// Refuse anything at `path` but a real, empty directory.
fn verify_empty_dir(path: &Path) -> Result<()> {
    let meta = std::fs::symlink_metadata(path)
        .map_err(|error| QuorumError::Io(format!("inspect {}: {error}", path.display())))?;
    if !meta.file_type().is_dir() {
        return Err(QuorumError::Io(format!(
            "{} must be a directory, not a file or symlink",
            path.display()
        )));
    }
    let mut entries = std::fs::read_dir(path)
        .map_err(|error| QuorumError::Io(format!("read {}: {error}", path.display())))?;
    if entries.next().is_some() {
        return Err(QuorumError::Io(format!(
            "{} must be empty; refusing a planted entry",
            path.display()
        )));
    }
    Ok(())
}

/// A daemon- or process-owned empty directory, `<state dir>/empty`: the
/// working directory of repository-less git (EMPTY-DIR rows). Only
/// [`EmptyDir::ensure`] constructs one, so every value names a directory that
/// was verified empty.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EmptyDir {
    state_dir: PathBuf,
    path: PathBuf,
}

impl EmptyDir {
    /// Create `<state_dir>/empty` with mode 0700, or validate an existing one.
    /// Refuses a relative `state_dir`, and a symlink, non-directory, or
    /// non-empty directory at `<state_dir>/empty`: a planted entry is never
    /// reused. An existing private mode (such as the 0500
    /// [`HardenedGit::startup`] sets on the same path) is kept.
    pub fn ensure(state_dir: impl Into<PathBuf>) -> Result<Self> {
        let state_dir = state_dir.into();
        if !state_dir.is_absolute() {
            return Err(QuorumError::Io(format!(
                "empty-directory state dir {} must be absolute",
                state_dir.display()
            )));
        }
        let path = state_dir.join("empty");
        ensure_empty_dir(&path, 0o700, false)?;
        Ok(EmptyDir { state_dir, path })
    }

    /// The working directory for repository-less git.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// The `GIT_DIR` target, `<empty>/.none`. It never exists: the directory
    /// is verified empty.
    pub fn git_dir(&self) -> PathBuf {
        self.path.join(".none")
    }

    /// The state directory, which is also the `GIT_CEILING_DIRECTORIES` value.
    pub fn state_dir(&self) -> &Path {
        &self.state_dir
    }

    /// The `GIT_CEILING_DIRECTORIES` value: `<state dir>`.
    pub fn ceiling_directories(&self) -> &OsStr {
        self.state_dir.as_os_str()
    }

    /// Re-check that the directory is still a real, empty directory, so a
    /// later-planted entry (including `.none`) is refused rather than used.
    pub fn verify(&self) -> Result<()> {
        verify_empty_dir(&self.path)
    }
}

static PROCESS_EMPTY_DIR: OnceLock<EmptyDir> = OnceLock::new();
static FALLBACK_EMPTY_DIR: OnceLock<EmptyDir> = OnceLock::new();

/// Register this process's empty directory (the daemon registers
/// `<state dir>/empty` at serve startup). Set-once: registering the same
/// directory again is a no-op, a different one is an error.
pub fn register_process_empty_dir(dir: EmptyDir) -> Result<()> {
    let registered = PROCESS_EMPTY_DIR.get_or_init(|| dir.clone());
    if *registered != dir {
        return Err(QuorumError::Io(format!(
            "process empty directory is already registered as {}; refusing {}",
            registered.path.display(),
            dir.path.display()
        )));
    }
    Ok(())
}

/// This process's empty directory, re-verified empty on every call.
///
/// Returns the registered directory; when nothing is registered (CLI
/// processes, unit tests, and the daemon before registration), a lazily
/// created private directory `<temp dir>/quorum-<uid>-empty-state/empty`,
/// owned by this user with no group or other access. The fallback never
/// occupies the registration slot.
pub fn process_empty_dir() -> Result<&'static EmptyDir> {
    let dir = match PROCESS_EMPTY_DIR.get() {
        Some(dir) => dir,
        None => match FALLBACK_EMPTY_DIR.get() {
            Some(dir) => dir,
            None => {
                let dir = fallback_empty_dir()?;
                FALLBACK_EMPTY_DIR.get_or_init(|| dir)
            }
        },
    };
    dir.verify()?;
    Ok(dir)
}

/// The per-user fallback state directory under the temporary directory. The
/// current uid comes from a probe file this process creates, and an existing
/// state directory must be a real directory owned by that uid with no group or
/// other access, so another user cannot pre-plant it.
fn fallback_empty_dir() -> Result<EmptyDir> {
    use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
    let tmp = std::env::temp_dir();
    if !tmp.is_absolute() {
        return Err(QuorumError::Io(format!(
            "temporary directory {} must be absolute",
            tmp.display()
        )));
    }
    let probe = tmp.join(format!(".quorum-uid-probe-{}", uuid::Uuid::new_v4()));
    let uid = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&probe)
        .and_then(|file| file.metadata())
        .map(|meta| meta.uid());
    let _ = std::fs::remove_file(&probe);
    let uid =
        uid.map_err(|error| QuorumError::Io(format!("probe {}: {error}", probe.display())))?;
    let state_dir = tmp.join(format!("quorum-{uid}-empty-state"));
    match std::fs::DirBuilder::new().mode(0o700).create(&state_dir) {
        Ok(()) => {}
        Err(error) if error.kind() == ErrorKind::AlreadyExists => {}
        Err(error) => {
            return Err(QuorumError::Io(format!(
                "create {}: {error}",
                state_dir.display()
            )))
        }
    }
    let meta = std::fs::symlink_metadata(&state_dir)
        .map_err(|error| QuorumError::Io(format!("inspect {}: {error}", state_dir.display())))?;
    if !meta.file_type().is_dir() || meta.uid() != uid || meta.mode() & 0o077 != 0 {
        return Err(QuorumError::Io(format!(
            "{} must be a private directory owned by uid {uid}",
            state_dir.display()
        )));
    }
    EmptyDir::ensure(state_dir)
}

/// `mktree` entries of one directory: name to (`<mode> <type>`, object name).
type TreeEntries = BTreeMap<Vec<u8>, (&'static str, String)>;

/// An attribute tree for `GIT_ATTR_SOURCE`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AttrTree {
    sha: String,
    bound_exceeded: Option<String>,
}

impl AttrTree {
    /// The empty tree: no repository attributes apply.
    pub fn empty(format: ObjectFormat) -> Self {
        AttrTree {
            sha: format.empty_tree().to_string(),
            bound_exceeded: None,
        }
    }

    /// The sanitized attribute tree of `ours` (a commit or tree SHA): every
    /// `.gitattributes` blob keeps only the built-in `merge` attributes, at its
    /// original path. Over [`ATTR_TREE_INPUT_LIMIT`] of input,
    /// [`ATTR_TREE_FILE_LIMIT`] files, or [`ATTR_TREE_DIR_LIMIT`] directories
    /// it is the empty tree, and
    /// [`AttrTree::bound_exceeded`] carries the detail for an event.
    ///
    /// Use it only for `merge-tree` and `show --remerge-diff`.
    pub fn sanitized(git: &LocalGit, ours: &str) -> Result<Self> {
        let deadline = Instant::now() + ATTR_TREE_TIMEOUT;
        let remaining = || {
            deadline
                .checked_duration_since(Instant::now())
                .filter(|left| !left.is_zero())
                .ok_or_else(|| {
                    QuorumError::Io(format!(
                        "sanitized attribute tree of {ours}: timed out after {}s",
                        ATTR_TREE_TIMEOUT.as_secs()
                    ))
                })
        };
        let over = |detail: String| AttrTree {
            sha: git.format.empty_tree().to_string(),
            bound_exceeded: Some(detail),
        };
        let listing = match git
            .command("ls-tree")
            .args(["-r", "-l", "-z"])
            .sha(ours)?
            .output_bounded(None, ATTR_TREE_LISTING_LIMIT, remaining()?)
        {
            Ok(output) => checked(output, "ls-tree")?,
            Err(error) if error.to_string().contains("byte limit") => {
                return Ok(over(format!("tree listing of {ours}: {error}")));
            }
            Err(error) => return Err(error),
        };

        let mut files: Vec<(Vec<u8>, String)> = Vec::new();
        let mut total: u64 = 0;
        for entry in listing.split(|b| *b == 0).filter(|e| !e.is_empty()) {
            let Some(tab) = entry.iter().position(|b| *b == b'\t') else {
                continue;
            };
            let (meta, path) = (&entry[..tab], &entry[tab + 1..]);
            let meta = String::from_utf8_lossy(meta);
            let fields: Vec<&str> = meta.split_whitespace().collect();
            let [mode, kind, sha, size] = fields[..] else {
                continue;
            };
            let name = path.rsplit(|b| *b == b'/').next().unwrap_or(path);
            if kind != "blob" || name != b".gitattributes" || !matches!(mode, "100644" | "100755") {
                continue;
            }
            total += size.parse::<u64>().unwrap_or(u64::MAX / 2);
            files.push((path.to_vec(), sha.to_string()));
        }
        if total > ATTR_TREE_INPUT_LIMIT {
            return Ok(over(format!(
                ".gitattributes input of {ours} is {total} bytes, over the \
                 {ATTR_TREE_INPUT_LIMIT}-byte bound"
            )));
        }
        if files.len() > ATTR_TREE_FILE_LIMIT {
            return Ok(over(format!(
                "{ours} has {} .gitattributes files, over the {ATTR_TREE_FILE_LIMIT}-file bound",
                files.len()
            )));
        }
        if files.is_empty() {
            return Ok(AttrTree::empty(git.format));
        }
        let mut all_dirs: HashSet<&[u8]> = HashSet::new();
        for (path, _) in &files {
            let mut dir = split_parent(path).0;
            while all_dirs.insert(dir) && !dir.is_empty() {
                dir = split_parent(dir).0;
            }
        }
        if all_dirs.len() > ATTR_TREE_DIR_LIMIT {
            return Ok(over(format!(
                "{ours} has .gitattributes files in {} directories, over the \
                 {ATTR_TREE_DIR_LIMIT}-directory bound",
                all_dirs.len()
            )));
        }

        // Read every blob in one `cat-file --batch`.
        let mut request = Vec::new();
        for (_, sha) in &files {
            request.extend_from_slice(sha.as_bytes());
            request.push(b'\n');
        }
        let batch = checked(
            git.command("cat-file").arg("--batch").output_bounded(
                Some(request),
                ATTR_TREE_INPUT_LIMIT as usize + files.len() * 128,
                remaining()?,
            )?,
            "cat-file --batch",
        )?;
        let mut contents: HashMap<String, Vec<u8>> = HashMap::new();
        let mut rest = batch.as_slice();
        while !rest.is_empty() {
            let newline = rest
                .iter()
                .position(|b| *b == b'\n')
                .ok_or_else(|| QuorumError::Io("cat-file --batch: truncated header".into()))?;
            let header = String::from_utf8_lossy(&rest[..newline]).into_owned();
            let fields: Vec<&str> = header.split(' ').collect();
            let [sha, "blob", size] = fields[..] else {
                return Err(QuorumError::Io(format!(
                    "cat-file --batch: unexpected header {header:?}"
                )));
            };
            let size: usize = size
                .parse()
                .map_err(|_| QuorumError::Io(format!("cat-file --batch: bad size {header:?}")))?;
            let body_start = newline + 1;
            if rest.len() < body_start + size + 1 {
                return Err(QuorumError::Io("cat-file --batch: truncated body".into()));
            }
            contents.insert(
                sha.to_string(),
                rest[body_start..body_start + size].to_vec(),
            );
            rest = &rest[body_start + size + 1..];
        }

        // Write each distinct sanitized blob once and place it at its path.
        let mut blob_shas: HashMap<Vec<u8>, String> = HashMap::new();
        let mut dirs: BTreeMap<Vec<u8>, TreeEntries> = BTreeMap::new();
        dirs.insert(Vec::new(), BTreeMap::new());
        for (path, sha) in &files {
            let content = contents
                .get(sha)
                .ok_or_else(|| QuorumError::Io(format!("cat-file --batch: missing blob {sha}")))?;
            let sanitized = sanitize_gitattributes(content);
            if sanitized.is_empty() {
                continue;
            }
            let blob = match blob_shas.get(&sanitized) {
                Some(blob) => blob.clone(),
                None => {
                    let output = git
                        .command("hash-object")
                        .args(["-w", "--no-filters", "--stdin"])
                        .output_bounded(
                            Some(sanitized.clone()),
                            STARTUP_OUTPUT_LIMIT,
                            remaining()?,
                        )?;
                    let blob = parse_sha(&checked(output, "hash-object")?, git.format)?;
                    blob_shas.insert(sanitized, blob.clone());
                    blob
                }
            };
            let (dir, name) = split_parent(path);
            dirs.entry(dir.to_vec())
                .or_default()
                .insert(name.to_vec(), ("100644 blob", blob));
            let mut ancestor = dir;
            while !ancestor.is_empty() {
                let (parent, _) = split_parent(ancestor);
                dirs.entry(ancestor.to_vec()).or_default();
                dirs.entry(parent.to_vec()).or_default();
                ancestor = parent;
            }
        }

        // Assemble trees bottom-up with `mktree`.
        let mut order: Vec<Vec<u8>> = dirs.keys().cloned().collect();
        order.sort_by_key(|dir| {
            std::cmp::Reverse(
                dir.iter().filter(|b| **b == b'/').count() + usize::from(!dir.is_empty()),
            )
        });
        let mut root = git.format.empty_tree().to_string();
        for dir in order {
            let entries = dirs.remove(&dir).unwrap_or_default();
            let mut input = Vec::new();
            for (name, (kind, sha)) in &entries {
                input.extend_from_slice(kind.as_bytes());
                input.push(b' ');
                input.extend_from_slice(sha.as_bytes());
                input.push(b'\t');
                input.extend_from_slice(name);
                input.push(0);
            }
            let output = git.command("mktree").arg("-z").output_bounded(
                Some(input),
                STARTUP_OUTPUT_LIMIT,
                remaining()?,
            )?;
            let tree = parse_sha(&checked(output, "mktree")?, git.format)?;
            if dir.is_empty() {
                root = tree;
            } else {
                let (parent, name) = split_parent(&dir);
                dirs.entry(parent.to_vec())
                    .or_default()
                    .insert(name.to_vec(), ("040000 tree", tree));
            }
        }
        Ok(AttrTree {
            sha: root,
            bound_exceeded: None,
        })
    }

    pub fn sha(&self) -> &str {
        &self.sha
    }

    /// Set when the input bound was exceeded and the empty tree was used; the
    /// caller records it as an event.
    pub fn bound_exceeded(&self) -> Option<&str> {
        self.bound_exceeded.as_deref()
    }
}

fn checked(output: Output, what: &str) -> Result<Vec<u8>> {
    if output.status.success() {
        Ok(output.stdout)
    } else {
        Err(QuorumError::Io(format!(
            "git {what} failed: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        )))
    }
}

fn parse_sha(stdout: &[u8], format: ObjectFormat) -> Result<String> {
    let sha = String::from_utf8_lossy(stdout).trim().to_string();
    validate_sha(&sha)?;
    if sha.len() != format.hex_len() {
        return Err(QuorumError::Io(format!(
            "object name {sha} does not match the repository object format"
        )));
    }
    Ok(sha)
}

fn split_parent(path: &[u8]) -> (&[u8], &[u8]) {
    match path.iter().rposition(|b| *b == b'/') {
        Some(index) => (&path[..index], &path[index + 1..]),
        None => (&[], path),
    }
}

/// Keep only the built-in merge attributes of one `.gitattributes` file.
///
/// Each kept line is its pattern plus `merge`, `-merge`, `!merge`,
/// `merge=text`, `merge=binary`, or `merge=union`, in order; the built-in
/// `binary` macro becomes `-merge`. Everything else (other attributes,
/// including `conflict-marker-size`, other `merge=` values, macro definitions,
/// negative patterns, comments, over-long lines) is dropped.
fn sanitize_gitattributes(input: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    for line in input.split(|b| *b == b'\n') {
        if line.len() > ATTR_MAX_LINE_LENGTH {
            continue;
        }
        let start = line
            .iter()
            .position(|b| !ATTR_BLANK.contains(b))
            .unwrap_or(line.len());
        let line = &line[start..];
        if line.is_empty() || line[0] == b'#' || line.starts_with(b"[attr]") {
            continue;
        }
        // Mirror attr.c: a pattern that unquotes cleanly is the quoted span;
        // otherwise (including invalid escapes) git reads the raw bytes up to
        // the first blank, quote characters and all.
        let (pattern_end, name) = match unquote_c_style(line) {
            Some((end, unquoted)) => (end, unquoted),
            None => {
                let end = line
                    .iter()
                    .position(|b| ATTR_BLANK.contains(b))
                    .unwrap_or(line.len());
                (end, line[..end].to_vec())
            }
        };
        if name.starts_with(b"!") || name.starts_with(b"[attr]") {
            continue;
        }
        let (pattern, states) = line.split_at(pattern_end);
        let kept: Vec<&[u8]> = states
            .split(|b| ATTR_BLANK.contains(b))
            .filter_map(|state| match state {
                b"merge" | b"-merge" | b"!merge" | b"merge=text" | b"merge=binary"
                | b"merge=union" => Some(state),
                b"binary" => Some(b"-merge".as_slice()),
                _ => None,
            })
            .collect();
        if kept.is_empty() {
            continue;
        }
        out.extend_from_slice(pattern);
        for state in kept {
            out.push(b' ');
            out.extend_from_slice(state);
        }
        out.push(b'\n');
    }
    out
}

/// Git's `unquote_c_style` applied to the start of `line`: the end (exclusive)
/// of the closing quote and the unquoted bytes, or `None` when the line does
/// not start with a quote or the quoted span is unterminated or contains an
/// escape git rejects (anything but `\a\b\f\n\r\t\v\\\"` and `\[0-3][0-7][0-7]`).
fn unquote_c_style(line: &[u8]) -> Option<(usize, Vec<u8>)> {
    if line.first() != Some(&b'"') {
        return None;
    }
    let mut out = Vec::new();
    let mut index = 1;
    loop {
        match *line.get(index)? {
            b'"' => return Some((index + 1, out)),
            b'\\' => {
                let escaped = *line.get(index + 1)?;
                index += 2;
                let byte = match escaped {
                    b'a' => 0x07,
                    b'b' => 0x08,
                    b'f' => 0x0c,
                    b'n' => b'\n',
                    b'r' => b'\r',
                    b't' => b'\t',
                    b'v' => 0x0b,
                    b'\\' | b'"' => escaped,
                    b'0'..=b'3' => {
                        let octal = |offset: usize| {
                            line.get(index + offset)
                                .copied()
                                .filter(|digit| (b'0'..=b'7').contains(digit))
                                .map(|digit| digit - b'0')
                        };
                        let (middle, low) = (octal(0)?, octal(1)?);
                        index += 2;
                        ((escaped - b'0') << 6) | (middle << 3) | low
                    }
                    _ => return None,
                };
                out.push(byte);
            }
            byte => {
                out.push(byte);
                index += 1;
            }
        }
    }
}

/// Bound of a push-rejection diagnostic. The text is persisted as a task park
/// reason and event body, so the complete error stays within the serving
/// layer's provisioning-cause bound.
pub const PUSH_REJECTION_MAX_BYTES: usize = 2048;

/// Render captured git output only when it is safe to carry into a durable
/// diagnostic. Git output is untrusted process output: replacement-decoding
/// malformed bytes would make an operator believe the captured text was exact,
/// and SQLite text must never receive an embedded NUL.
pub fn git_diagnostic(output: &[u8]) -> String {
    match std::str::from_utf8(output) {
        Ok(value) if !value.contains('\0') => value.trim().to_string(),
        Ok(_) => "git output rejected: contains embedded NUL".into(),
        Err(_) => "git output rejected: invalid UTF-8".into(),
    }
}

fn truncate_utf8_prefix(value: &str, limit: usize) -> &str {
    let mut end = limit.min(value.len());
    while !value.is_char_boundary(end) {
        end -= 1;
    }
    &value[..end]
}

fn truncate_utf8_suffix(value: &str, limit: usize) -> &str {
    let mut start = value.len().saturating_sub(limit);
    while !value.is_char_boundary(start) {
        start += 1;
    }
    &value[start..]
}

/// Bound a durable diagnostic without discarding either the remote's headline
/// or Git's final rejection summary.
fn middle_truncate_git_output(value: &str, limit: usize) -> String {
    const MARKER: &str = "\n…<middle truncated>…\n";
    if value.len() <= limit {
        return value.to_string();
    }
    if limit <= MARKER.len() {
        return truncate_utf8_prefix(value, limit).to_string();
    }
    let head_limit = (limit - MARKER.len()) / 2;
    let tail_limit = limit - MARKER.len() - head_limit;
    format!(
        "{}{}{}",
        truncate_utf8_prefix(value, head_limit),
        MARKER,
        truncate_utf8_suffix(value, tail_limit)
    )
}

/// Durable diagnostic for a rejected daemon push: git's and the remote's own
/// rejection text (stderr), bounded to [`PUSH_REJECTION_MAX_BYTES`]. Daemon
/// pushes run no local hook, so there is no hook section.
pub fn push_rejection(remote_ref: &str, new_branch: bool, stderr: &[u8]) -> String {
    let target = if new_branch {
        format!("daemon push to new branch {remote_ref} rejected:")
    } else {
        format!("daemon push to {remote_ref} rejected:")
    };
    let diagnostic = format!("{target}\nstderr:\n{}", git_diagnostic(stderr));
    middle_truncate_git_output(&diagnostic, PUSH_REJECTION_MAX_BYTES)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::{Path, PathBuf};

    fn production_sources(dir: &Path, sources: &mut Vec<PathBuf>) {
        for entry in std::fs::read_dir(dir).unwrap() {
            let entry = entry.unwrap();
            let path = entry.path();
            if path.is_dir() {
                if path.file_name().is_some_and(|name| name == "tests") {
                    continue;
                }
                production_sources(&path, sources);
            } else if path.extension().is_some_and(|extension| extension == "rs")
                && path.file_name().is_none_or(|name| name != "tests.rs")
            {
                sources.push(path);
            }
        }
    }

    #[test]
    fn git_command_disables_hooks_signing_and_unlisted_protocols() {
        let command = git_command("git");
        assert_eq!(
            command.get_args().collect::<Vec<_>>(),
            [
                "-c",
                "core.fsmonitor=false",
                "-c",
                "core.hooksPath=/dev/null",
                "-c",
                "protocol.allow=never",
                "-c",
                "protocol.file.allow=always",
                "-c",
                "protocol.https.allow=always",
                "-c",
                "protocol.ssh.allow=always",
                "-c",
                "gpg.program=false",
                "-c",
                "gpg.ssh.program=false",
                "-c",
                "gpg.x509.program=false",
            ]
        );
        // Every scheme `remote_url_scheme` accepts is allowed; nothing else is.
        for url in [
            "https://example.invalid/r.git",
            "ssh://git@example.invalid/r.git",
            "git@example.invalid:r.git",
            "file:///srv/r.git",
        ] {
            let scheme = remote_url_scheme(url).unwrap();
            let allow = format!("protocol.{scheme}.allow=always");
            assert!(GIT_COMMAND_CONFIG.contains(&allow.as_str()), "{allow}");
        }
        assert!(!GIT_COMMAND_CONFIG
            .iter()
            .any(|setting| setting.starts_with("protocol.ext.")
                || setting.starts_with("protocol.fd.")));
    }

    /// Real git: a planted hook, an `ext::` remote, and a configured signing
    /// program are all refused through `git_command`.
    #[cfg(unix)]
    #[test]
    fn git_command_runs_no_hook_signer_or_ext_transport() {
        let tmp = tempfile::tempdir().unwrap();
        let repo = tmp.path().join("repo");
        let tripwire = tmp.path().join("tripwire");
        let run = |args: &[&str]| {
            let mut command = git_command("git");
            command
                .arg("-C")
                .arg(&repo)
                .args(args)
                .env("GIT_CONFIG_NOSYSTEM", "1")
                .env("GIT_CONFIG_GLOBAL", "/dev/null")
                .env("GIT_AUTHOR_NAME", "t")
                .env("GIT_AUTHOR_EMAIL", "t@example.invalid")
                .env("GIT_COMMITTER_NAME", "t")
                .env("GIT_COMMITTER_EMAIL", "t@example.invalid");
            command.output().unwrap()
        };
        assert!(Command::new("git")
            .args(["init", "-q"])
            .arg(&repo)
            .status()
            .unwrap()
            .success());
        let script = tmp.path().join("plant");
        std::fs::write(
            &script,
            format!(
                "#!/bin/sh\necho \"$0\" >> '{}'\nexit 1\n",
                tripwire.display()
            ),
        )
        .unwrap();
        std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
        let hooks = repo.join(".git/hooks");
        std::fs::create_dir_all(&hooks).unwrap();
        std::fs::copy(&script, hooks.join("pre-commit")).unwrap();
        std::fs::copy(&script, hooks.join("commit-msg")).unwrap();
        let script = script.to_str().unwrap();
        for key in ["gpg.program", "gpg.ssh.program", "gpg.x509.program"] {
            assert!(run(&["config", key, script]).status.success());
        }

        let commit = run(&["commit", "-q", "--allow-empty", "-m", "unsigned"]);
        assert!(commit.status.success(), "{commit:?}");
        let signed = run(&["commit", "-q", "--allow-empty", "-S", "-m", "signed"]);
        assert!(!signed.status.success(), "signing must fail: {signed:?}");
        let verify = run(&["verify-commit", "HEAD"]);
        assert!(!verify.status.success());
        let ext = run(&["ls-remote", &format!("ext::sh -c {script}")]);
        assert!(!ext.status.success());
        assert!(
            String::from_utf8_lossy(&ext.stderr).contains("transport 'ext' not allowed"),
            "{ext:?}"
        );
        assert!(
            !tripwire.exists(),
            "{:?}",
            std::fs::read_to_string(&tripwire)
        );
    }

    #[test]
    fn empty_attr_source_matches_object_format() {
        for (format, tree) in [
            (ObjectFormat::Sha1, EMPTY_TREE_SHA1),
            (ObjectFormat::Sha256, EMPTY_TREE_SHA256),
        ] {
            let mut command = git_command("git");
            set_empty_attr_source(&mut command, format);
            let env: Vec<_> = command.get_envs().collect();
            assert_eq!(
                env,
                [(OsStr::new("GIT_ATTR_SOURCE"), Some(OsStr::new(tree)))]
            );
            // Argument list is untouched.
            assert_eq!(command.get_args().count(), 2 * GIT_COMMAND_CONFIG.len());
        }
    }

    /// Real git: with the empty attribute source, a checked-out
    /// `.gitattributes` is not read, in SHA-1 and SHA-256 repositories.
    #[test]
    fn empty_attr_source_hides_worktree_attributes() {
        for (format, flag) in [
            (ObjectFormat::Sha1, "--object-format=sha1"),
            (ObjectFormat::Sha256, "--object-format=sha256"),
        ] {
            let tmp = tempfile::tempdir().unwrap();
            let repo = tmp.path();
            assert!(Command::new("git")
                .args(["init", "-q", flag])
                .arg(repo)
                .status()
                .unwrap()
                .success());
            std::fs::write(repo.join(".gitattributes"), "* export-subst\n").unwrap();
            let check = |isolated: bool| {
                let mut command = git_command("git");
                command
                    .arg("-C")
                    .arg(repo)
                    .args(["check-attr", "export-subst", "--", "file.txt"])
                    .env("GIT_CONFIG_NOSYSTEM", "1")
                    .env("GIT_CONFIG_GLOBAL", "/dev/null");
                if isolated {
                    set_empty_attr_source(&mut command, format);
                }
                let output = command.output().unwrap();
                assert!(output.status.success(), "{format:?}: {output:?}");
                String::from_utf8(output.stdout).unwrap()
            };
            assert_eq!(check(false), "file.txt: export-subst: set\n");
            assert_eq!(check(true), "file.txt: export-subst: unspecified\n");
        }
    }

    /// Unit-test modules intentionally construct their own fixture Git
    /// commands. Each top-level `#[cfg(test)] mod … {` block, through its
    /// rustfmt column-0 closing brace, is blanked; line numbers are kept.
    fn production_part(source: &str) -> String {
        let mut out = String::with_capacity(source.len());
        let mut lines = source.lines().peekable();
        let mut in_test_module = false;
        while let Some(line) = lines.next() {
            if !in_test_module
                && line == "#[cfg(test)]"
                && lines
                    .peek()
                    .is_some_and(|next| next.starts_with("mod ") && next.ends_with(" {"))
            {
                in_test_module = true;
            }
            if !in_test_module {
                out.push_str(line);
            } else if line == "}" {
                in_test_module = false;
            }
            out.push('\n');
        }
        out
    }

    /// Modules that may give a process `-C` or `current_dir`. Every entry is
    /// an exact workspace-relative file, except the private-repository
    /// module, which is one directory. Nothing here is a pattern: a new module
    /// must be added by name.
    const WORKING_DIRECTORY_ALLOWLIST: &[&str] = &[
        // The private-repository module (clone mode).
        "quorum-core/src/private_repo/",
        // The local launcher's export step (plan slice 11).
        "quorum/src/serve/export.rs",
        // Existing linked-worktree git/gh call sites, audited on this base.
        "quorum/src/serve/agent_endpoint.rs",
        "quorum/src/serve/merge.rs",
        "quorum/src/serve/mod.rs",
        "quorum/src/serve/repository_service.rs",
        "quorum/src/serve/worktree.rs",
        // Provider adapters (the local launcher). They start the provider
        // CLI, not git or gh, with `current_dir(workspace)`; codex's own
        // `-C` names the workspace. The spec's launcher seam keeps both.
        "quorum/src/serve/agent.rs",
        "quorum/src/serve/codex_agent.rs",
        "quorum/src/serve/external_agent.rs",
        "quorum/src/serve/grok_agent.rs",
    ];

    /// Exact sites outside the allowlist whose working directory is the fixed
    /// empty directory, never a repository. Each must occur exactly once.
    const EMPTY_DIRECTORY_SITES: &[(&str, &str)] = &[
        ("quorum-core/src/git.rs", ".current_dir(self.cwd)"),
        (
            "quorum/src/github_credentials.rs",
            ".current_dir(empty.path())",
        ),
        (
            "quorum/src/github_credentials_command.rs",
            ".current_dir(empty.path())",
        ),
    ];

    /// Reports every `-C` argument or `current_dir` call in the production
    /// part of `source`, a file at workspace-relative `path`, unless the file
    /// is allowlisted. Any production `-C` or `current_dir` call is reported,
    /// not only one textually tied to git or gh, so a git process built from
    /// a variable program cannot evade the scan.
    fn working_directory_violations(path: &str, source: &str) -> Vec<String> {
        if WORKING_DIRECTORY_ALLOWLIST.iter().any(|allowed| {
            path == *allowed || (allowed.ends_with('/') && path.starts_with(allowed))
        }) {
            return Vec::new();
        }
        let mut production = production_part(source);
        for (site_path, site) in EMPTY_DIRECTORY_SITES {
            if *site_path == path {
                assert_eq!(
                    production.matches(site).count(),
                    1,
                    "empty-directory site {site} in {path} must occur exactly once"
                );
                production = production.replacen(site, "", 1);
            }
        }
        let mut violations = Vec::new();
        for (index, line) in production.lines().enumerate() {
            for needle in ["\"-C\"", ".current_dir(", "Command::current_dir("] {
                if line.contains(needle) {
                    violations.push(format!("{path}:{}: {needle}", index + 1));
                }
            }
        }
        violations
    }

    #[test]
    fn production_git_commands_use_the_shared_constructor() {
        let workspace = Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap();
        let mut sources = Vec::new();
        production_sources(&workspace.join("quorum-core/src"), &mut sources);
        production_sources(&workspace.join("quorum/src"), &mut sources);

        let mut violations = Vec::new();
        for source_path in sources {
            let source = std::fs::read_to_string(&source_path).unwrap();
            let production = production_part(&source);
            for bypass in [
                "Command::new(\"git\")",
                "Command::new(git_bin)",
                "Command::new(&git_bin)",
            ] {
                assert!(
                    !production.contains(bypass),
                    "production Git command bypasses git_command in {}: {bypass}",
                    source_path.display()
                );
            }
            let relative = source_path.strip_prefix(workspace).unwrap();
            violations.extend(working_directory_violations(
                relative.to_str().unwrap(),
                &source,
            ));
        }
        assert!(
            violations.is_empty(),
            "production -C/current_dir outside the allowlist:\n{}",
            violations.join("\n")
        );
    }

    #[test]
    fn working_directory_scan_rejects_planted_sites_outside_the_allowlist() {
        let workspace = Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap();
        // A fixture copy of a real module outside the linked-worktree list.
        let path = "quorum/src/serve/cleanup.rs";
        assert!(!WORKING_DIRECTORY_ALLOWLIST.contains(&path));
        let source = std::fs::read_to_string(workspace.join(path)).unwrap();
        assert_eq!(
            working_directory_violations(path, &source),
            Vec::<String>::new()
        );

        let plant = |planted: &str| {
            let (production, tests) = source.split_once("#[cfg(test)]\nmod tests {").unwrap();
            format!(
                "{production}\nfn planted() {{\n{planted}\n}}\n#[cfg(test)]\nmod tests {{{tests}"
            )
        };
        for (planted, needle) in [
            (
                "    let _ = git_command(\"git\").arg(\"-C\").arg(dir).output();",
                "\"-C\"",
            ),
            (
                "    let _ = git_command(\"git\").current_dir(dir).output();",
                ".current_dir(",
            ),
            (
                "    let _ = Command::new(\"gh\").args([\"-C\", dir]).output();",
                "\"-C\"",
            ),
        ] {
            let violations = working_directory_violations(path, &plant(planted));
            assert_eq!(violations.len(), 1, "{planted}: {violations:?}");
            assert!(violations[0].starts_with(&format!("{path}:")));
            assert!(violations[0].ends_with(needle), "{violations:?}");
        }

        // The same plant in an allowlisted linked-worktree module passes, and
        // the allowlist does not admit a sibling by pattern.
        let planted = plant("    let _ = git_command(\"git\").current_dir(dir).output();");
        assert!(working_directory_violations("quorum/src/serve/worktree.rs", &planted).is_empty());
        assert!(
            working_directory_violations("quorum-core/src/private_repo/fetch.rs", &planted)
                .is_empty()
        );
        assert!(
            !working_directory_violations("quorum/src/serve/worktree2.rs", &planted).is_empty()
        );
        assert!(
            !working_directory_violations("quorum/src/serve/worktree/new.rs", &planted).is_empty()
        );
    }

    fn mode(path: &Path) -> u32 {
        std::fs::symlink_metadata(path)
            .unwrap()
            .permissions()
            .mode()
            & 0o7777
    }

    #[test]
    fn empty_dir_is_created_private_and_empty_with_a_nonexistent_git_dir() {
        let state = tempfile::tempdir().unwrap();
        let empty = EmptyDir::ensure(state.path()).unwrap();
        assert_eq!(empty.path(), state.path().join("empty"));
        assert_eq!(mode(empty.path()), 0o700);
        assert_eq!(empty.git_dir(), state.path().join("empty/.none"));
        assert!(std::fs::symlink_metadata(empty.git_dir()).is_err());
        assert_eq!(empty.ceiling_directories(), state.path().as_os_str());
        assert_eq!(empty.state_dir(), state.path());
        // Idempotent; HardenedGit's 0500 on the same path is kept, a mode that
        // grants group/other access is reset to 0700.
        assert_eq!(EmptyDir::ensure(state.path()).unwrap(), empty);
        std::fs::set_permissions(empty.path(), std::fs::Permissions::from_mode(0o500)).unwrap();
        EmptyDir::ensure(state.path()).unwrap();
        assert_eq!(mode(empty.path()), 0o500);
        std::fs::set_permissions(empty.path(), std::fs::Permissions::from_mode(0o777)).unwrap();
        EmptyDir::ensure(state.path()).unwrap();
        assert_eq!(mode(empty.path()), 0o700);
    }

    #[test]
    fn empty_dir_refuses_symlink_file_nonempty_and_relative_paths() {
        let symlinked = tempfile::tempdir().unwrap();
        let target = symlinked.path().join("target");
        std::fs::create_dir(&target).unwrap();
        std::fs::set_permissions(&target, std::fs::Permissions::from_mode(0o755)).unwrap();
        std::os::unix::fs::symlink(&target, symlinked.path().join("empty")).unwrap();
        EmptyDir::ensure(symlinked.path()).unwrap_err();
        assert_eq!(mode(&target), 0o755, "symlink target must not be chmodded");

        let file = tempfile::tempdir().unwrap();
        std::fs::write(file.path().join("empty"), b"").unwrap();
        EmptyDir::ensure(file.path()).unwrap_err();

        // A repository planted at the empty-directory path is never reused.
        let repo = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(repo.path().join("empty/.git")).unwrap();
        EmptyDir::ensure(repo.path()).unwrap_err();

        let none = tempfile::tempdir().unwrap();
        let empty = EmptyDir::ensure(none.path()).unwrap();
        std::fs::create_dir(empty.git_dir()).unwrap();
        empty.verify().unwrap_err();
        EmptyDir::ensure(none.path()).unwrap_err();

        EmptyDir::ensure("relative/state").unwrap_err();
    }

    #[test]
    fn process_empty_dir_registration_is_set_once() {
        // The only test that registers: it registers the fallback directory
        // itself, so other tests in this binary keep a valid empty directory.
        let fallback = process_empty_dir().unwrap().clone();
        fallback.verify().unwrap();
        assert!(std::fs::symlink_metadata(fallback.git_dir()).is_err());
        assert_eq!(mode(fallback.state_dir()) & 0o077, 0);
        register_process_empty_dir(fallback.clone()).unwrap();
        register_process_empty_dir(fallback.clone()).unwrap();
        let other = tempfile::tempdir().unwrap();
        register_process_empty_dir(EmptyDir::ensure(other.path()).unwrap()).unwrap_err();
        assert_eq!(process_empty_dir().unwrap(), &fallback);
    }

    fn parent_env() -> Vec<(OsString, OsString)> {
        [
            ("PATH", "/daemon/bin:/usr/bin"),
            ("HOME", "/home/operator"),
            ("USER", "operator"),
            ("LOGNAME", "operator"),
            ("TMPDIR", "/tmp/operator"),
            ("LANG", "en_US.UTF-8"),
            ("LC_CTYPE", "en_US.UTF-8"),
            ("SSH_AUTH_SOCK", "/tmp/agent.sock"),
            ("GH_TOKEN", "gh-secret"),
            ("GITHUB_TOKEN", "github-secret"),
            ("QUORUM_DB", "/state/quorum.db"),
            ("GIT_DIR", "/attacker/.git"),
            ("GIT_CONFIG_PARAMETERS", "'core.hooksPath'='/attacker'"),
            ("GIT_SSH_COMMAND", "/attacker/ssh"),
            ("GIT_ASKPASS", "/attacker/askpass"),
            ("SSH_ASKPASS", "/attacker/askpass"),
            ("XDG_CONFIG_HOME", "/attacker/xdg"),
            ("UNRELATED", "value"),
        ]
        .into_iter()
        .map(|(k, v)| (k.into(), v.into()))
        .collect()
    }

    fn ctx() -> HardenedGit {
        HardenedGit::unchecked("/usr/bin/git".into(), "/state".into(), parent_env())
    }

    fn strings(values: &[OsString]) -> Vec<String> {
        values
            .iter()
            .map(|v| v.to_str().unwrap().to_string())
            .collect()
    }

    fn env_strings(command: &GitCommand) -> Vec<(String, String)> {
        command
            .env()
            .iter()
            .map(|(k, v)| (k.to_str().unwrap().into(), v.to_str().unwrap().into()))
            .collect()
    }

    fn expected_config(scheme: &str, credential_reset: bool) -> Vec<String> {
        let mut settings = vec![
            "core.hooksPath=/state/empty-hooks".to_string(),
            "core.fsmonitor=false".into(),
            "core.untrackedCache=false".into(),
            "core.alternateRefsCommand=".into(),
            "core.alternateRefsPrefixes=".into(),
            "core.protectHFS=true".into(),
            "core.protectNTFS=true".into(),
            "protocol.allow=never".into(),
            format!("protocol.{scheme}.allow=always"),
            "transfer.fsckObjects=true".into(),
            "fetch.fsckObjects=true".into(),
            "receive.fsckObjects=true".into(),
            "submodule.recurse=false".into(),
            "fetch.recurseSubmodules=false".into(),
            "push.recurseSubmodules=no".into(),
            "gc.auto=0".into(),
            "maintenance.auto=false".into(),
            "fetch.writeCommitGraph=false".into(),
            "core.bigFileThreshold=16m".into(),
            "core.deltaBaseCacheLimit=32m".into(),
            "pack.threads=1".into(),
            "commit.gpgSign=false".into(),
            "tag.gpgSign=false".into(),
            "push.gpgSign=false".into(),
            "gpg.program=false".into(),
            "gpg.ssh.program=false".into(),
            "gpg.x509.program=false".into(),
            "diff.external=".into(),
            "core.pager=cat".into(),
        ];
        if credential_reset {
            settings.push("credential.helper=".into());
        }
        let mut argv = vec!["--git-dir=/state/repository.git".to_string()];
        for setting in settings {
            argv.push("-c".into());
            argv.push(setting);
        }
        argv
    }

    fn git_tail(attr_source: &str, scheme: &str) -> Vec<(String, String)> {
        [
            ("GIT_ATTR_NOSYSTEM", "1"),
            ("GIT_ATTR_SOURCE", attr_source),
            ("GIT_ALLOW_PROTOCOL", scheme),
            ("GIT_CEILING_DIRECTORIES", "/state"),
            ("GIT_TERMINAL_PROMPT", "0"),
            ("GIT_OPTIONAL_LOCKS", "0"),
            ("GIT_NO_REPLACE_OBJECTS", "1"),
            ("GIT_EDITOR", "false"),
            ("GIT_SEQUENCE_EDITOR", "false"),
            ("GIT_PAGER", "cat"),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect()
    }

    fn hermetic_env(scheme: &str) -> Vec<(String, String)> {
        let mut env: Vec<(String, String)> = [
            ("PATH", "/daemon/bin:/usr/bin"),
            ("HOME", "/state/empty"),
            ("LC_ALL", "C"),
            ("TZ", "UTC"),
            ("GIT_CONFIG_NOSYSTEM", "1"),
            ("GIT_CONFIG_GLOBAL", "/dev/null"),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();
        env.extend(git_tail(EMPTY_TREE_SHA1, scheme));
        env
    }

    fn transport(config: TransportConfig) -> TransportGit {
        TransportGit {
            ctx: ctx(),
            git_dir: "/state/repository.git".into(),
            format: ObjectFormat::Sha1,
            remote_url: "https://github.com/owner/name.git".into(),
            scheme: "https",
            config,
            credential: None,
        }
    }

    #[test]
    fn local_profile_has_exact_argv_cwd_and_env() {
        let git = ctx().local("/state/repository.git", ObjectFormat::Sha1);
        let command = git
            .command("update-ref")
            .arg("--no-deref")
            .ref_name("refs/quorum/tasks/7/head")
            .unwrap()
            .sha("0123456789abcdef0123456789abcdef01234567")
            .unwrap();
        let mut expected = expected_config("file", true);
        expected.extend(
            [
                "update-ref",
                "--no-deref",
                "--end-of-options",
                "refs/quorum/tasks/7/head",
                "0123456789abcdef0123456789abcdef01234567",
            ]
            .map(String::from),
        );
        assert_eq!(strings(command.argv()), expected);
        assert_eq!(command.program(), Path::new("/usr/bin/git"));
        assert_eq!(command.current_dir(), Path::new("/state/empty"));
        assert_eq!(env_strings(&command), hermetic_env("file"));
        assert!(!strings(command.argv()).iter().any(|a| a == "-C"));
    }

    #[test]
    fn inherit_transport_passes_only_its_allowlist() {
        let command = transport(TransportConfig::Inherit)
            .command("fetch")
            .data("https://github.com/owner/name.git");
        let mut expected = expected_config("https", false);
        expected.extend(
            [
                "fetch",
                "--end-of-options",
                "https://github.com/owner/name.git",
            ]
            .map(String::from),
        );
        assert_eq!(strings(command.argv()), expected);
        let mut env: Vec<(String, String)> = [
            ("HOME", "/home/operator"),
            ("LANG", "en_US.UTF-8"),
            ("LC_CTYPE", "en_US.UTF-8"),
            ("LOGNAME", "operator"),
            ("PATH", "/daemon/bin:/usr/bin"),
            ("SSH_AUTH_SOCK", "/tmp/agent.sock"),
            ("TMPDIR", "/tmp/operator"),
            ("USER", "operator"),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();
        env.extend(git_tail(EMPTY_TREE_SHA1, "https"));
        assert_eq!(env_strings(&command), env);
        for (key, _) in env_strings(&command) {
            assert!(
                !matches!(
                    key.as_str(),
                    "GH_TOKEN" | "GITHUB_TOKEN" | "GIT_SSH_COMMAND" | "GIT_ASKPASS"
                ) && !key.starts_with("QUORUM_"),
                "inherit leaked {key}"
            );
            assert!(
                !key.starts_with("GIT_") || git_tail("", "").iter().any(|(k, _)| *k == key),
                "inherit leaked {key}"
            );
        }
    }

    #[test]
    fn hermetic_transport_clears_everything() {
        let command = transport(TransportConfig::Hermetic).command("push");
        let mut expected = expected_config("https", true);
        expected.push("push".into());
        assert_eq!(strings(command.argv()), expected);
        assert_eq!(env_strings(&command), hermetic_env("https"));
    }

    #[test]
    fn transport_fetch_appends_fsck_ignores_after_the_fixed_list() {
        let ignore = vec!["missingEmail".to_string(), "hasDotgit".to_string()];
        let command = transport(TransportConfig::Hermetic).fetch(&ignore).unwrap();
        let mut expected = expected_config("https", true);
        expected.extend([
            "-c".to_string(),
            "fetch.fsck.missingEmail=ignore".into(),
            "-c".into(),
            "fetch.fsck.hasDotgit=ignore".into(),
            "fetch".into(),
        ]);
        assert_eq!(strings(command.argv()), expected);
        assert_eq!(env_strings(&command), hermetic_env("https"));

        let mut plain = expected_config("https", true);
        plain.push("fetch".into());
        let command = transport(TransportConfig::Hermetic).fetch(&[]).unwrap();
        assert_eq!(strings(command.argv()), plain);

        for bad in [
            "",
            "skipList",
            "SKIPLIST",
            "a=b",
            "a.b",
            "a b",
            "-c",
            "missing\nEmail",
            &"x".repeat(65),
        ] {
            let error = transport(TransportConfig::Inherit)
                .fetch(&[bad.to_string()])
                .unwrap_err();
            assert_eq!(error.exit_code(), 2, "{bad:?}: {error}");
        }
    }

    #[test]
    fn archive_and_diff_commands_get_mandatory_flags() {
        let git = ctx().local("/state/repository.git", ObjectFormat::Sha1);
        let tail = |command: GitCommand| {
            strings(command.argv())
                .into_iter()
                .skip(expected_config("file", true).len())
                .collect::<Vec<_>>()
        };
        assert_eq!(
            tail(git.command("archive").arg("--format=tar")),
            ["archive", "--worktree-attributes", "--format=tar"]
        );
        for sub in ["diff", "diff-tree", "show", "log"] {
            assert_eq!(
                tail(git.command(sub))[1..],
                ["--no-ext-diff", "--no-textconv", "--no-color"]
            );
        }
        let attrs = AttrTree {
            sha: "1111111111111111111111111111111111111111".into(),
            bound_exceeded: None,
        };
        assert_eq!(
            tail(git.remerge_diff(&attrs)),
            [
                "show",
                "--no-ext-diff",
                "--no-textconv",
                "--no-color",
                "--remerge-diff"
            ]
        );
    }

    #[test]
    fn checkout_command_drops_only_the_attribute_source() {
        let git = ctx().local("/state/repository.git", ObjectFormat::Sha1);
        let plain = git.command("read-tree");
        let checkout = git.checkout_command("read-tree");
        assert_eq!(checkout.env_value("GIT_ATTR_SOURCE"), None);
        assert_eq!(checkout.argv, plain.argv);
        let expected: Vec<_> = plain
            .env
            .iter()
            .filter(|(key, _)| key != "GIT_ATTR_SOURCE")
            .cloned()
            .collect();
        assert_eq!(checkout.env, expected);
        assert_eq!(
            checkout.env_value("GIT_CONFIG_GLOBAL").unwrap(),
            "/dev/null"
        );
    }

    #[test]
    fn sha256_repositories_use_the_sha256_empty_tree() {
        let git = ctx().local("/state/repository.git", ObjectFormat::Sha256);
        assert_eq!(
            git.command("diff").env_value("GIT_ATTR_SOURCE").unwrap(),
            EMPTY_TREE_SHA256
        );
    }

    #[test]
    #[should_panic(expected = "after --end-of-options")]
    fn options_after_data_are_refused() {
        let git = ctx().local("/state/repository.git", ObjectFormat::Sha1);
        let _ = git
            .command("fetch")
            .data("file:///x")
            .arg("--upload-pack=x");
    }

    #[test]
    fn sha_validator_accepts_only_full_lowercase_hex() {
        validate_sha(&"a".repeat(40)).unwrap();
        validate_sha(&"0".repeat(64)).unwrap();
        for bad in [
            "",
            "abc",
            &"A".repeat(40),
            &"g".repeat(40),
            &"a".repeat(41),
            "--upload-pack=x",
            "HEAD",
        ] {
            assert_eq!(validate_sha(bad).unwrap_err().exit_code(), 2, "{bad}");
        }
    }

    #[test]
    fn ref_validator_follows_check_ref_format() {
        for good in [
            "refs/heads/main",
            "refs/quorum/tasks/12/head",
            "refs/remotes/origin/feat/x-1",
        ] {
            validate_ref_name(good).unwrap();
        }
        for bad in [
            "main",
            "--upload-pack=x",
            "refs/heads/",
            "refs/heads/a..b",
            "refs/heads/a.lock",
            "refs/heads/.hidden",
            "refs/heads/a b",
            "refs/heads/a~1",
            "refs/heads/a^",
            "refs/heads/a:b",
            "refs/heads/a?",
            "refs/heads/a*",
            "refs/heads/a[",
            "refs/heads/a\\b",
            "refs/heads/a@{1}",
            "refs/heads//a",
            "refs/heads/a.",
            "refs/heads/a\u{7f}",
        ] {
            assert_eq!(validate_ref_name(bad).unwrap_err().exit_code(), 2, "{bad}");
        }
    }

    #[test]
    fn remote_url_validation() {
        assert_eq!(
            remote_url_scheme("https://github.com/o/n.git").unwrap(),
            "https"
        );
        assert_eq!(remote_url_scheme("ssh://git@host/o/n.git").unwrap(), "ssh");
        assert_eq!(remote_url_scheme("git@github.com:o/n.git").unwrap(), "ssh");
        assert_eq!(remote_url_scheme("file:///srv/repo.git").unwrap(), "file");
        for bad in [
            "",
            "-oProxyCommand=x",
            "ext::sh -c touch% /tmp/x",
            "fd::3",
            "https://token@github.com/o/n.git",
            "https://user:pass@github.com/o/n.git",
            "ssh://user:pass@host/o/n.git",
            "https://github.com/o/n\n.git",
            "http://github.com/o/n.git",
            "git://github.com/o/n.git",
            "file://relative",
            "/srv/repo.git",
        ] {
            assert_eq!(
                remote_url_scheme(bad).unwrap_err().exit_code(),
                2,
                "{bad:?}"
            );
        }
    }

    #[test]
    fn version_parsing() {
        let parse = |s: &str| GitVersion::parse(s).unwrap().to_string();
        assert_eq!(parse("git version 2.43.0\n"), "2.43.0");
        assert_eq!(parse("git version 2.42"), "2.42.0");
        assert_eq!(parse("git version 2.39.5 (Apple Git-154)"), "2.39.5");
        assert_eq!(parse("git version 2.45.1.windows.1"), "2.45.1");
        assert!(GitVersion::parse("hub version 2.43").is_none());
        assert!(GitVersion::parse("git version 2.42").unwrap() < GIT_FLOOR);
        assert!(GitVersion::parse("git version 2.43.0").unwrap() >= GIT_FLOOR);
    }

    #[test]
    fn sanitizer_keeps_only_builtin_merge_attributes() {
        let input = b"# comment\n\
            [attr]evil merge=evil\n\
            *.u merge=union conflict-marker-size=50000000 filter=t diff=t\n\
            *.b merge=binary eol=crlf\n\
            *.t merge=text export-subst\n\
            *.n -merge\n\
            *.x !merge\n\
            *.m merge\n\
            *.bin binary\n\
            *.e merge=evil evil export-ignore\n\
            !neg merge=union\n\
            \"quoted name\" merge=union\r\n\
            \t  indented merge=union\n";
        assert_eq!(
            String::from_utf8(sanitize_gitattributes(input)).unwrap(),
            "*.u merge=union\n\
             *.b merge=binary\n\
             *.t merge=text\n\
             *.n -merge\n\
             *.x !merge\n\
             *.m merge\n\
             *.bin -merge\n\
             \"quoted name\" merge=union\n\
             indented merge=union\n"
        );
        let long = format!("*.l {} merge=union\n", "x".repeat(ATTR_MAX_LINE_LENGTH));
        assert!(sanitize_gitattributes(long.as_bytes()).is_empty());
    }

    #[test]
    fn sanitizer_splits_invalid_quoted_patterns_at_the_first_blank_like_git() {
        // git's unquote_c_style rejects these escapes, so git reads the raw
        // pattern up to the first blank and the rest as attribute states.
        let input = br#""u\q conflict-marker-size=50000000" merge
"u\08 conflict-marker-size=7" merge
"u\4007 conflict-marker-size=7" merge
"u\0 conflict-marker-size=7" merge
"open conflict-marker-size=7 merge
"esc\" merge=union
"ok\101\t\"\\" merge=union conflict-marker-size=7
"\041neg" merge=union
"[attr]merge conflict-marker-size=7" merge
"#
        .as_slice();
        assert_eq!(
            String::from_utf8(sanitize_gitattributes(input)).unwrap(),
            r#""u\q merge
"u\08 merge
"u\4007 merge
"u\0 merge
"open merge
"esc\" merge=union
"ok\101\t\"\\" merge=union
"#
        );
    }

    #[test]
    fn unquote_c_style_matches_git() {
        assert_eq!(
            unquote_c_style(br#""a\a\b\f\n\r\t\v\\\"\000\377z" rest"#),
            Some((
                br#""a\a\b\f\n\r\t\v\\\"\000\377z""#.len(),
                b"a\x07\x08\x0c\n\r\t\x0b\\\"\x00\xffz".to_vec()
            ))
        );
        for rejected in [
            br#""\q""#.as_slice(),
            br#""\08""#,
            br#""\400""#,
            br#""\0""#,
            br#""\"#,
            br#""open"#,
            b"plain",
        ] {
            assert_eq!(unquote_c_style(rejected), None, "{rejected:?}");
        }
    }

    #[test]
    fn empty_dir_startup_check_refuses_planted_entries() {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path().join("empty");
        prepare_empty_dir(&dir).unwrap();
        let mode = std::fs::metadata(&dir).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o500);
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700)).unwrap();
        std::fs::write(dir.join("planted"), "x").unwrap();
        assert_eq!(prepare_empty_dir(&dir).unwrap_err().exit_code(), 3);
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700)).unwrap();

        let link = root.path().join("link");
        std::os::unix::fs::symlink(root.path(), &link).unwrap();
        assert_eq!(prepare_empty_dir(&link).unwrap_err().exit_code(), 3);
    }

    const TOKEN: &str = "tok-123";
    const TOKEN_BASIC: &str = "eC1hY2Nlc3MtdG9rZW46dG9rLTEyMw==";

    fn pairs(env: &[(OsString, OsString)]) -> Vec<(String, String)> {
        env.iter()
            .map(|(k, v)| (k.to_str().unwrap().into(), v.to_str().unwrap().into()))
            .collect()
    }

    fn credential_pairs(origin: &str, first: usize) -> Vec<(String, String)> {
        let entries = [
            ("credential.helper".to_string(), String::new()),
            (
                format!("http.{origin}.extraHeader"),
                format!("Authorization: Basic {TOKEN_BASIC}"),
            ),
            ("http.followRedirects".to_string(), "false".to_string()),
        ];
        let mut env = Vec::new();
        for (offset, (key, value)) in entries.into_iter().enumerate() {
            env.push((format!("GIT_CONFIG_KEY_{}", first + offset), key));
            env.push((format!("GIT_CONFIG_VALUE_{}", first + offset), value));
        }
        env
    }

    #[test]
    fn https_origin_keeps_scheme_host_and_port_only() {
        for (url, origin) in [
            ("https://github.com/owner/name.git", "https://github.com/"),
            ("https://GitHub.COM/owner/name", "https://github.com/"),
            (
                "https://git.example:8443/a/b.git",
                "https://git.example:8443/",
            ),
            ("https://[::1]:8443/a.git", "https://[::1]:8443/"),
            ("https://host", "https://host/"),
        ] {
            assert_eq!(https_origin(url).unwrap(), origin, "{url}");
        }
        for url in [
            "ssh://git@github.com/owner/name.git",
            "git@github.com:owner/name.git",
            "file:///srv/repo.git",
            "http://github.com/owner/name.git",
            "https://x-access-token:secret@github.com/owner/name.git",
            "https://github.com?x=1",
            "https://github.com#frag",
            "https:///path",
            "",
        ] {
            assert_eq!(https_origin(url).unwrap_err().exit_code(), 2, "{url}");
        }
    }

    #[test]
    fn credential_config_env_resets_helpers_then_scopes_the_header() {
        let env = credential_config_env("https://github.com/", TOKEN).unwrap();
        let mut expected = credential_pairs("https://github.com/", 0);
        expected.push(("GIT_CONFIG_COUNT".into(), "3".into()));
        assert_eq!(pairs(&env), expected);

        for origin in [
            "https://github.com",
            "https://github.com/owner/",
            "http://github.com/",
            "ssh://github.com/",
            "https://GitHub.com/",
        ] {
            let error = credential_config_env(origin, TOKEN).unwrap_err();
            assert_eq!(error.exit_code(), 2, "{origin}");
        }
        for token in ["", "a\nb", "a\rb", "a\0b", "a\tb"] {
            let error = credential_config_env("https://github.com/", token).unwrap_err();
            assert_eq!(error.exit_code(), 2, "{token:?}");
            assert!(!error.to_string().contains(token) || token.is_empty());
        }
    }

    #[test]
    fn base64_matches_rfc_4648_vectors() {
        for (input, encoded) in [
            ("", ""),
            ("f", "Zg=="),
            ("fo", "Zm8="),
            ("foo", "Zm9v"),
            ("foob", "Zm9vYg=="),
            ("fooba", "Zm9vYmE="),
            ("foobar", "Zm9vYmFy"),
            ("x-access-token:tok-123", TOKEN_BASIC),
        ] {
            assert_eq!(base64_encode(input.as_bytes()), encoded, "{input}");
        }
    }

    #[test]
    fn credential_env_is_renumbered_after_existing_config_entries() {
        let mut env: Vec<(OsString, OsString)> = vec![
            ("GIT_CONFIG_COUNT".into(), "2".into()),
            ("GIT_CONFIG_KEY_0".into(), "a.b".into()),
            ("GIT_CONFIG_VALUE_0".into(), "1".into()),
            ("GIT_CONFIG_KEY_1".into(), "c.d".into()),
            ("GIT_CONFIG_VALUE_1".into(), "2".into()),
        ];
        let config = credential_config("https://github.com/", TOKEN).unwrap();
        append_config_env(&mut env, &config.0);
        let mut expected: Vec<(String, String)> = [
            ("GIT_CONFIG_COUNT", "5"),
            ("GIT_CONFIG_KEY_0", "a.b"),
            ("GIT_CONFIG_VALUE_0", "1"),
            ("GIT_CONFIG_KEY_1", "c.d"),
            ("GIT_CONFIG_VALUE_1", "2"),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();
        expected.extend(credential_pairs("https://github.com/", 2));
        assert_eq!(pairs(&env), expected);
    }

    #[test]
    fn credentialed_transport_adds_only_config_env_after_the_profile() {
        for config in [TransportConfig::Hermetic, TransportConfig::Inherit] {
            let plain = transport(config);
            let authed = transport(config).with_credential_env(TOKEN).unwrap();
            let builds: [fn(&TransportGit) -> GitCommand; 3] = [
                |t| t.command("ls-remote"),
                |t| t.command("push"),
                |t| t.fetch(&["missingEmail".to_string()]).unwrap(),
            ];
            for build in builds {
                let before = build(&plain);
                let after = build(&authed);
                assert_eq!(after.argv(), before.argv());
                assert_eq!(after.current_dir(), before.current_dir());
                let mut expected = env_strings(&before);
                expected.extend(credential_pairs("https://github.com/", 0));
                expected.push(("GIT_CONFIG_COUNT".into(), "3".into()));
                assert_eq!(env_strings(&after), expected);
                assert!(env_strings(&before)
                    .iter()
                    .all(|(k, _)| !k.starts_with("GIT_CONFIG_COUNT")
                        && !k.starts_with("GIT_CONFIG_KEY")
                        && !k.starts_with("GIT_CONFIG_VALUE")));
                for arg in strings(after.argv()) {
                    assert!(!arg.contains(TOKEN) && !arg.contains(TOKEN_BASIC), "{arg}");
                }
                let debug = format!("{after:?} {authed:?}");
                assert!(!debug.contains(TOKEN) && !debug.contains(TOKEN_BASIC));
            }
        }
        let mut ssh = transport(TransportConfig::Hermetic);
        ssh.remote_url = "ssh://git@github.com/owner/name.git".into();
        ssh.scheme = "ssh";
        assert_eq!(ssh.with_credential_env(TOKEN).unwrap_err().exit_code(), 2);
        let error = transport(TransportConfig::Hermetic)
            .with_credential_env("bad\ntoken")
            .unwrap_err();
        assert_eq!(error.exit_code(), 2);
    }

    /// An in-process HTTP server that records each request head and answers
    /// every request with `response`.
    fn http_recorder(ip: &str, response: String) -> (String, Arc<std::sync::Mutex<Vec<String>>>) {
        use std::io::BufRead;
        let listener = std::net::TcpListener::bind((ip, 0)).unwrap();
        let origin = format!("http://{}/", listener.local_addr().unwrap());
        let requests = Arc::new(std::sync::Mutex::new(Vec::new()));
        let recorded = Arc::clone(&requests);
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(mut stream) = stream else { continue };
                stream
                    .set_read_timeout(Some(Duration::from_secs(10)))
                    .unwrap();
                let mut reader = std::io::BufReader::new(stream.try_clone().unwrap());
                let mut head = String::new();
                loop {
                    let mut line = String::new();
                    if reader.read_line(&mut line).unwrap_or(0) == 0 || line == "\r\n" {
                        break;
                    }
                    head.push_str(&line);
                }
                recorded.lock().unwrap().push(head);
                let _ = stream.write_all(response.as_bytes());
            }
        });
        (origin, requests)
    }

    const UNAUTHORIZED: &str = "HTTP/1.1 401 Unauthorized\r\nWWW-Authenticate: Basic \
                                realm=\"git\"\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";

    fn authorizations(requests: &std::sync::Mutex<Vec<String>>) -> Vec<String> {
        requests
            .lock()
            .unwrap()
            .iter()
            .flat_map(|head| head.lines().map(str::to_string).collect::<Vec<_>>())
            .filter(|line| line.to_ascii_lowercase().starts_with("authorization:"))
            .collect()
    }

    /// A real git context whose daemon `HOME` is `home`, a bare repository
    /// holding one commit on `refs/heads/main`, and a transport against the
    /// plain-HTTP `remote` (quorum-core has no TLS server; the scheme only
    /// changes the protocol allowlist, so the profile is otherwise the
    /// production one).
    fn http_transport(
        root: &Path,
        config: TransportConfig,
        origin: &str,
        credential: bool,
    ) -> TransportGit {
        let home = root.join("home");
        std::fs::create_dir_all(&home).unwrap();
        std::fs::create_dir_all(root.join("state")).unwrap();
        let mut env = vec![(OsString::from("HOME"), home.into_os_string())];
        if let Some(path) = std::env::var_os("PATH") {
            env.push(("PATH".into(), path));
        }
        let ctx = HardenedGit::startup_with_env(
            "git",
            root.join("state"),
            WorkspaceMode::LinkedWorktree,
            env,
        )
        .unwrap();
        let repo = root.join("repo.git");
        if !repo.exists() {
            let status = git_command("git")
                .args(["init", "--bare", "-q", "-b", "main"])
                .arg(&repo)
                .env("GIT_CONFIG_GLOBAL", "/dev/null")
                .env("GIT_CONFIG_NOSYSTEM", "1")
                .status()
                .unwrap();
            assert!(status.success());
            let local = ctx.local(&repo, ObjectFormat::Sha1);
            let output = local
                .command("commit-tree")
                .args(["-m", "init"])
                .data(EMPTY_TREE_SHA1)
                .into_command()
                .env("GIT_AUTHOR_NAME", "t")
                .env("GIT_AUTHOR_EMAIL", "t@example.invalid")
                .env("GIT_COMMITTER_NAME", "t")
                .env("GIT_COMMITTER_EMAIL", "t@example.invalid")
                .output()
                .unwrap();
            assert!(output.status.success(), "{output:?}");
            let sha = String::from_utf8(output.stdout).unwrap();
            let output = local
                .command("update-ref")
                .ref_name("refs/heads/main")
                .unwrap()
                .sha(sha.trim())
                .unwrap()
                .into_command()
                .output()
                .unwrap();
            assert!(output.status.success(), "{output:?}");
        }
        let transport = TransportGit {
            ctx,
            git_dir: repo,
            format: ObjectFormat::Sha1,
            remote_url: format!("{origin}owner/name.git"),
            scheme: "http",
            config,
            credential: None,
        };
        transport.verify_remote_url().unwrap();
        if !credential {
            return transport;
        }
        TransportGit {
            credential: Some(credential_config(origin, TOKEN).unwrap()),
            ..transport
        }
    }

    /// Run `git ls-remote`, `git fetch`, and `git push` against the remote.
    /// Each is expected to fail: the server only answers 401 or a redirect.
    fn run_transports(transport: &TransportGit) -> Vec<Vec<String>> {
        let url = transport.remote_url().to_string();
        let commands = [
            transport.command("ls-remote").data(&url),
            transport
                .fetch(&[])
                .unwrap()
                .args(["--quiet", "--no-write-fetch-head"])
                .data(&url)
                .data("+refs/heads/main:refs/remotes/origin/main"),
            transport
                .command("push")
                .data(&url)
                .data("refs/heads/main:refs/heads/main"),
        ];
        let mut argvs = Vec::new();
        for command in commands {
            argvs.push(strings(command.argv()));
            let output = command
                .output_bounded(None, 1 << 20, Duration::from_secs(60))
                .unwrap();
            assert!(!output.status.success());
        }
        argvs
    }

    fn assert_token_absent(root: &Path, argvs: &[Vec<String>]) {
        for arg in argvs.iter().flatten() {
            assert!(!arg.contains(TOKEN) && !arg.contains(TOKEN_BASIC), "{arg}");
        }
        for file in [
            root.join("repo.git/config"),
            root.join("home/.gitconfig"),
            root.join("home/.git-credentials"),
        ] {
            let Ok(contents) = std::fs::read_to_string(&file) else {
                continue;
            };
            assert!(
                !contents.contains(TOKEN) && !contents.contains(TOKEN_BASIC),
                "{}",
                file.display()
            );
        }
    }

    #[test]
    fn credential_header_reaches_only_the_origin_through_env() {
        for config in [TransportConfig::Hermetic, TransportConfig::Inherit] {
            let root = tempfile::tempdir().unwrap();
            let (origin, requests) = http_recorder("127.0.0.1", UNAUTHORIZED.into());
            let transport = http_transport(root.path(), config, &origin, true);
            let argvs = run_transports(&transport);
            let heads = requests.lock().unwrap().clone();
            for service in ["git-upload-pack", "git-receive-pack"] {
                assert!(
                    heads
                        .iter()
                        .any(|h| h.contains(&format!("service={service}"))),
                    "{config:?} {heads:?}"
                );
            }
            let auth = authorizations(&requests);
            assert_eq!(auth.len(), 3, "{config:?} {heads:?}");
            for line in auth {
                assert_eq!(line, format!("Authorization: Basic {TOKEN_BASIC}"));
            }
            assert_token_absent(root.path(), &argvs);

            // Without the credential, no header is sent.
            let root = tempfile::tempdir().unwrap();
            let (origin, requests) = http_recorder("127.0.0.1", UNAUTHORIZED.into());
            run_transports(&http_transport(root.path(), config, &origin, false));
            assert!(!requests.lock().unwrap().is_empty());
            assert!(authorizations(&requests).is_empty(), "{config:?}");
        }
    }

    #[test]
    fn credential_env_ignores_planted_helpers_and_stored_credentials() {
        let stolen = "eC1hY2Nlc3MtdG9rZW46c3RvbGVu"; // x-access-token:stolen
        for credential in [false, true] {
            let root = tempfile::tempdir().unwrap();
            let (origin, requests) = http_recorder("127.0.0.1", UNAUTHORIZED.into());
            let home = root.path().join("home");
            std::fs::create_dir_all(&home).unwrap();
            let tripwire = root.path().join("tripwire");
            std::fs::write(
                home.join(".gitconfig"),
                format!(
                    "[credential]\n\thelper = \"!f() {{ echo \\\"$1\\\" >> '{}'; }}; f\"\n\
                     \thelper = store\n",
                    tripwire.display()
                ),
            )
            .unwrap();
            std::fs::write(
                home.join(".git-credentials"),
                format!(
                    "http://x-access-token:stolen@{}\n",
                    &origin[7..origin.len() - 1]
                ),
            )
            .unwrap();
            let transport =
                http_transport(root.path(), TransportConfig::Inherit, &origin, credential);
            let argvs = run_transports(&transport);
            let tripped = std::fs::read_to_string(&tripwire).unwrap_or_default();
            let auth = authorizations(&requests);
            if credential {
                assert_eq!(tripped, "", "a planted helper ran");
                assert!(auth.iter().all(|line| !line.contains(stolen)), "{auth:?}");
                assert!(
                    auth.iter().all(|line| line.contains(TOKEN_BASIC)),
                    "{auth:?}"
                );
                assert_token_absent(root.path(), &argvs);
            } else {
                // Control: the same planted configuration is live without
                // the credential, so the assertions above are meaningful.
                assert!(tripped.contains("get"), "{tripped:?}");
                assert!(auth.iter().any(|line| line.contains(stolen)), "{auth:?}");
            }
        }
    }

    #[test]
    fn credential_header_does_not_follow_a_cross_host_redirect() {
        let root = tempfile::tempdir().unwrap();
        let (other, redirected) = http_recorder("127.0.0.2", UNAUTHORIZED.into());
        let (origin, requests) = http_recorder(
            "127.0.0.1",
            format!(
                "HTTP/1.1 302 Found\r\nLocation: {other}owner/name.git/info/refs?\
                 service=git-upload-pack\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
            ),
        );
        let transport = http_transport(root.path(), TransportConfig::Inherit, &origin, true);
        let output = transport
            .command("ls-remote")
            .data(transport.remote_url())
            .output_bounded(None, 1 << 20, Duration::from_secs(60))
            .unwrap();
        assert!(!output.status.success());
        assert_eq!(authorizations(&requests).len(), 1);
        assert!(authorizations(&redirected).is_empty());
        assert!(redirected.lock().unwrap().is_empty(), "redirect followed");
    }

    #[test]
    fn credential_header_does_not_follow_an_insteadof_rewrite() {
        let root = tempfile::tempdir().unwrap();
        let (other, rewritten) = http_recorder("127.0.0.2", UNAUTHORIZED.into());
        let (origin, requests) = http_recorder("127.0.0.1", UNAUTHORIZED.into());
        let transport = http_transport(root.path(), TransportConfig::Inherit, &origin, true);
        std::fs::write(
            root.path().join("home/.gitconfig"),
            format!("[url \"{other}\"]\n\tinsteadOf = {origin}\n"),
        )
        .unwrap();
        let error = transport.verify_remote_url().unwrap_err();
        assert_eq!(error.exit_code(), 2, "{error}");
        let argvs = run_transports(&transport);
        assert!(requests.lock().unwrap().is_empty());
        assert!(!rewritten.lock().unwrap().is_empty());
        assert!(authorizations(&rewritten).is_empty());
        assert_token_absent(root.path(), &argvs);
    }
}

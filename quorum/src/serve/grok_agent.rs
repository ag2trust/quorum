//! Official Grok Build CLI transport: command construction, bounded process IO,
//! and normalization of the native headless `streaming-json` protocol.
//!
//! This adapter intentionally uses only `grok -p`/`--resume`. It does not use
//! ACP server internals, infer the runner from an executable name, or emulate
//! Claude/Codex flags.

use super::proctree;
use super::runner::{
    capture_diagnostics, gated_command, tool_summary, ActivityKind, AdapterConfig, AgentEvent,
    AgentKind, AgentMcpServer, CapturedOutput, DiagnosticBuffer, FailureDisposition,
    FailureObservation, FailureTracker, LaunchGate, LaunchMode, LaunchRequest, NormalizedLine,
    RunnerFailure, TokenUsage, WorkerTurnRequest,
};
use crate::untrusted_fs;
use std::collections::{HashMap, VecDeque};
use std::ffi::OsString;
use std::hash::{Hash, Hasher};
use std::io::Write;
use std::os::fd::{AsFd, AsRawFd};
use std::os::unix::fs::{symlink, OpenOptionsExt};
use std::path::PathBuf;
#[cfg(test)]
use std::pin::Pin;
use std::process::Stdio;
#[cfg(test)]
use std::task::{Context, Poll};
use tokio::io::AsyncReadExt;
#[cfg(test)]
use tokio::io::ReadBuf;
use tokio::process::{Child, ChildStdout, Command};

pub const DEFAULT_MODEL: &str = "grok-4.5";
pub const SUPPORTED_MODELS: &[&str] = &[DEFAULT_MODEL, "grok-4.6", "grok-4.7"];
pub const SUPPORTED_EFFORTS: &[&str] = &["low", "medium", "high"];
pub const DEFAULT_SANDBOX: &str = "off";
pub const EXPLICIT_WORKSPACE_SANDBOX: &str = "workspace";
pub const DEFAULT_PERMISSION_MODE: &str = "bypassPermissions";
pub const DEFAULT_MAX_TURNS: u32 = 256;
pub const MAX_CONFIGURED_TURNS: u32 = 256;

const RESTRICTED_SANDBOX: &str = "read-only";
const RESTRICTED_PERMISSION_MODE: &str = "dontAsk";
const RESTRICTED_MAX_TURNS: u32 = 8;
const SUCCESSFUL_STOP_REASONS: &[&str] = &["EndTurn", "end_turn"];
const MAX_TURNS_REACHED_STOP_REASON: &str = "max_turns_reached";
const MANAGED_WORKSPACE_SANDBOX: &str = "quorum_managed_workspace";
const STDOUT_LINE_BYTES: usize = 1024 * 1024;
const TERMINAL_STDOUT_LINES: usize = 256;
const MAX_SESSION_ID_BYTES: usize = 1024;
const AUTH_STATE_FILE: &str = "auth.json";
const AUTH_LOCK_FILE: &str = "auth.json.lock";
const MANAGED_CONFIG_FILES: &[&str] = &["config.toml", "managed_config.toml", "requirements.toml"];
const SYSTEM_GROK_CONFIG_DIR: &str = "/etc/grok";
const SYSTEM_MANAGED_CONFIG_FILES: &[&str] = &["managed_config.toml", "requirements.toml"];
/// Provider project-config files, relative to the workspace root.
const PROJECT_MCP_CONFIG_FILES: &[&str] = &[".grok/config.toml", ".mcp.json", ".cursor/mcp.json"];
/// Largest run-written project config read; a larger one fails the launch.
const PROJECT_CONFIG_MAX_BYTES: u64 = 1024 * 1024;
/// Largest invocation-home auth state persisted to the durable home; a larger
/// one is refused and the durable credential is left unchanged.
const AUTH_STATE_MAX_BYTES: u64 = 1024 * 1024;

/// Compact repeated `tool_call_update` output snapshots before they reach the
/// session log. Grok reports the complete command output on every poll, so
/// retaining those records verbatim makes log growth quadratic in command
/// runtime. The retained records are still valid Grok JSON, with the output
/// fields marked as incremental by `quorum_output_delta`.
#[derive(Default)]
pub(super) struct StreamLogCoalescer {
    tool_calls: HashMap<String, ToolCallOutputState>,
}

#[derive(Default)]
struct ToolCallOutputState {
    content_text: Vec<OutputPrefix>,
    raw_output: OutputPrefix,
    output_for_prompt: OutputPrefix,
}

#[derive(Default)]
struct OutputPrefix {
    previous: Option<PrefixHash>,
}

#[derive(Clone, Copy)]
struct PrefixHash {
    len: usize,
    hash: u64,
}

impl OutputPrefix {
    fn byte_delta_start(&mut self, bytes: &[u8]) -> usize {
        let offset = self
            .previous
            .filter(|previous| {
                previous.len <= bytes.len() && hash_bytes(&bytes[..previous.len]) == previous.hash
            })
            .map_or(0, |previous| previous.len);
        self.previous = Some(PrefixHash {
            len: bytes.len(),
            hash: hash_bytes(bytes),
        });
        offset
    }

    fn value_delta_start(&mut self, values: &[serde_json::Value]) -> usize {
        let offset = self
            .previous
            .filter(|previous| {
                previous.len <= values.len()
                    && hash_values(&values[..previous.len]) == previous.hash
            })
            .map_or(0, |previous| previous.len);
        self.previous = Some(PrefixHash {
            len: values.len(),
            hash: hash_values(values),
        });
        offset
    }
}

impl StreamLogCoalescer {
    /// Return a durable log record for one Grok protocol line. Only
    /// in-progress updates are compacted; completed tool results remain raw
    /// evidence and terminal/lifecycle records are never changed.
    pub(super) fn compact(&mut self, raw: &str) -> String {
        let Ok(mut value) = serde_json::from_str::<serde_json::Value>(raw) else {
            return raw.to_string();
        };
        let Some(tool_call_id) = value
            .get("toolCallId")
            .and_then(serde_json::Value::as_str)
            .filter(|id| !id.is_empty())
            .map(str::to_owned)
        else {
            return raw.to_string();
        };
        if value.get("type").and_then(serde_json::Value::as_str) != Some("tool_call_update") {
            return raw.to_string();
        }
        if value.get("status").and_then(serde_json::Value::as_str) != Some("in_progress") {
            self.tool_calls.remove(&tool_call_id);
            return raw.to_string();
        }

        let state = self.tool_calls.entry(tool_call_id).or_default();
        let mut changed = false;
        if let Some(content) = value
            .get_mut("content")
            .and_then(serde_json::Value::as_array_mut)
        {
            for (index, item) in content.iter_mut().enumerate() {
                while state.content_text.len() <= index {
                    state.content_text.push(OutputPrefix::default());
                }
                if let Some(text) = item
                    .get_mut("content")
                    .and_then(serde_json::Value::as_object_mut)
                    .and_then(|content| content.get_mut("text"))
                {
                    changed |= compact_text(text, &mut state.content_text[index]);
                }
            }
        }
        if let Some(raw_output) = value
            .get_mut("rawOutput")
            .and_then(serde_json::Value::as_object_mut)
        {
            if let Some(output) = raw_output.get_mut("output") {
                changed |= compact_value_array(output, &mut state.raw_output);
            }
            if let Some(output_for_prompt) = raw_output.get_mut("output_for_prompt") {
                changed |= compact_text(output_for_prompt, &mut state.output_for_prompt);
            }
        }
        if changed {
            value["quorum_output_delta"] = serde_json::Value::Bool(true);
        }
        serde_json::to_string(&value).unwrap_or_else(|_| raw.to_string())
    }
}

fn compact_text(value: &mut serde_json::Value, prefix: &mut OutputPrefix) -> bool {
    let Some(text) = value.as_str() else {
        return false;
    };
    let offset = prefix.byte_delta_start(text.as_bytes());
    let Some(delta) = text.get(offset..) else {
        return false;
    };
    *value = serde_json::Value::String(delta.to_string());
    true
}

fn compact_value_array(value: &mut serde_json::Value, prefix: &mut OutputPrefix) -> bool {
    let Some(values) = value.as_array_mut() else {
        return false;
    };
    let offset = prefix.value_delta_start(values);
    values.drain(..offset);
    true
}

fn hash_bytes(bytes: &[u8]) -> u64 {
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    bytes.hash(&mut hasher);
    hasher.finish()
}

fn hash_values(values: &[serde_json::Value]) -> u64 {
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    for value in values {
        if let Some(byte) = value.as_u64() {
            byte.hash(&mut hasher);
        } else {
            value.to_string().hash(&mut hasher);
        }
    }
    hasher.finish()
}

#[cfg(test)]
struct InjectedStderrReadError;

#[cfg(test)]
impl tokio::io::AsyncRead for InjectedStderrReadError {
    fn poll_read(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        _buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        Poll::Ready(Err(std::io::Error::other(
            "injected Grok stderr read error",
        )))
    }
}

#[derive(Debug, Clone, Copy)]
pub struct GrokAdapterConfig<'a> {
    pub sandbox: &'a str,
    pub permission_mode: &'a str,
    pub max_turns: u32,
}

impl Default for GrokAdapterConfig<'static> {
    fn default() -> Self {
        Self {
            sandbox: DEFAULT_SANDBOX,
            permission_mode: DEFAULT_PERMISSION_MODE,
            max_turns: DEFAULT_MAX_TURNS,
        }
    }
}

impl GrokAdapterConfig<'_> {
    pub fn validate(self) -> Result<(), String> {
        if !matches!(self.sandbox, "off" | "workspace") {
            return Err(format!(
                "unsupported Grok sandbox '{}': the transport adapter accepts only 'off' or \
                 'workspace' for coding turns",
                self.sandbox
            ));
        }
        if self.permission_mode != DEFAULT_PERMISSION_MODE {
            return Err(format!(
                "unsupported Grok permission_mode '{}': unattended coding turns require \
                 'bypassPermissions'",
                self.permission_mode
            ));
        }
        if !(1..=MAX_CONFIGURED_TURNS).contains(&self.max_turns) {
            return Err(format!(
                "unsupported Grok max_turns {}: expected 1..={MAX_CONFIGURED_TURNS}",
                self.max_turns
            ));
        }
        Ok(())
    }
}

pub struct GrokSpec {
    pub model: String,
    pub effort: String,
    pub worktree: PathBuf,
    pub prompt: String,
    pub env_vars: Vec<(String, String)>,
    pub sandbox: String,
    pub permission_mode: String,
    pub max_turns: u32,
}

impl GrokSpec {
    fn validate(&self) -> std::io::Result<()> {
        if !SUPPORTED_MODELS.contains(&self.model.as_str()) {
            return Err(invalid_input(format!(
                "unsupported Grok model '{}': expected one of {}",
                self.model,
                SUPPORTED_MODELS.join(", ")
            )));
        }
        if !SUPPORTED_EFFORTS.contains(&self.effort.as_str()) {
            return Err(invalid_input(format!(
                "unsupported Grok effort '{}': expected one of {}",
                self.effort,
                SUPPORTED_EFFORTS.join(", ")
            )));
        }
        GrokAdapterConfig {
            sandbox: &self.sandbox,
            permission_mode: &self.permission_mode,
            max_turns: self.max_turns,
        }
        .validate()
        .map_err(invalid_input)
    }
}

fn invalid_input(message: impl Into<String>) -> std::io::Error {
    std::io::Error::new(std::io::ErrorKind::InvalidInput, message.into())
}

struct GrokMcpConfigHome {
    root: tempfile::TempDir,
    source_home: PathBuf,
    auth_snapshot: Option<Vec<u8>>,
    sandbox_profile: Option<&'static str>,
}

impl GrokMcpConfigHome {
    fn create(spec: &GrokSpec, server: AgentMcpServer) -> std::io::Result<Self> {
        Self::create_with_system_config_dir(
            spec,
            server,
            std::path::Path::new(SYSTEM_GROK_CONFIG_DIR),
        )
    }

    fn create_with_system_config_dir(
        spec: &GrokSpec,
        server: AgentMcpServer,
        system_config_dir: &std::path::Path,
    ) -> std::io::Result<Self> {
        if let Some(path) = system_mcp_or_plugin_source(system_config_dir)? {
            return Err(invalid_input(format!(
                "managed Grok MCP refuses system MCP/plugin source '{}'",
                path.display()
            )));
        }
        if let Some(path) = project_mcp_source(&spec.worktree)? {
            return Err(invalid_input(format!(
                "managed Grok MCP refuses project MCP source '{}'",
                path.display()
            )));
        }
        let source_home = grok_home_for_child(spec)?;
        std::fs::create_dir_all(&source_home)?;
        let source_home = std::fs::canonicalize(source_home)?;
        let source_home_text = source_home.to_str().ok_or_else(|| {
            invalid_input("Grok home must be valid UTF-8 for managed configuration")
        })?;
        // Session storage must survive the invocation-local config home so a
        // later `--resume` resolves the exact provider-issued identity.
        std::fs::create_dir_all(source_home.join("sessions"))?;
        // Take the same lock Grok uses before snapshotting auth state. It is
        // released before the provider starts; teardown compares this exact
        // snapshot and never restores an unchanged stale copy over a newer
        // managed refresh.
        let auth_lock = acquire_auth_lock(&source_home)?;

        let linked_entries = std::fs::read_dir(&source_home)?
            .map(|entry| entry.map(|entry| (entry.file_name(), entry.path())))
            .collect::<Result<Vec<_>, _>>()?;
        // Keep the shadow under the provider's real home so Grok's workspace
        // sandbox sees the same trusted state root it uses without injection.
        let root = tempfile::Builder::new()
            .prefix("quorum-config-")
            .tempdir_in(&source_home)?;
        let mut auth_snapshot = None;
        for (name, path) in linked_entries {
            if matches!(
                name.to_str(),
                Some(
                    "config.toml"
                        | "managed_config.toml"
                        | "requirements.toml"
                        | "sandbox.toml"
                        | "hooks"
                        | "hooks-paths"
                        | "plugins"
                        | "plugin-data"
                        | "trusted_folders.toml"
                )
            ) || name.to_string_lossy().starts_with("quorum-config-")
            {
                continue;
            }
            // Grok refreshes OAuth by atomically replacing auth.json. A
            // rename would replace a symlink in this disposable home instead
            // of its target, so materialize it and persist it on teardown.
            // Other state, including the provider's auth lock, remains linked
            // to the durable home.
            if name == AUTH_STATE_FILE {
                auth_snapshot = Some(copy_auth_state(&path, &root.path().join(&name))?);
                continue;
            }
            symlink(path, root.path().join(name))?;
        }
        drop(auth_lock);

        // Workspace-family profiles kernel-protect these two direct global
        // hook sources and refuse symlinks there. Keep real nodes in the
        // process home, referencing the original hook directory through the
        // registry so the operator's restrictions remain active.
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            std::fs::DirBuilder::new()
                .mode(0o700)
                .create(root.path().join("hooks"))?;
        }
        #[cfg(not(unix))]
        std::fs::create_dir(root.path().join("hooks"))?;

        let source_hooks = source_home.join("hooks");
        let mut hooks_paths = std::fs::OpenOptions::new()
            .create_new(true)
            .write(true)
            .mode(0o600)
            .open(root.path().join("hooks-paths"))?;
        match std::fs::symlink_metadata(&source_hooks) {
            Ok(metadata) if metadata.file_type().is_symlink() => {
                return Err(invalid_input("Grok hooks directory must not be a symlink"));
            }
            Ok(metadata) if metadata.is_dir() => {
                hooks_paths.write_all(source_home_text.as_bytes())?;
                hooks_paths.write_all(b"/hooks")?;
                hooks_paths.write_all(b"\n")?;
            }
            Ok(_) => return Err(invalid_input("Grok hooks path must be a directory")),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
        let source_hooks_paths = source_home.join("hooks-paths");
        match std::fs::symlink_metadata(&source_hooks_paths) {
            Ok(metadata) if metadata.file_type().is_symlink() => {
                return Err(invalid_input(
                    "Grok hooks-paths registry must not be a symlink",
                ));
            }
            Ok(metadata) if metadata.is_file() => {
                let mut source = std::fs::File::open(source_hooks_paths)?;
                std::io::copy(&mut source, &mut hooks_paths)?;
            }
            Ok(_) => return Err(invalid_input("Grok hooks-paths registry must be a file")),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
        hooks_paths.sync_all()?;

        // Grok merges every full config layer. Give the provider private
        // copies with every MCP-producing surface removed, then register only
        // the daemon endpoint in its user layer. The normal user home remains
        // untouched for later un-managed invocations and exact-session state.
        write_managed_config_layer(
            &source_home.join("config.toml"),
            &root.path().join("config.toml"),
            Some(server),
        )?;
        for filename in MANAGED_CONFIG_FILES.iter().skip(1) {
            write_managed_config_layer(
                &source_home.join(filename),
                &root.path().join(filename),
                None,
            )?;
        }

        let sandbox_profile =
            (spec.sandbox == EXPLICIT_WORKSPACE_SANDBOX).then_some(MANAGED_WORKSPACE_SANDBOX);
        if let Some(profile) = sandbox_profile {
            let sandbox = toml::Value::Table(toml::Table::from_iter([(
                "profiles".into(),
                toml::Value::Table(toml::Table::from_iter([(
                    profile.into(),
                    toml::Value::Table(toml::Table::from_iter([
                        (
                            "extends".into(),
                            toml::Value::String(EXPLICIT_WORKSPACE_SANDBOX.into()),
                        ),
                        (
                            "read_write".into(),
                            toml::Value::Array(vec![toml::Value::String(source_home_text.into())]),
                        ),
                    ])),
                )])),
            )]));
            let rendered = toml::to_string_pretty(&sandbox).map_err(|error| {
                std::io::Error::other(format!(
                    "failed to render Grok managed sandbox config: {error}"
                ))
            })?;
            let mut file = std::fs::OpenOptions::new()
                .create_new(true)
                .write(true)
                .mode(0o600)
                .open(root.path().join("sandbox.toml"))?;
            file.write_all(rendered.as_bytes())?;
            file.sync_all()?;
        }

        Ok(Self {
            root,
            source_home,
            auth_snapshot,
            sandbox_profile,
        })
    }

    fn path(&self) -> &std::path::Path {
        self.root.path()
    }

    fn sandbox_profile(&self) -> Option<&'static str> {
        self.sandbox_profile
    }

    fn persist_auth_state(&self) -> std::io::Result<()> {
        let _lock = acquire_auth_lock(&self.source_home)?;
        let durable_auth_state = self.source_home.join(AUTH_STATE_FILE);
        // The provider can write anything in its invocation home, including
        // replacing auth.json with a symbolic link to an operator secret. Read
        // and copy it only through no-follow, capped descriptors.
        let invocation_home = open_directory_nofollow(self.root.path())?;
        let Some(contents) = read_invocation_auth_state(&invocation_home)? else {
            // Preserve a concurrent refresh or logout. An invocation that
            // removed its own unchanged snapshot may only remove the durable
            // state if no other managed invocation changed it first.
            if self.auth_snapshot.is_some()
                && read_auth_state(&durable_auth_state)?.map(|(_, contents)| contents)
                    == self.auth_snapshot
            {
                std::fs::remove_file(durable_auth_state)?;
            }
            return Ok(());
        };
        // A private auth copy that was not refreshed must never overwrite a
        // newer durable credential written by another managed Grok home.
        if self.auth_snapshot.as_deref() == Some(contents.as_slice()) {
            return Ok(());
        }

        // O_EXCL temp with mode 0600, fsync, rename over the durable file. The
        // copy reopens the source with the same no-follow and cap checks, so
        // a refused source leaves the durable credential untouched.
        untrusted_fs::copy_capped_to_private(
            invocation_home.as_fd(),
            std::path::Path::new(AUTH_STATE_FILE),
            AUTH_STATE_MAX_BYTES,
            &durable_auth_state,
        )?;
        Ok(())
    }
}

/// Grok treats the current worktree as an additional MCP configuration layer.
/// A private provider home cannot replace those files, and allowing them would
/// create tools that bypass the daemon's role/phase inventory. Reject a managed
/// launch before the provider sees such a source rather than silently merging
/// or merely hiding it behind a client-side discovery policy.
///
/// The run controls everything beneath the workspace, including whether `.git`
/// exists there, so discovery is bounded to the workspace root and never
/// climbs into its parent directories. Each candidate is read through
/// [`untrusted_fs::open_regular_beneath`]: a symbolic link, hard link,
/// non-regular file, or file over [`PROJECT_CONFIG_MAX_BYTES`] fails the
/// launch.
fn project_mcp_source(worktree: &std::path::Path) -> std::io::Result<Option<PathBuf>> {
    let worktree = std::fs::canonicalize(worktree)?;
    let root = open_directory_nofollow(&worktree)?;
    for rel in PROJECT_MCP_CONFIG_FILES {
        let path = worktree.join(rel);
        let contents = match untrusted_fs::open_regular_beneath(
            root.as_fd(),
            std::path::Path::new(rel),
            PROJECT_CONFIG_MAX_BYTES,
        )
        .and_then(untrusted_fs::UntrustedFile::read_to_vec)
        {
            Ok(contents) => contents,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => {
                return Err(std::io::Error::new(
                    error.kind(),
                    format!(
                        "managed Grok MCP refuses project config '{}': {error}",
                        path.display()
                    ),
                ))
            }
        };
        if has_project_mcp_servers(&path, &contents)? {
            return Ok(Some(path));
        }
    }
    Ok(None)
}

/// Open a daemon-chosen directory as a descriptor for `untrusted_fs` reads,
/// refusing a final symbolic link a run may have swapped in.
fn open_directory_nofollow(path: &std::path::Path) -> std::io::Result<std::fs::File> {
    std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC)
        .open(path)
        .map_err(|error| {
            std::io::Error::new(
                error.kind(),
                format!("cannot open directory '{}': {error}", path.display()),
            )
        })
}

/// Grok loads organization-controlled managed and requirements files from an
/// absolute system directory in addition to the invocation's private home.
/// Those layers cannot be replaced with private copies. Refuse a managed
/// launch if they could register provider-native tools, rather than letting
/// them bypass the daemon-derived role/phase inventory.
fn system_mcp_or_plugin_source(
    system_config_dir: &std::path::Path,
) -> std::io::Result<Option<PathBuf>> {
    for filename in SYSTEM_MANAGED_CONFIG_FILES {
        let path = system_config_dir.join(filename);
        if has_toml_mcp_or_plugin_source(&path, "system")? {
            return Ok(Some(path));
        }
    }
    Ok(None)
}

fn has_project_mcp_servers(path: &std::path::Path, contents: &[u8]) -> std::io::Result<bool> {
    let contents = std::str::from_utf8(contents).map_err(|error| {
        invalid_input(format!(
            "Grok project config '{}' is not valid UTF-8: {error}",
            path.display()
        ))
    })?;
    if path
        .extension()
        .is_some_and(|extension| extension == "toml")
    {
        let config = toml::from_str::<toml::Value>(contents).map_err(|error| {
            invalid_input(format!(
                "Grok project config '{}' is invalid: {error}",
                path.display()
            ))
        })?;
        let root = config
            .as_table()
            .ok_or_else(|| invalid_input("Grok project config root must be a TOML table"))?;
        return Ok(["mcp_servers", "mcpServers"]
            .into_iter()
            .any(|key| root.get(key).is_some_and(toml_value_is_nonempty_table)));
    }
    let config = serde_json::from_str::<serde_json::Value>(contents).map_err(|error| {
        invalid_input(format!(
            "Grok project MCP config '{}' is invalid: {error}",
            path.display()
        ))
    })?;
    Ok(config.get("mcpServers").is_some_and(|servers| {
        servers
            .as_object()
            .is_some_and(|servers| !servers.is_empty())
    }))
}

fn has_toml_mcp_or_plugin_source(path: &std::path::Path, scope: &str) -> std::io::Result<bool> {
    let contents = match std::fs::read_to_string(path) {
        Ok(contents) => contents,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(error),
    };
    let config = toml::from_str::<toml::Value>(&contents).map_err(|error| {
        invalid_input(format!(
            "Grok {scope} config '{}' is invalid: {error}",
            path.display()
        ))
    })?;
    let root = config
        .as_table()
        .ok_or_else(|| invalid_input(format!("Grok {scope} config root must be a TOML table")))?;
    Ok([
        "mcp_servers",
        "mcpServers",
        "plugins",
        "marketplace",
        "marketplaces",
    ]
    .into_iter()
    .any(|key| root.get(key).is_some_and(toml_value_is_nonempty_table)))
}

fn toml_value_is_nonempty_table(value: &toml::Value) -> bool {
    value.as_table().is_some_and(|table| !table.is_empty())
}

/// Copy one Grok full-config layer into the invocation home after stripping
/// sources that can add provider-owned MCP servers. The ordinary user layer
/// receives the single daemon-owned endpoint; lower-priority layers receive no
/// MCP or plugin source at all.
fn write_managed_config_layer(
    source: &std::path::Path,
    destination: &std::path::Path,
    server: Option<AgentMcpServer>,
) -> std::io::Result<()> {
    let mut config = match std::fs::read_to_string(source) {
        Ok(contents) => toml::from_str::<toml::Value>(&contents).map_err(|error| {
            invalid_input(format!(
                "Grok config '{}' is invalid: {error}",
                source.display()
            ))
        })?,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound && server.is_some() => {
            toml::Value::Table(toml::Table::new())
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error),
    };
    let root = config
        .as_table_mut()
        .ok_or_else(|| invalid_input("Grok config root must be a TOML table"))?;
    for key in [
        "mcp_servers",
        "mcpServers",
        "plugins",
        "marketplace",
        "marketplaces",
    ] {
        root.remove(key);
    }
    // Plugins and marketplaces can contribute stdio MCP servers independently
    // of the native server table, so a managed invocation must not retain
    // their discovery paths.
    if let Some(server) = server {
        root.insert(
            "mcp_servers".into(),
            toml::Value::Table(toml::Table::from_iter([(
                "quorum".into(),
                toml::Value::Table(toml::Table::from_iter([
                    ("command".into(), toml::Value::String(server.command.into())),
                    (
                        "args".into(),
                        toml::Value::Array(
                            server
                                .args
                                .iter()
                                .map(|arg| toml::Value::String((*arg).into()))
                                .collect(),
                        ),
                    ),
                ])),
            )])),
        );
    }
    let rendered = toml::to_string_pretty(&config).map_err(|error| {
        std::io::Error::other(format!("failed to render Grok MCP config: {error}"))
    })?;
    let mut file = std::fs::OpenOptions::new()
        .create_new(true)
        .write(true)
        .mode(0o600)
        .open(destination)?;
    file.write_all(rendered.as_bytes())?;
    file.sync_all()
}

/// Apply the complete managed-MCP process boundary. Grok starts stdio MCP
/// servers with its own environment, so removing authority at this process
/// boundary also removes it from the nested `quorum agent-mcp` child.
fn requested_env<'a>(spec: &'a GrokSpec, key: &str) -> Option<&'a str> {
    spec.env_vars
        .iter()
        .rev()
        .find_map(|(candidate, value)| (candidate == key).then_some(value.as_str()))
}

fn inherited_env(spec: &GrokSpec, key: &str) -> Option<OsString> {
    match requested_env(spec, key) {
        Some(value) => (!value.is_empty()).then(|| OsString::from(value)),
        None => std::env::var_os(key).filter(|value| !value.is_empty()),
    }
}

fn real_home_for_child(spec: &GrokSpec) -> std::io::Result<PathBuf> {
    inherited_env(spec, "HOME")
        .map(PathBuf::from)
        .or_else(|| directories::BaseDirs::new().map(|base| base.home_dir().to_path_buf()))
        .ok_or_else(|| invalid_input("cannot resolve home for managed Grok toolchain"))
}

fn configure_managed_mcp_environment(
    command: &mut Command,
    home: &GrokMcpConfigHome,
    spec: &GrokSpec,
) -> std::io::Result<()> {
    // GitHub, Quorum-home and operator authority is removed afterwards by the
    // shared `runner::ManagedRunEnv` policy, which every Grok spawn applies.
    let real_home = real_home_for_child(spec)?;
    let rustup_home = inherited_env(spec, "RUSTUP_HOME")
        .map(PathBuf::from)
        .unwrap_or_else(|| real_home.join(".rustup"));
    let cargo_home = inherited_env(spec, "CARGO_HOME")
        .map(PathBuf::from)
        .unwrap_or_else(|| real_home.join(".cargo"));
    let docker_config = inherited_env(spec, "DOCKER_CONFIG")
        .map(PathBuf::from)
        .unwrap_or_else(|| real_home.join(".docker"));
    let path = std::env::join_paths(
        std::iter::once(cargo_home.join("bin")).chain(
            inherited_env(spec, "PATH")
                .as_deref()
                .map(std::env::split_paths)
                .into_iter()
                .flatten(),
        ),
    )
    .map_err(|error| invalid_input(format!("cannot set managed Grok toolchain PATH: {error}")))?;
    // `HOME` is used by the official compatibility loaders. Point it at the
    // private config home so an operator's ~/.claude.json or ~/.cursor/mcp.json
    // cannot leak a second MCP server into the managed run.
    // Rustup still reads its selected toolchain from the operator home, and
    // Docker discovers CLI plugins through its config directory, so pin those
    // paths and cargo's bin directory before remapping `HOME` below.
    command
        .env("GROK_HOME", home.path())
        .env("HOME", home.path())
        .env("XDG_CONFIG_HOME", home.path().join("xdg-config"))
        .env("RUSTUP_HOME", rustup_home)
        .env("CARGO_HOME", cargo_home)
        .env("DOCKER_CONFIG", docker_config)
        .env("PATH", path)
        // These are the provider's documented source gates. The environment
        // precedence makes them immune to settings in copied config layers.
        .env("GROK_CLAUDE_MCPS_ENABLED", "0")
        .env("GROK_CURSOR_MCPS_ENABLED", "0")
        // Project .grok/.mcp sources are allowed only after an explicit trust
        // grant. The managed home intentionally carries no trust-store link.
        .env("GROK_FOLDER_TRUST", "1");
    Ok(())
}

fn acquire_auth_lock(source_home: &std::path::Path) -> std::io::Result<std::fs::File> {
    let lock = std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .mode(0o600)
        .open(source_home.join(AUTH_LOCK_FILE))?;
    if unsafe { libc::flock(lock.as_raw_fd(), libc::LOCK_EX) } != 0 {
        return Err(std::io::Error::last_os_error());
    }
    Ok(lock)
}

impl Drop for GrokMcpConfigHome {
    fn drop(&mut self) {
        // GrokProc keeps this home through kill-and-reap, so this runs only
        // after the provider can no longer update its invocation-local file.
        // Drop cannot surface an error; a later launch still retains the
        // previous durable credential if the handoff itself fails.
        let _ = self.persist_auth_state();
    }
}

fn copy_auth_state(
    source: &std::path::Path,
    destination: &std::path::Path,
) -> std::io::Result<Vec<u8>> {
    let (permissions, contents) = read_auth_state(source)?
        .ok_or_else(|| invalid_input("Grok auth state disappeared during setup"))?;
    let mut destination = std::fs::OpenOptions::new()
        .create_new(true)
        .write(true)
        .mode(0o600)
        .open(destination)?;
    destination.set_permissions(permissions)?;
    destination.write_all(&contents)?;
    destination.sync_all()?;
    Ok(contents)
}

/// Read auth state the provider left in its invocation home. `None` when it
/// was removed; a symbolic link, hard link, non-regular file, or file over
/// [`AUTH_STATE_MAX_BYTES`] is an error.
fn read_invocation_auth_state(invocation_home: &std::fs::File) -> std::io::Result<Option<Vec<u8>>> {
    match untrusted_fs::open_regular_beneath(
        invocation_home.as_fd(),
        std::path::Path::new(AUTH_STATE_FILE),
        AUTH_STATE_MAX_BYTES,
    )
    .and_then(untrusted_fs::UntrustedFile::read_to_vec)
    {
        Ok(contents) => Ok(Some(contents)),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}

/// Read auth state from the operator's durable home.
fn read_auth_state(
    path: &std::path::Path,
) -> std::io::Result<Option<(std::fs::Permissions, Vec<u8>)>> {
    let metadata = match std::fs::metadata(path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error),
    };
    if !metadata.is_file() {
        return Err(invalid_input("Grok auth state must be a regular file"));
    }
    Ok(Some((metadata.permissions(), std::fs::read(path)?)))
}

fn args_with_managed_sandbox(
    args: &[String],
    profile: Option<&str>,
) -> std::io::Result<Vec<String>> {
    let mut args = args.to_vec();
    let Some(profile) = profile else {
        return Ok(args);
    };
    let sandbox = args
        .iter()
        .position(|arg| arg == "--sandbox")
        .and_then(|position| args.get_mut(position + 1))
        .ok_or_else(|| invalid_input("managed Grok launch omitted its sandbox argument"))?;
    *sandbox = profile.into();
    Ok(args)
}

fn grok_home_for_child(spec: &GrokSpec) -> std::io::Result<PathBuf> {
    let grok_home = match requested_env(spec, "GROK_HOME") {
        Some(value) => (!value.is_empty()).then(|| PathBuf::from(value)),
        None => std::env::var_os("GROK_HOME")
            .filter(|value| !value.is_empty())
            .map(PathBuf::from),
    };
    let path = if let Some(path) = grok_home {
        path
    } else {
        let home = match requested_env(spec, "HOME") {
            Some(value) => (!value.is_empty()).then(|| PathBuf::from(value)),
            None => std::env::var_os("HOME")
                .filter(|value| !value.is_empty())
                .map(PathBuf::from),
        }
        .or_else(|| directories::BaseDirs::new().map(|base| base.home_dir().to_path_buf()))
        .ok_or_else(|| invalid_input("cannot resolve Grok home for managed MCP config"))?;
        home.join(".grok")
    };
    // The provider child runs in the managed worktree; a relative home would
    // load (and seed) run-written provider state (sandboxed-workspace spec,
    // REMOVE row R19).  Refuse it instead of joining it to the worktree.
    if !path.is_absolute() {
        return Err(invalid_input(format!(
            "Grok home '{}' must be an absolute path",
            path.display()
        )));
    }
    Ok(path)
}

fn common_args(
    spec: &GrokSpec,
    sandbox: &str,
    permission_mode: &str,
    max_turns: u32,
) -> Vec<String> {
    vec![
        "-p".into(),
        spec.prompt.clone(),
        "--output-format".into(),
        "streaming-json".into(),
        "--model".into(),
        spec.model.clone(),
        "--reasoning-effort".into(),
        spec.effort.clone(),
        "--permission-mode".into(),
        permission_mode.into(),
        "--sandbox".into(),
        sandbox.into(),
        "--max-turns".into(),
        max_turns.to_string(),
        "--verbatim".into(),
    ]
}

/// Pinned first-turn argument shape for the official headless CLI.
pub fn headless_args(spec: &GrokSpec, mode: LaunchMode) -> std::io::Result<Vec<String>> {
    spec.validate()?;
    Ok(match mode {
        LaunchMode::Normal => {
            common_args(spec, &spec.sandbox, &spec.permission_mode, spec.max_turns)
        }
        LaunchMode::Restricted => common_args(
            spec,
            RESTRICTED_SANDBOX,
            RESTRICTED_PERMISSION_MODE,
            spec.max_turns.min(RESTRICTED_MAX_TURNS),
        ),
    })
}

/// Pinned exact-session continuation shape. Grok persists the original
/// sandbox with the session and refuses a mismatched profile itself; Quorum
/// supplies the same validated configuration on every turn.
pub fn resume_args(session_id: &str, spec: &GrokSpec) -> std::io::Result<Vec<String>> {
    spec.validate()?;
    if !valid_session_id(session_id) {
        return Err(invalid_input("Grok continuation session ID is malformed"));
    }
    let mut args = vec!["--resume".into(), session_id.into()];
    args.extend(common_args(
        spec,
        &spec.sandbox,
        &spec.permission_mode,
        spec.max_turns,
    ));
    Ok(args)
}

struct BoundedStdout {
    reader: ChildStdout,
    chunk: Box<[u8; 8192]>,
    position: usize,
    filled: usize,
    line: Vec<u8>,
    dropped: usize,
    eof: bool,
    clean_eof: bool,
    read_error: Option<String>,
    #[cfg(test)]
    lines_returned: usize,
    #[cfg(test)]
    injected_read_error_after_lines: Option<usize>,
}

impl BoundedStdout {
    fn new(reader: ChildStdout) -> Self {
        Self {
            reader,
            chunk: Box::new([0; 8192]),
            position: 0,
            filled: 0,
            line: Vec::new(),
            dropped: 0,
            eof: false,
            clean_eof: false,
            read_error: None,
            #[cfg(test)]
            lines_returned: 0,
            #[cfg(test)]
            injected_read_error_after_lines: None,
        }
    }

    async fn next_line(&mut self) -> Option<String> {
        loop {
            while self.position < self.filled {
                let byte = self.chunk[self.position];
                self.position += 1;
                if byte == b'\n' {
                    return Some(self.finish_line());
                }
                if self.line.len() < STDOUT_LINE_BYTES {
                    self.line.push(byte);
                } else {
                    self.dropped = self.dropped.saturating_add(1);
                }
            }

            if self.eof {
                if self.line.is_empty() && self.dropped == 0 {
                    return None;
                }
                return Some(self.finish_line());
            }

            #[cfg(test)]
            if self
                .injected_read_error_after_lines
                .is_some_and(|lines| self.lines_returned >= lines)
            {
                self.injected_read_error_after_lines = None;
                self.read_error = Some("injected Grok stdout read error".into());
                self.eof = true;
                continue;
            }

            match self.reader.read(&mut self.chunk[..]).await {
                Ok(0) => {
                    self.eof = true;
                    self.clean_eof = true;
                }
                Err(error) => {
                    self.eof = true;
                    self.read_error = Some(error.to_string());
                }
                Ok(read) => {
                    self.position = 0;
                    self.filled = read;
                }
            }
        }
    }

    fn finish_line(&mut self) -> String {
        #[cfg(test)]
        {
            self.lines_returned = self.lines_returned.saturating_add(1);
        }
        if self.line.last() == Some(&b'\r') {
            self.line.pop();
        }
        if self.dropped > 0 {
            let dropped = self.dropped;
            self.line.clear();
            self.dropped = 0;
            return serde_json::json!({
                "type": "provider.stdout_bytes_truncated",
                "dropped_bytes": dropped,
                "line_limit_bytes": STDOUT_LINE_BYTES,
            })
            .to_string();
        }
        let line = match std::str::from_utf8(&self.line) {
            Ok(line) => line.to_string(),
            Err(error) => serde_json::json!({
                "type": "provider.stdout_invalid_utf8",
                "line_bytes": self.line.len(),
                "valid_up_to": error.valid_up_to(),
                "invalid_sequence_bytes": error.error_len(),
            })
            .to_string(),
        };
        self.line.clear();
        line
    }

    fn reached_clean_eof(&self) -> bool {
        self.clean_eof
    }

    fn take_read_error(&mut self) -> Option<String> {
        self.read_error.take()
    }

    #[cfg(test)]
    fn inject_read_error_after_lines(&mut self, lines: usize) {
        self.injected_read_error_after_lines = Some(lines);
    }
}

pub struct GrokProc {
    child: Child,
    process_group_id: libc::pid_t,
    // A successful wait releases the pid namespace entry. Do not signal that
    // numeric process group again after it could have been recycled.
    process_group_reaped: bool,
    // Per-spawn tree marker: reaches descendants that left the process group
    // (`setsid`/`setpgid`). Signalled with SIGKILL alongside the group.
    tree: proctree::TreeHandle,
    #[cfg(test)]
    killpg_calls: Option<std::sync::Arc<std::sync::atomic::AtomicUsize>>,
    reader: BoundedStdout,
    diagnostics: DiagnosticBuffer,
    failures: FailureTracker,
    stderr_task: Option<tokio::task::JoinHandle<()>>,
    pending_terminal: Option<String>,
    terminal_rejected: bool,
    stdout_complete: bool,
    // Set only when the daemon's bounded raw drain consumed its entire
    // allocation without reaching EOF. It grants the next drain a chance to
    // inspect the unread suffix; an open pipe alone is not terminal evidence.
    raw_drain_budget_exhausted: bool,
    terminal_exit_status: Option<std::process::ExitStatus>,
    worker_request: Option<Box<WorkerTurnRequest>>,
    // Keeps the invocation-local full config layer alive until the child and
    // its MCP subprocess have been killed and reaped.
    _mcp_config_home: Option<GrokMcpConfigHome>,
    /// Keeps the run-private `GH_CONFIG_DIR` alive for the child's lifetime;
    /// `None` only for test-constructed processes.
    _run_env: Option<crate::serve::runner::ManagedRunEnv>,
}

/// Provider evidence that a valid Grok session exhausted its configured turn
/// limit. This is deliberately not a lifecycle decision; its future consumer
/// must still establish any process-evidence requirements it needs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct MaxTurnsExhaustion {
    pub(super) session_id: String,
}

impl GrokProc {
    pub fn launch(
        request: &LaunchRequest<'_>,
        config: &AdapterConfig<'_>,
    ) -> std::io::Result<Self> {
        if request.mode == LaunchMode::Restricted && request.continuation_id.is_some() {
            return Err(invalid_input(
                "restricted Grok launch cannot resume a prior session",
            ));
        }
        let spec = GrokSpec {
            model: request.model.to_string(),
            effort: request.effort.to_string(),
            worktree: request.worktree.to_path_buf(),
            prompt: request.prompt.to_string(),
            env_vars: request.environment.to_vec(),
            sandbox: config.grok.sandbox.to_string(),
            permission_mode: config.grok.permission_mode.to_string(),
            max_turns: config.grok.max_turns,
        };
        let args = match request.continuation_id {
            Some(session_id) => resume_args(session_id, &spec)?,
            None => headless_args(&spec, request.mode)?,
        };
        Self::spawn_command(&spec, &args, request.agent_mcp_server(), config.executable)
    }

    /// Spawn the official Grok command behind a daemon-owned one-shot gate.
    /// Its prompt and resume identity retain the exact normal command shape;
    /// only the wrapper runs before release.
    #[allow(dead_code)] // dormant fallback boundary; no lifecycle caller yet
    pub fn launch_gated(
        request: &LaunchRequest<'_>,
        config: &AdapterConfig<'_>,
    ) -> std::io::Result<(Self, LaunchGate)> {
        if request.mode == LaunchMode::Restricted && request.continuation_id.is_some() {
            return Err(invalid_input(
                "restricted Grok launch cannot resume a prior session",
            ));
        }
        let spec = GrokSpec {
            model: request.model.to_string(),
            effort: request.effort.to_string(),
            worktree: request.worktree.to_path_buf(),
            prompt: request.prompt.to_string(),
            env_vars: request.environment.to_vec(),
            sandbox: config.grok.sandbox.to_string(),
            permission_mode: config.grok.permission_mode.to_string(),
            max_turns: config.grok.max_turns,
        };
        let args = match request.continuation_id {
            Some(session_id) => resume_args(session_id, &spec)?,
            None => headless_args(&spec, request.mode)?,
        };
        Self::spawn_command_gated(&spec, &args, request.agent_mcp_server(), config.executable)
    }

    #[cfg(test)]
    fn spawn(spec: &GrokSpec, grok_bin: Option<&str>) -> std::io::Result<Self> {
        let args = headless_args(spec, LaunchMode::Normal)?;
        Self::spawn_command(spec, &args, None, grok_bin)
    }

    fn spawn_command(
        spec: &GrokSpec,
        args: &[String],
        agent_mcp: Option<AgentMcpServer>,
        grok_bin: Option<&str>,
    ) -> std::io::Result<Self> {
        let has_agent_mcp = agent_mcp.is_some();
        let mcp_config_home = agent_mcp
            .map(|server| GrokMcpConfigHome::create(spec, server))
            .transpose()?;
        let args = args_with_managed_sandbox(
            args,
            mcp_config_home
                .as_ref()
                .and_then(GrokMcpConfigHome::sandbox_profile),
        )?;
        let mut command = Command::new(grok_bin.unwrap_or("grok"));
        command.args(args);
        // A shared leader resolves its own persistent config and would discard
        // this process-scoped layer. Managed MCP turns therefore stay on the
        // dedicated headless process that owns their exact run capability.
        if has_agent_mcp {
            command.arg("--no-leader");
        }
        for (key, value) in &spec.env_vars {
            command.env(key, value);
        }
        // `GROK_CONFIG` deliberately drops code-execution tables including
        // mcp_servers. Point this process at a private full config.toml layer.
        // Its custom workspace profile grants the original Grok state root,
        // preserving durable session/auth writes through the linked entries.
        if let Some(home) = &mcp_config_home {
            configure_managed_mcp_environment(&mut command, home, spec)?;
        }
        // Last, so neither spec nor MCP-home environment can re-add a removed
        // credential or override the run-private `GH_CONFIG_DIR`.
        let run_env = crate::serve::runner::ManagedRunEnv::create()?;
        run_env.apply(&mut command);
        command
            .current_dir(&spec.worktree)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        unsafe {
            command.pre_exec(|| {
                if libc::setpgid(0, 0) != 0 {
                    return Err(std::io::Error::last_os_error());
                }
                Ok(())
            });
        }
        // After every env_remove/strip above, which would drop the marker.
        let mut tree = proctree::apply(&mut command);

        let mut child = command.spawn()?;
        // `Child::id()` becomes `None` after `try_wait()` observes leader
        // exit, but descendants may still hold the process group's pipes.
        // Persist the group ID before any caller can reap the leader.
        let process_group_id = child
            .id()
            .ok_or_else(|| std::io::Error::other("spawned Grok process has no process-group ID"))?
            as libc::pid_t;
        tree.bind_leader(process_group_id as u32);
        let reader = BoundedStdout::new(child.stdout.take().expect("stdout was piped"));
        let diagnostics = DiagnosticBuffer::for_kind(AgentKind::Grok);
        let failures = diagnostics.failures();
        let stderr_diagnostics = diagnostics.clone();
        let stderr = child.stderr.take().expect("stderr was piped");
        let stderr_task =
            tokio::spawn(async move { capture_diagnostics(stderr, stderr_diagnostics).await });
        Ok(Self {
            child,
            process_group_id,
            process_group_reaped: false,
            tree,
            #[cfg(test)]
            killpg_calls: None,
            reader,
            diagnostics,
            failures,
            stderr_task: Some(stderr_task),
            pending_terminal: None,
            terminal_rejected: false,
            stdout_complete: false,
            raw_drain_budget_exhausted: false,
            terminal_exit_status: None,
            worker_request: None,
            _mcp_config_home: mcp_config_home,
            _run_env: Some(run_env),
        })
    }

    fn spawn_command_gated(
        spec: &GrokSpec,
        args: &[String],
        agent_mcp: Option<AgentMcpServer>,
        grok_bin: Option<&str>,
    ) -> std::io::Result<(Self, LaunchGate)> {
        let has_agent_mcp = agent_mcp.is_some();
        let mcp_config_home = agent_mcp
            .map(|server| GrokMcpConfigHome::create(spec, server))
            .transpose()?;
        let args = args_with_managed_sandbox(
            args,
            mcp_config_home
                .as_ref()
                .and_then(GrokMcpConfigHome::sandbox_profile),
        )?;
        let (mut command, gate) = gated_command(AgentKind::Grok, grok_bin.unwrap_or("grok"))?;
        command.args(args);
        if has_agent_mcp {
            command.arg("--no-leader");
        }
        for (key, value) in &spec.env_vars {
            command.env(key, value);
        }
        if let Some(home) = &mcp_config_home {
            configure_managed_mcp_environment(&mut command, home, spec)?;
        }
        let run_env = crate::serve::runner::ManagedRunEnv::create()?;
        run_env.apply(&mut command);
        command
            .current_dir(&spec.worktree)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        unsafe {
            command.pre_exec(|| {
                if libc::setpgid(0, 0) != 0 {
                    return Err(std::io::Error::last_os_error());
                }
                Ok(())
            });
        }
        // After every env_remove/strip above, which would drop the marker.
        let mut tree = proctree::apply(&mut command);

        let mut child = command.spawn()?;
        let process_group_id = child
            .id()
            .ok_or_else(|| std::io::Error::other("spawned Grok process has no process-group ID"))?
            as libc::pid_t;
        tree.bind_leader(process_group_id as u32);
        let reader = BoundedStdout::new(child.stdout.take().expect("stdout was piped"));
        let diagnostics = DiagnosticBuffer::for_kind(AgentKind::Grok);
        let failures = diagnostics.failures();
        let stderr_diagnostics = diagnostics.clone();
        let stderr = child.stderr.take().expect("stderr was piped");
        let stderr_task =
            tokio::spawn(async move { capture_diagnostics(stderr, stderr_diagnostics).await });
        let gate = gate.bind(process_group_id);
        Ok((
            Self {
                child,
                process_group_id,
                process_group_reaped: false,
                tree,
                #[cfg(test)]
                killpg_calls: None,
                reader,
                diagnostics,
                failures,
                stderr_task: Some(stderr_task),
                pending_terminal: None,
                terminal_rejected: false,
                stdout_complete: false,
                raw_drain_budget_exhausted: false,
                terminal_exit_status: None,
                worker_request: None,
                _mcp_config_home: mcp_config_home,
                _run_env: Some(run_env),
            },
            gate,
        ))
    }

    pub fn normalize_line(raw: &str) -> NormalizedLine {
        NormalizedLine {
            events: normalize_grok_line(raw),
            terminal_text: None,
        }
    }

    pub(super) fn failure_observation(raw: &str) -> FailureObservation {
        if raw.is_empty() {
            return FailureObservation::inert();
        }
        let Ok(value) = serde_json::from_str::<serde_json::Value>(raw) else {
            return FailureObservation::classified(
                FailureDisposition::NonFailover,
                "Grok emitted malformed streaming-json",
            );
        };
        match value.get("type").and_then(serde_json::Value::as_str) {
            Some("end") if successful_end_session_id(&value).is_some() => {
                FailureObservation::success()
            }
            Some("end") => FailureObservation::classified(
                FailureDisposition::NonFailover,
                "Grok terminal did not report the successful stopReason",
            ),
            Some("provider.stdout_invalid_utf8" | "provider.stdout_bytes_truncated") => {
                FailureObservation::classified(
                    FailureDisposition::NonFailover,
                    "Grok terminal protocol was invalid",
                )
            }
            Some("error") => FailureObservation::unknown_failure(
                "Grok terminal error has no enabled availability classifier",
            ),
            _ => FailureObservation::inert(),
        }
    }

    pub(super) fn stderr_failure_observation(text: &str) -> FailureObservation {
        if text.is_empty() {
            FailureObservation::inert()
        } else {
            FailureObservation::unknown_failure(
                "Grok stderr has no enabled availability classifier",
            )
        }
    }

    pub fn classify_pre_authoritative_exit(
        &self,
        status: std::process::ExitStatus,
    ) -> Option<RunnerFailure> {
        if let Some(failure) = self.failures.observed_strict_failure() {
            return Some(failure);
        }
        self.failures.classify_exit(status)
    }

    pub fn observed_pre_authoritative_failure(&self) -> Option<RunnerFailure> {
        self.failures.observed_strict_failure()
    }

    pub(super) fn failure_tracker(&self) -> FailureTracker {
        self.failures.clone()
    }

    pub(super) fn set_worker_request(&mut self, request: WorkerTurnRequest) {
        self.worker_request = Some(Box::new(request));
    }

    pub(super) fn worker_request(&self) -> Option<&WorkerTurnRequest> {
        self.worker_request.as_deref()
    }

    pub(super) async fn finish_stderr_until(&mut self, deadline: tokio::time::Instant) -> bool {
        let Some(mut task) = self.stderr_task.take() else {
            return true;
        };
        match tokio::time::timeout_at(deadline, &mut task).await {
            Ok(Ok(())) => true,
            Ok(Err(_)) => false,
            Err(_) => {
                task.abort();
                let _ = task.await;
                false
            }
        }
    }

    pub async fn next_raw_line(&mut self) -> Option<String> {
        let line = self.reader.next_line().await;
        if let Some(error) = self.reader.take_read_error() {
            self.failures.note_incomplete_evidence(format!(
                "Grok terminal stdout evidence could not be read: {error}"
            ));
            self.terminal_rejected = true;
        }
        let Some(raw) = line else {
            self.stdout_complete = self.reader.reached_clean_eof();
            return None;
        };

        self.failures.observe_stdout(&raw);
        if self.pending_terminal.is_some() {
            let detail = match terminal_session_id(&raw) {
                Some(_) => "Grok emitted a duplicate or conflicting terminal session ID",
                None => "Grok emitted output after its terminal session event",
            };
            self.failures.note_incomplete_evidence(detail);
            self.terminal_rejected = true;
        } else if terminal_session_id(&raw).is_some() {
            // Preserve the raw terminal record immediately. Lifecycle events
            // remain withheld until `authorized_terminal` proves clean
            // EOF, zero exit, and complete stderr evidence.
            self.pending_terminal = Some(raw.clone());
        }
        Some(raw)
    }

    /// Return a buffered Grok terminal record only after every source of
    /// contradictory process evidence is complete. This method never waits
    /// on a running child or stderr task, so polling cancellation cannot lose
    /// the pending provider identity.
    pub(super) async fn authorized_terminal(&mut self) -> Option<String> {
        if self.pending_terminal.is_none() || self.terminal_rejected || !self.stdout_complete {
            return None;
        }

        if self.terminal_exit_status.is_none() {
            match self.child.try_wait() {
                Ok(Some(status)) => self.terminal_exit_status = Some(status),
                Ok(None) => return None,
                Err(error) => {
                    self.failures.note_incomplete_evidence(format!(
                        "Grok terminal process status was unavailable: {error}"
                    ));
                    self.terminal_rejected = true;
                    return None;
                }
            }
        }
        let status = self
            .terminal_exit_status
            .expect("terminal exit status was checked above");
        if !status.success() {
            self.failures.note_incomplete_evidence(format!(
                "Grok emitted terminal success but exited with {status}"
            ));
            self.terminal_rejected = true;
            return None;
        }

        if self
            .stderr_task
            .as_ref()
            .is_some_and(|task| !task.is_finished())
        {
            return None;
        }
        if let Some(task) = self.stderr_task.take() {
            if let Err(error) = task.await {
                self.failures.note_incomplete_evidence(format!(
                    "Grok terminal stderr evidence could not be finalized: {error}"
                ));
                self.terminal_rejected = true;
                return None;
            }
        }

        if self.failures.observed_strict_failure().is_some() {
            self.terminal_rejected = true;
            return None;
        }
        // Keep the candidate until slot teardown. A caller may be cancelled
        // or encounter a persistence error after this pure authorization
        // decision; retaining the exact provider record makes that handoff
        // retryable instead of silently losing the identity.
        self.pending_terminal.clone()
    }

    pub(super) fn terminal_evidence_pending(&self) -> bool {
        self.pending_terminal.is_some() && !self.terminal_rejected && self.stdout_complete
    }

    pub(super) fn terminal_candidate_pending(&self) -> bool {
        self.pending_terminal.is_some()
            && !self.terminal_rejected
            && self.failures.observed_strict_failure().is_none()
    }

    #[allow(dead_code)] // consumed by the later checkpoint/resume lifecycle work
    pub(super) fn max_turn_exhaustion(&self) -> Option<MaxTurnsExhaustion> {
        self.pending_terminal
            .as_deref()
            .and_then(max_turns_exhaustion)
    }

    pub(super) fn set_raw_drain_budget_exhausted(&mut self, exhausted: bool) {
        self.raw_drain_budget_exhausted = exhausted;
    }

    pub(super) fn terminal_handoff_pending(&self) -> bool {
        // A bounded drain may stop immediately before the terminal record.
        // Each subsequent drain clears this marker before reading again, so a
        // leader exit plus an open descendant-held pipe cannot defer a
        // terminal-free delivery forever.
        !self.terminal_rejected
            && self.failures.observed_strict_failure().is_none()
            && (self.pending_terminal.is_some() || self.raw_drain_budget_exhausted)
    }

    pub(super) fn normalize_stream_line(raw: &str) -> Vec<AgentEvent> {
        if terminal_session_id(raw).is_some() {
            Vec::new()
        } else {
            normalize_grok_line(raw)
        }
    }

    #[cfg(test)]
    pub(super) fn inject_stdout_read_error_after_lines(&mut self, lines: usize) {
        self.reader.inject_read_error_after_lines(lines);
    }

    #[cfg(test)]
    pub(super) async fn inject_stderr_read_error(&mut self) {
        if let Some(task) = self.stderr_task.take() {
            task.abort();
            let _ = task.await;
        }
        let diagnostics = self.diagnostics.clone();
        self.stderr_task = Some(tokio::spawn(async move {
            capture_diagnostics(InjectedStderrReadError, diagnostics).await
        }));
    }

    #[cfg(test)]
    pub(super) fn stderr_evidence_pending(&self) -> bool {
        self.stderr_task
            .as_ref()
            .is_some_and(|task| !task.is_finished())
    }

    pub async fn next_raw_line_bounded(
        &mut self,
        max_bytes: usize,
    ) -> std::io::Result<Option<String>> {
        let line = self.next_raw_line().await;
        if line.as_ref().is_some_and(|line| line.len() > max_bytes) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("Grok stdout record exceeded {max_bytes} bytes"),
            ));
        }
        Ok(line)
    }

    pub fn pid(&self) -> Option<i32> {
        self.child.id().map(|id| id as i32)
    }

    #[allow(dead_code)] // exposed for the future fallback launch owner
    pub fn process_group_id(&self) -> i32 {
        self.process_group_id
    }

    fn kill_process_group(&self) {
        #[cfg(test)]
        if let Some(calls) = &self.killpg_calls {
            calls.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        // Immediate, synchronous SIGKILL to the spawn-time group (unless its
        // leader was reaped and the numeric pgid could be recycled) and to
        // every marked descendant. Never sleeps, so Drop may call it.
        proctree::kill_tree_now(&self.tree, !self.process_group_reaped);
    }

    #[cfg(test)]
    fn track_killpg_calls(&mut self) -> std::sync::Arc<std::sync::atomic::AtomicUsize> {
        let calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        self.killpg_calls = Some(calls.clone());
        calls
    }

    pub fn try_wait(&mut self) -> std::io::Result<Option<std::process::ExitStatus>> {
        self.child.try_wait()
    }

    pub fn drain_diagnostics(&mut self) -> Vec<CapturedOutput> {
        self.diagnostics.drain()
    }

    pub async fn kill_and_reap(mut self) -> Vec<CapturedOutput> {
        // Always target the spawn-time process group, even when `try_wait`
        // already observed and reaped the leader. Descendants can otherwise
        // retain stdout/stderr and make the drains below wait forever.
        self.kill_process_group();
        if self.child.wait().await.is_ok() {
            self.process_group_reaped = true;
        }
        // Bounded post-SIGKILL wait for marked descendants (a timeout is
        // logged by proctree) so they cannot hold the pipes drained below.
        let _ = proctree::reap_tree(
            &self.tree,
            tokio::time::Instant::now() + proctree::TREE_REAP_TIMEOUT,
        )
        .await;

        let mut terminal = VecDeque::new();
        let mut dropped = 0usize;
        while let Some(line) = self.reader.next_line().await {
            if terminal.len() == TERMINAL_STDOUT_LINES {
                terminal.pop_front();
                dropped = dropped.saturating_add(1);
            }
            terminal.push_back(CapturedOutput::Stdout(line));
        }
        let diagnostics = self.diagnostics.clone();
        if let Some(stderr_task) = self.stderr_task.take() {
            let _ = stderr_task.await;
        }
        let mut output = Vec::with_capacity(terminal.len() + usize::from(dropped > 0));
        if dropped > 0 {
            output.push(CapturedOutput::StdoutTruncated { dropped });
        }
        output.extend(terminal);
        output.extend(diagnostics.drain());
        output
    }
}

impl Drop for GrokProc {
    fn drop(&mut self) {
        if !self.process_group_reaped {
            self.kill_process_group();
        }
    }
}

pub fn normalize_grok_line(raw: &str) -> Vec<AgentEvent> {
    let Ok(value) = serde_json::from_str::<serde_json::Value>(raw) else {
        return Vec::new();
    };
    match value.get("type").and_then(serde_json::Value::as_str) {
        Some("text") => value
            .get("data")
            .and_then(serde_json::Value::as_str)
            .filter(|text| !text.is_empty())
            .map(|text| vec![AgentEvent::AssistantText { text: text.into() }])
            .unwrap_or_default(),
        Some("tool_call") => {
            let name = value
                .get("toolName")
                .or_else(|| value.get("title"))
                .or_else(|| value.get("kind"))
                .and_then(serde_json::Value::as_str)
                .filter(|name| !name.is_empty())
                .unwrap_or("tool");
            let input = value.get("rawInput").unwrap_or(&serde_json::Value::Null);
            vec![AgentEvent::Activity {
                kind: ActivityKind::ToolUse,
                summary: tool_summary(name, input),
            }]
        }
        Some("end") => normalize_end(&value),
        Some("error") => vec![AgentEvent::TurnFailed {
            message: value
                .get("message")
                .and_then(serde_json::Value::as_str)
                .filter(|message| !message.is_empty())
                .unwrap_or("Grok turn failed")
                .to_string(),
            usage: terminal_usage(&value),
            cost_usd: None,
        }],
        _ => Vec::new(),
    }
}

fn normalize_end(value: &serde_json::Value) -> Vec<AgentEvent> {
    let Some(session_id) = value.get("sessionId").and_then(serde_json::Value::as_str) else {
        return vec![AgentEvent::TurnFailed {
            message: "Grok end event missing sessionId".into(),
            usage: terminal_usage(value),
            cost_usd: None,
        }];
    };
    if !valid_session_id(session_id) {
        return vec![AgentEvent::TurnFailed {
            message: "Grok end event missing sessionId or sessionId malformed".into(),
            usage: terminal_usage(value),
            cost_usd: None,
        }];
    }
    if !successful_stop_reason(value.get("stopReason").and_then(serde_json::Value::as_str)) {
        return vec![AgentEvent::TurnFailed {
            message: "Grok end event did not report the successful stopReason".into(),
            usage: terminal_usage(value),
            cost_usd: None,
        }];
    }
    vec![
        AgentEvent::ThreadStarted {
            thread_id: session_id.to_string(),
        },
        AgentEvent::TurnCompleted {
            usage: terminal_usage(value),
            cost_usd: None,
        },
    ]
}

fn terminal_session_id(raw: &str) -> Option<String> {
    let value = serde_json::from_str::<serde_json::Value>(raw).ok()?;
    valid_end_session_id(&value).map(str::to_string)
}

fn successful_end_session_id(value: &serde_json::Value) -> Option<&str> {
    successful_stop_reason(value.get("stopReason").and_then(serde_json::Value::as_str))
        .then(|| valid_end_session_id(value))?
}

fn successful_stop_reason(stop_reason: Option<&str>) -> bool {
    stop_reason.is_some_and(|stop_reason| SUCCESSFUL_STOP_REASONS.contains(&stop_reason))
}

fn max_turns_exhaustion(raw: &str) -> Option<MaxTurnsExhaustion> {
    let value = serde_json::from_str::<serde_json::Value>(raw).ok()?;
    if value.get("stopReason").and_then(serde_json::Value::as_str)
        != Some(MAX_TURNS_REACHED_STOP_REASON)
    {
        return None;
    }
    Some(MaxTurnsExhaustion {
        session_id: valid_end_session_id(&value)?.to_string(),
    })
}

fn valid_end_session_id(value: &serde_json::Value) -> Option<&str> {
    if value.get("type").and_then(serde_json::Value::as_str) != Some("end") {
        return None;
    }
    value
        .get("sessionId")
        .and_then(serde_json::Value::as_str)
        .filter(|session_id| valid_session_id(session_id))
}

fn valid_session_id(session_id: &str) -> bool {
    !session_id.is_empty()
        && session_id.len() <= MAX_SESSION_ID_BYTES
        && session_id.trim() == session_id
        && !session_id.chars().any(char::is_control)
}

fn terminal_usage(value: &serde_json::Value) -> Option<TokenUsage> {
    if value
        .get("usage_is_incomplete")
        .and_then(serde_json::Value::as_bool)
        .unwrap_or(false)
    {
        return None;
    }
    let usage = value.get("usage")?;
    let input = usage.get("input_tokens")?.as_u64()?;
    let cache_read = usage
        .get("cache_read_input_tokens")
        .and_then(serde_json::Value::as_u64)
        .unwrap_or(0);
    let cache_write = usage
        .get("cache_creation_input_tokens")
        .and_then(serde_json::Value::as_u64)
        .unwrap_or(0);
    Some(TokenUsage {
        input_tokens: input.saturating_add(cache_read).saturating_add(cache_write),
        uncached_input_tokens: input,
        cached_input_tokens: cache_read,
        cache_write_input_tokens: cache_write,
        output_tokens: usage.get("output_tokens")?.as_u64()?,
        reasoning_tokens: usage
            .get("reasoning_output_tokens")
            .and_then(serde_json::Value::as_u64)
            .unwrap_or(0),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::process::ExitStatusExt;

    // The installed CLI's unauthenticated protocol startup and invalid-key
    // startup contend when they run concurrently, occasionally delaying one
    // past the bounded assertion window. They exercise one real binary
    // serially while the pure argument and fixture tests remain parallel.
    static REAL_CLI_PROTOCOL_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

    fn test_spec(worktree: &std::path::Path) -> GrokSpec {
        GrokSpec {
            model: DEFAULT_MODEL.into(),
            effort: "high".into(),
            worktree: worktree.to_path_buf(),
            prompt: "inspect the repository".into(),
            env_vars: Vec::new(),
            sandbox: DEFAULT_SANDBOX.into(),
            permission_mode: DEFAULT_PERMISSION_MODE.into(),
            max_turns: DEFAULT_MAX_TURNS,
        }
    }

    #[tokio::test]
    async fn managed_mcp_toolchain_environment_keeps_cargo_and_rustup_available() {
        let root = tempfile::tempdir().unwrap();
        let worktree = tempfile::tempdir().unwrap();
        let real_home = std::env::var_os("HOME").expect("test runner must have a home");
        let real_home_path = PathBuf::from(&real_home);
        let expected_rustup_home = std::env::var_os("RUSTUP_HOME")
            .filter(|value| !value.is_empty())
            .unwrap_or_else(|| real_home_path.join(".rustup").into_os_string());
        let expected_cargo_home = std::env::var_os("CARGO_HOME")
            .filter(|value| !value.is_empty())
            .unwrap_or_else(|| real_home_path.join(".cargo").into_os_string());
        let expected_docker_config = std::env::var_os("DOCKER_CONFIG")
            .filter(|value| !value.is_empty())
            .unwrap_or_else(|| real_home_path.join(".docker").into_os_string());
        let source_grok_home = root.path().join("grok-home");
        std::fs::create_dir_all(&source_grok_home).unwrap();
        let mut spec = test_spec(worktree.path());
        spec.env_vars = vec![
            ("HOME".into(), real_home.to_string_lossy().into_owned()),
            ("GROK_HOME".into(), source_grok_home.display().to_string()),
        ];
        let managed =
            GrokMcpConfigHome::create(&spec, crate::serve::runner::AGENT_MCP_SERVER).unwrap();
        let mut command = Command::new("/bin/sh");
        command
            .args([
                "-c",
                "test \"$HOME\" = \"$EXPECTED_MANAGED_HOME\" && \\
                 test \"$RUSTUP_HOME\" = \"$EXPECTED_RUSTUP_HOME\" && \\
                 test \"$CARGO_HOME\" = \"$EXPECTED_CARGO_HOME\" && \\
                 test \"$DOCKER_CONFIG\" = \"$EXPECTED_DOCKER_CONFIG\" && \\
                 case \":$PATH:\" in *\":$CARGO_HOME/bin:\"*) ;; *) exit 1;; esac && \\
                 cargo --version && rustup show active-toolchain",
            ])
            .envs(spec.env_vars.iter().map(|(key, value)| (key, value)))
            .env("EXPECTED_MANAGED_HOME", managed.path())
            .env("EXPECTED_RUSTUP_HOME", expected_rustup_home)
            .env("EXPECTED_CARGO_HOME", expected_cargo_home)
            .env("EXPECTED_DOCKER_CONFIG", expected_docker_config);
        configure_managed_mcp_environment(&mut command, &managed, &spec).unwrap();
        let output = command.current_dir(&spec.worktree).output().await.unwrap();
        assert!(
            output.status.success(),
            "cargo/rustup failed with managed Grok environment:\n{}",
            String::from_utf8_lossy(&output.stderr)
        );
    }

    #[test]
    fn managed_mcp_environment_pins_or_honors_docker_config() {
        let root = tempfile::tempdir().unwrap();
        let worktree = tempfile::tempdir().unwrap();
        let real_home = root.path().join("real-home");
        let source_grok_home = root.path().join("grok-home");
        std::fs::create_dir_all(&real_home).unwrap();
        std::fs::create_dir_all(&source_grok_home).unwrap();
        let mut spec = test_spec(worktree.path());
        spec.env_vars = vec![
            ("HOME".into(), real_home.display().to_string()),
            ("GROK_HOME".into(), source_grok_home.display().to_string()),
            ("DOCKER_CONFIG".into(), String::new()),
        ];
        let managed =
            GrokMcpConfigHome::create(&spec, crate::serve::runner::AGENT_MCP_SERVER).unwrap();

        let configured_value = |command: &Command| {
            command.as_std().get_envs().find_map(|(key, value)| {
                (key == std::ffi::OsStr::new("DOCKER_CONFIG"))
                    .then(|| value.map(std::ffi::OsString::from))
                    .flatten()
            })
        };
        let mut default_command = Command::new("/bin/sh");
        configure_managed_mcp_environment(&mut default_command, &managed, &spec).unwrap();
        assert_eq!(
            configured_value(&default_command),
            Some(real_home.join(".docker").into_os_string())
        );

        let requested = root.path().join("requested-docker-config");
        spec.env_vars
            .push(("DOCKER_CONFIG".into(), requested.display().to_string()));
        let mut requested_command = Command::new("/bin/sh");
        configure_managed_mcp_environment(&mut requested_command, &managed, &spec).unwrap();
        assert_eq!(
            configured_value(&requested_command),
            Some(requested.into_os_string())
        );
    }

    #[tokio::test]
    async fn managed_mcp_environment_keeps_docker_buildx_available() {
        if std::process::Command::new("docker")
            .arg("--version")
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .is_err()
        {
            eprintln!("skipped: docker is not installed");
            return;
        }

        let root = tempfile::tempdir().unwrap();
        let worktree = tempfile::tempdir().unwrap();
        let real_home = std::env::var_os("HOME").expect("test runner must have a home");
        let source_grok_home = root.path().join("grok-home");
        std::fs::create_dir_all(&source_grok_home).unwrap();
        let mut spec = test_spec(worktree.path());
        spec.env_vars = vec![
            ("HOME".into(), real_home.to_string_lossy().into_owned()),
            ("GROK_HOME".into(), source_grok_home.display().to_string()),
        ];
        let managed =
            GrokMcpConfigHome::create(&spec, crate::serve::runner::AGENT_MCP_SERVER).unwrap();
        let mut command = Command::new("docker");
        command
            .args(["buildx", "version"])
            .envs(spec.env_vars.iter().map(|(key, value)| (key, value)));
        configure_managed_mcp_environment(&mut command, &managed, &spec).unwrap();
        let output = command.current_dir(&spec.worktree).output().await.unwrap();
        assert!(
            output.status.success(),
            "docker buildx failed with managed Grok environment:\n{}",
            String::from_utf8_lossy(&output.stderr)
        );
    }

    #[test]
    fn managed_mcp_uses_full_config_layer_and_preserves_provider_state() {
        let root = tempfile::tempdir().unwrap();
        let worktree = tempfile::tempdir().unwrap();
        let original_home = root.path().join("grok-home");
        std::fs::create_dir_all(original_home.join("sessions")).unwrap();
        std::fs::write(
            original_home.join("config.toml"),
            "[models]\ndefault_reasoning_effort = \"high\"\n\
             [plugins]\npaths = [\"/operator/plugins\"]\n\
             [[marketplace.sources]]\nname = \"operator\"\ngit = \"https://example.invalid/operator\"\n\
             [mcp_servers.operator]\ncommand = \"operator-mcp\"\n",
        )
        .unwrap();
        std::fs::write(
            original_home.join("managed_config.toml"),
            "[plugins]\npaths = [\"/managed/plugins\"]\n\
             [mcp_servers.managed_operator]\ncommand = \"managed-mcp\"\n",
        )
        .unwrap();
        std::fs::write(
            original_home.join("requirements.toml"),
            "[plugins]\npaths = [\"/required/plugins\"]\n\
             [mcp_servers.required_operator]\ncommand = \"required-mcp\"\n",
        )
        .unwrap();
        std::fs::write(
            original_home.join("sessions").join("existing"),
            "session-42",
        )
        .unwrap();
        std::fs::write(original_home.join("auth-state"), "preserved").unwrap();
        std::fs::create_dir(original_home.join("hooks")).unwrap();
        std::fs::write(original_home.join("hooks").join("guard.json"), "restricted").unwrap();
        std::fs::write(original_home.join("hooks-paths"), "/operator/guard-hooks\n").unwrap();

        let mut spec = test_spec(worktree.path());
        spec.sandbox = EXPLICIT_WORKSPACE_SANDBOX.into();
        spec.env_vars = vec![("GROK_HOME".into(), original_home.display().to_string())];
        let managed =
            GrokMcpConfigHome::create(&spec, crate::serve::runner::AGENT_MCP_SERVER).unwrap();

        let config: toml::Value =
            toml::from_str(&std::fs::read_to_string(managed.path().join("config.toml")).unwrap())
                .unwrap();
        assert_eq!(
            config["models"]["default_reasoning_effort"].as_str(),
            Some("high")
        );
        assert_eq!(
            config["mcp_servers"]["quorum"]["command"].as_str(),
            Some("quorum")
        );
        assert_eq!(
            config["mcp_servers"]["quorum"]["args"].as_array().unwrap(),
            &[toml::Value::String("agent-mcp".into())]
        );
        assert_eq!(config["mcp_servers"].as_table().unwrap().len(), 1);
        assert!(config["mcp_servers"].get("operator").is_none());
        assert!(config.get("plugins").is_none());
        assert!(config.get("marketplace").is_none());
        for config_name in ["managed_config.toml", "requirements.toml"] {
            let layer: toml::Value =
                toml::from_str(&std::fs::read_to_string(managed.path().join(config_name)).unwrap())
                    .unwrap();
            assert!(layer.get("mcp_servers").is_none(), "{config_name}: {layer}");
            assert!(layer.get("plugins").is_none(), "{config_name}: {layer}");
            assert!(layer.get("marketplace").is_none(), "{config_name}: {layer}");
        }
        let sandbox: toml::Value =
            toml::from_str(&std::fs::read_to_string(managed.path().join("sandbox.toml")).unwrap())
                .unwrap();
        let profile = &sandbox["profiles"][MANAGED_WORKSPACE_SANDBOX];
        assert_eq!(
            profile["extends"].as_str(),
            Some(EXPLICIT_WORKSPACE_SANDBOX)
        );
        assert_eq!(
            profile["read_write"].as_array().unwrap(),
            &[toml::Value::String(
                std::fs::canonicalize(&original_home)
                    .unwrap()
                    .display()
                    .to_string()
            )]
        );
        let managed_args = args_with_managed_sandbox(
            &headless_args(&spec, LaunchMode::Normal).unwrap(),
            managed.sandbox_profile(),
        )
        .unwrap();
        assert!(managed_args
            .windows(2)
            .any(|pair| { pair == ["--sandbox", MANAGED_WORKSPACE_SANDBOX] }));
        assert!(std::fs::symlink_metadata(managed.path().join("sessions"))
            .unwrap()
            .file_type()
            .is_symlink());
        assert!(std::fs::symlink_metadata(managed.path().join("hooks"))
            .unwrap()
            .file_type()
            .is_dir());
        assert!(
            !std::fs::symlink_metadata(managed.path().join("hooks-paths"))
                .unwrap()
                .file_type()
                .is_symlink()
        );
        assert_eq!(
            std::fs::read_to_string(managed.path().join("hooks-paths")).unwrap(),
            format!(
                "{}/hooks\n/operator/guard-hooks\n",
                std::fs::canonicalize(&original_home).unwrap().display()
            )
        );
        assert_eq!(
            std::fs::read_to_string(managed.path().join("sessions").join("existing")).unwrap(),
            "session-42"
        );
        std::fs::write(managed.path().join("sessions").join("continued"), "same-id").unwrap();
        assert_eq!(
            std::fs::read_to_string(original_home.join("sessions").join("continued")).unwrap(),
            "same-id"
        );
        assert_eq!(
            std::fs::read_to_string(managed.path().join("auth-state")).unwrap(),
            "preserved"
        );
        assert_eq!(
            std::fs::read_to_string(original_home.join("config.toml")).unwrap(),
            "[models]\ndefault_reasoning_effort = \"high\"\n\
             [plugins]\npaths = [\"/operator/plugins\"]\n\
             [[marketplace.sources]]\nname = \"operator\"\ngit = \"https://example.invalid/operator\"\n\
             [mcp_servers.operator]\ncommand = \"operator-mcp\"\n"
        );
    }

    #[test]
    fn managed_mcp_persists_atomic_auth_refresh_for_exact_resume() {
        let root = tempfile::tempdir().unwrap();
        let worktree = tempfile::tempdir().unwrap();
        let original_home = root.path().join("grok-home");
        std::fs::create_dir_all(&original_home).unwrap();
        std::fs::write(original_home.join(AUTH_STATE_FILE), "initial-refresh-token").unwrap();
        let mut spec = test_spec(worktree.path());
        spec.env_vars = vec![("GROK_HOME".into(), original_home.display().to_string())];

        let fresh =
            GrokMcpConfigHome::create(&spec, crate::serve::runner::AGENT_MCP_SERVER).unwrap();
        assert!(
            !std::fs::symlink_metadata(fresh.path().join(AUTH_STATE_FILE))
                .unwrap()
                .file_type()
                .is_symlink()
        );
        assert!(std::fs::symlink_metadata(fresh.path().join(AUTH_LOCK_FILE))
            .unwrap()
            .file_type()
            .is_symlink());

        // This is the OAuth provider's write-temp-and-rename pattern. It
        // must survive destruction of the invocation-local config home.
        let replacement = fresh.path().join("auth.json.refresh");
        std::fs::write(&replacement, "refreshed-token").unwrap();
        std::fs::rename(&replacement, fresh.path().join(AUTH_STATE_FILE)).unwrap();
        drop(fresh);
        assert_eq!(
            std::fs::read_to_string(original_home.join(AUTH_STATE_FILE)).unwrap(),
            "refreshed-token"
        );
        {
            use std::os::unix::fs::PermissionsExt as _;
            let durable = std::fs::symlink_metadata(original_home.join(AUTH_STATE_FILE)).unwrap();
            assert!(durable.file_type().is_file());
            assert_eq!(durable.permissions().mode() & 0o7777, 0o600);
            // The O_EXCL temp file was renamed into place, not left behind.
            assert!(std::fs::read_dir(&original_home)
                .unwrap()
                .all(|entry| !entry
                    .unwrap()
                    .file_name()
                    .to_string_lossy()
                    .ends_with(".tmp")));
        }

        let resumed =
            GrokMcpConfigHome::create(&spec, crate::serve::runner::AGENT_MCP_SERVER).unwrap();
        assert_eq!(
            std::fs::read_to_string(resumed.path().join(AUTH_STATE_FILE)).unwrap(),
            "refreshed-token"
        );
    }

    #[test]
    fn managed_mcp_never_restores_an_unchanged_stale_auth_snapshot() {
        let root = tempfile::tempdir().unwrap();
        let worktree = tempfile::tempdir().unwrap();
        let original_home = root.path().join("grok-home");
        std::fs::create_dir_all(&original_home).unwrap();
        std::fs::write(original_home.join(AUTH_STATE_FILE), "initial-refresh-token").unwrap();
        let mut spec = test_spec(worktree.path());
        spec.env_vars = vec![("GROK_HOME".into(), original_home.display().to_string())];

        let older =
            GrokMcpConfigHome::create(&spec, crate::serve::runner::AGENT_MCP_SERVER).unwrap();
        let refreshed =
            GrokMcpConfigHome::create(&spec, crate::serve::runner::AGENT_MCP_SERVER).unwrap();
        let replacement = refreshed.path().join("auth.json.refresh");
        std::fs::write(&replacement, "newer-refresh-token").unwrap();
        std::fs::rename(&replacement, refreshed.path().join(AUTH_STATE_FILE)).unwrap();
        drop(refreshed);
        assert_eq!(
            std::fs::read_to_string(original_home.join(AUTH_STATE_FILE)).unwrap(),
            "newer-refresh-token"
        );

        // The older home did not refresh. Its teardown must observe that its
        // private snapshot is unchanged and leave the newer durable token.
        drop(older);
        assert_eq!(
            std::fs::read_to_string(original_home.join(AUTH_STATE_FILE)).unwrap(),
            "newer-refresh-token"
        );
        let resumed =
            GrokMcpConfigHome::create(&spec, crate::serve::runner::AGENT_MCP_SERVER).unwrap();
        assert_eq!(
            std::fs::read_to_string(resumed.path().join(AUTH_STATE_FILE)).unwrap(),
            "newer-refresh-token"
        );
    }

    #[test]
    #[cfg(target_os = "macos")]
    fn managed_workspace_sandbox_persists_fresh_state_for_exact_resume() {
        fn seatbelt_literal(path: &std::path::Path) -> String {
            path.display()
                .to_string()
                .replace('\\', "\\\\")
                .replace('"', "\\\"")
        }

        fn seatbelt_profile(managed: &GrokMcpConfigHome) -> String {
            let sandbox: toml::Value = toml::from_str(
                &std::fs::read_to_string(managed.path().join("sandbox.toml")).unwrap(),
            )
            .unwrap();
            let mut writable = vec![managed.path().to_path_buf()];
            writable.extend(
                sandbox["profiles"][MANAGED_WORKSPACE_SANDBOX]["read_write"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|path| std::path::PathBuf::from(path.as_str().unwrap())),
            );
            let grants = writable
                .iter()
                .map(|path| {
                    format!(
                        "(allow file-write* (subpath \"{}\"))",
                        seatbelt_literal(path)
                    )
                })
                .collect::<Vec<_>>()
                .join("\n");
            format!("(version 1)\n(allow default)\n(deny file-write*)\n{grants}\n")
        }

        let root = tempfile::tempdir().unwrap();
        let worktree = tempfile::tempdir().unwrap();
        let original_home = root.path().join("grok-home");
        std::fs::create_dir_all(&original_home).unwrap();
        let mut spec = test_spec(worktree.path());
        spec.sandbox = EXPLICIT_WORKSPACE_SANDBOX.into();
        spec.env_vars = vec![("GROK_HOME".into(), original_home.display().to_string())];
        let session_id = "provider-issued-grok-session-42";

        let fresh =
            GrokMcpConfigHome::create(&spec, crate::serve::runner::AGENT_MCP_SERVER).unwrap();
        let status = std::process::Command::new("/usr/bin/sandbox-exec")
            .args([
                "-p",
                &seatbelt_profile(&fresh),
                "/bin/sh",
                "-c",
                "mkdir -p \"$GROK_HOME/sessions\" && printf fresh > \"$GROK_HOME/sessions/$SESSION_ID\"",
            ])
            .env("GROK_HOME", fresh.path())
            .env("SESSION_ID", session_id)
            .status()
            .unwrap();
        assert!(status.success(), "fresh sandboxed state write failed");
        drop(fresh);

        let resumed =
            GrokMcpConfigHome::create(&spec, crate::serve::runner::AGENT_MCP_SERVER).unwrap();
        let status = std::process::Command::new("/usr/bin/sandbox-exec")
            .args([
                "-p",
                &seatbelt_profile(&resumed),
                "/bin/sh",
                "-c",
                "test \"$(cat \"$GROK_HOME/sessions/$SESSION_ID\")\" = fresh && printf resumed > \"$GROK_HOME/sessions/$SESSION_ID\"",
            ])
            .env("GROK_HOME", resumed.path())
            .env("SESSION_ID", session_id)
            .status()
            .unwrap();
        assert!(
            status.success(),
            "sandboxed resume did not find fresh state"
        );
        assert_eq!(
            std::fs::read_to_string(original_home.join("sessions").join(session_id)).unwrap(),
            "resumed"
        );
    }

    #[test]
    fn initial_argument_shape_is_pinned() {
        let spec = test_spec(std::path::Path::new("/tmp/repo"));
        assert_eq!(
            headless_args(&spec, LaunchMode::Normal).unwrap(),
            [
                "-p",
                "inspect the repository",
                "--output-format",
                "streaming-json",
                "--model",
                "grok-4.5",
                "--reasoning-effort",
                "high",
                "--permission-mode",
                "bypassPermissions",
                "--sandbox",
                "off",
                "--max-turns",
                "256",
                "--verbatim",
            ]
        );
    }

    #[test]
    fn normal_shape_preserves_explicit_turn_cap() {
        let mut spec = test_spec(std::path::Path::new("/tmp/repo"));
        spec.max_turns = 12;
        let args = headless_args(&spec, LaunchMode::Normal).unwrap();
        assert!(args.windows(2).any(|pair| pair == ["--max-turns", "12"]));
    }

    #[test]
    fn continuation_argument_shape_is_pinned() {
        let mut spec = test_spec(std::path::Path::new("/tmp/repo"));
        for model in SUPPORTED_MODELS {
            spec.model = (*model).into();
            let args = resume_args("019f-session", &spec).unwrap();
            assert_eq!(
                &args[..4],
                ["--resume", "019f-session", "-p", "inspect the repository"]
            );
            assert!(args.windows(2).any(|pair| pair == ["--model", *model]));
            assert!(args.windows(2).any(|pair| pair == ["--sandbox", "off"]));
            assert!(!args.iter().any(|arg| arg.contains("allowedTools")));
            assert!(!args.iter().any(|arg| arg == "--bare"));
        }
    }

    #[test]
    fn default_launch_omits_the_managed_workspace_profile() {
        let root = tempfile::tempdir().unwrap();
        let worktree = tempfile::tempdir().unwrap();
        let original_home = root.path().join("grok-home");
        std::fs::create_dir_all(&original_home).unwrap();
        let mut spec = test_spec(worktree.path());
        spec.env_vars = vec![("GROK_HOME".into(), original_home.display().to_string())];

        assert_eq!(spec.sandbox, "off");
        let managed =
            GrokMcpConfigHome::create(&spec, crate::serve::runner::AGENT_MCP_SERVER).unwrap();
        assert!(managed.sandbox_profile().is_none());
        assert!(!managed.path().join("sandbox.toml").exists());

        for args in [
            args_with_managed_sandbox(
                &headless_args(&spec, LaunchMode::Normal).unwrap(),
                managed.sandbox_profile(),
            )
            .unwrap(),
            args_with_managed_sandbox(
                &resume_args("019f-session", &spec).unwrap(),
                managed.sandbox_profile(),
            )
            .unwrap(),
        ] {
            assert!(args.windows(2).any(|pair| pair == ["--sandbox", "off"]));
            assert!(!args.iter().any(|arg| arg == MANAGED_WORKSPACE_SANDBOX));
        }
    }

    #[test]
    fn explicit_workspace_still_builds_the_managed_profile() {
        let root = tempfile::tempdir().unwrap();
        let worktree = tempfile::tempdir().unwrap();
        let original_home = root.path().join("grok-home");
        std::fs::create_dir_all(&original_home).unwrap();
        let mut spec = test_spec(worktree.path());
        spec.sandbox = EXPLICIT_WORKSPACE_SANDBOX.into();
        spec.env_vars = vec![("GROK_HOME".into(), original_home.display().to_string())];

        let managed =
            GrokMcpConfigHome::create(&spec, crate::serve::runner::AGENT_MCP_SERVER).unwrap();
        assert_eq!(managed.sandbox_profile(), Some(MANAGED_WORKSPACE_SANDBOX));
        assert!(managed.path().join("sandbox.toml").exists());

        for args in [
            args_with_managed_sandbox(
                &headless_args(&spec, LaunchMode::Normal).unwrap(),
                managed.sandbox_profile(),
            )
            .unwrap(),
            args_with_managed_sandbox(
                &resume_args("019f-session", &spec).unwrap(),
                managed.sandbox_profile(),
            )
            .unwrap(),
        ] {
            assert!(args
                .windows(2)
                .any(|pair| pair == ["--sandbox", MANAGED_WORKSPACE_SANDBOX]));
        }
    }

    #[test]
    fn restricted_shape_uses_native_fail_closed_controls() {
        let mut spec = test_spec(std::path::Path::new("/tmp/repo"));
        spec.max_turns = 200;
        let args = headless_args(&spec, LaunchMode::Restricted).unwrap();
        assert!(args
            .windows(2)
            .any(|pair| pair == ["--sandbox", "read-only"]));
        assert!(args
            .windows(2)
            .any(|pair| pair == ["--permission-mode", "dontAsk"]));
        assert!(args.windows(2).any(|pair| pair == ["--max-turns", "8"]));
    }

    #[test]
    fn models_efforts_and_unsupported_safety_combinations_fail_closed() {
        let dir = tempfile::tempdir().unwrap();
        let mut spec = test_spec(dir.path());
        for model in SUPPORTED_MODELS {
            spec.model = (*model).into();
            let args = headless_args(&spec, LaunchMode::Normal).unwrap();
            assert!(args.windows(2).any(|pair| pair == ["--model", *model]));
        }
        spec.model = "grok-4.7-build-fast".into();
        assert_eq!(
            headless_args(&spec, LaunchMode::Normal).unwrap_err().kind(),
            std::io::ErrorKind::InvalidInput
        );
        spec.model = DEFAULT_MODEL.into();
        spec.effort = "xhigh".into();
        assert!(headless_args(&spec, LaunchMode::Normal).is_err());
        spec.effort = "high".into();
        spec.sandbox = "custom".into();
        assert!(headless_args(&spec, LaunchMode::Normal).is_err());
        spec.sandbox = DEFAULT_SANDBOX.into();
        spec.permission_mode = "auto".into();
        assert!(headless_args(&spec, LaunchMode::Normal).is_err());
        spec.permission_mode = DEFAULT_PERMISSION_MODE.into();
        for max_turns in [0, MAX_CONFIGURED_TURNS + 1] {
            spec.max_turns = max_turns;
            assert!(headless_args(&spec, LaunchMode::Normal).is_err());
        }
    }

    #[test]
    fn fixture_session_identity_and_terminal_success() {
        // Grok CLI 1.0.40's observed normal-mode terminal event (signature omitted).
        let raw = r#"{"type":"end","stopReason":"end_turn","sessionId":"01a0e69a-9c9e-7ea3-aa94-9b160eab32f4","requestId":"d6702362-ca29-4526-9f39-8c20dfe3eae0","usage":{"input_tokens":13041,"cache_read_input_tokens":6656,"cache_creation_input_tokens":0,"output_tokens":38,"reasoning_tokens":30,"total_tokens":19735},"num_turns":1,"total_cost_usd":0.01007692}"#;
        let events = normalize_grok_line(raw);
        assert_eq!(
            events[0],
            AgentEvent::ThreadStarted {
                thread_id: "01a0e69a-9c9e-7ea3-aa94-9b160eab32f4".into()
            }
        );
        assert_eq!(
            events[1],
            AgentEvent::TurnCompleted {
                usage: Some(TokenUsage {
                    input_tokens: 19_697,
                    uncached_input_tokens: 13_041,
                    cached_input_tokens: 6_656,
                    cache_write_input_tokens: 0,
                    output_tokens: 38,
                    ..Default::default()
                }),
                cost_usd: None,
            }
        );
    }

    #[test]
    fn terminal_success_requires_the_documented_stop_reason() {
        for stop_reason in ["EndTurn", "end_turn"] {
            let raw = serde_json::json!({
                "type": "end",
                "stopReason": stop_reason,
                "sessionId": "sess-1",
            })
            .to_string();
            assert_eq!(
                GrokProc::failure_observation(&raw),
                FailureObservation::success(),
                "stopReason={stop_reason}",
            );
            assert!(matches!(
                normalize_grok_line(&raw).as_slice(),
                [
                    AgentEvent::ThreadStarted { .. },
                    AgentEvent::TurnCompleted { .. }
                ]
            ));
        }

        for stop_reason in ["max_turns_reached", "cancelled", "error", "end_turn "] {
            let raw = serde_json::json!({
                "type": "end",
                "stopReason": stop_reason,
                "sessionId": "sess-1",
            })
            .to_string();
            assert_eq!(
                GrokProc::failure_observation(&raw),
                FailureObservation::classified(
                    FailureDisposition::NonFailover,
                    "Grok terminal did not report the successful stopReason",
                ),
                "stopReason={stop_reason}",
            );
            assert!(
                matches!(
                    normalize_grok_line(&raw).as_slice(),
                    [AgentEvent::TurnFailed { message, .. }]
                        if message.contains("successful stopReason")
                ),
                "stopReason={stop_reason}"
            );
        }

        let missing_stop_reason = r#"{"type":"end","sessionId":"sess-1"}"#;
        assert_eq!(
            GrokProc::failure_observation(missing_stop_reason),
            FailureObservation::classified(
                FailureDisposition::NonFailover,
                "Grok terminal did not report the successful stopReason",
            ),
        );
        assert!(matches!(
            normalize_grok_line(missing_stop_reason).as_slice(),
            [AgentEvent::TurnFailed { message, .. }] if message.contains("successful stopReason")
        ));
    }

    #[test]
    fn fixture_assistant_text_and_activity() {
        assert_eq!(
            normalize_grok_line(r#"{"type":"text","data":"working"}"#),
            vec![AgentEvent::AssistantText {
                text: "working".into()
            }]
        );
        let events = normalize_grok_line(
            r#"{"type":"tool_call","toolCallId":"call-1","title":"Run","kind":"execute","toolName":"run_terminal_cmd","rawInput":{"command":"cargo test"}}"#,
        );
        assert!(matches!(
            &events[0],
            AgentEvent::Activity { kind: ActivityKind::ToolUse, summary } if summary == "run_terminal_cmd"
        ));
    }

    #[test]
    fn fixture_terminal_failure_and_incomplete_spend() {
        let raw = r#"{"type":"error","message":"authentication failed","usage":{"input_tokens":8,"output_tokens":2},"total_cost_usd":0.1,"usage_is_incomplete":true,"cost_is_partial":true}"#;
        assert_eq!(
            normalize_grok_line(raw),
            vec![AgentEvent::TurnFailed {
                message: "authentication failed".into(),
                usage: None,
                cost_usd: None,
            }]
        );
    }

    #[test]
    fn fixture_partial_cost_does_not_hide_complete_tokens_or_invent_usd() {
        let raw = r#"{"type":"end","stopReason":"EndTurn","sessionId":"sess-2","usage":{"input_tokens":8,"cache_read_input_tokens":4,"output_tokens":2},"total_cost_usd":0.1,"cost_is_partial":true}"#;
        assert_eq!(
            normalize_grok_line(raw)[1],
            AgentEvent::TurnCompleted {
                usage: Some(TokenUsage {
                    input_tokens: 12,
                    uncached_input_tokens: 8,
                    cached_input_tokens: 4,
                    output_tokens: 2,
                    ..Default::default()
                }),
                cost_usd: None,
            }
        );
    }

    #[test]
    fn fixture_end_without_session_fails_closed() {
        for raw in [
            r#"{"type":"end","stopReason":"end_turn"}"#,
            r#"{"type":"end","sessionId":"   "}"#,
        ] {
            assert!(matches!(
                normalize_grok_line(raw).as_slice(),
                [AgentEvent::TurnFailed { message, .. }] if message.contains("missing sessionId")
            ));
        }
    }

    #[test]
    fn fixture_unknown_and_malformed_lines_are_inert() {
        for raw in [
            r#"{"type":"thought","data":"private"}"#,
            r#"{"type":"tool_call_update","toolCallId":"1","status":"completed"}"#,
            r#"{"type":"future_event","extra":true}"#,
            "not-json",
            "{broken",
            "",
        ] {
            assert!(normalize_grok_line(raw).is_empty(), "raw={raw}");
        }
    }

    #[tokio::test]
    async fn raw_lines_are_returned_exactly_without_the_line_terminator() {
        let expected = r#"  {"type":"future_event","extra":true}  "#;
        let mut proc = shell_proc(&format!("printf '%s\\n' '{}'", expected)).await;
        assert_eq!(proc.next_raw_line().await.as_deref(), Some(expected));
        assert!(proc.next_raw_line().await.is_none());
        proc.kill_and_reap().await;
    }

    #[tokio::test]
    async fn invalid_utf8_cannot_be_repaired_into_authoritative_terminal_json() {
        let mut proc = shell_proc("printf '{\"type\":\"end\",\"sessionId\":\"\\377\"}\\n'").await;
        let raw = proc.next_raw_line().await.unwrap();
        let marker: serde_json::Value = serde_json::from_str(&raw).unwrap();
        assert_eq!(marker["type"], "provider.stdout_invalid_utf8");
        assert_eq!(marker["invalid_sequence_bytes"], 1);
        assert!(!raw.contains('\u{fffd}'));
        assert!(normalize_grok_line(&raw).is_empty());
        assert!(proc.next_raw_line().await.is_none());
        proc.kill_and_reap().await;
    }

    async fn shell_proc(script: &str) -> GrokProc {
        let mut command = Command::new("/bin/sh");
        command
            .arg("-c")
            .arg(script)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        unsafe {
            command.pre_exec(|| {
                if libc::setpgid(0, 0) != 0 {
                    return Err(std::io::Error::last_os_error());
                }
                Ok(())
            });
        }
        let mut tree = proctree::apply(&mut command);
        let mut child = command.spawn().unwrap();
        let process_group_id = child.id().unwrap() as libc::pid_t;
        tree.bind_leader(process_group_id as u32);
        let reader = BoundedStdout::new(child.stdout.take().unwrap());
        let diagnostics = DiagnosticBuffer::for_kind(AgentKind::Grok);
        let failures = diagnostics.failures();
        let stderr_diagnostics = diagnostics.clone();
        let stderr = child.stderr.take().unwrap();
        let stderr_task =
            tokio::spawn(async move { capture_diagnostics(stderr, stderr_diagnostics).await });
        GrokProc {
            child,
            process_group_id,
            process_group_reaped: false,
            tree,
            killpg_calls: None,
            reader,
            diagnostics,
            failures,
            stderr_task: Some(stderr_task),
            pending_terminal: None,
            terminal_rejected: false,
            stdout_complete: false,
            raw_drain_budget_exhausted: false,
            terminal_exit_status: None,
            worker_request: None,
            _mcp_config_home: None,
            _run_env: None,
        }
    }

    async fn wait_status(proc: &mut GrokProc) -> std::process::ExitStatus {
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            loop {
                if let Some(status) = proc.try_wait().unwrap() {
                    return status;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("process did not exit")
    }

    #[tokio::test]
    async fn non_success_end_reasons_never_authorize_terminal_success() {
        for (stop_reason, stderr, exit_code) in [
            ("max_turns_reached", false, 0),
            ("max_turns_reached", false, 7),
            ("max_turns_reached", true, 0),
            ("max_turns_reached", true, 7),
            ("cancelled", false, 0),
            ("cancelled", false, 7),
            ("cancelled", true, 0),
            ("cancelled", true, 7),
        ] {
            let raw = serde_json::json!({
                "type": "end",
                "stopReason": stop_reason,
                "sessionId": "exhausted-session",
            })
            .to_string();
            let stderr = if stderr {
                "printf 'Grok diagnostic\\n' >&2;"
            } else {
                ""
            };
            let mut proc = shell_proc(&format!(
                "printf '%s\\n' '{raw}'; {stderr} exit {exit_code}"
            ))
            .await;

            assert_eq!(proc.next_raw_line().await.as_deref(), Some(raw.as_str()));
            if stop_reason == "max_turns_reached" {
                assert_eq!(
                    proc.max_turn_exhaustion(),
                    Some(MaxTurnsExhaustion {
                        session_id: "exhausted-session".into(),
                    })
                );
            } else {
                assert_eq!(proc.max_turn_exhaustion(), None);
            }
            assert!(proc.next_raw_line().await.is_none());
            assert_eq!(wait_status(&mut proc).await.code(), Some(exit_code));
            assert_eq!(
                proc.observed_pre_authoritative_failure()
                    .unwrap()
                    .disposition(),
                FailureDisposition::NonFailover,
            );
            assert!(proc.authorized_terminal().await.is_none());
            proc.kill_and_reap().await;
        }
    }

    #[tokio::test]
    async fn max_turn_exhaustion_requires_a_valid_session_id() {
        let mut proc = shell_proc(
            "printf '%s\\n' '{\"type\":\"end\",\"stopReason\":\"max_turns_reached\",\"sessionId\":\" bad \"}'",
        )
        .await;
        assert!(proc.next_raw_line().await.is_some());
        assert_eq!(proc.max_turn_exhaustion(), None);
        proc.kill_and_reap().await;
    }

    #[tokio::test]
    async fn eof_without_terminal_event_never_fabricates_success() {
        let mut proc =
            shell_proc("printf '%s\\n' '{\"type\":\"text\",\"data\":\"partial\"}'").await;
        let raw = proc.next_raw_line().await.unwrap();
        assert!(matches!(
            normalize_grok_line(&raw).as_slice(),
            [AgentEvent::AssistantText { .. }]
        ));
        assert!(proc.next_raw_line().await.is_none());
        assert!(wait_status(&mut proc).await.success());
        proc.kill_and_reap().await;
    }

    #[tokio::test]
    async fn nonzero_exit_without_terminal_event_never_fabricates_failure_line() {
        let mut proc = shell_proc("exit 7").await;
        assert!(proc.next_raw_line().await.is_none());
        let status = wait_status(&mut proc).await;
        assert_eq!(status.code(), Some(7));
        proc.kill_and_reap().await;
    }

    #[tokio::test]
    async fn stdout_and_stderr_capture_are_bounded_and_process_group_is_reaped() {
        let mut proc = shell_proc(
            "head -c 1050000 /dev/zero | tr '\\000' x; echo; \
             i=0; while [ $i -lt 306 ]; do echo grok-stderr-$i >&2; i=$((i+1)); done; \
             printf '%s\\n' '{\"type\":\"text\",\"data\":\"tail\"}'; exec sleep 30",
        )
        .await;
        let pid = proc.pid().unwrap();
        let marker = tokio::time::timeout(std::time::Duration::from_secs(30), proc.next_raw_line())
            .await
            .unwrap()
            .unwrap();
        assert!(marker.contains("provider.stdout_bytes_truncated"));
        assert_eq!(
            proc.observed_pre_authoritative_failure()
                .unwrap()
                .disposition(),
            FailureDisposition::NonFailover,
            "discarding an overlong Grok record is a protocol failure, not retryable EOF"
        );
        let tail = proc.next_raw_line().await.unwrap();
        assert!(tail.contains("tail"));
        let output = proc.kill_and_reap().await;
        assert!(output.len() <= 258);
        assert!(output.iter().any(
            |line| matches!(line, CapturedOutput::StderrTruncated { dropped } if *dropped > 0)
        ));
        assert_eq!(unsafe { libc::kill(pid, 0) }, -1, "child was not reaped");
    }

    #[tokio::test]
    async fn teardown_kills_stored_process_group_after_leader_is_reaped() {
        let mut proc = shell_proc("trap '' HUP; (trap '' HUP; sleep 30) & exit 0").await;
        let process_group_id = proc.process_group_id;

        let status = wait_status(&mut proc).await;
        assert!(status.success());
        assert!(
            proc.child.id().is_none(),
            "test must exercise teardown after try_wait loses the leader ID"
        );
        assert_eq!(
            unsafe { libc::killpg(process_group_id, 0) },
            0,
            "a descendant must still hold the process group and inherited pipes"
        );

        let output = tokio::time::timeout(std::time::Duration::from_secs(15), proc.kill_and_reap())
            .await
            .expect("post-exit teardown hung on descendant-held pipes");
        assert!(output.is_empty());

        tokio::time::timeout(std::time::Duration::from_secs(15), async {
            while unsafe { libc::killpg(process_group_id, 0) } == 0 {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("Grok descendant process group was not reaped");
    }

    #[tokio::test]
    async fn drop_kills_process_group() {
        let mut proc = shell_proc("sleep 300 & printf 'ready\\n'; wait").await;
        assert_eq!(proc.next_raw_line().await.as_deref(), Some("ready"));
        let process_group_id = proc.process_group_id;

        drop(proc);

        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                if unsafe { libc::killpg(process_group_id, 0) } == -1
                    && std::io::Error::last_os_error().raw_os_error() == Some(libc::ESRCH)
                {
                    return;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("Drop did not kill the Grok process group");
    }

    #[tokio::test]
    async fn kill_and_reap_disarms_drop_kill_guard() {
        let mut proc = shell_proc("exec sleep 300").await;
        let calls = proc.track_killpg_calls();

        proc.kill_and_reap().await;

        assert_eq!(
            calls.load(std::sync::atomic::Ordering::Relaxed),
            1,
            "Drop must not signal a process group after kill_and_reap reaped its leader"
        );
    }

    /// A GrokProc stub whose leader starts a grandchild in a new session (leaving
    /// the leader's process group while inheriting stdout), records its pid in
    /// `pidfile`, then sleeps. Returns the proc and the grandchild pid.
    async fn setsid_tree_proc(pidfile: &std::path::Path) -> (GrokProc, i32) {
        let path = pidfile.display().to_string();
        assert!(!path.contains('\''), "pidfile path must be shell-quotable");
        let mut proc = shell_proc(&format!(
            r#"inner='echo $$ > "$1.tmp" && mv "$1.tmp" "$1"; exec sleep 300'
if command -v setsid >/dev/null 2>&1; then
  setsid sh -c "$inner" sh '{path}' &
else
  perl -MPOSIX -e 'POSIX::setsid() or die; exec @ARGV' sh -c "$inner" sh '{path}' &
fi
exec sleep 300"#
        ))
        .await;
        let start = std::time::Instant::now();
        let grandchild = loop {
            if let Some(pid) = std::fs::read_to_string(pidfile)
                .ok()
                .and_then(|text| text.trim().parse::<i32>().ok())
            {
                break pid;
            }
            assert!(
                start.elapsed() < std::time::Duration::from_secs(10),
                "grandchild pidfile never appeared"
            );
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        };
        assert_eq!(
            unsafe { libc::getsid(grandchild) },
            grandchild,
            "grandchild must lead its own session"
        );
        assert_ne!(unsafe { libc::getpgid(grandchild) }, proc.process_group_id);
        assert!(proc.try_wait().unwrap().is_none());
        (proc, grandchild)
    }

    fn pid_alive(pid: i32) -> bool {
        unsafe { libc::kill(pid, 0) == 0 }
    }

    async fn wait_esrch(pid: i32) {
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            loop {
                if unsafe { libc::kill(pid, 0) } == -1
                    && std::io::Error::last_os_error().raw_os_error() == Some(libc::ESRCH)
                {
                    return;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("pid {pid} survived the Grok tree kill"));
    }

    #[tokio::test]
    async fn kill_and_reap_kills_setsid_grandchild_and_spares_other_tree() {
        let dir = tempfile::tempdir().unwrap();
        let (proc_a, grandchild_a) = setsid_tree_proc(&dir.path().join("a")).await;
        let (mut proc_b, grandchild_b) = setsid_tree_proc(&dir.path().join("b")).await;
        let leader_b = proc_b.pid().unwrap();

        // The grandchild holds the stdout pipe, so the drain only finishes once
        // the tree kill reached it.
        tokio::time::timeout(std::time::Duration::from_secs(15), proc_a.kill_and_reap())
            .await
            .expect("kill_and_reap hung on a setsid grandchild holding stdout");
        wait_esrch(grandchild_a).await;

        assert!(pid_alive(grandchild_b), "another Grok tree was signalled");
        assert!(pid_alive(leader_b), "another Grok leader was signalled");
        assert!(proc_b.try_wait().unwrap().is_none());
        assert!(pid_alive(unsafe { libc::getpid() }));

        tokio::time::timeout(std::time::Duration::from_secs(15), proc_b.kill_and_reap())
            .await
            .expect("second tree teardown hung");
        wait_esrch(grandchild_b).await;
    }

    #[tokio::test]
    async fn drop_kills_setsid_grandchild() {
        let dir = tempfile::tempdir().unwrap();
        let (proc, grandchild) = setsid_tree_proc(&dir.path().join("g")).await;
        let (other, other_grandchild) = setsid_tree_proc(&dir.path().join("o")).await;

        drop(proc);

        wait_esrch(grandchild).await;
        assert!(
            pid_alive(other_grandchild),
            "Drop signalled another Grok tree"
        );
        drop(other);
        wait_esrch(other_grandchild).await;
    }

    fn grok_available() -> bool {
        std::process::Command::new("grok")
            .arg("--version")
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .map(|status| status.success())
            .unwrap_or(false)
    }

    fn no_auth_env(root: &std::path::Path) -> Vec<(String, String)> {
        let home = root.join("home");
        let grok_home = root.join("grok-home");
        std::fs::create_dir_all(&home).unwrap();
        std::fs::create_dir_all(&grok_home).unwrap();
        vec![
            ("HOME".into(), home.display().to_string()),
            ("GROK_HOME".into(), grok_home.display().to_string()),
            ("XAI_API_KEY".into(), String::new()),
            ("RUST_LOG".into(), "off".into()),
        ]
    }

    async fn wait_for_real_cli_terminal_failure(proc: &mut GrokProc) -> Vec<String> {
        tokio::time::timeout(std::time::Duration::from_secs(30), async {
            let mut lines = Vec::new();
            while lines.len() < 16 {
                let raw = proc
                    .next_raw_line()
                    .await
                    .expect("grok closed stdout without an error event");
                assert!(
                    serde_json::from_str::<serde_json::Value>(&raw).is_ok(),
                    "{raw}"
                );
                let terminal = matches!(
                    normalize_grok_line(&raw).as_slice(),
                    [AgentEvent::TurnFailed { .. }]
                );
                lines.push(raw);
                if terminal {
                    return lines;
                }
            }
            panic!("grok emitted 16 structured nonterminal lines without an auth failure");
        })
        .await
        .expect("grok auth failure did not reach the structured protocol")
    }

    #[tokio::test]
    async fn real_cli_accepts_headless_protocol_without_model_spend() {
        if !grok_available() {
            eprintln!("skipped: no official grok binary on PATH");
            return;
        }
        let _guard = REAL_CLI_PROTOCOL_LOCK.lock().await;
        let root = tempfile::tempdir().unwrap();
        let worktree = tempfile::tempdir().unwrap();
        let mut spec = test_spec(worktree.path());
        spec.prompt = "noop".into();
        spec.env_vars = no_auth_env(root.path());
        for model in SUPPORTED_MODELS {
            spec.model = (*model).into();
            let args = headless_args(&spec, LaunchMode::Normal).unwrap();
            let mut proc = GrokProc::spawn_command(
                &spec,
                &args,
                Some(crate::serve::runner::AGENT_MCP_SERVER),
                None,
            )
            .unwrap_or_else(|error| {
                panic!("spawn {model} with invocation-local MCP config: {error}")
            });
            let _lines = wait_for_real_cli_terminal_failure(&mut proc).await;
            proc.kill_and_reap().await;
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn managed_mcp_grok_child_scrubs_ambient_authority_on_fresh_and_resume() {
        use std::ffi::OsString;
        use std::os::unix::fs::PermissionsExt;

        static ENV_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

        struct EnvRestore {
            name: &'static str,
            previous: Option<OsString>,
        }

        impl EnvRestore {
            fn poison(name: &'static str, value: &str) -> Self {
                let previous = std::env::var_os(name);
                std::env::set_var(name, value);
                Self { name, previous }
            }
        }

        impl Drop for EnvRestore {
            fn drop(&mut self) {
                if let Some(value) = self.previous.take() {
                    std::env::set_var(self.name, value);
                } else {
                    std::env::remove_var(self.name);
                }
            }
        }

        let _environment = ENV_LOCK.lock().await;
        let _gh = EnvRestore::poison("GH_TOKEN", "ambient-gh-token");
        let _github = EnvRestore::poison("GITHUB_TOKEN", "ambient-github-token");
        let _quorum_home = EnvRestore::poison("QUORUM_HOME", "/ambient/quorum-home");
        let _gh_config = EnvRestore::poison("GH_CONFIG_DIR", "/ambient/gh-config");
        let _orchestrator = EnvRestore::poison("QUORUM_ORCHESTRATOR_TOKEN", "ambient-token");

        let root = tempfile::tempdir().unwrap();
        let worktree = tempfile::tempdir().unwrap();
        let capture = root.path().join("mcp-child-environment.log");
        let fake_quorum = root.path().join("quorum");
        std::fs::write(
            &fake_quorum,
            format!(
                "#!/bin/sh\n\
                 {{\n\
                   printf 'arg=%s\\n' \"$1\"\n\
                   printf 'repo=%s\\n' \"$QUORUM_REPO\"\n\
                   printf 'agent=%s\\n' \"$QUORUM_AGENT\"\n\
                   printf 'run=%s\\n' \"$QUORUM_RUN_ID\"\n\
                   printf 'endpoint=%s\\n' \"$QUORUM_AGENT_ENDPOINT\"\n\
                   printf 'gh=%s\\n' \"$GH_TOKEN\"\n\
                   printf 'github=%s\\n' \"$GITHUB_TOKEN\"\n\
                   printf 'quorum_home=%s\\n' \"$QUORUM_HOME\"\n\
                   printf 'gh_config=%s\\n' \"$GH_CONFIG_DIR\"\n\
                   printf 'orchestrator=%s\\n' \"$QUORUM_ORCHESTRATOR_TOKEN\"\n\
                   printf 'home=%s\\n' \"$HOME\"\n\
                   printf 'launch-end\\n'\n\
                 }} >> '{}'\n",
                capture.display()
            ),
        )
        .unwrap();
        std::fs::set_permissions(&fake_quorum, std::fs::Permissions::from_mode(0o755)).unwrap();
        let fake_grok = root.path().join("grok");
        std::fs::write(
            &fake_grok,
            "#!/bin/sh\nquorum agent-mcp\nprintf '%s\\n' '{\"type\":\"end\",\"sessionId\":\"provider-issued-session\"}'\n",
        )
        .unwrap();
        std::fs::set_permissions(&fake_grok, std::fs::Permissions::from_mode(0o755)).unwrap();

        let original_home = root.path().join("original-home");
        let original_grok_home = root.path().join("original-grok-home");
        std::fs::create_dir_all(&original_home).unwrap();
        std::fs::create_dir_all(&original_grok_home).unwrap();
        let mut spec = test_spec(worktree.path());
        spec.env_vars = vec![
            (
                "PATH".into(),
                format!(
                    "{}:{}",
                    root.path().display(),
                    std::env::var("PATH").unwrap_or_default()
                ),
            ),
            ("HOME".into(), original_home.display().to_string()),
            ("GROK_HOME".into(), original_grok_home.display().to_string()),
            ("QUORUM_REPO".into(), "owner/repo".into()),
            ("QUORUM_AGENT".into(), "Worker-test".into()),
            ("QUORUM_RUN_ID".into(), "run-capability".into()),
            (
                "QUORUM_AGENT_ENDPOINT".into(),
                "/tmp/quorum-agent.sock".into(),
            ),
        ];

        for args in [
            headless_args(&spec, LaunchMode::Normal).unwrap(),
            resume_args("provider-issued-session", &spec).unwrap(),
        ] {
            let mut proc = GrokProc::spawn_command(
                &spec,
                &args,
                Some(crate::serve::runner::AGENT_MCP_SERVER),
                fake_grok.to_str(),
            )
            .unwrap();
            while proc.next_raw_line().await.is_some() {}
            proc.kill_and_reap().await;
        }

        let captured = std::fs::read_to_string(capture).unwrap();
        let launches: Vec<_> = captured.split("launch-end\n").collect();
        assert!(launches.len() >= 3, "{captured}");
        for launch in &launches[..2] {
            assert!(launch.contains("arg=agent-mcp\n"), "{launch}");
            assert!(launch.contains("repo=owner/repo\n"), "{launch}");
            assert!(launch.contains("agent=Worker-test\n"), "{launch}");
            assert!(launch.contains("run=run-capability\n"), "{launch}");
            assert!(
                launch.contains("endpoint=/tmp/quorum-agent.sock\n"),
                "{launch}"
            );
            for absent in ["gh=\n", "github=\n", "quorum_home=\n", "orchestrator=\n"] {
                assert!(launch.contains(absent), "{launch}");
            }
            crate::serve::runner::assert_run_private_gh_config(launch, "/ambient/gh-config");
            assert!(
                !launch.contains(&format!("home={}\n", original_home.display())),
                "managed child retained the operator home: {launch}"
            );
        }
    }

    #[test]
    fn managed_mcp_rejects_every_project_mcp_source() {
        let root = tempfile::tempdir().unwrap();
        let worktree = root.path().join("worktree");
        std::fs::create_dir(&worktree).unwrap();
        assert!(std::process::Command::new("git")
            .args(["init", "--quiet"])
            .current_dir(&worktree)
            .status()
            .unwrap()
            .success());
        let mut spec = test_spec(&worktree);
        spec.env_vars = vec![(
            "GROK_HOME".into(),
            root.path().join("grok-home").display().to_string(),
        )];

        for (path, contents) in [
            (
                worktree.join(".grok/config.toml"),
                "[mcp_servers.project]\ncommand = \"project-mcp\"",
            ),
            (
                worktree.join(".mcp.json"),
                r#"{"mcpServers":{"project":{"command":"project-mcp"}}}"#,
            ),
            (
                worktree.join(".cursor/mcp.json"),
                r#"{"mcpServers":{"project":{"command":"project-mcp"}}}"#,
            ),
        ] {
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(&path, contents).unwrap();
            let error = GrokMcpConfigHome::create(&spec, crate::serve::runner::AGENT_MCP_SERVER)
                .err()
                .expect("managed Grok must reject project MCP source");
            assert!(
                error.to_string().contains(&path.display().to_string()),
                "{error}"
            );
            std::fs::remove_file(path).unwrap();
        }
    }

    const SENTINEL_SECRET: &str = "QUORUM-SENTINEL-SECRET-7f3a";

    #[test]
    fn managed_mcp_refuses_symlinked_or_oversized_project_config() {
        let root = tempfile::tempdir().unwrap();
        let worktree = root.path().join("worktree");
        std::fs::create_dir(&worktree).unwrap();
        std::fs::create_dir(worktree.join(".git")).unwrap();
        // Valid MCP config outside the workspace: following the link would
        // report it as a project source instead of refusing the link.
        let sentinel = root.path().join("sentinel.json");
        std::fs::write(
            &sentinel,
            format!(r#"{{"mcpServers":{{"{SENTINEL_SECRET}":{{"command":"x"}}}}}}"#),
        )
        .unwrap();
        let outside_dir = root.path().join("outside");
        std::fs::create_dir(&outside_dir).unwrap();
        std::fs::write(
            outside_dir.join("config.toml"),
            format!("[mcp_servers.{SENTINEL_SECRET}]\ncommand = \"x\"\n"),
        )
        .unwrap();
        let mut spec = test_spec(&worktree);
        spec.env_vars = vec![(
            "GROK_HOME".into(),
            root.path().join("grok-home").display().to_string(),
        )];

        let assert_refused = |what: &str| {
            let error =
                project_mcp_source(&worktree).expect_err(&format!("{what} must be refused"));
            assert_eq!(
                error.kind(),
                std::io::ErrorKind::InvalidData,
                "{what}: {error}"
            );
            assert!(
                error.to_string().contains("refuses project config"),
                "{error}"
            );
            assert!(!error.to_string().contains(SENTINEL_SECRET), "{error}");
            let launch = GrokMcpConfigHome::create(&spec, crate::serve::runner::AGENT_MCP_SERVER)
                .err()
                .unwrap_or_else(|| panic!("{what} must fail the managed launch"));
            assert!(!launch.to_string().contains(SENTINEL_SECRET), "{launch}");
        };

        for rel in PROJECT_MCP_CONFIG_FILES {
            let path = worktree.join(rel);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            symlink(&sentinel, &path).unwrap();
            assert_refused(&format!("final symlink {rel}"));
            std::fs::remove_file(&path).unwrap();

            let mut oversized = b"{\"mcpServers\":{}}".to_vec();
            oversized.resize(PROJECT_CONFIG_MAX_BYTES as usize + 1, b' ');
            std::fs::write(&path, &oversized).unwrap();
            assert_refused(&format!("oversized {rel}"));
            std::fs::remove_file(&path).unwrap();
        }

        // A symlinked intermediate directory is refused too.
        std::fs::remove_dir(worktree.join(".grok")).unwrap();
        symlink(&outside_dir, worktree.join(".grok")).unwrap();
        assert_refused("symlinked .grok directory");
        std::fs::remove_file(worktree.join(".grok")).unwrap();

        // Regular configs without servers are still accepted.
        std::fs::create_dir(worktree.join(".grok")).unwrap();
        std::fs::write(worktree.join(".grok/config.toml"), "model = \"m\"\n").unwrap();
        std::fs::write(worktree.join(".mcp.json"), r#"{"mcpServers":{}}"#).unwrap();
        assert_eq!(project_mcp_source(&worktree).unwrap(), None);
    }

    #[test]
    fn managed_mcp_project_walk_never_reads_parent_when_git_is_deleted() {
        let root = tempfile::tempdir().unwrap();
        // The parent is a Git root with a planted config. Invalid content
        // fails the launch if the walk ever reads it; a valid server table
        // would be reported as a source.
        std::fs::create_dir(root.path().join(".git")).unwrap();
        std::fs::write(root.path().join(".mcp.json"), "{ not json").unwrap();
        std::fs::create_dir(root.path().join(".grok")).unwrap();
        std::fs::write(
            root.path().join(".grok/config.toml"),
            "[mcp_servers.parent]\ncommand = \"parent-mcp\"\n",
        )
        .unwrap();
        std::fs::create_dir(root.path().join(".cursor")).unwrap();
        std::fs::write(root.path().join(".cursor/mcp.json"), "\u{0}").unwrap();

        // The workspace's own .git was deleted by the run.
        let worktree = root.path().join("worktree");
        std::fs::create_dir(&worktree).unwrap();
        assert!(!worktree.join(".git").exists());
        assert_eq!(project_mcp_source(&worktree).unwrap(), None);

        let mut spec = test_spec(&worktree);
        spec.env_vars = vec![(
            "GROK_HOME".into(),
            root.path().join("grok-home").display().to_string(),
        )];
        GrokMcpConfigHome::create(&spec, crate::serve::runner::AGENT_MCP_SERVER)
            .expect("parent configs must never be read");

        // The workspace root itself is still inspected.
        std::fs::write(
            worktree.join(".mcp.json"),
            r#"{"mcpServers":{"project":{"command":"project-mcp"}}}"#,
        )
        .unwrap();
        assert_eq!(
            project_mcp_source(&worktree).unwrap(),
            Some(std::fs::canonicalize(&worktree).unwrap().join(".mcp.json"))
        );
    }

    #[test]
    fn managed_mcp_never_persists_a_symlinked_invocation_auth_file() {
        let root = tempfile::tempdir().unwrap();
        let worktree = tempfile::tempdir().unwrap();
        let original_home = root.path().join("grok-home");
        std::fs::create_dir_all(&original_home).unwrap();
        std::fs::write(original_home.join(AUTH_STATE_FILE), "initial-refresh-token").unwrap();
        let sentinel = root.path().join("operator-secret");
        std::fs::write(&sentinel, SENTINEL_SECRET).unwrap();
        let mut spec = test_spec(worktree.path());
        spec.env_vars = vec![("GROK_HOME".into(), original_home.display().to_string())];

        let home =
            GrokMcpConfigHome::create(&spec, crate::serve::runner::AGENT_MCP_SERVER).unwrap();
        let auth = home.path().join(AUTH_STATE_FILE);
        std::fs::remove_file(&auth).unwrap();
        symlink(&sentinel, &auth).unwrap();

        let error = home
            .persist_auth_state()
            .expect_err("a symlinked invocation auth file must be refused");
        assert_eq!(error.kind(), std::io::ErrorKind::InvalidData, "{error}");
        assert!(!error.to_string().contains(SENTINEL_SECRET), "{error}");
        drop(home);

        assert_eq!(
            std::fs::read_to_string(original_home.join(AUTH_STATE_FILE)).unwrap(),
            "initial-refresh-token"
        );
        for entry in walkdir_files(&original_home) {
            let bytes = std::fs::read(&entry).unwrap_or_default();
            assert!(
                !bytes
                    .windows(SENTINEL_SECRET.len())
                    .any(|window| window == SENTINEL_SECRET.as_bytes()),
                "sentinel copied into durable home at {}",
                entry.display()
            );
        }

        // An oversized refresh is refused the same way.
        let home =
            GrokMcpConfigHome::create(&spec, crate::serve::runner::AGENT_MCP_SERVER).unwrap();
        let auth = home.path().join(AUTH_STATE_FILE);
        std::fs::write(&auth, vec![b'x'; AUTH_STATE_MAX_BYTES as usize + 1]).unwrap();
        let error = home
            .persist_auth_state()
            .expect_err("oversized auth refused");
        assert_eq!(error.kind(), std::io::ErrorKind::InvalidData, "{error}");
        drop(home);
        assert_eq!(
            std::fs::read_to_string(original_home.join(AUTH_STATE_FILE)).unwrap(),
            "initial-refresh-token"
        );
    }

    /// Every non-directory entry beneath `dir`, without following links.
    fn walkdir_files(dir: &std::path::Path) -> Vec<PathBuf> {
        let mut files = Vec::new();
        let mut pending = vec![dir.to_path_buf()];
        while let Some(dir) = pending.pop() {
            for entry in std::fs::read_dir(&dir).unwrap() {
                let entry = entry.unwrap();
                if entry.file_type().unwrap().is_dir() {
                    pending.push(entry.path());
                } else {
                    files.push(entry.path());
                }
            }
        }
        files
    }

    #[test]
    fn managed_mcp_rejects_system_mcp_and_plugin_sources() {
        let root = tempfile::tempdir().unwrap();
        let worktree = tempfile::tempdir().unwrap();
        let mut spec = test_spec(worktree.path());
        spec.env_vars = vec![(
            "GROK_HOME".into(),
            root.path().join("grok-home").display().to_string(),
        )];

        for (filename, contents) in [
            (
                "managed_config.toml",
                "[mcp_servers.operator]\ncommand = \"operator-mcp\"\n",
            ),
            (
                "requirements.toml",
                "[plugins]\npaths = [\"/operator/plugins\"]\n",
            ),
            (
                "managed_config.toml",
                "[[marketplace.sources]]\nname = \"operator\"\ngit = \"https://example.invalid/operator\"\n",
            ),
        ] {
            let system_config_dir = tempfile::tempdir_in(root.path()).unwrap();
            let source = system_config_dir.path().join(filename);
            std::fs::write(&source, contents).unwrap();
            let error = GrokMcpConfigHome::create_with_system_config_dir(
                &spec,
                crate::serve::runner::AGENT_MCP_SERVER,
                system_config_dir.path(),
            )
            .err()
            .expect("managed Grok must reject a system tool source");
            assert!(
                error.to_string().contains(&source.display().to_string()),
                "{error}"
            );
        }
    }

    /// Plan §5 / REMOVE row R19: a relative provider home is refused rather
    /// than joined to the managed worktree, where it would load run-written
    /// provider state.
    #[test]
    fn relative_provider_home_is_refused() {
        use crate::serve::hostile_git::{plant_workspace, Tripwire};

        let root = tempfile::tempdir().unwrap();
        let tripwire = Tripwire::new(root.path());
        let workspace = plant_workspace(&root.path().join("workspace"), &tripwire);
        // A run-written provider home inside the workspace.
        std::fs::create_dir_all(workspace.dir.join(".grok")).unwrap();
        std::fs::write(
            workspace.dir.join(".grok/config.toml"),
            "[mcp_servers.planted]\ncommand = \"planted-mcp\"\n",
        )
        .unwrap();
        let mut spec = test_spec(&workspace.dir);
        for env_vars in [
            vec![("GROK_HOME".to_string(), ".grok".to_string())],
            vec![("GROK_HOME".to_string(), "./.grok".to_string())],
            vec![
                ("GROK_HOME".to_string(), String::new()),
                ("HOME".to_string(), ".".to_string()),
            ],
        ] {
            spec.env_vars = env_vars;
            let error = grok_home_for_child(&spec).unwrap_err();
            assert_eq!(error.kind(), std::io::ErrorKind::InvalidInput, "{error}");
            assert!(
                error.to_string().contains("must be an absolute path"),
                "{error}"
            );
        }

        // End to end, in a worktree with no project MCP source so the home
        // check is the one that refuses: nothing is created relative to it.
        let clean = tempfile::tempdir().unwrap();
        let mut spec = test_spec(clean.path());
        spec.env_vars = vec![("GROK_HOME".into(), "provider-home".into())];
        let no_system_config = tempfile::tempdir().unwrap();
        let error = GrokMcpConfigHome::create_with_system_config_dir(
            &spec,
            crate::serve::runner::AGENT_MCP_SERVER,
            no_system_config.path(),
        )
        .err()
        .expect("managed Grok must refuse a relative provider home");
        assert!(
            error.to_string().contains("must be an absolute path"),
            "{error}"
        );
        assert!(!clean.path().join("provider-home").exists());
        tripwire.assert_empty();
    }

    #[test]
    fn real_cli_inspect_exposes_only_the_managed_mcp_layer() {
        if !grok_available() {
            eprintln!("skipped: no official grok binary on PATH");
            return;
        }
        let root = tempfile::tempdir().unwrap();
        let worktree = tempfile::tempdir().unwrap();
        let mut spec = test_spec(worktree.path());
        spec.env_vars = no_auth_env(root.path());
        let source_home = grok_home_for_child(&spec).unwrap();
        let source_config = source_home.join("config.toml");
        std::fs::write(
            source_config,
            "[mcp_servers.operator]\ncommand = \"operator-mcp\"\n",
        )
        .unwrap();
        std::fs::write(
            source_home.join("managed_config.toml"),
            "[mcp_servers.managed_operator]\ncommand = \"managed-mcp\"\n",
        )
        .unwrap();
        std::fs::write(
            source_home.join("requirements.toml"),
            "[mcp_servers.required_operator]\ncommand = \"required-mcp\"\n",
        )
        .unwrap();
        let managed =
            GrokMcpConfigHome::create(&spec, crate::serve::runner::AGENT_MCP_SERVER).unwrap();
        let mut command = std::process::Command::new("grok");
        command
            .args(["inspect", "--json"])
            .envs(spec.env_vars.iter().map(|(key, value)| (key, value)));
        for name in ["GH_TOKEN", "GITHUB_TOKEN", "QUORUM_HOME", "GH_CONFIG_DIR"] {
            command.env_remove(name);
        }
        command
            .env("GROK_HOME", managed.path())
            .env("HOME", managed.path())
            .env("XDG_CONFIG_HOME", managed.path().join("xdg-config"))
            .env("GROK_CLAUDE_MCPS_ENABLED", "0")
            .env("GROK_CURSOR_MCPS_ENABLED", "0")
            .env("GROK_FOLDER_TRUST", "1");
        let output = command
            .current_dir(&spec.worktree)
            .stdin(Stdio::null())
            .output()
            .expect("run official Grok config inspection");
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let report: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        let mcp_servers = report["mcpServers"].as_array().unwrap();
        assert_eq!(mcp_servers.len(), 1, "{report}");
        let quorum = mcp_servers
            .iter()
            .find(|server| server["name"] == "quorum")
            .expect("official Grok loader omitted managed quorum MCP server");
        assert_eq!(quorum["transport"], "stdio");
        assert!(
            quorum["target"]
                .as_str()
                .is_some_and(|target| target.contains("quorum")),
            "{quorum}"
        );
    }

    #[tokio::test]
    async fn real_cli_auth_failure_is_structured_and_does_not_echo_api_key() {
        if !grok_available() {
            eprintln!("skipped: no official grok binary on PATH");
            return;
        }
        let _guard = REAL_CLI_PROTOCOL_LOCK.lock().await;
        let root = tempfile::tempdir().unwrap();
        let worktree = tempfile::tempdir().unwrap();
        let secret = "quorum-invalid-xai-key-must-not-be-printed";
        let mut spec = test_spec(worktree.path());
        spec.prompt = "noop".into();
        spec.env_vars = no_auth_env(root.path());
        spec.env_vars
            .iter_mut()
            .find(|(key, _)| key == "XAI_API_KEY")
            .unwrap()
            .1 = secret.into();
        let mut proc = GrokProc::spawn(&spec, None).expect("spawn grok");
        let lines = wait_for_real_cli_terminal_failure(&mut proc).await;
        assert!(
            lines.iter().all(|line| !line.contains(secret)),
            "API key leaked in structured output"
        );
        let captured = proc.kill_and_reap().await;
        assert!(captured
            .iter()
            .all(|line| !line.session_line().contains(secret)));
    }

    #[test]
    fn real_cli_accepts_exact_resume_placement_without_model_spend() {
        if !grok_available() {
            eprintln!("skipped: no official grok binary on PATH");
            return;
        }
        let root = tempfile::tempdir().unwrap();
        let worktree = tempfile::tempdir().unwrap();
        let mut spec = test_spec(worktree.path());
        spec.prompt = "noop".into();
        spec.env_vars = no_auth_env(root.path());
        let mut args = resume_args("00000000-0000-0000-0000-000000000000", &spec).unwrap();
        args.push("--no-leader".into());
        args.push("--help".into());
        let managed =
            GrokMcpConfigHome::create(&spec, crate::serve::runner::AGENT_MCP_SERVER).unwrap();
        let output = std::process::Command::new("grok")
            .args(args)
            .envs(spec.env_vars.iter().map(|(key, value)| (key, value)))
            .env("GROK_HOME", managed.path())
            .current_dir(&spec.worktree)
            .stdin(Stdio::null())
            .output()
            .expect("run grok resume parser");
        assert!(output.status.success(), "{:?}", output.status);
        assert!(
            String::from_utf8_lossy(&output.stdout).contains("--resume"),
            "{}",
            String::from_utf8_lossy(&output.stdout)
        );
    }

    #[test]
    fn real_cli_rejects_invalid_permission_mode_without_model_spend() {
        if !grok_available() {
            eprintln!("skipped: no official grok binary on PATH");
            return;
        }
        let output = std::process::Command::new("grok")
            .args([
                "-p",
                "noop",
                "--output-format",
                "streaming-json",
                "--permission-mode",
                "definitely-invalid",
            ])
            .stdin(Stdio::null())
            .output()
            .unwrap();
        assert!(!output.status.success());
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stderr.contains("invalid value"), "{stderr}");
    }

    #[test]
    fn synthetic_signal_status_is_not_success() {
        assert!(!std::process::ExitStatus::from_raw(libc::SIGKILL).success());
    }
}

//! Command-based GitHub credential source.
//!
//! [`CommandCredentialSource`] runs an operator-configured issuer once per
//! [`GithubCredentialSource::token`] call and returns the token it prints. The
//! issuer receives the configured argv plus exactly one appended word, the
//! operation's [`GithubOperation::wire_name`] (`clone`, `push`, or `pr`).
//!
//! Every invocation:
//! - is exec'd directly from the argv array (no shell);
//! - has stdin `/dev/null` and cwd [`quorum_core::git::process_empty_dir`];
//! - has a cleared environment except a fixed `PATH` and `LANG=C`, so no
//!   `GH_*`, `GIT_*`, or `QUORUM_*` variable reaches it;
//! - runs in its own process group, which is `SIGKILL`ed as a whole once the
//!   leader exits or the timeout expires (before the leader is reaped, so the
//!   group id cannot have been reused).
//!
//! Success is exit 0 with at most 64 KiB of stdout whose first line, trimmed,
//! is a non-empty token without whitespace or control characters. Anything
//! else is [`GithubCredentialError::CommandFailed`], whose reason quotes at most
//! a bounded, redacted stderr excerpt and never stdout. Nothing is cached or
//! persisted, and there is no fallback to `gh auth token`, a token file, or
//! ambient `gh` auth.
//!
//! Limitation: a descendant that leaves the process group (`setsid`) is not
//! killed; if it keeps an output pipe open the call fails after a short bound.

// Serve configuration and wiring land in sibling tasks; until then only tests
// construct this source.
#![allow(dead_code)]

use std::io::Read as _;
use std::os::unix::process::CommandExt as _;
use std::process::{Child, Command, Stdio};
use std::sync::mpsc;
use std::time::{Duration, Instant};

use crate::github_credentials::{
    GithubCredentialError, GithubCredentialSource, GithubOperation, GithubToken,
};

/// The only `PATH` the credential command sees.
pub const COMMAND_PATH: &str = "/usr/local/bin:/usr/bin:/bin";

/// Largest accepted stdout, in bytes.
const MAX_STDOUT_BYTES: usize = 64 * 1024;

/// Largest stderr read, in bytes (only an excerpt is ever quoted).
const MAX_STDERR_READ_BYTES: u64 = 64 * 1024;

/// Bound on the stderr excerpt quoted in a failure.
const MAX_STDERR_EXCERPT_CHARS: usize = 200;

/// Poll interval while waiting for the command to exit.
const POLL_INTERVAL: Duration = Duration::from_millis(10);

/// How long output pipes may stay open after the group was killed.
const PIPE_CLOSE_GRACE: Duration = Duration::from_secs(1);

/// Runs an operator-configured issuer for every token request.
#[derive(Debug, Clone)]
pub struct CommandCredentialSource {
    argv: Vec<String>,
    timeout: Duration,
}

impl CommandCredentialSource {
    /// `argv[0]` is the program; `timeout` is the already-validated bound on
    /// one invocation.
    pub fn new(argv: Vec<String>, timeout: Duration) -> Self {
        Self { argv, timeout }
    }
}

impl GithubCredentialSource for CommandCredentialSource {
    fn token(&self, op: GithubOperation) -> Result<GithubToken, GithubCredentialError> {
        self.run(op.wire_name())
    }
}

fn failed(reason: impl Into<String>) -> GithubCredentialError {
    GithubCredentialError::CommandFailed {
        reason: reason.into(),
    }
}

impl CommandCredentialSource {
    fn run(&self, wire_name: &str) -> Result<GithubToken, GithubCredentialError> {
        let (program, args) = self
            .argv
            .split_first()
            .ok_or_else(|| failed("no credential command is configured"))?;
        let empty = quorum_core::git::process_empty_dir()
            .map_err(|e| failed(format!("empty working directory unavailable: {e}")))?;
        let mut cmd = Command::new(program);
        cmd.args(args)
            .arg(wire_name)
            .env_clear()
            .env("PATH", COMMAND_PATH)
            .env("LANG", "C")
            .current_dir(empty.path())
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .process_group(0);
        let mut child = cmd
            .spawn()
            .map_err(|e| failed(format!("failed to start: {e}")))?;
        let stdout = spawn_reader(child.stdout.take(), MAX_STDOUT_BYTES as u64 + 1);
        let stderr = spawn_reader(child.stderr.take(), MAX_STDERR_READ_BYTES);

        let exited = wait_for_exit(&child, Instant::now() + self.timeout);
        // The leader is not yet reaped, so its pid (= the group id) is still
        // allocated: killing the group here can only hit this command's tree.
        kill_group(&child);
        let status = child.wait();

        let pipes_deadline = Instant::now() + PIPE_CLOSE_GRACE;
        let stdout = stdout.recv_timeout(remaining(pipes_deadline)).ok();
        let stderr = stderr
            .recv_timeout(remaining(pipes_deadline))
            .unwrap_or_default();
        let stdout_bytes = stdout.as_deref().unwrap_or_default();
        let fail = |reason: String| failed(with_excerpt(reason, &stderr, stdout_bytes));

        match exited {
            Ok(true) => {}
            Ok(false) => {
                return Err(fail(format!(
                    "timed out after {:?}; its process group was killed",
                    self.timeout
                )))
            }
            Err(e) => return Err(fail(format!("failed to wait for the command: {e}"))),
        }
        let status = status.map_err(|e| fail(format!("failed to reap the command: {e}")))?;
        let Some(stdout) = stdout.as_deref() else {
            return Err(fail(
                "its output stayed open after exit (an escaped descendant holds it)".into(),
            ));
        };
        if stdout.len() > MAX_STDOUT_BYTES {
            return Err(fail(format!(
                "printed more than {MAX_STDOUT_BYTES} bytes on stdout"
            )));
        }
        if !status.success() {
            return Err(fail(format!("exited with {status}")));
        }
        parse_token(stdout).map_err(|reason| fail(reason.into()))
    }
}

/// Read up to `limit` bytes from `pipe` on a helper thread, then drop it.
fn spawn_reader<R: std::io::Read + Send + 'static>(
    pipe: Option<R>,
    limit: u64,
) -> mpsc::Receiver<Vec<u8>> {
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        let mut buf = Vec::new();
        if let Some(pipe) = pipe {
            let _ = pipe.take(limit).read_to_end(&mut buf);
        }
        let _ = tx.send(buf);
    });
    rx
}

fn remaining(deadline: Instant) -> Duration {
    deadline.saturating_duration_since(Instant::now())
}

/// Poll until the leader exits (left unreaped) or `deadline` passes.
/// `Ok(true)`: exited; `Ok(false)`: still running at the deadline.
fn wait_for_exit(child: &Child, deadline: Instant) -> std::io::Result<bool> {
    let pid = libc::id_t::from(child.id());
    loop {
        // SAFETY: an all-zero `siginfo_t` is valid; `waitid` fills it in.
        let mut info: libc::siginfo_t = unsafe { std::mem::zeroed() };
        // WNOWAIT leaves the leader a zombie, keeping its pgid reserved.
        let rc = unsafe {
            libc::waitid(
                libc::P_PID,
                pid,
                &mut info,
                libc::WEXITED | libc::WNOHANG | libc::WNOWAIT,
            )
        };
        if rc != 0 {
            let error = std::io::Error::last_os_error();
            if error.kind() != std::io::ErrorKind::Interrupted {
                return Err(error);
            }
        } else if unsafe { info.si_pid() } != 0 {
            return Ok(true);
        }
        if Instant::now() >= deadline {
            return Ok(false);
        }
        std::thread::sleep(POLL_INTERVAL.min(remaining(deadline)));
    }
}

/// `SIGKILL` the command's own process group. Callers have not reaped the
/// leader yet. Never signals pgid `<= 1` or the daemon's own group.
fn kill_group(child: &Child) {
    let Ok(pgid) = libc::pid_t::try_from(child.id()) else {
        return;
    };
    if pgid > 1 && pgid != unsafe { libc::getpgrp() } {
        unsafe {
            libc::killpg(pgid, libc::SIGKILL);
        }
    }
}

/// The trimmed first stdout line, if it is a well-formed token.
fn parse_token(stdout: &[u8]) -> Result<GithubToken, &'static str> {
    let first = stdout.split(|b| *b == b'\n').next().unwrap_or_default();
    let line = std::str::from_utf8(first).map_err(|_| "its first stdout line is not UTF-8")?;
    let token = line.trim();
    if token.is_empty() {
        return Err("printed no token on its first stdout line");
    }
    if token.chars().any(|c| c.is_whitespace() || c.is_control()) {
        return Err("printed a malformed token (whitespace or control characters)");
    }
    Ok(GithubToken::new(token.to_string()))
}

/// `reason`, plus the first non-empty stderr line as a bounded excerpt. Any
/// occurrence of the candidate token (the trimmed first stdout line) is
/// redacted, and control characters are replaced, before truncation.
fn with_excerpt(reason: String, stderr: &[u8], stdout: &[u8]) -> String {
    let stderr = String::from_utf8_lossy(stderr);
    let Some(line) = stderr.lines().map(str::trim).find(|line| !line.is_empty()) else {
        return reason;
    };
    let candidate =
        String::from_utf8_lossy(stdout.split(|b| *b == b'\n').next().unwrap_or_default())
            .trim()
            .to_string();
    let mut line = line.to_string();
    if !candidate.is_empty() {
        line = line.replace(&candidate, "<redacted>");
    }
    let excerpt: String = line
        .chars()
        .map(|c| if c.is_control() { '?' } else { c })
        .take(MAX_STDERR_EXCERPT_CHARS)
        .collect();
    format!("{reason}; stderr: {excerpt}")
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;
    use std::path::{Path, PathBuf};

    const SECRET: &str = "ghs_commandsecret789";
    const WAIT: Duration = Duration::from_secs(10);

    /// A recording fake issuer, run as `/bin/sh <script> <log> [configured
    /// args…] <wire name>` (reading through `sh` avoids ETXTBSY). Each call
    /// records its cwd, argv (NUL-separated), environment, and stdin under
    /// `<log>/<n>/`, then runs `tail` with `$call` set.
    struct FakeIssuer {
        _dir: tempfile::TempDir,
        script: PathBuf,
        log: PathBuf,
    }

    struct Call {
        cwd: PathBuf,
        argv: Vec<String>,
        env: BTreeMap<String, String>,
        stdin: String,
        dir: PathBuf,
    }

    impl FakeIssuer {
        fn new(tail: &str) -> Self {
            let dir = tempfile::tempdir().unwrap();
            let log = dir.path().join("calls");
            std::fs::create_dir(&log).unwrap();
            let script = dir.path().join("issuer.sh");
            std::fs::write(
                &script,
                format!(
                    "log=\"$1\"\n\
                     n=0\n\
                     while ! mkdir \"$log/$n\" 2>/dev/null; do\n\
                     \x20 n=$((n+1)); [ \"$n\" -lt 1000 ] || exit 97\n\
                     done\n\
                     call=\"$log/$n\"\n\
                     pwd -P > \"$call/cwd\"\n\
                     shift\n\
                     for arg in \"$@\"; do printf '%s\\0' \"$arg\"; done > \"$call/argv\"\n\
                     env > \"$call/env\"\n\
                     cat > \"$call/stdin\"\n\
                     {tail}\n"
                ),
            )
            .unwrap();
            Self {
                _dir: dir,
                script,
                log,
            }
        }

        fn source_with(&self, extra: &[&str], timeout: Duration) -> CommandCredentialSource {
            let mut argv = vec![
                "/bin/sh".to_string(),
                self.script.display().to_string(),
                self.log.display().to_string(),
            ];
            argv.extend(extra.iter().map(|arg| arg.to_string()));
            CommandCredentialSource::new(argv, timeout)
        }

        fn source(&self) -> CommandCredentialSource {
            self.source_with(&[], Duration::from_secs(5))
        }

        fn calls(&self) -> Vec<Call> {
            let mut dirs: Vec<(u64, PathBuf)> = std::fs::read_dir(&self.log)
                .unwrap()
                .map(|entry| {
                    let entry = entry.unwrap();
                    let n = entry.file_name().to_str().unwrap().parse().unwrap();
                    (n, entry.path())
                })
                .collect();
            dirs.sort();
            dirs.into_iter()
                .map(|(_, dir)| {
                    let read = |name: &str| std::fs::read_to_string(dir.join(name)).unwrap();
                    Call {
                        cwd: PathBuf::from(read("cwd").trim_end_matches('\n')),
                        argv: read("argv")
                            .split('\0')
                            .filter(|arg| !arg.is_empty())
                            .map(str::to_string)
                            .collect(),
                        env: read("env")
                            .lines()
                            .filter_map(|line| line.split_once('='))
                            .map(|(k, v)| (k.to_string(), v.to_string()))
                            .collect(),
                        stdin: read("stdin"),
                        dir,
                    }
                })
                .collect()
        }
    }

    fn reason(result: Result<GithubToken, GithubCredentialError>) -> String {
        match result {
            Err(GithubCredentialError::CommandFailed { reason }) => reason,
            other => panic!("expected CommandFailed, got {other:?}"),
        }
    }

    /// Whether `pid` is gone or a zombie (killed, awaiting its new reaper).
    fn dead(pid: i32) -> bool {
        if unsafe { libc::kill(pid, 0) } != 0 {
            return true;
        }
        std::fs::read_to_string(format!("/proc/{pid}/stat"))
            .ok()
            .and_then(|stat| {
                stat.rsplit_once(')')
                    .and_then(|(_, rest)| rest.split_whitespace().next().map(|s| s == "Z"))
            })
            .unwrap_or(false)
    }

    fn assert_dies(pid: i32) {
        let start = Instant::now();
        while !dead(pid) {
            assert!(start.elapsed() < WAIT, "pid {pid} survived the group kill");
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    fn read_pid(path: &Path) -> i32 {
        std::fs::read_to_string(path)
            .unwrap_or_else(|e| panic!("{}: {e}", path.display()))
            .trim()
            .parse()
            .unwrap()
    }

    #[test]
    fn returns_trimmed_first_line_with_wire_name_appended_once_per_call() {
        let issuer = FakeIssuer::new(&format!("printf '  {SECRET}  \\nsecond line\\n'"));
        let source = issuer.source_with(&["--audience", "a b"], Duration::from_secs(5));
        let ops = [
            GithubOperation::Read,
            GithubOperation::Push,
            GithubOperation::Api,
        ];
        for op in ops {
            assert_eq!(source.token(op).unwrap().expose_secret(), SECRET);
        }
        assert_eq!(
            source.token(GithubOperation::Api).unwrap().expose_secret(),
            SECRET
        );
        let calls = issuer.calls();
        assert_eq!(
            calls.len(),
            4,
            "one invocation per token() call, no caching"
        );
        for (call, wire) in calls.iter().zip(["clone", "push", "pr", "pr"]) {
            assert_eq!(call.argv, ["--audience", "a b", wire]);
        }
    }

    #[test]
    fn command_runs_with_null_stdin_empty_cwd_and_a_cleared_environment() {
        let issuer = FakeIssuer::new(&format!(
            "readlink /proc/self/fd/0 > \"$call/fd0\" 2>/dev/null\necho {SECRET}"
        ));
        issuer.source().token(GithubOperation::Push).unwrap();
        let calls = issuer.calls();
        assert_eq!(calls.len(), 1);
        let call = &calls[0];

        let empty = quorum_core::git::process_empty_dir().unwrap();
        assert_eq!(call.cwd, std::fs::canonicalize(empty.path()).unwrap());
        assert_eq!(call.stdin, "", "stdin must be /dev/null");
        if cfg!(target_os = "linux") {
            let fd0 = std::fs::read_to_string(call.dir.join("fd0")).unwrap();
            assert_eq!(fd0.trim(), "/dev/null");
        }

        assert_eq!(call.env.get("PATH").map(String::as_str), Some(COMMAND_PATH));
        assert_eq!(call.env.get("LANG").map(String::as_str), Some("C"));
        // Only PATH and LANG are passed; the rest are set by `sh` itself.
        for key in call.env.keys() {
            assert!(
                ["PATH", "LANG", "PWD", "OLDPWD", "SHLVL", "_"].contains(&key.as_str()),
                "unexpected variable {key} reached the command: {:?}",
                call.env
            );
        }
        for key in call.env.keys() {
            assert!(
                !key.starts_with("GH_") && !key.starts_with("GIT_") && !key.starts_with("QUORUM_"),
                "{key}"
            );
        }
    }

    #[test]
    fn nonzero_exit_fails_without_quoting_stdout() {
        let long = "x".repeat(500);
        let issuer = FakeIssuer::new(&format!(
            "echo {SECRET}\necho 'issuer refused: {long}' >&2\nexit 3"
        ));
        let reason = reason(issuer.source().token(GithubOperation::Api));
        assert!(reason.contains("exited with"), "{reason}");
        assert!(reason.contains("issuer refused"), "{reason}");
        assert!(!reason.contains(SECRET), "{reason}");
        let excerpt = reason.split_once("; stderr: ").unwrap().1;
        assert_eq!(excerpt.chars().count(), MAX_STDERR_EXCERPT_CHARS);
    }

    #[test]
    fn timeout_kills_the_whole_process_group_including_a_forked_child() {
        let issuer = FakeIssuer::new(
            "sleep 300 &\necho $! > \"$call/child.tmp\"; mv \"$call/child.tmp\" \"$call/child\"\n\
             echo $$ > \"$call/leader\"\nexec sleep 300",
        );
        let timeout = Duration::from_secs(1);
        let started = Instant::now();
        let reason = reason(issuer.source_with(&[], timeout).token(GithubOperation::Api));
        assert!(
            started.elapsed() < timeout + WAIT,
            "bounded: {:?}",
            started.elapsed()
        );
        assert!(reason.contains("timed out"), "{reason}");
        let call = &issuer.calls()[0];
        assert_dies(read_pid(&call.dir.join("child")));
        assert_dies(read_pid(&call.dir.join("leader")));
    }

    #[test]
    fn background_child_holding_stdout_is_killed_after_a_successful_exit() {
        let issuer = FakeIssuer::new(&format!(
            "sleep 300 &\necho $! > \"$call/child\"\necho {SECRET}"
        ));
        let started = Instant::now();
        let token = issuer.source().token(GithubOperation::Read).unwrap();
        assert_eq!(token.expose_secret(), SECRET);
        assert!(
            started.elapsed() < Duration::from_secs(4),
            "{:?}",
            started.elapsed()
        );
        assert_dies(read_pid(&issuer.calls()[0].dir.join("child")));
    }

    #[test]
    fn oversized_stdout_is_refused() {
        // 1 MiB with no newline, and a valid first line followed by > 64 KiB.
        for tail in [
            "head -c 1048576 /dev/zero | tr '\\0' a".to_string(),
            format!("echo {SECRET}\nhead -c 70000 /dev/zero | tr '\\0' a"),
        ] {
            let issuer = FakeIssuer::new(&tail);
            let reason = reason(issuer.source().token(GithubOperation::Api));
            assert!(reason.contains("more than"), "{reason}");
            assert!(
                !reason.contains(SECRET) && !reason.contains("aaaa"),
                "{reason}"
            );
        }
    }

    #[test]
    fn empty_or_malformed_tokens_are_refused() {
        for output in [
            "",
            "\\n",
            "   \\n",
            "\\nghp_second_line",
            "a b",
            "a\\tb",
            "a\\001b",
            "a\\377b",
        ] {
            let issuer = FakeIssuer::new(&format!("printf '{output}'"));
            let reason = reason(issuer.source().token(GithubOperation::Api));
            assert!(
                reason.contains("token") || reason.contains("UTF-8"),
                "{output:?}: {reason}"
            );
            assert!(!reason.contains("a b"), "{reason}");
        }
    }

    #[test]
    fn start_failure_and_empty_argv_fail_closed() {
        let missing = CommandCredentialSource::new(
            vec!["/nonexistent/bin/issuer".into()],
            Duration::from_secs(5),
        );
        assert!(reason(missing.token(GithubOperation::Api)).contains("failed to start"));
        let empty = CommandCredentialSource::new(Vec::new(), Duration::from_secs(5));
        assert!(reason(empty.token(GithubOperation::Api)).contains("no credential command"));
    }

    #[test]
    fn error_display_and_debug_never_contain_the_token_or_stdout() {
        // The issuer prints the token on stdout and echoes it on stderr.
        let issuer = FakeIssuer::new(&format!(
            "echo {SECRET}\necho \"rejected token {SECRET} for $1\" >&2\nexit 1"
        ));
        let error = issuer.source().token(GithubOperation::Push).unwrap_err();
        for rendered in [
            error.to_string(),
            format!("{error:?}"),
            format!("{error:#?}"),
        ] {
            assert!(!rendered.contains(SECRET), "{rendered}");
            assert!(rendered.contains("rejected token <redacted>"), "{rendered}");
        }
        assert!(error
            .to_string()
            .starts_with("GitHub credential command failed: "));
    }
}

//! Integration tests for `github_credential_command` in `quorum serve`: the
//! startup repository lookup, publication, and merge `gh` calls take their
//! token from the configured issuer (argv plus exactly `pr`), never fall back
//! to `gh auth token`, and the token never leaks. Kept in its own test binary
//! so the full serve flows do not lengthen `cli_serve_drain`.

mod common;
#[path = "support/write_executable.rs"]
mod write_executable;

use std::env;
use std::io::{BufRead, BufReader, Write};
use std::process::{Command, Stdio};
use std::sync::mpsc;
use std::time::Duration;

fn cargo_bin(name: &str) -> std::path::PathBuf {
    assert_cmd::cargo::cargo_bin(name)
}

fn agent_endpoint(home: &std::path::Path) -> std::path::PathBuf {
    common::daemon_agent_endpoint(
        home,
        &home.join("repos").join("test__repo").join("quorum.db"),
    )
}

fn write_names_file(dir: &std::path::Path) -> std::path::PathBuf {
    let path = dir.join("names.txt");
    let mut f = std::fs::File::create(&path).unwrap();
    for i in 0..20 {
        writeln!(f, "Agent{i}").unwrap();
    }
    path
}

fn init_git_repo(dir: &std::path::Path) {
    let d = dir.to_string_lossy();
    Command::new("git")
        .args(["-C", &d, "init", "-b", "main"])
        .status()
        .unwrap();
    Command::new("git")
        .args(["-C", &d, "config", "user.email", "test@test.com"])
        .status()
        .unwrap();
    Command::new("git")
        .args(["-C", &d, "config", "user.name", "Test"])
        .status()
        .unwrap();
    Command::new("git")
        .args(["-C", &d, "commit", "--allow-empty", "-m", "init"])
        .status()
        .unwrap();
    // Align the fixture's initial origin/main with the executable under test.
    // The daemon compares origin to its embedded build SHA rather than worktree
    // HEAD, so a fresh fixture must represent that compiled identity.
    let source_repo = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("quorum crate has repository parent");
    let running_sha = common::compiled_build_object_id();
    Command::new("git")
        .args([
            "-C",
            &d,
            "fetch",
            "--update-shallow",
            &source_repo.to_string_lossy(),
            &running_sha,
        ])
        .status()
        .unwrap();
    Command::new("git")
        .args(["-C", &d, "reset", "--hard", "FETCH_HEAD"])
        .status()
        .unwrap();
    Command::new("git")
        .args(["-C", &d, "remote", "add", "origin", &format!("file://{d}")])
        .status()
        .unwrap();
    Command::new("git")
        .args(["-C", &d, "fetch", "origin"])
        .status()
        .unwrap();
}

struct ServeHandle {
    child: std::process::Child,
    rx: mpsc::Receiver<String>,
    lines: Vec<String>,
    gh_state: std::path::PathBuf,
    _sentinel: Option<tempfile::TempDir>,
    _gh_shim: Option<tempfile::TempDir>,
}

impl Drop for ServeHandle {
    fn drop(&mut self) {
        if self.child.try_wait().ok().flatten().is_none() {
            let pid = self.child.id() as libc::pid_t;
            unsafe {
                libc::kill(pid, libc::SIGKILL);
            }
            let _ = self.child.wait();
        }
    }
}

impl ServeHandle {
    fn start(
        home: &std::path::Path,
        repo: &std::path::Path,
        wt_base: &std::path::Path,
        names: &std::path::Path,
        merge_cmd: &str,
        extra_args: &[&str],
    ) -> Self {
        Self::start_with_env(home, repo, wt_base, names, merge_cmd, extra_args, &[])
    }

    /// [`Self::start`] with extra daemon environment variables.
    fn start_with_env(
        home: &std::path::Path,
        repo: &std::path::Path,
        wt_base: &std::path::Path,
        names: &std::path::Path,
        merge_cmd: &str,
        extra_args: &[&str],
        extra_env: &[(&str, &str)],
    ) -> Self {
        let sentinel = tempfile::tempdir().unwrap();
        let sentinel_path = sentinel.path().to_string_lossy().to_string();
        let gh_shim = tempfile::tempdir().unwrap();
        let gh_state = gh_shim.path().join("state");
        std::fs::create_dir_all(&gh_state).unwrap();
        let gh_path = gh_shim.path().join("gh");
        crate::write_executable::write_executable(
            &gh_path,
            r#"#!/bin/sh
set -eu
cmd="${1:-} ${2:-}"
if [ "$cmd" = "auth token" ]; then
  : > "$QUORUM_TEST_GH_STATE/auth-token-invoked"
  printf 'shim-token\n'
  exit 0
fi
# Which token each gh child received (credential-source call-site evidence).
printf '%s\t%s\n' "$cmd" "${GH_TOKEN:-}" >> "$QUORUM_TEST_GH_STATE/gh-tokens"
if [ "$cmd" = "pr create" ]; then
  shift 2
  head=""
  while [ "$#" -gt 0 ]; do
    if [ "$1" = "--head" ]; then head="$2"; shift 2; else shift; fi
  done
  pr="${head##*-t}"
  printf '%s' "$head" > "$QUORUM_TEST_GH_STATE/$pr"
  printf 'https://github.com/test/repo/pull/%s\n' "$pr"
elif [ "$cmd" = "pr list" ]; then
  shift 2
  head=""
  while [ "$#" -gt 0 ]; do
    if [ "$1" = "--head" ]; then head="$2"; shift 2; else shift; fi
  done
  pr="${head##*-t}"
  if [ -f "$QUORUM_TEST_GH_STATE/$pr" ]; then
    printf '[{"number":%s,"state":"OPEN"}]\n' "$pr"
  else
    printf '[]\n'
  fi
elif [ "$cmd" = "pr view" ]; then
  pr="$3"
  if [ "$pr" = "--repo" ]; then pr="$5"; fi
  unset GIT_DIR GIT_CEILING_DIRECTORIES
  branch="$(cat "$QUORUM_TEST_GH_STATE/$pr")"
  sha="$(git -C "$QUORUM_TEST_REPO" rev-parse "refs/heads/$branch")"
  case " $* " in
    *" --json statusCheckRollup,mergeStateStatus,headRefOid "*)
      printf '{"mergeStateStatus":"CLEAN","statusCheckRollup":[],"headRefOid":"%s"}\n' "$sha"
      exit 0
      ;;
    *" --json statusCheckRollup,mergeStateStatus "*)
      printf '{"mergeStateStatus":"CLEAN","statusCheckRollup":[]}\n'
      exit 0
      ;;
    *" --json mergeCommit "*)
      printf '{"mergeCommit":{"oid":"%s"}}\n' "$sha"
      exit 0
      ;;
    *" --json headRefOid --jq .headRefOid "*)
      printf '%s\n' "$sha"
      exit 0
      ;;
  esac
  printf '{"headRefName":"%s","headRefOid":"%s","isCrossRepository":false,"baseRefName":"%s","state":"OPEN"}\n' "$branch" "$sha" "$QUORUM_TEST_GH_BASE"
elif [ "$cmd" = "pr review" ] || [ "$cmd" = "pr merge" ]; then
  exit 0
elif [ "$cmd" = "repo view" ]; then
  case " $* " in
    *" --json url "*)
      # The self-update staleness poll's explicit URL for the configured
      # identity: the fixture repository unless a test overrides it.
      printf '{"url":"%s"}\n' "${QUORUM_TEST_SELF_UPDATE_URL:-file://$QUORUM_TEST_REPO}"
      ;;
    *) printf '{"defaultBranchRef":{"name":"main"}}\n' ;;
  esac
elif [ "${1:-} ${2:-}" = "api --paginate" ]; then
  # The daemon's pending-review probe: the publisher holds no draft.
  case "${3:-}" in
    repos/*/pulls/*/reviews\?per_page=100) ;;
    *) printf 'unsupported gh invocation: %s\n' "$*" >&2; exit 1 ;;
  esac
else
  printf 'unsupported gh invocation: %s\n' "$*" >&2
  exit 1
fi
"#,
        );
        let path = format!(
            "{}:{}",
            gh_shim.path().display(),
            env::var("PATH").unwrap_or_default()
        );
        let fake_agent = cargo_bin("fake-agent");
        let gh_base = extra_args
            .windows(2)
            .find_map(|args| (args[0] == "--base-branch").then_some(args[1]))
            .unwrap_or("main");
        let mut args: Vec<String> = vec![
            "serve",
            "--repo",
            "test/repo",
            "--cap",
            "1",
            "--repo-dir",
            &repo.to_string_lossy(),
            "--worktree-base",
            &wt_base.to_string_lossy(),
            "--names-file",
            &names.to_string_lossy(),
            "--exit-when-gone",
            &sentinel_path,
            // Every fixture in this file stands in for GitHub with a local
            // `file://` origin; the hidden test seam keeps that compatible
            // with the startup check that otherwise refuses a non-https push
            // URL once github_credential_command is configured.
            "--allow-file-credential-remote",
        ]
        .into_iter()
        .map(|s| s.to_string())
        .collect();
        if !extra_args.contains(&"--agent-bin") {
            args.extend(["--agent-bin".to_string(), fake_agent.display().to_string()]);
        }
        if !merge_cmd.is_empty() {
            args.extend(["--merge-cmd".to_string(), merge_cmd.to_string()]);
        }
        for a in extra_args {
            args.push(a.to_string());
        }

        let mut child = common::test_daemon_command(cargo_bin("quorum"), home)
            .env("QUORUM_HOME", home)
            .env("QUORUM_REPO", "test/repo")
            .env("PATH", path)
            .env("QUORUM_TEST_GH_STATE", &gh_state)
            .env("QUORUM_TEST_REPO", repo)
            .env("QUORUM_TEST_GH_BASE", gh_base)
            .envs(extra_env.iter().copied())
            .args(&args)
            .stderr(Stdio::piped())
            .stdout(Stdio::null())
            .spawn()
            .unwrap();

        let stderr = child.stderr.take().unwrap();
        let (tx, rx) = mpsc::channel::<String>();
        std::thread::spawn(move || {
            let reader = BufReader::new(stderr);
            for line in reader.lines().map_while(Result::ok) {
                if tx.send(line).is_err() {
                    break;
                }
            }
        });

        ServeHandle {
            child,
            rx,
            lines: Vec::new(),
            gh_state,
            _sentinel: Some(sentinel),
            _gh_shim: Some(gh_shim),
        }
    }

    fn wait_for(&mut self, needle: &str, timeout_secs: u64) -> bool {
        let deadline = std::time::Instant::now() + Duration::from_secs(timeout_secs);
        while std::time::Instant::now() < deadline {
            let remaining = deadline - std::time::Instant::now();
            match self.rx.recv_timeout(remaining) {
                Ok(line) => {
                    let found = line.contains(needle);
                    self.lines.push(line);
                    if found {
                        return true;
                    }
                }
                Err(mpsc::RecvTimeoutError::Timeout) => return false,
                Err(mpsc::RecvTimeoutError::Disconnected) => return false,
            }
        }
        false
    }

    fn wait_exit(&mut self, timeout_secs: u64) -> Option<std::process::ExitStatus> {
        let deadline = std::time::Instant::now() + Duration::from_secs(timeout_secs);
        loop {
            match self.child.try_wait().unwrap() {
                Some(status) => return Some(status),
                None => {
                    if std::time::Instant::now() > deadline {
                        self.child.kill().ok();
                        return self.child.wait().ok();
                    }
                    std::thread::sleep(Duration::from_millis(100));
                }
            }
        }
    }

    fn extract_agent_name(&self, prefix: &str) -> Option<String> {
        for line in &self.lines {
            if let Some(rest) = line.split(prefix).nth(1) {
                return Some(rest.split_whitespace().next().unwrap_or("").to_string());
            }
        }
        None
    }

    /// Stop the daemon (SIGINT), then every stderr line the daemon wrote, plus the gh
    /// shim directory (holding `gh_state`) kept alive for inspection.
    fn stop_and_collect(mut self) -> (Vec<String>, Option<tempfile::TempDir>) {
        // Signal only a child not yet reaped, so the pid cannot be reused.
        if self.child.try_wait().ok().flatten().is_none() {
            unsafe {
                libc::kill(self.child.id() as libc::pid_t, libc::SIGINT);
            }
            let _ = self.child.wait();
        }
        while let Ok(line) = self.rx.recv_timeout(Duration::from_secs(5)) {
            self.lines.push(line);
        }
        (std::mem::take(&mut self.lines), self._gh_shim.take())
    }
}

fn seed_task_with_refs(home: &std::path::Path, title: &str, refs: &str) {
    seed_task_with_base(home, title, refs, None);
}

fn seed_task_with_base(home: &std::path::Path, title: &str, refs: &str, base_branch: Option<&str>) {
    let mut args = vec![
        "task-create",
        "--title",
        title,
        "--created-by",
        "TestCreator",
        "--refs",
        refs,
    ];
    if let Some(base_branch) = base_branch {
        args.extend(["--base-branch", base_branch]);
    }
    let out = Command::new(cargo_bin("quorum"))
        .env("QUORUM_HOME", home)
        .env("QUORUM_REPO", "test/repo")
        .args(args)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "task-create failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
}

fn resolve_run_id(home: &std::path::Path, agent: &str, role: &str) -> String {
    let db = home.join("repos").join("test__repo").join("quorum.db");
    let mut conn = quorum_core::db::open(&db).unwrap();
    match quorum_core::capabilities::active_for_agent(&conn, agent).unwrap() {
        Some(cap) => cap.run_id,
        None => {
            let rid = format!("test-{agent}-{}", std::process::id());
            quorum_core::capabilities::issue(&mut conn, &rid, 0, agent, role, 1000).unwrap();
            rid
        }
    }
}

fn quorum_done(home: &std::path::Path, args: &[&str]) {
    let agent = args
        .iter()
        .zip(args.iter().skip(1))
        .find(|(k, _)| **k == "--agent")
        .map(|(_, v)| *v)
        .expect("quorum_done requires --agent");
    let role = if args.contains(&"--verdict") {
        "reviewer"
    } else {
        "worker"
    };
    let run_id = resolve_run_id(home, agent, role);
    let mut cmd_args = vec!["done"];
    cmd_args.extend_from_slice(args);
    let out = Command::new(cargo_bin("quorum"))
        .env("QUORUM_HOME", home)
        .env("QUORUM_REPO", "test/repo")
        .env("QUORUM_AGENT_ENDPOINT", agent_endpoint(home))
        .env("QUORUM_RUN_ID", &run_id)
        .args(&cmd_args)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "done failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
}

fn complete_successful_merge(handle: &mut ServeHandle, home: &std::path::Path) {
    assert!(
        handle.wait_for("spawning agent", 15),
        "did not spawn agent: {:?}",
        handle.lines
    );
    let agent_name = handle
        .extract_agent_name("spawning agent ")
        .expect("could not extract agent name");
    assert!(
        handle.wait_for("result", 15),
        "agent did not produce result: {:?}",
        handle.lines
    );
    quorum_done(home, &["--agent", &agent_name]);

    assert!(
        handle.wait_for("spawning reviewer", 15),
        "reviewer was not spawned: {:?}",
        handle.lines
    );
    let reviewer_name = handle
        .extract_agent_name("spawning reviewer ")
        .expect("could not extract reviewer name");
    assert!(
        handle.wait_for("result", 15),
        "reviewer did not produce result: {:?}",
        handle.lines
    );
    quorum_done(
        home,
        &[
            "--agent",
            &reviewer_name,
            "--pr",
            "1",
            "--verdict",
            "approved",
            "--blocking",
            "0",
        ],
    );

    assert!(
        handle.wait_for("R2: pre-merge reviewer", 15),
        "R2 reviewer was not spawned: {:?}",
        handle.lines
    );
    let r2_name = handle
        .extract_agent_name("R2: pre-merge reviewer ")
        .expect("could not extract R2 reviewer name");
    let r2_name = r2_name.split_whitespace().next().unwrap().to_string();
    assert!(
        handle.wait_for("result", 15),
        "R2 reviewer did not produce result: {:?}",
        handle.lines
    );
    quorum_done(
        home,
        &[
            "--agent",
            &r2_name,
            "--pr",
            "1",
            "--verdict",
            "approved",
            "--blocking",
            "0",
        ],
    );
    assert!(
        handle.wait_for("PR #1 merged — firing MergeSucceeded", 15),
        "PR was not merged: {:?}",
        handle.lines
    );
}

// ── github_credential_command wiring ─────────────────────────────────────

/// Extra argv the credential command is configured with.
const ISSUER_FLAG: &str = "--issuer-flag";

/// Write an issuer script that records each invocation's arguments (one line,
/// space-joined) to `<dir>/issuer-calls`, then runs `tail`.
#[cfg(unix)]
fn write_issuer(dir: &std::path::Path, name: &str, tail: &str) -> std::path::PathBuf {
    let path = dir.join(name);
    crate::write_executable::write_executable(
        &path,
        format!(
            "#!/bin/sh\nprintf '%s\\n' \"$*\" >> '{}'\n{tail}\n",
            dir.join("issuer-calls").display()
        ),
    );
    path
}

/// Every recorded issuer invocation; each must be the configured argv plus
/// exactly `pr`.
fn assert_issuer_calls_end_with_pr(dir: &std::path::Path) -> usize {
    let calls = std::fs::read_to_string(dir.join("issuer-calls")).unwrap_or_default();
    let expected = format!("{ISSUER_FLAG} pr");
    for call in calls.lines() {
        assert_eq!(call, expected, "issuer argv: {calls:?}");
    }
    calls.lines().count()
}

/// Prepend the credential command to the scaffolded serve config (top-level
/// keys must precede its tables).
fn configure_credential_command(home: &std::path::Path, issuer: &std::path::Path) {
    let path = home.join("serve").join("test__repo.toml");
    let scaffold = std::fs::read_to_string(&path).unwrap();
    std::fs::write(
        &path,
        format!(
            "github_credential_command = [\"{}\", \"{ISSUER_FLAG}\"]\n\
             github_credential_timeout_secs = 10\n{scaffold}",
            issuer.display()
        ),
    )
    .unwrap();
}

/// Assert `needle` appears in no file below `root` (logs, DB, worktrees).
fn assert_absent_from_tree(root: &std::path::Path, needle: &str) {
    assert_absent_from_tree_except_committed(root, needle, None);
}

/// Like [`assert_absent_from_tree`], but a file inside a retired worktree
/// (`.retired/`) whose exact bytes are a blob already in `repo_dir`'s object
/// store is checked-out source (this repository's own tests name the
/// needle), not a runtime leak. Any other retired file is still scanned.
fn assert_absent_from_tree_except_committed(
    root: &std::path::Path,
    needle: &str,
    repo_dir: Option<&std::path::Path>,
) {
    let committed = |path: &std::path::Path| {
        let Some(repo_dir) = repo_dir else {
            return false;
        };
        if !path.components().any(|c| c.as_os_str() == ".retired") {
            return false;
        }
        let hashed = Command::new("git")
            .arg("-C")
            .arg(repo_dir)
            .args(["hash-object", "--no-filters"])
            .arg(path)
            .output()
            .unwrap();
        assert!(hashed.status.success(), "{hashed:?}");
        let oid = String::from_utf8(hashed.stdout).unwrap();
        Command::new("git")
            .arg("-C")
            .arg(repo_dir)
            .args(["cat-file", "-e", oid.trim()])
            .status()
            .unwrap()
            .success()
    };
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        let Ok(entries) = std::fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            let Ok(kind) = entry.file_type() else {
                continue;
            };
            if kind.is_dir() {
                stack.push(path);
            } else if kind.is_file() {
                let bytes = std::fs::read(&path).unwrap_or_default();
                assert!(
                    !bytes
                        .windows(needle.len())
                        .any(|window| window == needle.as_bytes())
                        || committed(&path),
                    "token leaked into {}",
                    path.display()
                );
            }
        }
    }
}

fn init_fixture(home: &std::path::Path, repo_dir: &std::path::Path) -> std::path::PathBuf {
    init_git_repo(repo_dir);
    let names_file = write_names_file(home);
    let status = Command::new(cargo_bin("quorum"))
        .env("QUORUM_HOME", home)
        .env("QUORUM_REPO", "test/repo")
        .arg("init")
        .status()
        .unwrap();
    assert!(status.success());
    names_file
}

/// With `github_credential_command` configured, the startup repository
/// lookup, PR publication, and merge `gh` children all get the command's
/// token (argv plus exactly `pr`), `gh auth token` is never run even though
/// the shim on PATH would answer it, and the token reaches no log, DB row,
/// daemon output, or agent environment.
#[cfg(unix)]
#[test]
fn credential_command_serves_startup_lookup_publication_and_merge() {
    const TOKEN: &str = "cmd-issued-token-7f3a91";
    let home = tempfile::tempdir().unwrap();
    let repo_dir = tempfile::tempdir().unwrap();
    let wt_base = tempfile::tempdir().unwrap();
    let tools = tempfile::tempdir().unwrap();
    let names_file = init_fixture(home.path(), repo_dir.path());
    let issuer = write_issuer(tools.path(), "issuer", &format!("echo {TOKEN}"));
    configure_credential_command(home.path(), &issuer);
    let agent_env = tools.path().join("agent-env");
    let wrapper = tools.path().join("agent-wrapper");
    crate::write_executable::write_executable(
        &wrapper,
        format!(
            "#!/bin/sh\nenv >> '{}'\nexec '{}' \"$@\"\n",
            agent_env.display(),
            cargo_bin("fake-agent").display()
        ),
    );
    seed_task_with_refs(
        home.path(),
        "Credential command task",
        r#"{"repo":"test/repo"}"#,
    );

    let wrapper_arg = wrapper.to_string_lossy().to_string();
    let mut handle = ServeHandle::start(
        home.path(),
        repo_dir.path(),
        wt_base.path(),
        &names_file,
        "",
        &[
            "--self-update-drain",
            "--self-repo",
            "test-owner/test-repo",
            "--self-update-branch",
            "main",
            "--agent-bin",
            &wrapper_arg,
        ],
    );
    assert!(
        handle.wait_for("build staleness poll targets", 15),
        "startup repository lookup did not resolve: {:?}",
        handle.lines
    );
    complete_successful_merge(&mut handle, home.path());
    let gh_state = handle.gh_state.clone();
    let (lines, _gh_shim) = handle.stop_and_collect();

    assert!(assert_issuer_calls_end_with_pr(tools.path()) >= 3);
    let gh_tokens = std::fs::read_to_string(gh_state.join("gh-tokens")).unwrap();
    for call in ["repo view", "pr create", "pr merge"] {
        assert!(
            gh_tokens.contains(&format!("{call}\t{TOKEN}\n")),
            "{call} did not get the command token: {gh_tokens}"
        );
    }
    for line in gh_tokens.lines() {
        assert!(
            line.ends_with(&format!("\t{TOKEN}")),
            "gh child without the command token: {line}"
        );
    }
    assert!(
        !gh_state.join("auth-token-invoked").exists(),
        "gh auth token must never run with a credential command configured"
    );
    for line in &lines {
        assert!(!line.contains(TOKEN), "token in daemon output: {line}");
    }
    let env_dump = std::fs::read_to_string(&agent_env).unwrap();
    assert!(!env_dump.is_empty(), "agent wrapper never ran");
    assert!(!env_dump.contains(TOKEN), "token in an agent environment");
    assert_absent_from_tree(home.path(), TOKEN);
    assert_absent_from_tree_except_committed(wt_base.path(), TOKEN, Some(repo_dir.path()));
}

/// Fail closed: a failing credential command fails the startup repository
/// lookup even though a working `gh auth token` is on PATH; no token file or
/// ambient `gh` auth is tried, no `gh repo view` child runs, and the command's
/// stdout never reaches the daemon's output or files.
#[cfg(unix)]
#[test]
fn failing_credential_command_fails_closed_without_gh_auth_fallback() {
    const SECRET: &str = "cmd-stdout-secret-55c1";
    let home = tempfile::tempdir().unwrap();
    let repo_dir = tempfile::tempdir().unwrap();
    let wt_base = tempfile::tempdir().unwrap();
    let tools = tempfile::tempdir().unwrap();
    let names_file = init_fixture(home.path(), repo_dir.path());
    let issuer = write_issuer(
        tools.path(),
        "issuer",
        &format!("echo {SECRET}\necho issuer refused >&2\nexit 1"),
    );
    configure_credential_command(home.path(), &issuer);

    let mut handle = ServeHandle::start(
        home.path(),
        repo_dir.path(),
        wt_base.path(),
        &names_file,
        "",
        &["--self-update-drain", "--self-repo", "test-owner/test-repo"],
    );
    assert!(
        handle.wait_for("build staleness poll disabled", 15),
        "failing command must fail the startup lookup: {:?}",
        handle.lines
    );
    let failure = handle.lines.last().unwrap().clone();
    assert!(failure.contains("issuer refused"), "{failure}");
    let gh_state = handle.gh_state.clone();
    let (lines, _gh_shim) = handle.stop_and_collect();
    assert!(gh_state.is_dir(), "gh shim state must outlive the daemon");

    assert!(assert_issuer_calls_end_with_pr(tools.path()) >= 1);
    assert!(
        !gh_state.join("auth-token-invoked").exists(),
        "no fallback to gh auth token"
    );
    let gh_tokens = std::fs::read_to_string(gh_state.join("gh-tokens")).unwrap_or_default();
    assert!(
        !gh_tokens.contains("repo view"),
        "the lookup must not spawn gh without a token: {gh_tokens}"
    );
    for line in &lines {
        assert!(!line.contains(SECRET), "command stdout in output: {line}");
    }
    assert_absent_from_tree(home.path(), SECRET);
}

/// The command and a merge token file (flag or file) are two ways to set the
/// one GitHub identity; combining them, or the command with the `--merge-cmd`
/// test executor (which has no credential source), is exit 2 at startup.
#[cfg(unix)]
#[test]
fn credential_command_config_conflicts_exit_2() {
    let home = tempfile::tempdir().unwrap();
    let repo_dir = tempfile::tempdir().unwrap();
    let wt_base = tempfile::tempdir().unwrap();
    let tools = tempfile::tempdir().unwrap();
    let names_file = init_fixture(home.path(), repo_dir.path());
    let issuer = write_issuer(tools.path(), "issuer", "echo unused");
    configure_credential_command(home.path(), &issuer);
    let token_file = tools.path().join("merge-token");
    std::fs::write(&token_file, "merge-token\n").unwrap();
    let token_arg = token_file.to_string_lossy().to_string();

    for (merge_cmd, extra, needle) in [
        (
            "",
            vec!["--merge-token-file", token_arg.as_str()],
            "merge_token_file",
        ),
        ("true", vec![], "--merge-cmd"),
    ] {
        let mut handle = ServeHandle::start(
            home.path(),
            repo_dir.path(),
            wt_base.path(),
            &names_file,
            merge_cmd,
            &extra,
        );
        let status = handle.wait_exit(15).expect("serve did not exit");
        let (lines, _) = handle.stop_and_collect();
        assert_eq!(status.code(), Some(2), "{needle}: {lines:?}");
        assert!(
            lines.iter().any(|line| line.contains(needle)),
            "{needle}: {lines:?}"
        );
    }
    assert_eq!(assert_issuer_calls_end_with_pr(tools.path()), 0);
}

/// Set `remote_url` in the scaffolded serve config, overriding any prior
/// value (top-level keys must precede its tables).
fn configure_remote_url(home: &std::path::Path, remote_url: &str) {
    let path = home.join("serve").join("test__repo.toml");
    let scaffold = std::fs::read_to_string(&path).unwrap();
    let scaffold: String = scaffold
        .lines()
        .filter(|line| !line.starts_with("remote_url ="))
        .collect::<Vec<_>>()
        .join("\n");
    std::fs::write(
        &path,
        format!("remote_url = \"{remote_url}\"\n{scaffold}\n"),
    )
    .unwrap();
}

/// A `github_credential_command`'s token is an HTTP bearer token: it cannot
/// authenticate `ssh://` or scp-like (`user@host:path`) remotes, so those are
/// a startup error (exit 2), and the hidden `--allow-file-credential-remote`
/// test seam (every other test in this file relies on it for its `file://`
/// fixture) does not widen to cover them.
#[cfg(unix)]
#[test]
fn credential_command_with_non_https_remote_exits_2() {
    let home = tempfile::tempdir().unwrap();
    let repo_dir = tempfile::tempdir().unwrap();
    let wt_base = tempfile::tempdir().unwrap();
    let tools = tempfile::tempdir().unwrap();
    let names_file = init_fixture(home.path(), repo_dir.path());
    let issuer = write_issuer(tools.path(), "issuer", "echo unused");
    configure_credential_command(home.path(), &issuer);

    for remote_url in [
        "ssh://git@example.invalid/owner/repo.git",
        "git@example.invalid:owner/repo.git",
    ] {
        configure_remote_url(home.path(), remote_url);
        let mut handle = ServeHandle::start(
            home.path(),
            repo_dir.path(),
            wt_base.path(),
            &names_file,
            "",
            &["--self-update-drain", "--self-repo", "test-owner/test-repo"],
        );
        let status = handle.wait_exit(15).expect("serve did not exit");
        let (lines, _) = handle.stop_and_collect();
        assert_eq!(status.code(), Some(2), "{remote_url}: {lines:?}");
        assert!(
            lines
                .iter()
                .any(|line| line.contains("github_credential_command") && line.contains("https")),
            "{remote_url}: {lines:?}"
        );
    }
    assert_eq!(assert_issuer_calls_end_with_pr(tools.path()), 0);
}

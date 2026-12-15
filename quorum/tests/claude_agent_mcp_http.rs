#![cfg(unix)]

//! Real-process coverage for how `quorum serve` attaches a managed Claude run
//! to the daemon-embedded agent MCP: one Streamable HTTP server named
//! `quorum`, authenticated by the run bearer through Claude's `${VAR}`
//! expansion, so the capability never enters the provider argv and no stdio
//! `quorum agent-mcp` child is spawned.
//!
//! The real-binary test drives the installed `claude` CLI against a local
//! fake Messages API (`ANTHROPIC_BASE_URL`), so it spends no tokens yet
//! exercises the real CLI's MCP-config parsing, header expansion, HTTP
//! transport, tool listing, and `submit_work` call end to end. It is skipped
//! when no `claude` is on PATH, like the CLI-boundary tests in
//! `serve/agent.rs`.

mod common;

use serde_json::{json, Value};
use std::io::{BufRead, BufReader, Read, Write};
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::{mpsc, Arc, Mutex};
use std::time::Duration;

const REPO: &str = "test/repo";
const SUMMARY: &str = "delivered by the real claude CLI over HTTP MCP";

fn quorum_bin() -> PathBuf {
    assert_cmd::cargo::cargo_bin("quorum")
}

fn claude_available() -> bool {
    Command::new("claude")
        .arg("--version")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .map(|status| status.success())
        .unwrap_or(false)
}

fn init_git_repo(dir: &Path) {
    for args in [
        vec!["init", "-b", "main"],
        vec!["config", "user.email", "test@test.com"],
        vec!["config", "user.name", "Test"],
        vec!["commit", "--allow-empty", "-m", "init"],
    ] {
        assert!(Command::new("git")
            .arg("-C")
            .arg(dir)
            .args(args)
            .status()
            .unwrap()
            .success());
    }
    for args in [vec!["remote", "add", "origin"], vec!["fetch", "origin"]] {
        let mut command = Command::new("git");
        command.arg("-C").arg(dir).args(&args);
        if args[0] == "remote" {
            command.arg(format!("file://{}", dir.display()));
        }
        assert!(command.status().unwrap().success());
    }
}

fn write_names_file(dir: &Path) -> PathBuf {
    let path = dir.join("names.txt");
    let names: String = (0..20).map(|i| format!("Agent{i}\n")).collect();
    std::fs::write(&path, names).unwrap();
    path
}

/// `quorum init` writes the default serve config, whose every role routes to
/// the `claude` runner — so `--agent-bin` is launched through the Claude
/// adapter.
fn init_home(home: &Path) {
    let status = Command::new(quorum_bin())
        .env("QUORUM_HOME", home)
        .env("QUORUM_REPO", REPO)
        .arg("init")
        .stdout(Stdio::null())
        .status()
        .unwrap();
    assert!(status.success(), "init failed");
}

fn db_path(home: &Path) -> PathBuf {
    home.join("repos").join("test__repo").join("quorum.db")
}

fn seed_task(home: &Path, title: &str) -> i64 {
    let out = Command::new(quorum_bin())
        .env("QUORUM_HOME", home)
        .env("QUORUM_REPO", REPO)
        .args([
            "task-create",
            "--title",
            title,
            "--created-by",
            "TestCreator",
        ])
        .output()
        .unwrap();
    assert!(out.status.success(), "task-create failed: {out:?}");
    let json: Value = serde_json::from_slice(&out.stdout).unwrap();
    json["id"].as_i64().unwrap()
}

fn serve_command(home: &Path, repo: &Path, worktrees: &Path, agent_bin: &Path) -> Command {
    let mut command = common::test_daemon_command(quorum_bin());
    command
        .env("QUORUM_HOME", home)
        .env("QUORUM_REPO", REPO)
        .env_remove("QUORUM_RUN_ID")
        .env_remove("QUORUM_AGENT")
        .env_remove("QUORUM_AGENT_ENDPOINT")
        .env_remove("QUORUM_AGENT_MCP_URL")
        .arg("serve")
        .arg("--repo")
        .arg(REPO)
        .arg("--cap")
        .arg("1")
        .arg("--repo-dir")
        .arg(repo)
        .arg("--worktree-base")
        .arg(worktrees)
        .arg("--names-file")
        .arg(write_names_file(home))
        .arg("--agent-bin")
        .arg(agent_bin)
        .arg("--merge-cmd")
        .arg("true");
    command
}

struct Serve {
    child: Child,
    lines: mpsc::Receiver<String>,
}

impl Serve {
    fn spawn(mut command: Command) -> Self {
        let mut child = command
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let stderr = child.stderr.take().unwrap();
        let (tx, lines) = mpsc::channel();
        std::thread::spawn(move || {
            for line in BufReader::new(stderr).lines().map_while(Result::ok) {
                if tx.send(line).is_err() {
                    break;
                }
            }
        });
        Self { child, lines }
    }

    fn stderr(&self) -> Vec<String> {
        self.lines.try_iter().collect()
    }
}

impl Drop for Serve {
    fn drop(&mut self) {
        if self.child.try_wait().ok().flatten().is_none() {
            unsafe { libc::kill(self.child.id() as libc::pid_t, libc::SIGKILL) };
            let _ = self.child.wait();
        }
    }
}

/// Every provider invocation records, in its own file, its `QUORUM_RUN_ID`,
/// its `QUORUM_AGENT_MCP_URL`, then its argv one argument per line (the
/// MCP config is single-line JSON and the prompt travels on stdin).
fn recording_prelude(captures: &Path) -> String {
    format!(
        "capture='{dir}/argv.'$$\n\
         {{ printf '%s\\n' \"$QUORUM_RUN_ID\" \"$QUORUM_AGENT_MCP_URL\"; printf '%s\\n' \"$@\"; }} \
         > \"$capture.tmp\" && mv \"$capture.tmp\" \"$capture\"\n",
        dir = captures.display()
    )
}

struct Invocation {
    run_id: String,
    mcp_url: String,
    args: Vec<String>,
}

fn invocations(captures: &Path) -> Vec<Invocation> {
    let mut found = Vec::new();
    for entry in std::fs::read_dir(captures).unwrap() {
        let path = entry.unwrap().path();
        if path.extension().is_some_and(|ext| ext == "tmp") {
            continue;
        }
        let text = std::fs::read_to_string(&path).unwrap();
        let mut lines = text.lines().map(str::to_string);
        found.push(Invocation {
            run_id: lines.next().unwrap_or_default(),
            mcp_url: lines.next().unwrap_or_default(),
            args: lines.collect(),
        });
    }
    found
}

fn flag_value<'a>(args: &'a [String], flag: &str) -> Option<&'a str> {
    let index = args.iter().position(|arg| arg == flag)?;
    args.get(index + 1).map(String::as_str)
}

/// The managed-run contract on one recorded invocation: an HTTP `quorum`
/// server at the run's URL with an env-expanded bearer, under
/// `--strict-mcp-config`, and the capability value nowhere in argv.
fn assert_http_mcp_invocation(invocation: &Invocation) {
    let args = &invocation.args;
    assert!(
        !invocation.run_id.is_empty(),
        "managed run lacks a capability"
    );
    assert!(
        invocation.mcp_url.starts_with("http://127.0.0.1:") && invocation.mcp_url.ends_with("/mcp"),
        "{}",
        invocation.mcp_url
    );
    let config: Value = serde_json::from_str(
        flag_value(args, "--mcp-config")
            .unwrap_or_else(|| panic!("managed run has no --mcp-config: {args:?}")),
    )
    .unwrap();
    assert_eq!(
        config,
        json!({"mcpServers": {"quorum": {
            "type": "http",
            "url": invocation.mcp_url,
            "headers": {"Authorization": "Bearer ${QUORUM_RUN_ID}"},
        }}}),
        "{args:?}"
    );
    assert!(
        args.iter().any(|arg| arg == "--strict-mcp-config"),
        "{args:?}"
    );
    assert!(
        !args.iter().any(|arg| arg.contains(&invocation.run_id)),
        "the run capability leaked into the provider argv: {args:?}"
    );
    assert!(
        !args.iter().any(|arg| arg.contains("agent-mcp")),
        "a stdio agent-mcp server is configured: {args:?}"
    );
}

/// Command lines of every live descendant of `root`.
#[cfg(target_os = "linux")]
fn descendant_cmdlines(root: u32) -> Vec<String> {
    let mut parents = Vec::new();
    for entry in std::fs::read_dir("/proc").unwrap().flatten() {
        let Ok(pid) = entry.file_name().to_string_lossy().parse::<u32>() else {
            continue;
        };
        let Ok(stat) = std::fs::read_to_string(format!("/proc/{pid}/stat")) else {
            continue;
        };
        // `pid (comm) state ppid …`: comm may hold spaces or parens.
        let Some(ppid) = stat
            .rsplit_once(')')
            .and_then(|(_, rest)| rest.split_whitespace().nth(1))
            .and_then(|ppid| ppid.parse::<u32>().ok())
        else {
            continue;
        };
        parents.push((pid, ppid));
    }
    let mut frontier = vec![root];
    let mut cmdlines = Vec::new();
    while let Some(parent) = frontier.pop() {
        for &(pid, _) in parents.iter().filter(|(_, ppid)| *ppid == parent) {
            frontier.push(pid);
            if let Ok(raw) = std::fs::read(format!("/proc/{pid}/cmdline")) {
                cmdlines.push(String::from_utf8_lossy(&raw).replace('\0', " "));
            }
        }
    }
    cmdlines
}

#[cfg(not(target_os = "linux"))]
fn descendant_cmdlines(_root: u32) -> Vec<String> {
    Vec::new()
}

/// Fail if any descendant of the daemon is a stdio agent MCP server.
fn assert_no_stdio_agent_mcp(serve: &Serve) {
    let stdio: Vec<String> = descendant_cmdlines(serve.child.id())
        .into_iter()
        .filter(|cmdline| cmdline.contains("agent-mcp"))
        .collect();
    assert!(stdio.is_empty(), "stdio agent-mcp child spawned: {stdio:?}");
}

/// A recording stub stands in for Claude: it captures what the Claude adapter
/// hands the provider through the real daemon, then waits on stdin.
#[test]
fn serve_launches_claude_worker_with_http_mcp_and_no_capability_in_argv() {
    let home = tempfile::tempdir().unwrap();
    let repo = tempfile::tempdir().unwrap();
    let worktrees = tempfile::tempdir().unwrap();
    let scratch = tempfile::tempdir().unwrap();
    let captures = scratch.path().join("captures");
    std::fs::create_dir(&captures).unwrap();
    init_git_repo(repo.path());
    init_home(home.path());
    seed_task(home.path(), "record the managed Claude argv");
    common::classify_open_tasks(home.path());
    let stub = scratch.path().join("agent-bin");
    std::fs::write(
        &stub,
        format!(
            "#!/bin/sh\n{}while IFS= read -r _line; do :; done\n",
            recording_prelude(&captures)
        ),
    )
    .unwrap();
    std::fs::set_permissions(&stub, std::fs::Permissions::from_mode(0o755)).unwrap();

    let serve = Serve::spawn(serve_command(
        home.path(),
        repo.path(),
        worktrees.path(),
        &stub,
    ));
    let invocation =
        common::wait_until("the managed worker launch", Duration::from_secs(60), || {
            match invocations(&captures).pop() {
                Some(invocation) => common::WaitState::Ready(invocation),
                None => common::WaitState::Pending(format!("stderr: {:?}", serve.stderr())),
            }
        });
    assert_http_mcp_invocation(&invocation);
    assert_no_stdio_agent_mcp(&serve);
}

/// One scripted tool call: its `tool_use` id, tool name, and input.
type ToolCall = (String, &'static str, Value);

/// Decides the model's answer to one Messages request from the tool names it
/// offers and its message history: a tool call, or `None` to end the turn.
type PolicyFn = dyn Fn(&[String], &[Value]) -> Option<ToolCall> + Send + Sync;
type Policy = Arc<PolicyFn>;

/// Minimal Anthropic Messages API stand-in driven by a [`Policy`]. Every
/// request's offered tool names and message history are recorded.
struct FakeMessagesApi {
    base_url: String,
    offered_tools: Arc<Mutex<Vec<Vec<String>>>>,
    histories: Arc<Mutex<Vec<Vec<Value>>>>,
}

impl FakeMessagesApi {
    /// While the request offers `mcp__quorum__submit_work` and carries no
    /// tool result yet, answer with a `submit_work` call; otherwise end the
    /// turn with text.
    fn bind() -> Self {
        Self::bind_with(Arc::new(|tools: &[String], messages: &[Value]| {
            let answered = messages
                .iter()
                .filter_map(|message| message["content"].as_array())
                .flatten()
                .any(|block| block["type"] == "tool_result");
            (!answered && tools.iter().any(|tool| tool == "mcp__quorum__submit_work")).then(|| {
                (
                    "toolu_quorum_1".to_string(),
                    "mcp__quorum__submit_work",
                    json!({"summary": SUMMARY}),
                )
            })
        }))
    }

    fn bind_with(policy: Policy) -> Self {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let base_url = format!("http://{}", listener.local_addr().unwrap());
        let offered_tools = Arc::new(Mutex::new(Vec::new()));
        let histories = Arc::new(Mutex::new(Vec::new()));
        let recorded = (Arc::clone(&offered_tools), Arc::clone(&histories));
        std::thread::spawn(move || {
            for stream in listener.incoming().flatten() {
                let (tools, messages) = (Arc::clone(&recorded.0), Arc::clone(&recorded.1));
                let policy = Arc::clone(&policy);
                std::thread::spawn(move || {
                    let _ = Self::answer(stream, &tools, &messages, policy.as_ref());
                });
            }
        });
        Self {
            base_url,
            offered_tools,
            histories,
        }
    }

    /// The first `tool_result` block answering `tool_use_id` in any request.
    fn tool_result(&self, tool_use_id: &str) -> Option<Value> {
        self.histories
            .lock()
            .unwrap()
            .iter()
            .flatten()
            .filter_map(|message| message["content"].as_array())
            .flatten()
            .find(|block| block["type"] == "tool_result" && block["tool_use_id"] == tool_use_id)
            .cloned()
    }

    fn answer(
        mut stream: std::net::TcpStream,
        offered_tools: &Mutex<Vec<Vec<String>>>,
        histories: &Mutex<Vec<Vec<Value>>>,
        policy: &PolicyFn,
    ) -> std::io::Result<()> {
        let mut reader = BufReader::new(stream.try_clone()?);
        let mut request_line = String::new();
        reader.read_line(&mut request_line)?;
        let path = request_line
            .split_whitespace()
            .nth(1)
            .unwrap_or_default()
            .to_string();
        let mut content_length = 0;
        loop {
            let mut line = String::new();
            if reader.read_line(&mut line)? == 0 || line == "\r\n" {
                break;
            }
            if let Some((name, value)) = line.split_once(':') {
                if name.eq_ignore_ascii_case("content-length") {
                    content_length = value.trim().parse().unwrap_or(0);
                }
            }
        }
        let mut body = vec![0; content_length];
        reader.read_exact(&mut body)?;
        let request: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);

        let (content_type, response) =
            if path.starts_with("/v1/messages") && !path.contains("count_tokens") {
                let tools: Vec<String> = request["tools"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(|tool| tool["name"].as_str().map(str::to_string))
                    .collect();
                let messages = request["messages"].as_array().cloned().unwrap_or_default();
                let call = policy(&tools, &messages);
                offered_tools.lock().unwrap().push(tools);
                histories.lock().unwrap().push(messages);
                Self::message(&request, call)
            } else {
                ("application/json", json!({"input_tokens": 1}).to_string())
            };
        write!(
            stream,
            "HTTP/1.1 200 OK\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\n\
             Connection: close\r\n\r\n{response}",
            response.len()
        )
    }

    fn message(request: &Value, call: Option<ToolCall>) -> (&'static str, String) {
        let input = call.as_ref().map(|(_, _, input)| input.clone());
        let (block, delta, stop) = if let Some((id, name, input)) = call {
            (
                json!({"type":"tool_use","id":id,"name":name,"input":{}}),
                json!({"type":"input_json_delta","partial_json": input.to_string()}),
                "tool_use",
            )
        } else {
            (
                json!({"type":"text","text":""}),
                json!({"type":"text_delta","text":"done"}),
                "end_turn",
            )
        };
        let message = json!({
            "id": "msg_quorum_test", "type": "message", "role": "assistant",
            "model": request["model"], "content": [], "stop_reason": null,
            "stop_sequence": null, "usage": {"input_tokens": 1, "output_tokens": 1}
        });
        if request["stream"] != true {
            let mut complete = message;
            let mut block = block;
            if let Some(input) = input {
                block["input"] = input;
            } else {
                block["text"] = json!("done");
            }
            complete["content"] = json!([block]);
            complete["stop_reason"] = json!(stop);
            return ("application/json", complete.to_string());
        }
        let events = [
            json!({"type":"message_start","message":message}),
            json!({"type":"content_block_start","index":0,"content_block":block}),
            json!({"type":"content_block_delta","index":0,"delta":delta}),
            json!({"type":"content_block_stop","index":0}),
            json!({"type":"message_delta","delta":{"stop_reason":stop,"stop_sequence":null},"usage":{"output_tokens":1}}),
            json!({"type":"message_stop"}),
        ];
        let stream = events
            .iter()
            .map(|event| {
                format!(
                    "event: {}\ndata: {event}\n\n",
                    event["type"].as_str().unwrap()
                )
            })
            .collect();
        ("text/event-stream", stream)
    }
}

/// The real Claude CLI, launched by the daemon as a managed worker, reaches
/// the embedded agent MCP listener over Streamable HTTP with its run bearer:
/// it lists the quorum tools and completes `submit_work`, which lands in the
/// daemon mailbox as this task's delivery. No stdio `agent-mcp` child exists.
#[test]
fn real_claude_worker_submits_work_over_http_agent_mcp() {
    if !claude_available() {
        eprintln!("skipped: no claude binary on PATH");
        return;
    }
    let home = tempfile::tempdir().unwrap();
    let repo = tempfile::tempdir().unwrap();
    let worktrees = tempfile::tempdir().unwrap();
    let scratch = tempfile::tempdir().unwrap();
    let captures = scratch.path().join("captures");
    let claude_config = scratch.path().join("claude-config");
    std::fs::create_dir(&captures).unwrap();
    std::fs::create_dir(&claude_config).unwrap();
    init_git_repo(repo.path());
    init_home(home.path());
    let task_id = seed_task(home.path(), "deliver through the real claude CLI");
    common::classify_open_tasks(home.path());
    let api = FakeMessagesApi::bind();

    // Point the real CLI at the fake API with an empty config dir and a
    // throwaway key: no account credential is reachable, so no token spend.
    // Tool-search deferral is disabled so the scripted model sees the quorum
    // tools directly instead of behind `ToolSearch`.
    let wrapper = scratch.path().join("agent-bin");
    std::fs::write(
        &wrapper,
        format!(
            "#!/bin/sh\n{prelude}exec env CLAUDE_CONFIG_DIR='{config}' \
             ANTHROPIC_BASE_URL='{base}' ANTHROPIC_API_KEY=quorum-test-fake-key \
             ANTHROPIC_AUTH_TOKEN= CLAUDE_CODE_OAUTH_TOKEN= ENABLE_TOOL_SEARCH=false claude \"$@\"\n",
            prelude = recording_prelude(&captures),
            config = claude_config.display(),
            base = api.base_url,
        ),
    )
    .unwrap();
    std::fs::set_permissions(&wrapper, std::fs::Permissions::from_mode(0o755)).unwrap();

    let serve = Serve::spawn(serve_command(
        home.path(),
        repo.path(),
        worktrees.path(),
        &wrapper,
    ));
    let db = db_path(home.path());
    let mut stdio_children = Vec::new();
    let (agent, note) = common::wait_until(
        "the real claude submit_work delivery",
        Duration::from_secs(120),
        || {
            stdio_children.extend(
                descendant_cmdlines(serve.child.id())
                    .into_iter()
                    .filter(|cmdline| cmdline.contains("agent-mcp")),
            );
            let row = quorum_core::db::open(&db).ok().and_then(|conn| {
                conn.query_row(
                    "SELECT agent, note FROM mailbox WHERE kind='done' AND task_id=?1",
                    [task_id],
                    |row| Ok((row.get::<_, String>(0)?, row.get::<_, Option<String>>(1)?)),
                )
                .ok()
            });
            match row {
                Some(row) => common::WaitState::Ready(row),
                None => common::WaitState::Pending(format!(
                    "offered tools: {:?}; stderr: {:?}",
                    api.offered_tools.lock().unwrap(),
                    serve.stderr()
                )),
            }
        },
    );
    assert_eq!(note.as_deref(), Some(SUMMARY));
    assert!(
        stdio_children.is_empty(),
        "stdio agent-mcp child spawned: {stdio_children:?}"
    );
    assert_no_stdio_agent_mcp(&serve);

    // The quorum tools were listed to the model from the HTTP server.
    let offered = api.offered_tools.lock().unwrap().clone();
    assert!(
        offered
            .iter()
            .any(|tools| tools.iter().any(|tool| tool == "mcp__quorum__submit_work")),
        "{offered:?}"
    );

    // The delivering run is the recorded worker launch, whose argv carried
    // the HTTP config and never the capability.
    let launches = invocations(&captures);
    assert!(!launches.is_empty());
    for invocation in &launches {
        assert_http_mcp_invocation(invocation);
    }
    let conn = quorum_core::db::open(&db).unwrap();
    let worker: String = conn
        .query_row(
            "SELECT agent_name FROM agent_runs WHERE task_id=?1 ORDER BY id LIMIT 1",
            [task_id],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(agent, worker);
}

/// The daemon's agent endpoint socket for `db`, as `quorum serve` derives it.
fn endpoint_path(db: &Path) -> PathBuf {
    use std::hash::{Hash, Hasher};
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    db.hash(&mut hasher);
    std::env::temp_dir()
        .join(format!("quorum-agent-{:016x}", hasher.finish()))
        .join("endpoint.sock")
}

/// A `gh` stand-in for the daemon executor: the credential lookup and one
/// failed CI check on PR 77's head.
fn install_check_runs_gh(dir: &Path) {
    let script = format!(
        r#"#!/bin/sh
if [ "$1" = auth ] && [ "$2" = token ]; then echo fake-gh-token; exit 0; fi
if [ "$1" = pr ] && [ "$2" = view ] && [ "$3" = 77 ]; then
  printf '%s' '{{"headRefOid":"{head}","statusCheckRollup":[{{"name":"preflight","workflowName":"CI","status":"COMPLETED","conclusion":"FAILURE","detailsUrl":"https://github.com/test/repo/actions/runs/5/job/6"}}]}}'
  exit 0
fi
echo "fake gh: unsupported $*" >&2
exit 1
"#,
        head = "c".repeat(40)
    );
    let path = dir.join("gh");
    std::fs::write(&path, script).unwrap();
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
}

/// One live initial-worker run: task 200 `working` without a PR, assigned to
/// `Worker`, holding capability `worker-cap`, one unended worker run, and a
/// live task lease.
fn install_initial_worker(db: &Path) {
    let conn = quorum_core::db::open(db).unwrap();
    conn.execute_batch(&format!(
        "BEGIN IMMEDIATE;
         INSERT INTO tasks (id,title,status,assignee,created_by,created_at,updated_at)
           VALUES (200,'CI rework fixture','working','Worker','test',1000,1000);
         INSERT INTO run_capabilities(run_id,task_id,agent,role,created_at)
           VALUES ('worker-cap',200,'Worker','worker',1001);
         INSERT INTO agent_runs(task_id,agent_name,role,model,effort,provider,spawned_at)
           VALUES (200,'Worker','worker','test','high','test',1001);
         INSERT INTO claims(target,holder,ts,expires_at,active)
           VALUES ('task#200','Worker',1000,{},1);
         COMMIT;",
        quorum_core::clock::now() + 86_400
    ))
    .unwrap();
}

/// `quorum agent-mcp --listen 127.0.0.1:0`, the same Streamable HTTP server
/// the daemon embeds for Claude, and the address it reported.
struct AgentMcpListener {
    child: Child,
    url: String,
}

impl AgentMcpListener {
    fn start(endpoint: &Path) -> Self {
        let mut child = Command::new(quorum_bin())
            .args(["agent-mcp", "--listen", "127.0.0.1:0"])
            .env("QUORUM_AGENT_ENDPOINT", endpoint)
            .env("QUORUM_REPO", REPO)
            .env_remove("QUORUM_RUN_ID")
            .env_remove("QUORUM_AGENT")
            .env_remove("QUORUM_HOME")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let mut line = String::new();
        BufReader::new(child.stderr.take().unwrap())
            .read_line(&mut line)
            .unwrap();
        let url = line
            .trim()
            .strip_prefix("quorum agent-mcp listening on ")
            .unwrap_or_else(|| panic!("unexpected listener line: {line:?}"))
            .to_string();
        Self { child, url }
    }
}

impl AgentMcpListener {
    /// The tool names one stateless `tools/list` returns to `capability`.
    fn tool_names(&self, capability: &str) -> Vec<String> {
        let authority = self
            .url
            .strip_prefix("http://")
            .and_then(|rest| rest.strip_suffix("/mcp"))
            .unwrap();
        let body = json!({"jsonrpc":"2.0","id":1,"method":"tools/list","params":{}}).to_string();
        let mut stream = std::net::TcpStream::connect(authority).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(15)))
            .unwrap();
        write!(
            stream,
            "POST /mcp HTTP/1.1\r\nHost: {authority}\r\nConnection: close\r\n\
             Content-Type: application/json\r\nAccept: application/json, text/event-stream\r\n\
             Authorization: Bearer {capability}\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        )
        .unwrap();
        let mut raw = String::new();
        stream.read_to_string(&mut raw).unwrap();
        let (_, body) = raw.split_once("\r\n\r\n").unwrap();
        let response: Value = serde_json::from_str(body)
            .unwrap_or_else(|error| panic!("tools/list: {error}: {raw:?}"));
        response["result"]["tools"]
            .as_array()
            .unwrap_or_else(|| panic!("tools/list failed: {response:#}"))
            .iter()
            .map(|tool| tool["name"].as_str().unwrap().to_string())
            .collect()
    }
}

impl Drop for AgentMcpListener {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// The real Claude CLI as the daemon runs a worker: one persistent
/// stream-json child whose later turns are written to the same stdin, with
/// the run's HTTP `quorum` MCP server and an env-expanded bearer.
struct PersistentClaude {
    child: Child,
    stdin: std::process::ChildStdin,
    events: mpsc::Receiver<Value>,
}

impl PersistentClaude {
    fn spawn(worktree: &Path, config_dir: &Path, api: &FakeMessagesApi, mcp_url: &str) -> Self {
        let config = json!({"mcpServers": {"quorum": {
            "type": "http",
            "url": mcp_url,
            "headers": {"Authorization": "Bearer ${QUORUM_RUN_ID}"},
        }}});
        let mut child = Command::new("claude")
            .args([
                "-p",
                "--input-format",
                "stream-json",
                "--output-format",
                "stream-json",
                "--verbose",
                "--model",
                "claude-opus-4-6",
                "--effort",
                "high",
                "--mcp-config",
                &config.to_string(),
                "--strict-mcp-config",
                "--add-dir",
            ])
            .arg(worktree)
            .args([
                "--permission-mode",
                "dontAsk",
                "--allowedTools",
                "mcp__quorum__*",
            ])
            .current_dir(worktree)
            // Nothing inherited: a parent Claude session's environment would
            // otherwise reshape this child's tool surface.
            .env_clear()
            .env("PATH", std::env::var("PATH").unwrap_or_default())
            .env("HOME", std::env::var("HOME").unwrap_or_default())
            .env("QUORUM_RUN_ID", "worker-cap")
            .env("CLAUDE_CONFIG_DIR", config_dir)
            .env("ANTHROPIC_BASE_URL", &api.base_url)
            .env("ANTHROPIC_API_KEY", "quorum-test-fake-key")
            .env("ANTHROPIC_AUTH_TOKEN", "")
            .env("CLAUDE_CODE_OAUTH_TOKEN", "")
            .env("ENABLE_TOOL_SEARCH", "false")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        let stdin = child.stdin.take().unwrap();
        let stdout = child.stdout.take().unwrap();
        let (sender, events) = mpsc::channel();
        std::thread::spawn(move || {
            for line in BufReader::new(stdout).lines().map_while(Result::ok) {
                if let Ok(event) = serde_json::from_str::<Value>(&line) {
                    if sender.send(event).is_err() {
                        break;
                    }
                }
            }
        });
        Self {
            child,
            stdin,
            events,
        }
    }

    /// Feed one user turn and wait for that turn's `result` event.
    fn turn(&mut self, prompt: &str) {
        let line = json!({"type":"user","message":{"role":"user","content":prompt}});
        writeln!(self.stdin, "{line}").unwrap();
        self.stdin.flush().unwrap();
        let deadline = std::time::Instant::now() + Duration::from_secs(120);
        loop {
            let left = deadline.saturating_duration_since(std::time::Instant::now());
            let event = self
                .events
                .recv_timeout(left)
                .unwrap_or_else(|error| panic!("claude turn did not finish: {error}"));
            if event["type"] == "result" {
                return;
            }
        }
    }
}

impl Drop for PersistentClaude {
    fn drop(&mut self) {
        unsafe { libc::kill(self.child.id() as libc::pid_t, libc::SIGKILL) };
        let _ = self.child.wait();
    }
}

/// Provider-boundary evidence for pre-review CI rework (task #527). The real
/// Claude CLI holds one persistent worker session over the HTTP agent MCP,
/// exactly as `quorum serve` runs it: it lists tools while the run is an
/// initial worker, then the task gains its PR and enters rework and the next
/// turn is fed to the same process. Claude never re-lists (stateless HTTP
/// carries no `tools/list_changed`), so the rework turn can only use what
/// the first listing offered. With the union worker inventory it calls
/// `pull_request_read method=get_check_runs`: refused with a clear reason
/// while initial, executed by the daemon once in rework.
#[test]
fn real_claude_worker_continued_into_rework_reads_check_runs_over_http_agent_mcp() {
    if !claude_available() {
        eprintln!("skipped: no claude binary on PATH");
        return;
    }
    let home = tempfile::tempdir().unwrap();
    let repo = tempfile::tempdir().unwrap();
    let worktrees = tempfile::tempdir().unwrap();
    let scratch = tempfile::tempdir().unwrap();
    let bin = scratch.path().join("bin");
    let claude_config = scratch.path().join("claude-config");
    let worktree = scratch.path().join("worktree");
    for dir in [&bin, &claude_config, &worktree] {
        std::fs::create_dir(dir).unwrap();
    }
    init_git_repo(repo.path());
    init_home(home.path());
    install_check_runs_gh(&bin);

    // No open task exists, so the daemon launches nothing: it serves the
    // endpoint and executes the agent's GitHub reads through the fake `gh`.
    let mut command = serve_command(
        home.path(),
        repo.path(),
        worktrees.path(),
        Path::new("false"),
    );
    command.env(
        "PATH",
        format!(
            "{}:{}",
            bin.display(),
            std::env::var("PATH").unwrap_or_default()
        ),
    );
    let serve = Serve::spawn(command);
    let db = db_path(home.path());
    let endpoint = endpoint_path(&db);
    // Startup recovery reaps a `working` task no daemon slot owns, so the
    // run is installed only once the daemon reports it is serving.
    let mut seen = Vec::new();
    common::wait_until("the daemon serving", Duration::from_secs(30), || {
        seen.extend(serve.stderr());
        if seen.iter().any(|line| line.contains("serving (cap=1)")) {
            common::WaitState::Ready(())
        } else {
            common::WaitState::Pending(format!("stderr: {seen:?}"))
        }
    });
    install_initial_worker(&db);
    let listener = AgentMcpListener::start(&endpoint);
    // The listener serves the initial worker the union worker inventory.
    let listed = listener.tool_names("worker-cap");
    assert!(
        listed.iter().any(|tool| tool == "pull_request_read"),
        "{listed:?}; stderr: {:?}",
        serve.stderr()
    );

    // Each prompt carrying ASK gets exactly one tool call, made while the
    // tool is offered; calls are numbered in order, and a turn ends once its
    // call has been answered. Other prompts just end the turn.
    const READ: &str = "mcp__quorum__pull_request_read";
    const ASK: &str = "Read the CI checks on your pull request.";
    let api = FakeMessagesApi::bind_with(Arc::new(|tools: &[String], messages: &[Value]| {
        let texts = |message: &Value| -> String {
            match &message["content"] {
                Value::String(text) => text.clone(),
                Value::Array(blocks) => blocks
                    .iter()
                    .filter(|block| block["type"] == "text")
                    .filter_map(|block| block["text"].as_str())
                    .collect(),
                _ => String::new(),
            }
        };
        let asks = messages
            .iter()
            .filter(|message| message["role"] == "user" && texts(message).contains(ASK))
            .count();
        let calls = messages
            .iter()
            .filter(|message| message["role"] == "assistant")
            .filter_map(|message| message["content"].as_array())
            .flatten()
            .filter(|block| block["type"] == "tool_use")
            .count();
        (calls < asks && tools.iter().any(|tool| tool == READ)).then(|| {
            (
                format!("toolu_quorum_{calls}"),
                READ,
                json!({"method":"get_check_runs","owner":"test","repo":"repo","pullNumber":77}),
            )
        })
    }));
    let mut claude = PersistentClaude::spawn(&worktree, &claude_config, &api, &listener.url);

    // Claude fetches MCP tools asynchronously after `init`; a first turn
    // can race that fetch. Warm the session up until the model is offered
    // the quorum tools.
    for _ in 0..10 {
        if api
            .offered_tools
            .lock()
            .unwrap()
            .iter()
            .any(|tools| tools.iter().any(|tool| tool.starts_with("mcp__quorum__")))
        {
            break;
        }
        claude.turn("Hello.");
        std::thread::sleep(Duration::from_millis(500));
    }
    claude.turn(ASK);
    let initial_offers = api.offered_tools.lock().unwrap().clone();
    assert!(
        initial_offers
            .iter()
            .any(|tools| tools.iter().any(|tool| tool == READ)),
        "initial worker was not offered {READ}: {initial_offers:?}; stderr: {:?}",
        serve.stderr()
    );
    let early = api
        .tool_result("toolu_quorum_0")
        .unwrap_or_else(|| panic!("no initial-phase call: {:?}", api.offered_tools.lock()));
    let early_text = early.to_string();
    assert!(
        early_text.contains("forbidden_operation")
            && early_text.contains("only in rework, once its pull request exists"),
        "{early:#}"
    );

    // The daemon publishes PR 77 and pre-review CI fails: the task enters
    // rework and the rework turn is fed to the same live Claude process.
    quorum_core::db::open(&db)
        .unwrap()
        .execute(
            r#"UPDATE tasks SET status='rework', refs='{"pr":77}', updated_at=1002 WHERE id=200"#,
            [],
        )
        .unwrap();
    claude.turn(&format!("Pre-review CI failed. {ASK}"));
    let offered = api.offered_tools.lock().unwrap().clone();
    let rework_offer = offered
        .iter()
        .rev()
        .find(|tools| tools.iter().any(|tool| tool.starts_with("mcp__quorum__")))
        .unwrap_or_else(|| panic!("no quorum tools offered: {offered:?}"));
    assert!(rework_offer.iter().any(|tool| tool == READ), "{offered:?}");
    let checks = api
        .tool_result("toolu_quorum_1")
        .unwrap_or_else(|| panic!("no rework-phase call: {offered:?}"));
    let checks_text = checks.to_string();
    assert_ne!(checks["is_error"], true, "{checks:#}");
    for expected in ["get_check_runs", "preflight", "succeeded"] {
        assert!(checks_text.contains(expected), "{expected}: {checks:#}");
    }
    let executed: i64 = quorum_core::db::open(&db)
        .unwrap()
        .query_row(
            "SELECT COUNT(*) FROM github_agent_operations WHERE task_id=200",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(executed, 1, "only the rework-phase read was queued");
    drop(claude);
    drop(listener);
    assert_no_stdio_agent_mcp(&serve);
}

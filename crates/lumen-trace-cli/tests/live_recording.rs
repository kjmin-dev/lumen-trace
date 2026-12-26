//! Milestone 2 acceptance: an agent whose only changes are its SDK base URLs and the command that
//! launches its MCP server is recorded into one run by `lumen-trace proxy` and `lumen-trace mcp`,
//! running as separate processes against one archive.
//!
//! The LLM provider is a local HTTP server that streams like `OpenAI` and Anthropic do; the MCP server
//! is `lumen-trace-fixture-mcp`. Run with `cargo test --features test-fixtures`.

use std::collections::HashMap;
use std::fmt::Write as _;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::Path;
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use lumen_trace_format::{StepKind, TraceArchive};
use serde_json::{Value, json};

const API_KEY: &str = "sk-test-lumen-never-recorded-7f3a";
const RUN_ID: &str = "run-e2e";

// ---------------------------------------------------------------------------------------------------
// A fake LLM provider

fn sse(events: &[(Option<&str>, Value)]) -> Vec<Vec<u8>> {
    events
        .iter()
        .map(|(name, data)| {
            let mut event = String::new();
            if let Some(name) = name {
                let _ = writeln!(event, "event: {name}");
            }
            let _ = write!(event, "data: {data}\n\n");
            event.into_bytes()
        })
        .collect()
}

fn openai_stream() -> Vec<Vec<u8>> {
    let chunk = |delta: Value| json!({"id": "c1", "object": "chat.completion.chunk", "choices": [{"index": 0, "delta": delta}]});
    let mut events = vec![(None, chunk(json!({"role": "assistant", "content": ""})))];
    for token in ["Hel", "lo", " wor", "ld"] {
        events.push((None, chunk(json!({"content": token}))));
    }
    events.push((
        None,
        json!({"choices": [{"index": 0, "delta": {}, "finish_reason": "stop"}]}),
    ));
    events.push((
        None,
        json!({"choices": [], "usage": {"prompt_tokens": 31, "completion_tokens": 4}}),
    ));
    let mut writes = sse(&events);
    writes.push(b"data: [DONE]\n\n".to_vec());
    writes
}

fn anthropic_stream() -> Vec<Vec<u8>> {
    let mut events = vec![(
        Some("message_start"),
        json!({"type": "message_start", "message": {"id": "msg_1", "content": [], "usage": {"input_tokens": 40, "output_tokens": 1}}}),
    )];
    for token in ["Re", "ady"] {
        events.push((
            Some("content_block_delta"),
            json!({"type": "content_block_delta", "index": 0, "delta": {"type": "text_delta", "text": token}}),
        ));
    }
    events.push((
        Some("message_delta"),
        json!({"type": "message_delta", "delta": {"stop_reason": "end_turn"}, "usage": {"output_tokens": 2}}),
    ));
    events.push((Some("message_stop"), json!({"type": "message_stop"})));
    sse(&events)
}

fn chat_completion() -> Value {
    json!({
        "id": "c2",
        "object": "chat.completion",
        "choices": [{"index": 0, "message": {"role": "assistant", "content": "Patched."}, "finish_reason": "stop"}],
        "usage": {"prompt_tokens": 50, "completion_tokens": 7, "total_tokens": 57},
    })
}

struct FakeProvider {
    addr: SocketAddr,
    /// The credential header of every request it served.
    credentials: Arc<Mutex<Vec<String>>>,
}

fn start_fake_provider() -> FakeProvider {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind provider");
    let addr = listener.local_addr().expect("addr");
    let credentials = Arc::new(Mutex::new(Vec::new()));
    let seen = Arc::clone(&credentials);
    thread::spawn(move || {
        for stream in listener.incoming() {
            let seen = Arc::clone(&seen);
            thread::spawn(move || serve_provider_request(stream.expect("accept"), &seen));
        }
    });
    FakeProvider { addr, credentials }
}

fn serve_provider_request(mut stream: TcpStream, credentials: &Mutex<Vec<String>>) {
    let mut reader = BufReader::new(stream.try_clone().expect("clone"));
    let mut request_line = String::new();
    reader.read_line(&mut request_line).expect("request line");
    let mut headers = HashMap::new();
    loop {
        let mut line = String::new();
        reader.read_line(&mut line).expect("header");
        if line == "\r\n" {
            break;
        }
        let (name, value) = line.split_once(':').expect("header line");
        headers.insert(name.trim().to_ascii_lowercase(), value.trim().to_owned());
    }
    let length: usize = headers
        .get("content-length")
        .map_or(0, |v| v.parse().expect("length"));
    let mut body = vec![0; length];
    reader.read_exact(&mut body).expect("body");
    for name in ["authorization", "x-api-key"] {
        if let Some(value) = headers.get(name) {
            credentials.lock().expect("lock").push(value.clone());
        }
    }
    assert!(
        !headers.contains_key("accept-encoding"),
        "the proxy asks for uncompressed bodies"
    );
    let path = request_line.split(' ').nth(1).expect("path");
    let body: Value = serde_json::from_slice(&body).expect("JSON request");
    let stream_events = match path {
        "/v1/chat/completions" if body["stream"] == true => Some(openai_stream()),
        "/v1/messages" => Some(anthropic_stream()),
        _ => None,
    };
    if let Some(events) = stream_events {
        stream
            .write_all(b"HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ncache-control: no-cache\r\nconnection: close\r\n\r\n")
            .expect("head");
        for event in events {
            stream.write_all(&event).expect("event");
            stream.flush().expect("flush");
            thread::sleep(Duration::from_millis(3));
        }
    } else {
        let payload = chat_completion().to_string();
        write!(
            stream,
            "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{payload}",
            payload.len()
        )
        .expect("response");
    }
}

// ---------------------------------------------------------------------------------------------------
// The two recorders, as processes

fn lumen_trace() -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_lumen-trace"));
    for var in [
        "LUMEN_TRACE_ARCHIVE",
        "LUMEN_TRACE_RUN_ID",
        "LUMEN_TRACE_AGENT",
    ] {
        command.env_remove(var);
    }
    command
}

struct ProxyProcess {
    child: Child,
    base: String,
    stderr: Arc<Mutex<Vec<String>>>,
}

fn start_proxy(archive: &Path, routes: &[String]) -> ProxyProcess {
    let mut command = lumen_trace();
    command.args(["proxy", "--archive"]).arg(archive).args([
        "--listen",
        "127.0.0.1:0",
        "--run-id",
        RUN_ID,
        "--agent",
        "e2e-agent",
    ]);
    for route in routes {
        command.args(["--route", route]);
    }
    let mut child = command.stderr(Stdio::piped()).spawn().expect("spawn proxy");
    let mut stderr = BufReader::new(child.stderr.take().expect("stderr"));
    let mut first = String::new();
    stderr.read_line(&mut first).expect("banner");
    let base = first
        .trim()
        .strip_prefix("lumen-trace proxy listening on ")
        .unwrap_or_else(|| panic!("unexpected banner: {first}"))
        .to_owned();
    let lines = Arc::new(Mutex::new(vec![first]));
    let sink = Arc::clone(&lines);
    thread::spawn(move || {
        for line in stderr.lines() {
            sink.lock().expect("lock").push(line.expect("stderr line"));
        }
    });
    ProxyProcess {
        child,
        base,
        stderr: lines,
    }
}

struct McpClient {
    child: Child,
    stdin: Option<ChildStdin>,
    stdout: BufReader<ChildStdout>,
    /// Every server notification seen so far.
    notifications: Vec<Value>,
}

impl McpClient {
    fn start(archive: &Path) -> Self {
        let mut child = lumen_trace()
            .args(["mcp", "--archive"])
            .arg(archive)
            .args(["--run-id", RUN_ID, "--agent", "e2e-agent", "--"])
            .arg(env!("CARGO_BIN_EXE_lumen-trace-fixture-mcp"))
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn mcp relay");
        let stdin = child.stdin.take();
        let stdout = BufReader::new(child.stdout.take().expect("stdout"));
        Self {
            child,
            stdin,
            stdout,
            notifications: Vec::new(),
        }
    }

    fn send(&mut self, message: &Value) {
        let stdin = self.stdin.as_mut().expect("open");
        writeln!(stdin, "{message}").expect("write");
        stdin.flush().expect("flush");
    }

    /// Reads messages until a response arrives and returns it; notifications are kept aside.
    fn next_response(&mut self) -> Value {
        loop {
            let mut line = String::new();
            assert!(
                self.stdout.read_line(&mut line).expect("read") > 0,
                "server closed"
            );
            let message: Value = serde_json::from_str(&line).expect("only JSON-RPC on stdout");
            if message.get("id").is_some() {
                return message;
            }
            self.notifications.push(message);
        }
    }

    fn call(&mut self, id: u64, method: &str, params: &Value) -> Value {
        self.send(&json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params}));
        let response = self.next_response();
        assert_eq!(response["id"], id);
        response
    }
}

/// Waits until the run has `count` steps: each recorder commits on its own writer thread just after
/// relaying a call, and the agent below waits for each step so their order across processes is fixed.
fn wait_for_steps(archive: &Path, count: i64) {
    let deadline = Instant::now() + Duration::from_secs(15);
    let conn = rusqlite::Connection::open(archive).expect("open archive");
    conn.busy_timeout(Duration::from_secs(5)).expect("timeout");
    loop {
        let recorded: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM steps WHERE run_id = ?1",
                [RUN_ID],
                |r| r.get(0),
            )
            .unwrap_or(0);
        if recorded >= count {
            assert_eq!(recorded, count, "more steps than calls");
            return;
        }
        assert!(
            Instant::now() < deadline,
            "only {recorded} of {count} steps recorded"
        );
        thread::sleep(Duration::from_millis(10));
    }
}

fn wait_with_timeout(child: &mut Child, what: &str) -> std::process::ExitStatus {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        if let Some(status) = child.try_wait().expect("try_wait") {
            return status;
        }
        assert!(Instant::now() < deadline, "{what} did not exit");
        thread::sleep(Duration::from_millis(20));
    }
}

#[test]
fn an_unmodified_agent_session_is_recorded_into_one_run() {
    let dir = tempfile::tempdir().expect("tempdir");
    let archive = dir.path().join("session.trace");
    let provider = start_fake_provider();
    // A port nothing listens on: the proxy must answer 502 and still record the attempt.
    let dead_port = TcpListener::bind("127.0.0.1:0")
        .expect("bind")
        .local_addr()
        .expect("addr")
        .port();
    let mut proxy = start_proxy(
        &archive,
        &[
            format!("openai=http://{}", provider.addr),
            format!("anthropic=http://{}", provider.addr),
            format!("dead=http://127.0.0.1:{dead_port}"),
        ],
    );
    let mut mcp = McpClient::start(&archive);
    let http = reqwest::blocking::Client::builder()
        .no_proxy()
        .build()
        .expect("client");
    let openai_base = format!("{}/openai/v1", proxy.base);
    let anthropic_base = format!("{}/anthropic", proxy.base);

    // MCP handshake.
    let init = mcp.call(
        1,
        "initialize",
        &json!({"protocolVersion": "2025-06-18", "capabilities": {}, "clientInfo": {"name": "e2e", "version": "1"}}),
    );
    assert_eq!(init["result"]["serverInfo"]["name"], "fixture-fs");
    mcp.send(&json!({"jsonrpc": "2.0", "method": "notifications/initialized"}));
    wait_for_steps(&archive, 1);
    let tools = mcp.call(2, "tools/list", &json!({}));
    assert_eq!(tools["result"]["tools"][0]["name"], "read_file");
    wait_for_steps(&archive, 2);

    // Turn 1: a streamed OpenAI completion passes through byte for byte.
    let streamed = http
        .post(format!("{openai_base}/chat/completions"))
        .bearer_auth(API_KEY)
        .json(&json!({"model": "gpt-test", "stream": true, "stream_options": {"include_usage": true}, "messages": [{"role": "user", "content": "Fix the bug"}]}))
        .send()
        .expect("stream request");
    assert_eq!(streamed.status(), 200);
    assert_eq!(
        streamed.headers()["content-type"],
        "text/event-stream",
        "upstream headers are forwarded"
    );
    assert_eq!(
        streamed.bytes().expect("stream body").to_vec(),
        openai_stream().concat()
    );
    wait_for_steps(&archive, 3);

    // Two concurrent tool calls; the server answers the second first.
    mcp.send(&json!({"jsonrpc": "2.0", "id": 3, "method": "tools/call", "params": {"name": "read_file", "arguments": {"path": "src/lib.rs", "delay_ms": 150}, "_meta": {"progressToken": 3}}}));
    // Start times have millisecond resolution; calls started in the same one keep completion order.
    thread::sleep(Duration::from_millis(5));
    mcp.send(&json!({"jsonrpc": "2.0", "id": 4, "method": "tools/call", "params": {"name": "read_file", "arguments": {"path": "README.md", "delay_ms": 0}}}));
    let first = mcp.next_response();
    let second = mcp.next_response();
    assert_eq!(
        (first["id"].clone(), second["id"].clone()),
        (json!(4), json!(3))
    );
    assert_eq!(
        second["result"]["content"][0]["text"],
        "contents of src/lib.rs"
    );
    assert_eq!(
        mcp.notifications.len(),
        2,
        "server notifications reach the client"
    );
    wait_for_steps(&archive, 5);

    // Turn 2: a plain JSON completion.
    let completion: Value = http
        .post(format!("{openai_base}/chat/completions"))
        .bearer_auth(API_KEY)
        .json(&json!({"model": "gpt-test", "messages": [{"role": "user", "content": "Summarize"}]}))
        .send()
        .expect("completion")
        .json()
        .expect("json");
    assert_eq!(completion, chat_completion());
    wait_for_steps(&archive, 6);

    // Turn 3: an Anthropic stream.
    let streamed = http
        .post(format!("{anthropic_base}/v1/messages"))
        .header("x-api-key", API_KEY)
        .header("anthropic-version", "2023-06-01")
        .json(&json!({"model": "claude-test", "max_tokens": 64, "stream": true, "messages": [{"role": "user", "content": "Ready?"}]}))
        .send()
        .expect("anthropic request");
    assert_eq!(
        streamed.bytes().expect("body").to_vec(),
        anthropic_stream().concat()
    );
    wait_for_steps(&archive, 7);

    // An unreachable upstream: the client gets a 502 in the SDKs' error shape, and the attempt is kept.
    let failed = http
        .post(format!("{}/dead/v1/chat/completions", proxy.base))
        .json(&json!({"model": "gpt-test", "messages": []}))
        .send()
        .expect("502");
    assert_eq!(failed.status(), 502);
    let failure: Value = failed.json().expect("error body");
    assert!(
        failure["error"]["message"]
            .as_str()
            .expect("message")
            .contains("upstream `dead` failed"),
        "{failure}"
    );
    wait_for_steps(&archive, 8);

    // Requests outside every route are refused and not recorded.
    let unrouted = http
        .post(format!("{}/nowhere/v1/x", proxy.base))
        .json(&json!({}))
        .send()
        .expect("404");
    assert_eq!(unrouted.status(), 404);

    // The client closes stdin; the relay exits with the server's status. SIGTERM stops the proxy cleanly.
    drop(mcp.stdin.take());
    assert!(wait_with_timeout(&mut mcp.child, "mcp relay").success());
    #[cfg(unix)]
    {
        let status = Command::new("kill")
            .args(["-TERM", &proxy.child.id().to_string()])
            .status()
            .expect("kill");
        assert!(status.success());
        assert!(wait_with_timeout(&mut proxy.child, "proxy").success());
        let log = proxy.stderr.lock().expect("lock").join("\n");
        assert!(
            log.contains("proxy: recorded #2 POST /v1/chat/completions (gpt-test)"),
            "{log}"
        );
        assert!(log.contains("4 steps recorded"), "{log}");
    }
    #[cfg(not(unix))]
    proxy.child.kill().expect("kill proxy");

    assert_eq!(
        provider.credentials.lock().expect("lock").as_slice(),
        [
            format!("Bearer {API_KEY}"),
            format!("Bearer {API_KEY}"),
            API_KEY.to_owned()
        ],
        "credentials reach the provider"
    );

    let store = TraceArchive::open(&archive).expect("open");
    let summaries = store.summarize_runs().expect("runs");
    assert_eq!(summaries.len(), 1);
    assert_eq!(summaries[0].metadata.run_id, RUN_ID);
    assert_eq!(summaries[0].metadata.agent_name, "e2e-agent");
    assert_eq!(summaries[0].total_input_tokens, 31 + 50 + 40);
    assert_eq!(summaries[0].total_output_tokens, 4 + 7 + 2);

    let exported = store.export_runs().expect("export");
    let steps = &exported[0].steps;
    let shape: Vec<(u32, StepKind, &str, &str)> = steps
        .iter()
        .map(|s| {
            (
                s.step_index,
                s.kind,
                s.name.as_str(),
                s.model_or_server.as_str(),
            )
        })
        .collect();
    assert_eq!(
        shape,
        [
            (0, StepKind::McpRequest, "initialize", "mcp://fixture-fs"),
            (1, StepKind::McpRequest, "tools/list", "mcp://fixture-fs"),
            (
                2,
                StepKind::LlmCompletion,
                "POST /v1/chat/completions",
                "gpt-test"
            ),
            (
                3,
                StepKind::McpToolCall,
                "tools/call:read_file",
                "mcp://fixture-fs"
            ),
            (
                4,
                StepKind::McpToolCall,
                "tools/call:read_file",
                "mcp://fixture-fs"
            ),
            (
                5,
                StepKind::LlmCompletion,
                "POST /v1/chat/completions",
                "gpt-test"
            ),
            (
                6,
                StepKind::LlmCompletion,
                "POST /v1/messages",
                "claude-test"
            ),
            (
                7,
                StepKind::LlmCompletion,
                "POST /v1/chat/completions",
                "gpt-test"
            ),
        ]
    );

    let stream = &steps[2];
    assert_eq!(stream.response["status"], 200);
    assert_eq!(stream.response["route"], "openai");
    assert_eq!(stream.response["text"], "Hello world");
    assert_eq!(
        stream.response["events"].as_array().expect("events").len(),
        8
    );
    assert_eq!(stream.response["events"][7]["data"], "[DONE]");
    assert_eq!((stream.input_tokens, stream.output_tokens), (31, 4));
    let ttft = stream.ttft_ms.expect("ttft");
    assert!(
        ttft <= stream.duration_ms && stream.duration_ms >= 15,
        "{ttft} / {}",
        stream.duration_ms
    );

    // Tool calls are written as they complete and renumbered in start order when the recorders stop;
    // neither JSON-RPC ids nor `_meta` are recorded.
    assert_eq!(
        steps[3].request,
        json!({"method": "tools/call", "params": {"name": "read_file", "arguments": {"path": "src/lib.rs", "delay_ms": 150}}})
    );
    assert!(steps[3].duration_ms >= 150, "{}", steps[3].duration_ms);
    assert_eq!(
        steps[3].response["result"]["content"][0]["text"],
        "contents of src/lib.rs"
    );
    assert_eq!(
        steps[4].request["params"],
        json!({"name": "read_file", "arguments": {"path": "README.md", "delay_ms": 0}})
    );
    assert!(steps[3].started_at_ms <= steps[4].started_at_ms);

    assert_eq!(steps[5].response["body"], chat_completion());
    assert_eq!(steps[5].ttft_ms, None);
    assert_eq!(steps[6].response["text"], "Ready");
    assert_eq!(steps[6].response["events"][0]["event"], "message_start");
    assert_eq!((steps[6].input_tokens, steps[6].output_tokens), (40, 2));
    assert_eq!(steps[7].response["status"], 502);
    assert!(steps[7].response["upstream_error"].is_string());

    // Nothing the client authenticated with is in the archive.
    let everything = serde_json::to_string(&exported).expect("serialize");
    assert!(!everything.contains(API_KEY));
    store.verify_integrity().expect("verify");
}

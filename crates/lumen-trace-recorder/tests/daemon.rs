//! The `lumen-trace serve` daemon in-process: who may use it, the call a fork makes, what it writes, and
//! that a fork which fails or is abandoned writes nothing.

use std::fmt::Write as _;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::PathBuf;
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

use lumen_trace_format::{RunMetadata, SpanLink, StepInput, StepKind, TraceArchive};
use lumen_trace_recorder::daemon::{self, Asset, DaemonConfig, LiveRoute};
use lumen_trace_recorder::proxy::Route;
use serde_json::{Value, json};

const TOKEN: &str = "test-token";
const KEY: &str = "sk-daemon-never-recorded-91be";
const CHAT: &str = "POST /v1/chat/completions";

/// Reads one HTTP message: its first line, lowercase headers and body.
fn read_message(reader: &mut impl BufRead) -> (String, Vec<(String, String)>, Vec<u8>) {
    let mut first = String::new();
    reader.read_line(&mut first).expect("first line");
    let mut headers = Vec::new();
    loop {
        let mut line = String::new();
        reader.read_line(&mut line).expect("header");
        let Some((name, value)) = line.trim_end().split_once(':') else {
            break;
        };
        headers.push((name.to_ascii_lowercase(), value.trim().to_owned()));
    }
    let length = headers
        .iter()
        .find(|(name, _)| name == "content-length")
        .map_or(0, |(_, value)| value.parse().expect("length"));
    let mut body = vec![0; length];
    reader.read_exact(&mut body).expect("body");
    (first.trim_end().to_owned(), headers, body)
}

struct ProviderCall {
    line: String,
    headers: Vec<(String, String)>,
    body: Value,
}

impl ProviderCall {
    fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(n, _)| n == name)
            .map(|(_, value)| value.as_str())
    }
}

/// A provider that answers every call with the raw response `answer`, then closes the connection.
fn provider(answer: Vec<u8>) -> (SocketAddr, mpsc::Receiver<ProviderCall>) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let addr = listener.local_addr().expect("addr");
    let (sender, calls) = mpsc::channel();
    thread::spawn(move || {
        for stream in listener.incoming() {
            let mut stream = stream.expect("accept");
            let mut reader = BufReader::new(stream.try_clone().expect("clone"));
            let (line, headers, body) = read_message(&mut reader);
            let _ = sender.send(ProviderCall {
                line,
                headers,
                body: serde_json::from_slice(&body).expect("JSON request"),
            });
            stream.write_all(&answer).expect("answer");
        }
    });
    (addr, calls)
}

fn json_answer(status: &str, body: &Value) -> Vec<u8> {
    let body = body.to_string();
    format!(
        "HTTP/1.1 {status}\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
        body.len()
    )
    .into_bytes()
}

fn step(index: u32, kind: StepKind, name: &str, target: &str, request: Value) -> StepInput {
    StepInput {
        step_index: index,
        kind,
        name: name.to_owned(),
        model_or_server: target.to_owned(),
        started_at_ms: 1_000 + i64::from(index) * 100,
        duration_ms: 50,
        ttft_ms: None,
        input_tokens: 100,
        output_tokens: 10,
        cost_microdollars: 500,
        replayed_from_cassette: false,
        request_json: request,
        response_json: json!({"status": 200, "body": {"index": index}}),
        span: SpanLink::default(),
    }
}

/// A recorded run: a model call, the tool call it made, and a second model call.
fn recorded_steps() -> [StepInput; 3] {
    [
        step(
            0,
            StepKind::LlmCompletion,
            CHAT,
            "gpt-5.4-mini",
            json!({"model": "gpt-5.4-mini", "messages": [{"role": "user", "content": "one"}]}),
        ),
        step(
            1,
            StepKind::McpToolCall,
            "tools/call:read",
            "mcp://fs",
            json!({"method": "tools/call", "params": {"name": "read"}}),
        ),
        step(
            2,
            StepKind::LlmCompletion,
            CHAT,
            "gpt-5.4-mini",
            json!({"model": "gpt-5.4-mini", "messages": [{"role": "system", "content": "Be brief."}]}),
        ),
    ]
}

const CONSOLE: &[Asset] = &[
    Asset {
        path: "assets/app.js",
        content_type: "text/javascript",
        bytes: b"console.log(1)",
    },
    Asset {
        path: "index.html",
        content_type: "text/html",
        bytes: b"<!doctype html>",
    },
];

struct Daemon {
    addr: SocketAddr,
    path: PathBuf,
    /// Cassette keys of the recorded steps.
    keys: Vec<String>,
    shutdown: Option<tokio::sync::oneshot::Sender<()>>,
    runtime: tokio::runtime::Runtime,
    dir: tempfile::TempDir,
}

impl Daemon {
    /// Serves an archive holding [`recorded_steps`] as run `run`, with one route per `NAME=URL`.
    fn start(routes: &[String]) -> Self {
        Self::start_with(routes, &[])
    }

    fn start_with(routes: &[String], console: &'static [Asset]) -> Self {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("session.trace");
        let mut archive = TraceArchive::open(&path).expect("archive");
        archive
            .create_run(&RunMetadata {
                run_id: "run".to_owned(),
                agent_name: "agent".to_owned(),
                created_at_ms: 1_000,
                parent_run_id: None,
                fork_step_index: None,
            })
            .expect("run");
        let keys = recorded_steps()
            .iter()
            .map(|step| archive.append_step("run", step).expect("step").cassette_key)
            .collect();
        let routes = routes
            .iter()
            .map(|spec| {
                LiveRoute::new(Route::parse(spec).expect("route"), None, |name| {
                    (name == "OPENAI_API_KEY").then(|| KEY.to_owned())
                })
                .expect("live route")
            })
            .collect();
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .expect("runtime");
        let listener = runtime
            .block_on(tokio::net::TcpListener::bind("127.0.0.1:0"))
            .expect("bind");
        let addr = listener.local_addr().expect("addr");
        let (shutdown, stop) = tokio::sync::oneshot::channel::<()>();
        let config = DaemonConfig {
            console,
            ..DaemonConfig::new("session.trace".to_owned(), routes, TOKEN.to_owned())
        };
        runtime.spawn(daemon::serve(listener, archive, config, async {
            let _ = stop.await;
        }));
        Self {
            addr,
            path,
            keys,
            shutdown: Some(shutdown),
            runtime,
            dir,
        }
    }

    fn send(&self, method: &str, path: &str, token: Option<&str>, body: &str) -> TcpStream {
        let mut stream = TcpStream::connect(self.addr).expect("connect");
        let mut head = format!(
            "{method} {path} HTTP/1.1\r\nhost: daemon\r\norigin: http://localhost:5173\r\nconnection: close\r\ncontent-length: {}\r\n",
            body.len()
        );
        if let Some(token) = token {
            let _ = write!(head, "authorization: Bearer {token}\r\n");
        }
        write!(stream, "{head}\r\n{body}").expect("request");
        stream
    }

    /// Sends a request and returns the status, headers and JSON body (`null` when empty).
    fn exchange(
        &self,
        method: &str,
        path: &str,
        token: Option<&str>,
        body: &str,
    ) -> (u16, Vec<(String, String)>, Value) {
        let stream = self.send(method, path, token, body);
        let (line, headers, body) = read_message(&mut BufReader::new(stream));
        let status = line
            .split(' ')
            .nth(1)
            .expect("status")
            .parse()
            .expect("number");
        let body = if body.is_empty() {
            Value::Null
        } else {
            serde_json::from_slice(&body).expect("JSON")
        };
        (status, headers, body)
    }

    fn fork_body(&self, index: usize, route: &str, request: &Value) -> String {
        json!({
            "parentRunId": "run",
            "forkStepIndex": index,
            "cassetteKey": self.keys[index],
            "route": route,
            "request": request,
        })
        .to_string()
    }

    fn fork(&self, body: &str) -> (u16, Value) {
        let (status, _, body) = self.exchange("POST", "/api/forks", Some(TOKEN), body);
        (status, body)
    }

    /// A payload of a step the daemon lists, as the console fetches it.
    fn payload(&self, step: &Value, field: &str) -> Value {
        let digest = step[field].as_str().expect("digest");
        let (status, _, payload) =
            self.exchange("GET", &format!("/api/payloads/{digest}"), Some(TOKEN), "");
        assert_eq!(status, 200);
        payload
    }

    fn run_ids(&self) -> Vec<String> {
        TraceArchive::open(&self.path)
            .expect("open")
            .summarize_runs()
            .expect("runs")
            .into_iter()
            .map(|run| run.metadata.run_id)
            .collect()
    }

    /// Stops the daemon and opens its archive.
    fn stop(mut self) -> (TraceArchive, tempfile::TempDir) {
        let _ = self.shutdown.take().expect("running").send(());
        self.runtime.shutdown_timeout(Duration::from_secs(5));
        (TraceArchive::open(&self.path).expect("open"), self.dir)
    }
}

fn header<'h>(headers: &'h [(String, String)], name: &str) -> Option<&'h str> {
    headers
        .iter()
        .find(|(n, _)| n == name)
        .map(|(_, value)| value.as_str())
}

#[test]
fn nothing_is_served_without_the_token() {
    let daemon = Daemon::start(&["openai=http://127.0.0.1:9".to_owned()]);
    let fork = daemon.fork_body(2, "openai", &json!({}));
    for (method, path, body) in [
        ("GET", "/api/status", ""),
        ("GET", "/api/runs", ""),
        ("GET", "/api/payloads/00", ""),
        ("GET", "/", ""),
        ("POST", "/api/forks", fork.as_str()),
    ] {
        for token in [None, Some("test-tokem"), Some("")] {
            let (status, headers, answer) = daemon.exchange(method, path, token, body);
            assert_eq!(status, 401, "{method} {path} {token:?}");
            assert_eq!(answer["error"]["type"], "unauthorized");
            assert_eq!(
                header(&headers, "access-control-allow-origin"),
                Some("*"),
                "the console can read why it was refused"
            );
        }
    }

    // A browser's preflight carries no credentials.
    let (status, headers, _) = daemon.exchange("OPTIONS", "/api/forks", None, "");
    assert_eq!(status, 204);
    assert_eq!(
        header(&headers, "access-control-allow-headers"),
        Some("authorization, content-type")
    );

    let (status, headers, answer) = daemon.exchange("GET", "/api/status", Some(TOKEN), "");
    assert_eq!(status, 200);
    assert_eq!(header(&headers, "cache-control"), Some("no-store"));
    assert_eq!(answer["archive"], "session.trace");
    assert_eq!(
        answer["routes"],
        json!([{
            "name": "openai",
            "upstream": "http://127.0.0.1:9",
            "credential": {"variable": "OPENAI_API_KEY", "available": true, "required": false},
        }])
    );
    assert!(!answer.to_string().contains(KEY));

    let (status, _, list) = daemon.exchange("GET", "/api/runs", Some(TOKEN), "");
    assert_eq!(status, 200);
    assert_eq!(list["format"], "lumen-trace.runs");
    let steps = list["runs"][0]["steps"].as_array().expect("steps");
    assert_eq!(steps.len(), 3);
    assert_eq!(
        steps[2].get("request"),
        None,
        "payloads are asked for apart"
    );
    let payload = format!(
        "/api/payloads/{}",
        steps[2]["requestHash"].as_str().expect("digest")
    );
    let (status, headers, request) = daemon.exchange("GET", &payload, Some(TOKEN), "");
    assert_eq!(status, 200);
    assert_eq!(header(&headers, "content-type"), Some("application/json"));
    assert_eq!(request, recorded_steps()[2].request_json);
    let (status, _, answer) = daemon.exchange("GET", "/api/payloads/00", Some(TOKEN), "");
    assert_eq!(
        (status, &answer["error"]["type"]),
        (404, &json!("not_found"))
    );

    assert_eq!(
        daemon.exchange("GET", "/api/nothing", Some(TOKEN), "").0,
        404
    );
    assert_eq!(daemon.exchange("GET", "/api/forks", Some(TOKEN), "").0, 405);
}

#[test]
fn a_fork_replays_the_prefix_and_runs_the_edited_step_live() {
    let events = [
        json!({"choices": [{"index": 0, "delta": {"role": "assistant", "content": "On "}}]}),
        json!({"choices": [{"index": 0, "delta": {"content": "it"}}]}),
        json!({"choices": [], "usage": {"prompt_tokens": 1_000_000, "completion_tokens": 0}}),
    ];
    let mut answer =
        "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\nconnection: close\r\n\r\n"
            .to_owned();
    for event in &events {
        let _ = write!(answer, "data: {event}\n\n");
    }
    answer.push_str("data: [DONE]\n\n");
    let (upstream, calls) = provider(answer.into_bytes());
    let daemon = Daemon::start(&[format!("openai=http://{upstream}")]);

    let request = json!({
        "model": "gpt-5.4-mini",
        "stream": true,
        "messages": [{"role": "system", "content": "Be thorough."}],
    });
    let (status, answer) = daemon.fork(&daemon.fork_body(2, "openai", &request));
    assert_eq!(status, 201, "{answer}");

    let call = calls.try_recv().expect("the provider was called");
    assert_eq!(call.line, "POST /v1/chat/completions HTTP/1.1");
    assert_eq!(
        call.header("authorization"),
        Some(format!("Bearer {KEY}").as_str())
    );
    assert_eq!(call.header("content-type"), Some("application/json"));
    assert_eq!(call.body, request);
    assert!(
        calls.try_recv().is_err(),
        "only the forked step is run live"
    );

    let run = &answer["run"];
    assert_eq!(run["parentRunId"], "run");
    assert_eq!(run["forkStepIndex"], 2);
    assert_eq!(run["agentName"], "agent");
    let steps = run["steps"].as_array().expect("steps");
    assert_eq!(steps.len(), 3);
    for (copy, recorded) in steps.iter().zip(recorded_steps()).take(2) {
        assert_eq!(copy["replayedFromCassette"], true);
        assert_eq!(copy["costMicrodollars"], 0);
        assert_eq!(daemon.payload(copy, "requestHash"), recorded.request_json);
        assert_eq!(daemon.payload(copy, "responseHash"), recorded.response_json);
        assert_eq!(copy["startedAtMs"], steps[2]["startedAtMs"]);
    }
    let live = &steps[2];
    assert_eq!(live["replayedFromCassette"], false);
    assert_eq!(live["name"], CHAT);
    assert_eq!(daemon.payload(live, "requestHash"), request);
    let response = daemon.payload(live, "responseHash");
    assert_eq!(response["status"], 200);
    assert_eq!(response["route"], "openai");
    assert_eq!(response["text"], "On it");
    assert_eq!(live["inputTokens"], 1_000_000);
    assert!(live["ttftMs"].is_number());
    assert!(
        live["costMicrodollars"].as_u64().expect("cost") > 0,
        "priced at list price: {live}"
    );

    let (archive, _dir) = daemon.stop();
    let run_id = run["runId"].as_str().expect("id");
    let stored = archive.outline_run(run_id).expect("read").expect("fork");
    assert_eq!(serde_json::to_value(&stored).expect("json"), *run);
    archive.verify_integrity().expect("verify");
    let everything = serde_json::to_string(&archive.export_runs().expect("export")).expect("json");
    assert!(!everything.contains(KEY));
}

#[test]
fn a_provider_error_is_recorded_as_the_forks_answer() {
    let refusal = json!({"error": {"message": "Invalid schema for function 'read'"}});
    let (upstream, _calls) = provider(json_answer("400 Bad Request", &refusal));
    let daemon = Daemon::start(&[format!("openai=http://{upstream}")]);
    let (status, answer) = daemon.fork(&daemon.fork_body(0, "openai", &json!({"model": "m"})));
    assert_eq!(status, 201, "{answer}");
    let steps = answer["run"]["steps"].as_array().expect("steps");
    assert_eq!(steps.len(), 1);
    let response = daemon.payload(&steps[0], "responseHash");
    assert_eq!(response["status"], 400);
    assert_eq!(response["body"], refusal);
    assert_eq!(
        steps[0]["modelOrServer"], "m",
        "an edited model is the step's model"
    );
}

#[test]
fn an_answer_that_breaks_off_is_kept_with_its_error() {
    // Promises more bytes than it sends.
    let answer = b"HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ncontent-length: 9999\r\n\r\ndata: {\"choices\":[{\"delta\":{\"content\":\"half\"}}]}\n\n";
    let (upstream, _calls) = provider(answer.to_vec());
    let daemon = Daemon::start(&[format!("openai=http://{upstream}")]);
    let (status, answer) = daemon.fork(&daemon.fork_body(0, "openai", &json!({"stream": true})));
    assert_eq!(status, 201, "{answer}");
    let response = daemon.payload(&answer["run"]["steps"][0], "responseHash");
    assert_eq!(response["text"], "half");
    assert!(response["upstream_error"].is_string(), "{response}");
}

#[test]
fn a_fork_that_cannot_run_writes_nothing() {
    let dead = TcpListener::bind("127.0.0.1:0")
        .expect("bind")
        .local_addr()
        .expect("addr");
    let daemon = Daemon::start(&[
        format!("openai=http://{dead}"),
        "anthropic=https://api.anthropic.com".to_owned(),
    ]);
    let request = json!({"model": "m"});
    let with = |key: &str, value: Value| {
        let mut body: Value =
            serde_json::from_str(&daemon.fork_body(2, "openai", &request)).expect("json");
        body[key] = value;
        body.to_string()
    };
    for (what, body, status, kind) in [
        ("not JSON", "{".to_owned(), 400, "invalid_request"),
        (
            "unknown field",
            with("apiKey", json!("x")),
            400,
            "invalid_request",
        ),
        (
            "request not an object",
            with("request", json!([])),
            400,
            "invalid_request",
        ),
        (
            "unknown route",
            with("route", json!("nowhere")),
            400,
            "invalid_request",
        ),
        (
            "unknown run",
            with("parentRunId", json!("other")),
            404,
            "not_found",
        ),
        (
            "unknown step",
            with("forkStepIndex", json!(3)),
            404,
            "not_found",
        ),
        (
            "renumbered step",
            with("forkStepIndex", json!(0)),
            409,
            "fork_point_changed",
        ),
        (
            "tool step",
            daemon.fork_body(1, "openai", &request),
            422,
            "not_a_live_call",
        ),
        (
            "no API key",
            with("route", json!("anthropic")),
            422,
            "missing_credential",
        ),
        (
            "unreachable",
            with("route", json!("openai")),
            502,
            "upstream_unreachable",
        ),
    ] {
        let (got, answer) = daemon.fork(&body);
        assert_eq!(
            (got, &answer["error"]["type"]),
            (status, &json!(kind)),
            "{what}: {answer}"
        );
        assert!(!answer.to_string().contains(KEY), "{what}");
    }
    assert_eq!(daemon.run_ids(), ["run"]);
}

#[test]
fn abandoning_a_fork_stops_the_provider_and_writes_nothing() {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let upstream = listener.local_addr().expect("addr");
    let (started, streaming) = mpsc::channel();
    let (closed, stopped) = mpsc::channel();
    thread::spawn(move || {
        let (mut stream, _) = listener.accept().expect("accept");
        read_message(&mut BufReader::new(stream.try_clone().expect("clone")));
        stream
            .write_all(
                b"HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\nconnection: close\r\n\r\n",
            )
            .expect("head");
        started.send(()).expect("test waits");
        // Streams until the daemon hangs up, or 20 s if it never does.
        let deadline = Instant::now() + Duration::from_secs(20);
        while Instant::now() < deadline {
            if stream.write_all(b"data: {}\n\n").is_err() {
                closed.send(()).expect("test waits");
                return;
            }
            thread::sleep(Duration::from_millis(10));
        }
    });
    let daemon = Daemon::start(&[format!("openai=http://{upstream}")]);
    let body = daemon.fork_body(2, "openai", &json!({"stream": true}));
    let console = daemon.send("POST", "/api/forks", Some(TOKEN), &body);
    streaming
        .recv_timeout(Duration::from_secs(10))
        .expect("the call started");
    drop(console);
    stopped
        .recv_timeout(Duration::from_secs(10))
        .expect("the provider saw the connection close");
    assert_eq!(daemon.run_ids(), ["run"]);
}

/// The console holds no data, so its files need no token; everything under `/api/` does.
#[test]
fn the_console_is_served_with_a_policy_that_runs_only_its_own_scripts() {
    let daemon = Daemon::start_with(&[], CONSOLE);
    let raw = |request: &str| -> String {
        let mut stream = TcpStream::connect(daemon.addr).expect("connect");
        let request = format!("{request} HTTP/1.1\r\nhost: daemon\r\nconnection: close\r\n\r\n");
        stream.write_all(request.as_bytes()).expect("send");
        let mut answer = String::new();
        stream.read_to_string(&mut answer).expect("answer");
        answer
    };
    let index = raw("GET /?x=1");
    assert!(index.starts_with("HTTP/1.1 200"), "{index}");
    assert!(index.ends_with("<!doctype html>"), "{index}");
    assert!(index.contains("content-security-policy: default-src 'none'; script-src 'self'"));
    assert!(index.contains("x-content-type-options: nosniff"));
    let script = raw("GET /assets/app.js");
    assert!(script.contains("content-type: text/javascript"), "{script}");
    let head = raw("HEAD /");
    assert!(
        head.contains("content-length: 15") && head.ends_with("\r\n\r\n"),
        "{head}"
    );
    for (request, status) in [
        ("GET /api/runs", 401),
        ("GET /assets/../index.html", 401),
        ("GET /missing", 401),
        ("POST /", 401),
    ] {
        let answer = raw(request);
        assert!(
            answer.starts_with(&format!("HTTP/1.1 {status}")),
            "{request}: {answer}"
        );
    }
}

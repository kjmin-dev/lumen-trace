//! The proxy in-process: disconnect propagation, request limits, the recorded step, Streamable HTTP MCP
//! sessions and OTLP span ingestion.

use std::fmt::Write as _;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

use lumen_trace_format::{Redactor, RunMetadata, StepKind, StepOutcome, StoredStep, TraceArchive};
use lumen_trace_recorder::proxy::{self, ProxyConfig, Route};
use lumen_trace_recorder::replay::{self, Cassette};
use lumen_trace_recorder::{RecordOutcome, Recorder};
use serde_json::{Value, json};

/// A provider that streams `events` SSE events 10 ms apart and reports how far it got before the
/// connection broke.
fn slow_provider(events: usize) -> (SocketAddr, mpsc::Receiver<usize>) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let addr = listener.local_addr().expect("addr");
    let (sent, written) = mpsc::channel();
    thread::spawn(move || {
        let (mut stream, _) = listener.accept().expect("accept");
        let mut reader = BufReader::new(stream.try_clone().expect("clone"));
        let mut length = 0;
        loop {
            let mut line = String::new();
            reader.read_line(&mut line).expect("head");
            if let Some(value) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                length = value.trim().parse().expect("length");
            }
            if line == "\r\n" {
                break;
            }
        }
        reader
            .read_exact(&mut vec![0; length])
            .expect("request body");
        stream
            .write_all(
                b"HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\nconnection: close\r\n\r\n",
            )
            .expect("head");
        let mut delivered = 0;
        for i in 0..events {
            let event =
                format!("data: {{\"choices\":[{{\"delta\":{{\"content\":\"t{i} \"}}}}]}}\n\n");
            if stream
                .write_all(event.as_bytes())
                .and_then(|()| stream.flush())
                .is_err()
            {
                break;
            }
            delivered += 1;
            thread::sleep(Duration::from_millis(10));
        }
        sent.send(delivered).expect("report");
    });
    (addr, written)
}

struct Harness {
    addr: SocketAddr,
    steps: mpsc::Receiver<StoredStep>,
    notices: mpsc::Receiver<String>,
    _dir: tempfile::TempDir,
    archive: std::path::PathBuf,
    shutdown: Option<tokio::sync::oneshot::Sender<()>>,
    runtime: Option<tokio::runtime::Runtime>,
    recorder: Option<Recorder>,
}

impl Harness {
    fn start(routes: Vec<Route>, max_request_bytes: usize) -> Self {
        let dir = tempfile::tempdir().expect("tempdir");
        let archive = dir.path().join("proxy.trace");
        let (observed, steps) = mpsc::channel();
        let (noticed, notices) = mpsc::channel();
        let recorder = Recorder::open(
            &archive,
            &RunMetadata {
                run_id: "run".to_owned(),
                agent_name: "test".to_owned(),
                created_at_ms: 0,
                parent_run_id: None,
                fork_step_index: None,
            },
            Some(Box::new(move |outcome| match outcome {
                RecordOutcome::Written(step) => {
                    let _ = observed.send(step.clone());
                }
                RecordOutcome::Notice(text) => {
                    let _ = noticed.send(text.to_owned());
                }
                _ => {}
            })),
        )
        .expect("recorder");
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
        let config = ProxyConfig {
            routes,
            max_request_bytes,
            otlp_grace: Duration::from_millis(300),
            ..ProxyConfig::default()
        };
        runtime.spawn(proxy::serve(listener, config, recorder.handle(), async {
            let _ = stop.await;
        }));
        Self {
            addr,
            steps,
            notices,
            _dir: dir,
            archive,
            shutdown: Some(shutdown),
            runtime: Some(runtime),
            recorder: Some(recorder),
        }
    }

    fn post(&self, path: &str, body: &str) -> TcpStream {
        let mut stream = TcpStream::connect(self.addr).expect("connect");
        write!(
            stream,
            "POST {path} HTTP/1.1\r\nhost: proxy\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\r\n{body}",
            body.len()
        )
        .expect("request");
        stream
    }

    /// Sends one request and reads the whole response: status, lowercase headers and body.
    fn exchange(
        &self,
        method: &str,
        path: &str,
        headers: &[(&str, &str)],
        body: &[u8],
    ) -> (u16, Vec<(String, String)>, Vec<u8>) {
        let mut stream = TcpStream::connect(self.addr).expect("connect");
        let mut head = format!(
            "{method} {path} HTTP/1.1\r\nhost: proxy\r\nconnection: close\r\ncontent-length: {}\r\n",
            body.len()
        );
        for (name, value) in headers {
            let _ = write!(head, "{name}: {value}\r\n");
        }
        head.push_str("\r\n");
        stream.write_all(head.as_bytes()).expect("head");
        stream.write_all(body).expect("body");
        read_response(&mut BufReader::new(stream))
    }

    fn stop(mut self) -> TraceArchive {
        let _ = self.shutdown.take().expect("running").send(());
        drop(self.runtime.take());
        let report = self
            .recorder
            .take()
            .expect("recorder")
            .close(Duration::from_secs(5))
            .expect("writer drained");
        assert_eq!(report.steps_failed, 0);
        TraceArchive::open(&self.archive).expect("open")
    }
}

#[test]
fn a_client_hanging_up_mid_stream_stops_the_upstream_and_is_recorded() {
    let (provider, delivered) = slow_provider(200);
    let harness = Harness::start(
        vec![Route::new("openai", &format!("http://{provider}")).expect("route")],
        1 << 20,
    );
    let mut stream = harness.post(
        "/openai/v1/chat/completions",
        r#"{"model":"m","stream":true}"#,
    );
    // Read the head and a few events, then hang up.
    let mut seen = Vec::new();
    let mut buffer = [0; 512];
    while seen.windows(3).filter(|w| w == b"t2 ").count() == 0 {
        let n = stream.read(&mut buffer).expect("read");
        assert!(n > 0, "stream ended early");
        seen.extend_from_slice(&buffer[..n]);
    }
    let head = String::from_utf8_lossy(&seen);
    assert!(head.starts_with("HTTP/1.1 200 OK"), "{head}");
    assert!(head.contains("transfer-encoding: chunked"), "{head}");
    drop(stream);

    let step = harness
        .steps
        .recv_timeout(Duration::from_secs(5))
        .expect("step recorded after the hang-up");
    let sent = delivered
        .recv_timeout(Duration::from_secs(5))
        .expect("provider saw the connection close");
    assert!(sent < 50, "provider kept streaming: {sent} of 200 events");
    let archive = harness.stop();
    let exported = archive.export_runs().expect("export");
    let recorded = &exported[0].steps[0];
    assert_eq!(recorded.step_index, step.step_index);
    assert_eq!(recorded.response["client_disconnected"], true);
    let text = recorded.response["text"].as_str().expect("text");
    assert!(text.starts_with("t0 t1 t2 "), "{text}");
    assert!(recorded.ttft_ms.is_some());
}

#[test]
fn oversized_requests_are_refused_before_reaching_the_upstream() {
    let harness = Harness::start(
        vec![Route::new("openai", "http://127.0.0.1:9").expect("route")],
        64,
    );
    let mut stream = harness.post(
        "/openai/v1/chat/completions",
        &format!("{{\"pad\":\"{}\"}}", "x".repeat(100)),
    );
    let mut response = String::new();
    BufReader::new(&mut stream)
        .read_line(&mut response)
        .expect("status line");
    assert!(response.starts_with("HTTP/1.1 413"), "{response}");
    drop(stream);

    let mut stream = TcpStream::connect(harness.addr).expect("connect");
    stream
        .write_all(b"GET / HTTP/1.1\r\nhost: proxy\r\nconnection: close\r\n\r\n")
        .expect("request");
    let mut listing = String::new();
    stream.read_to_string(&mut listing).expect("listing");
    assert!(listing.starts_with("HTTP/1.1 200"), "{listing}");
    assert!(
        listing.contains(r#""openai":"http://127.0.0.1:9""#),
        "{listing}"
    );

    let archive = harness.stop();
    assert_eq!(archive.summarize_runs().expect("runs")[0].step_count, 0);
}

/// A server that closes a connection with unread bytes resets it, and the client may never see the answer.
#[test]
fn refusals_reach_clients_that_are_still_sending() {
    let harness = Harness::start(
        vec![Route::new("openai", "http://127.0.0.1:9").expect("route")],
        1 << 20,
    );
    let body = vec![b'x'; 200_000];
    for _ in 0..40 {
        for (path, expected) in [("/nowhere/v1/messages", 404), ("/v1/traces", 415)] {
            let (status, _, answer) =
                harness.exchange("POST", path, &[("content-type", "text/plain")], &body);
            assert_eq!(status, expected);
            assert!(!answer.is_empty(), "{path}");
        }
    }
    assert_eq!(
        harness.stop().summarize_runs().expect("runs")[0].step_count,
        0
    );
}

/// Reads an HTTP/1.1 response written with `connection: close`, de-chunking the body.
fn read_response(reader: &mut impl BufRead) -> (u16, Vec<(String, String)>, Vec<u8>) {
    let mut status = String::new();
    reader.read_line(&mut status).expect("status");
    let code = status
        .split(' ')
        .nth(1)
        .and_then(|c| c.parse().ok())
        .unwrap_or_else(|| panic!("status line: {status}"));
    let mut headers = Vec::new();
    loop {
        let mut line = String::new();
        reader.read_line(&mut line).expect("header");
        let line = line.trim_end();
        if line.is_empty() {
            break;
        }
        let (name, value) = line.split_once(':').expect("header");
        headers.push((name.to_ascii_lowercase(), value.trim().to_owned()));
    }
    let chunked = headers
        .iter()
        .any(|(n, v)| n == "transfer-encoding" && v.contains("chunked"));
    let mut body = Vec::new();
    if chunked {
        loop {
            let mut size = String::new();
            reader.read_line(&mut size).expect("chunk size");
            let size = usize::from_str_radix(size.trim(), 16).expect("hex size");
            let mut chunk = vec![0; size + 2];
            reader.read_exact(&mut chunk).expect("chunk");
            if size == 0 {
                break;
            }
            body.extend_from_slice(&chunk[..size]);
        }
    } else {
        reader.read_to_end(&mut body).expect("body");
    }
    (code, headers, body)
}

fn header<'h>(headers: &'h [(String, String)], name: &str) -> Option<&'h str> {
    headers
        .iter()
        .find(|(n, _)| n == name)
        .map(|(_, v)| v.as_str())
}

/// A request as a fake upstream saw it.
struct Seen {
    method: String,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
}

/// An HTTP server answering each request (one per connection) with `respond`'s raw response.
fn fake_upstream(
    respond: impl Fn(&Seen) -> Vec<u8> + Send + Sync + 'static,
) -> (SocketAddr, mpsc::Receiver<Seen>) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let addr = listener.local_addr().expect("addr");
    let (seen_sender, seen) = mpsc::channel();
    let respond = std::sync::Arc::new(respond);
    thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { return };
            let (respond, seen_sender) = (std::sync::Arc::clone(&respond), seen_sender.clone());
            thread::spawn(move || {
                let mut reader = BufReader::new(stream.try_clone().expect("clone"));
                let mut request_line = String::new();
                if reader.read_line(&mut request_line).unwrap_or(0) == 0 {
                    return;
                }
                let mut headers = Vec::new();
                loop {
                    let mut line = String::new();
                    reader.read_line(&mut line).expect("header");
                    let line = line.trim_end();
                    if line.is_empty() {
                        break;
                    }
                    let (name, value) = line.split_once(':').expect("header");
                    headers.push((name.to_ascii_lowercase(), value.trim().to_owned()));
                }
                let length =
                    header(&headers, "content-length").map_or(0, |v| v.parse().expect("length"));
                let mut body = vec![0; length];
                reader.read_exact(&mut body).expect("body");
                let request = Seen {
                    method: request_line
                        .split(' ')
                        .next()
                        .unwrap_or_default()
                        .to_owned(),
                    headers,
                    body,
                };
                let response = respond(&request);
                let _ = seen_sender.send(request);
                let _ = stream.write_all(&response);
            });
        }
    });
    (addr, seen)
}

fn http_response(status: &str, headers: &[(&str, &str)], body: &str) -> Vec<u8> {
    let mut response = format!("HTTP/1.1 {status}\r\nconnection: close\r\n");
    for (name, value) in headers {
        let _ = write!(response, "{name}: {value}\r\n");
    }
    let _ = write!(response, "content-length: {}\r\n\r\n{body}", body.len());
    response.into_bytes()
}

/// The responses recorded for `requests`, each posted to a provider that answers with `respond`.
fn recorded_responses(
    respond: impl Fn(&Seen) -> Vec<u8> + Send + Sync + 'static,
    requests: &[Value],
) -> Vec<Value> {
    let (provider, _seen) = fake_upstream(respond);
    let harness = Harness::start(
        vec![Route::new("openai", &format!("http://{provider}")).expect("route")],
        1 << 20,
    );
    for request in requests {
        let (status, _, _) = harness.exchange(
            "POST",
            "/openai/v1/chat/completions",
            &[("content-type", "application/json")],
            request.to_string().as_bytes(),
        );
        assert_eq!(status, 200);
    }
    let archive = harness.stop();
    archive.export_runs().expect("export")[0]
        .steps
        .iter()
        .map(|step| step.response.clone())
        .collect()
}

/// hyper stops reading a body that says it has ended (here by its length) without asking for the next
/// frame, and drops it: that is a complete answer, not a client that went away.
#[test]
fn a_complete_response_is_not_recorded_as_a_disconnect() {
    let responses = recorded_responses(
        |request| {
            let body = r#"{"choices":[]}"#;
            if request.body.windows(7).any(|w| w == b"chunked") {
                format!(
                    "HTTP/1.1 200 OK\r\nconnection: close\r\ntransfer-encoding: chunked\r\n\r\n{:x}\r\n{body}\r\n0\r\n\r\n",
                    body.len()
                )
                .into_bytes()
            } else {
                http_response("200 OK", &[], body)
            }
        },
        &[json!({"model": "length"}), json!({"model": "chunked"})],
    );
    let complete = json!({"status": 200, "body": {"choices": []}, "route": "openai"});
    assert_eq!(responses, [complete.clone(), complete]);
}

/// An SDK that times out hangs up before the provider has sent a byte.
#[test]
fn a_call_given_up_before_the_response_begins_is_recorded() {
    let provider = TcpListener::bind("127.0.0.1:0").expect("bind");
    let harness = Harness::start(
        vec![
            Route::new(
                "openai",
                &format!("http://{}", provider.local_addr().expect("addr")),
            )
            .expect("route"),
        ],
        1 << 20,
    );
    let client = harness.post("/openai/v1/chat/completions", r#"{"model":"slow"}"#);
    let (mut upstream, _) = provider.accept().expect("forwarded");
    let mut first = [0; 1];
    upstream.read_exact(&mut first).expect("request");
    drop(client);
    let step = harness
        .steps
        .recv_timeout(Duration::from_secs(10))
        .expect("recorded when the client hung up");
    assert_eq!(step.model_or_server, "slow");
    let archive = harness.stop();
    assert_eq!(
        archive.export_runs().expect("export")[0].steps[0].response,
        json!({"client_disconnected": true, "route": "openai"})
    );
}

/// Gemini takes its API key in the query string, and reqwest names the URL in its errors.
#[test]
fn a_key_in_the_query_string_stays_out_of_the_archive_and_the_answer() {
    let refused = TcpListener::bind("127.0.0.1:0").expect("bind");
    let addr = refused.local_addr().expect("addr");
    drop(refused);
    let harness = Harness::start(
        vec![Route::new("gemini", &format!("http://{addr}")).expect("route")],
        1 << 20,
    );
    let (status, _, body) = harness.exchange(
        "POST",
        "/gemini/v1beta/models/g:generateContent?key=AIza-secret",
        &[("content-type", "application/json")],
        br#"{"contents":[]}"#,
    );
    assert_eq!(status, 502);
    let body = String::from_utf8(body).expect("utf-8");
    let archive = harness.stop();
    let steps = &archive.export_runs().expect("export")[0].steps;
    let error = steps[0].response["upstream_error"]
        .as_str()
        .expect("recorded");
    assert!(error.contains("upstream `gemini` failed"), "{error}");
    for text in [body.as_str(), error] {
        assert!(!text.contains("AIza-secret"), "{text}");
        assert!(!text.contains(&addr.to_string()), "{text}");
    }
}

/// Each event of a stream is recorded with when it arrived, for looking at how the answer flowed.
#[test]
fn streamed_events_are_recorded_with_their_arrival() {
    let (provider, _) = slow_provider(5);
    let harness = Harness::start(
        vec![Route::new("openai", &format!("http://{provider}")).expect("route")],
        1 << 20,
    );
    let (status, _, _) = harness.exchange(
        "POST",
        "/openai/v1/chat/completions",
        &[(
            "traceparent",
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
        )],
        br#"{"model":"m","stream":true}"#,
    );
    assert_eq!(status, 200);
    let archive = harness.stop();
    let step = &archive.list_steps("run").expect("steps")[0];
    assert_eq!(
        step.span.parent_span_id.as_deref(),
        Some("00f067aa0ba902b7"),
        "the span that made the call"
    );
    let recorded = &archive.export_runs().expect("export")[0].steps[0];
    let times: Vec<i64> = recorded.response["events"]
        .as_array()
        .expect("events")
        .iter()
        .map(|event| event["ms"].as_i64().expect("arrival"))
        .collect();
    assert_eq!(times.len(), 5);
    assert!(times.is_sorted(), "{times:?}");
    assert!(times[4] - times[0] >= 20, "10 ms apart: {times:?}");
    assert_eq!(u32::try_from(times[0]).ok(), recorded.ttft_ms);
}

/// The order of keys is part of the prompt a provider renders tool schemas into, and of its cache key.
#[test]
fn a_recorded_request_keeps_the_key_order_it_was_sent_with() {
    let sent = r#"{"model":"m","tools":[{"name":"write","input_schema":{"type":"object","properties":{"path":{},"content":{},"append":{}}}}],"messages":[]}"#;
    let (provider, _seen) = fake_upstream(|_| http_response("200 OK", &[], "{}"));
    let harness = Harness::start(
        vec![Route::new("openai", &format!("http://{provider}")).expect("route")],
        1 << 20,
    );
    harness.exchange("POST", "/openai/v1/messages", &[], sent.as_bytes());
    let archive = harness.stop();
    let step = &archive.export_runs().expect("export")[0].steps[0];
    assert_eq!(step.request.to_string(), sent);
}

/// A credential in a prompt reaches the provider, since the agent sent it, but not the archive. A replay takes it
/// out of the call before looking for it.
#[test]
fn credentials_in_payloads_are_left_out_of_the_archive() {
    let secret = format!("sk-ant-api03-{}", "a1B2".repeat(20));
    let sent =
        format!(r#"{{"model":"m","messages":[{{"role":"user","content":"KEY={secret}"}}]}}"#);
    let echoed = format!(r#"{{"content":[{{"type":"text","text":"{secret}"}}]}}"#);
    let answer = echoed.clone();
    let (provider, seen) = fake_upstream(move |_| http_response("200 OK", &[], &answer));
    let harness = Harness::start(
        vec![Route::new("anthropic", &format!("http://{provider}")).expect("route")],
        1 << 20,
    );
    let call = || harness.exchange("POST", "/anthropic/v1/messages", &[], sent.as_bytes());
    assert_eq!(call().2, echoed.as_bytes());
    call();
    let forwarded = seen
        .recv_timeout(Duration::from_secs(5))
        .expect("forwarded");
    assert_eq!(forwarded.body, sent.as_bytes());
    for _ in 0..2 {
        harness
            .steps
            .recv_timeout(Duration::from_secs(5))
            .expect("recorded");
    }
    let notices: Vec<String> = harness.notices.try_iter().collect();
    assert_eq!(notices.len(), 1, "told once: {notices:?}");
    assert!(notices[0].contains("anthropic-key") && !notices[0].contains(&secret));

    let archive = harness.stop();
    let exported = String::from_utf8(archive.export_bundle().expect("export")).expect("text");
    assert!(!exported.contains(&secret));
    assert!(exported.contains("KEY=[redacted:anthropic-key]"));
    archive.verify_integrity().expect("verifies");

    let cassette = Cassette::new(archive, "run", Redactor::known()).expect("cassette");
    let runtime = tokio::runtime::Runtime::new().expect("runtime");
    let listener = runtime
        .block_on(tokio::net::TcpListener::bind("127.0.0.1:0"))
        .expect("bind");
    let addr = listener.local_addr().expect("addr");
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let served = runtime.spawn(replay::serve(listener, cassette, Box::new(|_| {}), async {
        let _ = stopped.await;
    }));
    let mut stream = TcpStream::connect(addr).expect("connect");
    write!(
        stream,
        "POST /anthropic/v1/messages HTTP/1.1\r\nhost: x\r\nconnection: close\r\ncontent-length: {}\r\n\r\n{sent}",
        sent.len()
    )
    .expect("send");
    let (status, _, _) = read_response(&mut BufReader::new(stream));
    assert_eq!(status, 200, "found although its secret is gone");
    stop.send(()).expect("running");
    let report = runtime.block_on(served).expect("task").expect("served");
    assert_eq!((report.replayed, report.missed, report.unplayed), (1, 0, 1));
}

#[test]
fn compressed_requests_are_forwarded_as_sent_and_recorded_inflated() {
    let request = br#"{"model":"packed"}"#;
    let mut gzip = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
    gzip.write_all(request).expect("gzip");
    let gzip = gzip.finish().expect("gzip");
    let zstd = ruzstd::encoding::compress_to_vec(
        &request[..],
        ruzstd::encoding::CompressionLevel::Fastest,
    );
    let (provider, seen) = fake_upstream(|_| http_response("200 OK", &[], "{}"));
    let harness = Harness::start(
        vec![Route::new("openai", &format!("http://{provider}")).expect("route")],
        1 << 20,
    );
    for (encoding, body) in [("gzip", &gzip[..]), ("zstd", &zstd[..]), ("br", b"\x0b")] {
        let (status, _, _) = harness.exchange(
            "POST",
            "/openai/v1/responses",
            &[("content-encoding", encoding)],
            body,
        );
        assert_eq!(status, 200, "{encoding}");
        let forwarded = seen
            .recv_timeout(Duration::from_secs(5))
            .expect("forwarded");
        assert_eq!(forwarded.body, body, "{encoding}");
        assert_eq!(
            header(&forwarded.headers, "content-encoding"),
            Some(encoding)
        );
    }
    let notice = harness
        .notices
        .recv_timeout(Duration::from_secs(5))
        .expect("the user is told what is missing");
    assert!(
        notice.contains("not recorded") && notice.contains("`br`"),
        "{notice}"
    );
    let archive = harness.stop();
    let steps = &archive.export_runs().expect("export")[0].steps;
    assert_eq!(steps.len(), 2);
    assert!(
        steps
            .iter()
            .all(|step| step.request == json!({"model": "packed"}))
    );
}

#[test]
fn a_model_without_a_price_is_mentioned_once() {
    let (provider, _seen) = fake_upstream(|_| {
        http_response(
            "200 OK",
            &[],
            r#"{"usage":{"prompt_tokens":3,"completion_tokens":1}}"#,
        )
    });
    let harness = Harness::start(
        vec![Route::new("openai", &format!("http://{provider}")).expect("route")],
        1 << 20,
    );
    for model in ["nobody-knows", "nobody-knows", "gpt-5.4"] {
        let request = json!({ "model": model }).to_string();
        harness.exchange("POST", "/openai/v1/responses", &[], request.as_bytes());
        harness
            .steps
            .recv_timeout(Duration::from_secs(5))
            .expect("recorded");
    }
    let notices: Vec<String> = harness.notices.try_iter().collect();
    assert_eq!(notices.len(), 1, "{notices:?}");
    assert!(notices[0].contains("`nobody-knows`"), "{notices:?}");
    harness.stop();
}

/// A stream an MCP client only listens on never ends by itself; stopping must not wait for it.
#[test]
fn stopping_ends_the_streams_mcp_clients_listen_on() {
    let server = TcpListener::bind("127.0.0.1:0").expect("bind");
    let harness = Harness::start(
        vec![
            Route::parse_mcp(&format!(
                "mc=http://{}/mcp",
                server.local_addr().expect("addr")
            ))
            .expect("route"),
        ],
        1 << 20,
    );
    let mut client = TcpStream::connect(harness.addr).expect("connect");
    client
        .write_all(b"GET /mc HTTP/1.1\r\nhost: proxy\r\naccept: text/event-stream\r\n\r\n")
        .expect("request");
    client
        .set_read_timeout(Some(Duration::from_secs(10)))
        .expect("timeout");
    let (mut upstream, _) = server.accept().expect("forwarded");
    // An answer that comes before the request makes the proxy give the connection up and open another.
    let mut request = BufReader::new(upstream.try_clone().expect("clone"));
    let mut line = String::new();
    while line != "\r\n" {
        line.clear();
        assert_ne!(request.read_line(&mut line).expect("request"), 0);
    }
    upstream
        .write_all(b"HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\n\r\n: hello\n\n")
        .expect("head");
    let mut seen = Vec::new();
    let mut buffer = [0; 256];
    while !seen.windows(5).any(|w| w == b"hello") {
        let n = client.read(&mut buffer).expect("read");
        assert!(n > 0, "ended before the proxy stopped");
        seen.extend_from_slice(&buffer[..n]);
    }
    let asked = Instant::now();
    let mut harness = harness;
    let _ = harness.shutdown.take().expect("running").send(());
    client
        .read_to_end(&mut seen)
        .expect("the proxy ends the stream");
    assert!(seen.ends_with(b"0\r\n\r\n"), "ended cleanly");
    assert!(asked.elapsed() < Duration::from_secs(10));
}

#[test]
fn requests_a_failed_mcp_exchange_leaves_unanswered_are_recorded_at_once() {
    let (server, _seen) = fake_upstream(|request| {
        let text = String::from_utf8_lossy(&request.body);
        if text.contains("broken") {
            http_response(
                "500 Internal Server Error",
                &[("content-type", "text/plain")],
                "boom",
            )
        } else {
            http_response("404 Not Found", &[], "")
        }
    });
    let harness = Harness::start(
        vec![Route::parse_mcp(&format!("mc=http://{server}/mcp")).expect("route")],
        1 << 20,
    );
    for name in ["broken", "gone"] {
        let call = json!({"id": 1, "method": "tools/call", "params": {"name": name}});
        harness.exchange(
            "POST",
            "/mc",
            &[("mcp-session-id", "s")],
            call.to_string().as_bytes(),
        );
        let step = harness
            .steps
            .recv_timeout(Duration::from_secs(5))
            .expect("recorded without waiting for the session to end");
        assert_eq!(step.name, format!("tools/call:{name}"));
    }
    let archive = harness.stop();
    let steps = &archive.export_runs().expect("export")[0].steps;
    assert_eq!(
        steps[0].response,
        json!({"status": 500, "body_text": "boom", "unanswered": true})
    );
    assert_eq!(
        steps[1].response,
        json!({"status": 404, "unanswered": true})
    );
    assert_eq!(steps.len(), 2);
}

/// A Streamable HTTP MCP server: `initialize` starts session `s-1` (JSON response); `tools/call` answers
/// over SSE after a progress notification; `slow` is never answered; notifications get `202`.
fn fake_mcp_server() -> (SocketAddr, mpsc::Receiver<Seen>) {
    fake_upstream(|request| {
        if request.method == "DELETE" {
            return http_response("200 OK", &[], "");
        }
        let message: Value = serde_json::from_slice(&request.body).expect("JSON-RPC");
        let id = message["id"].clone();
        match message["method"].as_str() {
            Some("initialize") => http_response(
                "200 OK",
                &[("content-type", "application/json"), ("mcp-session-id", "s-1")],
                &json!({"jsonrpc": "2.0", "id": id, "result": {"protocolVersion": "2025-06-18", "capabilities": {}, "serverInfo": {"name": "weather", "version": "1"}}}).to_string(),
            ),
            Some("tools/call") if message["params"]["name"] == "slow" => {
                b"HTTP/1.1 200 OK\r\nconnection: close\r\ncontent-type: text/event-stream\r\n\r\n: waiting\n\n".to_vec()
            }
            Some("tools/call") => {
                let mut response =
                    b"HTTP/1.1 200 OK\r\nconnection: close\r\ncontent-type: text/event-stream\r\n\r\n".to_vec();
                response.extend_from_slice(
                    format!(
                        "event: message\ndata: {}\n\nevent: message\ndata: {}\n\n",
                        json!({"jsonrpc": "2.0", "method": "notifications/progress", "params": {"progress": 1}}),
                        json!({"jsonrpc": "2.0", "id": id, "result": {"content": [{"type": "text", "text": "sunny"}]}})
                    )
                    .as_bytes(),
                );
                response
            }
            _ => http_response("202 Accepted", &[], ""),
        }
    })
}

#[test]
fn streamable_http_mcp_sessions_are_recorded_like_the_stdio_relay() {
    let (server, seen) = fake_mcp_server();
    let harness = Harness::start(
        vec![Route::parse_mcp(&format!("weather=http://{server}/mcp")).expect("route")],
        1 << 20,
    );
    let post = |session: Option<&str>, message: &Value| {
        let mut headers = vec![
            ("content-type", "application/json"),
            ("accept", "application/json, text/event-stream"),
        ];
        if let Some(id) = session {
            headers.push(("mcp-session-id", id));
        }
        harness.exchange("POST", "/weather", &headers, message.to_string().as_bytes())
    };

    let (status, headers, body) = post(
        None,
        &json!({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": "2025-06-18"}}),
    );
    assert_eq!(status, 200);
    assert_eq!(header(&headers, "mcp-session-id"), Some("s-1"));
    let init: Value = serde_json::from_slice(&body).expect("json");
    assert_eq!(init["result"]["serverInfo"]["name"], "weather");
    let (status, _, _) = post(
        Some("s-1"),
        &json!({"jsonrpc": "2.0", "method": "notifications/initialized"}),
    );
    assert_eq!(status, 202);
    let (status, _, body) = post(
        Some("s-1"),
        &json!({"jsonrpc": "2.0", "id": 2, "method": "tools/call", "params": {"name": "forecast", "arguments": {"city": "Seoul"}, "_meta": {"progressToken": 2}}}),
    );
    assert_eq!(status, 200);
    let body = String::from_utf8(body).expect("utf-8");
    assert!(
        body.contains("notifications/progress") && body.contains("sunny"),
        "{body}"
    );
    // A call the server never answers, then the client ends the session.
    let (status, _, _) = post(
        Some("s-1"),
        &json!({"jsonrpc": "2.0", "id": 3, "method": "tools/call", "params": {"name": "slow"}}),
    );
    assert_eq!(status, 200);
    let (status, _, _) = harness.exchange("DELETE", "/weather", &[("mcp-session-id", "s-1")], b"");
    assert_eq!(status, 200);

    let upstream: Vec<Seen> = seen.try_iter().collect();
    assert_eq!(upstream.len(), 5);
    assert_eq!(
        header(&upstream[2].headers, "mcp-session-id"),
        Some("s-1"),
        "the session header is forwarded"
    );

    let archive = harness.stop();
    let steps = &archive.export_runs().expect("export")[0].steps;
    let shape: Vec<(StepKind, &str, &str)> = steps
        .iter()
        .map(|s| (s.kind, s.name.as_str(), s.model_or_server.as_str()))
        .collect();
    assert_eq!(
        shape,
        [
            (StepKind::McpRequest, "initialize", "mcp://weather"),
            (
                StepKind::McpToolCall,
                "tools/call:forecast",
                "mcp://weather"
            ),
            (StepKind::McpToolCall, "tools/call:slow", "mcp://weather"),
        ]
    );
    assert_eq!(
        steps[1].request,
        json!({"method": "tools/call", "params": {"name": "forecast", "arguments": {"city": "Seoul"}}})
    );
    assert_eq!(
        steps[1].response,
        json!({"result": {"content": [{"type": "text", "text": "sunny"}]}})
    );
    assert_eq!(steps[2].response, json!({"unanswered": true}));
    assert!(!serde_json::to_string(steps).expect("json").contains("s-1"));
}

/// An OTLP/JSON export of `spans`, each `(name, kind, span id, parent id, start ms, end ms, attributes)`.
fn otlp_json(spans: &[(&str, u8, &str, &str, i64, i64, Value)]) -> Vec<u8> {
    let spans: Vec<Value> = spans
        .iter()
        .map(|(name, kind, id, parent, start, end, attributes)| {
            let attributes: Vec<Value> = attributes
                .as_object()
                .expect("object")
                .iter()
                .map(|(key, value)| {
                    let value = match value {
                        Value::String(s) => json!({"stringValue": s}),
                        Value::Number(n) if n.is_i64() => json!({"intValue": n.to_string()}),
                        Value::Number(n) => json!({"doubleValue": n}),
                        other => json!({"stringValue": other.to_string()}),
                    };
                    json!({"key": key, "value": value})
                })
                .collect();
            json!({
                "traceId": "0af7651916cd43dd8448eb211c80319c",
                "spanId": id,
                "parentSpanId": parent,
                "name": name,
                "kind": kind,
                "startTimeUnixNano": (start * 1_000_000).to_string(),
                "endTimeUnixNano": (end * 1_000_000).to_string(),
                "attributes": attributes
            })
        })
        .collect();
    json!({"resourceSpans": [{
        "resource": {"attributes": [{"key": "service.name", "value": {"stringValue": "agent"}}]},
        "scopeSpans": [{"scope": {"name": "test"}, "spans": spans}]
    }]})
    .to_string()
    .into_bytes()
}

#[test]
fn otlp_spans_are_recorded_once_alongside_what_the_proxy_saw() {
    let (provider, _) = fake_upstream(|_| {
        http_response(
            "200 OK",
            &[("content-type", "application/json")],
            &json!({"model": "gpt-4o-2024-08-06", "choices": [{"message": {"role": "assistant", "content": "hi"}}], "usage": {"prompt_tokens": 2000, "completion_tokens": 100, "prompt_tokens_details": {"cached_tokens": 1000}}}).to_string(),
        )
    });
    let harness = Harness::start(
        vec![Route::new("openai", &format!("http://{provider}")).expect("route")],
        1 << 20,
    );
    let (status, _, _) = harness.exchange(
        "POST",
        "/openai/v1/chat/completions",
        &[("content-type", "application/json")],
        br#"{"model":"gpt-4o","messages":[{"role":"user","content":"hi"}]}"#,
    );
    assert_eq!(status, 200);
    let proxied = harness
        .steps
        .recv_timeout(Duration::from_secs(5))
        .expect("proxied step");
    assert_eq!(
        proxied.cost_microdollars,
        2_500 + 1_250 + 1_000,
        "priced at list price"
    );
    // The spans are placed around the call as it was recorded: reaching the proxy may take a busy machine
    // longer than the milliseconds between them.
    let started = proxied.started_at_ms;
    let ended = lumen_trace_recorder::now_ms();

    let chat = json!({
        "gen_ai.operation.name": "chat", "gen_ai.request.model": "gpt-4o",
        "gen_ai.response.model": "gpt-4o-2024-08-06",
        "gen_ai.usage.input_tokens": 2000, "gen_ai.usage.output_tokens": 100
    });
    let tool_client = json!({"mcp.method.name": "tools/call", "gen_ai.tool.name": "forecast", "server.address": "localhost"});
    let tool_server = json!({"mcp.method.name": "tools/call", "gen_ai.tool.name": "forecast"});
    let export = otlp_json(&[
        // The proxied call, seen by the SDK's instrumentation: a duplicate.
        (
            "chat gpt-4o",
            3,
            "00000000000000a1",
            "00000000000000f1",
            started - 5,
            ended + 5,
            chat.clone(),
        ),
        // An MCP call reported by both client and server: one step.
        (
            "tools/call forecast",
            3,
            "00000000000000b1",
            "00000000000000a0",
            started + 10,
            started + 40,
            tool_client,
        ),
        (
            "tools/call forecast",
            2,
            "00000000000000b2",
            "00000000000000b1",
            started + 12,
            started + 38,
            tool_server,
        ),
        // A call the proxy never saw.
        (
            "chat claude-haiku-4-5",
            3,
            "00000000000000c1",
            "00000000000000d1",
            started + 50,
            started + 90,
            json!({
                "gen_ai.operation.name": "chat", "gen_ai.request.model": "claude-haiku-4-5",
                "gen_ai.usage.input_tokens": 1000, "gen_ai.usage.output_tokens": 1000
            }),
        ),
        // A framework's own span, and the agent span it was made under: the calls belong to the agent.
        (
            "plan",
            1,
            "00000000000000f1",
            "00000000000000d1",
            started - 8,
            ended + 50,
            json!({"framework.step": "plan"}),
        ),
        (
            "invoke_agent triage",
            1,
            "00000000000000d1",
            "",
            started - 10,
            ended + 100,
            json!({"gen_ai.operation.name": "invoke_agent"}),
        ),
    ]);
    let (status, headers, body) = harness.exchange(
        "POST",
        "/v1/traces",
        &[("content-type", "application/json")],
        &export,
    );
    assert_eq!((status, body.as_slice()), (200, &b"{}"[..]));
    assert_eq!(header(&headers, "content-type"), Some("application/json"));
    // The exporter retries the same batch, gzip-compressed this time.
    let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    gz.write_all(&export).expect("gzip");
    let (status, _, _) = harness.exchange(
        "POST",
        "/v1/traces",
        &[
            ("content-type", "application/json"),
            ("content-encoding", "gzip"),
        ],
        &gz.finish().expect("gzip"),
    );
    assert_eq!(status, 200);

    // Other signals are accepted and ignored; malformed exports are refused in their own encoding.
    let (status, _, body) = harness.exchange(
        "POST",
        "/v1/metrics",
        &[("content-type", "application/x-protobuf")],
        b"",
    );
    assert_eq!((status, body.len()), (200, 0));
    let (status, headers, body) = harness.exchange(
        "POST",
        "/v1/traces",
        &[("content-type", "application/x-protobuf")],
        &[0x0a, 0xff],
    );
    assert_eq!(status, 400);
    assert_eq!(
        header(&headers, "content-type"),
        Some("application/x-protobuf")
    );
    assert!(String::from_utf8_lossy(&body).contains("ExportTraceServiceRequest"));
    let (status, _, _) = harness.exchange(
        "POST",
        "/v1/traces",
        &[("content-type", "text/plain")],
        b"x",
    );
    assert_eq!(status, 415);

    let mut written = Vec::new();
    while let Ok(step) = harness.steps.recv_timeout(Duration::from_secs(2)) {
        written.push(step.name);
    }
    assert_eq!(
        written,
        ["tools/call:forecast", "chat claude-haiku-4-5", "triage"]
    );

    let archive = harness.stop();
    let steps = &archive.export_runs().expect("export")[0].steps;
    let shape: Vec<(StepKind, &str, &str, u64)> = steps
        .iter()
        .map(|s| {
            (
                s.kind,
                s.name.as_str(),
                s.model_or_server.as_str(),
                s.cost_microdollars,
            )
        })
        .collect();
    assert_eq!(
        shape,
        [
            (StepKind::SubagentSpawn, "triage", "agent://triage", 0),
            (
                StepKind::LlmCompletion,
                "POST /v1/chat/completions",
                "gpt-4o",
                4_750
            ),
            (
                StepKind::McpToolCall,
                "tools/call:forecast",
                "mcp://localhost",
                0
            ),
            (
                StepKind::LlmCompletion,
                "chat claude-haiku-4-5",
                "claude-haiku-4-5",
                1_000 + 5_000
            ),
        ],
        "in start order"
    );
    let parents: Vec<Option<u32>> = steps.iter().map(|s| s.parent_step_index).collect();
    assert_eq!(parents, [None, Some(0), None, Some(0)]);
}

/// A provider that speaks just enough of a Realtime API over a raw WebSocket: one answer for each
/// `response.create`, after which it waits for the next.
fn live_provider() -> (SocketAddr, mpsc::Receiver<Vec<(String, String)>>) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let addr = listener.local_addr().expect("addr");
    let (sender, requests) = mpsc::channel();
    thread::spawn(move || {
        for stream in listener.incoming() {
            let mut stream = stream.expect("stream");
            let mut reader = BufReader::new(stream.try_clone().expect("clone"));
            let mut lines = Vec::new();
            loop {
                let mut line = String::new();
                reader.read_line(&mut line).expect("line");
                let line = line.trim_end();
                if line.is_empty() {
                    break;
                }
                let (name, value) = line.split_once(':').unwrap_or((line, ""));
                lines.push((name.to_ascii_lowercase(), value.trim().to_owned()));
            }
            sender.send(lines).expect("test waits");
            stream
                .write_all(b"HTTP/1.1 101 Switching Protocols\r\nupgrade: websocket\r\nconnection: Upgrade\r\nsec-websocket-accept: x\r\n\r\n")
                .expect("switch");
            let say = |stream: &mut TcpStream, event: Value| {
                let _ = stream.write_all(&ws_frame(false, event.to_string().as_bytes()));
            };
            say(
                &mut stream,
                json!({"type": "session.created", "session": {"model": "gpt-4o"}}),
            );
            while let Some(message) = read_ws_frame(&mut reader) {
                if message.get("type") != Some(&json!("response.create")) {
                    continue;
                }
                say(
                    &mut stream,
                    json!({"type": "response.output_text.delta", "delta": "On "}),
                );
                say(
                    &mut stream,
                    json!({"type": "response.output_text.delta", "delta": "it"}),
                );
                if message.get("hang").is_none() {
                    say(
                        &mut stream,
                        json!({"type": "response.done", "response": {
                            "status": "completed", "usage": {"input_tokens": 1_000_000, "output_tokens": 0}
                        }}),
                    );
                }
            }
        }
    });
    (addr, requests)
}

/// A whole text message in one frame, masked as a client must.
fn ws_frame(masked: bool, payload: &[u8]) -> Vec<u8> {
    let mut frame = vec![0x81];
    let bit = if masked { 0x80 } else { 0 };
    if payload.len() < 126 {
        frame.push(bit + payload.len() as u8);
    } else {
        frame.push(bit + 126);
        frame.extend((payload.len() as u16).to_be_bytes());
    }
    let mask = if masked { [7, 1, 9, 4] } else { [0; 4] };
    if masked {
        frame.extend(mask);
    }
    frame.extend(payload.iter().enumerate().map(|(i, b)| b ^ mask[i % 4]));
    frame
}

fn read_ws_frame(reader: &mut impl BufRead) -> Option<Value> {
    let mut head = [0; 2];
    reader.read_exact(&mut head).ok()?;
    let mut len = usize::from(head[1] & 0x7F);
    if len == 126 {
        let mut long = [0; 2];
        reader.read_exact(&mut long).ok()?;
        len = usize::from(u16::from_be_bytes(long));
    }
    let mut mask = [0; 4];
    if head[1] & 0x80 != 0 {
        reader.read_exact(&mut mask).ok()?;
    }
    let mut payload = vec![0; len];
    reader.read_exact(&mut payload).ok()?;
    for (i, byte) in payload.iter_mut().enumerate() {
        *byte ^= mask[i % 4];
    }
    serde_json::from_slice(&payload).ok()
}

#[test]
fn live_sessions_are_relayed_and_each_answer_recorded() {
    let (provider, requests) = live_provider();
    let harness = Harness::start(
        vec![Route::new("openai", &format!("http://{provider}")).expect("route")],
        1 << 20,
    );
    let mut stream = TcpStream::connect(harness.addr).expect("connect");
    stream
        .write_all(b"GET /openai/v1/realtime?model=secret-query HTTP/1.1\r\nhost: proxy\r\nconnection: Upgrade\r\nupgrade: websocket\r\nsec-websocket-key: abc\r\nsec-websocket-version: 13\r\nsec-websocket-extensions: permessage-deflate\r\nauthorization: Bearer live-key\r\n\r\n")
        .expect("open");
    let mut reader = BufReader::new(stream.try_clone().expect("clone"));
    let mut head = String::new();
    while !head.ends_with("\r\n\r\n") {
        assert_ne!(reader.read_line(&mut head).expect("head"), 0, "{head}");
    }
    assert!(head.starts_with("HTTP/1.1 101"), "{head}");
    assert!(head.contains("sec-websocket-accept: x"), "{head}");
    let opened = requests
        .recv_timeout(Duration::from_secs(5))
        .expect("opened");
    assert_eq!(header(&opened, "authorization"), Some("Bearer live-key"));
    assert_eq!(header(&opened, "sec-websocket-key"), Some("abc"));
    assert_eq!(header(&opened, "sec-websocket-extensions"), None);
    assert!(opened[0].0.contains("model=secret-query"));

    let mut ask = |event: Value, answers: usize| -> Vec<Value> {
        let frame = ws_frame(true, event.to_string().as_bytes());
        // In two pieces, as a network may deliver it.
        stream.write_all(&frame[..5]).expect("send");
        stream.flush().expect("flush");
        stream.write_all(&frame[5..]).expect("send");
        (0..answers)
            .map(|_| read_ws_frame(&mut reader).expect("answer"))
            .collect()
    };
    let first = ask(json!({"type": "response.create", "n": 1}), 4);
    assert_eq!(first[0]["type"], "session.created");
    assert_eq!(first[3]["type"], "response.done");
    ask(json!({"type": "response.create", "n": 2}), 3);
    ask(json!({"type": "response.create", "hang": true}), 2);
    for _ in 0..2 {
        harness
            .steps
            .recv_timeout(Duration::from_secs(5))
            .expect("recorded as it ends");
    }
    // The client leaves in the middle of the third answer.
    drop((reader, stream));
    harness
        .steps
        .recv_timeout(Duration::from_secs(5))
        .expect("the cut-off answer");

    let archive = harness.stop();
    let steps = &archive.export_runs().expect("export")[0].steps;
    assert_eq!(steps.len(), 3);
    for step in steps {
        assert_eq!(
            (step.kind, step.name.as_str()),
            (StepKind::LlmCompletion, "WS /v1/realtime")
        );
        assert_eq!(step.model_or_server, "gpt-4o");
        assert_eq!(step.response["text"], "On it");
        assert_eq!(step.response["route"], "openai");
        assert!(step.ttft_ms.is_some());
    }
    assert_eq!(steps[0].request["events"][0]["n"], 1);
    assert_eq!(steps[1].request["events"][0]["n"], 2);
    assert_eq!(
        (steps[0].input_tokens, steps[0].cost_microdollars),
        (1_000_000, 2_500_000)
    );
    assert_eq!(steps[2].response["client_disconnected"], true);
    assert_eq!(steps[2].outcome, Some(StepOutcome::Incomplete));
    let exported = String::from_utf8(archive.export_bundle().expect("export")).expect("text");
    assert!(!exported.contains("live-key") && !exported.contains("secret-query"));
}

/// Waiting for an answer in a live session is no reason to keep the proxy, but an answer under way is.
#[test]
fn stopping_the_proxy_ends_idle_live_sessions_at_once() {
    let (provider, _requests) = live_provider();
    let harness = Harness::start(
        vec![Route::new("openai", &format!("http://{provider}")).expect("route")],
        1 << 20,
    );
    let mut stream = TcpStream::connect(harness.addr).expect("connect");
    stream
        .write_all(b"GET /openai/v1/realtime HTTP/1.1\r\nhost: proxy\r\nconnection: Upgrade\r\nupgrade: websocket\r\nsec-websocket-key: abc\r\nsec-websocket-version: 13\r\n\r\n")
        .expect("open");
    let mut first = [0; 12];
    stream.read_exact(&mut first).expect("head");
    assert_eq!(&first, b"HTTP/1.1 101");
    let asked = Instant::now();
    let archive = harness.stop();
    assert!(
        asked.elapsed() < Duration::from_secs(5),
        "{:?}",
        asked.elapsed()
    );
    assert_eq!(archive.summarize_runs().expect("runs")[0].step_count, 0);
}

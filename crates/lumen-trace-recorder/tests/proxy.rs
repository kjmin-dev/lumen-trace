//! The proxy in-process: disconnect propagation, request limits and the recorded step.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::mpsc;
use std::thread;
use std::time::Duration;

use lumen_trace_format::{RunMetadata, StoredStep, TraceArchive};
use lumen_trace_recorder::Recorder;
use lumen_trace_recorder::proxy::{self, ProxyConfig, Route};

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
        let recorder = Recorder::open(
            &archive,
            &RunMetadata {
                run_id: "run".to_owned(),
                agent_name: "test".to_owned(),
                created_at_ms: 0,
                parent_run_id: None,
                fork_step_index: None,
            },
            Some(Box::new(move |outcome| {
                let _ = observed.send(outcome.expect("step written").clone());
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
            ..ProxyConfig::default()
        };
        runtime.spawn(proxy::serve(listener, config, recorder.handle(), async {
            let _ = stop.await;
        }));
        Self {
            addr,
            steps,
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

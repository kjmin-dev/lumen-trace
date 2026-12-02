//! The proxy pass-through gate: per-event latency of an SSE stream on loopback, read directly from the
//! provider and through `lumen-trace proxy`, which forwards, parses and records every call.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use lumen_trace_format::RunMetadata;
use lumen_trace_recorder::Recorder;
use lumen_trace_recorder::proxy::{self, ProxyConfig, Route};

use crate::gates::GateResult;
use crate::stats::{Summary, ms};
use crate::workload::Rng;

/// The provider waits this long between events: tokens arrive tens of milliseconds apart in practice, so
/// latency is measured on an idle path, not on a queue a back-to-back burst would build up.
const EVENT_GAP: Duration = Duration::from_micros(500);
const TIMESTAMP_DIGITS: usize = 12;

/// One `OpenAI` chat chunk of exactly `size` bytes whose content starts with the send time, in
/// nanoseconds since `origin`, as `TIMESTAMP_DIGITS` digits.
fn event(size: usize, sent_ns: u128) -> Vec<u8> {
    let head =
        format!("data: {{\"choices\":[{{\"delta\":{{\"content\":\"{sent_ns:0TIMESTAMP_DIGITS$}");
    let tail = "\"}}]}\n\n";
    let pad = size.saturating_sub(head.len() + tail.len());
    let mut bytes = head.into_bytes();
    bytes.extend(std::iter::repeat_n(b'x', pad));
    bytes.extend_from_slice(tail.as_bytes());
    bytes
}

/// A provider that answers every request with one SSE event per entry of `sizes`, `EVENT_GAP` apart.
fn start_provider(sizes: Arc<Vec<usize>>, origin: Instant) -> std::io::Result<SocketAddr> {
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let addr = listener.local_addr()?;
    thread::spawn(move || {
        for stream in listener.incoming().flatten() {
            let sizes = Arc::clone(&sizes);
            thread::spawn(move || {
                let _ = stream_events(stream, &sizes, origin);
            });
        }
    });
    Ok(addr)
}

fn stream_events(mut stream: TcpStream, sizes: &[usize], origin: Instant) -> std::io::Result<()> {
    stream.set_nodelay(true)?;
    let mut reader = BufReader::new(stream.try_clone()?);
    let mut length = 0;
    loop {
        let mut line = String::new();
        reader.read_line(&mut line)?;
        if let Some(value) = line.to_ascii_lowercase().strip_prefix("content-length:") {
            length = value.trim().parse().unwrap_or(0);
        }
        if line == "\r\n" || line.is_empty() {
            break;
        }
    }
    reader.read_exact(&mut vec![0; length])?;
    stream.write_all(
        b"HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\nconnection: close\r\n\r\n",
    )?;
    for &size in sizes {
        thread::sleep(EVENT_GAP);
        stream.write_all(&event(size, origin.elapsed().as_nanos()))?;
    }
    Ok(())
}

/// Decodes `Transfer-Encoding: chunked` incrementally (the proxy's framing; the provider's is raw).
#[derive(Default)]
struct Dechunker {
    size_line: Vec<u8>,
    remaining: usize,
    skip_crlf: usize,
}

impl Dechunker {
    fn feed(&mut self, mut input: &[u8], out: &mut Vec<u8>) {
        while !input.is_empty() {
            if self.skip_crlf > 0 {
                let n = self.skip_crlf.min(input.len());
                self.skip_crlf -= n;
                input = &input[n..];
            } else if self.remaining > 0 {
                let n = self.remaining.min(input.len());
                out.extend_from_slice(&input[..n]);
                self.remaining -= n;
                input = &input[n..];
                if self.remaining == 0 {
                    self.skip_crlf = 2;
                }
            } else {
                let byte = input[0];
                input = &input[1..];
                if byte == b'\n' {
                    let line = String::from_utf8_lossy(&self.size_line);
                    let hex = line.trim().split(';').next().unwrap_or("0");
                    self.remaining = usize::from_str_radix(hex, 16).unwrap_or(0);
                    self.size_line.clear();
                } else {
                    self.size_line.push(byte);
                }
            }
        }
    }
}

/// Streams one completion from `addr` and returns each event's latency from send to complete receipt.
fn measure_stream(addr: SocketAddr, path: &str, origin: Instant) -> std::io::Result<Vec<Duration>> {
    let mut stream = TcpStream::connect(addr)?;
    stream.set_nodelay(true)?;
    let body = r#"{"model":"gpt-gate","stream":true,"messages":[{"role":"user","content":"go"}]}"#;
    write!(
        stream,
        "POST {path} HTTP/1.1\r\nhost: gate\r\nauthorization: Bearer sk-gate\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
        body.len()
    )?;
    let mut raw = Vec::new();
    let mut decoded = Vec::new();
    let mut head_done = false;
    let mut chunked = None;
    let mut latencies = Vec::new();
    let mut read = vec![0; 64 * 1024];
    loop {
        let n = stream.read(&mut read)?;
        let arrived_ns = origin.elapsed().as_nanos();
        if n == 0 {
            break;
        }
        if head_done {
            match chunked.as_mut() {
                Some(dechunker) => Dechunker::feed(dechunker, &read[..n], &mut decoded),
                None => decoded.extend_from_slice(&read[..n]),
            }
        } else {
            raw.extend_from_slice(&read[..n]);
            if let Some(end) = raw.windows(4).position(|w| w == b"\r\n\r\n") {
                let head = String::from_utf8_lossy(&raw[..end]).to_ascii_lowercase();
                if !head.starts_with("http/1.1 200") {
                    return Err(std::io::Error::other(format!(
                        "unexpected response: {head}"
                    )));
                }
                head_done = true;
                let rest = raw[end + 4..].to_vec();
                if head.contains("transfer-encoding: chunked") {
                    let mut dechunker = Dechunker::default();
                    dechunker.feed(&rest, &mut decoded);
                    chunked = Some(dechunker);
                } else {
                    decoded.extend_from_slice(&rest);
                }
            }
        }
        // Every complete event in what has arrived so far.
        while let Some(end) = decoded.windows(2).position(|w| w == b"\n\n") {
            let marker = b"\"content\":\"";
            if let Some(at) = decoded[..end]
                .windows(marker.len())
                .position(|w| w == marker)
            {
                let digits = &decoded[at + marker.len()..at + marker.len() + TIMESTAMP_DIGITS];
                let sent_ns: u128 = std::str::from_utf8(digits)
                    .ok()
                    .and_then(|d| d.parse().ok())
                    .ok_or_else(|| std::io::Error::other("corrupt event"))?;
                latencies.push(Duration::from_nanos(
                    u64::try_from(arrived_ns.saturating_sub(sent_ns)).unwrap_or(u64::MAX),
                ));
            }
            decoded.drain(..end + 2);
        }
    }
    Ok(latencies)
}

/// Gate: proxy pass-through overhead. A loopback provider streams 1,000 events of 64 B-4 KB; the same
/// client reads the stream directly and through the proxy (recording into a `.trace`), alternating, and
/// the gate compares the p99 latency of the two.
pub fn proxy_pass_through(
    dir: &std::path::Path,
    rounds: usize,
) -> Result<GateResult, Box<dyn std::error::Error>> {
    let mut rng = Rng::new(0x55E0);
    let sizes: Arc<Vec<usize>> = Arc::new((0..1_000).map(|_| rng.range(64, 4_096)).collect());
    let origin = Instant::now();
    let provider = start_provider(Arc::clone(&sizes), origin)?;

    let archive = dir.join("pass-through.trace");
    let recorder = Recorder::open(
        &archive,
        &RunMetadata {
            run_id: "run-gate".to_owned(),
            agent_name: "gate".to_owned(),
            created_at_ms: 0,
            parent_run_id: None,
            fork_step_index: None,
        },
        None,
    )?;
    // The proxy gets its own runtime, as in `lumen-trace proxy`; the client is plain blocking I/O.
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    let listener = runtime.block_on(tokio::net::TcpListener::bind("127.0.0.1:0"))?;
    let proxy_addr = listener.local_addr()?;
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let config = ProxyConfig {
        routes: vec![Route::new("openai", &format!("http://{provider}"))?],
        ..ProxyConfig::default()
    };
    runtime.spawn(proxy::serve(listener, config, recorder.handle(), async {
        let _ = stopped.await;
    }));

    let mut direct = Vec::new();
    let mut proxied = Vec::new();
    for round in 0..=rounds {
        let d = measure_stream(provider, "/v1/chat/completions", origin)?;
        let p = measure_stream(proxy_addr, "/openai/v1/chat/completions", origin)?;
        if d.len() != sizes.len() || p.len() != sizes.len() {
            return Err(format!(
                "expected {} events, got {} direct and {} proxied",
                sizes.len(),
                d.len(),
                p.len()
            )
            .into());
        }
        if round > 0 {
            direct.extend(d);
            proxied.extend(p);
        }
    }
    let _ = stop.send(());
    drop(runtime);
    let report = recorder
        .close(Duration::from_secs(10))
        .ok_or("the recorder did not drain")?;
    if report.steps_written != rounds as u64 + 1 || report.steps_failed > 0 {
        return Err(format!("expected every proxied call recorded, got {report:?}").into());
    }

    let direct = Summary::of(&mut direct);
    let proxied = Summary::of(&mut proxied);
    let added = |a: Duration, b: Duration| ms(a) - ms(b);
    Ok(GateResult::new(
        "Proxy pass-through overhead",
        format!(
            "1,000 SSE events of 64 B-4 KB ({:.2} MB) on loopback, direct vs through `lumen-trace proxy` recording a .trace, {rounds} rounds each",
            sizes.iter().sum::<usize>() as f64 / 1e6
        ),
        "added p99 ms per event",
        added(proxied.p99, direct.p99),
        0.4,
        format!(
            "p99 {:.3} ms through the proxy vs {:.3} ms direct; p50 {:.3} vs {:.3} ms (added {:.3}); {} events each",
            ms(proxied.p99),
            ms(direct.p99),
            ms(proxied.p50),
            ms(direct.p50),
            added(proxied.p50, direct.p50),
            direct.samples
        ),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn events_have_the_requested_size_and_carry_their_send_time() {
        for size in [64, 777, 4_096] {
            let bytes = event(size, 123_456_789);
            assert_eq!(bytes.len(), size);
            let json = std::str::from_utf8(&bytes[6..size - 2]).expect("utf-8");
            let value: serde_json::Value = serde_json::from_str(json).expect("valid chunk");
            let content = value["choices"][0]["delta"]["content"]
                .as_str()
                .expect("content");
            assert!(content.starts_with("000123456789"), "{content}");
        }
    }

    #[test]
    fn dechunker_reassembles_arbitrary_splits() {
        let framed = b"5\r\nhello\r\n7;ext=1\r\n, world\r\n0\r\n\r\n";
        for split in 0..framed.len() {
            let mut out = Vec::new();
            let mut d = Dechunker::default();
            d.feed(&framed[..split], &mut out);
            d.feed(&framed[split..], &mut out);
            assert_eq!(out, b"hello, world", "split {split}");
        }
    }

    /// The gate end to end in a debug build: every event arrives through both paths and every proxied
    /// call is recorded. Timing is only judged in release builds by `mise run gates`.
    #[test]
    fn pass_through_gate_runs_end_to_end() {
        let dir = tempfile::tempdir().expect("tempdir");
        let result = proxy_pass_through(dir.path(), 1).expect("gate runs");
        assert!(result.measured.is_finite(), "{result:?}");
    }
}

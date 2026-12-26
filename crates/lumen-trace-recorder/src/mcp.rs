//! `lumen-trace mcp -- <command>`: runs a stdio MCP server as a child process and relays its traffic
//! byte for byte, recording every completed request into a `.trace` archive.
//!
//! An MCP client opts in by launching `lumen-trace mcp --archive session.trace -- npx my-server` where it
//! launched `npx my-server`. stdio transport frames each JSON-RPC message as one line; the relay forwards
//! every line unchanged, observes it, and leaves the server's stderr attached to the client's.
//!
//! The relay stands in for the server, so the client's shutdown sequence reaches the server unchanged:
//! closing the relay's stdin closes the server's, and a termination signal sent to the relay is forwarded
//! to the server (after closing its stdin), which is killed if it is still running once the grace period
//! has passed. Requests still unanswered when the session ends are recorded as such.

use std::io::{self, BufRead, BufReader, Read, Write};
use std::path::Path;
use std::process::{Child, ChildStdin, Command, ExitStatus, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, mpsc};
use std::thread;
use std::time::{Duration, Instant};

use lumen_trace_format::{SpanLink, StepInput, StepKind};
use lumen_trace_proxy::{CompletedMcpSpan, McpTap, RpcInitiator, UnansweredMcpRequest};
use serde_json::{Map, Value, json};

use crate::recorder::{RecorderHandle, now_ms};

/// How a relayed session ended.
#[derive(Debug)]
pub struct RelayOutcome {
    /// The server's exit status.
    pub status: ExitStatus,
    /// Requests the session ended without an answer to; each is recorded with `"unanswered": true`.
    pub unanswered: usize,
    /// The first termination signal the relay forwarded to the server, if any.
    pub forwarded_signal: Option<i32>,
}

/// How to run a relayed session.
#[derive(Debug, Clone)]
pub struct RelayOptions {
    /// Server name in recorded steps (`mcp://NAME`); without one, the name the server reports in its
    /// `initialize` response, or else the command's file name.
    pub server_name: Option<String>,
    /// How long the server has to exit after a termination signal before it is killed.
    pub kill_after: Duration,
}

impl Default for RelayOptions {
    fn default() -> Self {
        Self {
            server_name: None,
            kill_after: Duration::from_secs(5),
        }
    }
}

/// One MCP session being recorded, over stdio or Streamable HTTP: correlates requests with their answers
/// and records each completed request as a step.
pub(crate) struct McpSession {
    tap: McpTap,
    server_name: String,
    /// Whether `server_name` was given by the user and must not follow `serverInfo.name`.
    name_given: bool,
    recorder: Option<RecorderHandle>,
}

/// A session nobody finished, such as one whose client hung up, still records what it leaves unanswered.
impl Drop for McpSession {
    fn drop(&mut self) {
        self.finish(now_ms());
    }
}

impl McpSession {
    pub(crate) fn new(
        server_name: Option<String>,
        fallback_name: String,
        recorder: RecorderHandle,
    ) -> Self {
        Self {
            tap: McpTap::new(),
            name_given: server_name.is_some(),
            server_name: server_name.unwrap_or(fallback_name),
            recorder: Some(recorder),
        }
    }

    /// Observes one JSON-RPC message (or batch) sent at `at`; text that is not JSON-RPC (a server logging
    /// to stdout by mistake) is ignored.
    pub(crate) fn observe(&mut self, text: &str, from_client: bool, at: i64) {
        if text.trim().is_empty() {
            return;
        }
        let spans = if from_client {
            self.tap.observe_client_message(text, at)
        } else {
            self.tap.observe_server_message(text, at)
        };
        for span in spans.unwrap_or_default() {
            if span.initiator == RpcInitiator::Client
                && span.method == "initialize"
                && !self.name_given
                && let Some(name) = span
                    .response
                    .pointer("/result/serverInfo/name")
                    .and_then(Value::as_str)
                    .filter(|name| !name.is_empty())
            {
                name.clone_into(&mut self.server_name);
            }
            if let Some(recorder) = &self.recorder {
                recorder.record(step_for(&span, &self.server_name));
            }
        }
    }

    /// Records the client's requests in the message `sent` that are still waiting for an answer with
    /// `response`, because the exchange that carried them ended at `ended_at_ms` and cannot bring one.
    pub(crate) fn fail_requests(&mut self, sent: &str, response: &Value, ended_at_ms: i64) {
        let Some(recorder) = &self.recorder else {
            return;
        };
        for request in self.tap.take_requests_of(sent) {
            recorder.record(unanswered_step_for(
                &request,
                &self.server_name,
                ended_at_ms,
                response.clone(),
            ));
        }
    }

    /// Ends the session at `ended_at_ms`: records every request still waiting for an answer and stops
    /// recording. Returns how many there were.
    pub(crate) fn finish(&mut self, ended_at_ms: i64) -> usize {
        let unanswered = self.tap.take_unanswered();
        let count = unanswered.len();
        if let Some(recorder) = self.recorder.take() {
            for request in unanswered {
                recorder.record(unanswered_step_for(
                    &request,
                    &self.server_name,
                    ended_at_ms,
                    json!({ "unanswered": true }),
                ));
            }
        }
        count
    }
}

/// Spawns `command` with piped stdin and stdout and relays `client_in` to it and its output to
/// `client_out` until it exits.
///
/// Returns when the server has exited and its output has been relayed. The client's side of the session
/// ends by closing `client_in`, which closes the server's stdin, as MCP's stdio transport specifies. A
/// signal number received on `terminate` (the relay's own SIGTERM, SIGINT or SIGHUP) closes the server's
/// stdin and is sent on to the server; a second one, or `kill_after` without the server exiting, kills it.
pub fn relay(
    mut command: Command,
    client_in: impl Read + Send + 'static,
    client_out: impl Write + Send + 'static,
    recorder: RecorderHandle,
    options: RelayOptions,
    terminate: mpsc::Receiver<i32>,
) -> io::Result<RelayOutcome> {
    let fallback_name = Path::new(command.get_program())
        .file_stem()
        .map_or_else(|| "server".to_owned(), |s| s.to_string_lossy().into_owned());
    let mut child = command
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()?;
    let server_in = Arc::new(Mutex::new(child.stdin.take()));
    let server_out = child.stdout.take().expect("stdout is piped");
    let child = Arc::new(Mutex::new(child));
    let session = Arc::new(Mutex::new(McpSession::new(
        options.server_name,
        fallback_name,
        recorder,
    )));

    // Each direction observes a message before forwarding it, so a reply can never be observed ahead
    // of the request it answers.
    let to_server = Arc::clone(&session);
    let stdin_slot = Arc::clone(&server_in);
    thread::Builder::new()
        .name("mcp-client-to-server".to_owned())
        .spawn(move || {
            for_each_line(client_in, |line| {
                observe_line(&to_server, line, true);
                match lock(&stdin_slot).as_mut() {
                    Some(server_in) => {
                        server_in.write_all(line)?;
                        server_in.flush()
                    }
                    None => Err(io::ErrorKind::BrokenPipe.into()),
                }
            });
            // Closing the server's stdin tells it the client is done.
            lock(&stdin_slot).take();
        })?;
    let to_client = Arc::clone(&session);
    let server_output = thread::Builder::new()
        .name("mcp-server-to-client".to_owned())
        .spawn(move || {
            let mut client_out = client_out;
            for_each_line(server_out, |line| {
                observe_line(&to_client, line, false);
                client_out.write_all(line)?;
                client_out.flush()
            });
        })?;
    let exited = Arc::new(AtomicBool::new(false));
    let shutdown = {
        let (child, exited) = (Arc::clone(&child), Arc::clone(&exited));
        thread::Builder::new()
            .name("mcp-shutdown".to_owned())
            .spawn(move || {
                shut_down_on_signal(&terminate, &child, &server_in, &exited, options.kill_after)
            })?
    };

    let _ = server_output.join();
    let status = loop {
        if let Some(status) = lock(&child).try_wait()? {
            break status;
        }
        thread::sleep(Duration::from_millis(10));
    };
    exited.store(true, Ordering::Release);
    let forwarded_signal = shutdown.join().unwrap_or(None);
    // The client-to-server thread may stay blocked reading a client that keeps its end open; finishing
    // the session releases its recorder handle so it cannot keep the archive writer alive.
    let unanswered = lock(&session).finish(now_ms());
    Ok(RelayOutcome {
        status,
        unanswered,
        forwarded_signal,
    })
}

/// Waits for termination signals until the server has exited; returns the first one forwarded.
fn shut_down_on_signal(
    terminate: &mpsc::Receiver<i32>,
    child: &Mutex<Child>,
    server_in: &Mutex<Option<ChildStdin>>,
    exited: &AtomicBool,
    kill_after: Duration,
) -> Option<i32> {
    let mut first: Option<(i32, Instant)> = None;
    let mut killed = false;
    let mut senders_gone = false;
    while !exited.load(Ordering::Acquire) {
        let received = if senders_gone {
            thread::sleep(Duration::from_millis(20));
            Err(mpsc::RecvTimeoutError::Timeout)
        } else {
            terminate.recv_timeout(Duration::from_millis(20))
        };
        match received {
            Ok(signal) if first.is_none() => {
                first = Some((signal, Instant::now()));
                // The server may be writing to a pipe nobody reads any more; don't wait on its lock.
                if let Ok(mut slot) = server_in.try_lock() {
                    slot.take();
                }
                signal_child(child, Some(signal));
            }
            Ok(_) => signal_child(child, None),
            Err(mpsc::RecvTimeoutError::Disconnected) => senders_gone = true,
            Err(mpsc::RecvTimeoutError::Timeout) => {}
        }
        if let Some((_, at)) = first
            && !killed
            && at.elapsed() >= kill_after
        {
            signal_child(child, None);
            killed = true;
        }
        if senders_gone && first.is_none() {
            return None;
        }
    }
    first.map(|(signal, _)| signal)
}

/// Sends `signal` to the server, or kills it when `signal` is `None`, unless it has already exited (so a
/// reused process id is never signalled).
fn signal_child(child: &Mutex<Child>, signal: Option<i32>) {
    let mut child = lock(child);
    if !matches!(child.try_wait(), Ok(None)) {
        return;
    }
    match signal {
        #[cfg(unix)]
        Some(number) => {
            use nix::sys::signal::{Signal, kill};
            use nix::unistd::Pid;
            if let (Ok(signal), Ok(pid)) = (Signal::try_from(number), i32::try_from(child.id())) {
                let _ = kill(Pid::from_raw(pid), signal);
            }
        }
        _ => {
            let _ = child.kill();
        }
    }
}

fn observe_line(session: &Mutex<McpSession>, line: &[u8], from_client: bool) {
    if let Ok(text) = std::str::from_utf8(trim_line_end(line)) {
        lock(session).observe(text, from_client, now_ms());
    }
}

/// Reads `input` one `\n`-terminated line at a time (the last may be unterminated) until end of input,
/// a read error, or `forward` failing because the other side is gone.
fn for_each_line(input: impl Read, mut forward: impl FnMut(&[u8]) -> io::Result<()>) {
    let mut reader = BufReader::new(input);
    let mut line = Vec::new();
    loop {
        line.clear();
        match reader.read_until(b'\n', &mut line) {
            Ok(0) | Err(_) => return,
            Ok(_) => {
                if forward(&line).is_err() {
                    return;
                }
            }
        }
    }
}

pub(crate) fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

fn trim_line_end(line: &[u8]) -> &[u8] {
    let line = line.strip_suffix(b"\n").unwrap_or(line);
    line.strip_suffix(b"\r").unwrap_or(line)
}

/// A step's kind and name for an MCP request, and the request as recorded: `method` and `params`
/// without `params._meta`.
///
/// The JSON-RPC `id` and `params._meta` (progress tokens) differ between runs of the same call, so leaving
/// them out keeps cassette keys stable across recordings.
pub(crate) fn describe_request(
    initiator: RpcInitiator,
    method: &str,
    params: Option<&Value>,
) -> (StepKind, String, Value) {
    let mut params = params.cloned();
    if let Some(Value::Object(fields)) = params.as_mut() {
        fields.shift_remove("_meta");
    }
    let target = |key: &str| {
        params
            .as_ref()
            .and_then(|p| p.get(key))
            .and_then(Value::as_str)
            .map_or_else(|| method.to_owned(), |value| format!("{method}:{value}"))
    };
    let (kind, name) = match (initiator, method) {
        (RpcInitiator::Client, "tools/call") => (StepKind::McpToolCall, target("name")),
        (RpcInitiator::Client, "resources/read") => (StepKind::McpResourceRead, target("uri")),
        (RpcInitiator::Client, "prompts/get") => (StepKind::McpRequest, target("name")),
        (RpcInitiator::Client, _) => (StepKind::McpRequest, method.to_owned()),
        (RpcInitiator::Server, _) => (StepKind::McpRequest, format!("{method} (server request)")),
    };
    let mut request = Map::new();
    request.insert("method".to_owned(), Value::from(method));
    if let Some(params) = params {
        request.insert("params".to_owned(), params);
    }
    (kind, name, Value::Object(request))
}

/// The span a W3C `traceparent` (`00-{trace id}-{span id}-{flags}`) names as the caller.
pub(crate) fn caller_span(traceparent: &str) -> SpanLink {
    let parent = traceparent
        .split('-')
        .nth(2)
        .filter(|id| {
            id.len() == 16
                && id.bytes().all(|b| b.is_ascii_hexdigit())
                && id.bytes().any(|b| b != b'0')
        })
        .map(str::to_ascii_lowercase);
    SpanLink {
        span_id: None,
        parent_span_id: parent,
    }
}

/// The caller's span, which instrumented MCP clients pass on in `params._meta`.
fn caller_of(request: &Value) -> SpanLink {
    request
        .pointer("/params/_meta/traceparent")
        .and_then(Value::as_str)
        .map_or_else(SpanLink::default, caller_span)
}

fn mcp_step(
    (kind, name, request_json): (StepKind, String, Value),
    server_name: &str,
    started_at_ms: i64,
    duration_ms: u32,
    response_json: Value,
    span: SpanLink,
) -> StepInput {
    StepInput {
        step_index: 0,
        kind,
        name,
        model_or_server: format!("mcp://{server_name}"),
        started_at_ms,
        duration_ms,
        ttft_ms: None,
        input_tokens: 0,
        output_tokens: 0,
        cost_microdollars: 0,
        replayed_from_cassette: false,
        request_json,
        response_json,
        span,
    }
}

/// The step a completed request becomes: the request as [`describe_request`] records it, and the
/// response's `result` or `error`, or `{"cancelled": true}` with the reason given, if any.
pub(crate) fn step_for(span: &CompletedMcpSpan, server_name: &str) -> StepInput {
    let mut response = Map::new();
    if span.cancelled {
        response.insert("cancelled".to_owned(), Value::Bool(true));
        if let Some(reason) = span.response.pointer("/params/reason") {
            response.insert("reason".to_owned(), reason.clone());
        }
    }
    for key in ["result", "error"] {
        if let Some(value) = span.response.get(key) {
            response.insert(key.to_owned(), value.clone());
        }
    }
    mcp_step(
        describe_request(span.initiator, &span.method, span.request.get("params")),
        server_name,
        span.started_at_ms,
        span.duration_ms,
        Value::Object(response),
        caller_of(&span.request),
    )
}

/// The step a request becomes when it can no longer be answered as of `ended_at_ms`; `response` says why.
fn unanswered_step_for(
    request: &UnansweredMcpRequest,
    server_name: &str,
    ended_at_ms: i64,
    response: Value,
) -> StepInput {
    mcp_step(
        describe_request(
            request.initiator,
            &request.method,
            request.request.get("params"),
        ),
        server_name,
        request.started_at_ms,
        u32::try_from(ended_at_ms.saturating_sub(request.started_at_ms)).unwrap_or(u32::MAX),
        response,
        caller_of(&request.request),
    )
}

#[cfg(test)]
mod tests {
    #[cfg(unix)]
    use std::os::unix::process::ExitStatusExt;

    use lumen_trace_format::RunMetadata;
    use serde_json::json;

    use super::*;
    use crate::Recorder;

    fn span(initiator: RpcInitiator, request: Value, response: Value) -> CompletedMcpSpan {
        CompletedMcpSpan {
            rpc_id: request["id"].clone(),
            initiator,
            method: request["method"].as_str().expect("method").to_owned(),
            started_at_ms: 10,
            duration_ms: 5,
            is_error: response.get("error").is_some(),
            cancelled: false,
            request,
            response,
        }
    }

    #[test]
    fn steps_drop_transport_fields_and_name_the_target() {
        let step = step_for(
            &span(
                RpcInitiator::Client,
                json!({"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":"read_file","arguments":{"path":"a"},"_meta":{"progressToken":7}}}),
                json!({"jsonrpc":"2.0","id":7,"result":{"content":[]}}),
            ),
            "fs",
        );
        assert_eq!(step.kind, StepKind::McpToolCall);
        assert_eq!(step.name, "tools/call:read_file");
        assert_eq!(step.model_or_server, "mcp://fs");
        assert_eq!(
            step.request_json,
            json!({"method":"tools/call","params":{"name":"read_file","arguments":{"path":"a"}}})
        );
        assert_eq!(step.response_json, json!({"result":{"content":[]}}));

        let traced = step_for(
            &span(
                RpcInitiator::Client,
                json!({"id":9,"method":"tools/list","params":{"_meta":{"traceparent":"00-4bf92f3577b34da6a3ce929d0e0e4736-00F067AA0BA902B7-01"}}}),
                json!({"id":9,"result":{}}),
            ),
            "fs",
        );
        assert_eq!(
            traced.span.parent_span_id.as_deref(),
            Some("00f067aa0ba902b7")
        );
        assert_eq!(
            traced.request_json,
            json!({"method":"tools/list","params":{}})
        );
        for bad in [
            "",
            "00-x-y-z",
            "00-0-0000000000000000-01",
            "00-a-00f067aa0ba902b-01",
        ] {
            assert_eq!(caller_span(bad), SpanLink::default(), "{bad}");
        }

        let mut given_up = span(
            RpcInitiator::Client,
            json!({"id":8,"method":"tools/call","params":{"name":"slow"}}),
            json!({"method":"notifications/cancelled","params":{"requestId":8,"reason":"timed out"}}),
        );
        given_up.cancelled = true;
        assert_eq!(
            step_for(&given_up, "fs").response_json,
            json!({"cancelled": true, "reason": "timed out"})
        );

        let read = step_for(
            &span(
                RpcInitiator::Client,
                json!({"id":"r","method":"resources/read","params":{"uri":"file:///x"}}),
                json!({"id":"r","error":{"code":-1,"message":"no"}}),
            ),
            "fs",
        );
        assert_eq!(read.kind, StepKind::McpResourceRead);
        assert_eq!(read.name, "resources/read:file:///x");
        assert_eq!(
            read.response_json,
            json!({"error":{"code":-1,"message":"no"}})
        );

        let list = step_for(
            &span(
                RpcInitiator::Client,
                json!({"id":1,"method":"tools/list"}),
                json!({"id":1,"result":{}}),
            ),
            "fs",
        );
        assert_eq!(
            (list.kind, list.name.as_str()),
            (StepKind::McpRequest, "tools/list")
        );
        assert_eq!(list.request_json, json!({"method":"tools/list"}));

        let sampling = step_for(
            &span(
                RpcInitiator::Server,
                json!({"id":1,"method":"sampling/createMessage","params":{}}),
                json!({"id":1,"result":{}}),
            ),
            "fs",
        );
        assert_eq!(sampling.name, "sampling/createMessage (server request)");
    }

    #[test]
    fn lines_are_framed_on_newlines_and_the_last_may_be_unterminated() {
        let mut lines = Vec::new();
        for_each_line(&b"{\"a\":1}\r\n\n{\"b\":2}"[..], |line| {
            lines.push(line.to_vec());
            Ok(())
        });
        assert_eq!(
            lines,
            [
                b"{\"a\":1}\r\n".to_vec(),
                b"\n".to_vec(),
                b"{\"b\":2}".to_vec()
            ]
        );
        assert_eq!(trim_line_end(&lines[0]), b"{\"a\":1}");
    }

    fn recorder_at(dir: &Path) -> (Recorder, std::path::PathBuf) {
        let path = dir.join("t.trace");
        let recorder = Recorder::open(
            &path,
            &RunMetadata {
                run_id: "r".to_owned(),
                agent_name: "a".to_owned(),
                created_at_ms: 0,
                parent_run_id: None,
                fork_step_index: None,
            },
            None,
        )
        .expect("recorder");
        (recorder, path)
    }

    /// A server that reads one request, never answers, and ignores its stdin closing: only the forwarded
    /// signal ends it, and the request is recorded as unanswered.
    #[cfg(unix)]
    #[test]
    fn a_forwarded_signal_stops_the_server_and_unanswered_requests_are_recorded() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (recorder, path) = recorder_at(dir.path());
        let (client_reader, mut client_writer) = io::pipe().expect("pipe");
        let (terminate, signals) = mpsc::channel();
        let mut server = Command::new("sh");
        server.args(["-c", "read line; exec sleep 30"]);
        let handle = recorder.handle();
        let relay_thread = thread::spawn(move || {
            relay(
                server,
                client_reader,
                io::sink(),
                handle,
                RelayOptions {
                    server_name: Some("slow".to_owned()),
                    kill_after: Duration::from_secs(5),
                },
                signals,
            )
        });
        client_writer
            .write_all(
                b"{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"tools/call\",\"params\":{\"name\":\"wait\"}}\n",
            )
            .expect("request");
        thread::sleep(Duration::from_millis(200));
        let sent = Instant::now();
        terminate.send(15).expect("signal");
        let outcome = relay_thread.join().expect("join").expect("relay");
        assert!(
            sent.elapsed() < Duration::from_secs(4),
            "SIGTERM, not the kill timer, ended it"
        );
        assert_eq!(outcome.status.signal(), Some(15));
        assert_eq!(outcome.forwarded_signal, Some(15));
        assert_eq!(outcome.unanswered, 1);
        drop(client_writer);
        recorder.close(Duration::from_secs(5)).expect("closed");
        let steps = lumen_trace_format::TraceArchive::open(&path)
            .expect("open")
            .list_steps("r")
            .expect("steps");
        assert_eq!(steps.len(), 1);
        assert_eq!(steps[0].name, "tools/call:wait");
        assert_eq!(steps[0].model_or_server, "mcp://slow");
        let archive = lumen_trace_format::TraceArchive::open(&path).expect("open");
        let exported = archive.export_runs().expect("export");
        assert_eq!(exported[0].steps[0].response, json!({ "unanswered": true }));
    }

    /// A server that ignores SIGTERM is killed once the grace period runs out.
    #[cfg(unix)]
    #[test]
    fn a_server_that_ignores_the_signal_is_killed_after_the_grace_period() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (recorder, _) = recorder_at(dir.path());
        let (client_reader, client_writer) = io::pipe().expect("pipe");
        let (terminate, signals) = mpsc::channel();
        let mut server = Command::new("sh");
        server.args(["-c", "trap '' TERM; while :; do sleep 0.05; done"]);
        let handle = recorder.handle();
        let started = Instant::now();
        let relay_thread = thread::spawn(move || {
            relay(
                server,
                client_reader,
                io::sink(),
                handle,
                RelayOptions {
                    server_name: None,
                    kill_after: Duration::from_millis(300),
                },
                signals,
            )
        });
        thread::sleep(Duration::from_millis(200));
        terminate.send(15).expect("signal");
        let outcome = relay_thread.join().expect("join").expect("relay");
        assert_eq!(outcome.status.signal(), Some(9));
        assert!(started.elapsed() < Duration::from_secs(5));
        drop(client_writer);
        recorder.close(Duration::from_secs(5)).expect("closed");
    }
}

//! `lumen-trace mcp -- <command>`: runs a stdio MCP server as a child process and relays its traffic
//! byte for byte, recording every completed request into a `.trace` archive.
//!
//! An MCP client opts in by launching `lumen-trace mcp --archive session.trace -- npx my-server` where it
//! launched `npx my-server`. stdio transport frames each JSON-RPC message as one line; the relay forwards
//! every line unchanged, observes it, and leaves the server's stderr attached to the client's.

use std::io::{self, BufRead, BufReader, Read, Write};
use std::path::Path;
use std::process::{Command, ExitStatus, Stdio};
use std::sync::{Arc, Mutex, PoisonError};
use std::thread;

use lumen_trace_format::{StepInput, StepKind};
use lumen_trace_proxy::{CompletedMcpSpan, McpTap, RpcInitiator};
use serde_json::{Map, Value};

use crate::recorder::{RecorderHandle, now_ms};

/// How a relayed session ended.
#[derive(Debug)]
pub struct RelayOutcome {
    /// The server's exit status.
    pub status: ExitStatus,
    /// Requests the session ended without an answer to; they are not recorded.
    pub unanswered: usize,
}

struct Session {
    tap: McpTap,
    server_name: String,
    /// Whether `server_name` was given by the user and must not follow `serverInfo.name`.
    name_given: bool,
    recorder: Option<RecorderHandle>,
}

impl Session {
    /// Observes one framed message; lines that are not JSON-RPC (a server logging to stdout by mistake)
    /// are relayed but not recorded.
    fn observe(&mut self, line: &[u8], from_client: bool) {
        let Ok(text) = std::str::from_utf8(trim_line_end(line)) else {
            return;
        };
        if text.trim().is_empty() {
            return;
        }
        let at = now_ms();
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
                recorder.record(step_for(span, &self.server_name));
            }
        }
    }
}

/// Spawns `command` with piped stdin and stdout and relays `client_in` to it and its output to
/// `client_out` until it exits. Steps are named `mcp://{server_name}`; without one, the name the server
/// reports in its `initialize` response, or else the command's file name.
///
/// Returns when the server has exited and its output has been relayed. The client's side of the session
/// ends by closing `client_in`, which closes the server's stdin, as MCP's stdio transport specifies.
pub fn relay(
    mut command: Command,
    client_in: impl Read + Send + 'static,
    client_out: impl Write + Send + 'static,
    recorder: RecorderHandle,
    server_name: Option<String>,
) -> io::Result<RelayOutcome> {
    let fallback_name = Path::new(command.get_program())
        .file_stem()
        .map_or_else(|| "server".to_owned(), |s| s.to_string_lossy().into_owned());
    let mut child = command
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()?;
    let mut server_in = child.stdin.take().expect("stdin is piped");
    let server_out = child.stdout.take().expect("stdout is piped");
    let session = Arc::new(Mutex::new(Session {
        tap: McpTap::new(),
        name_given: server_name.is_some(),
        server_name: server_name.unwrap_or(fallback_name),
        recorder: Some(recorder),
    }));

    // Each direction observes a message before forwarding it, so a reply can never be observed ahead
    // of the request it answers.
    let to_server = Arc::clone(&session);
    thread::Builder::new()
        .name("mcp-client-to-server".to_owned())
        .spawn(move || {
            for_each_line(client_in, |line| {
                lock(&to_server).observe(line, true);
                server_in.write_all(line)?;
                server_in.flush()
            });
            // Dropping `server_in` closes the server's stdin: the client is done.
        })?;
    let to_client = Arc::clone(&session);
    let server_output = thread::Builder::new()
        .name("mcp-server-to-client".to_owned())
        .spawn(move || {
            let mut client_out = client_out;
            for_each_line(server_out, |line| {
                lock(&to_client).observe(line, false);
                client_out.write_all(line)?;
                client_out.flush()
            });
        })?;

    let _ = server_output.join();
    let status = child.wait()?;
    let mut session = lock(&session);
    // The client-to-server thread may stay blocked reading a client that keeps its end open; it must not
    // keep the archive writer alive.
    session.recorder = None;
    Ok(RelayOutcome {
        status,
        unanswered: session.tap.in_flight_count(),
    })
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

fn lock(session: &Mutex<Session>) -> std::sync::MutexGuard<'_, Session> {
    session.lock().unwrap_or_else(PoisonError::into_inner)
}

fn trim_line_end(line: &[u8]) -> &[u8] {
    let line = line.strip_suffix(b"\n").unwrap_or(line);
    line.strip_suffix(b"\r").unwrap_or(line)
}

/// The step a completed request becomes. The request keeps `method` and `params` and the response its
/// `result` or `error`: the JSON-RPC `id` and `params._meta` (progress tokens) differ between runs of
/// the same call, so leaving them out keeps cassette keys stable across recordings.
fn step_for(span: CompletedMcpSpan, server_name: &str) -> StepInput {
    let mut params = span.request.get("params").cloned();
    if let Some(Value::Object(fields)) = params.as_mut() {
        fields.remove("_meta");
    }
    let target = |key: &str| {
        params
            .as_ref()
            .and_then(|p| p.get(key))
            .and_then(Value::as_str)
            .map_or_else(
                || span.method.clone(),
                |value| format!("{}:{value}", span.method),
            )
    };
    let (kind, name) = match (span.initiator, span.method.as_str()) {
        (RpcInitiator::Client, "tools/call") => (StepKind::McpToolCall, target("name")),
        (RpcInitiator::Client, "resources/read") => (StepKind::McpResourceRead, target("uri")),
        (RpcInitiator::Client, "prompts/get") => (StepKind::McpRequest, target("name")),
        (RpcInitiator::Client, _) => (StepKind::McpRequest, span.method.clone()),
        (RpcInitiator::Server, _) => (
            StepKind::McpRequest,
            format!("{} (server request)", span.method),
        ),
    };
    let mut request = Map::new();
    request.insert("method".to_owned(), Value::from(span.method));
    if let Some(params) = params {
        request.insert("params".to_owned(), params);
    }
    let mut response = Map::new();
    for key in ["result", "error"] {
        if let Some(value) = span.response.get(key) {
            response.insert(key.to_owned(), value.clone());
        }
    }
    StepInput {
        step_index: 0,
        kind,
        name,
        model_or_server: format!("mcp://{server_name}"),
        started_at_ms: span.started_at_ms,
        duration_ms: span.duration_ms,
        ttft_ms: None,
        input_tokens: 0,
        output_tokens: 0,
        cost_microdollars: 0,
        replayed_from_cassette: false,
        request_json: Value::Object(request),
        response_json: Value::Object(response),
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn span(initiator: RpcInitiator, request: Value, response: Value) -> CompletedMcpSpan {
        CompletedMcpSpan {
            rpc_id: request["id"].clone(),
            initiator,
            method: request["method"].as_str().expect("method").to_owned(),
            started_at_ms: 10,
            duration_ms: 5,
            is_error: response.get("error").is_some(),
            request,
            response,
        }
    }

    #[test]
    fn steps_drop_transport_fields_and_name_the_target() {
        let step = step_for(
            span(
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

        let read = step_for(
            span(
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
            span(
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
            span(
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
}

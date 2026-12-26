//! `lumen-trace replay`: answers an agent's model and MCP calls from a recorded run instead of the network.
//!
//! The agent is pointed at this server exactly as it is at `lumen-trace proxy`. A call is answered with the
//! recording of the same call: same kind, model or server, and canonical request, whatever the route and the
//! order it comes in. Each recording answers once, in recorded order among equal calls, so an agent that
//! asked twice and got two answers gets them again. A call without a recording is refused, never forwarded:
//! nothing here opens a connection or reads an API key.

use std::collections::{HashMap, VecDeque};
use std::io;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use http::{HeaderValue, Method, StatusCode, header};
use http_body_util::{BodyExt as _, LengthLimitError, Limited};
use hyper::{Request, Response};
use lumen_trace_format::{
    Redactor, StepKind, StepOutcome, StoredStep, TraceArchive, TraceFormatError,
    compute_cassette_key,
};
use lumen_trace_proxy::RpcInitiator;
use serde_json::{Map, Value, json};
use tokio::net::TcpListener;

use crate::mcp::{describe_request, lock};
use crate::proxy::{
    CallRequest, ProxyBody, RequestBody, bytes_response, json_response, kind_of, model_of,
    otlp_success, serve_connections,
};

/// JSON-RPC error code for a request the recording does not answer (from the range left to servers).
const NOT_RECORDED: i64 = -32_004;

/// Largest request body read.
const MAX_REQUEST_BYTES: usize = 64 * 1024 * 1024;

/// What a replay did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ReplayReport {
    /// Calls answered from the recording.
    pub replayed: usize,
    /// Calls the recording has no answer for.
    pub missed: usize,
    /// Recorded calls the agent did not make.
    pub unplayed: usize,
}

/// A recorded call that can answer one.
struct Recording {
    step_index: u32,
    kind: StepKind,
    name: String,
    target: String,
    request_hash: String,
    response_hash: String,
}

/// The calls of one run that no call has played yet.
pub struct Cassette {
    archive: TraceArchive,
    redactor: Redactor,
    recordings: Vec<Option<Recording>>,
    by_key: HashMap<String, VecDeque<usize>>,
}

impl Cassette {
    /// The calls of `run_id` a client can make over HTTP: model calls the proxy recorded, and MCP requests
    /// by the client. Tools an agent runs itself, and calls known only from spans, are not among them.
    /// Secrets that `redactor` left out of the recording are left out of calls before they are looked up.
    pub fn new(
        archive: TraceArchive,
        run_id: &str,
        redactor: Redactor,
    ) -> Result<Self, TraceFormatError> {
        let mut recordings = Vec::new();
        let mut by_key: HashMap<String, VecDeque<usize>> = HashMap::new();
        for step in archive.list_steps(run_id)? {
            let answers = match step.kind {
                StepKind::LlmCompletion | StepKind::Embedding => step.name.starts_with("POST /"),
                StepKind::McpToolCall | StepKind::McpResourceRead | StepKind::McpRequest => {
                    !step.name.ends_with(" (server request)")
                }
                StepKind::ToolCall | StepKind::SubagentSpawn | StepKind::SystemCheckpoint => false,
            };
            // Nobody saw the end of these answers, so there is nothing to give back.
            let whole = !matches!(
                step.outcome,
                Some(StepOutcome::Cancelled | StepOutcome::Incomplete)
            );
            if answers && whole {
                by_key
                    .entry(step.cassette_key.clone())
                    .or_default()
                    .push_back(recordings.len());
                recordings.push(Some(Recording::from(step)));
            }
        }
        Ok(Self {
            archive,
            redactor,
            recordings,
            by_key,
        })
    }

    /// How many recordings no call has played.
    pub fn unplayed(&self) -> usize {
        self.recordings.iter().flatten().count()
    }

    /// The response recorded for a call, or why there is none.
    fn play(
        &mut self,
        kind: StepKind,
        name: &str,
        target: &str,
        request: &Value,
    ) -> Result<(u32, Value), String> {
        let mut key = compute_cassette_key(kind, target, request);
        // What was recorded without leaving secrets out is found as it was sent.
        let (mut stored_name, mut stored_request) = (name.to_owned(), request.clone());
        if !self.by_key.contains_key(&key) {
            self.redactor.redact_name(&mut stored_name);
            self.redactor.redact_request(&mut stored_request);
            key = compute_cassette_key(kind, target, &stored_request);
        }
        while let Some(idx) = self.by_key.get_mut(&key).and_then(VecDeque::pop_front) {
            let Some(recording) = self.recordings[idx].take() else {
                continue;
            };
            let response = self.payload(&recording.response_hash)?;
            // Archives from before outcomes were stored tell only here.
            let outcome = StepOutcome::of(&response);
            let cut_short = response.get("events").is_some() && has(&response, "upstream_error");
            if matches!(outcome, StepOutcome::Cancelled | StepOutcome::Incomplete)
                || has(&response, "body_truncated")
                || cut_short
            {
                continue;
            }
            return Ok((recording.step_index, response));
        }
        Err(self.explain(kind, &stored_name, target, &stored_request))
    }

    /// The answer to any `initialize` of an MCP server. Its request names the client's version, which may
    /// change without the conversation changing.
    fn play_handshake(&mut self, target: &str) -> Option<(u32, Value)> {
        let idx = self.recordings.iter().position(|r| {
            r.as_ref()
                .is_some_and(|r| r.name == "initialize" && r.target == target)
        })?;
        let recording = self.recordings[idx].take()?;
        let response = self.payload(&recording.response_hash).ok()?;
        Some((recording.step_index, response))
    }

    fn payload(&self, digest: &str) -> Result<Value, String> {
        self.archive
            .get_blob(digest)
            .map_err(|err| err.to_string())?
            .ok_or_else(|| format!("payload `{digest}` is missing"))
            .and_then(|bytes| serde_json::from_slice(&bytes).map_err(|err| err.to_string()))
    }

    /// Why nothing answers a call: where it parts from the recorded call it most likely stands for, the
    /// next unplayed one of the same name.
    fn explain(&self, kind: StepKind, name: &str, target: &str, request: &Value) -> String {
        let next =
            |same: &dyn Fn(&Recording) -> bool| self.recordings.iter().flatten().find(|r| same(r));
        let call = format!("{name} ({target})");
        if let Some(near) = next(&|r| r.kind == kind && r.name == name && r.target == target)
            && let Ok(recorded) = self.payload(&near.request_hash)
        {
            let place = first_difference(&recorded, request).unwrap_or_default();
            return format!(
                "no recording of {call} is left for this request; it departs from recorded step {} at {}",
                near.step_index,
                if place.is_empty() { "the top" } else { &place }
            );
        }
        if let Some(near) = next(&|r| r.kind == kind && r.name == name) {
            return format!(
                "no recording of {call} is left; recorded step {} is the same call to {}",
                near.step_index, near.target
            );
        }
        format!("no recording of {call} is left")
    }
}

impl From<StoredStep> for Recording {
    fn from(step: StoredStep) -> Self {
        Self {
            step_index: step.step_index,
            kind: step.kind,
            name: step.name,
            target: step.model_or_server,
            request_hash: step.request_hash,
            response_hash: step.response_hash,
        }
    }
}

fn has(response: &Value, key: &str) -> bool {
    response.get(key).is_some_and(|v| !v.is_null())
}

/// Where two JSON values first differ, as a path (`messages[2].content`); `None` if they are equal.
fn first_difference(a: &Value, b: &Value) -> Option<String> {
    let below = |step: String, rest: String| match rest.chars().next() {
        None | Some('[') => step + &rest,
        Some(_) => format!("{step}.{rest}"),
    };
    match (a, b) {
        (Value::Object(a), Value::Object(b)) => a
            .iter()
            .find_map(|(key, value)| match b.get(key) {
                Some(other) => first_difference(value, other).map(|rest| below(key.clone(), rest)),
                None => Some(key.clone()),
            })
            .or_else(|| b.keys().find(|key| !a.contains_key(*key)).cloned()),
        (Value::Array(a), Value::Array(b)) => std::iter::zip(a, b)
            .enumerate()
            .find_map(|(i, (a, b))| Some(below(format!("[{i}]"), first_difference(a, b)?)))
            .or_else(|| (a.len() != b.len()).then(|| format!("[{}]", a.len().min(b.len())))),
        // `1.0` and `1` are the same call, as canonical JSON writes them.
        _ => (lumen_trace_format::canonical_json(a) != lumen_trace_format::canonical_json(b))
            .then(String::new),
    }
}

/// Told of every call: a line for the user.
pub type ReplayObserver = Box<dyn Fn(&str) + Send + Sync>;

struct ReplayState {
    cassette: Mutex<Cassette>,
    report: Mutex<ReplayReport>,
    observer: ReplayObserver,
}

impl ReplayState {
    fn count(&self, replayed: bool, line: &str) {
        let mut report = lock(&self.report);
        if replayed {
            report.replayed += 1;
        } else {
            report.missed += 1;
        }
        drop(report);
        (self.observer)(line);
    }
}

/// Answers calls on `listener` from `cassette` until `shutdown` resolves.
pub async fn serve(
    listener: TcpListener,
    cassette: Cassette,
    observer: ReplayObserver,
    shutdown: impl Future<Output = ()>,
) -> io::Result<ReplayReport> {
    let state = Arc::new(ReplayState {
        cassette: Mutex::new(cassette),
        report: Mutex::default(),
        observer,
    });
    let handler = {
        let state = Arc::clone(&state);
        move |request| handle(Arc::clone(&state), request)
    };
    serve_connections(listener, shutdown, Duration::from_secs(5), handler).await;
    let mut report = lock(&state.report).clone();
    report.unplayed = lock(&state.cassette).unplayed();
    Ok(report)
}

async fn handle(state: Arc<ReplayState>, request: Request<RequestBody>) -> Response<ProxyBody> {
    let path = request.uri().path().to_owned();
    // Exporters set up for the proxy keep working; there is nothing to record.
    if path.starts_with("/v1/") {
        let protobuf = request
            .headers()
            .get(header::CONTENT_TYPE)
            .is_some_and(|v| v.as_bytes().starts_with(b"application/x-protobuf"));
        return otlp_success(protobuf);
    }
    let Some((route, rest)) = path[1..].split_once('/').or(Some((&path[1..], ""))) else {
        unreachable!("a path without a slash is a route");
    };
    let (parts, body) = request.into_parts();
    if parts.method != Method::POST {
        // An MCP client that asks to listen, or ends its session, is told that this server does neither.
        if rest.is_empty() && !route.is_empty() {
            return json_response(StatusCode::METHOD_NOT_ALLOWED, &json!({}));
        }
        let message = format!(
            "only calls with a JSON body are recorded, not {} {path}",
            parts.method
        );
        return refused(&state, StatusCode::NOT_FOUND, &message);
    }
    let body = match Limited::new(body, MAX_REQUEST_BYTES).collect().await {
        Ok(collected) => collected.to_bytes(),
        Err(err) if err.is::<LengthLimitError>() => {
            return refused(
                &state,
                StatusCode::PAYLOAD_TOO_LARGE,
                "the request body is too large",
            );
        }
        Err(err) => {
            let message = format!("could not read the request body: {err}");
            return refused(&state, StatusCode::BAD_REQUEST, &message);
        }
    };
    if let Ok(message) = serde_json::from_slice::<Value>(&body)
        && is_json_rpc(&message)
    {
        return answer_rpc(&state, route, &message);
    }
    let encoding = parts.headers.get(header::CONTENT_ENCODING);
    let request = CallRequest::Sent {
        body,
        encoding: encoding.map(|v| String::from_utf8_lossy(v.as_bytes()).into_owned()),
        limit: MAX_REQUEST_BYTES,
    };
    match request.parse() {
        Ok(Some(request)) => answer_call(&state, route, &format!("/{rest}"), &request),
        Ok(None) => refused(
            &state,
            StatusCode::BAD_REQUEST,
            "the request body is no JSON object",
        ),
        Err(reason) => refused(&state, StatusCode::BAD_REQUEST, &reason),
    }
}

/// A status SDKs do not retry, with an error body in the shape providers use.
fn refused(state: &ReplayState, status: StatusCode, message: &str) -> Response<ProxyBody> {
    state.count(false, &format!("missed: {message}"));
    json_response(
        status,
        &json!({"error": {"type": "lumen_trace_not_recorded", "message": message}}),
    )
}

fn answer_call(
    state: &ReplayState,
    route: &str,
    path: &str,
    request: &Value,
) -> Response<ProxyBody> {
    let name = format!("POST {path}");
    let target = model_of(request, path).unwrap_or_else(|| route.to_owned());
    let played = lock(&state.cassette).play(kind_of(path), &name, &target, request);
    match played {
        Ok((step_index, response)) => {
            state.count(
                true,
                &format!("replayed step {step_index}: {name} ({target})"),
            );
            recorded_response(&response)
        }
        Err(message) => refused(state, StatusCode::NOT_FOUND, &message),
    }
}

/// The HTTP response a recorded envelope describes.
fn recorded_response(recorded: &Value) -> Response<ProxyBody> {
    let status = recorded
        .get("status")
        .and_then(Value::as_u64)
        .and_then(|status| u16::try_from(status).ok())
        .and_then(|status| StatusCode::from_u16(status).ok());
    if status.is_none()
        && let Some(message) = recorded.get("upstream_error").and_then(Value::as_str)
    {
        let error = json!({"error": {"type": "lumen_trace_proxy_error", "message": message}});
        return json_response(StatusCode::BAD_GATEWAY, &error);
    }
    let status = status.unwrap_or(StatusCode::OK);
    if let Some(events) = recorded.get("events").and_then(Value::as_array) {
        let mut response = bytes_response(status, "text/event-stream", event_stream(events));
        let no_cache = HeaderValue::from_static("no-cache");
        response
            .headers_mut()
            .insert(header::CACHE_CONTROL, no_cache);
        return response;
    }
    match (recorded.get("body"), recorded.get("body_text")) {
        (Some(body), _) => json_response(status, body),
        (None, text) => {
            let text = text.and_then(Value::as_str).unwrap_or_default().to_owned();
            bytes_response(status, "text/plain; charset=utf-8", Bytes::from(text))
        }
    }
}

/// Recorded events as `text/event-stream`. Data that was not JSON (`[DONE]`) was recorded as a string.
fn event_stream(events: &[Value]) -> Bytes {
    let mut out = String::new();
    for entry in events {
        if let Some(event) = entry.get("event").and_then(Value::as_str) {
            out.extend(["event: ", event, "\n"]);
        }
        let data = match entry.get("data") {
            Some(Value::String(text)) => text.clone(),
            Some(data) => data.to_string(),
            None => String::new(),
        };
        for line in data.split('\n') {
            out.extend(["data: ", line, "\n"]);
        }
        out.push('\n');
    }
    Bytes::from(out)
}

fn is_json_rpc(message: &Value) -> bool {
    let first = message
        .as_array()
        .map_or(Some(message), |batch| batch.first());
    first.is_some_and(|message| message.get("jsonrpc").is_some())
}

/// Answers the requests among the JSON-RPC messages an MCP client POSTs to `/{server}`.
fn answer_rpc(state: &ReplayState, server: &str, message: &Value) -> Response<ProxyBody> {
    let single = std::slice::from_ref(message);
    let answers: Vec<Value> = message
        .as_array()
        .map_or(single, Vec::as_slice)
        .iter()
        .filter_map(|message| {
            let id = message.get("id").filter(|id| !id.is_null())?;
            // Without a method it is the client's answer to a request of the server.
            let method = message.get("method")?.as_str()?;
            let mut answer = Map::new();
            answer.insert("jsonrpc".to_owned(), Value::from("2.0"));
            answer.insert("id".to_owned(), id.clone());
            answer.extend(answer_method(state, server, method, message.get("params")));
            Some(Value::Object(answer))
        })
        .collect();
    match (message.is_array(), answers.len()) {
        (_, 0) => bytes_response(StatusCode::ACCEPTED, "application/json", Bytes::new()),
        (false, _) => json_response(StatusCode::OK, &answers[0]),
        (true, _) => json_response(StatusCode::OK, &Value::Array(answers)),
    }
}

/// The `result` or `error` member of the answer to one request.
fn answer_method(
    state: &ReplayState,
    server: &str,
    method: &str,
    params: Option<&Value>,
) -> Map<String, Value> {
    let (kind, name, request) = describe_request(RpcInitiator::Client, method, params);
    let target = format!("mcp://{server}");
    let mut cassette = lock(&state.cassette);
    let played = cassette
        .play(kind, &name, &target, &request)
        .or_else(|reason| {
            if method == "initialize" {
                cassette.play_handshake(&target).ok_or(reason)
            } else {
                Err(reason)
            }
        });
    drop(cassette);
    match played {
        Ok((step_index, Value::Object(mut response)))
            if response.contains_key("result") || response.contains_key("error") =>
        {
            state.count(
                true,
                &format!("replayed step {step_index}: {name} ({target})"),
            );
            response.retain(|key, _| key == "result" || key == "error");
            response
        }
        // Whether a server is alive says nothing about the recording.
        _ if method == "ping" => Map::from_iter([("result".to_owned(), json!({}))]),
        Ok((step_index, _)) => {
            let message = format!("recorded step {step_index} holds no answer");
            not_recorded(state, &message)
        }
        Err(message) => not_recorded(state, &message),
    }
}

fn not_recorded(state: &ReplayState, message: &str) -> Map<String, Value> {
    state.count(false, &format!("missed: {message}"));
    let error = json!({"code": NOT_RECORDED, "message": message});
    Map::from_iter([("error".to_owned(), error)])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_first_difference_is_named_by_its_path() {
        let recorded = json!({"model": "m", "messages": [{"content": "a"}, {"content": ["x", 1]}]});
        for (request, place) in [
            (recorded.clone(), None),
            (
                json!({"messages": [{"content": "a"}, {"content": ["x", 1.0]}], "model": "m"}),
                None,
            ),
            (
                json!({"model": "m", "messages": [{"content": "a"}, {"content": ["x", 2]}]}),
                Some("messages[1].content[1]"),
            ),
            (
                json!({"model": "m", "messages": [{"content": "a"}]}),
                Some("messages[1]"),
            ),
            (
                json!({"model": "m", "messages": recorded["messages"], "seed": 1}),
                Some("seed"),
            ),
            (json!([]), Some("")),
        ] {
            assert_eq!(
                first_difference(&recorded, &request).as_deref(),
                place,
                "{request}"
            );
        }
    }

    #[test]
    fn recorded_events_become_the_stream_they_were() {
        let events = [
            json!({"event": "delta", "data": {"b": 1, "a": "x\ny"}, "ms": 3}),
            json!({"data": "[DONE]", "ms": 4}),
            json!({"data": "two\nlines"}),
        ];
        assert_eq!(
            event_stream(&events),
            "event: delta\ndata: {\"b\":1,\"a\":\"x\\ny\"}\n\ndata: [DONE]\n\ndata: two\ndata: lines\n\n"
        );
    }
}

use std::borrow::Cow;
use std::collections::HashMap;

mod live;

pub use live::{LiveTap, LiveTurn, TurnEnding, WebSocketReader};

use serde::{Deserialize, Serialize};
use serde_json::Value;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum WiretapError {
    #[error("invalid utf-8 in stream frame: {0}")]
    Utf8(#[from] std::str::Utf8Error),
    #[error("malformed json-rpc message: {0}")]
    Json(#[from] serde_json::Error),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TokenDeltaFrame {
    pub index: u32,
    pub timestamp_ms: i64,
    pub text: String,
}

/// One dispatched server-sent event, as the client's `EventSource` parser would deliver it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SseEvent {
    /// The `event:` field, when the stream names the event type (Anthropic does; `OpenAI` does not).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub event: Option<String>,
    /// Every `data:` line of the event joined with `\n`.
    pub data: String,
}

/// Token counts a provider reports for one call, normalized so each figure means the same for every
/// provider:
///
/// - `input_tokens` counts every prompt token, cached or not; `cache_read_tokens` and
///   `cache_write_tokens` are the parts of it read from or written to a prompt cache, and
///   `cache_write_1h_tokens` the part of `cache_write_tokens` written with a one-hour lifetime.
/// - `output_tokens` counts every generated token, reasoning included (Gemini reports thoughts apart).
/// - `reported_cost_microdollars` is the cost the provider itself reports (OpenRouter's `usage.cost`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TokenUsage {
    pub input_tokens: Option<u64>,
    pub output_tokens: Option<u64>,
    pub cache_read_tokens: Option<u64>,
    pub cache_write_tokens: Option<u64>,
    pub cache_write_1h_tokens: Option<u64>,
    pub reported_cost_microdollars: Option<u64>,
}

impl TokenUsage {
    /// Reads the usage a response body or stream event carries: `OpenAI` Chat Completions and Responses,
    /// Anthropic Messages (`message_start` and `message_delta` too) and Gemini `usageMetadata`.
    pub fn from_json(json: &Value) -> Self {
        let mut usage = Self::default();
        for found in [
            json.get("usage"),
            json.pointer("/message/usage"),
            json.pointer("/response/usage"),
            json.get("usageMetadata"),
        ]
        .into_iter()
        .flatten()
        .filter(|u| u.is_object())
        {
            usage.merge(Self::from_usage_object(found));
        }
        usage
    }

    fn from_usage_object(u: &Value) -> Self {
        let count = |pointer: &str| u.pointer(pointer).and_then(Value::as_u64);
        let first = |pointers: &[&str]| pointers.iter().find_map(|p| count(p));
        let mut usage = Self {
            reported_cost_microdollars: u
                .get("cost")
                .and_then(Value::as_f64)
                .filter(|cost| cost.is_finite() && *cost >= 0.0)
                .map(|cost| (cost * 1e6).round() as u64),
            ..Self::default()
        };
        if let Some(prompt) = count("/promptTokenCount") {
            // Gemini: prompt, tool-use prompt, candidates and thoughts are disjoint parts of the total;
            // cached content is part of the prompt.
            usage.input_tokens = Some(prompt + count("/toolUsePromptTokenCount").unwrap_or(0));
            usage.cache_read_tokens = count("/cachedContentTokenCount");
        } else if u.get("cache_read_input_tokens").is_some()
            || u.get("cache_creation_input_tokens").is_some()
        {
            // Anthropic reports cache reads and writes beside `input_tokens`, not inside it.
            let read = count("/cache_read_input_tokens").unwrap_or(0);
            let write = count("/cache_creation_input_tokens").unwrap_or(0);
            usage.input_tokens = count("/input_tokens").map(|n| n + read + write);
            usage.cache_read_tokens = Some(read);
            usage.cache_write_tokens = Some(write);
            usage.cache_write_1h_tokens = count("/cache_creation/ephemeral_1h_input_tokens");
        } else {
            // OpenAI Chat Completions and Responses fold cached tokens into the prompt count.
            usage.input_tokens = first(&["/prompt_tokens", "/input_tokens"]);
            usage.cache_read_tokens = first(&[
                "/prompt_tokens_details/cached_tokens",
                "/input_tokens_details/cached_tokens",
            ]);
        }
        usage.output_tokens = match count("/candidatesTokenCount") {
            Some(candidates) => Some(candidates + count("/thoughtsTokenCount").unwrap_or(0)),
            None => first(&["/completion_tokens", "/output_tokens"])
                .or_else(|| count("/thoughtsTokenCount")),
        };
        usage
    }

    /// Takes every count `later` reports: streams repeat and refine counts (Anthropic sends a placeholder
    /// `output_tokens` in `message_start` and the final figure in `message_delta`).
    pub fn merge(&mut self, later: Self) {
        for (mine, theirs) in [
            (&mut self.input_tokens, later.input_tokens),
            (&mut self.output_tokens, later.output_tokens),
            (&mut self.cache_read_tokens, later.cache_read_tokens),
            (&mut self.cache_write_tokens, later.cache_write_tokens),
            (&mut self.cache_write_1h_tokens, later.cache_write_1h_tokens),
            (
                &mut self.reported_cost_microdollars,
                later.reported_cost_microdollars,
            ),
        ] {
            if theirs.is_some() {
                *mine = theirs;
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CompletedSseCapture {
    pub ttft_ms: Option<u32>,
    pub total_duration_ms: u32,
    pub assembled_text: String,
    pub frames: Vec<TokenDeltaFrame>,
    pub events: Vec<SseEvent>,
    /// When the read that completed each of `events` arrived.
    pub event_times_ms: Vec<i64>,
    pub usage: TokenUsage,
}

/// Incremental parser for the WHATWG `text/event-stream` format, resilient to arbitrary read boundaries,
/// that extracts token deltas and usage from `OpenAI`, OpenRouter, Anthropic and Gemini streams.
///
/// Lines end in `\r\n`, `\n` or a lone `\r`; consecutive `data:` lines join with `\n`; an event is
/// dispatched at the blank line that ends it, and an unterminated event at the end of the stream is
/// discarded, exactly as an `EventSource` client would see the stream.
pub struct SseStreamTap {
    started_at_ms: i64,
    buffer: Vec<u8>,
    /// Bytes of `buffer` already searched for a line break, so trickling 1-byte reads stay linear.
    scanned: usize,
    /// The last read ended in `\r`, so a `\n` that starts the next read completes the same line break.
    after_cr: bool,
    events: EventAssembler,
}

#[derive(Default)]
struct EventAssembler {
    at_stream_start: bool,
    event_type: Option<String>,
    data: String,
    first_token_at_ms: Option<i64>,
    frames: Vec<TokenDeltaFrame>,
    assembled: String,
    events: Vec<SseEvent>,
    event_times_ms: Vec<i64>,
    usage: TokenUsage,
}

impl SseStreamTap {
    pub fn new(started_at_ms: i64) -> Self {
        Self {
            started_at_ms,
            buffer: Vec::new(),
            scanned: 0,
            after_cr: false,
            events: EventAssembler {
                at_stream_start: true,
                ..EventAssembler::default()
            },
        }
    }

    /// Feeds raw bytes exactly as read from the socket. `now_ms` is the arrival time of this read and stamps
    /// every event (and so every token delta) whose terminating blank line arrives in it. Every complete line
    /// is consumed even when one is not valid UTF-8: it is decoded with U+FFFD replacements, as a browser
    /// would, and the first such error is returned after the whole read is parsed.
    pub fn push_chunk(&mut self, mut bytes: &[u8], now_ms: i64) -> Result<(), WiretapError> {
        if self.after_cr && !bytes.is_empty() {
            self.after_cr = false;
            if bytes[0] == b'\n' {
                bytes = &bytes[1..];
            }
        }
        self.buffer.extend_from_slice(bytes);
        let mut consumed = 0;
        let mut outcome = Ok(());
        while let Some(offset) = self.buffer[self.scanned..]
            .iter()
            .position(|&b| b == b'\n' || b == b'\r')
        {
            let line_end = self.scanned + offset;
            let mut next = line_end + 1;
            if self.buffer[line_end] == b'\r' {
                match self.buffer.get(next) {
                    Some(b'\n') => next += 1,
                    Some(_) => {}
                    None => self.after_cr = true,
                }
            }
            let result = self
                .events
                .on_line(&self.buffer[consumed..line_end], now_ms);
            if outcome.is_ok() {
                outcome = result;
            }
            consumed = next;
            self.scanned = next;
        }
        self.buffer.drain(..consumed);
        self.scanned = self.buffer.len();
        outcome
    }

    /// Takes the events dispatched since the last call, for consumers that act on each event as it arrives
    /// (an MCP response stream) rather than on the finished stream. Taken events are not in [`Self::finish`].
    pub fn take_events(&mut self) -> Vec<SseEvent> {
        self.events.event_times_ms.clear();
        std::mem::take(&mut self.events.events)
    }

    pub fn finish(self, finished_at_ms: i64) -> CompletedSseCapture {
        let events = self.events;
        let ttft_ms = events
            .first_token_at_ms
            .map(|first| first.saturating_sub(self.started_at_ms) as u32);
        let total_duration_ms = finished_at_ms.saturating_sub(self.started_at_ms) as u32;
        CompletedSseCapture {
            ttft_ms,
            total_duration_ms,
            assembled_text: events.assembled,
            frames: events.frames,
            events: events.events,
            event_times_ms: events.event_times_ms,
            usage: events.usage,
        }
    }
}

impl EventAssembler {
    fn on_line(&mut self, mut line: &[u8], now_ms: i64) -> Result<(), WiretapError> {
        if std::mem::take(&mut self.at_stream_start) {
            line = line.strip_prefix(b"\xEF\xBB\xBF").unwrap_or(line);
        }
        let (line, outcome) = match std::str::from_utf8(line) {
            Ok(text) => (Cow::Borrowed(text), Ok(())),
            Err(err) => (String::from_utf8_lossy(line), Err(WiretapError::Utf8(err))),
        };
        if line.is_empty() {
            self.dispatch(now_ms);
        } else if !line.starts_with(':') {
            let (field, value) = line.split_once(':').map_or((line.as_ref(), ""), |(f, v)| {
                (f, v.strip_prefix(' ').unwrap_or(v))
            });
            match field {
                "data" => {
                    self.data.push_str(value);
                    self.data.push('\n');
                }
                "event" => self.event_type = Some(value.to_owned()).filter(|t| !t.is_empty()),
                // `id` and `retry` steer reconnection, which a recorder does not perform.
                _ => {}
            }
        }
        outcome
    }

    fn dispatch(&mut self, now_ms: i64) {
        let event = self.event_type.take();
        if self.data.is_empty() {
            return;
        }
        self.data.pop();
        let data = std::mem::take(&mut self.data);
        if data.trim() != "[DONE]"
            && let Ok(json) = serde_json::from_str::<Value>(&data)
        {
            self.usage.merge(TokenUsage::from_json(&json));
            let text = text_delta(&json);
            if self.first_token_at_ms.is_none() && (!text.is_empty() || generates_output(&json)) {
                self.first_token_at_ms = Some(now_ms);
            }
            if !text.is_empty() {
                self.assembled.push_str(&text);
                self.frames.push(TokenDeltaFrame {
                    index: self.frames.len() as u32,
                    timestamp_ms: now_ms,
                    text: text.into_owned(),
                });
            }
        }
        self.events.push(SseEvent { event, data });
        self.event_times_ms.push(now_ms);
    }
}

/// The answer text one stream event carries, or an empty string. Reasoning is not part of the answer.
fn text_delta(json: &Value) -> Cow<'_, str> {
    // Gemini streamGenerateContent?alt=sse: an event may carry several parts, and thoughts among them.
    if let Some(parts) = gemini_parts(json) {
        let mut texts = parts
            .iter()
            .filter(|part| part.get("thought").and_then(Value::as_bool) != Some(true))
            .filter_map(|part| part.get("text").and_then(Value::as_str));
        let first = texts.next().unwrap_or_default();
        return texts.fold(Cow::Borrowed(first), |text, more| text + more);
    }
    let text = json
        // OpenAI / OpenRouter / Gemini OpenAI-compatible chat.completion.chunk
        .pointer("/choices/0/delta/content")
        // legacy text completions
        .or_else(|| json.pointer("/choices/0/text"))
        // Anthropic content_block_delta (text_delta)
        .or_else(|| json.pointer("/delta/text"))
        // OpenAI Responses API
        .or_else(|| {
            (json.get("type").and_then(Value::as_str) == Some("response.output_text.delta"))
                .then(|| json.get("delta"))
                .flatten()
        });
    Cow::Borrowed(text.and_then(Value::as_str).unwrap_or_default())
}

fn gemini_parts(json: &Value) -> Option<&Vec<Value>> {
    json.pointer("/candidates/0/content/parts")?.as_array()
}

/// Whether an event carries something the model generated other than answer text: a tool call or its
/// arguments, reasoning, a refusal or audio. The first such event is the first token of an answer that
/// starts with (or is nothing but) a tool call.
fn generates_output(json: &Value) -> bool {
    let filled = |value: Option<&Value>| match value {
        Some(Value::String(text)) => !text.is_empty(),
        Some(Value::Array(items)) => !items.is_empty(),
        Some(Value::Object(fields)) => !fields.is_empty(),
        _ => false,
    };
    let any = |object: &Value, keys: &[&str]| keys.iter().any(|key| filled(object.get(key)));
    // OpenAI chat and the APIs modelled on it.
    if let Some(delta) = json.pointer("/choices/0/delta") {
        return any(
            delta,
            &[
                "tool_calls",
                "function_call",
                "reasoning",
                "reasoning_content",
                "reasoning_details",
                "refusal",
                "audio",
            ],
        );
    }
    if let Some(parts) = gemini_parts(json) {
        return parts
            .iter()
            .filter_map(Value::as_object)
            .flatten()
            .any(|(key, value)| key != "thought" && filled(Some(value)));
    }
    let nested = |object: &str, key: &str| json.get(object).and_then(|o| o.get(key)?.as_str());
    match json.get("type").and_then(Value::as_str) {
        // Anthropic names the tool when the block opens, before any of its input.
        Some("content_block_start") => {
            nested("content_block", "type").is_some_and(|kind| kind.ends_with("tool_use"))
        }
        Some("content_block_delta") => json
            .get("delta")
            .is_some_and(|delta| any(delta, &["thinking", "partial_json", "signature"])),
        // OpenAI Responses names the function when the item is added, then streams `….delta` events.
        Some("response.output_item.added") => {
            nested("item", "type").is_some_and(|kind| kind.ends_with("_call"))
        }
        Some(kind) => {
            kind.starts_with("response.")
                && kind.strip_suffix(".delta").is_some()
                && filled(json.get("delta"))
        }
        None => false,
    }
}

/// Which side of an MCP session sent the request a span answers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RpcInitiator {
    /// The client asked the server (`tools/call`, `resources/read`, `initialize`, ...).
    Client,
    /// The server asked the client (`sampling/createMessage`, `elicitation/create`, `roots/list`, ...).
    Server,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CompletedMcpSpan {
    /// The JSON-RPC `id`, as sent (a string or a number).
    pub rpc_id: Value,
    pub initiator: RpcInitiator,
    pub method: String,
    pub started_at_ms: i64,
    pub duration_ms: u32,
    pub is_error: bool,
    /// The side that sent the request gave up on it; `response` is its `notifications/cancelled`.
    pub cancelled: bool,
    pub request: Value,
    pub response: Value,
}

struct PendingRpc {
    rpc_id: Value,
    method: String,
    started_at_ms: i64,
    request: Value,
}

impl PendingRpc {
    fn unanswered(self, initiator: RpcInitiator) -> UnansweredMcpRequest {
        UnansweredMcpRequest {
            rpc_id: self.rpc_id,
            initiator,
            method: self.method,
            started_at_ms: self.started_at_ms,
            request: self.request,
        }
    }

    /// The span `response`, observed at `timestamp_ms`, completes.
    fn completed(
        self,
        initiator: RpcInitiator,
        timestamp_ms: i64,
        cancelled: bool,
        response: Value,
    ) -> CompletedMcpSpan {
        CompletedMcpSpan {
            rpc_id: self.rpc_id,
            initiator,
            method: self.method,
            started_at_ms: self.started_at_ms,
            duration_ms: timestamp_ms.saturating_sub(self.started_at_ms) as u32,
            is_error: response.get("error").is_some(),
            cancelled,
            request: self.request,
            response,
        }
    }
}

/// A request that was still waiting for its answer when the session ended.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UnansweredMcpRequest {
    pub rpc_id: Value,
    pub initiator: RpcInitiator,
    pub method: String,
    pub started_at_ms: i64,
    pub request: Value,
}

/// Correlates MCP JSON-RPC 2.0 requests with their responses in both directions across stdio or
/// Streamable HTTP. Requests may be answered out of order, interleaved with notifications, or sent in
/// batches (JSON arrays, allowed by MCP 2025-03-26).
#[derive(Default)]
pub struct McpTap {
    from_client: HashMap<String, PendingRpc>,
    from_server: HashMap<String, PendingRpc>,
}

impl McpTap {
    pub fn new() -> Self {
        Self::default()
    }

    /// Observes one message the client sent; returns the spans it completes (responses to server requests).
    pub fn observe_client_message(
        &mut self,
        raw_json: &str,
        timestamp_ms: i64,
    ) -> Result<Vec<CompletedMcpSpan>, WiretapError> {
        self.observe(raw_json, timestamp_ms, RpcInitiator::Client)
    }

    /// Observes one message the server sent; returns the spans it completes (responses to client requests).
    pub fn observe_server_message(
        &mut self,
        raw_json: &str,
        timestamp_ms: i64,
    ) -> Result<Vec<CompletedMcpSpan>, WiretapError> {
        self.observe(raw_json, timestamp_ms, RpcInitiator::Server)
    }

    /// Requests sent and not yet answered or cancelled.
    pub fn in_flight_count(&self) -> usize {
        self.from_client.len() + self.from_server.len()
    }

    /// Removes and returns every request still waiting for an answer, oldest first: what a session that is
    /// ending leaves unanswered.
    pub fn take_unanswered(&mut self) -> Vec<UnansweredMcpRequest> {
        let mut unanswered: Vec<UnansweredMcpRequest> = [
            (RpcInitiator::Client, std::mem::take(&mut self.from_client)),
            (RpcInitiator::Server, std::mem::take(&mut self.from_server)),
        ]
        .into_iter()
        .flat_map(|(initiator, pending)| {
            pending
                .into_values()
                .map(move |rpc| rpc.unanswered(initiator))
        })
        .collect();
        unanswered.sort_by(|a, b| {
            (a.started_at_ms, a.rpc_id.to_string()).cmp(&(b.started_at_ms, b.rpc_id.to_string()))
        });
        unanswered
    }

    /// Removes and returns the requests among the client's message (or batch) `raw_json` that are still
    /// waiting for an answer: what a failed exchange leaves behind.
    pub fn take_requests_of(&mut self, raw_json: &str) -> Vec<UnansweredMcpRequest> {
        let messages = match serde_json::from_str::<Value>(raw_json) {
            Ok(Value::Array(batch)) => batch,
            Ok(message) => vec![message],
            Err(_) => return Vec::new(),
        };
        messages
            .iter()
            .filter(|message| message.get("method").is_some())
            .filter_map(|message| self.from_client.remove(&id_key(message.get("id")?)))
            .map(|rpc| rpc.unanswered(RpcInitiator::Client))
            .collect()
    }

    fn observe(
        &mut self,
        raw_json: &str,
        timestamp_ms: i64,
        sender: RpcInitiator,
    ) -> Result<Vec<CompletedMcpSpan>, WiretapError> {
        let mut spans = Vec::new();
        match serde_json::from_str::<Value>(raw_json)? {
            Value::Array(batch) => {
                for message in batch {
                    self.observe_one(message, timestamp_ms, sender, &mut spans);
                }
            }
            message => self.observe_one(message, timestamp_ms, sender, &mut spans),
        }
        Ok(spans)
    }

    fn observe_one(
        &mut self,
        message: Value,
        timestamp_ms: i64,
        sender: RpcInitiator,
        spans: &mut Vec<CompletedMcpSpan>,
    ) {
        let (sent_by_sender, sent_by_peer) = match sender {
            RpcInitiator::Client => (&mut self.from_client, &mut self.from_server),
            RpcInitiator::Server => (&mut self.from_server, &mut self.from_client),
        };
        let id = message.get("id").filter(|id| !id.is_null()).cloned();
        match (message.get("method").and_then(Value::as_str), id) {
            (Some(method), Some(id)) => {
                sent_by_sender.insert(
                    id_key(&id),
                    PendingRpc {
                        rpc_id: id,
                        method: method.to_owned(),
                        started_at_ms: timestamp_ms,
                        request: message,
                    },
                );
            }
            (Some("notifications/cancelled"), None) => {
                // The sender gives up on one of its own requests; any late reply is to be ignored.
                if let Some(request) = message
                    .pointer("/params/requestId")
                    .and_then(|id| sent_by_sender.remove(&id_key(id)))
                {
                    spans.push(request.completed(sender, timestamp_ms, true, message));
                }
            }
            (None, Some(id)) => {
                if let Some(request) = sent_by_peer.remove(&id_key(&id)) {
                    let initiator = match sender {
                        RpcInitiator::Client => RpcInitiator::Server,
                        RpcInitiator::Server => RpcInitiator::Client,
                    };
                    spans.push(request.completed(initiator, timestamp_ms, false, message));
                }
            }
            // Notifications, and replies to nothing in flight.
            _ => {}
        }
    }
}

/// JSON text of an id, so the string `"1"` and the number `1` stay distinct, as JSON-RPC requires.
fn id_key(id: &Value) -> String {
    id.to_string()
}

#[cfg(test)]
mod tests {
    use std::fmt::Write as _;

    use super::*;

    #[test]
    fn sse_tap_handles_arbitrary_byte_boundaries_and_extracts_ttft() {
        let mut tap = SseStreamTap::new(1_000);
        tap.push_chunk(b"event: message\ndata: {\"choices\":[{\"del", 1_085)
            .expect("chunk 1");
        tap.push_chunk(b"ta\":{\"content\":\"Hello\"}}]}\n\n", 1_090)
            .expect("chunk 2");
        tap.push_chunk(
            b"data: {\"delta\":{\"text\":\", world!\"}}\n\ndata: [DONE]\n\n",
            1_140,
        )
        .expect("chunk 3");

        let done = tap.finish(1_150);
        assert_eq!(done.ttft_ms, Some(90));
        assert_eq!(done.total_duration_ms, 150);
        assert_eq!(done.assembled_text, "Hello, world!");
        assert_eq!(done.frames.len(), 2);
        assert_eq!(done.events.len(), 3);
        assert_eq!(done.events[0].event.as_deref(), Some("message"));
    }

    /// One upstream flush: the bytes of a single SSE event and the time the proxy sees them.
    struct UpstreamWrite {
        arrival_ms: i64,
        bytes: Vec<u8>,
        /// Whether the write holds an event with data (comments-only writes dispatch nothing).
        is_event: bool,
        /// The token this event carries, if any: the oracle the tap is checked against.
        token: Option<String>,
    }

    struct StreamFixture {
        started_at_ms: i64,
        finished_at_ms: i64,
        /// Bytes in the line break that ends each event's blank line; the event dispatches at its first.
        line_end_len: usize,
        usage: TokenUsage,
        writes: Vec<UpstreamWrite>,
    }

    impl StreamFixture {
        fn bytes(&self) -> Vec<u8> {
            self.writes.iter().flat_map(|w| w.bytes.clone()).collect()
        }

        /// Frames, text and TTFT derived from the fixture's own token list, independent of the parser.
        fn expected_frames(&self) -> Vec<TokenDeltaFrame> {
            self.writes
                .iter()
                .filter_map(|w| w.token.clone().map(|text| (w.arrival_ms, text)))
                .enumerate()
                .map(|(index, (timestamp_ms, text))| TokenDeltaFrame {
                    index: index as u32,
                    timestamp_ms,
                    text,
                })
                .collect()
        }

        /// The capture from one read per upstream write, after checking it against the oracle. Every other
        /// read pattern within writes must reproduce it exactly.
        fn reference(&self, name: &str) -> CompletedSseCapture {
            let mut tap = SseStreamTap::new(self.started_at_ms);
            for write in &self.writes {
                tap.push_chunk(&write.bytes, write.arrival_ms)
                    .expect("push");
            }
            let done = tap.finish(self.finished_at_ms);
            let frames = self.expected_frames();
            assert_eq!(done.frames, frames, "{name}");
            assert_eq!(
                done.assembled_text,
                frames.iter().map(|f| f.text.as_str()).collect::<String>(),
                "{name}"
            );
            assert_eq!(
                done.ttft_ms,
                Some((frames[0].timestamp_ms - self.started_at_ms) as u32),
                "{name}"
            );
            assert_eq!(
                done.total_duration_ms,
                (self.finished_at_ms - self.started_at_ms) as u32
            );
            assert_eq!(done.usage, self.usage, "{name}");
            assert_eq!(
                done.events.len(),
                self.writes.iter().filter(|w| w.is_event).count(),
                "{name}"
            );
            for event in &done.events {
                assert!(
                    event.data == "[DONE]" || serde_json::from_str::<Value>(&event.data).is_ok(),
                    "{name}: {event:?}"
                );
            }
            done
        }
    }

    /// Token texts that put multi-byte UTF-8 (2-, 3- and 4-byte sequences) and JSON escapes on the wire.
    const TOKENS: [&str; 12] = [
        "Hello",
        ", ",
        "안녕하세요",
        " 🦀",
        " café",
        " naïve\n",
        "\"quoted\"",
        " 東京",
        " 🧪🔬",
        " tab\there",
        " ü",
        " done.",
    ];

    fn token(i: usize) -> String {
        format!("{}#{i}", TOKENS[i % TOKENS.len()])
    }

    struct Writer {
        line_end: &'static str,
        pretty: bool,
        writes: Vec<UpstreamWrite>,
    }

    impl Writer {
        fn new(line_end: &'static str, pretty: bool) -> Self {
            Self {
                line_end,
                pretty,
                writes: Vec::new(),
            }
        }

        /// One event written as `event:` (optional) and `data:` lines; pretty mode spreads the JSON over
        /// one `data:` line per line of text, which the parser must join back with `\n`.
        fn event(&mut self, t: i64, name: Option<&str>, data: &str, token: Option<String>) {
            let data = match serde_json::from_str::<Value>(data) {
                Ok(json) if self.pretty => serde_json::to_string_pretty(&json).expect("pretty"),
                _ => data.to_owned(),
            };
            let mut text = String::new();
            if let Some(name) = name {
                let _ = writeln!(text, "event: {name}");
            }
            for line in data.split('\n') {
                let _ = writeln!(text, "data: {line}");
            }
            text.push('\n');
            self.push(t, &text, true, token);
        }

        fn comment(&mut self, t: i64, text: &str) {
            self.push(t, &format!(":{text}\n\n"), false, None);
        }

        fn push(&mut self, arrival_ms: i64, text: &str, is_event: bool, token: Option<String>) {
            self.writes.push(UpstreamWrite {
                arrival_ms,
                bytes: text.replace('\n', self.line_end).into_bytes(),
                is_event,
                token,
            });
        }
    }

    /// An `OpenAI` / OpenRouter chat completion stream: role preamble with empty content, OpenRouter keep-alive
    /// comments, content deltas, a tool-call delta, a finish chunk, a usage chunk with no choices, and `[DONE]`.
    fn openai_stream(line_end: &'static str, pretty: bool) -> StreamFixture {
        let mut w = Writer::new(line_end, pretty);
        let mut t = 10_000;
        w.comment(t + 40, " OPENROUTER PROCESSING");
        w.event(
            t + 85,
            None,
            r#"{"id":"c1","choices":[{"index":0,"delta":{"role":"assistant","content":""}}]}"#,
            None,
        );
        t += 120;
        for i in 0..70 {
            let text = token(i);
            let chunk = serde_json::json!({
                "id": "c1",
                "object": "chat.completion.chunk",
                "choices": [{"index": 0, "delta": {"content": text}, "finish_reason": null}],
                "usage": null,
            });
            w.event(t, None, &chunk.to_string(), Some(text));
            if i == 30 {
                w.comment(t + 1, " keep-alive");
            }
            t += 7;
        }
        w.event(
            t,
            None,
            r#"{"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"arguments":"{\"q\""}}]}}]}"#,
            None,
        );
        w.event(
            t + 3,
            None,
            r#"{"choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}"#,
            None,
        );
        w.event(
            t + 5,
            None,
            r#"{"choices":[],"usage":{"prompt_tokens":12,"completion_tokens":70}}"#,
            None,
        );
        w.event(t + 6, None, "[DONE]", None);
        StreamFixture {
            started_at_ms: 10_000,
            finished_at_ms: t + 9,
            line_end_len: line_end.len(),
            usage: TokenUsage {
                input_tokens: Some(12),
                output_tokens: Some(70),
                ..TokenUsage::default()
            },
            writes: w.writes,
        }
    }

    /// An Anthropic Messages stream: `event:` lines, `ping`, usage in `message_start` (with prompt caching)
    /// and `message_delta`, a `tool_use` `input_json_delta` that must not count as text, and `message_stop`.
    fn anthropic_stream(line_end: &'static str) -> StreamFixture {
        let mut w = Writer::new(line_end, false);
        let mut t = 20_000;
        w.event(
            t + 150,
            Some("message_start"),
            r#"{"type":"message_start","message":{"id":"msg_1","content":[],"usage":{"input_tokens":25,"cache_read_input_tokens":100,"output_tokens":1}}}"#,
            None,
        );
        w.event(
            t + 151,
            Some("content_block_start"),
            r#"{"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}"#,
            None,
        );
        w.event(t + 152, Some("ping"), r#"{"type": "ping"}"#, None);
        t += 210;
        for i in 0..60 {
            let text = token(i + 3);
            let chunk = serde_json::json!({
                "type": "content_block_delta",
                "index": 0,
                "delta": {"type": "text_delta", "text": text},
            });
            w.event(
                t,
                Some("content_block_delta"),
                &chunk.to_string(),
                Some(text),
            );
            t += 11;
        }
        w.event(
            t,
            Some("content_block_delta"),
            r#"{"type":"content_block_delta","index":1,"delta":{"type":"input_json_delta","partial_json":"{\"city\": "}}"#,
            None,
        );
        w.event(
            t + 2,
            Some("message_delta"),
            r#"{"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":60}}"#,
            None,
        );
        w.event(
            t + 4,
            Some("message_stop"),
            r#"{"type":"message_stop"}"#,
            None,
        );
        StreamFixture {
            started_at_ms: 20_000,
            finished_at_ms: t + 5,
            line_end_len: line_end.len(),
            usage: TokenUsage {
                input_tokens: Some(125),
                output_tokens: Some(60),
                cache_read_tokens: Some(100),
                cache_write_tokens: Some(0),
                ..TokenUsage::default()
            },
            writes: w.writes,
        }
    }

    fn fixtures() -> Vec<(&'static str, StreamFixture)> {
        vec![
            ("openai-lf", openai_stream("\n", false)),
            ("openai-crlf", openai_stream("\r\n", false)),
            ("openai-cr", openai_stream("\r", false)),
            ("openai-multiline-crlf", openai_stream("\r\n", true)),
            ("anthropic-lf", anthropic_stream("\n")),
            ("anthropic-crlf", anthropic_stream("\r\n")),
            ("anthropic-cr", anthropic_stream("\r")),
        ]
    }

    #[test]
    fn fixtures_exercise_multibyte_boundaries_and_exceed_4kb() {
        for (name, fixture) in fixtures() {
            let bytes = fixture.bytes();
            assert!(bytes.len() > 4_096, "{name}: {} bytes", bytes.len());
            for (width, lead) in [(2, 0xC0..=0xDF), (3, 0xE0..=0xEF), (4, 0xF0..=0xF7)] {
                assert!(
                    bytes.iter().any(|b| lead.contains(b)),
                    "{name}: no {width}-byte UTF-8 sequence"
                );
            }
            fixture.reference(name);
        }
    }

    /// Reads split inside every upstream write at every size from 1 byte to 4 KB, the way a socket returns
    /// partial reads of one flushed event. Output must be identical, timestamps and raw events included.
    #[test]
    fn sse_tap_is_identical_for_every_chunk_size_from_1_byte_to_4_kb() {
        for (name, fixture) in fixtures() {
            let expected = fixture.reference(name);
            for size in 1..=4_096 {
                let mut tap = SseStreamTap::new(fixture.started_at_ms);
                for write in &fixture.writes {
                    for chunk in write.bytes.chunks(size) {
                        tap.push_chunk(chunk, write.arrival_ms).expect("push");
                    }
                }
                assert_eq!(
                    tap.finish(fixture.finished_at_ms),
                    expected,
                    "{name}, chunk size {size}"
                );
            }
        }
    }

    /// Reads that ignore event boundaries entirely: a read is delivered when its last byte arrives, so a
    /// token is stamped with the arrival of the read holding the line break of its event's blank line.
    #[test]
    fn sse_tap_stamps_tokens_with_the_read_that_completes_their_event() {
        for (name, fixture) in fixtures() {
            let bytes = fixture.bytes();
            let arrival_of_byte: Vec<i64> = fixture
                .writes
                .iter()
                .flat_map(|w| std::iter::repeat_n(w.arrival_ms, w.bytes.len()))
                .collect();
            // Offset of the first byte of the line break ending each token-bearing event's blank line.
            let mut dispatch_offsets = Vec::new();
            let mut base = 0;
            for write in &fixture.writes {
                if write.token.is_some() {
                    dispatch_offsets.push(base + write.bytes.len() - fixture.line_end_len);
                }
                base += write.bytes.len();
            }
            let expected = fixture.reference(name);
            for size in 1..=4_096 {
                let mut tap = SseStreamTap::new(fixture.started_at_ms);
                for chunk_start in (0..bytes.len()).step_by(size) {
                    let chunk_end = (chunk_start + size).min(bytes.len());
                    tap.push_chunk(
                        &bytes[chunk_start..chunk_end],
                        arrival_of_byte[chunk_end - 1],
                    )
                    .expect("push");
                }
                let done = tap.finish(fixture.finished_at_ms);
                let stamps: Vec<i64> = dispatch_offsets
                    .iter()
                    .map(|&at| {
                        let chunk_last = ((at / size + 1) * size).min(bytes.len()) - 1;
                        arrival_of_byte[chunk_last]
                    })
                    .collect();
                assert_eq!(
                    done.assembled_text, expected.assembled_text,
                    "{name}, size {size}"
                );
                assert_eq!(done.events, expected.events, "{name}, size {size}");
                assert_eq!(
                    done.frames
                        .iter()
                        .map(|f| f.timestamp_ms)
                        .collect::<Vec<_>>(),
                    stamps,
                    "{name}, size {size}"
                );
                assert_eq!(
                    done.ttft_ms,
                    Some((stamps[0] - fixture.started_at_ms) as u32),
                    "{name}, size {size}"
                );
            }
        }
    }

    /// Every possible single split point, which covers every position inside every multi-byte sequence
    /// and between the `\r` and `\n` of every CRLF.
    #[test]
    fn sse_tap_survives_a_split_at_every_byte_offset() {
        for (name, fixture) in fixtures() {
            let bytes = fixture.bytes();
            let expected = fixture.reference(name);
            for split in 0..=bytes.len() {
                let mut tap = SseStreamTap::new(fixture.started_at_ms);
                tap.push_chunk(&bytes[..split], 1).expect("head");
                tap.push_chunk(&bytes[split..], 2).expect("tail");
                let done = tap.finish(fixture.finished_at_ms);
                assert_eq!(
                    done.assembled_text, expected.assembled_text,
                    "{name}, split {split}"
                );
                assert_eq!(done.events, expected.events, "{name}, split {split}");
                assert_eq!(done.usage, expected.usage, "{name}, split {split}");
            }
        }
    }

    fn capture(reads: &[&[u8]]) -> CompletedSseCapture {
        let mut tap = SseStreamTap::new(0);
        for (i, read) in reads.iter().enumerate() {
            tap.push_chunk(read, i as i64 + 1).expect("push");
        }
        tap.finish(100)
    }

    #[test]
    fn sse_tap_follows_the_event_stream_field_rules() {
        let done = capture(&[
            // A byte order mark is dropped once, at the start of the stream.
            b"\xEF\xBB\xBFdata:{\"delta\":{\"text\":\"a\"}}\n\n",
            // Only one space after the colon is removed; the rest belongs to the value.
            b"data:  x\n\n",
            // A field name with no colon has an empty value: `data` alone adds an empty line.
            b"data\ndata\n\n",
            // `id`, `retry` and unknown fields are ignored; an empty `event:` means the default type.
            b"id: 7\nretry: 1000\nfoo: bar\nevent:\ndata: y\n\n",
            // A blank line with no data dispatches nothing and resets the event type.
            b"event: lost\n\ndata: z\n\n",
        ]);
        let data: Vec<&str> = done.events.iter().map(|e| e.data.as_str()).collect();
        assert_eq!(data, ["{\"delta\":{\"text\":\"a\"}}", " x", "\n", "y", "z"]);
        assert!(done.events.iter().all(|e| e.event.is_none()));
        assert_eq!(done.assembled_text, "a");
    }

    #[test]
    fn sse_tap_joins_multi_line_data_and_dispatches_at_the_blank_line() {
        let mut tap = SseStreamTap::new(0);
        tap.push_chunk(b"data: {\"choices\":[{\"delta\":\ndata: ", 5)
            .expect("first line");
        tap.push_chunk(b"{\"content\":\"Hi\"}}]}\n", 6)
            .expect("second line");
        tap.push_chunk(b"\n", 9).expect("blank line");
        let done = tap.finish(10);
        assert_eq!(done.assembled_text, "Hi");
        assert_eq!(done.ttft_ms, Some(9));
        assert_eq!(
            done.events[0].data,
            "{\"choices\":[{\"delta\":\n{\"content\":\"Hi\"}}]}"
        );
    }

    #[test]
    fn sse_tap_treats_a_crlf_split_across_reads_as_one_line_break() {
        // `\r` ends a line at once; a `\n` opening the next read must not end another (empty) line, which
        // would dispatch the event early.
        let done = capture(&[b"data: a\r", b"\ndata: b\r", b"\n\r", b"\n"]);
        assert_eq!(done.events.len(), 1);
        assert_eq!(done.events[0].data, "a\nb");
        assert_eq!(done.frames.len(), 0);
    }

    #[test]
    fn sse_tap_discards_an_event_the_stream_never_terminates() {
        let done = capture(&[
            b"data: {\"delta\":{\"text\":\"kept\"}}\n\n",
            b"data: {\"delta\":{\"text\":\"cut\"}}\n",
        ]);
        assert_eq!(done.assembled_text, "kept");
        assert_eq!(done.events.len(), 1);
    }

    #[test]
    fn sse_tap_reads_responses_api_and_gemini_streams() {
        let done = capture(&[
            b"event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"Hi\"}\n\n",
            b"event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"usage\":{\"input_tokens\":9,\"output_tokens\":2}}}\n\n",
        ]);
        assert_eq!(done.assembled_text, "Hi");
        assert_eq!(done.usage.input_tokens, Some(9));
        assert_eq!(done.usage.output_tokens, Some(2));
        assert_eq!(done.events[1].event.as_deref(), Some("response.completed"));

        let done = capture(&[
            b"data: {\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"Yo\"}]}}],\"usageMetadata\":{\"promptTokenCount\":4,\"candidatesTokenCount\":1}}\r\n\r\n",
        ]);
        assert_eq!(done.assembled_text, "Yo");
        assert_eq!(done.usage.input_tokens, Some(4));
    }

    /// Agents answer most turns with a tool call and no text, or reason first: the first token is whatever
    /// the model generates first, and only the answer is text.
    #[test]
    fn first_token_is_the_first_generated_output_of_any_kind() {
        let cases: &[(&str, &[&str], u32, &str)] = &[
            (
                "anthropic tool call",
                &[
                    r#"{"type":"message_start","message":{"usage":{"input_tokens":1}}}"#,
                    r#"{"type":"content_block_start","index":0,"content_block":{"type":"tool_use","name":"read"}}"#,
                    r#"{"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":"{}"}}"#,
                ],
                2,
                "",
            ),
            (
                "anthropic thinking, then text",
                &[
                    r#"{"type":"content_block_start","index":0,"content_block":{"type":"thinking","thinking":""}}"#,
                    r#"{"type":"content_block_delta","index":0,"delta":{"type":"thinking_delta","thinking":"hm"}}"#,
                    r#"{"type":"content_block_delta","index":1,"delta":{"type":"text_delta","text":"Hi"}}"#,
                ],
                2,
                "Hi",
            ),
            (
                "openai chat tool call",
                &[
                    r#"{"choices":[{"delta":{"role":"assistant","content":null}}]}"#,
                    r#"{"choices":[{"delta":{"tool_calls":[{"index":0,"function":{"name":"read","arguments":""}}]}}]}"#,
                ],
                2,
                "",
            ),
            (
                "openrouter reasoning",
                &[
                    r#"{"choices":[{"delta":{"content":"","reasoning":"hm"}}]}"#,
                    r#"{"choices":[{"delta":{"content":"Hi"}}]}"#,
                ],
                1,
                "Hi",
            ),
            (
                "openai responses function call",
                &[
                    r#"{"type":"response.created","response":{}}"#,
                    r#"{"type":"response.output_item.added","item":{"type":"reasoning","summary":[]}}"#,
                    r#"{"type":"response.output_item.added","item":{"type":"function_call","name":"read"}}"#,
                    r#"{"type":"response.function_call_arguments.delta","delta":"{}"}"#,
                ],
                3,
                "",
            ),
            (
                "gemini thoughts and several parts",
                &[
                    r#"{"candidates":[{"content":{"parts":[{"text":"secret thought","thought":true}]}}]}"#,
                    r#"{"candidates":[{"content":{"parts":[{"text":"a "},{"text":"b"},{"functionCall":{"name":"f"}}]}}]}"#,
                ],
                1,
                "a b",
            ),
            (
                "gemini function call",
                &[
                    r#"{"candidates":[{"content":{"parts":[{"text":""}]}}]}"#,
                    r#"{"candidates":[{"content":{"parts":[{"functionCall":{"name":"f"}}]}}]}"#,
                ],
                2,
                "",
            ),
        ];
        for (name, events, ttft_ms, text) in cases {
            let reads: Vec<String> = events.iter().map(|e| format!("data: {e}\n\n")).collect();
            let done = capture(&reads.iter().map(String::as_bytes).collect::<Vec<_>>());
            assert_eq!(done.ttft_ms, Some(*ttft_ms), "{name}");
            assert_eq!(done.assembled_text, *text, "{name}");
        }
        let idle = capture(&[b"data: {\"type\":\"ping\"}\n\n", b"data: [DONE]\n\n"]);
        assert_eq!(idle.ttft_ms, None);
    }

    #[test]
    fn sse_tap_ignores_empty_role_preamble_when_stamping_ttft() {
        let mut tap = SseStreamTap::new(0);
        tap.push_chunk(
            b"data: {\"choices\":[{\"delta\":{\"role\":\"assistant\",\"content\":\"\"}}]}\n\n",
            40,
        )
        .expect("preamble");
        tap.push_chunk(
            b"data: {\"choices\":[{\"delta\":{\"content\":\"Hi\"}}]}\n\n",
            95,
        )
        .expect("token");
        let done = tap.finish(100);
        assert_eq!(done.ttft_ms, Some(95));
        assert_eq!(done.frames.len(), 1);
    }

    #[test]
    fn sse_tap_reports_invalid_utf8_but_keeps_parsing_the_rest_of_the_read() {
        let mut tap = SseStreamTap::new(0);
        let mut read = b"data: {\"delta\":{\"text\":\"a\"}}\n\n".to_vec();
        read.extend_from_slice(b"data: \xFF\xFE\n\n");
        read.extend_from_slice(b"data: {\"delta\":{\"text\":\"b\"}}\n\n");
        assert!(matches!(
            tap.push_chunk(&read, 5),
            Err(WiretapError::Utf8(_))
        ));
        tap.push_chunk(b"data: {\"delta\":{\"text\":\"c\"}}\n\n", 6)
            .expect("next read");
        let done = tap.finish(7);
        assert_eq!(done.assembled_text, "abc");
        // The invalid bytes are kept as U+FFFD, as a browser's decoder would deliver them.
        assert_eq!(done.events[1].data, "\u{FFFD}\u{FFFD}");
    }

    #[test]
    fn usage_reads_every_provider_shape() {
        let usage = |body: &str| TokenUsage::from_json(&serde_json::from_str(body).expect("json"));
        let openai_chat = usage(
            r#"{"usage":{"prompt_tokens":10,"completion_tokens":3,"total_tokens":13,"prompt_tokens_details":{"cached_tokens":8},"completion_tokens_details":{"reasoning_tokens":2}}}"#,
        );
        assert_eq!(
            openai_chat,
            TokenUsage {
                input_tokens: Some(10),
                output_tokens: Some(3),
                cache_read_tokens: Some(8),
                ..TokenUsage::default()
            }
        );
        let responses = usage(
            r#"{"type":"response.completed","response":{"usage":{"input_tokens":9,"input_tokens_details":{"cached_tokens":4},"output_tokens":2}}}"#,
        );
        assert_eq!(
            (
                responses.input_tokens,
                responses.cache_read_tokens,
                responses.output_tokens
            ),
            (Some(9), Some(4), Some(2))
        );
        let anthropic = usage(
            r#"{"usage":{"input_tokens":7,"cache_creation_input_tokens":5,"cache_read_input_tokens":20,"cache_creation":{"ephemeral_5m_input_tokens":2,"ephemeral_1h_input_tokens":3},"output_tokens":2}}"#,
        );
        assert_eq!(
            anthropic,
            TokenUsage {
                input_tokens: Some(32),
                output_tokens: Some(2),
                cache_read_tokens: Some(20),
                cache_write_tokens: Some(5),
                cache_write_1h_tokens: Some(3),
                reported_cost_microdollars: None,
            }
        );
        let gemini = usage(
            r#"{"usageMetadata":{"promptTokenCount":40,"cachedContentTokenCount":30,"toolUsePromptTokenCount":5,"candidatesTokenCount":6,"thoughtsTokenCount":10,"totalTokenCount":61}}"#,
        );
        assert_eq!(
            (
                gemini.input_tokens,
                gemini.cache_read_tokens,
                gemini.output_tokens
            ),
            (Some(45), Some(30), Some(16)),
            "input and output add up to totalTokenCount"
        );
        let openrouter =
            usage(r#"{"usage":{"prompt_tokens":10,"completion_tokens":3,"cost":0.0001234}}"#);
        assert_eq!(openrouter.reported_cost_microdollars, Some(123));
        assert_eq!(
            usage(r#"{"usage":null,"choices":[]}"#),
            TokenUsage::default()
        );

        // Anthropic streams: the start carries input and cache counts, the delta the final output count.
        let mut streamed = usage(
            r#"{"type":"message_start","message":{"usage":{"input_tokens":25,"cache_read_input_tokens":100,"output_tokens":1}}}"#,
        );
        streamed.merge(usage(
            r#"{"type":"message_delta","usage":{"output_tokens":60}}"#,
        ));
        assert_eq!(
            (
                streamed.input_tokens,
                streamed.cache_read_tokens,
                streamed.output_tokens
            ),
            (Some(125), Some(100), Some(60))
        );
    }

    #[test]
    fn sse_events_can_be_taken_as_they_dispatch() {
        let mut tap = SseStreamTap::new(0);
        tap.push_chunk(b"data: {\"a\":1}\n\ndata: {\"b\"", 1)
            .expect("read");
        let first = tap.take_events();
        assert_eq!(first.len(), 1);
        assert_eq!(first[0].data, r#"{"a":1}"#);
        assert_eq!(tap.take_events(), Vec::<SseEvent>::new());
        tap.push_chunk(b":2}\n\n", 2).expect("read");
        assert_eq!(tap.take_events()[0].data, r#"{"b":2}"#);
        assert_eq!(tap.finish(3).events, Vec::<SseEvent>::new());
    }

    #[test]
    fn unanswered_requests_are_handed_back_oldest_first() {
        let mut tap = McpTap::new();
        tap.observe_client_message(r#"{"jsonrpc":"2.0","id":2,"method":"tools/call"}"#, 20)
            .expect("req");
        tap.observe_client_message(r#"{"jsonrpc":"2.0","id":1,"method":"tools/list"}"#, 10)
            .expect("req");
        tap.observe_server_message(r#"{"jsonrpc":"2.0","id":"s","method":"roots/list"}"#, 15)
            .expect("req");
        let unanswered = tap.take_unanswered();
        assert_eq!(
            unanswered
                .iter()
                .map(|u| (u.method.as_str(), u.initiator, u.rpc_id.clone()))
                .collect::<Vec<_>>(),
            [
                ("tools/list", RpcInitiator::Client, Value::from(1)),
                ("roots/list", RpcInitiator::Server, Value::from("s")),
                ("tools/call", RpcInitiator::Client, Value::from(2)),
            ]
        );
        assert_eq!(tap.in_flight_count(), 0);
    }

    #[test]
    fn mcp_tap_correlates_out_of_order_json_rpc_calls() {
        let mut tap = McpTap::new();
        let spans = tap
            .observe_client_message(
                r#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"read_db"}}"#,
                5_000,
            )
            .expect("req 1");
        assert_eq!(spans, Vec::new(), "a request completes nothing");
        tap.observe_client_message(
            r#"{"jsonrpc":"2.0","id":"req-2","method":"resources/read","params":{"uri":"file:///a"}}"#,
            5_010,
        )
        .expect("req 2");
        tap.observe_server_message(
            r#"{"jsonrpc":"2.0","method":"notifications/progress","params":{"progress":1}}"#,
            5_020,
        )
        .expect("notification");
        assert_eq!(tap.in_flight_count(), 2);

        let span2 = tap
            .observe_server_message(
                r#"{"jsonrpc":"2.0","id":"req-2","result":{"contents":[]}}"#,
                5_035,
            )
            .expect("res 2")
            .remove(0);
        assert_eq!(span2.method, "resources/read");
        assert_eq!(span2.rpc_id, Value::from("req-2"));
        assert_eq!(span2.initiator, RpcInitiator::Client);
        assert_eq!(span2.duration_ms, 25);
        assert!(!span2.is_error);

        let span1 = tap
            .observe_server_message(
                r#"{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"locked"}}"#,
                5_090,
            )
            .expect("res 1")
            .remove(0);
        assert!(span1.is_error);
        assert_eq!(span1.duration_ms, 90);
        assert_eq!(tap.in_flight_count(), 0);
    }

    #[test]
    fn requests_of_a_failed_exchange_are_handed_back() {
        let mut tap = McpTap::new();
        let batch = r#"[{"id":1,"method":"tools/call"},{"id":2,"method":"tools/list"},{"method":"notifications/initialized"},{"id":9,"result":{}}]"#;
        tap.observe_client_message(batch, 10).expect("batch");
        tap.observe_client_message(r#"{"id":3,"method":"ping"}"#, 11)
            .expect("another exchange");
        tap.observe_server_message(r#"{"id":2,"result":{}}"#, 12)
            .expect("answer");
        let left: Vec<String> = tap
            .take_requests_of(batch)
            .into_iter()
            .map(|request| request.method)
            .collect();
        assert_eq!(left, ["tools/call"]);
        assert_eq!(tap.in_flight_count(), 1, "the other exchange still waits");
        assert_eq!(tap.take_requests_of("not json"), Vec::new());
    }

    #[test]
    fn mcp_tap_keeps_string_and_number_ids_apart() {
        let mut tap = McpTap::new();
        tap.observe_client_message(r#"{"jsonrpc":"2.0","id":1,"method":"a"}"#, 0)
            .expect("a");
        tap.observe_client_message(r#"{"jsonrpc":"2.0","id":"1","method":"b"}"#, 0)
            .expect("b");
        let spans = tap
            .observe_server_message(r#"{"jsonrpc":"2.0","id":"1","result":{}}"#, 3)
            .expect("reply");
        assert_eq!(spans[0].method, "b");
        assert_eq!(tap.in_flight_count(), 1);
    }

    #[test]
    fn mcp_tap_correlates_server_requests_batches_and_cancellation() {
        let mut tap = McpTap::new();
        // The server asks the client to sample while the client's tool call is in flight.
        tap.observe_client_message(
            r#"[{"jsonrpc":"2.0","id":1,"method":"tools/call"},{"jsonrpc":"2.0","id":2,"method":"tools/call"},{"jsonrpc":"2.0","method":"notifications/initialized"}]"#,
            0,
        )
        .expect("batch");
        tap.observe_server_message(
            r#"{"jsonrpc":"2.0","id":1,"method":"sampling/createMessage","params":{}}"#,
            10,
        )
        .expect("server request");
        // The client's reply to the server's id 1 must not close the client's own id 1.
        let spans = tap
            .observe_client_message(r#"{"jsonrpc":"2.0","id":1,"result":{"content":{}}}"#, 40)
            .expect("client reply");
        assert_eq!(spans.len(), 1);
        assert_eq!(spans[0].initiator, RpcInitiator::Server);
        assert_eq!(spans[0].method, "sampling/createMessage");
        assert_eq!(spans[0].duration_ms, 30);

        let cancelled = tap
            .observe_client_message(
                r#"{"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":2,"reason":"timed out"}}"#,
                45,
            )
            .expect("cancel")
            .remove(0);
        assert!(cancelled.cancelled && !cancelled.is_error);
        assert_eq!(
            (cancelled.initiator, cancelled.duration_ms),
            (RpcInitiator::Client, 45)
        );
        assert_eq!(cancelled.response["params"]["reason"], "timed out");
        let spans = tap
            .observe_server_message(
                r#"[{"jsonrpc":"2.0","id":1,"result":{}},{"jsonrpc":"2.0","id":2,"result":{}}]"#,
                50,
            )
            .expect("batch reply");
        assert_eq!(
            spans.len(),
            1,
            "the cancelled request's late reply is ignored"
        );
        assert_eq!(spans[0].initiator, RpcInitiator::Client);
        assert_eq!(tap.in_flight_count(), 0);
    }
}

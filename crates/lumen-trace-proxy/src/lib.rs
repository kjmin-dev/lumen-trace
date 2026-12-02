use std::collections::HashMap;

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

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CompletedSseCapture {
    pub ttft_ms: Option<u32>,
    pub total_duration_ms: u32,
    pub assembled_text: String,
    pub frames: Vec<TokenDeltaFrame>,
}

/// Incremental SSE parser resilient to arbitrary TCP chunk boundaries across `OpenAI`, Anthropic, and `OpenRouter` streams.
pub struct SseStreamTap {
    started_at_ms: i64,
    first_token_at_ms: Option<i64>,
    buffer: Vec<u8>,
    /// Bytes of `buffer` already searched for `\n`, so trickling 1-byte chunks stay linear.
    scanned: usize,
    frames: Vec<TokenDeltaFrame>,
    assembled: String,
}

impl SseStreamTap {
    pub const fn new(started_at_ms: i64) -> Self {
        Self {
            started_at_ms,
            first_token_at_ms: None,
            buffer: Vec::new(),
            scanned: 0,
            frames: Vec::new(),
            assembled: String::new(),
        }
    }

    /// Feeds raw bytes exactly as read from the socket. `now_ms` is the arrival time of this read and stamps
    /// every token delta whose line terminator (`\n`) arrives in it. Every complete line in the read is
    /// consumed even when one is not valid UTF-8; the first such error is returned after the rest are parsed.
    pub fn push_chunk(&mut self, bytes: &[u8], now_ms: i64) -> Result<(), WiretapError> {
        self.buffer.extend_from_slice(bytes);
        let mut consumed = 0;
        let mut outcome = Ok(());
        while let Some(offset) = self.buffer[self.scanned..].iter().position(|&b| b == b'\n') {
            let newline_pos = self.scanned + offset;
            self.scanned = newline_pos + 1;
            let line = &self.buffer[consumed..newline_pos];
            consumed = newline_pos + 1;
            let line = line.strip_suffix(b"\r").unwrap_or(line);
            match std::str::from_utf8(line) {
                Ok(line) => {
                    if let Some(delta) = parse_data_line(line) {
                        if self.first_token_at_ms.is_none() {
                            self.first_token_at_ms = Some(now_ms);
                        }
                        let index = self.frames.len() as u32;
                        self.assembled.push_str(&delta);
                        self.frames.push(TokenDeltaFrame {
                            index,
                            timestamp_ms: now_ms,
                            text: delta,
                        });
                    }
                }
                Err(err) => {
                    if outcome.is_ok() {
                        outcome = Err(WiretapError::Utf8(err));
                    }
                }
            }
        }
        self.buffer.drain(..consumed);
        self.scanned -= consumed;
        outcome
    }

    pub fn finish(self, finished_at_ms: i64) -> CompletedSseCapture {
        let ttft_ms = self
            .first_token_at_ms
            .map(|first| first.saturating_sub(self.started_at_ms) as u32);
        let total_duration_ms = finished_at_ms.saturating_sub(self.started_at_ms) as u32;
        CompletedSseCapture {
            ttft_ms,
            total_duration_ms,
            assembled_text: self.assembled,
            frames: self.frames,
        }
    }
}

/// Returns the non-empty token delta carried by one SSE line, if any.
fn parse_data_line(line: &str) -> Option<String> {
    let payload = line.strip_prefix("data:")?.trim();
    if payload.is_empty() || payload == "[DONE]" {
        return None;
    }
    let json = serde_json::from_str::<Value>(payload).ok()?;
    extract_token_delta(&json).filter(|delta| !delta.is_empty())
}

fn extract_token_delta(json: &Value) -> Option<String> {
    // OpenAI / OpenRouter chat.completion.chunk
    if let Some(content) = json
        .pointer("/choices/0/delta/content")
        .and_then(Value::as_str)
    {
        return Some(content.to_owned());
    }
    // Anthropic content_block_delta
    if let Some(text) = json.pointer("/delta/text").and_then(Value::as_str) {
        return Some(text.to_owned());
    }
    None
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CompletedMcpSpan {
    pub rpc_id: String,
    pub method: String,
    pub started_at_ms: i64,
    pub duration_ms: u32,
    pub is_error: bool,
    pub request: Value,
    pub response: Value,
}

struct PendingRpc {
    method: String,
    started_at_ms: i64,
    request: Value,
}

/// Correlates MCP JSON-RPC 2.0 client requests with server responses across stdio or Streamable HTTP.
#[derive(Default)]
pub struct McpTap {
    pending: HashMap<String, PendingRpc>,
}

impl McpTap {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn observe_client_message(
        &mut self,
        raw_json: &str,
        timestamp_ms: i64,
    ) -> Result<(), WiretapError> {
        let value: Value = serde_json::from_str(raw_json)?;
        if let Some(id) = value.get("id").map(rpc_id_key)
            && let Some(method) = value.get("method").and_then(Value::as_str)
        {
            self.pending.insert(
                id,
                PendingRpc {
                    method: method.to_owned(),
                    started_at_ms: timestamp_ms,
                    request: value,
                },
            );
        }
        Ok(())
    }

    pub fn observe_server_message(
        &mut self,
        raw_json: &str,
        timestamp_ms: i64,
    ) -> Result<Option<CompletedMcpSpan>, WiretapError> {
        let value: Value = serde_json::from_str(raw_json)?;
        let Some(id) = value.get("id").map(rpc_id_key) else {
            return Ok(None);
        };
        let Some(req) = self.pending.remove(&id) else {
            return Ok(None);
        };
        let is_error = value.get("error").is_some();
        let duration_ms = timestamp_ms.saturating_sub(req.started_at_ms) as u32;
        Ok(Some(CompletedMcpSpan {
            rpc_id: id,
            method: req.method,
            started_at_ms: req.started_at_ms,
            duration_ms,
            is_error,
            request: req.request,
            response: value,
        }))
    }

    pub fn in_flight_count(&self) -> usize {
        self.pending.len()
    }
}

fn rpc_id_key(id: &Value) -> String {
    match id {
        Value::String(s) => s.clone(),
        other => other.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sse_tap_handles_arbitrary_byte_boundaries_and_extracts_ttft() {
        let mut tap = SseStreamTap::new(1_000);
        tap.push_chunk(b"event: message\ndata: {\"choices\":[{\"del", 1_085)
            .expect("chunk 1");
        tap.push_chunk(b"ta\":{\"content\":\"Hello\"}}]}\n\n", 1_090)
            .expect("chunk 2");
        tap.push_chunk(
            b"data: {\"delta\":{\"text\":\", world!\"}}\ndata: [DONE]\n",
            1_140,
        )
        .expect("chunk 3");

        let done = tap.finish(1_150);
        assert_eq!(done.ttft_ms, Some(90));
        assert_eq!(done.total_duration_ms, 150);
        assert_eq!(done.assembled_text, "Hello, world!");
        assert_eq!(done.frames.len(), 2);
    }

    /// One upstream flush: the bytes of a single SSE event and the time the proxy sees them.
    struct UpstreamWrite {
        arrival_ms: i64,
        bytes: Vec<u8>,
        /// The token this event carries, if any: the oracle the tap is checked against.
        token: Option<String>,
    }

    struct StreamFixture {
        started_at_ms: i64,
        finished_at_ms: i64,
        writes: Vec<UpstreamWrite>,
    }

    impl StreamFixture {
        fn bytes(&self) -> Vec<u8> {
            self.writes.iter().flat_map(|w| w.bytes.clone()).collect()
        }

        fn expected(&self) -> CompletedSseCapture {
            let frames: Vec<TokenDeltaFrame> = self
                .writes
                .iter()
                .filter_map(|w| w.token.clone().map(|text| (w.arrival_ms, text)))
                .enumerate()
                .map(|(index, (timestamp_ms, text))| TokenDeltaFrame {
                    index: index as u32,
                    timestamp_ms,
                    text,
                })
                .collect();
            CompletedSseCapture {
                ttft_ms: frames
                    .first()
                    .map(|f| (f.timestamp_ms - self.started_at_ms) as u32),
                total_duration_ms: (self.finished_at_ms - self.started_at_ms) as u32,
                assembled_text: frames.iter().map(|f| f.text.as_str()).collect(),
                frames,
            }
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

    /// An `OpenAI` / OpenRouter chat completion stream: role preamble with empty content, OpenRouter keep-alive
    /// comments, content deltas, a tool-call delta, a finish chunk, a usage chunk with no choices, and `[DONE]`.
    fn openai_stream(line_end: &str) -> StreamFixture {
        let mut writes = Vec::new();
        let mut t = 10_000;
        let mut push = |t: i64, event: String, token: Option<String>| {
            writes.push(UpstreamWrite {
                arrival_ms: t,
                bytes: event.replace('\n', line_end).into_bytes(),
                token,
            });
        };
        push(t + 40, ": OPENROUTER PROCESSING\n\n".to_owned(), None);
        push(
            t + 85,
            "data: {\"id\":\"c1\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"\"}}]}\n\n"
                .to_owned(),
            None,
        );
        t += 120;
        for i in 0..70 {
            let text = token(i);
            let chunk = serde_json::json!({
                "id": "c1",
                "object": "chat.completion.chunk",
                "choices": [{"index": 0, "delta": {"content": text}, "finish_reason": null}],
            });
            push(t, format!("data: {chunk}\n\n"), Some(text));
            if i == 30 {
                push(t + 1, ": keep-alive\n\n".to_owned(), None);
            }
            t += 7;
        }
        push(
            t,
            "data: {\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[{\"index\":0,\"function\":{\"arguments\":\"{\\\"q\\\"\"}}]}}]}\n\n"
                .to_owned(),
            None,
        );
        push(
            t + 3,
            "data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n"
                .to_owned(),
            None,
        );
        push(
            t + 5,
            "data: {\"choices\":[],\"usage\":{\"prompt_tokens\":12,\"completion_tokens\":70}}\n\n"
                .to_owned(),
            None,
        );
        push(t + 6, "data: [DONE]\n\n".to_owned(), None);
        StreamFixture {
            started_at_ms: 10_000,
            finished_at_ms: t + 9,
            writes,
        }
    }

    /// An Anthropic Messages stream: `event:` lines, `ping`, a `tool_use` `input_json_delta` that must not
    /// count as text, `message_delta` without text, and `message_stop`.
    fn anthropic_stream(line_end: &str) -> StreamFixture {
        let mut writes = Vec::new();
        let mut t = 20_000;
        let mut push = |t: i64, event: String, token: Option<String>| {
            writes.push(UpstreamWrite {
                arrival_ms: t,
                bytes: event.replace('\n', line_end).into_bytes(),
                token,
            });
        };
        push(
            t + 150,
            "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_1\",\"content\":[]}}\n\n"
                .to_owned(),
            None,
        );
        push(
            t + 151,
            "event: content_block_start\ndata: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\",\"text\":\"\"}}\n\n"
                .to_owned(),
            None,
        );
        push(
            t + 152,
            "event: ping\ndata: {\"type\": \"ping\"}\n\n".to_owned(),
            None,
        );
        t += 210;
        for i in 0..60 {
            let text = token(i + 3);
            let chunk = serde_json::json!({
                "type": "content_block_delta",
                "index": 0,
                "delta": {"type": "text_delta", "text": text},
            });
            push(
                t,
                format!("event: content_block_delta\ndata: {chunk}\n\n"),
                Some(text),
            );
            t += 11;
        }
        push(
            t,
            "event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":1,\"delta\":{\"type\":\"input_json_delta\",\"partial_json\":\"{\\\"city\\\": \"}}\n\n"
                .to_owned(),
            None,
        );
        push(
            t + 2,
            "event: message_delta\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"}}\n\n"
                .to_owned(),
            None,
        );
        push(
            t + 4,
            "event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n".to_owned(),
            None,
        );
        StreamFixture {
            started_at_ms: 20_000,
            finished_at_ms: t + 5,
            writes,
        }
    }

    fn fixtures() -> Vec<(&'static str, StreamFixture)> {
        vec![
            ("openai-lf", openai_stream("\n")),
            ("openai-crlf", openai_stream("\r\n")),
            ("anthropic-lf", anthropic_stream("\n")),
            ("anthropic-crlf", anthropic_stream("\r\n")),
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
        }
    }

    /// Reads split inside every upstream write at every size from 1 byte to 4 KB, the way a socket returns
    /// partial reads of one flushed event. Output must be byte-for-byte the oracle's, timestamps included.
    #[test]
    fn sse_tap_is_identical_for_every_chunk_size_from_1_byte_to_4_kb() {
        for (name, fixture) in fixtures() {
            let expected = fixture.expected();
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
    /// token is stamped with the arrival of the read holding its line terminator. Text must never change.
    #[test]
    fn sse_tap_stamps_tokens_with_the_read_that_completes_their_line() {
        for (name, fixture) in fixtures() {
            let bytes = fixture.bytes();
            let arrival_of_byte: Vec<i64> = fixture
                .writes
                .iter()
                .flat_map(|w| std::iter::repeat_n(w.arrival_ms, w.bytes.len()))
                .collect();
            // Offset of the `\n` ending each token-bearing `data:` line, per write.
            let mut token_line_ends = Vec::new();
            let mut base = 0;
            for write in &fixture.writes {
                if write.token.is_some() {
                    let data_at = write
                        .bytes
                        .windows(5)
                        .position(|w| w == b"data:")
                        .expect("data line");
                    let nl = write.bytes[data_at..]
                        .iter()
                        .position(|&b| b == b'\n')
                        .expect("terminator");
                    token_line_ends.push(base + data_at + nl);
                }
                base += write.bytes.len();
            }
            let expected = fixture.expected();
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
                let stamps: Vec<i64> = token_line_ends
                    .iter()
                    .map(|&end| {
                        let chunk_last = ((end / size + 1) * size).min(bytes.len()) - 1;
                        arrival_of_byte[chunk_last]
                    })
                    .collect();
                assert_eq!(
                    done.assembled_text, expected.assembled_text,
                    "{name}, size {size}"
                );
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

    /// Every possible single split point, which covers every position inside every multi-byte sequence.
    #[test]
    fn sse_tap_survives_a_split_at_every_byte_offset() {
        for (name, fixture) in fixtures() {
            let bytes = fixture.bytes();
            let expected = fixture.expected();
            for split in 0..=bytes.len() {
                let mut tap = SseStreamTap::new(fixture.started_at_ms);
                tap.push_chunk(&bytes[..split], 1).expect("head");
                tap.push_chunk(&bytes[split..], 2).expect("tail");
                let done = tap.finish(fixture.finished_at_ms);
                assert_eq!(
                    done.assembled_text, expected.assembled_text,
                    "{name}, split {split}"
                );
                assert_eq!(
                    done.frames.len(),
                    expected.frames.len(),
                    "{name}, split {split}"
                );
            }
        }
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
        let mut read = b"data: {\"delta\":{\"text\":\"a\"}}\n".to_vec();
        read.extend_from_slice(b"data: \xFF\xFE\n");
        read.extend_from_slice(b"data: {\"delta\":{\"text\":\"b\"}}\n");
        assert!(matches!(
            tap.push_chunk(&read, 5),
            Err(WiretapError::Utf8(_))
        ));
        tap.push_chunk(b"data: {\"delta\":{\"text\":\"c\"}}\n", 6)
            .expect("next read");
        assert_eq!(tap.finish(7).assembled_text, "abc");
    }

    #[test]
    fn mcp_tap_correlates_out_of_order_json_rpc_calls() {
        let mut tap = McpTap::new();
        tap.observe_client_message(
            r#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"read_db"}}"#,
            5_000,
        )
        .expect("req 1");
        tap.observe_client_message(
            r#"{"jsonrpc":"2.0","id":"req-2","method":"resources/read","params":{"uri":"file:///a"}}"#,
            5_010,
        )
        .expect("req 2");
        assert_eq!(tap.in_flight_count(), 2);

        let span2 = tap
            .observe_server_message(
                r#"{"jsonrpc":"2.0","id":"req-2","result":{"contents":[]}}"#,
                5_035,
            )
            .expect("res 2")
            .expect("matched 2");
        assert_eq!(span2.method, "resources/read");
        assert_eq!(span2.duration_ms, 25);
        assert!(!span2.is_error);

        let span1 = tap
            .observe_server_message(
                r#"{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"locked"}}"#,
                5_090,
            )
            .expect("res 1")
            .expect("matched 1");
        assert!(span1.is_error);
        assert_eq!(span1.duration_ms, 90);
        assert_eq!(tap.in_flight_count(), 0);
    }
}

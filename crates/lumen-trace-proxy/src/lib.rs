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
    frames: Vec<TokenDeltaFrame>,
    assembled: String,
}

impl SseStreamTap {
    pub const fn new(started_at_ms: i64) -> Self {
        Self {
            started_at_ms,
            first_token_at_ms: None,
            buffer: Vec::new(),
            frames: Vec::new(),
            assembled: String::new(),
        }
    }

    pub fn push_chunk(&mut self, bytes: &[u8], now_ms: i64) -> Result<(), WiretapError> {
        self.buffer.extend_from_slice(bytes);
        while let Some(newline_pos) = self.buffer.iter().position(|&b| b == b'\n') {
            let mut line_bytes: Vec<u8> = self.buffer.drain(..=newline_pos).collect();
            while line_bytes.last().is_some_and(|&b| b == b'\n' || b == b'\r') {
                line_bytes.pop();
            }
            let line = std::str::from_utf8(&line_bytes)?;
            let Some(payload) = line.strip_prefix("data:") else {
                continue;
            };
            let payload = payload.trim();
            if payload.is_empty() || payload == "[DONE]" {
                continue;
            }
            if let Ok(json) = serde_json::from_str::<Value>(payload)
                && let Some(delta) = extract_token_delta(&json)
                && !delta.is_empty()
            {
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
        Ok(())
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

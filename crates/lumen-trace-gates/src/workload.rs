//! Deterministic workloads for the measurement gates. Text comes from a frozen corpus of this repository's
//! own prose and source code (`corpus/`, taken from the initial commit) so payloads carry the entropy of
//! real documents rather than repeated filler, and every run of a gate sees byte-identical input.

use lumen_trace_format::{StepInput, StepKind};
use serde_json::{Value, json};

const PROSE: &str = include_str!("../corpus/prose.txt");
const NOTES: &str = include_str!("../corpus/notes.txt");
const CODE: &str = include_str!("../corpus/code.txt");

/// Size of the system prompt plus tool definitions every LLM request in the session repeats.
pub const REPEATED_CONTEXT_BYTES: usize = 16 * 1024;

/// SplitMix64: tiny, seedable, and stable across platforms and Rust versions.
#[derive(Debug, Clone)]
pub struct Rng(u64);

impl Rng {
    pub const fn new(seed: u64) -> Self {
        Self(seed)
    }

    pub fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    /// Uniform in `lo..=hi`.
    pub fn range(&mut self, lo: usize, hi: usize) -> usize {
        lo + (self.next_u64() % (hi - lo + 1) as u64) as usize
    }
}

/// A `len`-byte window of `text` starting near `start`, widened to `char` boundaries.
fn window(text: &str, start: usize, len: usize) -> &str {
    let mut begin = start % text.len().saturating_sub(len).max(1);
    while !text.is_char_boundary(begin) {
        begin -= 1;
    }
    let mut end = (begin + len).min(text.len());
    while !text.is_char_boundary(end) {
        end += 1;
    }
    &text[begin..end]
}

fn tool_definitions() -> Value {
    let tool = |name: &str, description: &str, properties: Value, required: &[&str]| {
        json!({
            "name": name,
            "description": description,
            "input_schema": {"type": "object", "properties": properties, "required": required},
        })
    };
    json!([
        tool(
            "read_file",
            "Read a UTF-8 text file from the workspace. Returns the requested line range with line numbers.",
            json!({
                "path": {"type": "string", "description": "Workspace-relative path."},
                "start_line": {"type": "integer", "minimum": 1},
                "end_line": {"type": "integer", "minimum": 1},
            }),
            &["path"],
        ),
        tool(
            "search_code",
            "Search the workspace with a regular expression and return matching lines grouped by file.",
            json!({
                "pattern": {"type": "string"},
                "glob": {"type": "string", "description": "Optional file glob such as crates/**/*.rs."},
                "max_results": {"type": "integer", "default": 50},
            }),
            &["pattern"],
        ),
        tool(
            "apply_patch",
            "Apply a unified diff to the workspace. Fails without changing anything if any hunk does not apply.",
            json!({"patch": {"type": "string", "description": "Unified diff with a/ and b/ prefixes."}}),
            &["patch"],
        ),
        tool(
            "run_command",
            "Run a shell command in the workspace root with a timeout and return exit code, stdout and stderr.",
            json!({
                "command": {"type": "string"},
                "timeout_ms": {"type": "integer", "default": 120_000},
            }),
            &["command"],
        ),
    ])
}

/// The system prompt and tool definitions, together exactly [`REPEATED_CONTEXT_BYTES`] of JSON.
fn repeated_context() -> (String, Value) {
    let tools = tool_definitions();
    let tools_len = serde_json::to_string(&tools).map_or(0, |s| s.len());
    let mut system = String::new();
    for line in PROSE.lines().cycle() {
        let candidate_len = serde_json::to_string(&system).map_or(0, |s| s.len()) + line.len() + 1;
        if candidate_len + tools_len > REPEATED_CONTEXT_BYTES {
            break;
        }
        system.push_str(line);
        system.push('\n');
    }
    (system, tools)
}

/// A 30-turn coding-agent session in the shape a proxy records it: every LLM request resends the same
/// 16 KB system prompt + tool definitions and the full, growing conversation; every MCP `tools/call`
/// returns a few KB of real source code that the next request then carries as a `tool_result`.
pub fn coding_agent_session(turns: u32) -> Vec<StepInput> {
    coding_agent_session_seeded(turns, 0x5EED_C0DE)
}

/// [`coding_agent_session`] with its own seed: same agent (system prompt and tools), different task path.
pub fn coding_agent_session_seeded(turns: u32, seed: u64) -> Vec<StepInput> {
    let mut rng = Rng::new(seed);
    let (system, tools) = repeated_context();
    let mut history = vec![json!({
        "role": "user",
        "content": "The checkout service p99 regressed after the last deploy. Find the cause in this \
                    repository, propose a fix as a patch, and run the test suite to confirm it.",
    })];
    let mut steps = Vec::new();
    let mut clock = 1_764_590_000_000_i64;
    for turn in 0..turns {
        let tool_use_id = format!("toolu_{turn:04}");
        let path = [
            "crates/lumen-trace-format/src/lib.rs",
            "crates/lumen-trace-proxy/src/lib.rs",
        ][turn as usize % 2];
        let reasoning = window(
            if turn % 3 == 0 { NOTES } else { PROSE },
            rng.range(0, PROSE.len()),
            rng.range(300, 900),
        );
        let assistant_content = json!([
            {"type": "text", "text": reasoning},
            {"type": "tool_use", "id": tool_use_id, "name": "read_file",
             "input": {"path": path, "start_line": rng.range(1, 900)}},
        ]);
        let request = json!({
            "model": "claude-sonnet-4-6",
            "max_tokens": 8192,
            "temperature": 0.2,
            "system": system,
            "tools": tools,
            "messages": history,
        });
        let input_tokens = (serde_json::to_string(&request).map_or(0, |s| s.len()) / 4) as u32;
        let output_tokens = (reasoning.len() / 4) as u32 + 40;
        steps.push(StepInput {
            step_index: turn * 2,
            kind: StepKind::LlmCompletion,
            name: format!("turn_{turn}"),
            model_or_server: "claude-sonnet-4-6".to_owned(),
            started_at_ms: clock,
            duration_ms: 900 + rng.range(0, 2_400) as u32,
            ttft_ms: Some(180 + rng.range(0, 400) as u32),
            input_tokens,
            output_tokens,
            cost_microdollars: u64::from(input_tokens) * 3 + u64::from(output_tokens) * 15,
            replayed_from_cassette: false,
            request_json: request,
            response_json: json!({
                "id": format!("msg_{turn:04}"),
                "type": "message",
                "role": "assistant",
                "content": assistant_content,
                "stop_reason": "tool_use",
                "usage": {"input_tokens": input_tokens, "output_tokens": output_tokens},
            }),
        });
        clock += 4_000;

        let code = window(CODE, rng.range(0, CODE.len()), rng.range(1_500, 4_500));
        steps.push(StepInput {
            step_index: turn * 2 + 1,
            kind: StepKind::McpToolCall,
            name: "tools/call:read_file".to_owned(),
            model_or_server: "mcp://workspace-fs".to_owned(),
            started_at_ms: clock,
            duration_ms: 5 + rng.range(0, 60) as u32,
            ttft_ms: None,
            input_tokens: 0,
            output_tokens: 0,
            cost_microdollars: 0,
            replayed_from_cassette: false,
            request_json: json!({
                "jsonrpc": "2.0", "id": turn + 1, "method": "tools/call",
                "params": {"name": "read_file", "arguments": {"path": path}},
            }),
            response_json: json!({
                "jsonrpc": "2.0", "id": turn + 1,
                "result": {"content": [{"type": "text", "text": code}], "isError": false},
            }),
        });
        clock += 500;

        history.push(json!({"role": "assistant", "content": assistant_content}));
        history.push(json!({
            "role": "user",
            "content": [{"type": "tool_result", "tool_use_id": tool_use_id, "content": code}],
        }));
    }
    steps
}

/// The session as newline-delimited JSON, one self-contained record per step: what a naive recorder
/// appends to a `.jsonl` file and the baseline the compression gate divides by.
pub fn to_jsonl(run_id: &str, steps: &[StepInput]) -> Vec<u8> {
    let mut out = Vec::new();
    for step in steps {
        let line = json!({
            "run_id": run_id,
            "step_index": step.step_index,
            "kind": step.kind,
            "name": step.name,
            "model_or_server": step.model_or_server,
            "started_at_ms": step.started_at_ms,
            "duration_ms": step.duration_ms,
            "ttft_ms": step.ttft_ms,
            "input_tokens": step.input_tokens,
            "output_tokens": step.output_tokens,
            "cost_microdollars": step.cost_microdollars,
            "request": step.request_json,
            "response": step.response_json,
        });
        if let Ok(bytes) = serde_json::to_vec(&line) {
            out.extend_from_slice(&bytes);
        }
        out.push(b'\n');
    }
    out
}

/// An `OpenAI`-style chat completion stream long enough to cover `chunk_sizes`, cut into reads of exactly
/// those sizes. Token texts are 1-16 byte windows of real prose, as tokenizers emit.
pub fn sse_reads(chunk_sizes: &[usize], seed: u64) -> Vec<Vec<u8>> {
    let mut rng = Rng::new(seed);
    let total: usize = chunk_sizes.iter().sum();
    let mut stream = Vec::with_capacity(total + 512);
    while stream.len() < total {
        let token = window(PROSE, rng.range(0, PROSE.len()), rng.range(1, 16));
        let event = json!({
            "id": "chatcmpl-gate",
            "object": "chat.completion.chunk",
            "created": 1_764_590_000,
            "model": "gpt-5.4",
            "choices": [{"index": 0, "delta": {"content": token}, "finish_reason": null}],
        });
        stream.extend_from_slice(b"data: ");
        if let Ok(bytes) = serde_json::to_vec(&event) {
            stream.extend_from_slice(&bytes);
        }
        stream.extend_from_slice(b"\n\n");
    }
    let mut reads = Vec::with_capacity(chunk_sizes.len());
    let mut offset = 0;
    for &size in chunk_sizes {
        reads.push(stream[offset..offset + size].to_vec());
        offset += size;
    }
    reads
}

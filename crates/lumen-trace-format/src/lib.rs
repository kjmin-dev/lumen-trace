use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::fmt::Write as _;
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::time::Duration;

use flate2::Compression;
use flate2::read::ZlibDecoder;
use flate2::write::ZlibEncoder;
use rusqlite::{Connection, OpenFlags, OptionalExtension, TransactionBehavior, params};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use thiserror::Error;

mod chunking;
mod import;
mod prefix;
mod prune;
mod redact;
mod spans;

use prefix::PrefixHasher;
pub use prune::Pruned;
pub use redact::Redactor;
use spans::SpanReader;

/// Version 2 added the `chunks` table and the `chunked` blob codec. Opening a version 1 archive upgrades
/// it in place (the change is additive); archives newer than this build are refused. Version 3 added the
/// `grouped` codec and the index spans are matched with, version 4 how each step ended and the span it
/// belongs to; all are additive too.
pub const TRACE_SCHEMA_VERSION: u32 = 4;

/// Identifies a bundle [`TraceArchive::export_bundle`] writes; `parseTraceBundle` in `@lumen-trace/core`
/// checks both fields.
pub const BUNDLE_FORMAT: &str = "lumen-trace.bundle";
/// Version 2 writes every distinct payload once and names it by digest in the steps.
pub const BUNDLE_VERSION: u32 = 2;

/// How long a write waits for another connection's write transaction before failing with `SQLITE_BUSY`.
pub const BUSY_TIMEOUT: Duration = Duration::from_secs(30);

/// Decoded chunk bytes `verify_integrity` keeps in memory for reuse while reassembling blobs.
const VERIFY_CHUNK_CACHE_BYTES: usize = 256 * 1024 * 1024;
/// Stored bytes and rows `verify_integrity` reads before decoding them as one parallel batch.
const VERIFY_BATCH_BYTES: usize = 32 * 1024 * 1024;
const VERIFY_BATCH_ROWS: usize = 4_096;

impl TraceFormatError {
    /// Whether the error means stored data failed verification, as opposed to an I/O or SQLite failure.
    pub const fn is_integrity_failure(&self) -> bool {
        matches!(
            self,
            Self::IntegrityMismatch { .. }
                | Self::CorruptBlob { .. }
                | Self::UnsupportedCodec(_)
                | Self::DanglingBlobReference { .. }
                | Self::InconsistentStep { .. }
                | Self::InconsistentRun { .. }
        )
    }
}

impl TraceFormatError {
    /// Whether the same write may succeed later: another connection holds the archive, or the disk is
    /// full or failing.
    pub fn is_transient(&self) -> bool {
        use rusqlite::ErrorCode;
        matches!(
            self,
            Self::Sqlite(err) if matches!(
                err.sqlite_error_code(),
                Some(
                    ErrorCode::DatabaseBusy
                        | ErrorCode::DatabaseLocked
                        | ErrorCode::DiskFull
                        | ErrorCode::SystemIoFailure
                        | ErrorCode::CannotOpen
                )
            )
        )
    }
}

#[derive(Debug, Error)]
pub enum TraceFormatError {
    #[error("sqlite error: {0}")]
    Sqlite(#[from] rusqlite::Error),
    #[error("json error: {0}")]
    Json(#[from] serde_json::Error),
    #[error("i/o error: {0}")]
    Io(#[from] std::io::Error),
    #[error("unsupported compression codec `{0}`")]
    UnsupportedCodec(String),
    #[error("blob integrity mismatch for `{expected}` (computed `{actual}`)")]
    IntegrityMismatch { expected: String, actual: String },
    #[error("blob `{digest}` is corrupt: {reason}")]
    CorruptBlob { digest: String, reason: String },
    #[error("step {step_index} of run `{run_id}` references missing blob `{digest}`")]
    DanglingBlobReference {
        run_id: String,
        step_index: u32,
        digest: String,
    },
    #[error("step {step_index} of run `{run_id}` is inconsistent: {reason}")]
    InconsistentStep {
        run_id: String,
        step_index: i64,
        reason: String,
    },
    #[error("run `{run_id}` is inconsistent: {reason}")]
    InconsistentRun { run_id: String, reason: String },
    #[error("no archive at {}", .0.display())]
    MissingArchive(PathBuf),
    #[error("{} is not a .trace archive", .0.display())]
    NotAnArchive(PathBuf),
    #[error("not a bundle that can be imported: {0}")]
    InvalidBundle(String),
    #[error("another process has the archive open; stop it first")]
    ArchiveInUse,
    #[error("run `{run_id}` has the fork `{fork}`, which cannot stay without it")]
    RunHasForks { run_id: String, fork: String },
    #[error("run `{0}` does not exist")]
    MissingRun(String),
    #[error("run `{run_id}` has {steps} steps, so it cannot be forked at step {fork_step_index}")]
    ForkPastEnd {
        run_id: String,
        steps: u32,
        fork_step_index: u32,
    },
    #[error("step {step_index} of run `{run_id}` is not the call the fork was made from")]
    ForkPointChanged { run_id: String, step_index: u32 },
    #[error(
        "archive schema version `{0}` is newer than this build supports ({TRACE_SCHEMA_VERSION})"
    )]
    UnsupportedSchemaVersion(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StepKind {
    LlmCompletion,
    McpToolCall,
    McpResourceRead,
    /// Any other MCP request: `initialize`, `tools/list`, `prompts/get`, or one the server sends the client.
    McpRequest,
    /// A tool the agent runs itself, outside MCP (an OpenTelemetry `execute_tool` span).
    ToolCall,
    /// An embeddings request.
    Embedding,
    /// An agent's turn, around the calls it makes (an OpenTelemetry `invoke_agent` span). It records what
    /// belongs to it and is not a call to replay.
    SubagentSpawn,
    SystemCheckpoint,
}

impl StepKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::LlmCompletion => "llm_completion",
            Self::McpToolCall => "mcp_tool_call",
            Self::McpResourceRead => "mcp_resource_read",
            Self::McpRequest => "mcp_request",
            Self::ToolCall => "tool_call",
            Self::Embedding => "embedding",
            Self::SubagentSpawn => "subagent_spawn",
            Self::SystemCheckpoint => "system_checkpoint",
        }
    }

    pub fn parse(raw: &str) -> Self {
        match raw {
            "llm_completion" => Self::LlmCompletion,
            "mcp_tool_call" => Self::McpToolCall,
            "mcp_resource_read" => Self::McpResourceRead,
            "mcp_request" => Self::McpRequest,
            "tool_call" => Self::ToolCall,
            "embedding" => Self::Embedding,
            "subagent_spawn" => Self::SubagentSpawn,
            _ => Self::SystemCheckpoint,
        }
    }
}

/// How a step ended, as its recorded response tells.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StepOutcome {
    Ok,
    /// The provider, the server or the tool answered with an error, or could not be reached.
    Error,
    /// The side that asked gave up on the request and said so.
    Cancelled,
    /// Nobody saw the whole answer: the client hung up, the proxy stopped, or none came.
    Incomplete,
}

impl StepOutcome {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Ok => "ok",
            Self::Error => "error",
            Self::Cancelled => "cancelled",
            Self::Incomplete => "incomplete",
        }
    }

    fn parse(raw: &str) -> Option<Self> {
        [Self::Ok, Self::Error, Self::Cancelled, Self::Incomplete]
            .into_iter()
            .find(|outcome| outcome.as_str() == raw)
    }

    /// Reads the outcome out of a response as the recorders write them.
    pub fn of(response: &Value) -> Self {
        let set = |key: &str| response.get(key).and_then(Value::as_bool) == Some(true);
        let present = |value: Option<&Value>| value.is_some_and(|v| !v.is_null());
        let failed_event = |event: &Value| {
            let data = event.get("data");
            present(data.and_then(|d| d.get("error")))
                || matches!(
                    data.and_then(|d| d.get("type")).and_then(Value::as_str),
                    Some("error" | "response.failed")
                )
        };
        if set("cancelled") {
            Self::Cancelled
        } else if response
            .get("status")
            .and_then(Value::as_u64)
            .is_some_and(|status| status >= 400)
            || present(response.get("upstream_error"))
            || present(response.get("error"))
            || present(response.pointer("/body/error"))
            || response.pointer("/result/isError").and_then(Value::as_bool) == Some(true)
            || response
                .get("events")
                .and_then(Value::as_array)
                .is_some_and(|events| events.iter().any(failed_event))
        {
            Self::Error
        } else if set("unanswered") || set("client_disconnected") || set("proxy_stopped") {
            Self::Incomplete
        } else {
            Self::Ok
        }
    }
}

/// Where a step stands in the agent's trace: span ids in lowercase hex, as W3C trace context writes them.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct SpanLink {
    /// The span that reports the step itself.
    pub span_id: Option<String>,
    /// The span the step was made under.
    pub parent_span_id: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BlobCodec {
    None,
    Deflate,
    /// The payload is a manifest: the 32-byte SHA-256 digests of the blob's chunks, in order.
    Chunked,
    /// The payload lists the digests of chunks that, joined, are the manifest `Chunked` would hold.
    Grouped,
}

impl BlobCodec {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::Deflate => "deflate",
            Self::Chunked => "chunked",
            Self::Grouped => "grouped",
        }
    }

    pub fn parse(raw: &str) -> Result<Self, TraceFormatError> {
        match raw {
            "none" => Ok(Self::None),
            "deflate" => Ok(Self::Deflate),
            "chunked" => Ok(Self::Chunked),
            "grouped" => Ok(Self::Grouped),
            other => Err(TraceFormatError::UnsupportedCodec(other.to_owned())),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct RunMetadata {
    pub run_id: String,
    pub agent_name: String,
    pub created_at_ms: i64,
    pub parent_run_id: Option<String>,
    pub fork_step_index: Option<u32>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct StepInput {
    pub step_index: u32,
    pub kind: StepKind,
    pub name: String,
    pub model_or_server: String,
    pub started_at_ms: i64,
    pub duration_ms: u32,
    pub ttft_ms: Option<u32>,
    pub input_tokens: u32,
    pub output_tokens: u32,
    pub cost_microdollars: u64,
    pub replayed_from_cassette: bool,
    pub request_json: Value,
    pub response_json: Value,
    pub span: SpanLink,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct StoredStep {
    pub step_index: u32,
    pub kind: StepKind,
    pub name: String,
    pub model_or_server: String,
    pub cassette_key: String,
    pub started_at_ms: i64,
    pub duration_ms: u32,
    pub ttft_ms: Option<u32>,
    pub input_tokens: u32,
    pub output_tokens: u32,
    pub cost_microdollars: u64,
    pub replayed_from_cassette: bool,
    pub request_hash: String,
    pub response_hash: String,
    /// `None` for steps recorded before archives kept it.
    pub outcome: Option<StepOutcome>,
    pub span: SpanLink,
}

/// Names a stored step for as long as the archive is open, whatever index it is renumbered to.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct StepId(i64);

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct RunSummary {
    pub metadata: RunMetadata,
    pub step_count: u32,
    pub cassette_hits: u32,
    pub total_duration_ms: u64,
    pub total_input_tokens: u64,
    pub total_output_tokens: u64,
    pub total_cost_microdollars: u64,
    /// Steps that ended in an error, were cancelled or got no whole answer.
    pub failed_steps: u32,
    /// Live steps that used tokens but cost nothing: their model has no price, so the total is too low.
    pub unpriced_steps: u32,
}

/// Computes a deterministic SHA-256 hex digest over canonicalized JSON (recursively sorted object keys).
pub fn compute_cassette_key(kind: StepKind, target: &str, canonical_request: &Value) -> String {
    cassette_key(kind.as_str(), target, canonical_request)
}

/// What a cassette key covers besides the canonical request, which follows it.
fn cassette_key_target(kind: &str, target: &str) -> String {
    format!("{kind}:{target}:")
}

fn cassette_key(kind: &str, target: &str, canonical_request: &Value) -> String {
    // Stream the canonical text into the hash rather than materializing it: requests run to megabytes.
    let mut sink = BufferedHasher::new(Sha256::new_with_prefix(cassette_key_target(kind, target)));
    write_canonical_json(canonical_request, &mut sink);
    sink.finish()
}

pub fn sha256_hex(bytes: &[u8]) -> String {
    hex_encode(&sha256(bytes))
}

fn sha256(bytes: &[u8]) -> [u8; 32] {
    Sha256::digest(bytes).into()
}

/// Stores small or incompressible bytes raw and the rest zlib-deflated.
fn encode_leaf(raw: &[u8]) -> Result<(BlobCodec, Vec<u8>), TraceFormatError> {
    if raw.len() >= 128 {
        let mut encoder = ZlibEncoder::new(Vec::new(), Compression::fast());
        encoder.write_all(raw)?;
        let compressed = encoder.finish()?;
        if compressed.len() < raw.len() {
            return Ok((BlobCodec::Deflate, compressed));
        }
    }
    Ok((BlobCodec::None, raw.to_vec()))
}

fn hex_encode(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        out.push(HEX[usize::from(byte >> 4)].into());
        out.push(HEX[usize::from(byte & 15)].into());
    }
    out
}

/// The bytes of a digest written by [`hex_encode`].
fn hex_decode(digest: &str) -> RawDigest {
    let nibble = |b: u8| {
        if b <= b'9' {
            b.wrapping_sub(b'0')
        } else {
            b.wrapping_sub(b'a' - 10)
        }
    };
    let mut out = [0; 32];
    for (byte, pair) in out.iter_mut().zip(digest.as_bytes().as_chunks::<2>().0) {
        *byte = nibble(pair[0]) << 4 | (nibble(pair[1]) & 15);
    }
    out
}

/// Where canonical JSON text goes: a buffer, or straight into a hash.
trait CanonicalSink {
    fn put(&mut self, bytes: &[u8]);
    /// Writes `s` as `JSON.stringify` quotes it.
    fn put_json_string(&mut self, s: &str);
}

impl CanonicalSink for Vec<u8> {
    fn put(&mut self, bytes: &[u8]) {
        self.extend_from_slice(bytes);
    }

    fn put_json_string(&mut self, s: &str) {
        self.push(b'"');
        escape_json_bytes(s.as_bytes(), self);
        self.push(b'"');
    }
}

/// Feeds a hash in 64 KiB blocks: escaping emits many few-byte pieces, and hashing each one separately
/// costs more than copying it.
struct BufferedHasher {
    hasher: Sha256,
    buf: Vec<u8>,
}

impl BufferedHasher {
    const BLOCK: usize = 64 * 1024;

    fn new(hasher: Sha256) -> Self {
        Self {
            hasher,
            buf: Vec::with_capacity(Self::BLOCK),
        }
    }

    fn flush(&mut self) {
        self.hasher.update(&self.buf);
        self.buf.clear();
    }

    fn finish(mut self) -> String {
        self.hasher.update(&self.buf);
        hex_encode(&self.hasher.finalize())
    }
}

impl CanonicalSink for BufferedHasher {
    fn put(&mut self, bytes: &[u8]) {
        if self.buf.len() + bytes.len() > Self::BLOCK {
            self.flush();
        }
        if bytes.len() >= Self::BLOCK {
            self.hasher.update(bytes);
        } else {
            self.buf.extend_from_slice(bytes);
        }
    }

    fn put_json_string(&mut self, s: &str) {
        self.buf.push(b'"');
        // Escaping works byte by byte (only ASCII bytes are ever escaped), so a string may be cut anywhere.
        for segment in s.as_bytes().chunks(Self::BLOCK) {
            escape_json_bytes(segment, &mut self.buf);
            if self.buf.len() >= Self::BLOCK {
                self.flush();
            }
        }
        self.buf.push(b'"');
    }
}

fn write_canonical_json(value: &Value, out: &mut impl CanonicalSink) {
    match value {
        Value::Null => out.put(b"null"),
        Value::Bool(b) => out.put(if *b { b"true" } else { b"false" }),
        Value::Number(n) => {
            // Integers JavaScript holds exactly print the same in both; serde_json uses itoa for them.
            const MAX_SAFE: u64 = (1 << 53) - 1;
            let integral_float = n
                .as_f64()
                .filter(|f| n.is_f64() && f.fract() == 0.0 && f.abs() <= MAX_SAFE as f64);
            if n.as_u64().is_some_and(|v| v <= MAX_SAFE)
                || n.as_i64().is_some_and(|v| v.unsigned_abs() <= MAX_SAFE)
            {
                let _ = serde_json::to_writer(SinkWriter(out), n);
            } else if let Some(f) = integral_float {
                // `1.0` and `-0.0` print as `1` and `0`, as JavaScript prints them.
                let _ = serde_json::to_writer(SinkWriter(out), &(f as i64));
            } else {
                let mut text = String::new();
                write_ecmascript_number(n, &mut text);
                out.put(text.as_bytes());
            }
        }
        Value::String(s) => write_json_string(s, out),
        Value::Array(items) => {
            out.put(b"[");
            for (idx, item) in items.iter().enumerate() {
                if idx > 0 {
                    out.put(b",");
                }
                write_canonical_json(item, out);
            }
            out.put(b"]");
        }
        Value::Object(map) => {
            out.put(b"{");
            // Maps keep the order they were parsed in, so that a recorded request can be sent again as it
            // was; sort only the ones that are not in order already.
            if map
                .iter()
                .is_sorted_by(|(a, _), (b, _)| utf16_order(a, b).is_le())
            {
                for (idx, (key, val)) in map.iter().enumerate() {
                    write_canonical_entry(idx, key, val, out);
                }
            } else {
                let mut entries: Vec<(&String, &Value)> = map.iter().collect();
                entries.sort_unstable_by(|(a, _), (b, _)| utf16_order(a, b));
                for (idx, (key, val)) in entries.into_iter().enumerate() {
                    write_canonical_entry(idx, key, val, out);
                }
            }
            out.put(b"}");
        }
    }
}

fn write_canonical_entry(idx: usize, key: &str, val: &Value, out: &mut impl CanonicalSink) {
    if idx > 0 {
        out.put(b",");
    }
    write_json_string(key, out);
    out.put(b":");
    write_canonical_json(val, out);
}

/// UTF-16 code unit order, as JavaScript's default sort and RFC 8785 require. It equals UTF-8 byte order
/// except when a supplementary-plane character meets one in U+E000..U+FFFF, which needs 4 vs 3 UTF-8
/// bytes but sorts the other way in UTF-16 (surrogates are 0xD800..0xDFFF).
fn utf16_order(a: &str, b: &str) -> std::cmp::Ordering {
    if a.is_ascii() || b.is_ascii() {
        // One side all below U+0080 cannot reach the case above.
        a.as_bytes().cmp(b.as_bytes())
    } else {
        a.encode_utf16().cmp(b.encode_utf16())
    }
}

/// Lets serde_json's serializer write straight into a sink.
struct SinkWriter<'a, S: CanonicalSink>(&'a mut S);

impl<S: CanonicalSink> Write for SinkWriter<'_, S> {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.put(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn write_json_string(s: &str, out: &mut impl CanonicalSink) {
    out.put_json_string(s);
}

/// The inside of `JSON.stringify(s)` for the UTF-8 bytes of `s`: `"`, `\\` and controls below U+0020 are
/// escaped, with the short forms `\b \t \n \f \r` and lowercase `\u00xx` for the rest; every other
/// byte is copied. `json_string_escaping_follows_ecmascript_quote_json_string` pins this down.
///
/// Requests are long prose and code with an escape every few dozen bytes, so the scan reads eight bytes
/// at a time and jumps straight to the next byte that needs escaping.
fn escape_json_bytes(bytes: &[u8], out: &mut Vec<u8>) {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    out.reserve(bytes.len());
    let mut run_start = 0;
    let mut i = 0;
    while i < bytes.len() {
        if let Some(word) = bytes
            .get(i..i + 8)
            .and_then(|w| <[u8; 8]>::try_from(w).ok())
        {
            let mask = escape_mask(u64::from_le_bytes(word));
            if mask == 0 {
                i += 8;
                continue;
            }
            // The lowest flagged byte is exact (see `escape_mask`).
            i += (mask.trailing_zeros() / 8) as usize;
        } else if !matches!(bytes[i], 0x00..=0x1f | b'"' | b'\\') {
            i += 1;
            continue;
        }
        let byte = bytes[i];
        out.extend_from_slice(&bytes[run_start..i]);
        let short = match byte {
            b'"' => b'"',
            b'\\' => b'\\',
            0x08 => b'b',
            b'\t' => b't',
            b'\n' => b'n',
            0x0c => b'f',
            b'\r' => b'r',
            _ => 0,
        };
        if short == 0 {
            out.extend_from_slice(&[
                b'\\',
                b'u',
                b'0',
                b'0',
                HEX[usize::from(byte >> 4)],
                HEX[usize::from(byte & 0xf)],
            ]);
        } else {
            out.extend_from_slice(&[b'\\', short]);
        }
        i += 1;
        run_start = i;
    }
    out.extend_from_slice(&bytes[run_start..]);
}

/// The high bit of each byte of `word` (little-endian) that may be `"`, `\\` or below 0x20. These are the
/// "has a zero byte" and "has a byte less than n" bit tricks: a borrow only ever runs from a lower byte to
/// a higher one, so the lowest flagged byte always needs escaping and a zero mask means none does.
const fn escape_mask(word: u64) -> u64 {
    const ONES: u64 = 0x0101_0101_0101_0101;
    const HIGHS: u64 = 0x8080_8080_8080_8080;
    const fn zero_bytes(x: u64) -> u64 {
        x.wrapping_sub(ONES) & !x
    }
    let control = word.wrapping_sub(ONES * 0x20) & !word;
    let quote = zero_bytes(word ^ (ONES * b'"' as u64));
    let backslash = zero_bytes(word ^ (ONES * b'\\' as u64));
    (control | quote | backslash) & HIGHS
}

/// Writes `n` exactly as ECMAScript `Number.prototype.toString` (and so `JSON.stringify`) would after
/// `JSON.parse`: every JSON number is an IEEE-754 double, printed with the shortest round-trip digits,
/// plain notation for `1e-7 <= |x| < 1e21`, and exponent notation otherwise (RFC 8785 section 3.2.2.3).
fn write_ecmascript_number(n: &serde_json::Number, out: &mut String) {
    let value = n.as_f64().unwrap_or(0.0);
    if value == 0.0 || !value.is_finite() {
        out.push('0');
        return;
    }
    if value < 0.0 {
        out.push('-');
    }
    // Rust's `{:e}` prints the shortest digits that round-trip, e.g. `1.2345e3`, `5e-324`.
    let scientific = format!("{:e}", value.abs());
    let (mantissa, exponent) = scientific.split_once('e').unwrap_or((&scientific, "0"));
    let digits: String = mantissa.chars().filter(char::is_ascii_digit).collect();
    let k = digits.len() as i32;
    let n = exponent.parse::<i32>().unwrap_or(0) + 1;
    if k <= n && n <= 21 {
        out.push_str(&digits);
        out.extend(std::iter::repeat_n('0', (n - k) as usize));
    } else if 0 < n && n <= 21 {
        out.push_str(&digits[..n as usize]);
        out.push('.');
        out.push_str(&digits[n as usize..]);
    } else if -6 < n && n <= 0 {
        out.push_str("0.");
        out.extend(std::iter::repeat_n('0', (-n) as usize));
        out.push_str(&digits);
    } else {
        out.push_str(&digits[..1]);
        if k > 1 {
            out.push('.');
            out.push_str(&digits[1..]);
        }
        let exponent = n - 1;
        let sign = if exponent < 0 { '-' } else { '+' };
        let _ = write!(out, "e{sign}{}", exponent.abs());
    }
}

/// Canonical JSON text used for cassette keys: recursively sorted keys, no whitespace, ECMAScript numbers.
/// Identical to `canonicalizeJson` in `@lumen-trace/core` for every input both runtimes can parse.
pub fn canonical_json(value: &Value) -> String {
    let mut out = Vec::new();
    write_canonical_json(value, &mut out);
    // Only whole UTF-8 strings and ASCII punctuation are ever written.
    String::from_utf8(out).unwrap_or_default()
}

pub struct TraceArchive {
    conn: Connection,
}

impl TraceArchive {
    /// Opens (creating if needed) an archive on disk. Several processes may record into one archive at
    /// once, such as `lumen-trace proxy` and `lumen-trace mcp` for the same run: SQLite serializes their
    /// writes, and a writer waits up to [`BUSY_TIMEOUT`] for another's transaction to finish.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, TraceFormatError> {
        let conn = Connection::open(path)?;
        conn.busy_timeout(BUSY_TIMEOUT)?;
        let mut archive = Self { conn };
        archive.init_schema()?;
        Ok(archive)
    }

    /// Opens an archive that must already exist, to append to it. Unlike [`Self::open`], a mistyped path
    /// is an error rather than a new, empty archive.
    pub fn open_existing(path: impl AsRef<Path>) -> Result<Self, TraceFormatError> {
        let path = path.as_ref();
        // Checks that the file is an archive before `open` would write its tables into it.
        drop(open_to_read(path)?);
        Self::open(path)
    }

    /// Opens an archive that must already exist, to read it. Nothing is written to the file: an archive of
    /// an older schema version is upgraded in a copy held in memory. Works on archives this process may
    /// not write to, and on read-only media.
    pub fn open_read_only(path: impl AsRef<Path>) -> Result<Self, TraceFormatError> {
        let path = path.as_ref();
        let (conn, version) = open_to_read(path)?;
        if version == TRACE_SCHEMA_VERSION {
            conn.execute_batch("PRAGMA query_only = ON;")?;
            return Ok(Self { conn });
        }
        let mut copy = Connection::open_in_memory()?;
        rusqlite::backup::Backup::new(&conn, &mut copy)?.run_to_completion(
            4_096,
            Duration::ZERO,
            None,
        )?;
        let mut archive = Self { conn: copy };
        archive.create_or_upgrade_schema()?;
        Ok(archive)
    }

    /// Changes how long a write waits for another connection's transaction from [`BUSY_TIMEOUT`].
    pub fn set_busy_timeout(&self, timeout: Duration) -> Result<(), TraceFormatError> {
        Ok(self.conn.busy_timeout(timeout)?)
    }

    pub fn open_in_memory() -> Result<Self, TraceFormatError> {
        let conn = Connection::open_in_memory()?;
        let mut archive = Self { conn };
        archive.init_schema()?;
        Ok(archive)
    }

    fn init_schema(&mut self) -> Result<(), TraceFormatError> {
        // Switching a new file to WAL needs an exclusive lock that SQLite does not wait for, so a second
        // process opening the same new archive retries instead of failing.
        retry_while_busy(|| {
            self.conn
                .query_row("PRAGMA journal_mode = WAL", [], |r| r.get::<_, String>(0))?;
            Ok(())
        })?;
        self.conn
            .execute_batch("PRAGMA synchronous = NORMAL; PRAGMA foreign_keys = ON;")?;
        retry_while_busy(|| self.create_or_upgrade_schema())
    }

    fn create_or_upgrade_schema(&mut self) -> Result<(), TraceFormatError> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute_batch(
            "CREATE TABLE IF NOT EXISTS meta (
                 key TEXT PRIMARY KEY,
                 value TEXT NOT NULL
             );

             CREATE TABLE IF NOT EXISTS blobs (
                 sha256 TEXT PRIMARY KEY,
                 codec TEXT NOT NULL,
                 raw_size INTEGER NOT NULL,
                 payload BLOB NOT NULL
             );

             CREATE TABLE IF NOT EXISTS chunks (
                 sha256 TEXT PRIMARY KEY,
                 codec TEXT NOT NULL,
                 raw_size INTEGER NOT NULL,
                 payload BLOB NOT NULL
             );

             CREATE TABLE IF NOT EXISTS runs (
                 run_id TEXT PRIMARY KEY,
                 agent_name TEXT NOT NULL,
                 created_at_ms INTEGER NOT NULL,
                 parent_run_id TEXT,
                 fork_step_index INTEGER
             );

             CREATE TABLE IF NOT EXISTS steps (
                 run_id TEXT NOT NULL REFERENCES runs(run_id) ON DELETE CASCADE,
                 step_index INTEGER NOT NULL,
                 kind TEXT NOT NULL,
                 name TEXT NOT NULL,
                 model_or_server TEXT NOT NULL,
                 cassette_key TEXT NOT NULL,
                 started_at_ms INTEGER NOT NULL,
                 duration_ms INTEGER NOT NULL,
                 ttft_ms INTEGER,
                 input_tokens INTEGER NOT NULL,
                 output_tokens INTEGER NOT NULL,
                 cost_microdollars INTEGER NOT NULL,
                 replayed_from_cassette INTEGER NOT NULL DEFAULT 0,
                 request_hash TEXT NOT NULL REFERENCES blobs(sha256),
                 response_hash TEXT NOT NULL REFERENCES blobs(sha256),
                 outcome TEXT,
                 span_id TEXT,
                 parent_span_id TEXT,
                 PRIMARY KEY (run_id, step_index)
             );

             -- Cassette lookups only need live-recorded steps: a replayed step is a copy of one. Leaving
             -- replayed rows out keeps a fork from inserting one entry per copied step at random index
             -- positions, and ordering by time inside the key makes the newest recording the first entry.
             DROP INDEX IF EXISTS idx_steps_cassette;
             CREATE INDEX IF NOT EXISTS idx_steps_live_cassette
                 ON steps(cassette_key, started_at_ms) WHERE replayed_from_cassette = 0;

             -- Every span is looked up among the calls of its kind that started when it did.
             CREATE INDEX IF NOT EXISTS idx_steps_live_start
                 ON steps(run_id, kind, started_at_ms) WHERE replayed_from_cassette = 0;",
        )?;
        let stored: Option<String> = tx
            .query_row(
                "SELECT value FROM meta WHERE key = 'schema_version'",
                [],
                |r| r.get(0),
            )
            .optional()?;
        if let Some(version) = &stored
            && version
                .parse::<u32>()
                .map_or(true, |v| v > TRACE_SCHEMA_VERSION)
        {
            return Err(TraceFormatError::UnsupportedSchemaVersion(version.clone()));
        }
        // Leave an archive that is already current untouched: inspecting or exporting one must not
        // rewrite it.
        let current = TRACE_SCHEMA_VERSION.to_string();
        if stored.as_deref() != Some(current.as_str()) {
            for column in ["outcome", "span_id", "parent_span_id"] {
                let exists: bool = tx.query_row(
                    "SELECT EXISTS (SELECT 1 FROM pragma_table_info('steps') WHERE name = ?1)",
                    params![column],
                    |r| r.get(0),
                )?;
                if !exists {
                    tx.execute_batch(&format!("ALTER TABLE steps ADD COLUMN {column} TEXT;"))?;
                }
            }
            tx.execute(
                "INSERT OR REPLACE INTO meta (key, value) VALUES ('schema_version', ?1)",
                params![current],
            )?;
        }
        tx.commit()?;
        Ok(())
    }

    /// Creates the run unless one with its id exists, and reports whether it did. Recorders sharing a run
    /// id each call this; whichever comes first sets the agent name and creation time.
    pub fn ensure_run(&mut self, metadata: &RunMetadata) -> Result<bool, TraceFormatError> {
        let inserted = self.conn.execute(
            "INSERT OR IGNORE INTO runs (run_id, agent_name, created_at_ms, parent_run_id, fork_step_index)
             VALUES (?1, ?2, ?3, ?4, ?5)",
            params![
                metadata.run_id,
                metadata.agent_name,
                metadata.created_at_ms,
                metadata.parent_run_id,
                metadata.fork_step_index,
            ],
        )?;
        Ok(inserted == 1)
    }

    pub fn create_run(&mut self, metadata: &RunMetadata) -> Result<(), TraceFormatError> {
        self.conn.execute(
            "INSERT INTO runs (run_id, agent_name, created_at_ms, parent_run_id, fork_step_index)
             VALUES (?1, ?2, ?3, ?4, ?5)",
            params![
                metadata.run_id,
                metadata.agent_name,
                metadata.created_at_ms,
                metadata.parent_run_id,
                metadata.fork_step_index,
            ],
        )?;
        Ok(())
    }

    /// Stores `raw` under its SHA-256 digest (once) and returns the digest. Payloads of at least 16 KiB
    /// are split into content-defined chunks stored once each across the whole archive, so a prompt
    /// prefix every request repeats costs its bytes a single time. A payload of very many chunks has its
    /// list of them stored the same way.
    pub fn put_blob(&mut self, raw: &[u8]) -> Result<String, TraceFormatError> {
        let digest = sha256_hex(raw);
        let exists: Option<i64> = self
            .conn
            .prepare_cached("SELECT 1 FROM blobs WHERE sha256 = ?1")?
            .query_row(params![digest], |row| row.get(0))
            .optional()?;
        if exists.is_some() {
            return Ok(digest);
        }

        let tx = self.conn.transaction()?;
        let (codec, stored) = if raw.len() >= chunking::CHUNKING_THRESHOLD {
            let parts = chunking::chunks(raw);
            let mut manifest: Vec<[u8; 32]> = Vec::with_capacity(parts.len());
            let mut insert_chunk = tx.prepare_cached(
                "INSERT OR IGNORE INTO chunks (sha256, codec, raw_size, payload) VALUES (?1, ?2, ?3, ?4)",
            )?;
            for part in parts {
                let chunk_digest = sha256(part);
                let (chunk_codec, chunk_payload) = encode_leaf(part)?;
                insert_chunk.execute(params![
                    hex_encode(&chunk_digest),
                    chunk_codec.as_str(),
                    part.len() as i64,
                    chunk_payload
                ])?;
                manifest.push(chunk_digest);
            }
            if manifest.len() >= chunking::GROUPING_THRESHOLD {
                let mut group_digests = Vec::new();
                for group in chunking::groups(&manifest) {
                    let group = group.as_flattened();
                    let group_digest = sha256(group);
                    insert_chunk.execute(params![
                        hex_encode(&group_digest),
                        BlobCodec::None.as_str(),
                        group.len() as i64,
                        group
                    ])?;
                    group_digests.extend_from_slice(&group_digest);
                }
                (BlobCodec::Grouped, group_digests)
            } else {
                (BlobCodec::Chunked, manifest.as_flattened().to_vec())
            }
        } else {
            encode_leaf(raw)?
        };
        // Another process may store the same payload between the check above and this transaction.
        tx.execute(
            "INSERT OR IGNORE INTO blobs (sha256, codec, raw_size, payload) VALUES (?1, ?2, ?3, ?4)",
            params![digest, codec.as_str(), raw.len() as i64, stored],
        )?;
        tx.commit()?;
        Ok(digest)
    }

    pub fn get_blob(&self, digest: &str) -> Result<Option<Vec<u8>>, TraceFormatError> {
        let row: Option<(String, i64, Vec<u8>)> = self
            .conn
            .prepare_cached("SELECT codec, raw_size, payload FROM blobs WHERE sha256 = ?1")?
            .query_row(params![digest], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
            .optional()?;
        let Some((codec, raw_size, payload)) = row else {
            return Ok(None);
        };
        decode_verified_blob(digest, &codec, raw_size, payload, &mut |chunk, out| {
            self.append_verified_chunk(&hex_encode(chunk), out)
        })
        .map(Some)
    }

    /// Reads, decodes and verifies one chunk, appending its bytes to `out`.
    fn append_verified_chunk(
        &self,
        digest: &str,
        out: &mut Vec<u8>,
    ) -> Result<bool, TraceFormatError> {
        let row: Option<(String, i64, Vec<u8>)> = self
            .conn
            .prepare_cached("SELECT codec, raw_size, payload FROM chunks WHERE sha256 = ?1")?
            .query_row(params![digest], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
            .optional()?;
        let Some((codec, raw_size, payload)) = row else {
            return Ok(false);
        };
        out.extend_from_slice(&decode_verified_leaf(digest, &codec, raw_size, payload)?);
        Ok(true)
    }

    pub fn append_step(
        &mut self,
        run_id: &str,
        step: &StepInput,
    ) -> Result<StoredStep, TraceFormatError> {
        let stored = self.store_payloads(step)?;
        insert_step(&self.conn, run_id, step.step_index, step, &stored)?;
        Ok(stored.into_step(step.step_index, step))
    }

    /// Appends `step` after the run's last step and returns it with the index it got; `step.step_index` is
    /// ignored. The index is read and the row written in one immediate transaction, so recorders in
    /// different processes appending to one run never collide: steps are numbered in the order they finish.
    pub fn append_next_step(
        &mut self,
        run_id: &str,
        step: &StepInput,
    ) -> Result<StoredStep, TraceFormatError> {
        let stored = self.store_payloads(step)?;
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let step_index: u32 = tx.query_row(
            "SELECT COALESCE(MAX(step_index) + 1, 0) FROM steps WHERE run_id = ?1",
            params![run_id],
            |r| r.get(0),
        )?;
        insert_step(&tx, run_id, step_index, step, &stored)?;
        tx.commit()?;
        Ok(stored.into_step(step_index, step))
    }

    fn store_payloads(&mut self, step: &StepInput) -> Result<StoredPayloads, TraceFormatError> {
        let req_bytes = serde_json::to_vec(&step.request_json)?;
        let res_bytes = serde_json::to_vec(&step.response_json)?;
        Ok(StoredPayloads {
            request_hash: self.put_blob(&req_bytes)?,
            response_hash: self.put_blob(&res_bytes)?,
            cassette_key: compute_cassette_key(
                step.kind,
                &step.model_or_server,
                &step.request_json,
            ),
            outcome: StepOutcome::of(&step.response_json),
        })
    }

    pub fn lookup_cassette(&self, cassette_key: &str) -> Result<Option<Value>, TraceFormatError> {
        let response_hash: Option<String> = self
            .conn
            .prepare_cached(
                "SELECT response_hash FROM steps
                 WHERE cassette_key = ?1 AND replayed_from_cassette = 0
                 ORDER BY started_at_ms DESC LIMIT 1",
            )?
            .query_row(params![cassette_key], |r| r.get(0))
            .optional()?;
        let Some(hash) = response_hash else {
            return Ok(None);
        };
        let Some(raw) = self.get_blob(&hash)? else {
            return Ok(None);
        };
        Ok(Some(serde_json::from_slice(&raw)?))
    }

    /// Forks `parent_run_id` at `fork_step_index`, cloning steps `0..fork_step_index` as instant cassette hits.
    pub fn fork_run(
        &mut self,
        parent_run_id: &str,
        new_run_id: &str,
        fork_step_index: u32,
        created_at_ms: i64,
    ) -> Result<u32, TraceFormatError> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let copied = insert_fork(
            &tx,
            parent_run_id,
            new_run_id,
            fork_step_index,
            created_at_ms,
        )?;
        tx.commit()?;
        Ok(copied)
    }

    /// Forks `parent_run_id` at `step.step_index` and appends `step`, the call made live in place of the
    /// parent's step there, in one transaction: a reader sees the whole fork or none of it.
    ///
    /// `replaces` is the cassette key of the parent step the call was made from. A recorder that stops
    /// renumbers its run, so if another call holds that index by now the fork fails with
    /// [`TraceFormatError::ForkPointChanged`] rather than replay the wrong prefix. The copied steps take
    /// the live call's start time, which is also the fork's creation time.
    pub fn fork_run_with_step(
        &mut self,
        parent_run_id: &str,
        new_run_id: &str,
        replaces: &str,
        step: &StepInput,
    ) -> Result<StoredStep, TraceFormatError> {
        let stored = self.store_payloads(step)?;
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        insert_fork(
            &tx,
            parent_run_id,
            new_run_id,
            step.step_index,
            step.started_at_ms,
        )?;
        let current: Option<(String, Option<String>)> = tx
            .query_row(
                "SELECT cassette_key, parent_span_id FROM steps WHERE run_id = ?1 AND step_index = ?2",
                params![parent_run_id, step.step_index],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;
        let Some((_, enclosing)) = current.filter(|(key, _)| key == replaces) else {
            return Err(TraceFormatError::ForkPointChanged {
                run_id: parent_run_id.to_owned(),
                step_index: step.step_index,
            });
        };
        // The edited call is part of the same agent's turn as the one it replaces.
        let mut step = step.clone();
        step.span.parent_span_id = step.span.parent_span_id.or(enclosing);
        insert_step(&tx, new_run_id, step.step_index, &step, &stored)?;
        tx.commit()?;
        Ok(stored.into_step(step.step_index, &step))
    }

    /// One step of a run, or `None` when the run or the step does not exist.
    pub fn get_step(
        &self,
        run_id: &str,
        step_index: u32,
    ) -> Result<Option<StoredStep>, TraceFormatError> {
        Ok(self
            .conn
            .prepare_cached(&format!(
                "SELECT {STEP_COLUMNS} FROM steps WHERE run_id = ?1 AND step_index = ?2"
            ))?
            .query_row(params![run_id, step_index], stored_step_from_row)
            .optional()?)
    }

    pub fn list_steps(&self, run_id: &str) -> Result<Vec<StoredStep>, TraceFormatError> {
        let mut stmt = self.conn.prepare(&format!(
            "SELECT {STEP_COLUMNS} FROM steps WHERE run_id = ?1 ORDER BY step_index ASC"
        ))?;
        let rows = stmt.query_map(params![run_id], stored_step_from_row)?;
        rows.collect::<Result<Vec<_>, _>>()
            .map_err(TraceFormatError::from)
    }

    /// Appends `step` as [`Self::append_next_step`] does, unless the run already holds a record of the same
    /// call: a step of `step.kind`, started within `window` (inclusive, in ms since the epoch), for which
    /// `is_same_call` returns true. Returns `None` when a match kept the step out; the match then takes the
    /// step's place in the agent's trace, unless it already has one.
    ///
    /// The check and the insert share one immediate transaction, so two processes recording the same call
    /// from different vantage points (a proxy and a span exporter) keep exactly one of them.
    ///
    /// Steps are named by [`StepId`], here and in the result: another recorder of the run that stops
    /// renumbers it, so an index remembered from an earlier call may by now mean another step.
    pub fn append_next_step_unless_recorded(
        &mut self,
        run_id: &str,
        step: &StepInput,
        window: (i64, i64),
        is_same_call: impl Fn(StepId, &StoredStep) -> bool,
    ) -> Result<Option<(StepId, StoredStep)>, TraceFormatError> {
        let find_match = |conn: &Connection| -> Result<Option<StepId>, TraceFormatError> {
            let mut stmt = conn.prepare_cached(&format!(
                "SELECT {STEP_COLUMNS}, rowid FROM steps
                 WHERE run_id = ?1 AND kind = ?2 AND started_at_ms BETWEEN ?3 AND ?4
                   AND replayed_from_cassette = 0"
            ))?;
            let mut rows = stmt.query_map(
                params![run_id, step.kind.as_str(), window.0, window.1],
                |r| Ok((StepId(r.get("rowid")?), stored_step_from_row(r)?)),
            )?;
            rows.try_fold(None, |found, row| {
                let (id, earlier) = row?;
                Ok(found.or_else(|| is_same_call(id, &earlier).then_some(id)))
            })
        };
        // Skip storing payloads for a call already recorded; the check is repeated under the write lock.
        if let Some(id) = find_match(&self.conn)? {
            place_in_trace(&self.conn, id, &step.span)?;
            return Ok(None);
        }
        let stored = self.store_payloads(step)?;
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if let Some(id) = find_match(&tx)? {
            place_in_trace(&tx, id, &step.span)?;
            tx.commit()?;
            return Ok(None);
        }
        let step_index: u32 = tx.query_row(
            "SELECT COALESCE(MAX(step_index) + 1, 0) FROM steps WHERE run_id = ?1",
            params![run_id],
            |r| r.get(0),
        )?;
        insert_step(&tx, run_id, step_index, step, &stored)?;
        let id = StepId(tx.last_insert_rowid());
        tx.commit()?;
        Ok(Some((id, stored.into_step(step_index, step))))
    }

    /// Renumbers a run's steps by start time, keeping the current order between steps that started in the
    /// same millisecond. Live recorders number steps as calls finish, and spans arrive in batches after
    /// the fact; once recording ends, numbering by start restores the order the agent made the calls in,
    /// which is the order a cassette replays them in.
    ///
    /// A run that has been forked keeps its numbering, since its forks refer to it by step index. Returns
    /// whether any step moved.
    pub fn order_steps_by_start(&mut self, run_id: &str) -> Result<bool, TraceFormatError> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let forked: bool = tx.query_row(
            "SELECT EXISTS (SELECT 1 FROM runs WHERE parent_run_id = ?1)",
            params![run_id],
            |r| r.get(0),
        )?;
        if forked {
            return Ok(false);
        }
        let order: Vec<(u32, u32)> = {
            let mut stmt = tx.prepare(
                "SELECT step_index,
                        ROW_NUMBER() OVER (ORDER BY started_at_ms ASC, step_index ASC) - 1
                 FROM steps WHERE run_id = ?1",
            )?;
            stmt.query_map(params![run_id], |r| Ok((r.get(0)?, r.get(1)?)))?
                .collect::<Result<_, _>>()?
        };
        if order.iter().all(|(from, to)| from == to) {
            return Ok(false);
        }
        // Two passes keep the primary key unique throughout: first out of the way (negative), then home.
        tx.execute(
            "UPDATE steps SET step_index = -1 - step_index WHERE run_id = ?1",
            params![run_id],
        )?;
        {
            let mut stmt = tx.prepare(
                "UPDATE steps SET step_index = ?3 WHERE run_id = ?1 AND step_index = -1 - ?2",
            )?;
            for (from, to) in &order {
                stmt.execute(params![run_id, from, to])?;
            }
        }
        tx.commit()?;
        Ok(true)
    }

    /// Makes each step's parent the nearest enclosing span that is itself a step of the run. `parents` maps
    /// spans that are not steps (an HTTP client's, a framework's own) to the spans they were made under.
    pub fn resolve_parents(
        &mut self,
        run_id: &str,
        parents: &HashMap<String, String>,
    ) -> Result<(), TraceFormatError> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let rows: Vec<(i64, Option<String>, Option<String>)> = tx
            .prepare(
                "SELECT rowid, span_id, parent_span_id FROM steps
                 WHERE run_id = ?1 AND (span_id IS NOT NULL OR parent_span_id IS NOT NULL)",
            )?
            .query_map(params![run_id], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?
            .collect::<Result<_, _>>()?;
        let steps: HashSet<&str> = rows.iter().filter_map(|(_, id, _)| id.as_deref()).collect();
        for (rowid, _, parent) in &rows {
            let Some(direct) = parent.as_deref() else {
                continue;
            };
            // Spans come from outside and could name each other in a circle.
            let nearest =
                std::iter::successors(Some(direct), |span| parents.get(*span).map(String::as_str))
                    .take(1_000)
                    .find(|span| steps.contains(span));
            if let Some(nearest) = nearest
                && nearest != direct
            {
                tx.execute(
                    "UPDATE steps SET parent_span_id = ?2 WHERE rowid = ?1",
                    params![rowid, nearest],
                )?;
            }
        }
        tx.commit()?;
        Ok(())
    }

    /// Copies committed pages from the write-ahead log into the main file without waiting for readers,
    /// so a copy of the main file alone (what a browser reads) holds every step committed so far.
    pub fn checkpoint(&self) -> Result<(), TraceFormatError> {
        self.conn
            .query_row("PRAGMA wal_checkpoint(PASSIVE)", [], |_| Ok(()))?;
        Ok(())
    }

    /// Checkpoints the whole log and truncates it, as a recorder does when it stops. Fails with a busy
    /// error while another connection is reading or writing; the log is then left for SQLite to fold in.
    pub fn checkpoint_and_truncate(&self) -> Result<(), TraceFormatError> {
        let busy: i64 = self
            .conn
            .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |r| r.get(0))?;
        if busy != 0 {
            return Err(TraceFormatError::Sqlite(rusqlite::Error::SqliteFailure(
                rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_BUSY),
                Some("other connections kept the write-ahead log open".to_owned()),
            )));
        }
        Ok(())
    }

    pub fn summarize_runs(&self) -> Result<Vec<RunSummary>, TraceFormatError> {
        let mut stmt = self.conn.prepare(
            "SELECT r.run_id, r.agent_name, r.created_at_ms, r.parent_run_id, r.fork_step_index,
                    COUNT(s.step_index),
                    COALESCE(SUM(s.replayed_from_cassette), 0),
                    COALESCE(SUM(s.duration_ms), 0),
                    COALESCE(SUM(s.input_tokens), 0),
                    COALESCE(SUM(s.output_tokens), 0),
                    COALESCE(SUM(s.cost_microdollars), 0),
                    COALESCE(SUM(s.outcome <> 'ok'), 0),
                    COALESCE(SUM(s.cost_microdollars = 0 AND s.replayed_from_cassette = 0
                                 AND s.input_tokens + s.output_tokens > 0), 0)
             FROM runs r
             LEFT JOIN steps s ON s.run_id = r.run_id
             GROUP BY r.run_id
             ORDER BY r.created_at_ms ASC, r.run_id ASC",
        )?;
        let rows = stmt.query_map([], |r| {
            Ok(RunSummary {
                metadata: RunMetadata {
                    run_id: r.get(0)?,
                    agent_name: r.get(1)?,
                    created_at_ms: r.get(2)?,
                    parent_run_id: r.get(3)?,
                    fork_step_index: r.get(4)?,
                },
                step_count: r.get(5)?,
                cassette_hits: r.get(6)?,
                total_duration_ms: r.get::<_, i64>(7)? as u64,
                total_input_tokens: r.get::<_, i64>(8)? as u64,
                total_output_tokens: r.get::<_, i64>(9)? as u64,
                total_cost_microdollars: r.get::<_, i64>(10)? as u64,
                failed_steps: r.get(11)?,
                unpriced_steps: r.get(12)?,
            })
        })?;
        rows.collect::<Result<Vec<_>, _>>()
            .map_err(TraceFormatError::from)
    }

    /// Decodes every blob and checks its stored size and SHA-256 digest, then checks that every step's
    /// request and response hash resolves to a stored blob, that its cassette key is the one its kind, target
    /// and request make, and that runs are whole: steps numbered from 0 without gaps, forks with a parent.
    /// Returns the first failure found.
    ///
    /// Names, times, token counts and costs are stored without a digest, so a change to them goes unnoticed.
    pub fn verify_integrity(&self) -> Result<IntegrityReport, TraceFormatError> {
        let mut report = IntegrityReport::default();
        self.verify_structure()?;
        let calls = self.recorded_calls()?;
        // Every chunk on its own first, so a damaged chunk no blob references is still reported. Verified
        // chunk bytes are kept (up to a memory budget) so reassembling the blobs that share them below
        // costs a copy, not another inflate and hash per reference.
        let mut verified_chunks: HashMap<RawDigest, Vec<u8>> = HashMap::new();
        let mut cached_bytes = 0_usize;
        let mut cache_complete = true;
        self.for_each_row_batch("chunks", |batch| {
            let decoded = parallel_map(batch, |row| {
                decode_verified_leaf(&row.digest, &row.codec, row.raw_size, row.payload.clone())
            });
            for (row, bytes) in batch.iter().zip(decoded) {
                let bytes = bytes?;
                report.chunks += 1;
                if cached_bytes + bytes.len() <= VERIFY_CHUNK_CACHE_BYTES {
                    cached_bytes += bytes.len();
                    verified_chunks.insert(hex_decode(&row.digest), bytes);
                } else {
                    cache_complete = false;
                }
            }
            Ok(())
        })?;

        self.for_each_row_batch("blobs", |batch| {
            // With every chunk cached, a digest missing from the cache is a chunk missing from the archive,
            // so blobs verify in parallel without touching SQLite. Otherwise they fall back to reading the
            // uncached chunks, which needs this thread's connection.
            let decoded: Vec<Result<usize, TraceFormatError>> = if cache_complete {
                verify_alike(batch, &verified_chunks, &calls)
            } else {
                batch
                    .iter()
                    .map(|row| {
                        decode_verified_blob(
                            &row.digest,
                            &row.codec,
                            row.raw_size,
                            row.payload.clone(),
                            &mut |chunk, out| match verified_chunks.get(chunk) {
                                Some(bytes) => {
                                    out.extend_from_slice(bytes);
                                    Ok(true)
                                }
                                None => self.append_verified_chunk(&hex_encode(chunk), out),
                            },
                        )
                        .and_then(|bytes| {
                            let calls = calls.get(&row.digest).map_or(&[][..], Vec::as_slice);
                            verify_cassette_keys(calls, &bytes).map(|()| bytes.len())
                        })
                    })
                    .collect()
            };
            for len in decoded {
                report.blobs += 1;
                report.raw_bytes += len? as u64;
            }
            Ok(())
        })?;

        let mut dangling = self.conn.prepare(
            "SELECT refs.run_id, refs.step_index, refs.digest
             FROM (SELECT run_id, step_index, request_hash AS digest FROM steps
                   UNION ALL
                   SELECT run_id, step_index, response_hash FROM steps) refs
             LEFT JOIN blobs b ON b.sha256 = refs.digest
             WHERE b.sha256 IS NULL
             ORDER BY refs.run_id, refs.step_index
             LIMIT 1",
        )?;
        if let Some((run_id, step_index, digest)) = dangling
            .query_row([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
            .optional()?
        {
            return Err(TraceFormatError::DanglingBlobReference {
                run_id,
                step_index,
                digest,
            });
        }
        report.step_references = self
            .conn
            .query_row("SELECT COUNT(*) * 2 FROM steps", [], |r| r.get::<_, i64>(0))?
            as u64;
        Ok(report)
    }

    /// Checks what steps and runs say about each other, which no payload digest covers.
    fn verify_structure(&self) -> Result<(), TraceFormatError> {
        // Indexes are unique in a run, so as many as the highest tells are all of them.
        let gap = self
            .conn
            .prepare(
                "SELECT run_id, step_index, expected FROM (
                     SELECT run_id, step_index,
                            ROW_NUMBER() OVER (PARTITION BY run_id ORDER BY step_index) - 1 AS expected
                     FROM steps
                     WHERE run_id IN (
                         SELECT run_id FROM steps GROUP BY run_id
                         HAVING MIN(step_index) <> 0 OR MAX(step_index) <> COUNT(*) - 1))
                 WHERE step_index <> expected LIMIT 1",
            )?
            .query_row([], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get::<_, i64>(2)?))
            })
            .optional()?;
        if let Some((run_id, step_index, expected)) = gap {
            return Err(TraceFormatError::InconsistentStep {
                run_id,
                step_index,
                reason: format!("step {expected} is missing"),
            });
        }
        let orphan: Option<(String, String)> = self
            .conn
            .prepare(
                "SELECT run_id, parent_run_id FROM runs
                 WHERE parent_run_id IS NOT NULL
                   AND parent_run_id NOT IN (SELECT run_id FROM runs) LIMIT 1",
            )?
            .query_row([], |r| Ok((r.get(0)?, r.get(1)?)))
            .optional()?;
        if let Some((run_id, parent)) = orphan {
            return Err(TraceFormatError::InconsistentRun {
                run_id,
                reason: format!("its parent run `{parent}` does not exist"),
            });
        }
        let runless: Option<(String, i64)> = self
            .conn
            .prepare(
                "SELECT run_id, step_index FROM steps
                 WHERE run_id NOT IN (SELECT run_id FROM runs) LIMIT 1",
            )?
            .query_row([], |r| Ok((r.get(0)?, r.get(1)?)))
            .optional()?;
        if let Some((run_id, step_index)) = runless {
            return Err(TraceFormatError::InconsistentStep {
                run_id,
                step_index,
                reason: "its run does not exist".to_owned(),
            });
        }
        Ok(())
    }

    /// Every distinct call the steps record, by the digest of its request.
    fn recorded_calls(&self) -> Result<HashMap<String, Vec<RecordedCall>>, TraceFormatError> {
        let mut stmt = self.conn.prepare(
            "SELECT request_hash, kind, model_or_server, cassette_key, run_id, step_index
             FROM steps GROUP BY request_hash, kind, model_or_server, cassette_key",
        )?;
        let mut rows = stmt.query([])?;
        let mut calls: HashMap<String, Vec<RecordedCall>> = HashMap::new();
        while let Some(r) = rows.next()? {
            calls.entry(r.get(0)?).or_default().push(RecordedCall {
                kind: r.get(1)?,
                target: r.get(2)?,
                cassette_key: r.get(3)?,
                run_id: r.get(4)?,
                step_index: r.get(5)?,
            });
        }
        Ok(calls)
    }

    /// Streams every row of `blobs` or `chunks` in batches of bounded stored size, so verification can
    /// decode a batch in parallel without holding the whole archive in memory.
    fn for_each_row_batch(
        &self,
        table: &str,
        mut visit: impl FnMut(&[StoredRow]) -> Result<(), TraceFormatError>,
    ) -> Result<(), TraceFormatError> {
        let mut stmt = self.conn.prepare(&format!(
            "SELECT sha256, codec, raw_size, payload FROM {table}"
        ))?;
        let mut rows = stmt.query([])?;
        let mut batch = Vec::new();
        let mut batch_bytes = 0;
        while let Some(row) = rows.next()? {
            let payload: Vec<u8> = row.get(3)?;
            batch_bytes += payload.len();
            batch.push(StoredRow {
                digest: row.get(0)?,
                codec: row.get(1)?,
                raw_size: row.get(2)?,
                payload,
            });
            if batch_bytes >= VERIFY_BATCH_BYTES || batch.len() >= VERIFY_BATCH_ROWS {
                visit(&batch)?;
                batch.clear();
                batch_bytes = 0;
            }
        }
        if !batch.is_empty() {
            visit(&batch)?;
        }
        Ok(())
    }

    /// Number of stored payload blobs.
    pub fn blob_count(&self) -> Result<u64, TraceFormatError> {
        Ok(self
            .conn
            .query_row("SELECT COUNT(*) FROM blobs", [], |r| r.get::<_, i64>(0))? as u64)
    }

    /// Every run and its steps, each step naming its payloads by digest instead of holding them.
    pub fn outline_runs(&self) -> Result<Vec<RunOutline>, TraceFormatError> {
        // One transaction: a recorder may be appending to or renumbering a run meanwhile.
        let tx = self.conn.unchecked_transaction()?;
        let runs = self
            .summarize_runs()?
            .into_iter()
            .map(|summary| self.outline(summary.metadata))
            .collect();
        tx.commit()?;
        runs
    }

    /// One run as [`Self::outline_runs`] gives it, or `None` when it does not exist.
    pub fn outline_run(&self, run_id: &str) -> Result<Option<RunOutline>, TraceFormatError> {
        self.conn
            .query_row(
                "SELECT run_id, agent_name, created_at_ms, parent_run_id, fork_step_index
                 FROM runs WHERE run_id = ?1",
                params![run_id],
                |r| {
                    Ok(RunMetadata {
                        run_id: r.get(0)?,
                        agent_name: r.get(1)?,
                        created_at_ms: r.get(2)?,
                        parent_run_id: r.get(3)?,
                        fork_step_index: r.get(4)?,
                    })
                },
            )
            .optional()?
            .map(|metadata| self.outline(metadata))
            .transpose()
    }

    fn outline(&self, meta: RunMetadata) -> Result<RunOutline, TraceFormatError> {
        let stored = self.list_steps(&meta.run_id)?;
        let by_span: HashMap<String, u32> = stored
            .iter()
            .filter_map(|step| Some((step.span.span_id.clone()?, step.step_index)))
            .collect();
        let steps = stored
            .into_iter()
            .map(|step| StepOutline {
                outcome: step.outcome,
                parent_step_index: step
                    .span
                    .parent_span_id
                    .and_then(|parent| by_span.get(&parent).copied())
                    .filter(|parent| *parent != step.step_index),
                step_index: step.step_index,
                kind: step.kind,
                name: step.name,
                model_or_server: step.model_or_server,
                cassette_key: step.cassette_key,
                started_at_ms: step.started_at_ms,
                duration_ms: step.duration_ms,
                ttft_ms: step.ttft_ms,
                input_tokens: step.input_tokens,
                output_tokens: step.output_tokens,
                cost_microdollars: step.cost_microdollars,
                replayed_from_cassette: step.replayed_from_cassette,
                request_hash: step.request_hash,
                response_hash: step.response_hash,
            })
            .collect();
        Ok(RunOutline {
            run_id: meta.run_id,
            agent_name: meta.agent_name,
            created_at_ms: meta.created_at_ms,
            parent_run_id: meta.parent_run_id,
            fork_step_index: meta.fork_step_index,
            steps,
        })
    }

    /// The whole archive as one JSON document for people and tools without SQLite: every run, and every
    /// payload the steps name, verified and written once however many steps share it.
    pub fn export_bundle(&self) -> Result<Vec<u8>, TraceFormatError> {
        let runs = self.outline_runs()?;
        let mut out = Vec::new();
        write!(
            out,
            "{{\n\"format\": \"{BUNDLE_FORMAT}\",\n\"version\": {BUNDLE_VERSION},\n\"runs\": "
        )?;
        serde_json::to_writer_pretty(&mut out, &runs)?;
        out.extend_from_slice(b",\n\"payloads\": {");
        let mut written = HashSet::new();
        for digest in runs
            .iter()
            .flat_map(|run| &run.steps)
            .flat_map(|step| [&step.request_hash, &step.response_hash])
        {
            if !written.insert(digest) {
                continue;
            }
            out.extend_from_slice(if written.len() == 1 { b"\n" } else { b",\n" });
            write!(out, "\"{digest}\": ")?;
            out.extend_from_slice(&self.json_payload(digest)?);
        }
        out.extend_from_slice(b"\n}\n}\n");
        Ok(out)
    }

    /// The verified bytes of a payload, checked to be JSON.
    pub fn json_payload(&self, digest: &str) -> Result<Vec<u8>, TraceFormatError> {
        let raw = self
            .get_blob(digest)?
            .ok_or_else(|| TraceFormatError::CorruptBlob {
                digest: digest.to_owned(),
                reason: "referenced by a step but not stored".to_owned(),
            })?;
        serde_json::from_slice::<serde::de::IgnoredAny>(&raw)?;
        Ok(raw)
    }

    /// Every run with the payloads of each step parsed in place. Forks repeat their parent's payloads, so
    /// this can be many times the size of the archive: [`Self::export_bundle`] is what to write out.
    pub fn export_runs(&self) -> Result<Vec<ExportedRun>, TraceFormatError> {
        self.outline_runs()?
            .into_iter()
            .map(|run| {
                let steps = run
                    .steps
                    .into_iter()
                    .map(|step| {
                        Ok(ExportedStep {
                            step_index: step.step_index,
                            kind: step.kind,
                            request: serde_json::from_slice(
                                &self.json_payload(&step.request_hash)?,
                            )?,
                            response: serde_json::from_slice(
                                &self.json_payload(&step.response_hash)?,
                            )?,
                            name: step.name,
                            model_or_server: step.model_or_server,
                            cassette_key: step.cassette_key,
                            started_at_ms: step.started_at_ms,
                            duration_ms: step.duration_ms,
                            ttft_ms: step.ttft_ms,
                            input_tokens: step.input_tokens,
                            output_tokens: step.output_tokens,
                            cost_microdollars: step.cost_microdollars,
                            replayed_from_cassette: step.replayed_from_cassette,
                            outcome: step.outcome,
                            parent_step_index: step.parent_step_index,
                        })
                    })
                    .collect::<Result<Vec<_>, TraceFormatError>>()?;
                Ok(ExportedRun {
                    run_id: run.run_id,
                    agent_name: run.agent_name,
                    created_at_ms: run.created_at_ms,
                    parent_run_id: run.parent_run_id,
                    fork_step_index: run.fork_step_index,
                    steps,
                })
            })
            .collect()
    }
}

/// Opens the existing archive at `path` without changing it, and returns its schema version.
fn open_to_read(path: &Path) -> Result<(Connection, u32), TraceFormatError> {
    if !path.is_file() {
        return Err(TraceFormatError::MissingArchive(path.to_owned()));
    }
    // Read-write (SQLite falls back to read-only by itself), since closing the last connection then folds
    // the write-ahead log in and removes its files; a read-only one leaves them behind.
    let conn = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )?;
    conn.busy_timeout(BUSY_TIMEOUT)?;
    match schema_version(&conn, path) {
        // WAL mode needs a shared-memory file beside the archive, which cannot be made in a directory this
        // process may not write to. With no log there either, the main file is complete and nobody is
        // writing it: read it as it is.
        Err(TraceFormatError::Sqlite(err))
            if matches!(
                err.sqlite_error_code(),
                Some(rusqlite::ErrorCode::CannotOpen | rusqlite::ErrorCode::ReadOnly)
            ) && !wal_path(path).exists() =>
        {
            let conn = Connection::open_with_flags(
                immutable_uri(path),
                OpenFlags::SQLITE_OPEN_READ_ONLY
                    | OpenFlags::SQLITE_OPEN_NO_MUTEX
                    | OpenFlags::SQLITE_OPEN_URI,
            )?;
            let version = schema_version(&conn, path)?;
            Ok((conn, version))
        }
        version => Ok((conn, version?)),
    }
}

fn schema_version(conn: &Connection, path: &Path) -> Result<u32, TraceFormatError> {
    let not_an_archive = || TraceFormatError::NotAnArchive(path.to_owned());
    let has_meta: bool = conn
        .query_row(
            "SELECT EXISTS (SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'meta')",
            [],
            |r| r.get(0),
        )
        .map_err(|err| match err.sqlite_error_code() {
            Some(rusqlite::ErrorCode::NotADatabase) => not_an_archive(),
            _ => err.into(),
        })?;
    if !has_meta {
        return Err(not_an_archive());
    }
    let stored: String = conn
        .query_row(
            "SELECT value FROM meta WHERE key = 'schema_version'",
            [],
            |r| r.get(0),
        )
        .optional()?
        .ok_or_else(not_an_archive)?;
    match stored.parse::<u32>() {
        Ok(version) if version <= TRACE_SCHEMA_VERSION => Ok(version),
        _ => Err(TraceFormatError::UnsupportedSchemaVersion(stored)),
    }
}

fn wal_path(path: &Path) -> PathBuf {
    let mut wal = path.as_os_str().to_owned();
    wal.push("-wal");
    PathBuf::from(wal)
}

/// A SQLite URI for a file nothing will change while it is open.
fn immutable_uri(path: &Path) -> String {
    let mut uri = "file:".to_owned();
    for byte in path.to_string_lossy().bytes() {
        match byte {
            b'%' | b'?' | b'#' => {
                let _ = write!(uri, "%{byte:02x}");
            }
            _ if byte.is_ascii() => uri.push(char::from(byte)),
            _ => {
                let _ = write!(uri, "%{byte:02x}");
            }
        }
    }
    uri.push_str("?immutable=1");
    uri
}

/// Runs `attempt` again while SQLite reports the database busy without having waited on the busy handler,
/// up to [`BUSY_TIMEOUT`].
fn retry_while_busy(
    mut attempt: impl FnMut() -> Result<(), TraceFormatError>,
) -> Result<(), TraceFormatError> {
    let started = std::time::Instant::now();
    loop {
        match attempt() {
            Err(TraceFormatError::Sqlite(err))
                if err.sqlite_error_code() == Some(rusqlite::ErrorCode::DatabaseBusy)
                    && started.elapsed() < BUSY_TIMEOUT =>
            {
                std::thread::sleep(Duration::from_millis(5));
            }
            outcome => return outcome,
        }
    }
}

/// Digests of a step's stored payloads and its cassette key.
struct StoredPayloads {
    request_hash: String,
    response_hash: String,
    cassette_key: String,
    outcome: StepOutcome,
}

impl StoredPayloads {
    fn into_step(self, step_index: u32, step: &StepInput) -> StoredStep {
        StoredStep {
            step_index,
            kind: step.kind,
            name: step.name.clone(),
            model_or_server: step.model_or_server.clone(),
            cassette_key: self.cassette_key,
            started_at_ms: step.started_at_ms,
            duration_ms: step.duration_ms,
            ttft_ms: step.ttft_ms,
            input_tokens: step.input_tokens,
            output_tokens: step.output_tokens,
            cost_microdollars: step.cost_microdollars,
            replayed_from_cassette: step.replayed_from_cassette,
            request_hash: self.request_hash,
            response_hash: self.response_hash,
            outcome: Some(self.outcome),
            span: step.span.clone(),
        }
    }
}

const STEP_COLUMNS: &str = "step_index, kind, name, model_or_server, cassette_key, started_at_ms,
     duration_ms, ttft_ms, input_tokens, output_tokens, cost_microdollars, replayed_from_cassette,
     request_hash, response_hash, outcome, span_id, parent_span_id";

fn stored_step_from_row(r: &rusqlite::Row<'_>) -> rusqlite::Result<StoredStep> {
    let kind_str: String = r.get(1)?;
    let cost: i64 = r.get(10)?;
    let replayed: i32 = r.get(11)?;
    Ok(StoredStep {
        step_index: r.get(0)?,
        kind: StepKind::parse(&kind_str),
        name: r.get(2)?,
        model_or_server: r.get(3)?,
        cassette_key: r.get(4)?,
        started_at_ms: r.get(5)?,
        duration_ms: r.get(6)?,
        ttft_ms: r.get(7)?,
        input_tokens: r.get(8)?,
        output_tokens: r.get(9)?,
        cost_microdollars: cost as u64,
        replayed_from_cassette: replayed != 0,
        request_hash: r.get(12)?,
        response_hash: r.get(13)?,
        outcome: r
            .get::<_, Option<String>>(14)?
            .as_deref()
            .and_then(StepOutcome::parse),
        span: SpanLink {
            span_id: r.get(15)?,
            parent_span_id: r.get(16)?,
        },
    })
}

/// Gives a step recorded without a span of its own the place `span` has in the agent's trace.
fn place_in_trace(conn: &Connection, id: StepId, span: &SpanLink) -> Result<(), TraceFormatError> {
    if span.span_id.is_some() {
        conn.prepare_cached(
            "UPDATE steps SET span_id = ?2, parent_span_id = COALESCE(?3, parent_span_id)
             WHERE rowid = ?1 AND span_id IS NULL",
        )?
        .execute(params![id.0, span.span_id, span.parent_span_id])?;
    }
    Ok(())
}

fn insert_step(
    conn: &Connection,
    run_id: &str,
    step_index: u32,
    step: &StepInput,
    stored: &StoredPayloads,
) -> Result<(), TraceFormatError> {
    conn.prepare_cached(
        "INSERT INTO steps (
            run_id, step_index, kind, name, model_or_server, cassette_key,
            started_at_ms, duration_ms, ttft_ms, input_tokens, output_tokens,
            cost_microdollars, replayed_from_cassette, request_hash, response_hash,
            outcome, span_id, parent_span_id
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18)",
    )?
    .execute(params![
        run_id,
        step_index,
        step.kind.as_str(),
        step.name,
        step.model_or_server,
        stored.cassette_key,
        step.started_at_ms,
        step.duration_ms,
        step.ttft_ms,
        step.input_tokens,
        step.output_tokens,
        step.cost_microdollars as i64,
        i32::from(step.replayed_from_cassette),
        stored.request_hash,
        stored.response_hash,
        stored.outcome.as_str(),
        step.span.span_id,
        step.span.parent_span_id,
    ])?;
    Ok(())
}

/// Inserts a run forked from `parent_run_id` and copies the parent's steps `0..fork_step_index` into it as
/// cassette hits; returns how many there were.
fn insert_fork(
    conn: &Connection,
    parent_run_id: &str,
    new_run_id: &str,
    fork_step_index: u32,
    created_at_ms: i64,
) -> Result<u32, TraceFormatError> {
    let agent_name: Option<String> = conn
        .query_row(
            "SELECT agent_name FROM runs WHERE run_id = ?1",
            params![parent_run_id],
            |r| r.get(0),
        )
        .optional()?;
    let Some(agent_name) = agent_name else {
        return Err(TraceFormatError::MissingRun(parent_run_id.to_owned()));
    };
    let steps: u32 = conn.query_row(
        "SELECT COUNT(*) FROM steps WHERE run_id = ?1",
        params![parent_run_id],
        |r| r.get(0),
    )?;
    if fork_step_index > steps {
        return Err(TraceFormatError::ForkPastEnd {
            run_id: parent_run_id.to_owned(),
            steps,
            fork_step_index,
        });
    }
    conn.execute(
        "INSERT INTO runs (run_id, agent_name, created_at_ms, parent_run_id, fork_step_index)
         VALUES (?1, ?2, ?3, ?4, ?5)",
        params![
            new_run_id,
            agent_name,
            created_at_ms,
            parent_run_id,
            fork_step_index
        ],
    )?;
    let copied = conn.execute(
        "INSERT INTO steps (
            run_id, step_index, kind, name, model_or_server, cassette_key,
            started_at_ms, duration_ms, ttft_ms, input_tokens, output_tokens,
            cost_microdollars, replayed_from_cassette, request_hash, response_hash,
            outcome, span_id, parent_span_id
         )
         SELECT ?1, step_index, kind, name, model_or_server, cassette_key,
                ?2, 0, 0, input_tokens, output_tokens, 0, 1, request_hash, response_hash,
                outcome, span_id, parent_span_id
         FROM steps
         WHERE run_id = ?3 AND step_index < ?4
         ORDER BY step_index ASC",
        params![new_run_id, created_at_ms, parent_run_id, fork_step_index],
    )?;
    Ok(copied as u32)
}

/// Outcome of a successful [`TraceArchive::verify_integrity`] pass.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct IntegrityReport {
    /// Blobs decoded and matched against their SHA-256 key and stored size.
    pub blobs: u64,
    /// Deduplicated chunks of large blobs, each matched against its own SHA-256 key.
    pub chunks: u64,
    /// Total decoded payload bytes hashed.
    pub raw_bytes: u64,
    /// Step request/response hashes confirmed to resolve to a stored blob.
    pub step_references: u64,
}

/// A step as listings carry it, its payloads named by the digests they are stored under.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct StepOutline {
    pub step_index: u32,
    pub kind: StepKind,
    pub name: String,
    pub model_or_server: String,
    pub cassette_key: String,
    pub started_at_ms: i64,
    pub duration_ms: u32,
    pub ttft_ms: Option<u32>,
    pub input_tokens: u32,
    pub output_tokens: u32,
    pub cost_microdollars: u64,
    pub replayed_from_cassette: bool,
    pub outcome: Option<StepOutcome>,
    /// The step this one was made under: the agent a subagent's calls belong to.
    pub parent_step_index: Option<u32>,
    pub request_hash: String,
    pub response_hash: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct RunOutline {
    pub run_id: String,
    pub agent_name: String,
    pub created_at_ms: i64,
    pub parent_run_id: Option<String>,
    pub fork_step_index: Option<u32>,
    pub steps: Vec<StepOutline>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct ExportedStep {
    pub step_index: u32,
    pub kind: StepKind,
    pub name: String,
    pub model_or_server: String,
    pub cassette_key: String,
    pub started_at_ms: i64,
    pub duration_ms: u32,
    pub ttft_ms: Option<u32>,
    pub input_tokens: u32,
    pub output_tokens: u32,
    pub cost_microdollars: u64,
    pub replayed_from_cassette: bool,
    pub outcome: Option<StepOutcome>,
    pub parent_step_index: Option<u32>,
    pub request: Value,
    pub response: Value,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct ExportedRun {
    pub run_id: String,
    pub agent_name: String,
    pub created_at_ms: i64,
    pub parent_run_id: Option<String>,
    pub fork_step_index: Option<u32>,
    pub steps: Vec<ExportedStep>,
}

/// What a cassette key is made from besides the request, and one step that holds the key.
struct RecordedCall {
    kind: String,
    target: String,
    cassette_key: String,
    run_id: String,
    step_index: i64,
}

/// Checks the key of every call that sent `request` against the request itself.
/// Verifies `batch`'s blobs, whose chunks are all in `chunks`, and the cassette keys of the calls that sent
/// them. Payloads that begin alike are taken one after another, so that a session's requests, each of which
/// repeats the one before, are hashed for what is new in them. Whatever is not in order is verified again
/// the plain way, which tells what is wrong.
fn verify_alike(
    batch: &[StoredRow],
    chunks: &HashMap<RawDigest, Vec<u8>>,
    calls: &HashMap<String, Vec<RecordedCall>>,
) -> Vec<Result<usize, TraceFormatError>> {
    /// Rows a worker takes at a time: enough for neighbours to share beginnings, few enough to balance.
    const NEIGHBOURS: usize = 32;
    // Manifests in order put those that share their first chunks next to each other.
    let mut order: Vec<usize> = (0..batch.len()).collect();
    order.sort_unstable_by_key(|i| &batch[*i].payload);
    let groups: Vec<&[usize]> = order.chunks(NEIGHBOURS).collect();
    let verified = parallel_map(&groups, |group| {
        let (mut payloads, mut reader) = (PrefixHasher::default(), KeyReader::default());
        group
            .iter()
            .map(|i| verify_after(&batch[*i], chunks, calls, &mut payloads, &mut reader))
            .collect::<Vec<_>>()
    });
    let mut results: Vec<(usize, _)> = order
        .iter()
        .copied()
        .zip(verified.into_iter().flatten())
        .collect();
    results.sort_unstable_by_key(|(i, _)| *i);
    results.into_iter().map(|(_, result)| result).collect()
}

/// Verifies one row of [`verify_alike`], continuing the hashes of the rows before it.
fn verify_after(
    row: &StoredRow,
    chunks: &HashMap<RawDigest, Vec<u8>>,
    calls: &HashMap<String, Vec<RecordedCall>>,
    payloads: &mut PrefixHasher,
    reader: &mut KeyReader,
) -> Result<usize, TraceFormatError> {
    let calls = calls.get(&row.digest).map_or(&[][..], Vec::as_slice);
    let manifest = if row.codec == BlobCodec::Chunked.as_str() {
        Some(Cow::Borrowed(&row.payload[..]))
    } else if row.codec == BlobCodec::Grouped.as_str() {
        let groups = row.payload.as_chunks::<32>().0.iter();
        groups
            .map(|group| chunks.get(group).map(Vec::as_slice))
            .collect::<Option<Vec<_>>>()
            .filter(|_| row.payload.len().is_multiple_of(32))
            .map(|groups| Cow::Owned(groups.concat()))
    } else {
        None
    };
    if let Some(manifest) = manifest {
        let (manifest, extra) = manifest.as_chunks::<32>();
        let parts: Option<Vec<&[u8]>> = manifest
            .iter()
            .map(|chunk| chunks.get(chunk).map(Vec::as_slice))
            .collect();
        if let Some(parts) = parts
            && !manifest.is_empty()
            && extra.is_empty()
            && u64::try_from(row.raw_size).ok() == Some(parts.iter().map(|p| p.len() as u64).sum())
        {
            let digest = payloads.digest(parts);
            reader.spans.departs(payloads.shared());
            if hex_encode(&digest) == row.digest
                && calls
                    .iter()
                    .all(|call| has_cassette_key(call, payloads.text(), reader))
            {
                return Ok(payloads.text().len());
            }
        }
    }
    let payload = decode_verified_blob(
        &row.digest,
        &row.codec,
        row.raw_size,
        row.payload.clone(),
        &mut |chunk, out| {
            Ok(chunks
                .get(chunk)
                .map(|bytes| out.extend_from_slice(bytes))
                .is_some())
        },
    )?;
    verify_cassette_keys(calls, &payload)?;
    Ok(payload.len())
}

/// Recomputes cassette keys from the text of requests, remembering what they have in common.
#[derive(Default)]
struct KeyReader {
    spans: SpanReader,
    keys: PrefixHasher,
}

/// Whether the text of `request` shows `call`'s kind and key to be right, without parsing it.
fn has_cassette_key(call: &RecordedCall, request: &[u8], reader: &mut KeyReader) -> bool {
    if StepKind::parse(&call.kind).as_str() != call.kind {
        return false;
    }
    let Some(spans) = reader.spans.canonical_spans(request) else {
        return false;
    };
    let target = cassette_key_target(&call.kind, &call.target);
    let text = spans.into_iter().map(|span| &request[span]);
    hex_encode(
        &reader
            .keys
            .digest([target.as_bytes()].into_iter().chain(text)),
    ) == call.cassette_key
}

fn verify_cassette_keys(calls: &[RecordedCall], request: &[u8]) -> Result<(), TraceFormatError> {
    if calls
        .iter()
        .all(|call| has_cassette_key(call, request, &mut KeyReader::default()))
    {
        return Ok(());
    }
    // The key is wrong, or the request needs parsing to tell.
    let parsed: Value = serde_json::from_slice(request)?;
    for call in calls {
        let inconsistent = |reason: String| TraceFormatError::InconsistentStep {
            run_id: call.run_id.clone(),
            step_index: call.step_index,
            reason,
        };
        if StepKind::parse(&call.kind).as_str() != call.kind {
            return Err(inconsistent(format!("unknown kind `{}`", call.kind)));
        }
        let expected = cassette_key(&call.kind, &call.target, &parsed);
        if expected != call.cassette_key {
            return Err(inconsistent(format!(
                "its cassette key is `{}`, but its request makes `{expected}`",
                call.cassette_key
            )));
        }
    }
    Ok(())
}

/// One row of `blobs` or `chunks` as stored.
struct StoredRow {
    digest: String,
    codec: String,
    raw_size: i64,
    payload: Vec<u8>,
}

/// `items.iter().map(f).collect()`, spread over the machine's cores; results keep input order, so the
/// first failure reported is the same one a sequential pass would report.
fn parallel_map<T: Sync, R: Send>(items: &[T], f: impl Fn(&T) -> R + Sync) -> Vec<R> {
    let workers = std::thread::available_parallelism()
        .map_or(1, std::num::NonZero::get)
        .min(items.len());
    if workers <= 1 {
        return items.iter().map(f).collect();
    }
    let next = std::sync::atomic::AtomicUsize::new(0);
    let mut slots: Vec<Option<R>> = std::iter::repeat_with(|| None).take(items.len()).collect();
    std::thread::scope(|scope| {
        let handles: Vec<_> = (0..workers)
            .map(|_| {
                scope.spawn(|| {
                    let mut done = Vec::new();
                    loop {
                        let i = next.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        let Some(item) = items.get(i) else { break };
                        done.push((i, f(item)));
                    }
                    done
                })
            })
            .collect();
        for handle in handles {
            for (i, result) in handle
                .join()
                .unwrap_or_else(|panic| std::panic::resume_unwind(panic))
            {
                slots[i] = Some(result);
            }
        }
    });
    slots.into_iter().flatten().collect()
}

/// A SHA-256 digest as manifests list it.
type RawDigest = [u8; 32];

/// Appends the verified bytes of the chunk named by a digest to a buffer; `Ok(false)` if no such chunk.
type ChunkResolver<'a> = dyn FnMut(&RawDigest, &mut Vec<u8>) -> Result<bool, TraceFormatError> + 'a;

/// Decodes a stored blob and proves it is the payload its key names: the codec must be known, the
/// payload must decode to exactly `raw_size` bytes with nothing left over, and those bytes must hash to
/// `digest`. A chunked blob's manifest must list stored chunks, each of which passes the same checks
/// against its own key (inside `resolve_chunk`) before the reassembled whole is checked against the blob's.
///
/// Any tamper of a `codec`, `raw_size`, key, manifest, or payload byte that changes what it decodes to
/// fails one of these checks. The only payload bits outside them are the up-to-7 zero padding bits that
/// end a deflate stream: inflate ignores them, so flipping one yields the identical, hash-verified bytes.
fn decode_verified_blob(
    digest: &str,
    codec: &str,
    raw_size: i64,
    payload: Vec<u8>,
    resolve_chunk: &mut ChunkResolver<'_>,
) -> Result<Vec<u8>, TraceFormatError> {
    let expected_len = expected_len(digest, raw_size)?;
    let decoded = match BlobCodec::parse(codec)? {
        BlobCodec::Chunked => join_chunks(digest, &payload, expected_len, resolve_chunk)?,
        BlobCodec::Grouped => {
            // No chunk but the last is shorter than `MIN_CHUNK`, so this bounds the manifest.
            let longest = (expected_len / chunking::MIN_CHUNK as u64 + 1) * 32;
            let manifest = join_chunks(digest, &payload, longest, resolve_chunk)?;
            join_chunks(digest, &manifest, expected_len, resolve_chunk)?
        }
        leaf => decode_leaf(digest, leaf, expected_len, payload)?,
    };
    check_decoded(digest, expected_len, &decoded)?;
    Ok(decoded)
}

/// The chunks `manifest` lists, joined; `limit` is the most bytes they may come to.
fn join_chunks(
    digest: &str,
    manifest: &[u8],
    limit: u64,
    resolve_chunk: &mut ChunkResolver<'_>,
) -> Result<Vec<u8>, TraceFormatError> {
    let corrupt = |reason: String| TraceFormatError::CorruptBlob {
        digest: digest.to_owned(),
        reason,
    };
    if manifest.is_empty() || !manifest.len().is_multiple_of(32) {
        return Err(corrupt(format!(
            "chunk manifest of {} bytes is not a list of SHA-256 digests",
            manifest.len()
        )));
    }
    let mut out = Vec::with_capacity(usize::try_from(limit).unwrap_or(0).min(1 << 24));
    for chunk_digest in manifest.as_chunks::<32>().0 {
        let name = || hex_encode(chunk_digest);
        match resolve_chunk(chunk_digest, &mut out) {
            Ok(true) => {}
            Ok(false) => return Err(corrupt(format!("chunk `{}` is missing", name()))),
            Err(err) if err.is_integrity_failure() => {
                return Err(corrupt(format!("chunk `{}`: {err}", name())));
            }
            Err(err) => return Err(err),
        }
        if out.len() as u64 > limit {
            return Err(corrupt(format!("chunks exceed {limit} bytes")));
        }
    }
    Ok(out)
}

/// [`decode_verified_blob`] for a row that cannot reference chunks: a chunk, or a blob known to be a leaf.
fn decode_verified_leaf(
    digest: &str,
    codec: &str,
    raw_size: i64,
    payload: Vec<u8>,
) -> Result<Vec<u8>, TraceFormatError> {
    let expected_len = expected_len(digest, raw_size)?;
    let decoded = match BlobCodec::parse(codec)? {
        BlobCodec::Chunked | BlobCodec::Grouped => {
            return Err(TraceFormatError::UnsupportedCodec(codec.to_owned()));
        }
        leaf => decode_leaf(digest, leaf, expected_len, payload)?,
    };
    check_decoded(digest, expected_len, &decoded)?;
    Ok(decoded)
}

fn expected_len(digest: &str, raw_size: i64) -> Result<u64, TraceFormatError> {
    u64::try_from(raw_size).map_err(|_| TraceFormatError::CorruptBlob {
        digest: digest.to_owned(),
        reason: format!("negative raw_size {raw_size}"),
    })
}

fn decode_leaf(
    digest: &str,
    codec: BlobCodec,
    expected_len: u64,
    payload: Vec<u8>,
) -> Result<Vec<u8>, TraceFormatError> {
    let corrupt = |reason: String| TraceFormatError::CorruptBlob {
        digest: digest.to_owned(),
        reason,
    };
    match codec {
        BlobCodec::None => Ok(payload),
        BlobCodec::Deflate => {
            // Read one byte past `raw_size` so a payload that inflates larger is caught without
            // inflating an unbounded amount.
            let mut out =
                Vec::with_capacity(usize::try_from(expected_len).unwrap_or(0).min(1 << 24));
            let mut decoder = ZlibDecoder::new(&payload[..]);
            (&mut decoder)
                .take(expected_len.saturating_add(1))
                .read_to_end(&mut out)
                .map_err(|err| corrupt(format!("deflate stream does not decode: {err}")))?;
            if out.len() as u64 == expected_len && decoder.total_in() != payload.len() as u64 {
                return Err(corrupt(format!(
                    "{} bytes follow the end of the deflate stream",
                    payload.len() as u64 - decoder.total_in()
                )));
            }
            Ok(out)
        }
        BlobCodec::Chunked | BlobCodec::Grouped => Err(TraceFormatError::UnsupportedCodec(
            codec.as_str().to_owned(),
        )),
    }
}

fn check_decoded(digest: &str, expected_len: u64, decoded: &[u8]) -> Result<(), TraceFormatError> {
    if decoded.len() as u64 != expected_len {
        return Err(TraceFormatError::CorruptBlob {
            digest: digest.to_owned(),
            reason: format!(
                "decoded {} bytes but raw_size is {expected_len}",
                decoded.len()
            ),
        });
    }
    let actual = sha256_hex(decoded);
    if actual != digest {
        return Err(TraceFormatError::IntegrityMismatch {
            expected: digest.to_owned(),
            actual,
        });
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    /// A run of `steps` steps in a new archive at `path`.
    fn write_archive(path: &Path, steps: u32) {
        let mut archive = TraceArchive::open(path).expect("open");
        archive
            .create_run(&RunMetadata {
                run_id: "run".to_owned(),
                agent_name: "a".to_owned(),
                created_at_ms: 0,
                parent_run_id: None,
                fork_step_index: None,
            })
            .expect("run");
        for step_index in 0..steps {
            archive
                .append_step(
                    "run",
                    &StepInput {
                        step_index,
                        kind: StepKind::LlmCompletion,
                        name: "POST /v1/messages".to_owned(),
                        model_or_server: "m".to_owned(),
                        started_at_ms: i64::from(step_index),
                        duration_ms: 1,
                        ttft_ms: None,
                        input_tokens: 1,
                        output_tokens: 1,
                        cost_microdollars: 1,
                        replayed_from_cassette: false,
                        request_json: json!({"model": "m", "a": step_index}),
                        response_json: json!({"status": 200}),
                        span: SpanLink::default(),
                    },
                )
                .expect("step");
        }
    }

    #[test]
    fn outcomes_are_read_from_every_recorded_shape() {
        use StepOutcome::{Cancelled, Error, Incomplete, Ok};
        for (response, outcome) in [
            (json!({"status": 200, "body": {"error": null}}), Ok),
            (json!({"result": {"isError": false}}), Ok),
            (json!({"messages": []}), Ok),
            (json!({"status": 429, "body": {}}), Error),
            (json!({"status": 502, "upstream_error": "reset"}), Error),
            (
                json!({"status": 200, "body": {"error": {"message": "no"}}}),
                Error,
            ),
            (
                json!({"status": 200, "events": [{"data": "[DONE]"}, {"data": {"type": "error"}}]}),
                Error,
            ),
            (json!({"error": {"code": -1}}), Error),
            (json!({"result": {"isError": true}}), Error),
            (json!({"unanswered": true, "status": 500}), Error),
            (json!({"unanswered": true}), Incomplete),
            (
                json!({"status": 200, "client_disconnected": true}),
                Incomplete,
            ),
            (json!({"proxy_stopped": true}), Incomplete),
            (json!({"cancelled": true, "reason": "timed out"}), Cancelled),
        ] {
            assert_eq!(StepOutcome::of(&response), outcome, "{response}");
        }
    }

    #[test]
    fn steps_belong_to_the_nearest_enclosing_step() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("a.trace");
        write_archive(&path, 0);
        let mut archive = TraceArchive::open_existing(&path).expect("open");
        let mut add = |name: &str, span: Option<&str>, parent: Option<&str>| {
            archive
                .append_next_step(
                    "run",
                    &StepInput {
                        step_index: 0,
                        kind: StepKind::ToolCall,
                        name: name.to_owned(),
                        model_or_server: "t".to_owned(),
                        started_at_ms: 0,
                        duration_ms: 1,
                        ttft_ms: None,
                        input_tokens: 0,
                        output_tokens: 0,
                        cost_microdollars: 0,
                        replayed_from_cassette: false,
                        request_json: json!({ "name": name }),
                        response_json: json!({}),
                        span: SpanLink {
                            span_id: span.map(str::to_owned),
                            parent_span_id: parent.map(str::to_owned),
                        },
                    },
                )
                .expect("step");
        };
        add("agent", Some("a"), None);
        add("direct", Some("d"), Some("a"));
        add("through an http client", None, Some("h2"));
        add("lost", Some("l"), Some("nobody"));
        add("in circles", Some("c"), Some("x"));
        let links = [("h2", "h1"), ("h1", "a"), ("x", "y"), ("y", "x")]
            .map(|(span, parent)| (span.to_owned(), parent.to_owned()));
        archive
            .resolve_parents("run", &HashMap::from(links))
            .expect("resolve");
        let parents: Vec<Option<u32>> = archive.outline_runs().expect("runs")[0]
            .steps
            .iter()
            .map(|step| step.parent_step_index)
            .collect();
        assert_eq!(parents, [None, Some(0), Some(0), None, None]);
        archive.fork_run("run", "fork", 3, 1).expect("fork");
        assert_eq!(
            archive.outline_runs().expect("runs")[1].steps[2].parent_step_index,
            Some(0),
            "a fork's copies belong to its own copy of the agent"
        );
    }

    #[test]
    fn a_span_for_a_recorded_call_gives_it_its_place_in_the_trace() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("a.trace");
        write_archive(&path, 1);
        let mut archive = TraceArchive::open_existing(&path).expect("open");
        let span = |id: &str| StepInput {
            step_index: 0,
            kind: StepKind::LlmCompletion,
            name: "chat m".to_owned(),
            model_or_server: "m".to_owned(),
            started_at_ms: 0,
            duration_ms: 1,
            ttft_ms: None,
            input_tokens: 0,
            output_tokens: 0,
            cost_microdollars: 0,
            replayed_from_cassette: false,
            request_json: json!({}),
            response_json: json!({}),
            span: SpanLink {
                span_id: Some(id.to_owned()),
                parent_span_id: Some(format!("above {id}")),
            },
        };
        for id in ["first", "second"] {
            let kept = archive
                .append_next_step_unless_recorded("run", &span(id), (0, 0), |_, _| true)
                .expect("append");
            assert!(kept.is_none());
        }
        assert_eq!(
            archive.list_steps("run").expect("steps")[0].span,
            span("first").span,
            "the first span to match keeps the step"
        );
    }

    #[test]
    fn opening_for_reading_creates_and_changes_nothing() {
        let dir = tempfile::tempdir().expect("tempdir");
        let missing = dir.path().join("typo.trace");
        for open in [
            |path: &Path| TraceArchive::open_read_only(path),
            |path: &Path| TraceArchive::open_existing(path),
        ] {
            assert!(matches!(
                open(&missing),
                Err(TraceFormatError::MissingArchive(_))
            ));
            assert!(!missing.exists());
        }
        for (name, content) in [
            ("text", &b"not a database, but long enough to be read"[..]),
            ("empty", b""),
        ] {
            let path = dir.path().join(name);
            std::fs::write(&path, content).expect("write");
            assert!(
                matches!(
                    TraceArchive::open_read_only(&path),
                    Err(TraceFormatError::NotAnArchive(_))
                ),
                "{name}"
            );
            assert_eq!(std::fs::read(&path).expect("read"), content, "{name}");
        }

        let path = dir.path().join("a.trace");
        write_archive(&path, 1);
        // An archive of the first schema version: no chunks.
        Connection::open(&path)
            .and_then(|c| {
                c.execute_batch(
                    "UPDATE meta SET value = '1'; DROP TABLE chunks;
                     ALTER TABLE steps DROP COLUMN outcome; ALTER TABLE steps DROP COLUMN span_id;
                     ALTER TABLE steps DROP COLUMN parent_span_id;
                     PRAGMA wal_checkpoint(TRUNCATE);",
                )
            })
            .expect("downgrade");
        let before = std::fs::read(&path).expect("read");
        let archive = TraceArchive::open_read_only(&path).expect("open");
        archive.verify_integrity().expect("verifies");
        let step = archive
            .export_runs()
            .expect("export")
            .remove(0)
            .steps
            .remove(0);
        assert_eq!((step.outcome, step.parent_step_index), (None, None));
        drop(archive);
        assert_eq!(std::fs::read(&path).expect("read"), before);
        for suffix in ["-wal", "-shm"] {
            let beside = dir.path().join(format!("a.trace{suffix}"));
            assert!(!beside.exists(), "{} left behind", beside.display());
        }
    }

    #[cfg(unix)]
    #[test]
    fn an_archive_on_read_only_media_can_be_read() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().expect("tempdir");
        let folder = dir.path().join("100% read?only #1 é");
        std::fs::create_dir(&folder).expect("folder");
        let path = folder.join("a.trace");
        write_archive(&path, 2);
        let allow = |path: &Path, mode| {
            std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).expect("chmod");
        };
        allow(&path, 0o444);
        allow(&folder, 0o555);
        let read = TraceArchive::open_read_only(&path).and_then(|a| a.verify_integrity());
        allow(&folder, 0o755);
        assert_eq!(read.expect("verifies").step_references, 4);
    }

    #[test]
    fn a_run_cannot_be_forked_past_its_end() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("a.trace");
        write_archive(&path, 2);
        let mut archive = TraceArchive::open_existing(&path).expect("open");
        assert_eq!(archive.fork_run("run", "whole", 2, 0).expect("at end"), 2);
        assert!(matches!(
            archive.fork_run("run", "past", 3, 0),
            Err(TraceFormatError::ForkPastEnd { steps: 2, .. })
        ));
        assert_eq!(archive.summarize_runs().expect("runs").len(), 2);
    }

    #[test]
    fn verify_checks_what_steps_and_runs_say_about_each_other() {
        for (damage, expected) in [
            (
                "UPDATE steps SET cassette_key = 'beef' WHERE step_index = 1",
                "cassette key is `beef`",
            ),
            (
                "UPDATE steps SET model_or_server = 'other' WHERE step_index = 0",
                "step 0 of run `run`",
            ),
            (
                "UPDATE steps SET kind = 'embedding' WHERE step_index = 0",
                "step 0 of run `run`",
            ),
            (
                "UPDATE steps SET kind = 'telepathy' WHERE step_index = 0",
                "unknown kind `telepathy`",
            ),
            (
                "UPDATE steps SET request_hash = (SELECT request_hash FROM steps WHERE step_index = 1)
                 WHERE step_index = 0",
                "step 0 of run `run`",
            ),
            (
                "DELETE FROM steps WHERE step_index = 1",
                "step 1 is missing",
            ),
            (
                "UPDATE runs SET parent_run_id = 'nobody'",
                "parent run `nobody`",
            ),
        ] {
            let dir = tempfile::tempdir().expect("tempdir");
            let path = dir.path().join("a.trace");
            write_archive(&path, 3);
            let archive = TraceArchive::open_existing(&path).expect("open");
            archive.verify_integrity().expect("verifies untouched");
            archive.conn.execute_batch(damage).expect("damage");
            let err = archive.verify_integrity().expect_err(damage);
            assert!(err.is_integrity_failure(), "{damage}: {err}");
            assert!(err.to_string().contains(expected), "{damage}: {err}");
        }
    }

    use serde_json::json;

    use super::*;

    #[test]
    fn canonical_cassette_hash_is_key_order_invariant() {
        let a = json!({"messages": [{"role": "user", "content": "hi"}], "temperature": 0});
        let b = json!({"temperature": 0, "messages": [{"content": "hi", "role": "user"}]});
        assert_eq!(
            compute_cassette_key(StepKind::LlmCompletion, "claude-sonnet-4-6", &a),
            compute_cassette_key(StepKind::LlmCompletion, "claude-sonnet-4-6", &b),
        );
    }

    #[derive(Deserialize)]
    struct CanonicalCase {
        name: String,
        input: String,
        canonical: String,
        #[serde(rename = "cassetteKey")]
        cassette_key: String,
    }

    /// The same golden file is asserted by `packages/core/test/canonical.test.ts`, so a payload parsed from
    /// identical wire bytes canonicalizes identically in Rust and TypeScript.
    #[test]
    fn canonical_json_matches_the_shared_cross_runtime_golden_file() {
        let cases: Vec<CanonicalCase> =
            serde_json::from_str(include_str!("../../../fixtures/canonical-json.json"))
                .expect("golden file");
        assert!(cases.len() >= 10);
        for case in cases {
            let value: Value = serde_json::from_str(&case.input).expect(&case.name);
            assert_eq!(canonical_json(&value), case.canonical, "{}", case.name);
            assert_eq!(
                compute_cassette_key(StepKind::LlmCompletion, "claude-sonnet-4-6", &value),
                case.cassette_key,
                "{}",
                case.name
            );
        }
    }

    /// The oracle is ECMAScript's QuoteJSONString written out by hand, independent of serde_json.
    #[test]
    fn json_string_escaping_follows_ecmascript_quote_json_string() {
        fn quote_json_string(s: &str) -> String {
            let mut out = String::from('"');
            for c in s.chars() {
                match c {
                    '\u{8}' => out.push_str("\\b"),
                    '\t' => out.push_str("\\t"),
                    '\n' => out.push_str("\\n"),
                    '\u{c}' => out.push_str("\\f"),
                    '\r' => out.push_str("\\r"),
                    '"' => out.push_str("\\\""),
                    '\\' => out.push_str("\\\\"),
                    c if u32::from(c) < 0x20 => {
                        let _ = write!(out, "\\u{:04x}", u32::from(c));
                    }
                    c => out.push(c),
                }
            }
            out.push('"');
            out
        }
        let mut samples: Vec<String> = (0_u8..=0x7F).map(|b| char::from(b).to_string()).collect();
        samples.extend(
            [
                "",
                "plain",
                "é 안녕 🦀",
                "\u{2028}\u{2029}\u{FEFF}",
                "a\"b\\c\u{1}\u{1f}\u{7f}",
            ]
            .map(str::to_owned),
        );
        // Every escaped byte at every offset of the eight-byte scan, between ASCII and multi-byte text.
        for special in (0_u8..0x20).chain(*b"\"\\").map(char::from) {
            for filler in ["abcdefghijklmnopq", "é안🦀éé안🦀"] {
                let chars: Vec<char> = filler.chars().collect();
                for at in 0..=chars.len() {
                    let mut sample: String = chars[..at].iter().collect();
                    sample.push(special);
                    sample.extend(&chars[at..]);
                    sample.push(special);
                    samples.push(sample);
                }
            }
        }
        for sample in samples {
            let mut ours = Vec::new();
            write_json_string(&sample, &mut ours);
            assert_eq!(
                String::from_utf8(ours).expect("utf-8"),
                quote_json_string(&sample),
                "{sample:?}"
            );
        }
    }

    #[test]
    fn cassette_keys_hash_exactly_the_canonical_text_across_hash_blocks() {
        // Strings longer than the hasher's 64 KiB block, with escapes and multi-byte characters on both
        // sides of every block boundary, keyed by streaming and by hashing the materialized text.
        let line = "fn main() {\n\tprintln!(\"é 안 🦀 \\\\ {}\", 1);\u{1}\n}\n";
        for len in [65_535, 65_536, 65_537, 200_003] {
            let text: String = line.chars().cycle().take(len).collect();
            let request = json!({ "messages": [{ "content": text, "role": "user" }], "z": [text] });
            assert_eq!(
                compute_cassette_key(StepKind::LlmCompletion, "m", &request),
                sha256_hex(format!("llm_completion:m:{}", canonical_json(&request)).as_bytes()),
                "{len}"
            );
        }
    }

    #[test]
    fn utf16_order_is_utf16_code_unit_order() {
        let alphabet = [
            "",
            "a",
            "Z",
            "é",
            "\u{7f}",
            "\u{80}",
            "\u{e000}",
            "\u{fb33}",
            "\u{ffff}",
            "😀",
            "\u{10000}",
            "ab",
        ];
        for a in alphabet {
            for b in alphabet {
                for (x, y) in [
                    (a.to_owned(), b.to_owned()),
                    (format!("k{a}"), format!("k{b}x")),
                ] {
                    assert_eq!(
                        utf16_order(&x, &y),
                        x.encode_utf16().cmp(y.encode_utf16()),
                        "{x:?} vs {y:?}"
                    );
                }
            }
        }
    }

    #[test]
    fn ecmascript_number_formatting_round_trips_every_shortest_digit_count() {
        // Powers of ten and digit strings across every exponent the formatter branches on.
        for exponent in -330..=310 {
            for mantissa in ["1", "1.5", "9.999999999999999", "2.2250738585072014"] {
                let Ok(value) = format!("{mantissa}e{exponent}").parse::<f64>() else {
                    continue;
                };
                if !value.is_finite() || value == 0.0 {
                    continue;
                }
                let mut out = String::new();
                write_ecmascript_number(
                    &serde_json::Number::from_f64(value).expect("finite"),
                    &mut out,
                );
                assert_eq!(out.parse::<f64>().expect(&out), value, "{out}");
                let plain = (1e-6..1e21).contains(&value);
                assert_eq!(!out.contains('e'), plain, "{out}");
            }
        }
    }

    /// Flips every bit of every stored byte, one at a time, in every column of every `blobs` and `chunks`
    /// row: a deflated blob, a raw blob, a chunked blob's manifest, and each of its chunks. Each flip must
    /// fail verification with an integrity error, never an unrelated one. The sole exception is a flip of
    /// the deflate padding bits in the byte before the Adler-32 trailer, which inflates to the identical
    /// payload: those must verify and must still decode to the original bytes.
    #[test]
    fn verify_detects_every_single_bit_flip_in_every_blob_and_chunk_column() {
        let mut archive = TraceArchive::open_in_memory().expect("open");
        archive
            .create_run(&RunMetadata {
                run_id: "r".to_owned(),
                agent_name: "a".to_owned(),
                created_at_ms: 0,
                parent_run_id: None,
                fork_step_index: None,
            })
            .expect("run");
        let large = (0..1_000).fold(String::new(), |mut out, i| {
            let _ = writeln!(out, "line {i}: tool output");
            out
        });
        for (step_index, request_json) in [
            // A compressible payload (stored deflated), and one past the chunking threshold.
            (0, json!({"system": "You are a careful agent. ".repeat(24)})),
            (1, json!({"system": large})),
        ] {
            archive
                .append_step(
                    "r",
                    &StepInput {
                        step_index,
                        kind: StepKind::LlmCompletion,
                        name: "s".to_owned(),
                        model_or_server: "m".to_owned(),
                        started_at_ms: 0,
                        duration_ms: 1,
                        ttft_ms: None,
                        input_tokens: 0,
                        output_tokens: 0,
                        cost_microdollars: 0,
                        replayed_from_cassette: false,
                        request_json,
                        // Short, so stored raw.
                        response_json: json!({"ok": true}),
                        span: SpanLink::default(),
                    },
                )
                .expect("step");
        }
        let clean = archive.verify_integrity().expect("clean archive verifies");
        assert_eq!((clean.blobs, clean.step_references), (3, 4));
        assert!(clean.chunks >= 3, "{clean:?}");

        let mut rows: Vec<(&str, String, String, i64, Vec<u8>)> = Vec::new();
        for table in ["blobs", "chunks"] {
            let mut stmt = archive
                .conn
                .prepare(&format!(
                    "SELECT sha256, codec, raw_size, payload FROM {table} ORDER BY codec, sha256"
                ))
                .expect("prepare");
            let found: Vec<(String, String, i64, Vec<u8>)> = stmt
                .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))
                .expect("query")
                .collect::<Result<_, _>>()
                .expect("rows");
            rows.extend(found.into_iter().map(|(d, c, n, p)| (table, d, c, n, p)));
        }
        let codecs: std::collections::BTreeSet<_> =
            rows.iter().map(|r| (r.0, r.2.as_str())).collect();
        assert!(codecs.contains(&("blobs", "chunked")), "{codecs:?}");
        assert!(codecs.contains(&("blobs", "deflate")), "{codecs:?}");
        assert!(codecs.contains(&("blobs", "none")), "{codecs:?}");
        assert!(codecs.contains(&("chunks", "deflate")), "{codecs:?}");
        archive
            .conn
            .execute_batch("PRAGMA foreign_keys = OFF")
            .expect("fk off");

        let assert_detected = |archive: &TraceArchive, what: &str| match archive.verify_integrity()
        {
            Err(
                TraceFormatError::IntegrityMismatch { .. }
                | TraceFormatError::CorruptBlob { .. }
                | TraceFormatError::UnsupportedCodec(_)
                | TraceFormatError::DanglingBlobReference { .. },
            ) => {}
            other => panic!("{what}: tamper not detected: {other:?}"),
        };
        let set = |archive: &TraceArchive,
                   table: &str,
                   column: &str,
                   value: &dyn rusqlite::ToSql,
                   key: &str| {
            archive
                .conn
                .execute(
                    &format!("UPDATE {table} SET {column} = ?1 WHERE sha256 = ?2"),
                    params![value, key],
                )
                .expect("update");
        };
        let originals: Vec<Vec<u8>> = rows
            .iter()
            .filter(|r| r.0 == "blobs")
            .map(|r| archive.get_blob(&r.1).expect("decode").expect("stored"))
            .collect();
        let decodes_unchanged = |archive: &TraceArchive| {
            rows.iter()
                .filter(|r| r.0 == "blobs")
                .zip(&originals)
                .all(|(r, original)| {
                    archive.get_blob(&r.1).ok().flatten().as_ref() == Some(original)
                })
        };

        let mut flips = 0;
        let mut content_neutral = Vec::new();
        for (table, digest, codec, raw_size, payload) in &rows {
            let what = format!("{table} {codec} {}", &digest[..8]);
            for byte in 0..payload.len() {
                for bit in 0..8 {
                    let mut tampered = payload.clone();
                    tampered[byte] ^= 1 << bit;
                    set(&archive, table, "payload", &tampered, digest);
                    if archive.verify_integrity().is_ok() {
                        assert!(
                            decodes_unchanged(&archive),
                            "{what} byte {byte} bit {bit} changed data"
                        );
                        content_neutral.push((*table, codec.clone(), payload.len() - byte));
                    } else {
                        assert_detected(&archive, &format!("{what} payload byte {byte} bit {bit}"));
                    }
                    flips += 1;
                }
            }
            let mut appended = payload.clone();
            appended.extend_from_slice(b"\x00junk");
            set(&archive, table, "payload", &appended, digest);
            assert_detected(&archive, &format!("{what} payload with trailing bytes"));
            set(&archive, table, "payload", payload, digest);

            for bit in 0..63 {
                set(
                    &archive,
                    table,
                    "raw_size",
                    &(raw_size ^ (1_i64 << bit)),
                    digest,
                );
                assert_detected(&archive, &format!("{what} raw_size bit {bit}"));
                flips += 1;
            }
            set(&archive, table, "raw_size", raw_size, digest);

            for (byte, original) in codec.bytes().enumerate() {
                for bit in 0..7 {
                    let mut tampered = codec.clone().into_bytes();
                    tampered[byte] = original ^ (1 << bit);
                    let tampered = String::from_utf8(tampered).expect("ascii");
                    set(&archive, table, "codec", &tampered, digest);
                    assert_detected(&archive, &format!("{what} codec `{tampered}`"));
                    flips += 1;
                }
            }
            for other in ["none", "deflate", "chunked"]
                .iter()
                .filter(|c| *c != codec)
            {
                set(&archive, table, "codec", other, digest);
                assert_detected(&archive, &format!("{what} codec swapped to {other}"));
            }
            set(&archive, table, "codec", codec, digest);

            for byte in 0..digest.len() {
                let replacement = if digest.as_bytes()[byte] == b'0' {
                    "1"
                } else {
                    "0"
                };
                let mut tampered = digest.clone();
                tampered.replace_range(byte..=byte, replacement);
                set(&archive, table, "sha256", &tampered, digest);
                assert_detected(&archive, &format!("{what} key char {byte}"));
                set(&archive, table, "sha256", digest, &tampered);
                flips += 1;
            }
            archive
                .verify_integrity()
                .expect("restored archive verifies");
        }
        let expected_flips: usize = rows
            .iter()
            .map(|(_, digest, codec, _, payload)| {
                payload.len() * 8 + 63 + codec.len() * 7 + digest.len()
            })
            .sum();
        assert_eq!(flips, expected_flips);
        // Only deflate padding bits (in the byte just before the 4-byte Adler-32 trailer, counted from the
        // end) may be content-neutral, at most 7 per deflated row.
        let deflated_rows = rows.iter().filter(|r| r.2 == "deflate").count();
        assert!(
            content_neutral.len() <= 7 * deflated_rows,
            "{content_neutral:?}"
        );
        assert!(
            content_neutral
                .iter()
                .all(|(_, codec, from_end)| codec == "deflate" && *from_end == 5),
            "{content_neutral:?}"
        );

        let (_, digest, ..) = rows.iter().find(|r| r.0 == "chunks").expect("a chunk");
        archive
            .conn
            .execute("DELETE FROM chunks WHERE sha256 = ?1", params![digest])
            .expect("delete chunk");
        match archive.verify_integrity() {
            Err(TraceFormatError::CorruptBlob { reason, .. }) => {
                assert_eq!(reason, format!("chunk `{digest}` is missing"));
            }
            other => panic!("deleted chunk not detected: {other:?}"),
        }

        let (_, digest, ..) = rows
            .iter()
            .find(|r| r.0 == "blobs" && r.2 == "none")
            .expect("raw blob");
        archive
            .conn
            .execute("DELETE FROM blobs WHERE sha256 = ?1", params![digest])
            .expect("delete blob");
        archive
            .conn
            .execute_batch("DELETE FROM chunks")
            .expect("drop chunks");
        archive
            .conn
            .execute("DELETE FROM blobs WHERE codec = 'chunked'", [])
            .expect("drop chunked blob");
        match archive.verify_integrity() {
            // Step 0's response (the raw blob) is the first reference, in (run, step) order, left dangling.
            Err(TraceFormatError::DanglingBlobReference {
                run_id,
                step_index,
                digest: missing,
            }) => assert_eq!((run_id.as_str(), step_index, &missing), ("r", 0, digest)),
            other => panic!("deleted blob not detected: {other:?}"),
        }
    }

    #[test]
    fn deduplicates_chunks_shared_by_different_large_payloads() {
        let mut archive = TraceArchive::open_in_memory().expect("open");
        let context = (0..2_000).fold(String::new(), |mut out, i| {
            let _ = writeln!(out, "rule {i}: be precise");
            out
        });
        let first = format!("{{\"history\":[],\"system\":{context:?}}}");
        let second = format!("{{\"history\":[\"one more turn\"],\"system\":{context:?}}}");
        let a = archive.put_blob(first.as_bytes()).expect("first");
        let chunks_after_first: i64 = archive
            .conn
            .query_row("SELECT COUNT(*) FROM chunks", [], |r| r.get(0))
            .expect("count");
        let b = archive.put_blob(second.as_bytes()).expect("second");
        let chunks_after_second: i64 = archive
            .conn
            .query_row("SELECT COUNT(*) FROM chunks", [], |r| r.get(0))
            .expect("count");
        assert!(chunks_after_first >= 8, "{chunks_after_first}");
        // Only the chunks around the insertion point are new.
        assert!(
            chunks_after_second - chunks_after_first <= 2,
            "{chunks_after_second}"
        );
        assert_eq!(archive.get_blob(&a).expect("a"), Some(first.into_bytes()));
        assert_eq!(archive.get_blob(&b).expect("b"), Some(second.into_bytes()));
    }

    /// `len` bytes of text that deflates poorly, the same for the same `seed`.
    fn long_text(seed: u64, len: usize) -> Vec<u8> {
        let mut state = seed;
        (0..len)
            .map(|_| {
                state = state
                    .wrapping_mul(6_364_136_223_846_793_005)
                    .wrapping_add(1_442_695_040_888_963_407);
                b'a' + (state >> 59) as u8 % 26
            })
            .collect()
    }

    /// A long session's requests each list hundreds of chunks. In groups, a list costs what is new in it.
    #[test]
    fn a_long_manifest_is_stored_in_groups_shared_between_payloads() {
        let mut archive = TraceArchive::open_in_memory().expect("open");
        let stored = |archive: &TraceArchive| -> i64 {
            archive
                .conn
                .query_row(
                    "SELECT (SELECT SUM(LENGTH(payload)) FROM blobs)
                          + (SELECT SUM(LENGTH(payload)) FROM chunks)",
                    [],
                    |r| r.get(0),
                )
                .expect("size")
        };
        let mut history = long_text(1, 2_000_000);
        let first = archive.put_blob(&history).expect("first");
        let codec: String = archive
            .conn
            .query_row("SELECT codec FROM blobs", [], |r| r.get(0))
            .expect("codec");
        assert_eq!(codec, "grouped");
        assert_eq!(
            archive.get_blob(&first).expect("read").as_deref(),
            Some(&history[..])
        );
        let before = stored(&archive);
        let message = long_text(2, 1_000);
        history.extend_from_slice(&message);
        let second = archive.put_blob(&history).expect("second");
        assert_eq!(archive.get_blob(&second).expect("read"), Some(history));
        let added = stored(&archive) - before;
        // The last chunk again with the message, the last group, and the list of about 40 groups; the
        // manifest alone would be over 15 KB.
        assert!(added < 14_000, "{added} bytes for a 1,000-byte message");
        archive.verify_integrity().expect("verifies");
    }

    #[test]
    fn verify_detects_damage_anywhere_in_a_grouped_payload() {
        let mut archive = TraceArchive::open_in_memory().expect("open");
        let digest = archive.put_blob(&long_text(3, 400_000)).expect("put");
        let group: String = archive
            .conn
            .query_row(
                "SELECT sha256 FROM chunks WHERE codec = 'none' ORDER BY raw_size LIMIT 1",
                [],
                |r| r.get(0),
            )
            .expect("group");
        for (table, key) in [("blobs", &digest), ("chunks", &group)] {
            let select = format!("SELECT payload FROM {table} WHERE sha256 = ?1");
            let update = format!("UPDATE {table} SET payload = ?1 WHERE sha256 = ?2");
            let clean: Vec<u8> = archive
                .conn
                .query_row(&select, params![key], |r| r.get(0))
                .expect("payload");
            for at in (0..clean.len()).step_by(41).chain([clean.len() - 1]) {
                let mut bent = clean.clone();
                bent[at] ^= 1;
                archive
                    .conn
                    .execute(&update, params![bent, key])
                    .expect("damage");
                let err = archive.verify_integrity().expect_err(table);
                assert!(err.is_integrity_failure(), "{table} byte {at}: {err}");
            }
            let shorter = &clean[..clean.len() - 32];
            archive
                .conn
                .execute(&update, params![shorter, key])
                .expect("cut");
            assert!(archive.verify_integrity().is_err(), "{table} cut short");
            archive
                .conn
                .execute(&update, params![clean, key])
                .expect("restore");
            archive.verify_integrity().expect("restored");
        }
    }

    #[test]
    fn a_bundle_writes_each_payload_once() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("a.trace");
        write_archive(&path, 4);
        let mut archive = TraceArchive::open_existing(&path).expect("open");
        for fork in 0..5 {
            archive
                .fork_run("run", &format!("fork-{fork}"), 4, 1)
                .expect("fork");
        }
        let bundle: Value =
            serde_json::from_slice(&archive.export_bundle().expect("export")).expect("JSON");
        assert_eq!(bundle["version"], BUNDLE_VERSION);
        let payloads = bundle["payloads"].as_object().expect("payloads");
        assert_eq!(payloads.len(), 5, "4 requests and the response they share");
        let whole = archive.export_runs().expect("runs");
        for (run, whole) in bundle["runs"].as_array().expect("runs").iter().zip(&whole) {
            assert_eq!(run["runId"], whole.run_id.as_str());
            for (step, whole) in run["steps"]
                .as_array()
                .expect("steps")
                .iter()
                .zip(&whole.steps)
            {
                let payload = |field: &str| &payloads[step[field].as_str().expect("digest")];
                assert_eq!(payload("requestHash"), &whole.request);
                assert_eq!(payload("responseHash"), &whole.response);
            }
        }
    }

    #[test]
    fn looking_a_span_up_reads_only_calls_that_started_when_it_did() {
        let archive = TraceArchive::open_in_memory().expect("open");
        let plan: String = archive
            .conn
            .query_row(
                &format!(
                    "EXPLAIN QUERY PLAN SELECT {STEP_COLUMNS}, rowid FROM steps
                     WHERE run_id = 'r' AND kind = 'llm_completion' AND started_at_ms BETWEEN 1 AND 2
                       AND replayed_from_cassette = 0"
                ),
                [],
                |r| r.get(3),
            )
            .expect("plan");
        assert!(
            plan.contains(
                "idx_steps_live_start (run_id=? AND kind=? AND started_at_ms>? AND started_at_ms<?)"
            ),
            "{plan}"
        );
    }

    #[test]
    fn opening_upgrades_v1_archives_and_refuses_newer_ones() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("v1.trace");
        {
            let conn = Connection::open(&path).expect("raw");
            conn.execute_batch(
                "CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
                 INSERT INTO meta VALUES ('schema_version', '1');",
            )
            .expect("v1 meta");
        }
        let archive = TraceArchive::open(&path).expect("v1 opens");
        let version: String = archive
            .conn
            .query_row(
                "SELECT value FROM meta WHERE key = 'schema_version'",
                [],
                |r| r.get(0),
            )
            .expect("version");
        assert_eq!(version, TRACE_SCHEMA_VERSION.to_string());
        drop(archive);

        Connection::open(&path)
            .expect("raw")
            .execute(
                "UPDATE meta SET value = '99' WHERE key = 'schema_version'",
                [],
            )
            .expect("bump");
        assert!(matches!(
            TraceArchive::open(&path),
            Err(TraceFormatError::UnsupportedSchemaVersion(v)) if v == "99"
        ));
    }

    #[test]
    fn get_blob_refuses_payloads_that_decode_past_raw_size() {
        let mut archive = TraceArchive::open_in_memory().expect("open");
        for (len, expected) in [
            (8 * 1024, "decoded 17 bytes but raw_size is 16"),
            (64 * 1024, "chunks exceed 16 bytes"),
        ] {
            let digest = archive.put_blob(&vec![b'a'; len]).expect("put");
            archive
                .conn
                .execute(
                    "UPDATE blobs SET raw_size = 16 WHERE sha256 = ?1",
                    params![digest],
                )
                .expect("shrink raw_size");
            match archive.get_blob(&digest) {
                Err(TraceFormatError::CorruptBlob { reason, .. }) => assert_eq!(reason, expected),
                other => panic!("{len}: oversized decode not refused: {other:?}"),
            }
        }
    }

    #[test]
    fn archive_round_trip_deduplicates_blobs_and_forks_cleanly() {
        let dir = tempfile::tempdir().expect("tempdir");
        let trace_path = dir.path().join("session.trace");
        let mut archive = TraceArchive::open(&trace_path).expect("open archive");

        archive
            .create_run(&RunMetadata {
                run_id: "run-root".to_owned(),
                agent_name: "planner".to_owned(),
                created_at_ms: 1_764_590_000_000,
                parent_run_id: None,
                fork_step_index: None,
            })
            .expect("create root run");

        let large_payload = "context line ".repeat(64);
        let step0 = archive
            .append_step(
                "run-root",
                &StepInput {
                    step_index: 0,
                    kind: StepKind::LlmCompletion,
                    name: "plan_query".to_owned(),
                    model_or_server: "gpt-5.4".to_owned(),
                    started_at_ms: 1_764_590_000_010,
                    duration_ms: 420,
                    ttft_ms: Some(95),
                    input_tokens: 1_200,
                    output_tokens: 180,
                    cost_microdollars: 4_500,
                    replayed_from_cassette: false,
                    request_json: json!({"prompt": large_payload}),
                    response_json: json!({"tool": "search_docs", "args": {"q": "sqlite wal"}}),
                    span: SpanLink::default(),
                },
            )
            .expect("append step 0");

        archive
            .append_step(
                "run-root",
                &StepInput {
                    step_index: 1,
                    kind: StepKind::McpToolCall,
                    name: "tools/call:search_docs".to_owned(),
                    model_or_server: "mcp://docs-index".to_owned(),
                    started_at_ms: 1_764_590_000_450,
                    duration_ms: 38,
                    ttft_ms: None,
                    input_tokens: 0,
                    output_tokens: 0,
                    cost_microdollars: 0,
                    replayed_from_cassette: false,
                    request_json: json!({"method": "tools/call", "params": {"q": "sqlite wal"}}),
                    response_json: json!({"hits": 3}),
                    span: SpanLink::default(),
                },
            )
            .expect("append step 1");

        let hit = archive
            .lookup_cassette(&step0.cassette_key)
            .expect("lookup")
            .expect("cassette present");
        assert_eq!(hit["tool"], "search_docs");

        let copied = archive
            .fork_run("run-root", "run-fork-1", 1, 1_764_590_005_000)
            .expect("fork");
        assert_eq!(copied, 1);

        let forked_steps = archive.list_steps("run-fork-1").expect("list fork steps");
        assert_eq!(forked_steps.len(), 1);
        assert!(forked_steps[0].replayed_from_cassette);
        assert_eq!(forked_steps[0].cost_microdollars, 0);

        let report = archive.verify_integrity().expect("verify blobs");
        assert_eq!(report.blobs, 4);
        assert_eq!(report.step_references, 6);

        let exported = archive.export_runs().expect("export");
        assert_eq!(
            exported
                .iter()
                .map(|r| (r.run_id.as_str(), r.steps.len()))
                .collect::<Vec<_>>(),
            [("run-root", 2), ("run-fork-1", 1)]
        );
        assert_eq!(
            exported[1].steps[0].request,
            json!({"prompt": large_payload})
        );
        assert_eq!(exported[1].parent_run_id.as_deref(), Some("run-root"));
        let wire = serde_json::to_value(&exported[1]).expect("serialize");
        assert_eq!(wire["forkStepIndex"], 1);
        assert_eq!(wire["steps"][0]["modelOrServer"], "gpt-5.4");
        assert_eq!(wire["steps"][0]["replayedFromCassette"], true);
    }

    fn live_step(name: &str, request: Value) -> StepInput {
        StepInput {
            step_index: u32::MAX,
            kind: StepKind::McpRequest,
            name: name.to_owned(),
            model_or_server: "mcp://fs".to_owned(),
            started_at_ms: 1,
            duration_ms: 2,
            ttft_ms: None,
            input_tokens: 0,
            output_tokens: 0,
            cost_microdollars: 0,
            replayed_from_cassette: false,
            request_json: request,
            response_json: serde_json::json!({"result": {}}),
            span: SpanLink::default(),
        }
    }

    /// `lumen-trace proxy` and `lumen-trace mcp` record one run from two processes; each holds its own
    /// connection. Indices must come out contiguous and unique, and shared payloads stored once.
    #[test]
    fn recorders_on_separate_connections_append_to_one_run_without_collisions() {
        const PER_WRITER: usize = 150;
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("shared.trace");
        let run = RunMetadata {
            run_id: "run-live".to_owned(),
            agent_name: "agent".to_owned(),
            created_at_ms: 1,
            parent_run_id: None,
            fork_step_index: None,
        };
        let writers: Vec<_> = (0..3)
            .map(|writer| {
                let path = path.clone();
                let run = run.clone();
                std::thread::spawn(move || {
                    let mut archive = TraceArchive::open(&path).expect("open");
                    archive.ensure_run(&run).expect("ensure run");
                    (0..PER_WRITER)
                        .map(|i| {
                            // Every writer stores the same large payload too, racing on its blob and chunks.
                            let shared = "shared context ".repeat(2_000);
                            archive
                                .append_next_step(
                                    "run-live",
                                    &live_step(
                                        &format!("w{writer}-{i}"),
                                        serde_json::json!({"shared": shared, "i": i}),
                                    ),
                                )
                                .expect("append")
                                .step_index
                        })
                        .collect::<Vec<u32>>()
                })
            })
            .collect();
        let mut indices: Vec<u32> = writers
            .into_iter()
            .flat_map(|w| w.join().expect("writer"))
            .collect();
        indices.sort_unstable();
        assert_eq!(indices, (0..3 * PER_WRITER as u32).collect::<Vec<_>>());

        let mut archive = TraceArchive::open(&path).expect("reopen");
        assert!(
            !archive.ensure_run(&run).expect("exists"),
            "run created once"
        );
        let steps = archive.list_steps("run-live").expect("steps");
        assert_eq!(steps.len(), 3 * PER_WRITER);
        assert!(steps.iter().all(|s| s.kind == StepKind::McpRequest));
        archive.verify_integrity().expect("verify");
    }

    fn run(run_id: &str) -> RunMetadata {
        RunMetadata {
            run_id: run_id.to_owned(),
            agent_name: "agent".to_owned(),
            created_at_ms: 1,
            parent_run_id: None,
            fork_step_index: None,
        }
    }

    #[test]
    fn steps_are_renumbered_by_start_unless_the_run_was_forked() {
        let mut archive = TraceArchive::open_in_memory().expect("archive");
        archive.ensure_run(&run("r")).expect("run");
        // Finished (appended) in a different order from the one they started in; b and c tie.
        for (name, started) in [("c", 30), ("a", 10), ("d", 40), ("b", 30)] {
            let mut step = live_step(name, serde_json::json!({ "name": name }));
            step.started_at_ms = started;
            archive.append_next_step("r", &step).expect("append");
        }
        let names = |archive: &TraceArchive| -> Vec<(u32, String)> {
            archive
                .list_steps("r")
                .expect("steps")
                .into_iter()
                .map(|s| (s.step_index, s.name))
                .collect()
        };
        assert!(archive.order_steps_by_start("r").expect("order"));
        assert_eq!(
            names(&archive),
            [
                (0, "a".to_owned()),
                (1, "c".to_owned()),
                (2, "b".to_owned()),
                (3, "d".to_owned())
            ],
            "ties keep the order they were recorded in"
        );
        assert!(
            !archive.order_steps_by_start("r").expect("again"),
            "already in order"
        );
        archive.verify_integrity().expect("verify");

        let mut late = live_step("first", serde_json::json!({}));
        late.started_at_ms = 0;
        archive.append_next_step("r", &late).expect("append");
        archive.fork_run("r", "fork", 2, 50).expect("fork");
        assert!(
            !archive.order_steps_by_start("r").expect("forked"),
            "forks refer to the parent by step index"
        );
        assert_eq!(names(&archive)[4].1, "first");
    }

    #[test]
    fn a_fork_with_a_live_step_is_written_whole_or_not_at_all() {
        let mut archive = TraceArchive::open_in_memory().expect("open");
        archive.create_run(&run("r")).expect("run");
        let recorded: Vec<StoredStep> = ["a", "b", "c"]
            .into_iter()
            .map(|name| {
                archive
                    .append_next_step("r", &live_step(name, json!({ "n": name })))
                    .expect("append")
            })
            .collect();
        let mut live = live_step("b", json!({"n": "edited"}));
        live.step_index = 1;
        live.started_at_ms = 9_000;

        let stale = archive.fork_run_with_step("r", "fork", &recorded[2].cassette_key, &live);
        assert!(
            matches!(
                stale,
                Err(TraceFormatError::ForkPointChanged { step_index: 1, .. })
            ),
            "{stale:?}"
        );
        let missing = archive.fork_run_with_step("gone", "fork", "", &live);
        assert!(matches!(missing, Err(TraceFormatError::MissingRun(_))));
        assert!(archive.outline_run("fork").expect("read").is_none());

        let stored = archive
            .fork_run_with_step("r", "fork", &recorded[1].cassette_key, &live)
            .expect("fork");
        assert_eq!(archive.get_step("fork", 1).expect("step"), Some(stored));
        assert_eq!(archive.get_step("fork", 2).expect("step"), None);
        let fork = archive.export_runs().expect("export").remove(1);
        assert_eq!(
            (
                fork.parent_run_id.as_deref(),
                fork.fork_step_index,
                fork.created_at_ms
            ),
            (Some("r"), Some(1), 9_000)
        );
        assert_eq!(fork.steps.len(), 2);
        assert!(fork.steps[0].replayed_from_cassette);
        assert_eq!(fork.steps[0].cassette_key, recorded[0].cassette_key);
        assert!(!fork.steps[1].replayed_from_cassette);
        assert_eq!(fork.steps[1].request, json!({"n": "edited"}));
        assert_eq!(
            archive.outline_runs().expect("runs")[1],
            archive.outline_run("fork").expect("read").expect("fork")
        );
        archive.verify_integrity().expect("verify");
    }

    #[test]
    fn a_call_already_recorded_is_not_appended_twice() {
        let mut archive = TraceArchive::open_in_memory().expect("archive");
        archive.ensure_run(&run("r")).expect("run");
        let mut proxied = live_step("tools/call:read", serde_json::json!({"from": "relay"}));
        proxied.kind = StepKind::McpToolCall;
        proxied.started_at_ms = 1_000;
        archive.append_next_step("r", &proxied).expect("append");

        let mut span = proxied.clone();
        span.request_json = serde_json::json!({"from": "span"});
        span.started_at_ms = 1_004;
        let same_name = |_: StepId, s: &StoredStep| s.name == "tools/call:read";
        let kept = archive
            .append_next_step_unless_recorded("r", &span, (900, 1_100), same_name)
            .expect("append");
        assert!(kept.is_none(), "the relay already recorded this call");

        // Outside the window, of another kind, or failing the predicate: a different call.
        let outside = archive
            .append_next_step_unless_recorded("r", &span, (1_001, 1_100), same_name)
            .expect("append");
        assert_eq!(outside.map(|(_, s)| s.step_index), Some(1));
        let mut other_kind = span.clone();
        other_kind.kind = StepKind::ToolCall;
        let kept = archive
            .append_next_step_unless_recorded("r", &other_kind, (0, 5_000), |_, _| true)
            .expect("append");
        assert_eq!(kept.map(|(_, s)| s.step_index), Some(2));
        assert_eq!(archive.list_steps("r").expect("steps").len(), 3);
        archive.verify_integrity().expect("verify");
    }

    #[test]
    fn new_step_kinds_round_trip_through_their_names() {
        for kind in [
            StepKind::LlmCompletion,
            StepKind::McpToolCall,
            StepKind::McpResourceRead,
            StepKind::McpRequest,
            StepKind::ToolCall,
            StepKind::Embedding,
            StepKind::SubagentSpawn,
            StepKind::SystemCheckpoint,
        ] {
            assert_eq!(StepKind::parse(kind.as_str()), kind);
        }
    }
}

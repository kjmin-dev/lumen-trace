use std::fmt::Write as _;
use std::io::{Read, Write};
use std::path::Path;

use flate2::Compression;
use flate2::read::ZlibDecoder;
use flate2::write::ZlibEncoder;
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use thiserror::Error;

pub const TRACE_SCHEMA_VERSION: u32 = 1;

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
    #[error("run `{0}` does not exist")]
    MissingRun(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StepKind {
    LlmCompletion,
    McpToolCall,
    McpResourceRead,
    SubagentSpawn,
    SystemCheckpoint,
}

impl StepKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::LlmCompletion => "llm_completion",
            Self::McpToolCall => "mcp_tool_call",
            Self::McpResourceRead => "mcp_resource_read",
            Self::SubagentSpawn => "subagent_spawn",
            Self::SystemCheckpoint => "system_checkpoint",
        }
    }

    pub fn parse(raw: &str) -> Self {
        match raw {
            "llm_completion" => Self::LlmCompletion,
            "mcp_tool_call" => Self::McpToolCall,
            "mcp_resource_read" => Self::McpResourceRead,
            "subagent_spawn" => Self::SubagentSpawn,
            _ => Self::SystemCheckpoint,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BlobCodec {
    None,
    Deflate,
}

impl BlobCodec {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::Deflate => "deflate",
        }
    }

    pub fn parse(raw: &str) -> Result<Self, TraceFormatError> {
        match raw {
            "none" => Ok(Self::None),
            "deflate" => Ok(Self::Deflate),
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
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct RunSummary {
    pub metadata: RunMetadata,
    pub step_count: u32,
    pub cassette_hits: u32,
    pub total_duration_ms: u64,
    pub total_input_tokens: u64,
    pub total_output_tokens: u64,
    pub total_cost_microdollars: u64,
}

/// Computes a deterministic SHA-256 hex digest over canonicalized JSON (recursively sorted object keys).
pub fn compute_cassette_key(kind: StepKind, target: &str, canonical_request: &Value) -> String {
    let canonical = canonical_json(canonical_request);
    let mut hasher = Sha256::new();
    hasher.update(kind.as_str().as_bytes());
    hasher.update(b":");
    hasher.update(target.as_bytes());
    hasher.update(b":");
    hasher.update(canonical.as_bytes());
    hex_encode(&hasher.finalize())
}

pub fn sha256_hex(bytes: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    hex_encode(&hasher.finalize())
}

fn hex_encode(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        let _ = write!(out, "{byte:02x}");
    }
    out
}

fn write_canonical_json(value: &Value, out: &mut String) {
    match value {
        Value::Null => out.push_str("null"),
        Value::Bool(b) => out.push_str(if *b { "true" } else { "false" }),
        Value::Number(n) => write_ecmascript_number(n, out),
        Value::String(s) => {
            if let Ok(encoded) = serde_json::to_string(s) {
                out.push_str(&encoded);
            }
        }
        Value::Array(items) => {
            out.push('[');
            for (idx, item) in items.iter().enumerate() {
                if idx > 0 {
                    out.push(',');
                }
                write_canonical_json(item, out);
            }
            out.push(']');
        }
        Value::Object(map) => {
            // UTF-16 code unit order, as JavaScript's default sort and RFC 8785 require. It differs from
            // UTF-8 byte order once keys mix supplementary-plane characters with U+E000..U+FFFF.
            let mut keys: Vec<&String> = map.keys().collect();
            keys.sort_unstable_by(|a, b| a.encode_utf16().cmp(b.encode_utf16()));
            out.push('{');
            for (idx, key) in keys.iter().enumerate() {
                if idx > 0 {
                    out.push(',');
                }
                if let Ok(encoded_key) = serde_json::to_string(key) {
                    out.push_str(&encoded_key);
                }
                out.push(':');
                if let Some(val) = map.get(*key) {
                    write_canonical_json(val, out);
                }
            }
            out.push('}');
        }
    }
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
    let mut out = String::new();
    write_canonical_json(value, &mut out);
    out
}

pub struct TraceArchive {
    conn: Connection,
}

impl TraceArchive {
    pub fn open(path: impl AsRef<Path>) -> Result<Self, TraceFormatError> {
        let conn = Connection::open(path)?;
        let archive = Self { conn };
        archive.init_schema()?;
        Ok(archive)
    }

    pub fn open_in_memory() -> Result<Self, TraceFormatError> {
        let conn = Connection::open_in_memory()?;
        let archive = Self { conn };
        archive.init_schema()?;
        Ok(archive)
    }

    fn init_schema(&self) -> Result<(), TraceFormatError> {
        self.conn.execute_batch(
            "PRAGMA journal_mode = WAL;
             PRAGMA synchronous = NORMAL;
             PRAGMA foreign_keys = ON;

             CREATE TABLE IF NOT EXISTS meta (
                 key TEXT PRIMARY KEY,
                 value TEXT NOT NULL
             );

             CREATE TABLE IF NOT EXISTS blobs (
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
                 PRIMARY KEY (run_id, step_index)
             );

             CREATE INDEX IF NOT EXISTS idx_steps_cassette ON steps(cassette_key);",
        )?;
        self.conn.execute(
            "INSERT OR IGNORE INTO meta (key, value) VALUES ('schema_version', ?1)",
            params![TRACE_SCHEMA_VERSION.to_string()],
        )?;
        Ok(())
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

    pub fn put_blob(&mut self, raw: &[u8]) -> Result<String, TraceFormatError> {
        let digest = sha256_hex(raw);
        let exists: Option<i64> = self
            .conn
            .query_row(
                "SELECT 1 FROM blobs WHERE sha256 = ?1",
                params![digest],
                |row| row.get(0),
            )
            .optional()?;
        if exists.is_some() {
            return Ok(digest);
        }

        let (codec, stored) = if raw.len() >= 128 {
            let mut encoder = ZlibEncoder::new(Vec::new(), Compression::fast());
            encoder.write_all(raw)?;
            let compressed = encoder.finish()?;
            if compressed.len() < raw.len() {
                (BlobCodec::Deflate, compressed)
            } else {
                (BlobCodec::None, raw.to_vec())
            }
        } else {
            (BlobCodec::None, raw.to_vec())
        };

        self.conn.execute(
            "INSERT INTO blobs (sha256, codec, raw_size, payload) VALUES (?1, ?2, ?3, ?4)",
            params![digest, codec.as_str(), raw.len() as i64, stored],
        )?;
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
        decode_verified_blob(digest, &codec, raw_size, payload).map(Some)
    }

    pub fn append_step(
        &mut self,
        run_id: &str,
        step: &StepInput,
    ) -> Result<StoredStep, TraceFormatError> {
        let req_bytes = serde_json::to_vec(&step.request_json)?;
        let res_bytes = serde_json::to_vec(&step.response_json)?;
        let request_hash = self.put_blob(&req_bytes)?;
        let response_hash = self.put_blob(&res_bytes)?;
        let cassette_key =
            compute_cassette_key(step.kind, &step.model_or_server, &step.request_json);

        self.conn.execute(
            "INSERT INTO steps (
                run_id, step_index, kind, name, model_or_server, cassette_key,
                started_at_ms, duration_ms, ttft_ms, input_tokens, output_tokens,
                cost_microdollars, replayed_from_cassette, request_hash, response_hash
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15)",
            params![
                run_id,
                step.step_index,
                step.kind.as_str(),
                step.name,
                step.model_or_server,
                cassette_key,
                step.started_at_ms,
                step.duration_ms,
                step.ttft_ms,
                step.input_tokens,
                step.output_tokens,
                step.cost_microdollars as i64,
                i32::from(step.replayed_from_cassette),
                request_hash,
                response_hash,
            ],
        )?;

        Ok(StoredStep {
            step_index: step.step_index,
            kind: step.kind,
            name: step.name.clone(),
            model_or_server: step.model_or_server.clone(),
            cassette_key,
            started_at_ms: step.started_at_ms,
            duration_ms: step.duration_ms,
            ttft_ms: step.ttft_ms,
            input_tokens: step.input_tokens,
            output_tokens: step.output_tokens,
            cost_microdollars: step.cost_microdollars,
            replayed_from_cassette: step.replayed_from_cassette,
            request_hash,
            response_hash,
        })
    }

    pub fn lookup_cassette(&self, cassette_key: &str) -> Result<Option<Value>, TraceFormatError> {
        let response_hash: Option<String> = self
            .conn
            .query_row(
                "SELECT response_hash FROM steps WHERE cassette_key = ?1 ORDER BY started_at_ms DESC LIMIT 1",
                params![cassette_key],
                |r| r.get(0),
            )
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
        let parent_agent: Option<String> = self
            .conn
            .query_row(
                "SELECT agent_name FROM runs WHERE run_id = ?1",
                params![parent_run_id],
                |r| r.get(0),
            )
            .optional()?;
        let Some(agent_name) = parent_agent else {
            return Err(TraceFormatError::MissingRun(parent_run_id.to_owned()));
        };

        let tx = self.conn.transaction()?;
        tx.execute(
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

        let copied = tx.execute(
            "INSERT INTO steps (
                run_id, step_index, kind, name, model_or_server, cassette_key,
                started_at_ms, duration_ms, ttft_ms, input_tokens, output_tokens,
                cost_microdollars, replayed_from_cassette, request_hash, response_hash
             )
             SELECT ?1, step_index, kind, name, model_or_server, cassette_key,
                    ?2, 0, 0, input_tokens, output_tokens, 0, 1, request_hash, response_hash
             FROM steps
             WHERE run_id = ?3 AND step_index < ?4
             ORDER BY step_index ASC",
            params![new_run_id, created_at_ms, parent_run_id, fork_step_index],
        )?;
        tx.commit()?;
        Ok(copied as u32)
    }

    pub fn list_steps(&self, run_id: &str) -> Result<Vec<StoredStep>, TraceFormatError> {
        let mut stmt = self.conn.prepare(
            "SELECT step_index, kind, name, model_or_server, cassette_key, started_at_ms,
                    duration_ms, ttft_ms, input_tokens, output_tokens, cost_microdollars,
                    replayed_from_cassette, request_hash, response_hash
             FROM steps WHERE run_id = ?1 ORDER BY step_index ASC",
        )?;
        let rows = stmt.query_map(params![run_id], |r| {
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
            })
        })?;
        rows.collect::<Result<Vec<_>, _>>()
            .map_err(TraceFormatError::from)
    }

    pub fn summarize_runs(&self) -> Result<Vec<RunSummary>, TraceFormatError> {
        let mut stmt = self.conn.prepare(
            "SELECT r.run_id, r.agent_name, r.created_at_ms, r.parent_run_id, r.fork_step_index,
                    COUNT(s.step_index),
                    COALESCE(SUM(s.replayed_from_cassette), 0),
                    COALESCE(SUM(s.duration_ms), 0),
                    COALESCE(SUM(s.input_tokens), 0),
                    COALESCE(SUM(s.output_tokens), 0),
                    COALESCE(SUM(s.cost_microdollars), 0)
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
            })
        })?;
        rows.collect::<Result<Vec<_>, _>>()
            .map_err(TraceFormatError::from)
    }

    /// Decodes every blob and checks its stored size and SHA-256 digest, then checks that every step's
    /// request and response hash resolves to a stored blob. Returns the first failure found.
    pub fn verify_integrity(&self) -> Result<IntegrityReport, TraceFormatError> {
        let mut report = IntegrityReport::default();
        let mut stmt = self
            .conn
            .prepare("SELECT sha256, codec, raw_size, payload FROM blobs")?;
        let mut rows = stmt.query([])?;
        while let Some(row) = rows.next()? {
            let digest: String = row.get(0)?;
            let codec: String = row.get(1)?;
            let raw_size: i64 = row.get(2)?;
            let payload: Vec<u8> = row.get(3)?;
            let decoded = decode_verified_blob(&digest, &codec, raw_size, payload)?;
            report.blobs += 1;
            report.raw_bytes += decoded.len() as u64;
        }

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

    /// Every run with its steps and their verified request/response payloads, in the JSON shape of
    /// `TraceRun` from `@lumen-trace/core`.
    pub fn export_runs(&self) -> Result<Vec<ExportedRun>, TraceFormatError> {
        let summaries = self.summarize_runs()?;
        let mut runs = Vec::with_capacity(summaries.len());
        for summary in summaries {
            let meta = summary.metadata;
            let mut steps = Vec::new();
            for step in self.list_steps(&meta.run_id)? {
                let request = self.get_json_blob(&step.request_hash)?;
                let response = self.get_json_blob(&step.response_hash)?;
                steps.push(ExportedStep {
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
                    request,
                    response,
                });
            }
            runs.push(ExportedRun {
                run_id: meta.run_id,
                agent_name: meta.agent_name,
                created_at_ms: meta.created_at_ms,
                parent_run_id: meta.parent_run_id,
                fork_step_index: meta.fork_step_index,
                steps,
            });
        }
        Ok(runs)
    }

    fn get_json_blob(&self, digest: &str) -> Result<Value, TraceFormatError> {
        let raw = self
            .get_blob(digest)?
            .ok_or_else(|| TraceFormatError::CorruptBlob {
                digest: digest.to_owned(),
                reason: "referenced by a step but not stored".to_owned(),
            })?;
        Ok(serde_json::from_slice(&raw)?)
    }
}

/// Outcome of a successful [`TraceArchive::verify_integrity`] pass.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct IntegrityReport {
    /// Blobs decoded and matched against their SHA-256 key and stored size.
    pub blobs: u64,
    /// Total decoded payload bytes hashed.
    pub raw_bytes: u64,
    /// Step request/response hashes confirmed to resolve to a stored blob.
    pub step_references: u64,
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

/// Decodes a stored blob and proves it is the payload its key names: the codec must be known, the
/// payload must inflate to exactly `raw_size` bytes with nothing left over, and those bytes must hash to
/// `digest`. Any tamper of `codec`, `raw_size`, the key, or a payload byte that changes what it decodes to
/// fails one of these checks. The only payload bits outside them are the up-to-7 zero padding bits that end
/// a deflate stream: inflate ignores them, so flipping one yields the identical, hash-verified payload.
fn decode_verified_blob(
    digest: &str,
    codec: &str,
    raw_size: i64,
    payload: Vec<u8>,
) -> Result<Vec<u8>, TraceFormatError> {
    let corrupt = |reason: String| TraceFormatError::CorruptBlob {
        digest: digest.to_owned(),
        reason,
    };
    let expected_len =
        u64::try_from(raw_size).map_err(|_| corrupt(format!("negative raw_size {raw_size}")))?;
    let decoded = match BlobCodec::parse(codec)? {
        BlobCodec::None => payload,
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
            out
        }
    };
    if decoded.len() as u64 != expected_len {
        return Err(corrupt(format!(
            "decoded {} bytes but raw_size is {expected_len}",
            decoded.len()
        )));
    }
    let actual = sha256_hex(&decoded);
    if actual != digest {
        return Err(TraceFormatError::IntegrityMismatch {
            expected: digest.to_owned(),
            actual,
        });
    }
    Ok(decoded)
}

#[cfg(test)]
mod tests {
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

    /// Flips every bit of every stored byte, one at a time, in every column a blob row has. Each flip must
    /// fail verification with an integrity error, never an unrelated one. The sole exception is a flip of
    /// the deflate padding bits in the byte before the Adler-32 trailer, which inflates to the identical
    /// payload: those must verify and must still decode to the original bytes.
    #[test]
    fn verify_detects_every_single_bit_flip_in_every_blob_column() {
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
        archive
            .append_step(
                "r",
                &StepInput {
                    step_index: 0,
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
                    // A compressible payload (stored deflated) and a short one (stored raw).
                    request_json: json!({"system": "You are a careful agent. ".repeat(24)}),
                    response_json: json!({"ok": true}),
                },
            )
            .expect("step");
        archive.verify_integrity().expect("clean archive verifies");

        let rows: Vec<(String, String, i64, Vec<u8>)> = archive
            .conn
            .prepare("SELECT sha256, codec, raw_size, payload FROM blobs ORDER BY codec")
            .expect("prepare")
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))
            .expect("query")
            .collect::<Result<_, _>>()
            .expect("rows");
        assert_eq!(
            rows.iter().map(|r| r.1.as_str()).collect::<Vec<_>>(),
            ["deflate", "none"]
        );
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

        let mut flips = 0;
        let mut content_neutral = Vec::new();
        for (digest, codec, raw_size, payload) in &rows {
            let original = archive.get_blob(digest).expect("decode").expect("stored");
            for byte in 0..payload.len() {
                for bit in 0..8 {
                    let mut tampered = payload.clone();
                    tampered[byte] ^= 1 << bit;
                    archive
                        .conn
                        .execute(
                            "UPDATE blobs SET payload = ?1 WHERE sha256 = ?2",
                            params![tampered, digest],
                        )
                        .expect("tamper payload");
                    if archive.verify_integrity().is_ok() {
                        let decoded = archive.get_blob(digest).expect("decode").expect("stored");
                        assert_eq!(
                            decoded, original,
                            "{codec} byte {byte} bit {bit} changed data"
                        );
                        content_neutral.push((codec.clone(), payload.len() - byte, bit));
                    } else {
                        assert_detected(
                            &archive,
                            &format!("{codec} payload byte {byte} bit {bit}"),
                        );
                    }
                    flips += 1;
                }
            }
            let mut appended = payload.clone();
            appended.extend_from_slice(b"\x00junk");
            archive
                .conn
                .execute(
                    "UPDATE blobs SET payload = ?1 WHERE sha256 = ?2",
                    params![appended, digest],
                )
                .expect("append to payload");
            assert_detected(&archive, &format!("{codec} payload with trailing bytes"));
            archive
                .conn
                .execute(
                    "UPDATE blobs SET payload = ?1 WHERE sha256 = ?2",
                    params![payload, digest],
                )
                .expect("restore payload");

            for bit in 0..63 {
                let tampered = raw_size ^ (1_i64 << bit);
                archive
                    .conn
                    .execute(
                        "UPDATE blobs SET raw_size = ?1 WHERE sha256 = ?2",
                        params![tampered, digest],
                    )
                    .expect("tamper raw_size");
                assert_detected(&archive, &format!("{codec} raw_size bit {bit}"));
                flips += 1;
            }
            archive
                .conn
                .execute(
                    "UPDATE blobs SET raw_size = ?1 WHERE sha256 = ?2",
                    params![raw_size, digest],
                )
                .expect("restore raw_size");

            for (byte, original) in codec.bytes().enumerate() {
                for bit in 0..7 {
                    let mut tampered = codec.clone().into_bytes();
                    tampered[byte] = original ^ (1 << bit);
                    let tampered = String::from_utf8(tampered).expect("ascii");
                    archive
                        .conn
                        .execute(
                            "UPDATE blobs SET codec = ?1 WHERE sha256 = ?2",
                            params![tampered, digest],
                        )
                        .expect("tamper codec");
                    assert_detected(&archive, &format!("{codec} codec `{tampered}`"));
                    flips += 1;
                }
            }
            let swapped = if codec == "none" { "deflate" } else { "none" };
            archive
                .conn
                .execute(
                    "UPDATE blobs SET codec = ?1 WHERE sha256 = ?2",
                    params![swapped, digest],
                )
                .expect("swap codec");
            assert_detected(&archive, &format!("{codec} codec swapped to {swapped}"));
            archive
                .conn
                .execute(
                    "UPDATE blobs SET codec = ?1 WHERE sha256 = ?2",
                    params![codec, digest],
                )
                .expect("restore codec");

            for (byte, original) in digest.bytes().enumerate() {
                let replacement = if original == b'0' { '1' } else { '0' };
                let mut tampered = digest.clone();
                tampered.replace_range(byte..=byte, &replacement.to_string());
                archive
                    .conn
                    .execute(
                        "UPDATE blobs SET sha256 = ?1 WHERE sha256 = ?2",
                        params![tampered, digest],
                    )
                    .expect("tamper key");
                assert_detected(&archive, &format!("{codec} key char {byte}"));
                archive
                    .conn
                    .execute(
                        "UPDATE blobs SET sha256 = ?1 WHERE sha256 = ?2",
                        params![digest, tampered],
                    )
                    .expect("restore key");
                flips += 1;
            }
            archive
                .verify_integrity()
                .expect("restored archive verifies");
        }
        let expected_flips: usize = rows
            .iter()
            .map(|(digest, codec, _, payload)| {
                payload.len() * 8 + 63 + codec.len() * 7 + digest.len()
            })
            .sum();
        assert_eq!(flips, expected_flips);
        // Only padding bits (counted from the end, the byte just before the 4-byte Adler-32 trailer) of the
        // deflate stream may be content-neutral, and there are at most 7 of them.
        assert!(content_neutral.len() <= 7, "{content_neutral:?}");
        assert!(
            content_neutral
                .iter()
                .all(|(codec, from_end, _)| codec == "deflate" && *from_end == 5),
            "{content_neutral:?}"
        );

        let (digest, ..) = &rows[1];
        archive
            .conn
            .execute("DELETE FROM blobs WHERE sha256 = ?1", params![digest])
            .expect("delete blob");
        match archive.verify_integrity() {
            Err(TraceFormatError::DanglingBlobReference {
                run_id,
                step_index,
                digest: missing,
            }) => {
                assert_eq!((run_id.as_str(), step_index), ("r", 0));
                assert_eq!(&missing, digest);
            }
            other => panic!("deleted blob not detected: {other:?}"),
        }
    }

    #[test]
    fn get_blob_refuses_payloads_that_inflate_past_raw_size() {
        let mut archive = TraceArchive::open_in_memory().expect("open");
        let raw = vec![b'a'; 64 * 1024];
        let digest = archive.put_blob(&raw).expect("put");
        archive
            .conn
            .execute(
                "UPDATE blobs SET raw_size = 16 WHERE sha256 = ?1",
                params![digest],
            )
            .expect("shrink raw_size");
        match archive.get_blob(&digest) {
            Err(TraceFormatError::CorruptBlob { reason, .. }) => {
                assert_eq!(reason, "decoded 17 bytes but raw_size is 16");
            }
            other => panic!("oversized inflate not refused: {other:?}"),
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
}

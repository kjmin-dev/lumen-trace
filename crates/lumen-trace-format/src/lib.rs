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
    #[error("compression io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("unsupported compression codec `{0}`")]
    UnsupportedCodec(String),
    #[error("blob integrity mismatch for `{expected}` (computed `{actual}`)")]
    IntegrityMismatch { expected: String, actual: String },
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
    let mut canonical = String::new();
    write_canonical_json(canonical_request, &mut canonical);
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
        Value::Number(n) => out.push_str(&n.to_string()),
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
            let mut keys: Vec<&String> = map.keys().collect();
            keys.sort_unstable();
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
        let row: Option<(String, Vec<u8>)> = self
            .conn
            .query_row(
                "SELECT codec, payload FROM blobs WHERE sha256 = ?1",
                params![digest],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;

        let Some((codec_raw, payload)) = row else {
            return Ok(None);
        };
        let decoded = match BlobCodec::parse(&codec_raw)? {
            BlobCodec::None => payload,
            BlobCodec::Deflate => {
                let mut decoder = ZlibDecoder::new(&payload[..]);
                let mut out = Vec::new();
                decoder.read_to_end(&mut out)?;
                out
            }
        };
        let actual = sha256_hex(&decoded);
        if actual != digest {
            return Err(TraceFormatError::IntegrityMismatch {
                expected: digest.to_owned(),
                actual,
            });
        }
        Ok(Some(decoded))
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

    pub fn verify_integrity(&self) -> Result<usize, TraceFormatError> {
        let mut stmt = self.conn.prepare("SELECT sha256 FROM blobs")?;
        let hashes: Vec<String> = stmt
            .query_map([], |r| r.get(0))?
            .collect::<Result<Vec<_>, _>>()?;
        for hash in &hashes {
            let _ = self.get_blob(hash)?;
        }
        Ok(hashes.len())
    }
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

        let verified_blobs = archive.verify_integrity().expect("verify blobs");
        assert_eq!(verified_blobs, 4);
    }
}

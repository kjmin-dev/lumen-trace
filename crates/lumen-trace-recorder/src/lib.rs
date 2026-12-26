//! Live recording into `.trace` archives with no application code changes: an HTTP proxy for LLM APIs and
//! Streamable HTTP MCP servers that also receives OpenTelemetry traces ([`proxy`], [`otlp`], [`genai`]),
//! and a stdio relay for MCP servers ([`mcp`]), all appending to one run through a [`Recorder`]. LLM
//! calls are priced from a table of list prices ([`pricing`]). [`daemon`] serves an archive to the console and
//! records the calls its live forks make.

pub mod daemon;
pub mod genai;
pub mod mcp;
pub mod otlp;
pub mod pricing;
pub mod proxy;
pub mod recorder;

pub use recorder::{
    Prepared, RecordObserver, RecordOutcome, Recorder, RecorderHandle, RecorderReport, SameCall,
    now_ms,
};

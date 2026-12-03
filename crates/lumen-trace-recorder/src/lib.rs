//! Live recording into `.trace` archives with no application code changes: an HTTP proxy for LLM APIs
//! ([`proxy`]) and a stdio relay for MCP servers ([`mcp`]), both appending to one run through a
//! [`Recorder`].

pub mod mcp;
pub mod proxy;
pub mod recorder;

pub use recorder::{RecordObserver, Recorder, RecorderHandle, RecorderReport, now_ms};

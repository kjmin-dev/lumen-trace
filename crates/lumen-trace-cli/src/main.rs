use std::path::PathBuf;
use std::process::ExitCode;

use clap::{Parser, Subcommand};
use lumen_trace_format::{
    ExportedRun, RunMetadata, StepInput, StepKind, TraceArchive, TraceFormatError,
};
use serde::Serialize;
use serde_json::json;

/// Identifies a console bundle; `parseTraceBundle` in `@lumen-trace/core` checks both fields.
const BUNDLE_FORMAT: &str = "lumen-trace.bundle";
const BUNDLE_VERSION: u32 = 1;

#[derive(Serialize)]
struct TraceBundle {
    format: &'static str,
    version: u32,
    runs: Vec<ExportedRun>,
}

#[derive(Debug, Parser)]
#[command(
    name = "lumen-trace",
    version,
    about = "Local-first flight recorder and deterministic fork-replayer for AI agents and MCP servers."
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Generate a deterministic multi-step agent + MCP `.trace` fixture bundle.
    Demo {
        /// Destination `.trace` SQLite archive path.
        output: PathBuf,
    },
    /// Print run lineage, step latencies, cassette hits, and token costs in a `.trace` archive.
    Inspect {
        /// Path to the `.trace` archive.
        archive: PathBuf,
        /// Emit structured JSON instead of a human-readable table.
        #[arg(long)]
        json: bool,
    },
    /// Verify SHA-256 integrity of every content-addressed payload blob in a `.trace` archive.
    Verify {
        /// Path to the `.trace` archive.
        archive: PathBuf,
    },
    /// Export every run with verified request/response payloads as a JSON bundle for the Flight Deck console.
    Export {
        /// Path to the `.trace` archive.
        archive: PathBuf,
        /// Destination JSON file; prints to stdout when omitted.
        #[arg(long, short)]
        output: Option<PathBuf>,
    },
    /// Create a cassette-replayed fork branch inside an archive starting at `from_step`.
    Fork {
        /// Path to the `.trace` archive.
        archive: PathBuf,
        /// Parent run identifier.
        #[arg(long)]
        parent_run: String,
        /// New forked run identifier.
        #[arg(long)]
        new_run: String,
        /// Zero-based step index where live execution resumes.
        #[arg(long)]
        from_step: u32,
    },
}

fn main() -> ExitCode {
    let cli = Cli::parse();
    match run(cli) {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("error: {err}");
            ExitCode::FAILURE
        }
    }
}

fn run(cli: Cli) -> Result<(), TraceFormatError> {
    match cli.command {
        Command::Demo { output } => {
            write_demo_archive(&output)?;
            println!("Wrote demo flight recording to {}", output.display());
            Ok(())
        }
        Command::Inspect { archive, json } => {
            let store = TraceArchive::open(&archive)?;
            let summaries = store.summarize_runs()?;
            if json {
                println!("{}", serde_json::to_string_pretty(&summaries)?);
            } else {
                for summary in summaries {
                    let lineage = summary.metadata.parent_run_id.as_deref().map_or_else(
                        || "root".to_owned(),
                        |parent| {
                            format!(
                                "fork of {parent}@step {}",
                                summary.metadata.fork_step_index.unwrap_or(0)
                            )
                        },
                    );
                    println!(
                        "{} ({}, {}) — {} steps ({} cassette), {} ms, {} in / {} out tok, ${:.4}",
                        summary.metadata.run_id,
                        summary.metadata.agent_name,
                        lineage,
                        summary.step_count,
                        summary.cassette_hits,
                        summary.total_duration_ms,
                        summary.total_input_tokens,
                        summary.total_output_tokens,
                        summary.total_cost_microdollars as f64 / 1_000_000.0,
                    );
                }
            }
            Ok(())
        }
        Command::Verify { archive } => {
            let store = TraceArchive::open(&archive)?;
            let report = store.verify_integrity()?;
            println!(
                "Verified {} content-addressed blobs ({} bytes) and {} step references in {}",
                report.blobs,
                report.raw_bytes,
                report.step_references,
                archive.display()
            );
            Ok(())
        }
        Command::Export { archive, output } => {
            let store = TraceArchive::open(&archive)?;
            let bundle = TraceBundle {
                format: BUNDLE_FORMAT,
                version: BUNDLE_VERSION,
                runs: store.export_runs()?,
            };
            let json = serde_json::to_string_pretty(&bundle)?;
            match output {
                Some(path) => {
                    std::fs::write(&path, json + "\n")?;
                    eprintln!(
                        "Exported {} runs from {} to {}",
                        bundle.runs.len(),
                        archive.display(),
                        path.display()
                    );
                }
                None => println!("{json}"),
            }
            Ok(())
        }
        Command::Fork {
            archive,
            parent_run,
            new_run,
            from_step,
        } => {
            let mut store = TraceArchive::open(&archive)?;
            let copied = store.fork_run(&parent_run, &new_run, from_step, 1_764_590_100_000)?;
            println!(
                "Forked `{parent_run}` -> `{new_run}` ({copied} steps replayed from cassette)"
            );
            Ok(())
        }
    }
}

fn write_demo_archive(path: &PathBuf) -> Result<(), TraceFormatError> {
    let mut store = TraceArchive::open(path)?;
    store.create_run(&RunMetadata {
        run_id: "run_01jdx9root".to_owned(),
        agent_name: "incident-triage-agent".to_owned(),
        created_at_ms: 1_764_590_000_000,
        parent_run_id: None,
        fork_step_index: None,
    })?;

    let steps = [
        StepInput {
            step_index: 0,
            kind: StepKind::LlmCompletion,
            name: "classify_alert".to_owned(),
            model_or_server: "claude-sonnet-4-6".to_owned(),
            started_at_ms: 1_764_590_000_010,
            duration_ms: 480,
            ttft_ms: Some(112),
            input_tokens: 1_450,
            output_tokens: 210,
            cost_microdollars: 7_500,
            replayed_from_cassette: false,
            request_json: json!({"messages": [{"role": "user", "content": "Investigate checkout p99 spike"}]}),
            response_json: json!({"tool_call": "query_recent_deploys"}),
        },
        StepInput {
            step_index: 1,
            kind: StepKind::McpToolCall,
            name: "tools/call:query_recent_deploys".to_owned(),
            model_or_server: "mcp://deploy-ledger".to_owned(),
            started_at_ms: 1_764_590_000_500,
            duration_ms: 42,
            ttft_ms: None,
            input_tokens: 0,
            output_tokens: 0,
            cost_microdollars: 0,
            replayed_from_cassette: false,
            request_json: json!({"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"service": "checkout"}}),
            response_json: json!({"jsonrpc": "2.0", "id": 1, "result": {"sha": "8f29c1a", "changed": ["retry_policy.rs"]}}),
        },
        StepInput {
            step_index: 2,
            kind: StepKind::LlmCompletion,
            name: "synthesize_remediation".to_owned(),
            model_or_server: "claude-sonnet-4-6".to_owned(),
            started_at_ms: 1_764_590_000_560,
            duration_ms: 690,
            ttft_ms: Some(134),
            input_tokens: 2_180,
            output_tokens: 340,
            cost_microdollars: 11_640,
            replayed_from_cassette: false,
            request_json: json!({"messages": [{"role": "tool", "content": "sha 8f29c1a"}]}),
            response_json: json!({"decision": "propose_rollback", "confidence": 0.94}),
        },
    ];

    for step in &steps {
        store.append_step("run_01jdx9root", step)?;
    }
    store.fork_run("run_01jdx9root", "run_01jdx9fork", 2, 1_764_590_020_000)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn demo_and_verify_cli_workflow_succeeds() {
        let dir = tempfile::tempdir().expect("tempdir");
        let trace_file = dir.path().join("demo.trace");
        run(Cli {
            command: Command::Demo {
                output: trace_file.clone(),
            },
        })
        .expect("demo command");

        let store = TraceArchive::open(&trace_file).expect("open");
        let summaries = store.summarize_runs().expect("summaries");
        assert_eq!(summaries.len(), 2);
        assert_eq!(summaries[0].step_count, 3);
        assert_eq!(summaries[1].cassette_hits, 2);
        assert_eq!(store.verify_integrity().expect("verify").blobs, 6);
    }
}

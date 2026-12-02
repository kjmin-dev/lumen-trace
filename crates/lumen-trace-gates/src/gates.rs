use std::hint::black_box;
use std::path::Path;
use std::time::{Duration, Instant};

use lumen_trace_format::{
    RunMetadata, StepInput, TraceArchive, TraceFormatError, compute_cassette_key,
};
use lumen_trace_proxy::SseStreamTap;
use serde::Serialize;

use crate::stats::{Summary, ms};
use crate::workload::{self, Rng};

/// One gate's verdict, as printed and as written to `--json`.
#[derive(Debug, Clone, Serialize)]
pub struct GateResult {
    pub gate: &'static str,
    pub workload: String,
    /// What is compared against `limit`, e.g. `p99 ms`.
    pub statistic: &'static str,
    pub measured: f64,
    pub limit: f64,
    pub detail: String,
    pub pass: bool,
}

impl GateResult {
    fn new(
        gate: &'static str,
        workload: String,
        statistic: &'static str,
        measured: f64,
        limit: f64,
        detail: String,
    ) -> Self {
        Self {
            gate,
            workload,
            statistic,
            measured,
            limit,
            detail,
            pass: measured <= limit,
        }
    }
}

const SESSION_RUN: &str = "run-session";

fn record(
    archive: &mut TraceArchive,
    run_id: &str,
    steps: &[StepInput],
) -> Result<(), TraceFormatError> {
    archive.create_run(&RunMetadata {
        run_id: run_id.to_owned(),
        agent_name: "coding-agent".to_owned(),
        created_at_ms: 1_764_590_000_000,
        parent_run_id: None,
        fork_step_index: None,
    })?;
    for step in steps {
        archive.append_step(run_id, step)?;
    }
    Ok(())
}

/// Bytes on disk for an archive file, counting any `-wal` / `-shm` siblings still present.
fn archive_disk_bytes(path: &Path) -> u64 {
    ["", "-wal", "-shm"]
        .iter()
        .filter_map(|suffix| {
            let mut name = path.as_os_str().to_owned();
            name.push(suffix);
            std::fs::metadata(name).ok().map(|m| m.len())
        })
        .sum()
}

/// Gate: proxy pass-through overhead. The proxy does not exist yet (milestone 2); what this measures is
/// the part of its per-read cost that does: `SseStreamTap::push_chunk` on each read before forwarding.
pub fn sse_tap_overhead(rounds: usize) -> GateResult {
    let mut rng = Rng::new(0x55E0);
    let sizes: Vec<usize> = (0..1_000).map(|_| rng.range(64, 4_096)).collect();
    let reads = workload::sse_reads(&sizes, 0x55E1);
    let mut samples = Vec::with_capacity(rounds * reads.len());
    let mut tokens = 0;
    for round in 0..=rounds {
        let mut tap = SseStreamTap::new(0);
        for (i, read) in reads.iter().enumerate() {
            let start = Instant::now();
            tap.push_chunk(black_box(read), i as i64)
                .expect("valid stream");
            let elapsed = start.elapsed();
            if round > 0 {
                samples.push(elapsed);
            }
        }
        tokens = black_box(tap.finish(reads.len() as i64)).frames.len();
    }
    let s = Summary::of(&mut samples);
    GateResult::new(
        "Proxy pass-through overhead (SSE tap share)",
        format!(
            "1,000 reads of 64 B-4 KB ({:.2} MB, {tokens} tokens), {rounds} rounds",
            sizes.iter().sum::<usize>() as f64 / 1e6
        ),
        "p99 ms per read",
        ms(s.p99),
        0.4,
        format!(
            "p50 {:.4} ms, max {:.4} ms over {} reads",
            ms(s.p50),
            ms(s.max),
            s.samples
        ),
    )
}

/// Gate: cassette prefix replay, archive side. Forks a recorded 50-step run at step 49 inside an on-disk
/// `.trace` (the `lumen-trace fork` path), and separately replays the 49-step prefix the way a client
/// does: canonicalize each request, derive its cassette key, and read the recorded response back.
pub fn archive_prefix_replay(
    dir: &Path,
    rounds: usize,
) -> Result<[GateResult; 2], TraceFormatError> {
    let steps = workload::coding_agent_session(25);
    assert_eq!(steps.len(), 50);
    let path = dir.join("prefix-replay.trace");
    let mut archive = TraceArchive::open(&path)?;
    record(&mut archive, SESSION_RUN, &steps)?;
    let request_bytes: usize = steps[..49]
        .iter()
        .map(|s| serde_json::to_vec(&s.request_json).map_or(0, |b| b.len()))
        .sum();

    let mut lookups = Vec::with_capacity(rounds);
    for round in 0..=rounds {
        let start = Instant::now();
        for step in &steps[..49] {
            let key = compute_cassette_key(
                step.kind,
                &step.model_or_server,
                black_box(&step.request_json),
            );
            let response = archive.lookup_cassette(&key)?.expect("recorded");
            black_box(response);
        }
        if round > 0 {
            lookups.push(start.elapsed());
        }
    }

    let mut forks = Vec::with_capacity(rounds);
    for round in 0..=rounds {
        let start = Instant::now();
        let copied =
            archive.fork_run(SESSION_RUN, &format!("fork-{round}"), 49, 1_764_600_000_000)?;
        let elapsed = start.elapsed();
        assert_eq!(copied, 49);
        if round > 0 {
            forks.push(elapsed);
        }
    }
    let lookups = Summary::of(&mut lookups);
    let forks = Summary::of(&mut forks);
    Ok([
        GateResult::new(
            "Cassette prefix replay (archive fork)",
            format!("50-step coding session forked at step 49 on disk, {rounds} forks"),
            "p99 ms per fork",
            ms(forks.p99),
            5.0,
            format!("p50 {:.3} ms, max {:.3} ms", ms(forks.p50), ms(forks.max)),
        ),
        GateResult::new(
            "Cassette prefix replay (archive lookups)",
            format!(
                "49 requests ({:.2} MB JSON): canonicalize, SHA-256 key, read response; {rounds} rounds",
                request_bytes as f64 / 1e6
            ),
            "p99 ms per prefix",
            ms(lookups.p99),
            5.0,
            format!(
                "p50 {:.3} ms, max {:.3} ms",
                ms(lookups.p50),
                ms(lookups.max)
            ),
        ),
    ])
}

/// Gate: archive compression ratio, `.trace` bytes on disk over the same session as raw JSONL.
pub fn compression_ratio(dir: &Path) -> Result<GateResult, TraceFormatError> {
    let steps = workload::coding_agent_session(30);
    let jsonl = workload::to_jsonl(SESSION_RUN, &steps);
    let path = dir.join("compression.trace");
    {
        let mut archive = TraceArchive::open(&path)?;
        record(&mut archive, SESSION_RUN, &steps)?;
    }
    let disk = archive_disk_bytes(&path);
    let ratio = disk as f64 / jsonl.len() as f64;
    Ok(GateResult::new(
        "Archive compression ratio",
        format!(
            "30-turn coding session, {} KB repeated system/tool context, 60 steps",
            workload::REPEATED_CONTEXT_BYTES / 1024
        ),
        ".trace / JSONL",
        ratio,
        0.25,
        format!(
            "{:.2} MB on disk vs {:.2} MB JSONL ({:.1}%)",
            disk as f64 / 1e6,
            jsonl.len() as f64 / 1e6,
            ratio * 100.0
        ),
    ))
}

/// Gate: `lumen-trace verify` over an archive of at least 10,000 blobs, built from as many distinct
/// coding sessions of one agent as it takes.
pub fn verify_throughput(dir: &Path, rounds: usize) -> Result<GateResult, TraceFormatError> {
    let path = dir.join("verify.trace");
    let mut archive = TraceArchive::open(&path)?;
    let mut sessions = 0_u64;
    let mut blobs = 0;
    while blobs < 10_000 {
        let steps = workload::coding_agent_session_seeded(30, 0xB10B_0000 + sessions);
        record(&mut archive, &format!("run-{sessions}"), &steps)?;
        sessions += 1;
        blobs = archive.blob_count()?;
    }
    drop(archive);

    let mut samples = Vec::with_capacity(rounds);
    let mut report = None;
    for round in 0..=rounds {
        let archive = TraceArchive::open(&path)?;
        let start = Instant::now();
        let verified = archive.verify_integrity()?;
        let elapsed = start.elapsed();
        if round > 0 {
            samples.push(elapsed);
        }
        report = Some(verified);
    }
    let report = report.expect("at least one round");
    let s = Summary::of(&mut samples);
    Ok(GateResult::new(
        "Integrity verification",
        format!(
            "{} blobs ({} chunks, {:.1} MB decoded) from {sessions} sessions, {rounds} warm runs",
            report.blobs,
            report.chunks,
            report.raw_bytes as f64 / 1e6
        ),
        "max ms per verify",
        ms(s.max),
        250.0,
        format!(
            "p50 {:.1} ms; {:.2} GB/s decoded",
            ms(s.p50),
            report.raw_bytes as f64 / s.p50.as_secs_f64() / 1e9
        ),
    ))
}

/// Writes the 50-step session the prefix-replay gate uses as a `lumen-trace export` bundle, for the
/// TypeScript `ForkSession` half of that gate (`packages/core/scripts/gate-prefix-replay.mjs`).
pub fn write_prefix_replay_bundle(dir: &Path, out: &Path) -> Result<(), TraceFormatError> {
    let mut archive = TraceArchive::open(dir.join("bundle.trace"))?;
    record(
        &mut archive,
        SESSION_RUN,
        &workload::coding_agent_session(25),
    )?;
    let bundle = serde_json::json!({
        "format": "lumen-trace.bundle",
        "version": 1,
        "runs": archive.export_runs()?,
    });
    if let Some(parent) = out.parent() {
        std::fs::create_dir_all(parent)?;
    }
    std::fs::write(out, serde_json::to_vec(&bundle)?)?;
    Ok(())
}

/// Elapsed wall time of `f`, for progress lines.
pub fn timed<T>(f: impl FnOnce() -> T) -> (T, Duration) {
    let start = Instant::now();
    let out = f();
    (out, start.elapsed())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The compression gate is deterministic (fixed corpus, seed and codecs), so CI enforces it on every
    /// platform through `cargo test`; the timing gates need `mise run gates` on the target hardware.
    #[test]
    fn compression_gate_holds() {
        let dir = tempfile::tempdir().expect("tempdir");
        let result = compression_ratio(dir.path()).expect("gate runs");
        assert!(result.pass, "{result:?}");
    }

    #[test]
    fn session_workload_has_the_documented_shape() {
        let steps = workload::coding_agent_session(30);
        assert_eq!(steps.len(), 60);
        for (i, step) in steps.iter().enumerate() {
            assert_eq!(step.step_index as usize, i);
        }
        let first = &steps[0].request_json;
        let context = serde_json::to_string(&first["system"])
            .expect("system")
            .len()
            + serde_json::to_string(&first["tools"]).expect("tools").len();
        assert!(
            (workload::REPEATED_CONTEXT_BYTES - 200..=workload::REPEATED_CONTEXT_BYTES)
                .contains(&context),
            "{context}"
        );
        for step in steps.iter().step_by(2) {
            assert_eq!(step.request_json["system"], first["system"]);
            assert_eq!(step.request_json["tools"], first["tools"]);
        }
        // The conversation grows by an assistant turn and a tool result every turn.
        let last = steps[58].request_json["messages"]
            .as_array()
            .expect("messages");
        assert_eq!(last.len(), 1 + 2 * 29);
    }

    #[test]
    fn sse_reads_have_the_requested_sizes() {
        let sizes = [64, 4_096, 1, 777];
        let reads = workload::sse_reads(&sizes, 1);
        assert_eq!(reads.iter().map(Vec::len).collect::<Vec<_>>(), sizes);
        assert!(reads[0].starts_with(b"data: {"));
    }
}

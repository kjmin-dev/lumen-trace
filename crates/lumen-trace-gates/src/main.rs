use std::path::PathBuf;
use std::process::ExitCode;

use lumen_trace_gates::gates::{self, GateResult};
use lumen_trace_gates::loopback;

const USAGE: &str = "usage: lumen-trace-gates [--rounds N] [--json PATH] [--bundle PATH]

Runs the measurement gates in docs/design.md section 6 and exits 1 if any misses its target.
  --rounds N      timed repetitions per gate after one warm-up (default 200; verify uses N/20, min 5;
                  pass-through streams N/20 completions each way)
  --json PATH     also write the results as JSON
  --bundle PATH   also write the 50-step prefix-replay session as an export bundle for the
                  TypeScript ForkSession gate";

fn main() -> ExitCode {
    let mut rounds = 200;
    let mut json_out: Option<PathBuf> = None;
    let mut bundle_out: Option<PathBuf> = None;
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match (arg.as_str(), args.next()) {
            ("--rounds", Some(n)) => match n.parse() {
                Ok(n) if n > 0 => rounds = n,
                _ => return usage(),
            },
            ("--json", Some(path)) => json_out = Some(path.into()),
            ("--bundle", Some(path)) => bundle_out = Some(path.into()),
            _ => return usage(),
        }
    }
    if cfg!(debug_assertions) {
        eprintln!("warning: debug build; gate timings are only meaningful with --release");
    }

    match run(rounds, json_out, bundle_out) {
        Ok(true) => ExitCode::SUCCESS,
        Ok(false) => ExitCode::FAILURE,
        Err(err) => {
            eprintln!("error: {err}");
            ExitCode::from(2)
        }
    }
}

fn usage() -> ExitCode {
    eprintln!("{USAGE}");
    ExitCode::from(2)
}

fn run(
    rounds: usize,
    json_out: Option<PathBuf>,
    bundle_out: Option<PathBuf>,
) -> Result<bool, Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let mut results: Vec<GateResult> = Vec::new();

    let (result, took) =
        gates::timed(|| loopback::proxy_pass_through(dir.path(), rounds.div_ceil(20)));
    eprintln!("ran proxy pass-through gate in {took:.1?}");
    results.push(result?);

    let (replay, took) = gates::timed(|| gates::archive_prefix_replay(dir.path(), rounds));
    eprintln!("ran prefix replay gates in {took:.1?}");
    results.extend(replay?);

    let (result, took) = gates::timed(|| gates::compression_ratio(dir.path()));
    eprintln!("ran compression gate in {took:.1?}");
    results.push(result?);

    let (result, took) =
        gates::timed(|| gates::verify_throughput(dir.path(), (rounds / 20).max(5)));
    eprintln!("ran verify gate in {took:.1?}");
    results.push(result?);

    if let Some(path) = bundle_out {
        gates::write_prefix_replay_bundle(dir.path(), &path)?;
        eprintln!("wrote prefix-replay bundle to {}", path.display());
    }

    println!();
    for r in &results {
        println!(
            "{} {}\n    workload: {}\n    {}: {:.4} (limit {}) — {}",
            if r.pass { "PASS" } else { "FAIL" },
            r.gate,
            r.workload,
            r.statistic,
            r.measured,
            r.limit,
            r.detail
        );
    }
    if let Some(path) = json_out {
        std::fs::write(&path, serde_json::to_vec_pretty(&results)?)?;
    }
    Ok(results.iter().all(|r| r.pass))
}

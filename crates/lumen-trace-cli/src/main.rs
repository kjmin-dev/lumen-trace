use std::error::Error;
use std::ffi::OsString;
use std::fmt::Write as _;
use std::io::Write as _;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::time::Duration;

use clap::{Args, Parser, Subcommand};
use lumen_trace_format::{
    Redactor, RunMetadata, RunOutline, RunSummary, SpanLink, StepInput, StepKind, StoredStep,
    TraceArchive, TraceFormatError,
};
use lumen_trace_recorder::daemon::{self, Asset, DaemonConfig, LiveRoute};
use lumen_trace_recorder::pricing::PriceTable;
use lumen_trace_recorder::proxy::{self, ProxyConfig, Route, RouteKind};
use lumen_trace_recorder::replay::{self, Cassette, ReplayObserver};
use lumen_trace_recorder::{RecordObserver, RecordOutcome, Recorder, mcp, now_ms};
use serde_json::json;

mod reading;

/// The built console, if this binary was built with it; see `build.rs`.
static CONSOLE: &[Asset] = include!(concat!(env!("OUT_DIR"), "/console.rs"));

/// How long a recorder waits on exit for steps still being written.
const WRITER_DRAIN: Duration = Duration::from_secs(10);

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
    /// Record LLM API calls, Streamable HTTP MCP servers and OpenTelemetry GenAI spans: serve a local proxy
    /// that forwards to each upstream and records every call.
    ///
    /// Point an SDK at a route instead of the provider, e.g.
    /// `OPENAI_BASE_URL=http://127.0.0.1:8787/openai/v1` or
    /// `ANTHROPIC_BASE_URL=http://127.0.0.1:8787/anthropic`, an MCP client at an `--mcp-route`, and an
    /// OpenTelemetry trace exporter at `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT=http://127.0.0.1:8787/v1/traces`.
    /// Responses, streamed or not, pass through unchanged. Only request and response bodies are recorded:
    /// never headers, API keys or query strings.
    Proxy {
        #[command(flatten)]
        target: RecordTarget,
        /// Address to listen on. Port 0 picks a free port; the address is printed on start.
        #[arg(long, default_value = "127.0.0.1:8787")]
        listen: SocketAddr,
        /// Add or replace an upstream route, as NAME=URL: requests to `/NAME/...` go to `URL/...`.
        /// Built in: openai, anthropic, openrouter and gemini.
        #[arg(long = "route", value_name = "NAME=URL", value_parser = Route::parse)]
        routes: Vec<Route>,
        /// Add a Streamable HTTP MCP server, as NAME=URL with URL its MCP endpoint
        /// (`http://127.0.0.1:3000/mcp`): point the MCP client at `/NAME` instead. Steps name it `mcp://NAME`.
        #[arg(long = "mcp-route", value_name = "NAME=URL", value_parser = Route::parse_mcp)]
        mcp_routes: Vec<Route>,
        /// A JSON price table whose entries add to or replace the built-in list prices, for negotiated
        /// rates or models the built-in table lacks. Same format as the built-in `prices.json`.
        #[arg(long, env = "LUMEN_TRACE_PRICES", value_name = "FILE")]
        prices: Option<PathBuf>,
    },
    /// Record an MCP server: run it over stdio in place of the client's command and record each request.
    ///
    /// Configure the MCP client to launch `lumen-trace mcp --archive session.trace -- <command>` where it
    /// launched `<command>`. Messages pass through unchanged; stdout carries only the server's output.
    Mcp {
        #[command(flatten)]
        target: RecordTarget,
        /// Server name in recorded steps (`mcp://NAME`). Defaults to the name the server reports.
        #[arg(long)]
        name: Option<String>,
        /// Log every recorded step to stderr.
        #[arg(long, short)]
        verbose: bool,
        /// The MCP server command and its arguments.
        #[arg(last = true, required = true, value_name = "COMMAND")]
        command: Vec<OsString>,
    },
    /// Serve an archive to the Flight Deck console and run live forks from it: edit a step's prompt, tools or
    /// request in the browser, replay the steps before it from the cassette and run it live.
    ///
    /// Prints a link that opens the console connected to this daemon. API keys are read from the
    /// environment (`OPENAI_API_KEY`, `ANTHROPIC_API_KEY`, `OPENROUTER_API_KEY`, `GEMINI_API_KEY` or
    /// `GOOGLE_API_KEY`); they are sent only to their route's upstream and never recorded.
    Serve {
        /// Path to the `.trace` archive; forks are written into it.
        archive: PathBuf,
        /// Address to listen on. Port 0 picks a free port; the address is printed on start.
        #[arg(long, default_value = "127.0.0.1:8788")]
        listen: SocketAddr,
        /// Add or replace an upstream route forks can call, as NAME=URL.
        /// Built in: openai, anthropic, openrouter and gemini.
        #[arg(long = "route", value_name = "NAME=URL", value_parser = Route::parse)]
        routes: Vec<Route>,
        /// Read a route's API key from an environment variable, as ROUTE=VARIABLE.
        #[arg(long = "api-key-env", value_name = "ROUTE=VARIABLE", value_parser = parse_key_variable)]
        key_variables: Vec<(String, String)>,
        /// Send a header with every call on a route, as ROUTE=NAME:VALUE, since recordings leave headers out
        /// (`anthropic=anthropic-beta:...`). Other users can read command lines: give keys through
        /// `--api-key-env`.
        #[arg(long = "header", value_name = "ROUTE=NAME:VALUE", value_parser = parse_route_header)]
        headers: Vec<RouteHeader>,
        /// A JSON price table, as for `proxy`.
        #[arg(long, env = "LUMEN_TRACE_PRICES", value_name = "FILE")]
        prices: Option<PathBuf>,
        /// Where the console is served, for the printed link. Defaults to this daemon if the binary was built
        /// with the console, as releases are, or else to `pnpm dev:console`'s address.
        #[arg(long, value_name = "URL")]
        console_url: Option<String>,
    },
    /// Answer an agent's model and MCP calls from a recorded run, without network or API keys: for tests and
    /// for changing an agent's code against fixed answers.
    ///
    /// Point the agent at it as at `lumen-trace proxy` (`OPENAI_BASE_URL=http://127.0.0.1:8787/openai/v1`,
    /// MCP clients at `http://127.0.0.1:8787/NAME`). A call is answered with the recording of the same call,
    /// in whatever order calls come; one that was not recorded gets a 404 that says where it departs from the
    /// recorded one. Exits with 1 if there was such a call.
    Replay {
        /// Path to the `.trace` archive; it is only read.
        archive: PathBuf,
        /// The run to answer from. May be left out if the archive holds one run.
        #[arg(long)]
        run_id: Option<String>,
        /// Address to listen on. Port 0 picks a free port; the address is printed on start.
        #[arg(long, default_value = "127.0.0.1:8787")]
        listen: SocketAddr,
        /// Give the options the run was recorded with, so that the same is left out of calls.
        #[command(flatten)]
        redaction: Redaction,
    },
    /// Print a run's steps, or one step with its whole request and response.
    Show {
        /// Path to the `.trace` archive.
        archive: PathBuf,
        /// The run to show. May be left out if the archive holds one run.
        #[arg(long)]
        run_id: Option<String>,
        /// Print this step whole, as JSON.
        #[arg(long)]
        step: Option<u32>,
    },
    /// Compare two runs: which calls were added, removed or changed, and what they answered and cost.
    Diff {
        /// Path to the `.trace` archive.
        archive: PathBuf,
        /// The run to compare with.
        before: String,
        /// The run to compare.
        after: String,
        /// Emit structured JSON.
        #[arg(long)]
        json: bool,
        /// Exit with 1 if the runs differ.
        #[arg(long)]
        exit_code: bool,
    },
    /// Delete runs, and the payloads only they used. Nothing is deleted without `--yes`: it prints what
    /// would be.
    Prune {
        /// Path to the `.trace` archive. No other process may have it open.
        archive: PathBuf,
        /// Delete this run. Repeatable.
        #[arg(long = "run-id", value_name = "RUN_ID")]
        run_ids: Vec<String>,
        /// Delete runs created more than this many days ago.
        #[arg(long, value_name = "DAYS")]
        older_than_days: Option<u32>,
        /// Delete the forks of deleted runs too. Without it a run that has forks is refused.
        #[arg(long)]
        with_forks: bool,
        /// Delete them.
        #[arg(long)]
        yes: bool,
    },
    /// Copy an archive without the credentials in its payloads, to share it or to clean one recorded before
    /// they were left out.
    Redact {
        /// Path to the `.trace` archive; it stays as it is.
        archive: PathBuf,
        /// The copy to write. It must not exist.
        output: PathBuf,
        #[command(flatten)]
        redaction: Redaction,
    },
    /// Add the runs of an exported bundle to an archive: runs another archive exported, or forks that
    /// `ForkSession` made in TypeScript or Python.
    Import {
        /// Path to the `.trace` archive; created if there is none.
        archive: PathBuf,
        /// The JSON bundle. A run whose parent is in neither the bundle nor the archive is refused.
        bundle: PathBuf,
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

/// A header `serve --header` adds to a route's calls.
#[derive(Debug, Clone)]
struct RouteHeader {
    route: String,
    name: http::HeaderName,
    value: http::HeaderValue,
}

fn parse_route_header(spec: &str) -> Result<RouteHeader, String> {
    let (route, header) = spec
        .split_once('=')
        .ok_or("expected ROUTE=NAME:VALUE, such as anthropic=anthropic-beta:some-feature")?;
    let (name, value) = header
        .split_once(':')
        .ok_or("expected a header as NAME:VALUE after the route")?;
    Ok(RouteHeader {
        route: route.to_owned(),
        name: name.trim().parse().map_err(|err| format!("{err}"))?,
        value: value.trim().parse().map_err(|err| format!("{err}"))?,
    })
}

fn parse_key_variable(spec: &str) -> Result<(String, String), String> {
    match spec.split_once('=') {
        Some((route, variable)) if !route.is_empty() && !variable.is_empty() => {
            Ok((route.to_owned(), variable.to_owned()))
        }
        _ => Err("expected ROUTE=VARIABLE, such as local=LOCAL_API_KEY".to_owned()),
    }
}

/// What is left out of payloads before they are stored.
#[derive(Debug, clap::Args)]
struct Redaction {
    /// Store credentials as they are. By default the keys and tokens of well-known services are replaced by
    /// `[redacted:KIND]` wherever they stand in a request or response.
    #[arg(long)]
    no_redact: bool,
    /// Also replace what this regular expression matches, or its first group if it has one. Repeatable.
    #[arg(long = "redact", value_name = "REGEX")]
    patterns: Vec<String>,
    /// Also replace the text of JSON fields of this name, in any case. Repeatable.
    #[arg(long = "redact-field", value_name = "NAME")]
    fields: Vec<String>,
}

impl Redaction {
    fn redactor(&self) -> Result<Redactor, String> {
        let mut redactor = if self.no_redact {
            Redactor::none()
        } else {
            Redactor::known()
        };
        for pattern in &self.patterns {
            redactor
                .add_pattern(pattern)
                .map_err(|err| format!("--redact: {err}"))?;
        }
        for field in &self.fields {
            redactor.add_field(field);
        }
        Ok(redactor)
    }
}

/// Where a live recorder writes: an archive and the run it appends to.
#[derive(Debug, Args)]
struct RecordTarget {
    /// `.trace` archive to record into; created if missing.
    #[arg(long, env = "LUMEN_TRACE_ARCHIVE")]
    archive: PathBuf,
    /// Run to append steps to; created if missing. Give `proxy` and `mcp` the same id to record one
    /// agent session as one run. Defaults to a new `run-<unix ms>` id.
    #[arg(long, env = "LUMEN_TRACE_RUN_ID")]
    run_id: Option<String>,
    /// Agent name stored when the run is created.
    #[arg(long, env = "LUMEN_TRACE_AGENT", default_value = "agent")]
    agent: String,
    #[command(flatten)]
    redaction: Redaction,
}

impl RecordTarget {
    fn run(&self) -> RunMetadata {
        let created_at_ms = now_ms();
        RunMetadata {
            run_id: self
                .run_id
                .clone()
                .unwrap_or_else(|| format!("run-{created_at_ms}")),
            agent_name: self.agent.clone(),
            created_at_ms,
            parent_run_id: None,
            fork_step_index: None,
        }
    }
}

fn main() -> ExitCode {
    let cli = Cli::parse();
    match run(cli) {
        Ok(code) => code,
        Err(err) => {
            eprintln!("error: {err}");
            ExitCode::FAILURE
        }
    }
}

fn run(cli: Cli) -> Result<ExitCode, Box<dyn Error>> {
    match cli.command {
        Command::Proxy {
            target,
            listen,
            routes,
            mcp_routes,
            prices,
        } => run_proxy(
            &target,
            listen,
            routes.into_iter().chain(mcp_routes).collect(),
            prices.as_deref(),
        ),
        Command::Replay {
            archive,
            run_id,
            listen,
            redaction,
        } => run_replay(&archive, run_id, listen, redaction.redactor()?),
        Command::Diff {
            archive,
            before,
            after,
            json,
            exit_code,
        } => run_diff(&archive, &before, &after, json, exit_code),
        Command::Mcp {
            target,
            name,
            verbose,
            command,
        } => run_mcp(&target, name, verbose, &command),
        Command::Serve {
            archive,
            listen,
            routes,
            key_variables,
            headers,
            prices,
            console_url,
        } => {
            let routes = live_routes(routes, &key_variables, headers)?;
            run_serve(
                &archive,
                listen,
                routes,
                prices.as_deref(),
                console_url.as_deref(),
            )
        }
        command => {
            run_archive_command(command)?;
            Ok(ExitCode::SUCCESS)
        }
    }
}

fn run_archive_command(command: Command) -> Result<(), Box<dyn Error>> {
    match command {
        Command::Proxy { .. }
        | Command::Mcp { .. }
        | Command::Serve { .. }
        | Command::Replay { .. }
        | Command::Diff { .. } => unreachable!("handled by run"),
        Command::Show {
            archive,
            run_id,
            step,
        } => {
            let store = TraceArchive::open_read_only(&archive)?;
            let run_id = chosen_run(&store, run_id)?;
            let run = outline(&store, &run_id)?;
            match step {
                None => print!("{}", reading::list(&store, &run)?),
                Some(index) => {
                    let step = reading::step(&store, &run, index)?
                        .ok_or_else(|| format!("run `{run_id}` has {} steps", run.steps.len()))?;
                    println!("{}", serde_json::to_string_pretty(&step)?);
                }
            }
            Ok(())
        }
        Command::Prune {
            archive,
            run_ids,
            older_than_days,
            with_forks,
            yes,
        } => prune(&archive, run_ids, older_than_days, with_forks, yes),
        Command::Redact {
            archive,
            output,
            redaction,
        } => {
            if output.exists() {
                return Err(format!("{} exists already", output.display()).into());
            }
            let redactor = redaction.redactor()?;
            let store = TraceArchive::open_read_only(&archive)?;
            let found = store.copy_redacting(&mut TraceArchive::open(&output)?, &redactor)?;
            for (kind, steps) in &found {
                println!("{kind}: in {steps} steps");
            }
            println!(
                "Wrote {}{}. {} still holds everything it did.",
                output.display(),
                if found.is_empty() {
                    "; no secret was found"
                } else {
                    ""
                },
                archive.display()
            );
            Ok(())
        }
        Command::Import { archive, bundle } => {
            let bundle = std::fs::read(&bundle)?;
            let runs = TraceArchive::open(&archive)?.import_bundle(&bundle)?;
            println!("Imported {} into {}", runs.join(", "), archive.display());
            Ok(())
        }
        Command::Demo { output } => {
            write_demo_archive(&output)?;
            println!("Wrote demo flight recording to {}", output.display());
            Ok(())
        }
        Command::Inspect { archive, json } => {
            let store = TraceArchive::open_read_only(&archive)?;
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
                        "{} ({}, {}) — {} steps ({} cassette), {} ms, {} in / {} out tok, ${:.4}{}",
                        summary.metadata.run_id,
                        summary.metadata.agent_name,
                        lineage,
                        summary.step_count,
                        summary.cassette_hits,
                        summary.total_duration_ms,
                        summary.total_input_tokens,
                        summary.total_output_tokens,
                        summary.total_cost_microdollars as f64 / 1_000_000.0,
                        remarks(&summary),
                    );
                }
            }
            Ok(())
        }
        Command::Verify { archive } => {
            let store = TraceArchive::open_read_only(&archive)?;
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
            let store = TraceArchive::open_read_only(&archive)?;
            let bundle = store.export_bundle()?;
            match output {
                Some(path) => {
                    std::fs::write(&path, &bundle)?;
                    eprintln!(
                        "Exported {} runs from {} to {}",
                        store.summarize_runs()?.len(),
                        archive.display(),
                        path.display()
                    );
                }
                None => std::io::stdout().write_all(&bundle)?,
            }
            Ok(())
        }
        Command::Fork {
            archive,
            parent_run,
            new_run,
            from_step,
        } => {
            let mut store = TraceArchive::open_existing(&archive)?;
            let copied = store.fork_run(&parent_run, &new_run, from_step, now_ms())?;
            println!(
                "Forked `{parent_run}` -> `{new_run}` ({copied} steps replayed from cassette)"
            );
            Ok(())
        }
    }
}

/// What a run's totals do not tell: calls that failed, and calls whose cost is missing from the sum.
fn remarks(summary: &RunSummary) -> String {
    let mut remarks = String::new();
    if summary.unpriced_steps > 0 {
        let _ = write!(remarks, " (+ {} without a price)", summary.unpriced_steps);
    }
    if summary.failed_steps > 0 {
        let _ = write!(remarks, ", {} failed", summary.failed_steps);
    }
    remarks
}

/// Logs each recorded step (when `verbose`) and every failure to stderr, prefixed with `tool`.
fn step_logger(tool: &'static str, verbose: bool) -> RecordObserver {
    Box::new(move |outcome| match outcome {
        RecordOutcome::Written(step) if verbose => {
            eprintln!("{tool}: recorded {}", describe(step));
        }
        RecordOutcome::Duplicate(step) if verbose => eprintln!(
            "{tool}: {} ({}) was already recorded",
            step.name, step.model_or_server
        ),
        RecordOutcome::Written(_) | RecordOutcome::Duplicate(_) => {}
        RecordOutcome::Retrying(err) => {
            eprintln!("{tool}: could not record a step yet, will try again: {err}");
        }
        RecordOutcome::Failed(err) => eprintln!("{tool}: failed to record a step: {err}"),
        RecordOutcome::Notice(text) => eprintln!("{tool}: {text}"),
    })
}

fn describe(step: &StoredStep) -> String {
    let mut line = format!(
        "#{} {} ({}) {} ms",
        step.step_index, step.name, step.model_or_server, step.duration_ms
    );
    if let Some(ttft) = step.ttft_ms {
        let _ = write!(line, ", ttft {ttft} ms");
    }
    if step.input_tokens + step.output_tokens > 0 {
        let _ = write!(
            line,
            ", {} in / {} out tok",
            step.input_tokens, step.output_tokens
        );
    }
    line
}

/// The built-in list prices with `file`'s entries added.
fn price_table(file: Option<&Path>) -> Result<PriceTable, String> {
    let mut prices = PriceTable::builtin();
    if let Some(path) = file {
        prices.extend(PriceTable::from_file(path)?);
    }
    Ok(prices)
}

/// The routes `serve` can call: the built-in ones and `extra`, with their keys and headers.
fn live_routes(
    extra: Vec<Route>,
    key_variables: &[(String, String)],
    headers: Vec<RouteHeader>,
) -> Result<Vec<LiveRoute>, String> {
    let mut routes = proxy::default_routes();
    for route in extra {
        proxy::upsert_route(&mut routes, route);
    }
    if let Some((name, _)) = key_variables
        .iter()
        .find(|(name, _)| !routes.iter().any(|route| route.name == *name))
    {
        return Err(format!("--api-key-env: no route named `{name}`"));
    }
    let mut live = routes
        .into_iter()
        .map(|route| {
            let variable = key_variables
                .iter()
                .rfind(|(name, _)| *name == route.name)
                .map(|(_, variable)| variable.as_str());
            LiveRoute::new(route, variable, |name| std::env::var(name).ok())
        })
        .collect::<Result<Vec<_>, _>>()?;
    for RouteHeader { route, name, value } in headers {
        live.iter_mut()
            .find(|live| live.route().name == route)
            .ok_or_else(|| format!("--header: no route named `{route}`"))?
            .insert_header(name, value);
    }
    Ok(live)
}

/// Where the console is: at `given`, or here, or where the development server puts it.
fn console_link(given: Option<&str>, base: &str) -> String {
    match given {
        Some(url) => url.split('#').next().unwrap_or_default().to_owned(),
        None if CONSOLE.is_empty() => "http://localhost:5173/".to_owned(),
        None => format!("{base}/"),
    }
}

fn run_serve(
    archive: &Path,
    listen: SocketAddr,
    routes: Vec<LiveRoute>,
    price_file: Option<&Path>,
    console_url: Option<&str>,
) -> Result<ExitCode, Box<dyn Error>> {
    let store = TraceArchive::open_existing(archive)?;
    let token = daemon::new_token()?;
    let name = archive.file_name().unwrap_or(archive.as_os_str());
    let config = DaemonConfig {
        prices: std::sync::Arc::new(price_table(price_file)?),
        console: CONSOLE,
        ..DaemonConfig::new(name.to_string_lossy().into_owned(), routes, token)
    };
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    runtime.block_on(async {
        let listener = tokio::net::TcpListener::bind(listen).await?;
        let base = format!("http://{}", listener.local_addr()?);
        eprintln!("lumen-trace serve listening on {base}");
        if !listen.ip().is_loopback() {
            eprintln!(
                "warning: {listen} is reachable from other machines, and the token crosses the network unencrypted"
            );
        }
        eprintln!("live forks of {} can call:", archive.display());
        for live in &config.routes {
            let key = match live.key_variable() {
                Some((variable, true)) => format!(" (key from {variable})"),
                Some((variable, false)) => format!(" (no key: {variable} is not set)"),
                None => String::new(),
            };
            let route = live.route();
            eprintln!("  {:<12} -> {}{key}", route.name, route.upstream);
        }
        eprintln!(
            "open the console with this link; it carries the daemon's access token:\n  {}#daemon={base}&token={}",
            console_link(console_url, &base),
            config.token
        );
        let (stop, stop_now) = shutdown_signals();
        tokio::select! {
            served = daemon::serve(listener, store, config, stop) => served,
            () = stop_now => Ok(()),
        }
    })?;
    eprintln!("lumen-trace serve stopped");
    Ok(ExitCode::SUCCESS)
}

fn run_proxy(
    target: &RecordTarget,
    listen: SocketAddr,
    extra_routes: Vec<Route>,
    price_file: Option<&Path>,
) -> Result<ExitCode, Box<dyn Error>> {
    let prices = price_table(price_file)?;
    let run = target.run();
    // Before the archive, so that a port already in use does not leave an empty run in it.
    let listener = std::net::TcpListener::bind(listen)
        .map_err(|err| format!("could not listen on {listen}: {err}"))?;
    listener.set_nonblocking(true)?;
    let recorder = Recorder::open_redacting(
        &target.archive,
        &run,
        Some(step_logger("proxy", true)),
        target.redaction.redactor()?,
    )?;
    let mut routes = proxy::default_routes();
    for route in extra_routes {
        proxy::upsert_route(&mut routes, route);
    }
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    let handle = recorder.handle();
    runtime.block_on(async {
        let listener = tokio::net::TcpListener::from_std(listener)?;
        let base = format!("http://{}", listener.local_addr()?);
        eprintln!("lumen-trace proxy listening on {base}");
        eprintln!(
            "recording run `{}` into {}; point SDK base URLs at a route:",
            run.run_id,
            target.archive.display()
        );
        for route in &routes {
            let kind = match route.kind {
                RouteKind::Llm => "",
                RouteKind::Mcp => " (MCP)",
            };
            eprintln!("  {base}/{:<12} -> {}{kind}", route.name, route.upstream);
        }
        eprintln!(
            "  e.g. OPENAI_BASE_URL={base}/openai/v1  ANTHROPIC_BASE_URL={base}/anthropic"
        );
        eprintln!(
            "record OpenTelemetry GenAI spans: OTEL_EXPORTER_OTLP_TRACES_ENDPOINT={base}/v1/traces"
        );
        eprintln!(
            "record MCP servers into the same run: lumen-trace mcp --archive {} --run-id {} -- <command>",
            target.archive.display(),
            run.run_id
        );
        let config = ProxyConfig {
            routes,
            prices: std::sync::Arc::new(prices),
            ..ProxyConfig::default()
        };
        let (stop, stop_now) = shutdown_signals();
        let stop = async {
            stop.await;
            eprintln!(
                "lumen-trace proxy: finishing calls in flight (interrupt again to cut them off)"
            );
        };
        tokio::select! {
            served = proxy::serve(listener, config, handle, stop) => served,
            () = stop_now => Ok(()),
        }
    })?;
    // Calls still open after the drain timeout or a second signal are cut off here and recorded so,
    // releasing their recorder handles.
    drop(runtime);
    match recorder.close(WRITER_DRAIN) {
        Some(report) => eprintln!(
            "lumen-trace proxy stopped: {} steps recorded into {} ({} spans already recorded by the proxy or a relay)",
            report.steps_written,
            target.archive.display(),
            report.duplicates_skipped
        ),
        None => eprintln!("lumen-trace proxy stopped before every step was written"),
    }
    Ok(ExitCode::SUCCESS)
}

fn outline(store: &TraceArchive, run_id: &str) -> Result<RunOutline, Box<dyn Error>> {
    Ok(store
        .outline_run(run_id)?
        .ok_or_else(|| TraceFormatError::MissingRun(run_id.to_owned()))?)
}

fn run_diff(
    archive: &Path,
    before: &str,
    after: &str,
    json: bool,
    exit_code: bool,
) -> Result<ExitCode, Box<dyn Error>> {
    let store = TraceArchive::open_read_only(archive)?;
    let comparison = reading::compare(&store, &outline(&store, before)?, &outline(&store, after)?)?;
    if json {
        let whole = json!({
            "before": before, "after": after, "same": comparison.same, "changes": comparison.changes
        });
        println!("{}", serde_json::to_string_pretty(&whole)?);
    } else {
        for line in &comparison.lines {
            println!("{line}");
        }
        println!(
            "{} steps alike, {} not",
            comparison.same,
            comparison.changes.len()
        );
    }
    Ok(if exit_code && !comparison.changes.is_empty() {
        ExitCode::FAILURE
    } else {
        ExitCode::SUCCESS
    })
}

fn prune(
    archive: &Path,
    run_ids: Vec<String>,
    older_than_days: Option<u32>,
    with_forks: bool,
    yes: bool,
) -> Result<(), Box<dyn Error>> {
    let store = TraceArchive::open_read_only(archive)?;
    let runs = store.summarize_runs()?;
    drop(store);
    let mut chosen: Vec<String> = Vec::new();
    for run_id in run_ids {
        if !runs.iter().any(|run| run.metadata.run_id == run_id) {
            return Err(TraceFormatError::MissingRun(run_id).into());
        }
        chosen.push(run_id);
    }
    if let Some(days) = older_than_days {
        let limit = now_ms() - i64::from(days) * 86_400_000;
        chosen.extend(
            runs.iter()
                .filter(|run| run.metadata.created_at_ms < limit)
                .map(|run| run.metadata.run_id.clone()),
        );
    }
    // Forks of forks as well.
    let mut at = 0;
    while with_forks && at < chosen.len() {
        let forks = runs
            .iter()
            .filter(|run| run.metadata.parent_run_id.as_ref() == Some(&chosen[at]))
            .map(|run| run.metadata.run_id.clone());
        let forks: Vec<String> = forks.filter(|fork| !chosen.contains(fork)).collect();
        chosen.extend(forks);
        at += 1;
    }
    chosen.sort();
    chosen.dedup();
    if chosen.is_empty() {
        println!("No run to delete: choose some with --run-id or --older-than-days");
        return Ok(());
    }
    if !yes {
        println!("Would delete {} (give --yes to do it)", chosen.join(", "));
        return Ok(());
    }
    let size = || std::fs::metadata(archive).map(|file| file.len());
    let before = size()?;
    let mut store = TraceArchive::open_existing(archive)?;
    store.set_busy_timeout(Duration::from_secs(2))?;
    let pruned = store.delete_runs(&chosen)?;
    println!(
        "Deleted {} runs with {} steps from {} ({} -> {} bytes)",
        pruned.runs,
        pruned.steps,
        archive.display(),
        before,
        size()?
    );
    Ok(())
}

/// The run `wanted`, or the only one there is.
fn chosen_run(store: &TraceArchive, wanted: Option<String>) -> Result<String, Box<dyn Error>> {
    let runs: Vec<String> = store
        .summarize_runs()?
        .into_iter()
        .map(|run| run.metadata.run_id)
        .collect();
    match (wanted, runs.as_slice()) {
        (Some(wanted), _) if runs.contains(&wanted) => Ok(wanted),
        (Some(wanted), _) => {
            Err(format!("no run `{wanted}`; there are: {}", runs.join(", ")).into())
        }
        (None, [only]) => Ok(only.clone()),
        (None, []) => Err("the archive holds no run".into()),
        (None, _) => Err(format!("choose a run with --run-id: {}", runs.join(", ")).into()),
    }
}

fn run_replay(
    archive: &Path,
    run_id: Option<String>,
    listen: SocketAddr,
    redactor: Redactor,
) -> Result<ExitCode, Box<dyn Error>> {
    let store = TraceArchive::open_read_only(archive)?;
    let run_id = chosen_run(&store, run_id)?;
    let cassette = Cassette::new(store, &run_id, redactor)?;
    if cassette.unplayed() == 0 {
        return Err(format!("run `{run_id}` holds no call that `proxy` recorded").into());
    }
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    let report = runtime.block_on(async {
        let listener = tokio::net::TcpListener::bind(listen)
            .await
            .map_err(|err| format!("could not listen on {listen}: {err}"))?;
        let base = format!("http://{}", listener.local_addr()?);
        eprintln!("lumen-trace replay listening on {base}");
        eprintln!(
            "answering from {} calls of run `{run_id}`; e.g. OPENAI_BASE_URL={base}/openai/v1  ANTHROPIC_BASE_URL={base}/anthropic",
            cassette.unplayed()
        );
        let observer: ReplayObserver = Box::new(|line| eprintln!("replay: {line}"));
        let (stop, _) = shutdown_signals();
        replay::serve(listener, cassette, observer, stop)
            .await
            .map_err(Box::<dyn Error>::from)
    })?;
    eprintln!(
        "lumen-trace replay stopped: {} calls replayed, {} not recorded, {} recorded calls not made",
        report.replayed, report.missed, report.unplayed
    );
    Ok(if report.missed == 0 {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    })
}

/// Two futures: one that resolves at the first Ctrl-C (or SIGTERM, where there is one), and one at the
/// second.
fn shutdown_signals() -> (impl Future<Output = ()>, impl Future<Output = ()>) {
    let (sender, first) = tokio::sync::watch::channel(0_u32);
    let second = first.clone();
    tokio::spawn(async move {
        loop {
            shutdown_signal().await;
            sender.send_modify(|count| *count += 1);
        }
    });
    (reaches(first, 1), reaches(second, 2))
}

async fn reaches(mut count: tokio::sync::watch::Receiver<u32>, wanted: u32) {
    let _ = count.wait_for(|count| *count >= wanted).await;
}

/// Resolves on Ctrl-C, or on SIGTERM where there is one.
async fn shutdown_signal() {
    let interrupt = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let terminate = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut signal) => {
                signal.recv().await;
            }
            Err(_) => std::future::pending::<()>().await,
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();
    tokio::select! {
        () = interrupt => {}
        () = terminate => {}
    }
}

fn run_mcp(
    target: &RecordTarget,
    name: Option<String>,
    verbose: bool,
    command: &[OsString],
) -> Result<ExitCode, Box<dyn Error>> {
    let run = target.run();
    let recorder = Recorder::open_redacting(
        &target.archive,
        &run,
        Some(step_logger("mcp", verbose)),
        target.redaction.redactor()?,
    )?;
    // stdout belongs to the protocol: everything the relay says goes to stderr.
    eprintln!(
        "lumen-trace mcp: recording run `{}` into {}",
        run.run_id,
        target.archive.display()
    );
    let (program, args) = command.split_first().expect("clap requires a command");
    let mut server = std::process::Command::new(program);
    server.args(args);
    let outcome = mcp::relay(
        server,
        std::io::stdin(),
        std::io::stdout(),
        recorder.handle(),
        mcp::RelayOptions {
            server_name: name,
            ..mcp::RelayOptions::default()
        },
        termination_signals()?,
    )
    .map_err(|err| format!("could not run `{}`: {err}", program.to_string_lossy()))?;
    let report = recorder.close(WRITER_DRAIN);
    if verbose || outcome.unanswered > 0 {
        eprintln!(
            "lumen-trace mcp: server exited ({}); {} steps recorded, {} requests unanswered",
            outcome.status,
            report.map_or(0, |r| r.steps_written),
            outcome.unanswered
        );
    }
    Ok(exit_code_of(outcome.status))
}

/// SIGTERM, SIGINT and SIGHUP sent to `lumen-trace mcp`, as signal numbers, for the relay to pass on to the
/// server: the client's shutdown sequence is meant for the server, and the relay must not die first.
#[cfg(unix)]
fn termination_signals() -> std::io::Result<std::sync::mpsc::Receiver<i32>> {
    use signal_hook::consts::{SIGHUP, SIGINT, SIGTERM};
    let (sender, receiver) = std::sync::mpsc::channel();
    let mut signals = signal_hook::iterator::Signals::new([SIGTERM, SIGINT, SIGHUP])?;
    std::thread::Builder::new()
        .name("mcp-signals".to_owned())
        .spawn(move || {
            for signal in signals.forever() {
                if sender.send(signal).is_err() {
                    return;
                }
            }
        })?;
    Ok(receiver)
}

/// Elsewhere the console's Ctrl-C reaches the server directly; the relay gets no signals to pass on.
#[cfg(not(unix))]
fn termination_signals() -> std::io::Result<std::sync::mpsc::Receiver<i32>> {
    let (_, receiver) = std::sync::mpsc::channel();
    Ok(receiver)
}

/// The server's exit code, so the client sees the same result as without the relay.
fn exit_code_of(status: std::process::ExitStatus) -> ExitCode {
    if let Some(code) = status.code() {
        return ExitCode::from(code as u8);
    }
    #[cfg(unix)]
    {
        use std::os::unix::process::ExitStatusExt;
        if let Some(signal) = status.signal() {
            return ExitCode::from(128 + signal as u8);
        }
    }
    ExitCode::FAILURE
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
            span: SpanLink::default(),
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
            span: SpanLink::default(),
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
            span: SpanLink::default(),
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
        let code = run(Cli {
            command: Command::Demo {
                output: trace_file.clone(),
            },
        })
        .expect("demo command");
        assert_eq!(code, ExitCode::SUCCESS);

        let store = TraceArchive::open(&trace_file).expect("open");
        let summaries = store.summarize_runs().expect("summaries");
        assert_eq!(summaries.len(), 2);
        assert_eq!(summaries[0].step_count, 3);
        assert_eq!(summaries[1].cassette_hits, 2);
        assert_eq!(store.verify_integrity().expect("verify").blobs, 6);
    }
}

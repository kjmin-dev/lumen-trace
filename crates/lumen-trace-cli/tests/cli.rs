//! Drives the compiled `lumen-trace` binary the way a user or CI job does: exit codes and output.

use std::path::Path;
use std::process::{Command, Output};

use rusqlite::{Connection, params};
use serde_json::Value;

fn lumen_trace(args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_lumen-trace"))
        .args(args)
        .output()
        .expect("spawn lumen-trace")
}

fn demo_archive(dir: &Path) -> String {
    let path = dir.join("session.trace").display().to_string();
    let out = lumen_trace(&["demo", &path]);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    path
}

#[test]
fn verify_succeeds_on_an_untouched_archive() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = demo_archive(dir.path());
    let out = lumen_trace(&["verify", &path]);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let stdout = String::from_utf8(out.stdout).expect("utf-8");
    assert!(
        stdout.starts_with("Verified 6 content-addressed blobs"),
        "{stdout}"
    );
    assert!(stdout.contains("and 10 step references"), "{stdout}");
}

/// Tampers with the on-disk file through a second SQLite connection, as bit rot or a hostile edit would,
/// then expects a non-zero exit naming the damaged blob.
#[test]
fn verify_exits_non_zero_when_any_stored_payload_byte_is_tampered() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = demo_archive(dir.path());

    let blobs: Vec<(String, String, Vec<u8>)> = {
        let conn = Connection::open(&path).expect("open raw");
        conn.prepare("SELECT sha256, codec, payload FROM blobs ORDER BY sha256")
            .expect("prepare")
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
            .expect("query")
            .collect::<Result<_, _>>()
            .expect("rows")
    };
    assert_eq!(blobs.len(), 6);

    for (digest, codec, payload) in &blobs {
        // First, middle and last byte of every blob: header, body and checksum/trailer regions.
        for byte in [0, payload.len() / 2, payload.len() - 1] {
            let mut tampered = payload.clone();
            tampered[byte] ^= 0x01;
            let conn = Connection::open(&path).expect("open raw");
            conn.execute(
                "UPDATE blobs SET payload = ?1 WHERE sha256 = ?2",
                params![tampered, digest],
            )
            .expect("tamper");
            drop(conn);

            let out = lumen_trace(&["verify", &path]);
            let stderr = String::from_utf8_lossy(&out.stderr);
            assert_eq!(out.status.code(), Some(1), "{codec} byte {byte}: {stderr}");
            assert!(
                stderr.contains(digest.as_str()),
                "{codec} byte {byte}: {stderr}"
            );

            let conn = Connection::open(&path).expect("open raw");
            conn.execute(
                "UPDATE blobs SET payload = ?1 WHERE sha256 = ?2",
                params![payload, digest],
            )
            .expect("restore");
        }
    }
    assert!(lumen_trace(&["verify", &path]).status.success());
}

#[test]
fn export_writes_a_console_bundle_with_verified_payloads() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = demo_archive(dir.path());
    let bundle_path = dir.path().join("bundle.json").display().to_string();
    let out = lumen_trace(&["export", &path, "--output", &bundle_path]);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );

    let bundle: Value =
        serde_json::from_str(&std::fs::read_to_string(&bundle_path).expect("read")).expect("json");
    assert_eq!(bundle["format"], "lumen-trace.bundle");
    assert_eq!(bundle["version"], 2);
    let runs = bundle["runs"].as_array().expect("runs");
    assert_eq!(runs.len(), 2);
    assert_eq!(runs[0]["runId"], "run_01jdx9root");
    assert_eq!(runs[0]["steps"][1]["kind"], "mcp_tool_call");
    let payload = |step: &Value| {
        let digest = step["responseHash"].as_str().expect("digest");
        bundle["payloads"][digest].clone()
    };
    assert_eq!(payload(&runs[0]["steps"][1])["result"]["sha"], "8f29c1a");
    assert_eq!(payload(&runs[1]["steps"][1]), payload(&runs[0]["steps"][1]));
    assert_eq!(
        bundle["payloads"].as_object().expect("payloads").len(),
        6,
        "the fork's copies are not written again"
    );
    assert_eq!(runs[1]["parentRunId"], "run_01jdx9root");
    assert_eq!(runs[1]["steps"][0]["replayedFromCassette"], true);

    let stdout = lumen_trace(&["export", &path]);
    assert!(stdout.status.success());
    let from_stdout: Value = serde_json::from_slice(&stdout.stdout).expect("stdout json");
    assert_eq!(from_stdout, bundle);
}

#[test]
fn export_refuses_a_tampered_archive() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = demo_archive(dir.path());
    let conn = Connection::open(&path).expect("open raw");
    conn.execute(
        "UPDATE blobs SET payload = CAST('{\"forged\":true}' AS BLOB) WHERE codec = 'none' AND sha256 = (SELECT MIN(sha256) FROM blobs WHERE codec = 'none')",
        [],
    )
    .expect("tamper");
    drop(conn);
    let out = lumen_trace(&["export", &path]);
    assert_eq!(out.status.code(), Some(1));
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.starts_with("error: blob `"), "{stderr}");
    assert!(out.stdout.is_empty(), "a partial bundle was printed");
}

/// `fixtures/demo-bundle.json` feeds the console and the TypeScript tests; it must hold exactly what this
/// binary exports today (compared as JSON, since `oxfmt` owns its layout). Regenerate it with
/// `lumen-trace demo` + `lumen-trace export`.
#[test]
fn committed_demo_bundle_matches_a_fresh_export() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = demo_archive(dir.path());
    let out = lumen_trace(&["export", &path]);
    assert!(out.status.success());
    let committed: Value =
        serde_json::from_str(include_str!("../../../fixtures/demo-bundle.json")).expect("json");
    let fresh: Value = serde_json::from_slice(&out.stdout).expect("json");
    assert_eq!(fresh, committed);
}

fn fixtures_dir() -> std::path::PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../fixtures")
}

/// Builds the archive behind `fixtures/sample.trace`: the demo runs plus a recorded live run with a
/// chunked 28 KB request, MCP steps, and text and numbers that canonical JSON must carry exactly.
fn build_sample_archive(dest: &Path) {
    use std::fmt::Write as _;

    use lumen_trace_format::{RunMetadata, SpanLink, StepInput, StepKind, TraceArchive};
    use serde_json::json;

    let dir = tempfile::tempdir().expect("tempdir");
    let path = demo_archive(dir.path());
    let mut archive = TraceArchive::open(&path).expect("open");
    archive
        .ensure_run(&RunMetadata {
            run_id: "run_live".to_owned(),
            agent_name: "coding-agent".to_owned(),
            created_at_ms: 1_764_600_000_000,
            parent_run_id: None,
            fork_step_index: None,
        })
        .expect("run");
    let mut system = String::new();
    for i in 0..500 {
        writeln!(
            system,
            "{i:03}: The proxy forwards each read before the tap parses it."
        )
        .expect("write to string");
    }
    let step = |kind, name: &str, target: &str, at: i64, request, response| StepInput {
        step_index: 0,
        kind,
        name: name.to_owned(),
        model_or_server: target.to_owned(),
        started_at_ms: at,
        duration_ms: 40,
        ttft_ms: None,
        input_tokens: 0,
        output_tokens: 0,
        cost_microdollars: 0,
        replayed_from_cassette: false,
        request_json: request,
        response_json: response,
        span: SpanLink::default(),
    };
    let mut completion = step(
        StepKind::LlmCompletion,
        "POST /v1/chat/completions",
        "gpt-5.4",
        1_764_600_000_100,
        json!({"model": "gpt-5.4", "stream": true, "temperature": 0.2, "messages": [
            {"role": "system", "content": system},
            {"role": "user", "content": "Résumé 🦀 — fix the flaky test"},
        ]}),
        json!({"status": 200, "text": "Done.", "events": [
            {"data": {"choices": [{"index": 0, "delta": {"content": "Done."}}]}},
            {"data": {"choices": [], "usage": {"prompt_tokens": 7_012, "completion_tokens": 3}}},
            {"data": "[DONE]"},
        ]}),
    );
    completion.ttft_ms = Some(120);
    completion.duration_ms = 380;
    completion.input_tokens = 7_012;
    completion.output_tokens = 3;
    let steps = [
        step(
            StepKind::McpRequest,
            "initialize",
            "mcp://fixture-fs",
            1_764_600_000_010,
            json!({"method": "initialize", "params": {"protocolVersion": "2025-06-18", "capabilities": {}}}),
            json!({"result": {"serverInfo": {"name": "fixture-fs", "version": "1.0.0"}}}),
        ),
        completion,
        step(
            StepKind::McpToolCall,
            "tools/call:read_file",
            "mcp://fixture-fs",
            1_764_600_000_500,
            json!({"method": "tools/call", "params": {"name": "read_file", "arguments": {"path": "src/東京.rs", "ratio": 0.1, "limit": 1e21}}}),
            json!({"result": {"content": [{"type": "text", "text": "line\u{2028}two\ttab"}], "isError": false}}),
        ),
    ];
    for step in &steps {
        archive.append_next_step("run_live", step).expect("append");
    }
    drop(archive);
    let conn = Connection::open(&path).expect("sqlite");
    conn.execute_batch("VACUUM").expect("vacuum");
    drop(conn);
    std::fs::copy(&path, dest).expect("write fixture");
}

/// `fixtures/sample.trace` is the archive the TypeScript reader (`readTraceArchive`) is tested on, and
/// it must export to `fixtures/sample-bundle.json`, which that test compares against. Rebuild both with
/// `LUMEN_TRACE_UPDATE_FIXTURES=1 cargo test -p lumen-trace --test cli sample`, then `mise run fmt` (the
/// comparison is of parsed JSON, so formatting does not matter to it).
#[test]
fn committed_sample_archive_exports_to_the_committed_bundle() {
    let fixture = fixtures_dir().join("sample.trace");
    let bundle = fixtures_dir().join("sample-bundle.json");
    let dir = tempfile::tempdir().expect("tempdir");
    let copy = dir.path().join("sample.trace");
    if std::env::var_os("LUMEN_TRACE_UPDATE_FIXTURES").is_some() {
        build_sample_archive(&fixture);
        std::fs::copy(&fixture, &copy).expect("copy");
        let out = lumen_trace(
            &["export", copy.to_str().expect("utf-8"), "-o"]
                .into_iter()
                .chain([bundle.to_str().expect("utf-8")])
                .collect::<Vec<_>>(),
        );
        assert!(out.status.success());
    }
    // Work on a copy: opening an archive may create `-wal` and `-shm` files beside it.
    std::fs::copy(&fixture, &copy).expect("copy");
    let path = copy.to_str().expect("utf-8");
    assert!(lumen_trace(&["verify", path]).status.success());
    let out = lumen_trace(&["export", path]);
    assert!(out.status.success());
    let committed: Value =
        serde_json::from_str(&std::fs::read_to_string(&bundle).expect("bundle")).expect("json");
    let fresh: Value = serde_json::from_slice(&out.stdout).expect("json");
    assert_eq!(fresh, committed);

    // The reader must meet every codec, and a database left in WAL mode.
    let conn = Connection::open(&copy).expect("sqlite");
    let codecs = |table: &str| -> Vec<String> {
        conn.prepare(&format!(
            "SELECT DISTINCT codec FROM {table} ORDER BY codec"
        ))
        .expect("prepare")
        .query_map([], |r| r.get(0))
        .expect("query")
        .collect::<Result<_, _>>()
        .expect("rows")
    };
    assert_eq!(codecs("blobs"), ["chunked", "deflate", "none"]);
    assert_eq!(codecs("chunks"), ["deflate"]);
    let header = std::fs::read(&fixture).expect("fixture");
    assert_eq!(
        (header[18], header[19]),
        (2, 2),
        "WAL mode in the file header"
    );
}

#[test]
fn a_fork_is_dated_when_it_is_made() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = demo_archive(dir.path());
    let before = lumen_trace_recorder::now_ms();
    let out = lumen_trace(&[
        "fork",
        &path,
        "--parent-run",
        "run_01jdx9root",
        "--new-run",
        "again",
        "--from-step",
        "1",
    ]);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let out = lumen_trace(&["inspect", &path, "--json"]);
    let runs: Value = serde_json::from_slice(&out.stdout).expect("JSON");
    let fork = runs
        .as_array()
        .expect("runs")
        .iter()
        .find(|run| run["metadata"]["run_id"] == "again")
        .expect("fork");
    let created = fork["metadata"]["created_at_ms"].as_i64().expect("time");
    assert!(
        (before..=lumen_trace_recorder::now_ms()).contains(&created),
        "{created}"
    );
}

/// A mistyped path in CI must fail the job, not verify a new, empty archive.
#[test]
fn commands_that_read_an_archive_refuse_a_missing_one() {
    let dir = tempfile::tempdir().expect("tempdir");
    let missing = dir.path().join("typo.trace");
    let path = missing.display().to_string();
    for args in [
        &["verify", &path][..],
        &["inspect", &path],
        &["export", &path],
        &[
            "fork",
            &path,
            "--parent-run",
            "a",
            "--new-run",
            "b",
            "--from-step",
            "0",
        ],
    ] {
        let out = lumen_trace(args);
        assert_eq!(out.status.code(), Some(1), "{args:?}");
        assert!(
            String::from_utf8_lossy(&out.stderr).contains("no archive at"),
            "{args:?}"
        );
        assert!(!missing.exists(), "{args:?} created an archive");
    }
}

#[test]
fn a_proxy_that_cannot_listen_leaves_no_archive() {
    let dir = tempfile::tempdir().expect("tempdir");
    let archive = dir.path().join("busy.trace");
    let taken = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
    let listen = taken.local_addr().expect("addr").to_string();
    let out = lumen_trace(&[
        "proxy",
        "--archive",
        &archive.display().to_string(),
        "--listen",
        &listen,
    ]);
    assert_eq!(out.status.code(), Some(1));
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains(&listen), "{stderr}");
    assert!(!archive.exists());
}

#[test]
fn serve_refuses_a_missing_archive_and_unknown_routes() {
    let dir = tempfile::tempdir().expect("tempdir");
    let missing = dir.path().join("missing.trace");
    let out = lumen_trace(&["serve", &missing.display().to_string()]);
    assert_eq!(out.status.code(), Some(1));
    assert!(!missing.exists(), "serve must not create an archive");

    let path = demo_archive(dir.path());
    for (args, expected) in [
        (["--api-key-env", "nowhere=X"], "no route named `nowhere`"),
        (["--header", "nowhere=a:b"], "no route named `nowhere`"),
        (["--header", "anthropic=beta"], "NAME:VALUE"),
    ] {
        let out = lumen_trace(&["serve", &path, args[0], args[1]]);
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(!out.status.success());
        assert!(stderr.contains(expected), "{stderr}");
    }
}

#[test]
fn an_exported_bundle_can_be_imported_into_another_archive() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = demo_archive(dir.path());
    let bundle = dir.path().join("bundle.json").display().to_string();
    assert!(
        lumen_trace(&["export", &path, "-o", &bundle])
            .status
            .success()
    );
    let copy = dir.path().join("copy.trace").display().to_string();
    let out = lumen_trace(&["import", &copy, &bundle]);
    assert!(out.status.success(), "{out:?}");
    assert_eq!(
        lumen_trace(&["export", &copy]).stdout,
        std::fs::read(&bundle).expect("bundle")
    );
    let again = lumen_trace(&["import", &copy, &bundle]);
    assert_eq!(again.status.code(), Some(1));
    let stderr = String::from_utf8_lossy(&again.stderr);
    assert!(stderr.contains("already in the archive"), "{stderr}");
}

#[test]
fn replay_needs_a_run_with_calls_to_answer() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = demo_archive(dir.path());
    for (args, reason) in [
        (
            vec!["replay", &path],
            "choose a run with --run-id: run_01jdx9root",
        ),
        (vec!["replay", &path, "--run-id", "x"], "no run `x`"),
        (vec!["replay", "nowhere.trace"], "no archive at"),
    ] {
        let out = lumen_trace(&args);
        assert_eq!(out.status.code(), Some(1));
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(stderr.contains(reason), "{stderr}");
    }
}

#[test]
fn runs_can_be_shown_compared_and_pruned() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = demo_archive(dir.path());
    let text = |args: &[&str]| {
        let out = lumen_trace(args);
        assert!(out.status.success(), "{args:?}: {out:?}");
        String::from_utf8(out.stdout).expect("text")
    };
    let list = text(&["show", &path, "--run-id", "run_01jdx9root"]);
    assert!(
        list.contains("   1  tools/call:query_recent_deploys (mcp://deploy-ledger) 42 ms\n"),
        "{list}"
    );
    let step: Value = serde_json::from_str(&text(&[
        "show",
        &path,
        "--run-id",
        "run_01jdx9root",
        "--step",
        "1",
    ]))
    .expect("JSON");
    assert_eq!(step["response"]["result"]["sha"], "8f29c1a");

    let fork = |new: &str, from: &str| {
        text(&[
            "fork",
            &path,
            "--parent-run",
            "run_01jdx9root",
            "--new-run",
            new,
            "--from-step",
            from,
        ]);
    };
    fork("whole", "3");
    let diff = text(&["diff", &path, "run_01jdx9root", "whole", "--exit-code"]);
    assert_eq!(diff, "3 steps alike, 0 not\n");
    let shorter = lumen_trace(&[
        "diff",
        &path,
        "run_01jdx9root",
        "run_01jdx9fork",
        "--exit-code",
    ]);
    assert_eq!(shorter.status.code(), Some(1));
    assert_eq!(
        String::from_utf8_lossy(&shorter.stdout),
        "- 2 synthesize_remediation (claude-sonnet-4-6)\n2 steps alike, 1 not\n"
    );

    let plan = text(&["prune", &path, "--run-id", "whole"]);
    assert_eq!(plan, "Would delete whole (give --yes to do it)\n");
    assert!(text(&["inspect", &path]).contains("whole"));
    text(&["prune", &path, "--run-id", "whole", "--yes"]);
    assert!(!text(&["inspect", &path]).contains("whole"));
    let refused = lumen_trace(&["prune", &path, "--run-id", "run_01jdx9root", "--yes"]);
    assert_eq!(refused.status.code(), Some(1));
    text(&[
        "prune",
        &path,
        "--older-than-days",
        "30",
        "--with-forks",
        "--yes",
    ]);
    assert_eq!(text(&["inspect", &path]), "");
    text(&["verify", &path]);
}

#[test]
fn redact_writes_a_copy_and_leaves_the_original() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = demo_archive(dir.path());
    let before = std::fs::read(&path).expect("archive");
    let copy = dir.path().join("copy.trace").display().to_string();
    let out = lumen_trace(&["redact", &path, &copy, "--redact", "checkout (p99) spike"]);
    assert!(out.status.success(), "{out:?}");
    let exported = String::from_utf8(lumen_trace(&["export", &copy]).stdout).expect("text");
    assert!(
        exported.contains("checkout [redacted:custom] spike"),
        "{exported}"
    );
    assert!(lumen_trace(&["verify", &copy]).status.success());
    assert_eq!(std::fs::read(&path).expect("archive"), before);
    let again = lumen_trace(&["redact", &path, &copy]);
    assert_eq!(
        again.status.code(),
        Some(1),
        "an existing file is not written over"
    );
}

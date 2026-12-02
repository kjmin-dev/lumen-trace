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
    assert_eq!(bundle["version"], 1);
    let runs = bundle["runs"].as_array().expect("runs");
    assert_eq!(runs.len(), 2);
    assert_eq!(runs[0]["runId"], "run_01jdx9root");
    assert_eq!(runs[0]["steps"][1]["kind"], "mcp_tool_call");
    assert_eq!(runs[0]["steps"][1]["response"]["result"]["sha"], "8f29c1a");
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

//! A scripted stdio MCP server for the live-recording test (`--features test-fixtures`). It answers
//! `tools/call` on worker threads after the requested `delay_ms`, so concurrent calls complete out of
//! order, and sends a `notifications/message` before each result.

use std::io::{self, BufRead, Write};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use serde_json::{Value, json};

fn main() {
    let stdout = Arc::new(Mutex::new(io::stdout()));
    let send = move |message: &Value| {
        let mut out = stdout.lock().expect("stdout lock");
        writeln!(out, "{message}").expect("write");
        out.flush().expect("flush");
    };
    // Servers log to stderr; the relay must leave it attached to the client's and out of stdout.
    eprintln!("fixture-fs: ready");

    let mut workers = Vec::new();
    for line in io::stdin().lock().lines() {
        let line = line.expect("read stdin");
        let message: Value = serde_json::from_str(&line).expect("client sends JSON-RPC");
        let Some(id) = message.get("id").cloned() else {
            continue; // notifications
        };
        let method = message["method"].as_str().unwrap_or_default();
        match method {
            "initialize" => send(&json!({"jsonrpc": "2.0", "id": id, "result": {
                "protocolVersion": "2025-06-18",
                "capabilities": {"tools": {}},
                "serverInfo": {"name": "fixture-fs", "version": "1.0.0"},
            }})),
            "tools/list" => send(&json!({"jsonrpc": "2.0", "id": id, "result": {"tools": [{
                "name": "read_file",
                "description": "Read a file",
                "inputSchema": {"type": "object", "properties": {"path": {"type": "string"}}},
            }]}})),
            "tools/call" => {
                let arguments = message["params"]["arguments"].clone();
                let send = send.clone();
                workers.push(thread::spawn(move || {
                    let delay = arguments["delay_ms"].as_u64().unwrap_or(0);
                    thread::sleep(Duration::from_millis(delay));
                    let path = arguments["path"].as_str().unwrap_or("?").to_owned();
                    send(&json!({"jsonrpc": "2.0", "method": "notifications/message",
                        "params": {"level": "info", "data": format!("reading {path}")}}));
                    send(&json!({"jsonrpc": "2.0", "id": id, "result": {
                        "content": [{"type": "text", "text": format!("contents of {path}")}],
                    }}));
                }));
            }
            _ => send(&json!({"jsonrpc": "2.0", "id": id,
                "error": {"code": -32601, "message": format!("unknown method {method}")}})),
        }
    }
    for worker in workers {
        worker.join().expect("worker");
    }
}

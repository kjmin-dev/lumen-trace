# Lumen Trace architecture and `.trace` format design

## 1. Design verdicts

| Problem / proposal                                                                | Verdict      | Rationale                                                                                                                                     |
| --------------------------------------------------------------------------------- | ------------ | --------------------------------------------------------------------------------------------------------------------------------------------- |
| Require Docker Compose + Postgres + ClickHouse for local agent tracing            | Rejected     | Destroys zero-friction adoption; local debugging needs a single binary and a single file                                                      |
| Store traces as plain newline-delimited JSON (`.jsonl`)                           | Rejected     | Repeated system prompts across 40 agent turns duplicate megabytes of text and require O(N) scans to seek or fork                              |
| Single-file SQLite WAL archive (`.trace`) with content-addressed compressed blobs | Adopted      | Inspectable with standard `sqlite3`, deduplicates repeated prompt prefixes via SHA-256, and commits atomically                                |
| Instrument only via language-specific SDK wrappers                                | Insufficient | Misses external MCP servers (`stdio` / HTTP) and polyglot subprocesses; combine zero-code HTTP/MCP wiretaps with `@lumen-trace/core` fork SDK |
| Silent fallback to live LLM call when pre-fork request changes                    | Rejected     | Masks non-determinism bugs; steps `< forkStepIndex` fail fast with `ReplayDivergenceError` unless explicitly unlocked                         |

## 2. Core principles

1. **Portable single-artifact truth.** Every recorded session is a self-contained `.trace` SQLite file that can be attached to a pull request, checked into test fixtures, or opened offline.
2. **Zero-copy prefix deduplication.** Multi-turn agent loops resend growing conversation histories; content-addressing blobs by SHA-256 with thresholded compression keeps archive growth proportional to unique deltas.
3. **Deterministic prefix replay.** Replaying steps `0..N-1` from cassette performs zero network I/O, incurs zero token cost, and verifies canonical request equivalence at every step boundary.
4. **Composable visualization seams.** `@lumen-trace/core` emits plain typed structures mapped cleanly onto `@lumen-ticks/core` (latency/cost series), `@lumen-timeline/core` (multi-track LLM + MCP + voice swimlanes), and `@xds/ui` design tokens.

## 3. Architecture

```
Agent / host process                         lumen-trace (Rust single binary)
┌───────────────────────────────┐   HTTP    ┌──────────────────────────────────────────┐
│ LLM SDK (OPENAI_BASE_URL=…)   │──────────▶│ proxy: hyper server → reqwest upstream   │──▶ LLM API
│                               │◀── SSE ───│   RecordingBody → SseStreamTap           │
│ MCP client (stdio)            │──stdio───▶│ mcp -- <cmd>: line relay → McpTap        │──▶ MCP server
│                               │◀─────────│                                          │    (child process)
└───────────────────────────────┘           │ Recorder: one writer thread per process  │
                                            │   → TraceArchive (.trace SQLite WAL)     │
                                            └────────────────────┬─────────────────────┘
                                                                 │ .trace (or export bundle)
                                                                 ▼
                                            ┌──────────────────────────────────────────┐
                                            │ Flight Deck console (React 19 + Vite)    │
                                            │ - readTraceArchive over sql.js (WASM)    │
                                            │ - @lumen-ticks/core latency pane         │
                                            │ - fork-point scrubber (ForkSession)      │
                                            └──────────────────────────────────────────┘
```

`lumen-trace-proxy` holds the protocol state machines and does no I/O; `lumen-trace-recorder` owns the sockets, the child process and the writer thread; `lumen-trace-format` owns the archive. `@lumen-trace/core` reads archives and bundles and replays cassettes in TypeScript.

## 4. `.trace` SQLite schema (version 2)

- `meta(key PRIMARY KEY, value)`: records `schema_version = 2`. Opening a version 1 archive upgrades it in place (the version 2 changes are additive); opening an archive with a newer version fails with `UnsupportedSchemaVersion` instead of misreading it.
- `blobs(sha256 PRIMARY KEY, codec, raw_size, payload)`: one row per distinct request or response payload, keyed by the SHA-256 of its uncompressed bytes. `codec` is `none` (raw; payloads under 128 bytes or that do not shrink), `deflate` (zlib), or `chunked`: payloads of 16 KiB or more store the ordered 32-byte SHA-256 digests of their chunks instead of their bytes.
- `chunks(sha256 PRIMARY KEY, codec, raw_size, payload)`: content-defined chunks of large payloads, `none` or `deflate`, each stored once per archive. A Gear rolling hash cuts chunks of 2–16 KiB (about 4 KiB on average) where the content says to, so a system prompt, tool list or conversation prefix that every request repeats lands in identical chunks even when new messages shift it. Boundaries only affect how well payloads deduplicate, never what they decode to.
- `runs(run_id PRIMARY KEY, agent_name, created_at_ms, parent_run_id, fork_step_index)`: captures root runs and forked branches in one lineage DAG.
- `steps(run_id, step_index, kind, name, model_or_server, cassette_key, started_at_ms, duration_ms, ttft_ms, input_tokens, output_tokens, cost_microdollars, replayed_from_cassette, request_hash, response_hash)`: ordered execution steps per run. `kind` is `llm_completion`, `mcp_tool_call`, `mcp_resource_read` or `mcp_request` (any other MCP method, including `initialize`, `prompts/get` and requests the server sends the client). `idx_steps_live_cassette(cassette_key, started_at_ms) WHERE replayed_from_cassette = 0` serves cassette lookups: a replayed step is a copy of a live one, so leaving copies out keeps forks from rewriting the index and returns the newest live recording first.

Several processes may record into one archive at once: `lumen-trace proxy` and each `lumen-trace mcp` open their own connection. Connections wait up to 30 s on a lock (`busy_timeout`), retry the switch to WAL mode (which SQLite does not retry itself), and create or upgrade the schema inside an `IMMEDIATE` transaction. `ensure_run` creates a run only if it does not exist, so recorders given the same run id share it, and `append_next_step` takes the next free `step_index` inside an `IMMEDIATE` transaction, so recorders interleave steps without collisions. Blobs are inserted with `INSERT OR IGNORE`, so two writers storing the same payload agree. Steps are numbered in the order they finish.

### 4.1 Integrity

`get_blob` and `lumen-trace verify` accept a payload only if its codec is known, it decodes to exactly `raw_size` bytes with no bytes left after the deflate stream, and those bytes hash to its key; a chunked payload additionally requires every listed chunk to pass the same checks against its own key. `verify` also checks chunks no blob references and fails on steps whose request or response hash has no stored blob. A test flips every bit of every column of every `blobs` and `chunks` row and requires each flip to be rejected; the only flips that verify are the up-to-7 zero padding bits that end a deflate stream, which inflate ignores and which therefore yield the identical, hash-verified payload.

`readTraceArchive` in `@lumen-trace/core` applies the same checks in TypeScript (inflate through `DecompressionStream('deflate')`, SHA-256 through WebCrypto) and builds the same structure `lumen-trace export` writes. [`fixtures/sample.trace`](../fixtures/sample.trace) holds every codec, a chunked payload and Unicode text; a Rust test checks that it verifies and exports to [`fixtures/sample-bundle.json`](../fixtures/sample-bundle.json), and the TypeScript test reads the archive and compares it with that bundle. The console opens `.trace` files in the browser with SQLite compiled to WebAssembly (sql.js), which cannot use WAL shared memory: it reads a copy whose header is marked rollback-journaled. Steps that a recorder still running has not checkpointed out of the `-wal` file are therefore not shown; close the recorder, or export the archive, first.

### 4.2 Canonical JSON and cassette keys

A cassette key is SHA-256 over `kind:model_or_server:canonical_json(request)` (the TypeScript `ForkSession` uses a synchronous FNV-1a 64-bit fingerprint of the same string). Canonical JSON follows RFC 8785, so both runtimes produce it identically from the same wire bytes:

- object keys sorted by UTF-16 code units (JavaScript's default sort), recursively; arrays keep their order;
- numbers printed as ECMAScript `Number.prototype.toString` prints the IEEE-754 double they parse to (`1.0` → `1`, `1e21` → `1e+21`, integers beyond 2^53 rounded), with exact float parsing on the Rust side;
- strings escaped exactly as `JSON.stringify` escapes them; no whitespace.

[`fixtures/canonical-json.json`](../fixtures/canonical-json.json) holds inputs, canonical text and archive keys that the Rust and TypeScript test suites both assert.

## 5. Wiretap state machines

### 5.1 Incremental SSE tap (`SseStreamTap`)

TCP reads split UTF-8 sequences, lines and events arbitrarily. `SseStreamTap` follows the WHATWG `text/event-stream` parsing rules:

- a line ends at CRLF, LF or a lone CR; a CR that ends one read and an LF that starts the next count as one line break;
- a leading byte-order mark is skipped once; lines starting with `:` are comments;
- `field:value` drops one space after the colon; a line without a colon is a field with an empty value; `data` lines of one event are joined with `\n`, and `event` names the event;
- a blank line dispatches the event; an event the stream ends before dispatching is discarded;
- invalid UTF-8 is replaced with U+FFFD and the first error is reported, rather than the stream being rejected.

Each byte is scanned once, so 1-byte reads stay linear. Every dispatched event is kept (`events`, with its `event` name and `data`), and its data is parsed as JSON to extract:

- token deltas: OpenAI and OpenRouter chat (`choices[0].delta.content`), legacy completions (`choices[0].text`), Anthropic (`text_delta`), OpenAI Responses (`response.output_text.delta`) and Gemini (`candidates[0].content.parts[0].text`); `[DONE]` is kept as an event but has no delta;
- token usage: OpenAI chat (`usage.prompt_tokens`/`completion_tokens`), Responses (`response.usage`), Anthropic (`message.usage` and `usage`, with cache reads and writes counted as input) and Gemini (`usageMetadata`); a later report replaces an earlier value field by field.

`ttft_ms` is stamped on the first non-empty delta, and each delta carries its arrival time. An event is stamped with the arrival time of the read that completes it, so output is identical for every read size: tests check every size from 1 byte to 4 KB and a split at every byte offset, for OpenAI and Anthropic streams with LF, CRLF and CR line endings, and for JSON spread over several `data` lines.

### 5.2 MCP JSON-RPC 2.0 tap (`McpTap`)

MCP is bidirectional: the client sends `tools/call`, `resources/read` and the rest, but the server may also send requests (`sampling/createMessage`, `roots/list`, `elicitation/create`), and either side may answer out of order, batch messages in a JSON array, and interleave notifications. `McpTap` keeps one table of pending requests per direction, keyed by the `id`'s JSON text (so `1` and `"1"` stay distinct, as JSON-RPC requires). A response completes the matching request from the other side, yielding a `CompletedMcpSpan` with method, params, result or error, wall duration, and who initiated it. `notifications/cancelled` drops the request it names. A line that is not JSON is reported as an error; the relay forwards it unchanged all the same.

### 5.3 Live recording (`lumen-trace-recorder`)

**Writer.** `Recorder` opens the archive, ensures the run, and owns the connection on a dedicated thread fed by a channel, so the proxy's async tasks and the relay threads never block on SQLite. On shutdown it drains for up to 10 s and reports how many steps it wrote and how many failed.

**`lumen-trace proxy`.** A hyper HTTP/1.1 server routes `/{name}/…` to an upstream (`openai`, `anthropic`, `openrouter`, `gemini` built in; `--route NAME=URL` adds or replaces one) through reqwest with rustls, HTTP/2 and connection pooling. Hop-by-hop headers and `accept-encoding` are dropped so the upstream answers uncompressed and the recorder can read it; everything else, including the API key, is forwarded and never stored. Redirects are returned to the client, not followed. The response body is a `RecordingBody` that polls the upstream directly: each frame is handed to hyper first and parsed by `SseStreamTap` (event streams) or buffered (anything else, up to 64 MiB) on the next poll, so recording adds no copy or task hop to the forwarding path. A call is recorded when its body is a JSON object; when the client stops reading, the body is dropped, which closes the upstream connection, and the call is still recorded with `client_disconnected`. An upstream that cannot be reached becomes a 502 with a JSON error, and is recorded with `upstream_error`. Request bodies over 64 MiB are refused with 413 before anything is sent upstream. The recorded step is `llm_completion` named `METHOD path` with the model from the body (or the Gemini path), TTFT and token usage from the stream; cost is not computed (`0`). Its response payload is an envelope:

```json
{ "status": 200, "text": "assembled deltas", "events": [{ "event": "…", "data": {} }] }
```

for event streams, or `{ "status": 200, "body": {} }` (`body_text` if the body is not JSON, `body_truncated` past the limit) otherwise, plus `client_disconnected` or `upstream_error` when they apply.

**`lumen-trace mcp -- <cmd>`.** The relay spawns the server, inherits its stderr, and runs one thread per direction that reads a line, hands it to `McpTap`, then forwards it unchanged, so stdout carries only the server's bytes. Steps are named after the server (`--name`, else `serverInfo.name` from `initialize`, else the program name): `tools/call` becomes `mcp_tool_call` named `tools/call:{tool}`, `resources/read` becomes `mcp_resource_read` named `resources/read:{uri}`, and every other request becomes `mcp_request`. The request payload is `{method, params}` without `_meta` (progress tokens change every call and would break cassette keys); the response is `{result}` or `{error}`. The relay exits with the server's exit code and reports requests that never got an answer.

## 6. Measurement gates

`mise run gates` runs every gate in a release build and exits non-zero if one misses its target: [`crates/lumen-trace-gates`](../crates/lumen-trace-gates) for the Rust gates and [`scripts/gate-prefix-replay.mjs`](../scripts/gate-prefix-replay.mjs) for `ForkSession`. Workloads are deterministic and built from a frozen corpus of this repository's own prose and source code (`crates/lumen-trace-gates/corpus/`), so payloads carry real-text entropy and every run sees identical bytes. The coding-agent session resends a 16 KiB system prompt plus tool definitions and the full, growing conversation on every turn, and each MCP `tools/call` returns 1.5–4.5 KB of source code that later requests carry as a `tool_result`; its LLM requests reach 145 KB.

| Gate                        | Workload                                                                                                                                 | Target                             | Measured (Apple M1, 2026-12-03)                  |
| --------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------- | ------------------------------------------------ |
| Proxy pass-through overhead | 1,000 SSE events of 64 B–4 KB (2.1 MB), 500 µs apart, on loopback: direct vs through `lumen-trace proxy` recording a `.trace`, 10 rounds | Added p99 latency <= 0.4 ms        | +0.065 ms (p99 0.148 vs 0.082 ms; p50 +0.057 ms) |
| Cassette prefix replay      | 50-step coding session forked at step 49: `fork_run` on an on-disk `.trace`, 200 forks                                                   | Prefix replay wall time <= 5 ms    | p99 3.2 ms (p50 0.14 ms)                         |
|                             | Same prefix replayed from the archive: canonicalize 49 requests (1.75 MB), derive SHA-256 keys, read responses                           | <= 5 ms                            | p99 3.6 ms (p50 3.4 ms)                          |
|                             | Same prefix through TypeScript `ForkSession` with re-parsed requests                                                                     | <= 5 ms                            | p99 0.71 ms (p50 0.34 ms)                        |
| Archive compression ratio   | 30-turn coding agent session with repeated 16 KB system/tool context, 60 steps, against the same steps as JSONL                          | On-disk `.trace` <= 25% of JSONL   | 15.7% (0.41 MB vs 2.58 MB)                       |
| Integrity verification      | `verify` on 10,088 blobs (6,134 chunks, 266.7 MB decoded) from 113 sessions, 10 warm runs                                                | 100% SHA-256 verified under 250 ms | max 88 ms (p50 84 ms)                            |

Notes on reading these numbers:

- The pass-through gate runs the real proxy in process ([`loopback.rs`](../crates/lumen-trace-gates/src/loopback.rs)): a loopback provider writes each event with its send time in nanoseconds, a raw-TCP client reads the same stream directly and through the proxy, alternating, and every event's latency is its arrival time minus its send time. The provider paces events 500 µs apart, as tokens arrive in practice, so the gate measures the per-event cost of an idle path rather than a queue. The gate also requires that every proxied call was recorded.
- Timing gates are sensitive to other load on the machine: with other processes saturating cores, the archive lookup p99 has been seen above 5 ms in single runs while its median stayed at 3.3 ms.
- Fork p99 is set by SQLite WAL checkpoints, which fsync roughly once every few forks; the median fork commits in 0.14 ms.
- The compression gate is deterministic and is enforced on every CI run by `cargo test` (`compression_gate_holds`). The timing gates target dedicated Apple M-series hardware; CI runs them on a shared macOS arm64 runner and reports the results in the job summary without blocking.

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
Agent / Host Process                      lumen-trace Daemon (Rust single binary)
┌──────────────────────────────┐         ┌──────────────────────────────────────────┐
│ LLM HTTP/SSE client          │────────▶│ SseStreamTap (chunk-safe TTFT + deltas)  │──▶ Upstream LLM API
│ MCP Client (stdio / HTTP)    │────────▶│ McpTap (JSON-RPC 2.0 id correlation)     │──▶ MCP Server
│ @lumen-trace/core ForkSession│◀───────▶│ TraceArchive (.trace SQLite WAL + blobs) │
└──────────────────────────────┘         └────────────────────┬─────────────────────┘
                                                              │
                                                              ▼
                                         ┌──────────────────────────────────────────┐
                                         │ Flight Deck Console (React 19 + Vite)    │
                                         │ - @lumen-ticks/core latency & cost panes │
                                         │ - @lumen-timeline/core swimlane adapter  │
                                         │ - Interactive fork-point scrubber        │
                                         └──────────────────────────────────────────┘
```

## 4. `.trace` SQLite schema (version 2)

- `meta(key PRIMARY KEY, value)`: records `schema_version = 2`. Opening a version 1 archive upgrades it in place (the version 2 changes are additive); opening an archive with a newer version fails with `UnsupportedSchemaVersion` instead of misreading it.
- `blobs(sha256 PRIMARY KEY, codec, raw_size, payload)`: one row per distinct request or response payload, keyed by the SHA-256 of its uncompressed bytes. `codec` is `none` (raw; payloads under 128 bytes or that do not shrink), `deflate` (zlib), or `chunked`: payloads of 16 KiB or more store the ordered 32-byte SHA-256 digests of their chunks instead of their bytes.
- `chunks(sha256 PRIMARY KEY, codec, raw_size, payload)`: content-defined chunks of large payloads, `none` or `deflate`, each stored once per archive. A Gear rolling hash cuts chunks of 2–16 KiB (about 4 KiB on average) where the content says to, so a system prompt, tool list or conversation prefix that every request repeats lands in identical chunks even when new messages shift it. Boundaries only affect how well payloads deduplicate, never what they decode to.
- `runs(run_id PRIMARY KEY, agent_name, created_at_ms, parent_run_id, fork_step_index)`: captures root runs and forked branches in one lineage DAG.
- `steps(run_id, step_index, kind, name, model_or_server, cassette_key, started_at_ms, duration_ms, ttft_ms, input_tokens, output_tokens, cost_microdollars, replayed_from_cassette, request_hash, response_hash)`: ordered execution steps per run. `idx_steps_live_cassette(cassette_key, started_at_ms) WHERE replayed_from_cassette = 0` serves cassette lookups: a replayed step is a copy of a live one, so leaving copies out keeps forks from rewriting the index and returns the newest live recording first.

### 4.1 Integrity

`get_blob` and `lumen-trace verify` accept a payload only if its codec is known, it decodes to exactly `raw_size` bytes with no bytes left after the deflate stream, and those bytes hash to its key; a chunked payload additionally requires every listed chunk to pass the same checks against its own key. `verify` also checks chunks no blob references and fails on steps whose request or response hash has no stored blob. A test flips every bit of every column of every `blobs` and `chunks` row and requires each flip to be rejected; the only flips that verify are the up-to-7 zero padding bits that end a deflate stream, which inflate ignores and which therefore yield the identical, hash-verified payload.

### 4.2 Canonical JSON and cassette keys

A cassette key is SHA-256 over `kind:model_or_server:canonical_json(request)` (the TypeScript `ForkSession` uses a synchronous FNV-1a 64-bit fingerprint of the same string). Canonical JSON follows RFC 8785, so both runtimes produce it identically from the same wire bytes:

- object keys sorted by UTF-16 code units (JavaScript's default sort), recursively; arrays keep their order;
- numbers printed as ECMAScript `Number.prototype.toString` prints the IEEE-754 double they parse to (`1.0` → `1`, `1e21` → `1e+21`, integers beyond 2^53 rounded), with exact float parsing on the Rust side;
- strings escaped exactly as `JSON.stringify` escapes them; no whitespace.

[`fixtures/canonical-json.json`](../fixtures/canonical-json.json) holds inputs, canonical text and archive keys that the Rust and TypeScript test suites both assert.

## 5. Wiretap state machines

### 5.1 Incremental SSE tap (`SseStreamTap`)

TCP reads split UTF-8 sequences and `data:` lines arbitrarily. `SseStreamTap` buffers bytes until `\n` (scanning each byte once, so 1-byte reads stay linear), strips a trailing `\r`, ignores SSE comments and `[DONE]` sentinels, extracts token deltas across OpenAI/OpenRouter (`/choices/0/delta/content`) and Anthropic (`/delta/text`) envelopes, stamps `ttft_ms` on the first non-empty token delta, and preserves per-token timestamps for token-stream scrubbing. A token is stamped with the arrival time of the read that completes its line, so output is byte-identical for every read size; tests check every size from 1 byte to 4 KB and a split at every byte offset of OpenAI and Anthropic streams.

### 5.2 MCP JSON-RPC 2.0 tap (`McpTap`)

MCP servers process concurrent requests (`tools/call`, `resources/read`, `prompts/get`) and may answer out of order while interleaving notifications. `McpTap` indexes outbound client requests by normalized JSON-RPC `id` (string or integer), ignores notifications without `id`, and emits `CompletedMcpSpan` with exact wall duration and error status as responses arrive.

## 6. Measurement gates

`mise run gates` runs every gate in a release build and exits non-zero if one misses its target: [`crates/lumen-trace-gates`](../crates/lumen-trace-gates) for the Rust gates and [`scripts/gate-prefix-replay.mjs`](../scripts/gate-prefix-replay.mjs) for `ForkSession`. Workloads are deterministic and built from a frozen corpus of this repository's own prose and source code (`crates/lumen-trace-gates/corpus/`), so payloads carry real-text entropy and every run sees identical bytes. The coding-agent session resends a 16 KiB system prompt plus tool definitions and the full, growing conversation on every turn, and each MCP `tools/call` returns 1.5–4.5 KB of source code that later requests carry as a `tool_result`; its LLM requests reach 145 KB.

| Gate                        | Workload                                                                                                        | Target                             | Measured (Apple M1, 2026-12-03) |
| --------------------------- | --------------------------------------------------------------------------------------------------------------- | ---------------------------------- | ------------------------------- |
| Proxy pass-through overhead | 1,000 reads of 64 B–4 KB (2.1 MB of OpenAI SSE) through `SseStreamTap::push_chunk`, 50 rounds                   | Added p99 latency <= 0.4 ms        | p99 0.029 ms per read           |
| Cassette prefix replay      | 50-step coding session forked at step 49: `fork_run` on an on-disk `.trace`, 200 forks                          | Prefix replay wall time <= 5 ms    | p99 3.2 ms (p50 0.14 ms)        |
|                             | Same prefix replayed from the archive: canonicalize 49 requests (1.75 MB), derive SHA-256 keys, read responses  | <= 5 ms                            | p99 3.6 ms (p50 3.3 ms)         |
|                             | Same prefix through TypeScript `ForkSession` with re-parsed requests                                            | <= 5 ms                            | p99 0.74 ms (p50 0.34 ms)       |
| Archive compression ratio   | 30-turn coding agent session with repeated 16 KB system/tool context, 60 steps, against the same steps as JSONL | On-disk `.trace` <= 25% of JSONL   | 15.7% (0.41 MB vs 2.58 MB)      |
| Integrity verification      | `verify` on 10,088 blobs (6,134 chunks, 266.7 MB decoded) from 113 sessions, 10 warm runs                       | 100% SHA-256 verified under 250 ms | max 88 ms (p50 85 ms)           |

Notes on reading these numbers:

- The HTTP proxy arrives with milestone 2. Until then the pass-through gate measures the part of the proxy's per-read cost that exists, the SSE tap; the end-to-end loopback measurement replaces it once `lumen-trace proxy` lands.
- Fork p99 is set by SQLite WAL checkpoints, which fsync roughly once every few forks; the median fork commits in 0.14 ms.
- The compression gate is deterministic and is enforced on every CI run by `cargo test` (`compression_gate_holds`). The timing gates target dedicated Apple M-series hardware; CI runs them on a shared macOS arm64 runner and reports the results in the job summary without blocking.

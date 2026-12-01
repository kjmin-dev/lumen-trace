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

## 4. `.trace` SQLite schema (version 1)

- `meta(key PRIMARY KEY, value)`: records `schema_version = 1`.
- `blobs(sha256 PRIMARY KEY, codec, raw_size, payload)`: stores raw (`none`) or zlib-deflated (`deflate`, with `zstd` reserved) JSON payloads. Payloads under 128 bytes skip compression when raw bytes are smaller. Every `get_blob` recomputes SHA-256 and raises `IntegrityMismatch` on bit rot.
- `runs(run_id PRIMARY KEY, agent_name, created_at_ms, parent_run_id, fork_step_index)`: captures root runs and forked branches in one lineage DAG.
- `steps(run_id, step_index, kind, name, model_or_server, cassette_key, started_at_ms, duration_ms, ttft_ms, input_tokens, output_tokens, cost_microdollars, replayed_from_cassette, request_hash, response_hash)`: ordered execution steps per run, indexed on `(cassette_key)` for O(log N) cassette lookups.

## 5. Wiretap state machines

### 5.1 Incremental SSE tap (`SseStreamTap`)

TCP reads split UTF-8 sequences and `data:` lines arbitrarily. `SseStreamTap` buffers until `\n`, strips `\r\n`, ignores SSE comments and `[DONE]` sentinels, extracts token deltas across OpenAI/OpenRouter (`/choices/0/delta/content`) and Anthropic (`/delta/text`) envelopes, stamps `ttft_ms` on the first non-empty token delta, and preserves per-token timestamps for token-stream scrubbing.

### 5.2 MCP JSON-RPC 2.0 tap (`McpTap`)

MCP servers process concurrent requests (`tools/call`, `resources/read`, `prompts/get`) and may answer out of order while interleaving notifications. `McpTap` indexes outbound client requests by normalized JSON-RPC `id` (string or integer), ignores notifications without `id`, and emits `CompletedMcpSpan` with exact wall duration and error status as responses arrive.

## 6. Measurement gates

| Gate                        | Workload                                                             | Target                                                   |
| --------------------------- | -------------------------------------------------------------------- | -------------------------------------------------------- |
| Proxy pass-through overhead | 1,000 streamed SSE chunks (64 B–4 KB) on localhost                   | Added p99 latency <= 0.4 ms                              |
| Cassette prefix replay      | 50-step recorded run forked at step 49                               | Prefix replay wall time <= 5 ms                          |
| Archive compression ratio   | 30-turn coding agent session with repeated 16 KB system/tool context | On-disk `.trace` size <= 25% of raw JSONL                |
| Integrity verification      | `lumen-trace verify` on 10,000 stored blobs                          | 100% SHA-256 verification under 250 ms on Apple M-series |

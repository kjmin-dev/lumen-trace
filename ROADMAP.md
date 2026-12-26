# Roadmap

This roadmap tracks `lumen-trace` from its foundational `.trace` archive and cassette fork kernel to full HTTP/MCP proxy automation and multi-track timeline inspection. Architectural invariants live in [docs/design.md](docs/design.md).

## Milestones

| Milestone                              | Deliverable                                                                                                                                                                                      | Exit criteria                                                                                                                                                                           |
| -------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| 1. Archive & cassette kernel           | `.trace` SQLite WAL schema, SHA-256 deduplicated compressed blobs, canonical cassette hashing, SSE/MCP wiretap state machines, `@lumen-trace/core` `ForkSession`, and Flight Deck console shell. | Round-trip `.trace` creation, fork lineage, `lumen-trace verify`, SSE split-chunk parsing, MCP out-of-order correlation, and TypeScript divergence tests pass in CI (`mise run check`). |
| 2. Live HTTP/SSE & MCP stdio proxy     | `lumen-trace proxy` listening on local HTTP for OpenAI/Anthropic/OpenRouter/Gemini pass-through and `lumen-trace mcp -- <cmd>` wrapping stdio MCP servers.                                       | Record a live multi-turn agent + MCP tool session with zero application code changes beyond `OPENAI_BASE_URL` / MCP command wrapping.                                                   |
| 3. OTLP span receiver & Python SDK     | `/v1/traces` OTLP/HTTP JSON ingestor mapping GenAI semantic conventions into `.trace` steps, plus Python cassette helper.                                                                        | Ingest OpenTelemetry GenAI spans alongside proxied MCP calls under one unified `run_id`.                                                                                                |
| 4. Interactive fork runner & diffing   | Live prompt/tool-schema editor inside Flight Deck triggering forked runs against local `lumen-trace` daemon with side-by-side response diffing.                                                  | Edit step `N`'s system prompt in the browser, replay `0..N-1` from cassette, execute `N` live, and compare token cost and tool arguments.                                               |
| 5. Multi-track timeline & voice tracks | `@lumen-timeline/core` integration rendering parallel subagent swimlanes, token cadence ticks, and realtime voice-agent audio waveforms.                                                         | Scrub a 30-minute voice + tool agent `.trace` at 60 fps with synchronized audio and MCP call markers.                                                                                   |
| 6. CI regression suite runner          | `lumen-trace eval` running golden `.trace` cassettes in CI with configurable assertion gates on tool selection, cost budgets, and schema conformance.                                            | Fail CI deterministically when an agent prompt change violates golden tool invariants or exceeds token budget.                                                                          |

## Milestone 1 status

Exit criteria met: every item below is exercised by `mise run check` in CI, and the measurement gates in [docs/design.md](docs/design.md#6-measurement-gates) pass on Apple M1 (`mise run gates`). The Flight Deck console opens `.trace` archives directly, verifying every payload in the browser, as well as bundles written by `lumen-trace export`.

## Milestone 2 status

Exit criteria met. `crates/lumen-trace-cli/tests/live_recording.rs` runs in CI (`mise run check`) and records one agent session the way a user would, through the real binaries and with no code in the agent beyond its base URLs and MCP command:

- `lumen-trace mcp --run-id run-e2e -- lumen-trace-fixture-mcp` wraps a scripted MCP server; `lumen-trace proxy --run-id run-e2e` serves OpenAI and Anthropic routes in front of a local provider.
- The agent initializes the MCP server, lists tools, streams an OpenAI completion, calls two tools (one answering out of order, with a notification in between), makes a JSON completion and an Anthropic streamed completion, and calls a route whose upstream is down.
- The archive holds one run of 8 steps in order with streamed text, TTFT and token usage; the API key the agent sent reaches the provider but appears nowhere in the archive; `lumen-trace verify` passes; the proxy stops cleanly on SIGTERM.

The limits noted when milestone 2 closed have since been lifted:

- Calls are priced from a table of provider list prices (`prices.json`, overridable with `--prices`); OpenRouter's reported cost is used as is.
- A recorder that stops renumbers its run by start time, so steps appear in the order the agent made the calls.
- `lumen-trace proxy --mcp-route NAME=URL` records Streamable HTTP MCP servers, session by session.
- `lumen-trace mcp` forwards SIGTERM, SIGINT and SIGHUP to the server after closing its stdin, kills it after a 5 s grace period, and records requests left unanswered.
- An archive opened while it is being recorded shows every step committed up to 250 ms before: the recorder checkpoints the write-ahead log whenever it goes idle.
- The real OpenAI, Anthropic, Google Gen AI and MCP SDKs are recorded end to end in CI (`mise run check:e2e`, below).

The proxy still serves HTTP/1.1 to clients (it speaks HTTP/2 upstream).

## Milestone 3 status

Exit criteria met. [`e2e/test/sdks.e2e.test.ts`](e2e/test/sdks.e2e.test.ts) runs in CI (`mise run check:e2e`) with the official SDKs against a local fake provider, in one agent session under one `run_id`:

- `openai`, `@anthropic-ai/sdk` and `@google/genai` stream completions through `lumen-trace proxy`, plus a JSON completion, an embedding and an OpenRouter call that reports its own cost.
- `@modelcontextprotocol/sdk` talks to a Streamable HTTP server through `--mcp-route` and to a stdio server through `lumen-trace mcp`.
- OpenTelemetry's JSON and protobuf OTLP exporters send GenAI and MCP spans to the proxy's `/v1/traces`: spans for calls the proxy or the relay already recorded, a client and server span for the same MCP request, and spans for calls only the agent saw (a local tool, an embedding and a completion made elsewhere).
- The archive holds one run of 13 steps in start order: every call exactly once (the four spans for calls already recorded add nothing), costs at list price, MCP requests in the shape a replay needs, and no API key or MCP session id.

The `lumen_trace` Python package ([`python/`](python)) reads `.trace` archives with every payload verified, computes canonical JSON and both cassette keys exactly as Rust and TypeScript do (asserted against the shared golden file), and replays recordings with `ForkSession` and an order-independent `Cassette`; it uses only the standard library and runs in CI (`mise run check:py`).

Known limits: GenAI content that instrumentation emits as OTLP log events rather than span attributes or span events is not recorded (`/v1/logs` is accepted and ignored); deduplicating a span against the proxy's record of the same call matches on kind, target, timing within 1 s and token counts, so two identical calls to one model that start and end within the same second may be recorded once; prices are list prices and leave out batch discounts and provider-specific surcharges beyond those in the table.

## Milestone 4 status

Exit criteria met. [`e2e/test/fork.e2e.test.ts`](e2e/test/fork.e2e.test.ts) runs in CI (`mise run check:e2e`) with the built `lumen-trace` binary, the real console rendered in happy-dom, and a local fake provider:

- `lumen-trace proxy` records a two-step session; `lumen-trace serve` opens it, and the console connects through the link the daemon prints.
- Step 1's system prompt is edited in the console and the fork run: the provider receives exactly one more request, with the edit and the daemon's own API key, while step 0 replays from the cassette.
- The console shows the recorded and the forked step side by side: cost at list price, tokens, latency, the edit itself, and the tool call whose arguments changed.
- The archive holds the fork with its lineage, and none of the agent's key, the daemon's key or the access token.

The editor covers system prompts wherever each API puts them, tool definitions, and the whole request as JSON. [docs/design.md](docs/design.md#56-live-forks-lumen-trace-serve) describes the daemon and its security model.

Known limits: a fork runs one step live and stops, since the steps after it depend on the agent's code (continue with `ForkSession`); only model calls recorded by `lumen-trace proxy` can be run, not MCP or tool steps or calls known only from spans; the console shows the answer once it is complete rather than token by token; request headers are not recorded, so beta headers must be passed to `serve` again; forking a run that is still being recorded keeps its steps in completion order, because forks refer to them by index. The console itself is still served by `pnpm dev:console`.

## Engine acceptance targets

| Area                          | Fixture                                                                                                                 | Target                                                                                                          | Current status                                                                                                                                                                         |
| ----------------------------- | ----------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Blob integrity                | Every single-bit flip in every column of every `blobs` and `chunks` row; on-disk tamper                                 | `verify` rejects every change to a payload's decoded bytes, codec, size, key, chunk manifest, or trailing bytes | Met in CI (`lumen-trace-format` bit-flip test, CLI exit-code tests). Flips of deflate padding bits decode to the identical, hash-verified payload and are asserted to be the only ones |
| Chunk resilience              | OpenAI and Anthropic SSE streams (LF, CRLF and CR; JSON over several `data` lines) split mid-key and mid-UTF-8 boundary | Identical events, `assembled_text` and `ttft_ms` across 1-byte to 4-KB chunk sizes                              | Met in CI (`lumen-trace-proxy`: every size 1–4096 B, and a split at every byte offset)                                                                                                 |
| Proxy transparency            | Streamed and JSON responses, client hang-up mid-stream, oversized and unrouted requests, unreachable upstream           | Bytes pass unchanged; every call recorded; hang-ups stop the upstream; credentials never stored                 | Met in CI (`lumen-trace-recorder` proxy tests, `live_recording.rs`)                                                                                                                    |
| Concurrent recorders          | Three writers on separate connections appending to one run; proxy and MCP relay sharing a run                           | Contiguous step indices, no lost or duplicate steps, archive verifies                                           | Met in CI (`lumen-trace-format` concurrency test, `live_recording.rs`)                                                                                                                 |
| Archive reading in TypeScript | `fixtures/sample.trace` (every codec, chunked payload, Unicode) and tampered copies of it                               | `readTraceArchive` equals `lumen-trace export` byte for byte; every tamper rejected                             | Met in CI (`packages/core/test/archive.test.ts`, `cli.rs` fixture test)                                                                                                                |
| Cassette determinism          | Reordered JSON object keys in pre-fork requests                                                                         | Zero false divergences on key permutation; immediate `ReplayDivergenceError` on value mutation                  | Met in CI (`packages/core/test/cassette.test.ts`, `bundle.test.ts`), including runs exported from `.trace` archives                                                                    |
| Cross-runtime canonical       | Shared golden file of numbers, key orders and escapes (`fixtures/canonical-json.json`)                                  | Rust, TypeScript and Python produce identical canonical JSON and archive SHA-256 keys from the same wire bytes  | Met in CI (all three test suites assert the same file)                                                                                                                                 |
| Live forks                    | Edited, failing, cut-off, cancelled and stale forks; requests without the token; hostile API paths in an archive        | One provider call per fork; whole fork or nothing written; keys only to their route's upstream, never stored    | Met in CI (`lumen-trace-recorder` daemon tests, `e2e/test/fork.e2e.test.ts`)                                                                                                           |
| Span and proxy deduplication  | One agent session seen by the proxy, the MCP relay and OTLP exporters (JSON and protobuf) at once                       | Every call recorded once in one run; retried exports and client/server span pairs add nothing                   | Met in CI (`lumen-trace-recorder` proxy tests, `e2e/test/sdks.e2e.test.ts`)                                                                                                            |

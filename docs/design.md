# Lumen Trace architecture and `.trace` format design

## 1. Design verdicts

| Problem / proposal                                                                | Verdict      | Rationale                                                                                                                                     |
| --------------------------------------------------------------------------------- | ------------ | --------------------------------------------------------------------------------------------------------------------------------------------- |
| Require Docker Compose + Postgres + ClickHouse for local agent tracing            | Rejected     | Destroys zero-friction adoption; local debugging needs a single binary and a single file                                                      |
| Store traces as plain newline-delimited JSON (`.jsonl`)                           | Rejected     | Repeated system prompts across 40 agent turns duplicate megabytes of text and require O(N) scans to seek or fork                              |
| Single-file SQLite WAL archive (`.trace`) with content-addressed compressed blobs | Adopted      | Inspectable with standard `sqlite3`, deduplicates repeated prompt prefixes via SHA-256, and commits atomically                                |
| Instrument only via language-specific SDK wrappers                                | Insufficient | Misses external MCP servers (`stdio` / HTTP) and polyglot subprocesses; combine zero-code HTTP/MCP wiretaps with `@lumen-trace/core` fork SDK |
| Call providers for a live fork from the browser                                   | Rejected     | The page would need the user's API keys; `lumen-trace serve` keeps them in its own process and writes the fork into the archive itself        |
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
│ MCP client (Streamable HTTP)  │──────────▶│   --mcp-route: per-session McpTap        │──▶ MCP server (HTTP)
│ OpenTelemetry exporter        │──OTLP────▶│   /v1/traces: GenAI spans → steps        │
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
                                            │ - fork-point scrubber                    │
                                            │ - fork editor and step comparison        │
                                            └────────────────────┬─────────────────────┘
                                                                 │ /api/ (bearer token)
                                                                 ▼
                                            ┌──────────────────────────────────────────┐
                                            │ lumen-trace serve: one archive           │──▶ LLM API
                                            │   fork = cassette 0..N + live step N     │    (step N only)
                                            └──────────────────────────────────────────┘
```

`lumen-trace-proxy` holds the protocol state machines and does no I/O; `lumen-trace-recorder` owns the sockets, the child process, the OTLP decoder, the price table, the writer thread and the fork daemon; `lumen-trace-format` owns the archive. `@lumen-trace/core` reads archives and bundles and replays cassettes in TypeScript, and the `lumen_trace` Python package ([`python/`](../python)) does the same in Python.

## 4. `.trace` SQLite schema (version 4)

- `meta(key PRIMARY KEY, value)`: records `schema_version = 4`. Opening an older archive upgrades it in place (every change so far is additive); opening an archive with a newer version fails with `UnsupportedSchemaVersion` instead of misreading it.
- `blobs(sha256 PRIMARY KEY, codec, raw_size, payload)`: one row per distinct request or response payload, keyed by the SHA-256 of its uncompressed bytes. `codec` is `none` (raw; payloads under 128 bytes or that do not shrink), `deflate` (zlib), or `chunked`: payloads of 16 KiB or more store the ordered 32-byte SHA-256 digests of their chunks (their manifest) instead of their bytes. A manifest of 64 digests or more is `grouped`: it is itself cut into groups where its content says to, the groups are stored as `none` chunks, and the blob lists the groups' digests. Without groups, every request of a long session would store a manifest as long as its whole history, and manifests alone would grow with the square of the session's length.
- `chunks(sha256 PRIMARY KEY, codec, raw_size, payload)`: content-defined chunks of large payloads, `none` or `deflate`, each stored once per archive. A Gear rolling hash cuts chunks of 2–16 KiB (about 4 KiB on average) where the content says to, so a system prompt, tool list or conversation prefix that every request repeats lands in identical chunks even when new messages shift it. Boundaries only affect how well payloads deduplicate, never what they decode to.
- `runs(run_id PRIMARY KEY, agent_name, created_at_ms, parent_run_id, fork_step_index)`: captures root runs and forked branches in one lineage DAG.
- `steps(run_id, step_index, kind, name, model_or_server, cassette_key, started_at_ms, duration_ms, ttft_ms, input_tokens, output_tokens, cost_microdollars, replayed_from_cassette, request_hash, response_hash, outcome, span_id, parent_span_id)`: ordered execution steps per run. `kind` is `llm_completion`, `embedding`, `mcp_tool_call`, `mcp_resource_read`, `mcp_request` (any other MCP method, including `initialize`, `prompts/get` and requests the server sends the client) `tool_call` (a tool the agent ran itself, known from its spans) or `subagent_spawn` (an agent's turn, which encloses the calls made under it and is none itself). `outcome` is `ok`, `error` (an HTTP or provider error, a JSON-RPC error, a tool result marked `isError`, an unreachable upstream), `cancelled`, or `incomplete` (nobody saw the whole answer), read from the response when the step is written. `span_id` is the agent's span that reports the step and `parent_span_id` the one it was made under; both are null when no trace context is known, and all three in steps recorded before version 4. `idx_steps_live_cassette(cassette_key, started_at_ms) WHERE replayed_from_cassette = 0` serves cassette lookups: a replayed step is a copy of a live one, so leaving copies out keeps forks from rewriting the index and returns the newest live recording first. `idx_steps_live_start(run_id, kind, started_at_ms)`, also over live steps only, is what a span is matched against recorded calls with, so its cost does not grow with the run.

Several processes may record into one archive at once: `lumen-trace proxy` and each `lumen-trace mcp` open their own connection. Connections wait up to 30 s on a lock (`busy_timeout`), retry the switch to WAL mode (which SQLite does not retry itself), and create or upgrade the schema inside an `IMMEDIATE` transaction. `ensure_run` creates a run only if it does not exist, so recorders given the same run id share it, and `append_next_step` takes the next free `step_index` inside an `IMMEDIATE` transaction, so recorders interleave steps without collisions. Blobs are inserted with `INSERT OR IGNORE`, so two writers storing the same payload agree. While recording, steps are numbered in the order they finish; when a recorder stops, `order_steps_by_start` renumbers the run by start time (ties keep their order), so the archive lists calls in the order the agent made them, which is the order a cassette replays them in. A run that has been forked keeps its numbering, since forks refer to it by step index.

`append_next_step_unless_recorded` appends a step only if the run holds no step of the same kind, started within a given window, that a caller-supplied rule says is the same call; the check and the insert share one `IMMEDIATE` transaction, so two processes that saw one call from different vantage points (the proxy and a span exporter) keep exactly one record of it. The rule is given each step's `StepId` (its row), not only its index: a recorder that stops renumbers a run others may still be appending to.

Commands that read an archive (`inspect`, `verify`, `export`) open it without creating or changing it: a missing file or one that is not an archive is an error, an archive of an older version is upgraded in a copy in memory, and one in a directory that cannot be written to is read as it is. `fork` and `serve` refuse a missing archive too, and a fork cannot start past the end of its parent.

### 4.1 Integrity

`get_blob` and `lumen-trace verify` accept a payload only if its codec is known, it decodes to exactly `raw_size` bytes with no bytes left after the deflate stream, and those bytes hash to its key; a chunked payload additionally requires every listed chunk to pass the same checks against its own key. `verify` also checks chunks no blob references, fails on steps whose request or response hash has no stored blob, recomputes every step's cassette key from its kind, target and stored request, and checks that runs are whole: steps numbered from 0 without gaps, and forks with a parent. A step's name, times, token counts and cost are stored without a digest, so `verify` cannot tell when one of those was changed. A test flips every bit of every column of every `blobs` and `chunks` row and requires each flip to be rejected; the only flips that verify are the up-to-7 zero padding bits that end a deflate stream, which inflate ignores and which therefore yield the identical, hash-verified payload.

Hashing every request of a session from its first byte, twice (its digest and its cassette key), would cost the square of the session's length, since each request repeats the conversation so far. `verify` instead takes payloads whose manifests begin alike one after another and continues SHA-256 from where they part ([`prefix.rs`](../crates/lumen-trace-format/src/prefix.rs)). It derives the canonical text of a request by moving spans of the stored text instead of parsing it ([`spans.rs`](../crates/lumen-trace-format/src/spans.rs)). Both only ever accept: a payload or key they do not find right is verified again the plain way, which decides and says what is wrong.

`readTraceArchive` in `@lumen-trace/core` applies the same checks in TypeScript (inflate through `DecompressionStream('deflate')`, SHA-256 through WebCrypto) and builds the same structure `lumen-trace export` writes. [`fixtures/sample.trace`](../fixtures/sample.trace) holds every codec, a chunked payload and Unicode text; a Rust test checks that it verifies and exports to [`fixtures/sample-bundle.json`](../fixtures/sample-bundle.json), and the TypeScript test reads the archive and compares it with that bundle. The console opens `.trace` files in the browser with SQLite compiled to WebAssembly (sql.js), which cannot use WAL shared memory: it reads a copy whose header is marked rollback-journaled, so it sees only what has been checkpointed out of the `-wal` file. A recorder checkpoints (`PASSIVE`, never waiting on readers) once it has been idle for 250 ms after writing, so an archive opened while recording holds every step committed up to that moment; when it stops it checkpoints and truncates the log.

### 4.2 Export bundles

`lumen-trace export` writes `{format: "lumen-trace.bundle", version: 2, runs, payloads}`: steps name their payloads by digest (`requestHash`, `responseHash`), and `payloads` holds each payload once. A fork copies its parent's steps, so writing payloads in the steps, as version 1 did, made a bundle grow with the number of forks times the length of the history. The TypeScript and Python readers accept both versions. They check that every digest a step names is present, but not that a payload hashes to it, since a bundle is JSON that a formatter may have rewritten; the archive is the verified form.

### 4.3 Canonical JSON and cassette keys

A cassette key is SHA-256 over `kind:model_or_server:canonical_json(request)` (the TypeScript `ForkSession` uses a synchronous FNV-1a 64-bit fingerprint of the same string). Canonical JSON follows RFC 8785, so both runtimes produce it identically from the same wire bytes:

- object keys sorted by UTF-16 code units (JavaScript's default sort), recursively; arrays keep their order;
- numbers printed as ECMAScript `Number.prototype.toString` prints the IEEE-754 double they parse to (`1.0` → `1`, `1e21` → `1e+21`, integers beyond 2^53 rounded), with exact float parsing on the Rust side;
- strings escaped exactly as `JSON.stringify` escapes them; no whitespace.

[`fixtures/canonical-json.json`](../fixtures/canonical-json.json) holds inputs, canonical text and archive keys that the Rust, TypeScript and Python test suites all assert.

Rust keeps object keys in the order they were parsed in and sorts only for the key, so a payload is stored, exported and, in a live fork, sent again with the key order the agent used. Providers render tool schemas into the prompt in that order and key their prompt caches on it. (Archives recorded before this kept keys sorted.)

The Rust key never materializes the canonical text: it is written straight into the hash in 64 KiB blocks. Request strings are long prose and code with an escape every few dozen bytes, so the string writer scans eight bytes at a time for `"`, `\\` and control characters (a SWAR test whose lowest flagged byte is exact), copies each clean run whole and escapes into the block directly. On the 49-request prefix gate below this cuts the time spent on keys by about 40% (2.9 to 1.7 ms); SHA-256 itself is now the larger part.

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

`ttft_ms` is stamped on the first event that carries anything the model generated: text, reasoning, a refusal, or a tool call (Anthropic's and Responses' event that opens one, before its arguments), since many agent turns hold no text at all. The assembled text is the answer only: Gemini's thought parts are left out, and all parts of one event are joined. Each text delta carries its arrival time. An event is stamped with the arrival time of the read that completes it, so output is identical for every read size: tests check every size from 1 byte to 4 KB and a split at every byte offset, for OpenAI and Anthropic streams with LF, CRLF and CR line endings, and for JSON spread over several `data` lines.

### 5.2 MCP JSON-RPC 2.0 tap (`McpTap`)

MCP is bidirectional: the client sends `tools/call`, `resources/read` and the rest, but the server may also send requests (`sampling/createMessage`, `roots/list`, `elicitation/create`), and either side may answer out of order, batch messages in a JSON array, and interleave notifications. `McpTap` keeps one table of pending requests per direction, keyed by the `id`'s JSON text (so `1` and `"1"` stay distinct, as JSON-RPC requires). A response completes the matching request from the other side, yielding a `CompletedMcpSpan` with method, params, result or error, wall duration, and who initiated it. `notifications/cancelled` completes the request it names as cancelled, and a late answer to it is ignored. A line that is not JSON is reported as an error; the relay forwards it unchanged all the same.

### 5.3 Live recording (`lumen-trace-recorder`)

**Writer.** `Recorder` opens the archive, ensures the run, and owns the connection on a dedicated thread fed by a channel, so the proxy's async tasks and the relay threads never block on SQLite. Turning a finished call into a step (parsing its request and answer, pricing it) runs on that thread too: the tasks that forward other calls only pass it the bytes. A job is either a plain step or a step with a same-call rule and a delay: the writer holds it in a queue ordered by deadline and, when it comes due, appends it with `append_next_step_unless_recorded`, so a record of the same call that another vantage point makes in the meantime (in this process or another) wins. Steps a same-call job wrote are never matched by later same-call jobs, so two spans cannot cancel each other out. A write the archive cannot take for now (a full disk, or a lock held past the 30 s SQLite waits) is tried again after 1, 2, 4… seconds, six times. The writer checkpoints after 250 ms idle (section 4.1). On shutdown it writes delayed jobs at once, drains for up to 10 s, renumbers the run by start time, checkpoints and truncates the log, and reports how many steps it wrote, failed, skipped as duplicates, and whether it reordered the run.

**`lumen-trace proxy`.** A hyper HTTP/1.1 server routes `/{name}/…` to an upstream (`openai`, `anthropic`, `openrouter`, `gemini` built in; `--route NAME=URL` adds or replaces one) through reqwest with rustls, HTTP/2 and connection pooling. Hop-by-hop headers and `accept-encoding` are dropped so the upstream answers uncompressed and the recorder can read it; everything else, including the API key, is forwarded and never stored. Redirects are returned to the client, not followed. The response body is a `RecordingBody` that polls the upstream directly: each frame is handed to hyper first and given to an observer on the next poll (an `SseStreamTap` for event streams, a buffer for anything else, up to 64 MiB), so recording adds no copy or task hop to the forwarding path. A call is recorded when its body is a JSON object, also when it is sent with `Content-Encoding` `gzip`, `deflate` or `zstd` (the upstream gets it as sent); a body in another encoding is forwarded, and the user told that the call is not in the archive. When the client stops reading, or gives up before the response begins (an SDK's timeout), the upstream connection is closed and the call is still recorded with `client_disconnected`, without a `status` in the second case. An upstream that cannot be reached becomes a 502 with a JSON error, and is recorded with `upstream_error`, which names the route but never the URL. Request bodies over 64 MiB are refused with 413 before anything is sent upstream. The recorded step is named `METHOD path`, with the model from the body (or the Gemini path), TTFT and token usage from the stream, and the cost from the price table (section 5.4); it is an `embedding` for `/embeddings`, `:embedContent` and `:batchEmbedContents`, and an `llm_completion` otherwise. Its response payload is an envelope:

```json
{
  "status": 200,
  "route": "openai",
  "text": "assembled deltas",
  "events": [{ "event": "…", "data": {}, "ms": 412 }]
}
```

for event streams (`ms` is when the read that completed the event arrived, since the call started), or `{ "status": 200, "route": "openai", "body": {} }` (`body_text` if the body is not JSON, `body_truncated` past the limit) otherwise, plus `client_disconnected`, `upstream_error` or `proxy_stopped` when they apply. The first interrupt (SIGINT or SIGTERM) stops accepting, ends the streams MCP clients only listen on, and gives calls in flight 30 s to finish; a second one cuts them off, and they are recorded with `proxy_stopped`.

**Live APIs over WebSocket.** An `Upgrade: websocket` request on a model route opens the same WebSocket upstream, over HTTP/1.1, and the two connections are relayed byte for byte ([`live.rs`](../crates/lumen-trace-recorder/src/live.rs)); as with streams, bytes are passed on before they are looked at. Only the offer of extensions is dropped, so that messages are not compressed. A session has no end to wait for and holds many answers, so each answer is a step: what the client sent since the last one is its request (`{model, events}`), and the server's events until the one that ends the answer are its response, in the envelope streams have (`status` 101). The step is named `WS path`. The OpenAI Realtime API, the Responses API over WebSocket and Gemini Live are understood. Text is the written answer or the transcript of the spoken one. Sound and pictures are replaced by their size, and a run of `input_audio_buffer.append` events by one with their count. An answer the client talks over is `cancelled`; one the connection cuts off is recorded with `client_disconnected`, `upstream_error` or `proxy_stopped`. When the proxy stops, sessions without an answer under way end at once. Live steps cannot be replayed or forked, and audio tokens are priced only if the price table has the model.

**Streamable HTTP MCP (`--mcp-route NAME=URL`).** Requests to `/NAME` go to the server's MCP endpoint with the same forwarding rules, and each JSON-RPC message is observed by an `McpTap` per MCP session, keyed by route and `Mcp-Session-Id`; the header is forwarded but never stored. A POST without a session id (normally `initialize`) gets a session of its own, registered under the id the server's response assigns. Responses that are event streams are observed event by event as they pass; JSON responses when complete. A successful DELETE, or a 404 for the session, ends it, as does stopping the proxy; requests still unanswered then are recorded as unanswered (below). A POST that ends without answering its requests (the server is down, answers with an HTTP error or in something other than JSON-RPC, or the client hangs up) records them at once as `{"unanswered": true}` with the `status`, `body_text`, `upstream_error` or `client_disconnected` that says why; only when its answer was an event stream may another stream of the session still bring them, so those wait. Steps are named `mcp://NAME` and have the same shape as the stdio relay's.

**`lumen-trace mcp -- <cmd>`.** The relay spawns the server, inherits its stderr, and runs one thread per direction that reads a line, hands it to `McpTap`, then forwards it unchanged, so stdout carries only the server's bytes. Steps are named after the server (`--name`, else `serverInfo.name` from `initialize`, else the program name): `tools/call` becomes `mcp_tool_call` named `tools/call:{tool}`, `resources/read` becomes `mcp_resource_read` named `resources/read:{uri}`, and every other request becomes `mcp_request`. The request payload is `{method, params}` without `_meta` (progress tokens change every call and would break cassette keys); the response is `{result}` or `{error}`. The relay stands in for the server during shutdown too: when the client closes the relay's stdin, the server's stdin is closed; SIGTERM, SIGINT or SIGHUP sent to the relay closes the server's stdin and is forwarded to it, and a server still running 5 s later, or when a second signal arrives, is killed. A request the client cancelled is recorded with the response `{"cancelled": true, "reason": …}`. Requests that never got an answer are recorded with the response `{"unanswered": true}`, and the relay exits with the server's exit code (128 + signal when a signal ended it).

**Credentials in payloads.** Prompts and tool results carry whatever the agent read. Before a step is stored, on the writer thread, a `Redactor` ([`redact.rs`](../crates/lumen-trace-format/src/redact.rs)) replaces the keys and tokens of well-known services by `[redacted:KIND]` in its name, request and response, and the user is told of each kind once. Only formats that ordinary text does not take are on by default; `--redact REGEX` and `--redact-field NAME` add others, and `--no-redact` turns it off. A secret that a model streamed in pieces is found by joining the strings that stand in the same place of successive events. What is forwarded never changes. Digests and cassette keys are those of the redacted payload, so `replay` redacts a call the same way before it looks it up; `ForkSession`, which compares requests as they are, reports a step whose request held a secret as diverged, and a live fork sends the placeholder. `lumen-trace redact` makes a clean copy of an archive recorded without this.

### 5.4 Cost

`prices.json` (compiled into the binary) holds the standard-tier list prices Anthropic, OpenAI and Google published, in US dollars per million tokens, which is microdollars per token, with the date they were checked and their sources; `--prices FILE` (or `LUMEN_TRACE_PRICES`) adds entries or replaces built-in ones for negotiated rates or models the table predates. A model matches an entry exactly or with a dated snapshot suffix (`claude-haiku-4-5-20251001`, `gpt-5.4-2026-03-05`, `…@20260101`, `-latest`), after a `vendor/` prefix is stripped; the longest match wins. A call costs uncached input × input price + cache reads × cache-read price + cache writes × cache-write price (Anthropic's one-hour writes at their own price) + output × output price, with:

- a long-context tier when the prompt exceeds `above_input_tokens`;
- fast-mode prices when the request asks for `speed: "fast"` (cache prices scale with the input price), and the US-only multiplier when it sets `inference_geo: "us"`;
- `from`/`until` dates (UTC) for scheduled price changes, chosen by the call's start time.

Reasoning tokens count as output. A provider that reports what it charged (OpenRouter's `usage.cost`) is taken at its word; a model the table lacks costs `0`, and the proxy says so the first time it sees one.

### 5.5 OTLP span receiver

`lumen-trace proxy` also serves OTLP/HTTP: `POST /v1/traces` with `application/x-protobuf` or `application/json` (both encodings the protocol defines, hex or base64 ids, integers as numbers or strings, enum names or numbers), optionally gzip-compressed. Answers follow the protocol: an empty `ExportTraceServiceResponse` on success, a `google.rpc.Status` in the request's encoding with 400 for an export that does not decode, and 415 for another content type. `/v1/logs` and `/v1/metrics` are accepted and ignored, so an SDK configured with one OTLP endpoint for every signal does not log errors. Point an exporter at it with `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT=http://127.0.0.1:8787/v1/traces`.

Spans become steps by the OpenTelemetry GenAI and MCP semantic conventions ([`genai.rs`](../crates/lumen-trace-recorder/src/genai.rs)):

| Span                                                                                                          | Step                                                                                                                                                           |
| ------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `gen_ai.operation.name` `chat`, `text_completion` or `generate_content` (or OpenLLMetry's `llm.request.type`) | `llm_completion` for `gen_ai.request.model`, named after the span                                                                                              |
| `gen_ai.operation.name` `embeddings`                                                                          | `embedding`                                                                                                                                                    |
| `mcp.method.name` (client or server side)                                                                     | the step the MCP relay records for that request, for `mcp://{server.address}` (client side) or `mcp://{service.name}` (server side)                            |
| any other `execute_tool`                                                                                      | `tool_call` for `tool://{gen_ai.tool.name}` with `gen_ai.tool.call.arguments` and `.result`                                                                    |
| `invoke_agent`                                                                                                | `subagent_spawn` for `agent://{gen_ai.agent.name}`, with its input and output messages; token counts stay in the response, since the calls under it carry them |
| `create_agent`, and spans outside these conventions                                                           | nothing, but the spans under them are linked to what encloses them                                                                                             |

The request keeps what a replay must match: operation, provider, model, system instructions, input messages, tool definitions and every other `gen_ai.request.*` attribute, read from attributes, from the `gen_ai.client.inference.operation.details` event, or from OpenLLMetry's indexed `gen_ai.prompt.N.*`. The response holds the output messages, finish reasons, response model and id, token usage and any error, and, under `otel`, the trace and span ids and the service name, which differ every run and so stay out of the cassette key. Token usage is priced as in section 5.4.

One call is often seen twice: the proxy records an LLM call its SDK also reports as a span, and an MCP request can be reported by the client's and the server's instrumentation, or recorded by a relay as well. Span steps are therefore written with a same-call rule after a grace period (2 s): a step of the same kind for the same model or server, with the same name for MCP and tool steps, starting and ending within 1 s, and with equal token counts when both have them, means the call is already recorded. The receiver also remembers span ids, so an exporter retrying a batch records nothing twice, and keeps one of each client/server pair of MCP spans for the same request (a server span is the child of the client span that sent it).

**Which agent made which call.** Steps from spans keep their span id and parent. A call the proxy or a relay saw gets them from the W3C `traceparent` the agent sends (the header, of which only the parent span id is kept, or `params._meta` in MCP), or from the span that turns out to report the same call. Between an agent's span and a call there are often others that are no steps: an HTTP client's, a framework's. The recorder remembers what those were made under, and when it stops, `resolve_parents` points each step at the nearest enclosing span that is a step. Readers turn that into `parentStepIndex`. A `ForkSession` copies agents' turns when it comes to them and does not expect the agent to make them as calls.

### 5.6 Live forks (`lumen-trace serve`)

`lumen-trace serve ARCHIVE` ([`daemon.rs`](../crates/lumen-trace-recorder/src/daemon.rs)) is the console's back end for one archive:

| Request                      | Answer                                                                                                                                 |
| ---------------------------- | -------------------------------------------------------------------------------------------------------------------------------------- |
| `GET /api/status`            | the archive's name, and each route with its upstream, the environment variable its key comes from and whether that is set; never a key |
| `GET /api/runs`              | every run and its steps, each payload named by its digest: `{format: "lumen-trace.runs", runs}`                                        |
| `GET /api/payloads/{sha256}` | one payload, verified against its digest                                                                                               |
| `POST /api/forks`            | `{parentRunId, forkStepIndex, cassetteKey, route, request}`; `201` with the recorded fork as `{run}`, listed as `/api/runs` lists it   |

A binary built with the console in it (`mise run build`, and releases) also serves the console's files at `/`, so the printed link needs nothing else running. `build.rs` of the CLI crate embeds them from `LUMEN_TRACE_CONSOLE_DIST`; without it the build needs no Node and the link points to the development server. The files hold nothing of the archive and need no token. They carry a content security policy: archives hold text from anywhere, and if a flaw in the console let some into the page, it could neither run nor be sent anywhere but to daemons on this machine.

Errors are `{error: {type, message}}`. The console fetches the payloads of the steps it shows, keeps the last 64, and asks for none twice while they are kept, so opening an archive costs its outline, not every prompt in it.

**One step runs live.** Forking at `N` copies steps `0..N` from the cassette, sends the edited request as step `N` and stops there. What an agent would do next depends on code the archive does not hold, so continuing past `N` takes the agent itself, through `ForkSession`. Only model calls the proxy recorded can be run: their step name holds the API path (`POST /v1/messages`). MCP and tool steps have side effects and no server to ask, and calls known only from spans have no wire request.

**Recorded as the proxy records.** The daemon calls the provider with the proxy's HTTP client, reads the answer through the same `Capture`, and prices it from the same table, so a fork's step and its parent's differ only in what the model did. A provider's error answer (a rejected tool schema, say) is recorded like any other, as is an answer that breaks off, with `upstream_error`. An upstream that cannot be reached leaves no fork.

**All or nothing.** `fork_run_with_step` writes the run, the copied prefix and the live step in one immediate transaction, after the call: no reader ever sees a fork without its step, and one that failed or was cancelled leaves nothing behind. Cancelling closes the connection, which drops the call and the provider connection with it. `cassetteKey` names the parent step the edit started from; it is checked before the call and again in the transaction, because a recorder that stops renumbers its run, and the index could by then mean another call (`409 fork_point_changed`).

**Security.** A fork spends money with the user's key, and an archive may come from someone else:

- Every `/api/` request needs a bearer token of 256 random bits, made on each start and compared in constant time. It reaches the console in the printed link's fragment, which browsers do not send to servers; the console moves it to the tab's session storage and clears the address bar. Any origin may ask (`Access-Control-Allow-Origin: *`), since the token rather than the origin grants access and no browser attaches it by itself.
- Keys come from the environment (`OPENAI_API_KEY`, `ANTHROPIC_API_KEY`, `OPENROUTER_API_KEY`, `GEMINI_API_KEY` or `GOOGLE_API_KEY`; `--api-key-env ROUTE=VARIABLE` for others) and go only to their route's upstream, in the header its API expects.
- The API path comes from the archive, so the URL built from it must keep the upstream's origin and base path and carry no query. Redirects are not followed.

Recordings leave out headers and query strings, so the daemon supplies the ones an API needs: `anthropic-version`, and `alt=sse` for Gemini's `streamGenerateContent`. A beta header has to be given again with `--header ROUTE=NAME:VALUE`. The proxy records the route's name in the response (`route`), which leaves cassette keys unchanged and lets the console preselect it.

### 5.7 Timeline

`toTimelineSwimlanes` gives agents' turns a lane and each agent's model and tool calls a pair of lanes of their own, so agents that run side by side do not overlap. `tokenArrivals` reads from a recorded stream when each event that carried output arrived and what text it brought; the console draws it above a step's payload with the longest gap, which tells a slow start from a stall.

### 5.8 Replaying a run (`lumen-trace replay`)

`lumen-trace replay ARCHIVE` ([`replay.rs`](../crates/lumen-trace-recorder/src/replay.rs)) takes the proxy's place and answers from a recorded run: an agent pointed at it runs offline, at no cost and with the same answers each time. It opens the archive for reading only, connects to nothing and reads no API key.

A call is looked up by its cassette key: kind, model or MCP server, and canonical request. The route it comes in on does not matter, nor does the order of calls. Each recording answers once, in recorded order among equal calls. That is the rule of `Cassette` in `@lumen-trace/core` and `lumen_trace`, which do the same inside a process. The answer is rebuilt from the recorded envelope: the status, and the body or the events. Whitespace and the pauses between events are not reproduced. Model calls recorded by the proxy and MCP requests by the client can answer; tools the agent runs itself run again, and calls known only from spans have no wire form. Recordings nobody saw the end of (cancelled, incomplete, over the size limit, or streams the provider broke off) are passed over.

MCP servers are answered at `/NAME`, as plain JSON without a session. `initialize` is answered whatever client version asks, and `ping` always.

A call without a recording is never forwarded. It gets a 404, which SDKs do not retry, or a JSON-RPC error; the message names the next unplayed call to the same API and the path at which the request departs from it (`messages[2].content`). The command exits with 1 if there was such a call, so a test run fails when the agent's prompts have changed.

### 5.9 Importing bundles

`lumen-trace import ARCHIVE BUNDLE` adds a bundle's runs to an archive: runs from another archive, or forks a `ForkSession` made in TypeScript (`stringifyTraceBundle`) or Python (`TraceBundle.to_json`), which can then be inspected, compared in the console and forked again. All runs are added in one transaction or none. Digests, cassette keys and outcomes are computed from the payloads, not taken from the bundle. A run id that is already in the archive, and a fork whose parent is in neither, are refused.

### 5.10 Pruning

`lumen-trace prune` deletes runs and every payload only they used: blobs no step names, then chunks no manifest lists, itself or through a group. It then compacts the file. A run whose fork would stay behind is refused. A recorder stores payloads before the step that names them, so what looks unused might be about to be used: `delete_runs` takes the archive exclusively and fails if any other process has it open.

### 5.11 Comparing a fork with its parent

`compareFork` in `@lumen-trace/core` pairs a fork's live step with the recording it replaced. When the parent is itself a fork that only copied that step, it follows the lineage back to the live recording, since copies have no cost or duration. `readModelAnswer` reads text, tool calls and errors out of every recorded response shape: JSON bodies and event streams of OpenAI chat and Responses, Anthropic and Gemini, joining tool arguments that were streamed in fragments. Tool calls are aligned by name and order and their arguments compared as JSON, so key order never counts as a change; array items are aligned before they are compared, so an added message or tool is one addition. Texts are aligned by line, then by word inside changed lines. The alignment table is capped at 4 million cells, past which the differing middle counts as replaced, so a comparison never stalls the page.

## 6. Measurement gates

`mise run gates` runs every gate in a release build and exits non-zero if one misses its target: [`crates/lumen-trace-gates`](../crates/lumen-trace-gates) for the Rust gates and [`scripts/gate-prefix-replay.mjs`](../scripts/gate-prefix-replay.mjs) for `ForkSession`. Workloads are deterministic and built from a frozen corpus of this repository's own prose and source code (`crates/lumen-trace-gates/corpus/`), so payloads carry real-text entropy and every run sees identical bytes. The coding-agent session resends a 16 KiB system prompt plus tool definitions and the full, growing conversation on every turn, and each MCP `tools/call` returns 1.5–4.5 KB of source code that later requests carry as a `tool_result`; its LLM requests reach 145 KB.

| Gate                        | Workload                                                                                                                                 | Target                             | Measured (Apple M1, 2026-12-03)                  |
| --------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------- | ------------------------------------------------ |
| Proxy pass-through overhead | 1,000 SSE events of 64 B–4 KB (2.1 MB), 500 µs apart, on loopback: direct vs through `lumen-trace proxy` recording a `.trace`, 10 rounds | Added p99 latency <= 0.4 ms        | +0.064 ms (p99 0.145 vs 0.081 ms; p50 +0.077 ms) |
| Cassette prefix replay      | 50-step coding session forked at step 49: `fork_run` on an on-disk `.trace`, 200 forks                                                   | Prefix replay wall time <= 5 ms    | p99 3.2 ms (p50 0.14 ms)                         |
|                             | Same prefix replayed from the archive: canonicalize 49 requests (1.75 MB), derive SHA-256 keys, read responses                           | <= 5 ms                            | p99 2.5 ms (p50 2.3 ms)                          |
|                             | Same prefix through TypeScript `ForkSession` with re-parsed requests                                                                     | <= 5 ms                            | p99 0.74 ms (p50 0.34 ms)                        |
| Archive compression ratio   | 30-turn coding agent session with repeated 16 KB system/tool context, 60 steps, against the same steps as JSONL                          | On-disk `.trace` <= 25% of JSONL   | 15.7% (0.41 MB vs 2.58 MB)                       |
| Integrity verification      | `verify` on 10,088 blobs (6,134 chunks, 266.7 MB decoded) from 113 sessions, 10 warm runs                                                | 100% SHA-256 verified under 250 ms | max 85 ms (p50 84 ms)                            |

Notes on reading these numbers:

- The pass-through gate runs the real proxy in process ([`loopback.rs`](../crates/lumen-trace-gates/src/loopback.rs)): a loopback provider writes each event with its send time in nanoseconds, a raw-TCP client reads the same stream directly and through the proxy, alternating, and every event's latency is its arrival time minus its send time. The provider paces events 500 µs apart, as tokens arrive in practice, so the gate measures the per-event cost of an idle path rather than a queue. The gate also requires that every proxied call was recorded.
- Timing gates are sensitive to other load on the machine: with other processes saturating cores (load average 20 on 8 cores), the pass-through p99 has been seen above 0.4 ms in single runs on this branch and on the previous release alike, while the added median stayed at 0.05–0.06 ms. Compare medians, and rerun on a quiet machine before reading a p99 miss as a regression. Before the string-escaping scan of section 4.3, the archive lookup median was 3.3–3.5 ms and its p99 had been seen above 5 ms under such load.
- Fork p99 is set by SQLite WAL checkpoints, which fsync roughly once every few forks; the median fork commits in 0.14 ms.
- The compression gate is deterministic and is enforced on every CI run by `cargo test` (`compression_gate_holds`). The timing gates target dedicated Apple M-series hardware; the [`gates.yml`](../.github/workflows/gates.yml) workflow runs them on a shared macOS arm64 runner after each push to `main`, or on any branch when started by hand, and reports the results in the job summary. It is separate from CI, so a shortage of macOS runners never fails a pull request.

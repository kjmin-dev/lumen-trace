# Lumen Trace

[한국어](README.ko.md)

Local-first flight recorder and deterministic fork-replayer for AI agents and Model Context Protocol (MCP) servers.

Lumen Trace sits transparently across LLM streaming endpoints (OpenAI, Anthropic, Gemini, OpenRouter SSE) and MCP JSON-RPC 2.0 servers over `stdio` and Streamable HTTP, and receives the agent's OpenTelemetry GenAI spans, with no code changes in the agent. Every token delta, tool call, resource read, latency boundary, and token count is recorded into a single portable SQLite archive (`.trace`) with content-addressed, compressed payload blobs. When a 30-step agent run fails at step 23, `@lumen-trace/core` and the `lumen-trace` CLI replay steps `0..22` deterministically from the cassette in milliseconds at zero token cost and fork live execution from step 23.

- [Architecture and storage design](docs/design.md) — design verdicts, `.trace` SQLite WAL schema, canonical cassette hashing, SSE/MCP wiretap boundaries, and ecosystem adapters.
- [Roadmap and acceptance targets](ROADMAP.md) — milestone delivery plan and measurable verification gates.
- [Repository rules](AGENTS.md) — crate/package ownership, toolchain pins, and verification commands.

## Workspace layout

| Path                          | Stack                                              | Purpose                                                                                                                                       |
| ----------------------------- | -------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------- |
| `crates/lumen-trace-format`   | Rust 1.100, SQLite WAL, SHA-256, Deflate           | Portable `.trace` archive format, content-addressed blob store, canonical JSON cassette keys, and fork lineage                                |
| `crates/lumen-trace-proxy`    | Rust 1.100                                         | Chunk-boundary-safe SSE event parser with token timing and usage, and bidirectional MCP JSON-RPC 2.0 correlator                               |
| `crates/lumen-trace-recorder` | Rust 1.100, Tokio, hyper, reqwest (rustls), prost  | Live recording: the HTTP/SSE and MCP pass-through proxy, the OTLP span receiver, the stdio MCP relay, list-price costing, the writer thread   |
| `crates/lumen-trace-cli`      | Rust 1.100, Clap                                   | `lumen-trace` binary (`proxy`, `mcp`, `demo`, `inspect`, `verify`, `fork`, `export`)                                                          |
| `crates/lumen-trace-gates`    | Rust 1.100                                         | Reproducible workloads and runner for the measurement gates in the design doc                                                                 |
| `packages/core`               | TypeScript 7.1 (`tsrs`)                            | `@lumen-trace/core` deterministic `ForkSession` cassette replayer, `.trace` reader, and `@lumen-ticks/core` / `@lumen-timeline/core` adapters |
| `apps/console`                | React 19, Vite 8, Tailwind v4, `@lumen-ticks/core` | Flight Deck web inspector for step waterfalls, cassette fork scrubbing, and payload inspection                                                |
| `python`                      | Python 3.10+, standard library only                | `lumen_trace`: `.trace` reader, canonical JSON and cassette keys, `ForkSession` and `Cassette` replay                                         |
| `e2e`                         | TypeScript, official SDKs, OpenTelemetry           | One agent session through the real OpenAI, Anthropic, Google Gen AI, MCP and OTLP clients, recorded into one run                              |

## Quickstart

Install [mise](https://mise.jdx.dev) to pull the pinned Rust, Node, pnpm, Python, Ruff and `actionlint` toolchains:

```sh
mise trust
mise install
mise run check
```

Generate, inspect, fork, and verify a portable `.trace` flight recording from the CLI:

```sh
cargo run -p lumen-trace -- demo session.trace
cargo run -p lumen-trace -- inspect session.trace
cargo run -p lumen-trace -- verify session.trace
cargo run -p lumen-trace -- export session.trace -o session.json
```

Launch the Flight Deck web inspector locally. It opens on the demo recording; open or drop a `.trace` archive (verified in the browser) or a bundle written by `lumen-trace export` to inspect your own:

```sh
pnpm dev:console
```

## Record a live agent session

Start the proxy and point the agent's SDK at it instead of the provider. Responses, streamed or not, pass through unchanged; only request and response bodies are recorded, never headers or API keys:

```sh
lumen-trace proxy --archive session.trace --run-id run-1
# lumen-trace proxy listening on http://127.0.0.1:8787
export OPENAI_BASE_URL=http://127.0.0.1:8787/openai/v1
export ANTHROPIC_BASE_URL=http://127.0.0.1:8787/anthropic
```

Routes for `openai`, `anthropic`, `openrouter` and `gemini` are built in; `--route NAME=URL` adds one (for example a local model server), and `GET /` lists them. Each call is priced at the provider's list price (`--prices FILE` adds or overrides entries, for negotiated rates or new models).

Streamable HTTP MCP servers go behind the proxy too: `--mcp-route weather=http://127.0.0.1:3000/mcp` records every session with the server, and the MCP client connects to `http://127.0.0.1:8787/weather` instead.

If the agent is instrumented with OpenTelemetry, send its spans to the same proxy. GenAI and MCP spans become steps in the run, and calls the proxy or an MCP relay already recorded are not recorded twice:

```sh
export OTEL_EXPORTER_OTLP_TRACES_ENDPOINT=http://127.0.0.1:8787/v1/traces
```

Wrap each stdio MCP server in the client's configuration so its requests land in the same run:

```json
{
  "command": "lumen-trace",
  "args": [
    "mcp",
    "--archive",
    "session.trace",
    "--run-id",
    "run-1",
    "--",
    "my-mcp-server",
    "--flag"
  ]
}
```

`LUMEN_TRACE_ARCHIVE`, `LUMEN_TRACE_RUN_ID` and `LUMEN_TRACE_AGENT` set the same options from the environment. Stop the proxy with Ctrl-C; it finishes writing every recorded step before it exits and numbers the run's steps in the order the calls started. `lumen-trace mcp` passes the client's shutdown on to the server and records requests left unanswered. An archive can be opened in the console while it is still being recorded.

Run the measurement gates (release build; targets are for Apple M-series):

```sh
mise run gates
```

## Deterministic fork replay in TypeScript

```ts
import { ForkSession } from '@lumen-trace/core';

const session = new ForkSession({
  parentRun: recordedRun,
  newRunId: 'run_fork_prompt_v2',
  forkStepIndex: 22,
  liveExecutor: async (_stepIndex, req) => callLiveProvider(req),
});

// Steps 0..21 return recorded responses in O(1) and assert canonical request equivalence;
// Step 22+ invokes `liveExecutor` and records the new branch.
const step0 = await session.executeStep(request0);
```

## Cassettes in Python

The stdlib-only [`lumen_trace`](python) package reads `.trace` archives (verifying every payload) and replays them in tests:

```python
from lumen_trace import Cassette, read_trace_archive

run = read_trace_archive("session.trace").run("run-1")
cassette = Cassette.from_run(run)
result = cassette.response("mcp_tool_call", "mcp://fs", {"method": "tools/call", "params": params})
```

## License

[MIT](LICENSE)

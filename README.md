# Lumen Trace

[한국어](README.ko.md)

Local-first flight recorder and deterministic fork-replayer for AI agents and Model Context Protocol (MCP) servers.

Lumen Trace sits transparently across LLM streaming endpoints (OpenAI, Anthropic, Gemini, OpenRouter SSE) and MCP JSON-RPC 2.0 servers over `stdio` and Streamable HTTP, and receives the agent's OpenTelemetry GenAI spans, with no code changes in the agent. Every token delta, tool call, resource read, latency boundary, and token count is recorded into a single portable SQLite archive (`.trace`) with content-addressed, compressed payload blobs. When a 30-step agent run fails at step 23, `@lumen-trace/core` and the `lumen-trace` CLI replay steps `0..22` deterministically from the cassette in milliseconds at zero token cost and fork live execution from step 23.

- [Architecture and storage design](docs/design.md) — design verdicts, `.trace` SQLite WAL schema, canonical cassette hashing, SSE/MCP wiretap boundaries, and ecosystem adapters.
- [Roadmap and acceptance targets](ROADMAP.md) — milestone delivery plan and measurable verification gates.
- [Repository rules](AGENTS.md) — crate/package ownership, toolchain pins, and verification commands.

## Workspace layout

| Path                          | Stack                                              | Purpose                                                                                                                                                           |
| ----------------------------- | -------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `crates/lumen-trace-format`   | Rust 1.100, SQLite WAL, SHA-256, Deflate           | Portable `.trace` archive format, content-addressed blob store, canonical JSON cassette keys, and fork lineage                                                    |
| `crates/lumen-trace-proxy`    | Rust 1.100                                         | Chunk-boundary-safe SSE event parser with token timing and usage, and bidirectional MCP JSON-RPC 2.0 correlator                                                   |
| `crates/lumen-trace-recorder` | Rust 1.100, Tokio, hyper, reqwest (rustls), prost  | Live recording: the HTTP/SSE and MCP pass-through proxy, the OTLP span receiver, the stdio MCP relay, the live-fork daemon, list-price costing, the writer thread |
| `crates/lumen-trace-cli`      | Rust 1.100, Clap                                   | `lumen-trace` binary (`proxy`, `mcp`, `serve`, `replay`, `demo`, `inspect`, `verify`, `fork`, `export`, `import`, `show`, `diff`, `prune`, `redact`)              |
| `crates/lumen-trace-gates`    | Rust 1.100                                         | Reproducible workloads and runner for the measurement gates in the design doc                                                                                     |
| `packages/core`               | TypeScript 7.1 (`tsrs`)                            | `@lumen-trace/core` deterministic `ForkSession` cassette replayer, `.trace` reader, fork comparison, and `@lumen-ticks/core` / `@lumen-timeline/core` adapters    |
| `apps/console`                | React 19, Vite 8, Tailwind v4, `@lumen-ticks/core` | Flight Deck web inspector for step waterfalls, payload inspection, editing and forking a step live, and comparing the result                                      |
| `python`                      | Python 3.10+, standard library only                | `lumen_trace`: `.trace` reader, canonical JSON and cassette keys, `ForkSession` and `Cassette` replay                                                             |
| `e2e`                         | TypeScript, official SDKs, OpenTelemetry           | One agent session through the real OpenAI, Anthropic, Google Gen AI, MCP and OTLP clients, recorded into one run; a live fork made in the console                 |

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

Live APIs over WebSocket (OpenAI Realtime, Gemini Live) go through the same routes, for example with `baseURL` `ws://127.0.0.1:8787/openai/v1`. Each answer in a session is a step; sound is left out.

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

`LUMEN_TRACE_ARCHIVE`, `LUMEN_TRACE_RUN_ID` and `LUMEN_TRACE_AGENT` set the same options from the environment. Stop the proxy with Ctrl-C; it lets calls in flight finish (press it again to cut them off), writes every recorded step before it exits and numbers the run's steps in the order the calls started. `lumen-trace mcp` passes the client's shutdown on to the server and records requests left unanswered. An archive can be opened in the console while it is still being recorded.

Keys and tokens of well-known services that show up in prompts or tool results are stored as `[redacted:KIND]`; what goes to the provider is unchanged. `--redact REGEX` and `--redact-field NAME` add your own, `--no-redact` turns it off. Other secrets are stored as they are, so look before you share an archive.

## Work with archives

```sh
lumen-trace show session.trace --run-id run-1            # its steps, one line each
lumen-trace show session.trace --run-id run-1 --step 4   # one step whole, as JSON
lumen-trace diff session.trace run-1 run-2               # calls added, removed or changed
lumen-trace prune session.trace --older-than-days 30     # says what it would delete; --yes does it
lumen-trace redact session.trace clean.trace             # a copy without credentials, to share
```

Run the measurement gates (release build; targets are for Apple M-series):

```sh
mise run gates
```

## Fork a step live

`lumen-trace serve` opens an archive to the console and runs forks from it. Start the console, then the daemon with your API key in its environment, and open the link it prints:

```sh
pnpm dev:console
OPENAI_API_KEY=sk-... lumen-trace serve session.trace
```

Release builds carry the console in the binary (`mise run build` makes one): there the link opens it from the daemon itself, and `pnpm dev:console` is not needed.

Select a model call, choose **Edit and fork**, change its system prompt, tools or request, and run it. The steps before it replay from the cassette, the edited step goes to the provider, and the console compares the two answers: cost, tokens, latency, tool arguments and text. The fork is saved in the archive as a run of its own.

Keys are read from `OPENAI_API_KEY`, `ANTHROPIC_API_KEY`, `OPENROUTER_API_KEY` and `GEMINI_API_KEY` (or `GOOGLE_API_KEY`); they are sent only to their provider and never recorded. `--route NAME=URL` adds an upstream, `--api-key-env NAME=VARIABLE` names its key, and `--header NAME=HEADER:VALUE` sends a header the recording left out, such as `anthropic-beta`. The printed link carries an access token: treat it like a password while the daemon runs.

## Test an agent against a recording

`lumen-trace replay` takes the proxy's place and answers from a recorded run, without network, API keys or cost:

```sh
lumen-trace replay session.trace --run-id run-1
OPENAI_BASE_URL=http://127.0.0.1:8787/openai/v1 OPENAI_API_KEY=unused npm test
```

Calls are matched by content, in whatever order they come. One that was not recorded gets a 404 that says where it departs from the recording, for example at `messages[2].content`, and `replay` then exits with 1. Tools the agent runs itself run again; MCP servers are answered at `/NAME`, as in the proxy.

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

`Cassette` answers calls in any order instead, each recording once. `stringifyTraceBundle([session.toRun()])` writes a fork as JSON that `lumen-trace import session.trace fork.json` adds to the archive.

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

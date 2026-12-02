# Working in `lumen-trace`

`lumen-trace` is a polyglot Rust + TypeScript monorepo delivering a portable `.trace` flight recorder, SSE/MCP wiretap engine, deterministic cassette fork-replayer, and web inspector.

## Directory map

| Path                          | Ownership                                                                                                                                                                                                          |
| ----------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `crates/lumen-trace-format`   | `.trace` SQLite WAL schema, SHA-256 content-addressed blobs, canonical JSON cassette keys, fork lineage. Synchronous and deterministic; performs no network I/O                                                    |
| `crates/lumen-trace-proxy`    | Streaming SSE event parser (WHATWG `text/event-stream`), token-usage extraction, and the bidirectional MCP JSON-RPC 2.0 tap. Pure protocol state machines; performs no I/O                                         |
| `crates/lumen-trace-recorder` | Live recording: the single-writer `Recorder` thread, the `lumen-trace proxy` HTTP/SSE pass-through (Tokio, hyper, reqwest), and the stdio MCP relay                                                                |
| `crates/lumen-trace-cli`      | Command-line interface (`lumen-trace`): archive commands plus `proxy` and `mcp`. The `test-fixtures` feature builds the scripted MCP server the live-recording test drives                                         |
| `crates/lumen-trace-gates`    | Measurement-gate workloads (frozen text corpus, seeded generators) and the `lumen-trace-gates` runner. Never a dependency of the other crates                                                                      |
| `packages/core`               | `@lumen-trace/core`: strict TypeScript cassette replayer (`ForkSession`), divergence detection, `.trace` archive reader (`readTraceArchive`), and data adapters for `@lumen-ticks/core` and `@lumen-timeline/core` |
| `apps/console`                | `@lumen-trace/console`: React 19 + Vite Flight Deck UI                                                                                                                                                             |
| `fixtures`                    | Cross-runtime test data: canonical JSON golden file, the demo bundle the console starts on, and `sample.trace` with its exported bundle (read by the TypeScript archive reader)                                    |
| `docs/design.md`              | Canonical architecture, storage schema, cassette invariants, and measurement targets                                                                                                                               |
| `ROADMAP.md`                  | Milestones and acceptance gates                                                                                                                                                                                    |

## Engineering invariants

1. **No `unsafe` Rust and no `any` TypeScript.** `[workspace.lints.rust]` denies `unsafe_code`; `.oxlintrc.json` denies `typescript/no-explicit-any` and cyclic imports.
2. **Content-addressed payload integrity.** Every request and response blob stored in `blobs` is keyed by its uncompressed SHA-256 hex digest and verified upon decode (`TraceArchive::get_blob` in Rust, `readTraceArchive` in TypeScript); payloads of 16 KiB or more are stored as content-defined `chunks`, each verified against its own digest.
3. **Cross-runtime canonical JSON.** Rust (`canonical_json`, `compute_cassette_key`) and TypeScript (`canonicalizeJson`) both follow RFC 8785: keys sorted by UTF-16 code units, numbers printed as ECMAScript does, strings escaped as `JSON.stringify` does. `fixtures/canonical-json.json` is asserted by both test suites; change it only together with both implementations. Likewise `fixtures/sample.trace` and `fixtures/sample-bundle.json`: regenerate them with `LUMEN_TRACE_UPDATE_FIXTURES=1 cargo test -p lumen-trace --test cli sample` followed by `mise run fmt`, never by hand.
4. **Toolchain alignment.** `mise.toml` pins Node `26.13.1`, pnpm `12.19.0`, Rust `1.100.0`, and `actionlint` `1.7.12`. TypeScript type-checking and `.d.ts` emission run through `tsrs` (`0.25.0-ts7.1.0-beta`), kept in lockstep with `typescript` (`7.1.0-beta`) in `pnpm-workspace.yaml`.
5. **Recording never stores credentials.** `lumen-trace proxy` records request and response bodies only: never headers, query strings or API keys. Recording stays off the forwarding path: the proxy hands each frame to the client before the tap parses it, and a dedicated writer thread owns the archive connection.

## Commands

| Task                       | Command                    |
| -------------------------- | -------------------------- |
| Install JS dependencies    | `mise run install`         |
| Format Rust and TypeScript | `mise run fmt`             |
| Run all CI checks locally  | `mise run check`           |
| Run only Rust checks       | `mise run check:rust`      |
| Run only TypeScript checks | `mise run check:js`        |
| Verify Markdown links      | `mise run check:docs`      |
| Validate GitHub workflows  | `mise run check:workflows` |
| Run measurement gates      | `mise run gates`           |

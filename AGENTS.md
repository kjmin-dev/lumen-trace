# Working in `lumen-trace`

`lumen-trace` is a polyglot Rust + TypeScript monorepo delivering a portable `.trace` flight recorder, SSE/MCP wiretap engine, deterministic cassette fork-replayer, and web inspector.

## Directory map

| Path                        | Ownership                                                                                                                                                            |
| --------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `crates/lumen-trace-format` | `.trace` SQLite WAL schema, SHA-256 content-addressed blobs, canonical JSON cassette keys, fork lineage. Synchronous and deterministic; performs no network I/O      |
| `crates/lumen-trace-proxy`  | Streaming SSE token parser and MCP JSON-RPC 2.0 tap state machines. Pure protocol state machines; performs no disk I/O                                               |
| `crates/lumen-trace-cli`    | Command-line interface (`lumen-trace`) wiring archive storage and wiretap engines                                                                                    |
| `packages/core`             | `@lumen-trace/core`: strict TypeScript cassette replayer (`ForkSession`), divergence detection, and data adapters for `@lumen-ticks/core` and `@lumen-timeline/core` |
| `apps/console`              | `@lumen-trace/console`: React 19 + Vite Flight Deck UI                                                                                                               |
| `docs/design.md`            | Canonical architecture, storage schema, cassette invariants, and measurement targets                                                                                 |
| `ROADMAP.md`                | Milestones and acceptance gates                                                                                                                                      |

## Engineering invariants

1. **No `unsafe` Rust and no `any` TypeScript.** `[workspace.lints.rust]` denies `unsafe_code`; `.oxlintrc.json` denies `typescript/no-explicit-any` and cyclic imports.
2. **Content-addressed payload integrity.** Every request and response blob stored in `blobs` is keyed by its uncompressed SHA-256 hex digest and verified upon decode (`TraceArchive::get_blob`).
3. **Key-order-independent cassette lookup.** Both Rust (`compute_cassette_key`) and TypeScript (`canonicalizeJson`) sort object keys recursively so semantically identical JSON payloads produce stable cassette keys across runtimes.
4. **Toolchain alignment.** `mise.toml` pins Node `26.13.1`, pnpm `12.19.0`, Rust `1.100.0`, and `actionlint` `1.7.12`. TypeScript type-checking and `.d.ts` emission run through `tsrs` (`0.25.0-ts7.1.0-beta`), kept in lockstep with `typescript` (`7.1.0-beta`) in `pnpm-workspace.yaml`.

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

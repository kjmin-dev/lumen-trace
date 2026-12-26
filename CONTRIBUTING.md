# Contributing to Lumen Trace

## Prerequisites

Install [mise](https://mise.jdx.dev), then install the pinned toolchains from `mise.toml`:

```sh
mise trust
mise install
```

## Verification before submitting a pull request

Every pull request must pass the exact checks run by `.github/workflows/ci.yml`:

```sh
mise run fmt
mise run check
```

`mise run check` validates:

1. Relative links and heading anchors across all Markdown files (`mise run check:docs`).
2. GitHub Actions workflow syntax (`mise run check:workflows`).
3. Formatting, strict `oxlint` rules, `tsrs` TypeScript 7.1 compilation, Vitest unit tests, and Vite production bundle (`mise run check:js`).
4. `rustfmt`, `clippy::all` + `clippy::pedantic` with `-D warnings` and `unsafe_code = "deny"`, and Cargo workspace tests with every feature enabled, which builds the scripted MCP server the end-to-end live-recording test drives (`mise run check:rust`).
5. Ruff formatting and lint rules, and the Python package's tests against the shared fixtures with warnings as errors (`mise run check:py`).
6. The official OpenAI, Anthropic, Google Gen AI, MCP and OpenTelemetry SDKs recorded through the `lumen-trace` binary into one run, and a step edited and forked live in the rendered console (`mise run check:e2e`).

Read [AGENTS.md](AGENTS.md) and [docs/design.md](docs/design.md) before changing storage schemas or wiretap state machines.

Changes to storage, canonical JSON, the wiretaps, the proxy, the recorder or `ForkSession` can move the [measurement gates](docs/design.md#6-measurement-gates). Run `mise run gates` on Apple Silicon before and after such a change and quote both results in the pull request.

Changes to the archive schema or payload codecs must keep the TypeScript reader in step: regenerate `fixtures/sample.trace` and `fixtures/sample-bundle.json` with `LUMEN_TRACE_UPDATE_FIXTURES=1 cargo test -p lumen-trace --test cli sample`, then `mise run fmt`, and make `packages/core/test/archive.test.ts` pass against them.

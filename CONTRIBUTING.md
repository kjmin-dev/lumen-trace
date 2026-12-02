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
4. `rustfmt`, `clippy::all` + `clippy::pedantic` with `-D warnings` and `unsafe_code = "deny"`, and Cargo workspace tests (`mise run check:rust`).

Read [AGENTS.md](AGENTS.md) and [docs/design.md](docs/design.md) before changing storage schemas or wiretap state machines.

Changes to storage, canonical JSON, the wiretaps or `ForkSession` can move the [measurement gates](docs/design.md#6-measurement-gates). Run `mise run gates` on Apple Silicon before and after such a change and quote both results in the pull request.

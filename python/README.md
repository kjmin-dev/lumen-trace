# lumen-trace (Python)

Read `.trace` flight recordings and replay their cassettes from Python, with no dependencies beyond the
standard library (Python 3.10 or later).

```python
from lumen_trace import Cassette, ForkSession, LiveResult, read_trace_archive

bundle = read_trace_archive("session.trace")  # every payload verified against its SHA-256
run = bundle.run("run-e2e")

# Answer each call with its recording, in whatever order the code makes the calls.
cassette = Cassette.from_run(run)
response = cassette.response("mcp_tool_call", "mcp://fs", {"method": "tools/call", "params": {...}})

# Rerun from step 3: steps 0-2 replay from the recording (and must ask for the same thing), the rest run
# through your executor.
session = ForkSession(
    run, "run-e2e-fork", 3, lambda index, kind, name, target, request: LiveResult(...)
)
```

`canonical_json`, `compute_cassette_key` and `compute_client_cassette_key` produce exactly what the Rust
crates and `@lumen-trace/core` produce; `fixtures/canonical-json.json` holds all three to it. Run the tests
from the repository root with `mise run check:py`.

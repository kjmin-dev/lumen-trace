"""Reading ``.trace`` archives and the JSON bundles ``lumen-trace export`` writes.

``read_trace_archive`` verifies every payload the way ``lumen-trace verify`` does: a known codec, exactly
``raw_size`` decoded bytes, and a SHA-256 equal to its key, chunk by chunk for chunked payloads. It opens
the archive read-only, so it can read one a recorder is still writing.
"""

from __future__ import annotations

import hashlib
import json
import sqlite3
import zlib
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from .canonical import JsonValue

__all__ = [
    "BUNDLE_FORMAT",
    "BUNDLE_VERSION",
    "SCHEMA_VERSION",
    "STEP_KINDS",
    "TraceArchiveError",
    "TraceBundle",
    "TraceRun",
    "TraceStep",
    "load_trace_bundle",
    "read_trace_archive",
]

BUNDLE_FORMAT = "lumen-trace.bundle"
#: Newest bundle layout this reader understands. Version 2 writes each distinct payload once.
BUNDLE_VERSION = 2
#: Newest archive schema version this reader understands.
SCHEMA_VERSION = 4

STEP_KINDS = frozenset(
    {
        "llm_completion",
        "mcp_tool_call",
        "mcp_resource_read",
        "mcp_request",
        "subagent_spawn",
        "system_checkpoint",
        "tool_call",
        "embedding",
    }
)

OUTCOMES = frozenset({"ok", "error", "cancelled", "incomplete"})

_DIGEST_BYTES = 32


class TraceArchiveError(Exception):
    """The archive or bundle is not one this reader can trust: unknown schema, corrupt or missing data."""


@dataclass(frozen=True)
class TraceStep:
    step_index: int
    kind: str
    name: str
    model_or_server: str
    cassette_key: str
    started_at_ms: int
    duration_ms: int
    ttft_ms: int | None
    input_tokens: int
    output_tokens: int
    cost_microdollars: int
    replayed_from_cassette: bool
    request: JsonValue
    response: JsonValue
    #: ``ok``, ``error``, ``cancelled`` or ``incomplete``; ``None`` in recordings that predate it.
    outcome: str | None = None
    #: The step this one was made under: the agent whose turn it is part of.
    parent_step_index: int | None = None

    def to_json(self) -> dict[str, Any]:
        """The step as an exported bundle writes it (camelCase keys)."""
        return {
            "stepIndex": self.step_index,
            "kind": self.kind,
            "name": self.name,
            "modelOrServer": self.model_or_server,
            "cassetteKey": self.cassette_key,
            "startedAtMs": self.started_at_ms,
            "durationMs": self.duration_ms,
            "ttftMs": self.ttft_ms,
            "inputTokens": self.input_tokens,
            "outputTokens": self.output_tokens,
            "costMicrodollars": self.cost_microdollars,
            "replayedFromCassette": self.replayed_from_cassette,
            "outcome": self.outcome,
            "parentStepIndex": self.parent_step_index,
            "request": self.request,
            "response": self.response,
        }


@dataclass(frozen=True)
class TraceRun:
    run_id: str
    agent_name: str
    created_at_ms: int
    parent_run_id: str | None
    fork_step_index: int | None
    steps: tuple[TraceStep, ...] = field(default=())

    def to_json(self) -> dict[str, Any]:
        return {
            "runId": self.run_id,
            "agentName": self.agent_name,
            "createdAtMs": self.created_at_ms,
            "parentRunId": self.parent_run_id,
            "forkStepIndex": self.fork_step_index,
            "steps": [step.to_json() for step in self.steps],
        }


@dataclass(frozen=True)
class TraceBundle:
    runs: tuple[TraceRun, ...]

    def run(self, run_id: str) -> TraceRun:
        for run in self.runs:
            if run.run_id == run_id:
                return run
        raise KeyError(run_id)

    def to_json(self) -> dict[str, Any]:
        """The runs as a bundle with every payload written in its step (layout version 1), which
        ``@lumen-trace/core`` and ``load_trace_bundle`` read as they do ``lumen-trace export``'s."""
        return {
            "format": BUNDLE_FORMAT,
            "version": 1,
            "runs": [run.to_json() for run in self.runs],
        }


def _integer(value: object, what: str) -> int:
    if not isinstance(value, int) or isinstance(value, bool):
        raise TraceArchiveError(f"{what} is not an integer")
    return value


def _optional_integer(value: object, what: str) -> int | None:
    return None if value is None else _integer(value, what)


def _text(value: object, what: str) -> str:
    if not isinstance(value, str):
        raise TraceArchiveError(f"{what} is not text")
    return value


def _outcome(value: object, what: str) -> str | None:
    if value is not None and value not in OUTCOMES:
        raise TraceArchiveError(f"{what}: unknown outcome `{value}`")
    return value


def _step(fields: dict[str, Any], where: str) -> TraceStep:
    kind = _text(fields.get("kind"), f"{where}.kind")
    if kind not in STEP_KINDS:
        raise TraceArchiveError(f"{where}.kind: unknown step kind `{kind}`")
    replayed = fields.get("replayedFromCassette")
    if not isinstance(replayed, bool):
        raise TraceArchiveError(f"{where}.replayedFromCassette is not a boolean")
    return TraceStep(
        step_index=_integer(fields.get("stepIndex"), f"{where}.stepIndex"),
        kind=kind,
        name=_text(fields.get("name"), f"{where}.name"),
        model_or_server=_text(fields.get("modelOrServer"), f"{where}.modelOrServer"),
        cassette_key=_text(fields.get("cassetteKey"), f"{where}.cassetteKey"),
        started_at_ms=_integer(fields.get("startedAtMs"), f"{where}.startedAtMs"),
        duration_ms=_integer(fields.get("durationMs"), f"{where}.durationMs"),
        ttft_ms=_optional_integer(fields.get("ttftMs"), f"{where}.ttftMs"),
        input_tokens=_integer(fields.get("inputTokens"), f"{where}.inputTokens"),
        output_tokens=_integer(fields.get("outputTokens"), f"{where}.outputTokens"),
        cost_microdollars=_integer(fields.get("costMicrodollars"), f"{where}.costMicrodollars"),
        replayed_from_cassette=replayed,
        request=fields.get("request"),
        response=fields.get("response"),
        outcome=_outcome(fields.get("outcome"), f"{where}.outcome"),
        parent_step_index=_optional_integer(
            fields.get("parentStepIndex"), f"{where}.parentStepIndex"
        ),
    )


def _run(fields: dict[str, Any], where: str) -> TraceRun:
    steps = fields.get("steps")
    if not isinstance(steps, list):
        raise TraceArchiveError(f"{where}.steps is not a list")
    parent = fields.get("parentRunId")
    return TraceRun(
        run_id=_text(fields.get("runId"), f"{where}.runId"),
        agent_name=_text(fields.get("agentName"), f"{where}.agentName"),
        created_at_ms=_integer(fields.get("createdAtMs"), f"{where}.createdAtMs"),
        parent_run_id=None if parent is None else _text(parent, f"{where}.parentRunId"),
        fork_step_index=_optional_integer(fields.get("forkStepIndex"), f"{where}.forkStepIndex"),
        steps=tuple(_step(step, f"{where}.steps[{i}]") for i, step in enumerate(steps)),
    )


def _with_payloads(
    run: dict[str, Any], payloads: dict[str, JsonValue], where: str
) -> dict[str, Any]:
    """``run`` with the payloads its steps name by digest written in them."""
    steps = []
    for i, step in enumerate(run.get("steps") or ()):
        resolved = dict(step)
        for field_name in ("request", "response"):
            digest = _text(step.get(f"{field_name}Hash"), f"{where}.steps[{i}].{field_name}Hash")
            if digest not in payloads:
                raise TraceArchiveError(f"{where}.steps[{i}]: no payload `{digest}`")
            resolved[field_name] = payloads[digest]
        steps.append(resolved)
    return {**run, "steps": steps}


def load_trace_bundle(source: str | Path | dict[str, Any]) -> TraceBundle:
    """Reads a bundle ``lumen-trace export`` wrote: a path to the JSON file, or the parsed JSON."""
    bundle = (
        source if isinstance(source, dict) else json.loads(Path(source).read_text(encoding="utf-8"))
    )
    if bundle.get("format") != BUNDLE_FORMAT:
        raise TraceArchiveError(f"$.format: not a {BUNDLE_FORMAT} file")
    if bundle.get("version") not in (1, BUNDLE_VERSION):
        raise TraceArchiveError(f"$.version: unsupported bundle version {bundle.get('version')!r}")
    runs = bundle.get("runs")
    if not isinstance(runs, list):
        raise TraceArchiveError("$.runs is not a list")
    if bundle.get("version") != 1:
        payloads = bundle.get("payloads")
        if not isinstance(payloads, dict):
            raise TraceArchiveError("$.payloads is not an object")
        runs = [_with_payloads(run, payloads, f"$.runs[{i}]") for i, run in enumerate(runs)]
    return TraceBundle(tuple(_run(run, f"$.runs[{i}]") for i, run in enumerate(runs)))


class _Payloads:
    def __init__(self, db: sqlite3.Connection) -> None:
        self._db = db
        self._chunks: dict[str, bytes] = {}
        self._json: dict[str, JsonValue] = {}

    def _verified(
        self, digest: str, codec: str, raw_size: int, stored: bytes, chunked_allowed: bool
    ) -> bytes:
        if codec == "none":
            decoded = stored
        elif codec == "deflate":
            inflater = zlib.decompressobj()
            try:
                decoded = inflater.decompress(stored) + inflater.flush()
            except zlib.error as error:
                raise TraceArchiveError(
                    f"blob `{digest}` is corrupt: invalid deflate stream"
                ) from error
            if not inflater.eof or inflater.unused_data:
                raise TraceArchiveError(f"blob `{digest}` is corrupt: invalid deflate stream")
        elif codec == "chunked" and chunked_allowed:
            decoded = self._joined(digest, stored)
        elif codec == "grouped" and chunked_allowed:
            # The manifest is itself cut into chunks.
            decoded = self._joined(digest, self._joined(digest, stored))
        else:
            raise TraceArchiveError(f"blob `{digest}` is corrupt: unsupported codec `{codec}`")
        if len(decoded) != raw_size:
            raise TraceArchiveError(
                f"blob `{digest}` is corrupt: decodes to {len(decoded)} bytes, expected {raw_size}"
            )
        actual = hashlib.sha256(decoded).hexdigest()
        if actual != digest:
            raise TraceArchiveError(f"blob integrity mismatch for `{digest}` (computed `{actual}`)")
        return decoded

    def _joined(self, digest: str, manifest: bytes) -> bytes:
        """The chunks ``manifest`` lists, in order."""
        if len(manifest) % _DIGEST_BYTES:
            raise TraceArchiveError(
                f"blob `{digest}` is corrupt: chunk manifest of {len(manifest)} bytes "
                "is not a list of SHA-256 digests"
            )
        return b"".join(
            self._chunk(manifest[at : at + _DIGEST_BYTES].hex())
            for at in range(0, len(manifest), _DIGEST_BYTES)
        )

    def _chunk(self, digest: str) -> bytes:
        if digest not in self._chunks:
            row = self._db.execute(
                "SELECT codec, raw_size, payload FROM chunks WHERE sha256 = ?", (digest,)
            ).fetchone()
            if row is None:
                raise TraceArchiveError(f"chunk `{digest}` is missing")
            self._chunks[digest] = self._verified(
                digest,
                _text(row[0], f"chunk {digest} codec"),
                _integer(row[1], f"chunk {digest} raw_size"),
                bytes(row[2] or b""),
                chunked_allowed=False,
            )
        return self._chunks[digest]

    def json(self, digest: str, where: str) -> JsonValue:
        if digest not in self._json:
            row = self._db.execute(
                "SELECT codec, raw_size, payload FROM blobs WHERE sha256 = ?", (digest,)
            ).fetchone()
            if row is None:
                raise TraceArchiveError(f"{where} references missing blob `{digest}`")
            raw = self._verified(
                digest,
                _text(row[0], f"blob {digest} codec"),
                _integer(row[1], f"blob {digest} raw_size"),
                bytes(row[2] or b""),
                chunked_allowed=True,
            )
            try:
                self._json[digest] = json.loads(raw.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError) as error:
                raise TraceArchiveError(f"blob `{digest}` is not UTF-8 JSON") from error
        return self._json[digest]


def read_trace_archive(path: str | Path) -> TraceBundle:
    """Reads every run of the ``.trace`` archive at ``path``, payloads verified."""
    uri = Path(path).resolve().as_uri() + "?mode=ro"
    try:
        db = sqlite3.connect(uri, uri=True)
    except sqlite3.Error as error:
        raise TraceArchiveError(f"could not open {path}: {error}") from error
    try:
        return _read(db)
    except sqlite3.DatabaseError as error:
        raise TraceArchiveError(f"{path} is not a readable .trace archive: {error}") from error
    finally:
        db.close()


def _read(db: sqlite3.Connection) -> TraceBundle:
    try:
        row = db.execute("SELECT value FROM meta WHERE key = 'schema_version'").fetchone()
    except sqlite3.OperationalError:
        row = None
    if row is None:
        raise TraceArchiveError("not a .trace archive: it records no schema version")
    try:
        version = int(row[0])
    except ValueError:
        raise TraceArchiveError(f"unrecognized schema version `{row[0]}`") from None
    if version < 1:
        raise TraceArchiveError(f"unrecognized schema version `{row[0]}`")
    if version > SCHEMA_VERSION:
        raise TraceArchiveError(
            f"archive schema version {version} is newer than this reader supports ({SCHEMA_VERSION})"
        )
    payloads = _Payloads(db)
    # Version 4 added how steps ended and the spans that link them.
    linked = "outcome, span_id, parent_span_id" if version >= 4 else "NULL, NULL, NULL"
    runs = []
    for run_id, agent, created, parent, fork_at in db.execute(
        "SELECT run_id, agent_name, created_at_ms, parent_run_id, fork_step_index FROM runs "
        "ORDER BY created_at_ms ASC, run_id ASC"
    ).fetchall():
        steps = []
        rows = db.execute(
            "SELECT step_index, kind, name, model_or_server, cassette_key, started_at_ms, "
            "duration_ms, ttft_ms, input_tokens, output_tokens, cost_microdollars, "
            f"replayed_from_cassette, request_hash, response_hash, {linked} "
            "FROM steps WHERE run_id = ? ORDER BY step_index ASC",
            (run_id,),
        ).fetchall()
        by_span = {row[15]: row[0] for row in rows if row[15] is not None}
        for row in rows:
            made_under = by_span.get(row[16])
            where = f"step {row[0]} of run `{run_id}`"
            kind = _text(row[1], f"{where} kind")
            if kind not in STEP_KINDS:
                raise TraceArchiveError(f"{where}: unknown step kind `{kind}`")
            steps.append(
                TraceStep(
                    step_index=_integer(row[0], f"{where} step_index"),
                    kind=kind,
                    name=_text(row[2], f"{where} name"),
                    model_or_server=_text(row[3], f"{where} model_or_server"),
                    cassette_key=_text(row[4], f"{where} cassette_key"),
                    started_at_ms=_integer(row[5], f"{where} started_at_ms"),
                    duration_ms=_integer(row[6], f"{where} duration_ms"),
                    ttft_ms=_optional_integer(row[7], f"{where} ttft_ms"),
                    input_tokens=_integer(row[8], f"{where} input_tokens"),
                    output_tokens=_integer(row[9], f"{where} output_tokens"),
                    cost_microdollars=_integer(row[10], f"{where} cost_microdollars"),
                    replayed_from_cassette=_integer(row[11], f"{where} replayed_from_cassette")
                    != 0,
                    request=payloads.json(_text(row[12], f"{where} request_hash"), where),
                    response=payloads.json(_text(row[13], f"{where} response_hash"), where),
                    outcome=_outcome(row[14], f"{where} outcome"),
                    parent_step_index=None if made_under == row[0] else made_under,
                )
            )
        runs.append(
            TraceRun(
                run_id=_text(run_id, "run_id"),
                agent_name=_text(agent, f"run {run_id} agent_name"),
                created_at_ms=_integer(created, f"run {run_id} created_at_ms"),
                parent_run_id=None
                if parent is None
                else _text(parent, f"run {run_id} parent_run_id"),
                fork_step_index=_optional_integer(fork_at, f"run {run_id} fork_step_index"),
                steps=tuple(steps),
            )
        )
    return TraceBundle(tuple(runs))

"""Replaying recorded steps in Python: ``ForkSession`` (as in ``@lumen-trace/core``) and ``Cassette``.

``ForkSession`` replays a run's first ``fork_step_index`` steps strictly in order, checking each request
against the recording, then runs the rest live: rerun an agent from a recorded point with everything
before it deterministic. ``Cassette`` answers each call with the next unplayed recording of the same call
whatever the order, for tests of code whose calls may interleave.

Both compare requests by canonical form (``canonical_json``): object key order never matters, array order
and every value do.
"""

from __future__ import annotations

import heapq
import inspect
import time
from collections import defaultdict, deque
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, replace
from typing import Any

from .archive import TraceRun, TraceStep
from .canonical import JsonValue, canonical_json, compute_client_cassette_key

__all__ = [
    "Cassette",
    "CassetteMiss",
    "ForkSession",
    "LiveResult",
    "ReplayDivergenceError",
    "canonically_equal",
]


class ReplayDivergenceError(Exception):
    """A replayed step asked for something other than what the recording holds at that point."""

    def __init__(self, step_index: int, expected_key: str, actual_key: str) -> None:
        super().__init__(
            f"Cassette divergence at step {step_index}: expected key {expected_key}, "
            f"received {actual_key}"
        )
        self.step_index = step_index
        self.expected_key = expected_key
        self.actual_key = actual_key


class CassetteMiss(LookupError):
    """No unplayed recording of the call is left in the cassette."""


def canonically_equal(a: JsonValue, b: JsonValue) -> bool:
    """Whether ``canonical_json(a) == canonical_json(b)``."""
    return canonical_json(a) == canonical_json(b)


@dataclass(frozen=True)
class LiveResult:
    """What a live executor returns for a step run past the fork point."""

    response: JsonValue
    duration_ms: int = 0
    ttft_ms: int | None = None
    input_tokens: int = 0
    output_tokens: int = 0
    cost_microdollars: int = 0


LiveExecutor = Callable[[int, str, str, str, JsonValue], "LiveResult | Awaitable[LiveResult]"]


class ForkSession:
    """Replays ``parent_run``'s steps before ``fork_step_index`` from its cassette and runs every later
    step through ``live_executor(step_index, kind, name, model_or_server, request)``.

    Steps may run concurrently (``asyncio.gather`` over ``aexecute_step``): each takes its index when it
    starts, not when it finishes. A live step that fails gives its index back to the next one."""

    def __init__(
        self,
        parent_run: TraceRun,
        new_run_id: str,
        fork_step_index: int,
        live_executor: LiveExecutor,
        now_ms: int | None = None,
    ) -> None:
        self._parent = parent_run
        self._new_run_id = new_run_id
        self._fork_step_index = fork_step_index
        self._live = live_executor
        # By step index; a live step still running, or one that failed, has no entry.
        self._steps: dict[int, TraceStep] = {}
        self._next_index = 0
        # Indexes below ``_next_index`` whose live step failed: a heap.
        self._released: list[int] = []
        self._clock_ms = now_ms if now_ms is not None else int(time.time() * 1000)

    @property
    def cursor(self) -> int:
        """The index the next step gets."""
        return self._released[0] if self._released else self._next_index

    def _reserve(self) -> int:
        if self._released:
            return heapq.heappop(self._released)
        self._next_index += 1
        return self._next_index - 1

    def _replay(self, kind: str, model_or_server: str, request: JsonValue) -> TraceStep | None:
        # Agents' turns enclose calls and are none: they are copied when the replay comes to them.
        while (
            self.cursor < min(self._fork_step_index, len(self._parent.steps))
            and self._parent.steps[self.cursor].kind == "subagent_spawn"
        ):
            turn = replace(self._parent.steps[self.cursor], replayed_from_cassette=True)
            self._steps[self._reserve()] = turn
        index = self.cursor
        if index >= self._fork_step_index:
            return None
        recorded = self._parent.steps[index] if index < len(self._parent.steps) else None
        actual = compute_client_cassette_key(kind, model_or_server, request)
        if recorded is None:
            raise ReplayDivergenceError(index, "<missing-parent-step>", actual)
        if (
            recorded.kind != kind
            or recorded.model_or_server != model_or_server
            or not canonically_equal(recorded.request, request)
        ):
            raise ReplayDivergenceError(
                index,
                compute_client_cassette_key(
                    recorded.kind, recorded.model_or_server, recorded.request
                ),
                actual,
            )
        replayed = replace(
            recorded,
            step_index=index,
            started_at_ms=self._clock_ms,
            duration_ms=0,
            ttft_ms=0,
            cost_microdollars=0,
            replayed_from_cassette=True,
        )
        self._steps[self._reserve()] = replayed
        return replayed

    def _record_live(
        self,
        index: int,
        started: int,
        kind: str,
        name: str,
        model_or_server: str,
        request: JsonValue,
        live: LiveResult,
    ) -> TraceStep:
        # Steps that ran concurrently started together: the clock moves on by the longest, not the sum.
        self._clock_ms = max(self._clock_ms, started + live.duration_ms)
        step = TraceStep(
            step_index=index,
            kind=kind,
            name=name,
            model_or_server=model_or_server,
            cassette_key=compute_client_cassette_key(kind, model_or_server, request),
            started_at_ms=started,
            duration_ms=live.duration_ms,
            ttft_ms=live.ttft_ms,
            input_tokens=live.input_tokens,
            output_tokens=live.output_tokens,
            cost_microdollars=live.cost_microdollars,
            replayed_from_cassette=False,
            request=request,
            response=live.response,
        )
        self._steps[index] = step
        return step

    def execute_step(
        self, kind: str, name: str, model_or_server: str, request: JsonValue
    ) -> TraceStep:
        """Replays or runs the next step. A coroutine executor needs ``aexecute_step``."""
        replayed = self._replay(kind, model_or_server, request)
        if replayed is not None:
            return replayed
        index, started = self._reserve(), self._clock_ms
        try:
            live = self._live(index, kind, name, model_or_server, request)
            if inspect.isawaitable(live):
                if inspect.iscoroutine(live):
                    live.close()
                raise TypeError(
                    "the live executor is async: use `await session.aexecute_step(...)`"
                )
        except BaseException:
            heapq.heappush(self._released, index)
            raise
        return self._record_live(index, started, kind, name, model_or_server, request, live)

    async def aexecute_step(
        self, kind: str, name: str, model_or_server: str, request: JsonValue
    ) -> TraceStep:
        """``execute_step`` for an executor that may be a coroutine function."""
        replayed = self._replay(kind, model_or_server, request)
        if replayed is not None:
            return replayed
        index, started = self._reserve(), self._clock_ms
        try:
            live = self._live(index, kind, name, model_or_server, request)
            if inspect.isawaitable(live):
                live = await live
        except BaseException:  # A cancelled step gives its index back too.
            heapq.heappush(self._released, index)
            raise
        return self._record_live(index, started, kind, name, model_or_server, request, live)

    def to_run(self) -> TraceRun:
        """The run so far. Steps that failed or are still running are left out, and those after them move
        up."""
        steps = tuple(
            replace(self._steps[index], step_index=position)
            for position, index in enumerate(sorted(self._steps))
        )
        return TraceRun(
            run_id=self._new_run_id,
            agent_name=self._parent.agent_name,
            created_at_ms=steps[0].started_at_ms if steps else self._clock_ms,
            parent_run_id=self._parent.run_id,
            fork_step_index=self._fork_step_index,
            steps=steps,
        )


class Cassette:
    """Recorded steps keyed by call: ``play`` returns the next unplayed recording of a call (same kind,
    target and canonical request), in recorded order among equal calls."""

    def __init__(self, steps: tuple[TraceStep, ...] | list[TraceStep]) -> None:
        self._unplayed: dict[tuple[str, str, str], deque[TraceStep]] = defaultdict(deque)
        for step in steps:
            self._unplayed[(step.kind, step.model_or_server, canonical_json(step.request))].append(
                step
            )

    @classmethod
    def from_run(cls, run: TraceRun) -> Cassette:
        return cls(run.steps)

    def play(self, kind: str, model_or_server: str, request: JsonValue) -> TraceStep:
        """The recording of this call; raises ``CassetteMiss`` when none is left."""
        queue = self._unplayed.get((kind, model_or_server, canonical_json(request)))
        if not queue:
            raise CassetteMiss(
                f"no recording left for {kind} {model_or_server}: "
                f"{compute_client_cassette_key(kind, model_or_server, request)}"
            )
        return queue.popleft()

    def response(self, kind: str, model_or_server: str, request: JsonValue) -> Any:
        """The recorded response of this call."""
        return self.play(kind, model_or_server, request).response

    @property
    def unplayed(self) -> int:
        """How many recordings no call has played yet."""
        return sum(len(queue) for queue in self._unplayed.values())

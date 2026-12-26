import asyncio
import unittest
from dataclasses import replace
from pathlib import Path

from lumen_trace import (
    Cassette,
    CassetteMiss,
    ForkSession,
    LiveResult,
    ReplayDivergenceError,
    load_trace_bundle,
)

FIXTURES = Path(__file__).resolve().parents[2] / "fixtures"
BUNDLE = load_trace_bundle(FIXTURES / "demo-bundle.json")
ROOT = BUNDLE.runs[0]


def reordered(value):
    """The same JSON with every object's keys in reverse order."""
    if isinstance(value, dict):
        return {key: reordered(value[key]) for key in reversed(list(value))}
    if isinstance(value, list):
        return [reordered(item) for item in value]
    return value


class ForkSessionTest(unittest.TestCase):
    def test_agents_turns_are_copied_and_not_called(self) -> None:
        turn = replace(ROOT.steps[0], kind="subagent_spawn", name="triage")
        steps = tuple(
            replace(step, step_index=index, parent_step_index=0 if index else None)
            for index, step in enumerate((turn, *ROOT.steps))
        )

        def live(*_):
            raise AssertionError("nothing runs live")

        session = ForkSession(replace(ROOT, steps=steps), "run_py_agents", 3, live)
        for step in ROOT.steps[:2]:
            session.execute_step(step.kind, step.name, step.model_or_server, step.request)
        self.assertEqual(
            [step.name for step in session.to_run().steps],
            ["triage", ROOT.steps[0].name, ROOT.steps[1].name],
        )

    def test_the_prefix_replays_and_the_rest_runs_live(self) -> None:
        calls = []

        def live(index, kind, name, target, request):
            calls.append((index, name))
            return LiveResult(response={"live": True}, duration_ms=30, output_tokens=5)

        session = ForkSession(ROOT, "run_py_fork", 2, live, now_ms=1_000)
        for step in ROOT.steps:
            result = session.execute_step(
                step.kind, step.name, step.model_or_server, reordered(step.request)
            )
            self.assertEqual(result.replayed_from_cassette, step.step_index < 2)
            if step.step_index < 2:
                self.assertEqual(result.response, step.response)
                self.assertEqual(result.cost_microdollars, 0)
        self.assertEqual(calls, [(2, ROOT.steps[2].name)])
        run = session.to_run()
        self.assertEqual(
            (run.parent_run_id, run.fork_step_index, len(run.steps)), (ROOT.run_id, 2, 3)
        )
        self.assertRegex(run.steps[2].cassette_key, "^[0-9a-f]{16}$")

    def test_a_changed_request_before_the_fork_diverges(self) -> None:
        session = ForkSession(ROOT, "f", 1, lambda *_: LiveResult(response=None), now_ms=0)
        first = ROOT.steps[0]
        with self.assertRaises(ReplayDivergenceError) as raised:
            session.execute_step(
                first.kind, first.name, first.model_or_server, {"something": "else"}
            )
        self.assertEqual(raised.exception.step_index, 0)

    def test_async_executors(self) -> None:
        async def live(*_):
            return LiveResult(response={"async": True})

        session = ForkSession(ROOT, "f", 0, live, now_ms=0)
        step = ROOT.steps[0]
        result = asyncio.run(
            session.aexecute_step(step.kind, step.name, step.model_or_server, step.request)
        )
        self.assertEqual(result.response, {"async": True})
        with self.assertRaises(TypeError):
            session.execute_step(step.kind, step.name, step.model_or_server, step.request)

    def test_concurrent_steps_get_an_index_each(self) -> None:
        delays = {"a": 0.03, "b": 0.0, "c": 0.01}
        indexes = []

        async def live(index, kind, name, target, request):
            indexes.append(index)
            await asyncio.sleep(delays.get(name, 0.0))
            if name not in delays:
                raise OSError(name)
            return LiveResult(response=name, duration_ms=int(delays[name] * 1000))

        session = ForkSession(ROOT, "f", 0, live, now_ms=1_000)

        def step(name):
            return session.aexecute_step("mcp_tool_call", name, "mcp://fs", {"name": name})

        async def agent():
            first = await asyncio.gather(
                *(step(n) for n in ("a", "broken", "b", "c")), return_exceptions=True
            )
            return first, await step("b")

        first, retried = asyncio.run(agent())
        self.assertIsInstance(first[1], OSError)
        self.assertEqual(
            [(s.name, s.step_index) for s in (first[0], *first[2:])], [("a", 0), ("b", 2), ("c", 3)]
        )
        self.assertEqual((retried.step_index, retried.started_at_ms), (1, 1_030))
        self.assertEqual(indexes, [0, 1, 2, 3, 1])
        run = session.to_run()
        self.assertEqual([s.name for s in run.steps], ["a", "b", "b", "c"])
        self.assertEqual([s.step_index for s in run.steps], [0, 1, 2, 3])


class CassetteTest(unittest.TestCase):
    def test_calls_are_answered_in_any_order_each_recording_once(self) -> None:
        cassette = Cassette.from_run(ROOT)
        for step in reversed(ROOT.steps):
            self.assertEqual(
                cassette.response(step.kind, step.model_or_server, reordered(step.request)),
                step.response,
            )
        self.assertEqual(cassette.unplayed, 0)
        step = ROOT.steps[0]
        with self.assertRaises(CassetteMiss):
            cassette.play(step.kind, step.model_or_server, step.request)


if __name__ == "__main__":
    unittest.main()

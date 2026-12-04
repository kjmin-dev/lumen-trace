import asyncio
import unittest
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

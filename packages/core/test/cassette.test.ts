import { describe, expect, it } from 'vitest';
import {
  Cassette,
  CassetteMissError,
  computeClientCassetteKey,
  ForkSession,
  parseTraceRun,
  ReplayDivergenceError,
  toLumenTicksSeries,
  toTimelineSwimlanes,
  type TraceRun,
} from '../src/index.js';

function makeFixtureRun(): TraceRun {
  const req0 = { messages: [{ role: 'user', content: 'diagnose latency' }], temp: 0 };
  const req1 = { method: 'tools/call', params: { tool: 'read_metrics', window: '5m' } };
  const req2 = { messages: [{ role: 'tool', content: 'p99=820ms' }], temp: 0 };

  return {
    runId: 'run-parent',
    agentName: 'sre-agent',
    createdAtMs: 1_764_590_000_000,
    parentRunId: null,
    forkStepIndex: null,
    steps: [
      {
        stepIndex: 0,
        kind: 'llm_completion',
        name: 'plan',
        modelOrServer: 'claude-sonnet-4-6',
        cassetteKey: computeClientCassetteKey('llm_completion', 'claude-sonnet-4-6', req0),
        startedAtMs: 1_764_590_000_010,
        durationMs: 410,
        ttftMs: 92,
        inputTokens: 900,
        outputTokens: 120,
        costMicrodollars: 4_500,
        replayedFromCassette: false,
        request: req0,
        response: { toolCall: 'read_metrics' },
      },
      {
        stepIndex: 1,
        kind: 'mcp_tool_call',
        name: 'tools/call:read_metrics',
        modelOrServer: 'mcp://telemetry',
        cassetteKey: computeClientCassetteKey('mcp_tool_call', 'mcp://telemetry', req1),
        startedAtMs: 1_764_590_000_430,
        durationMs: 35,
        ttftMs: null,
        inputTokens: 0,
        outputTokens: 0,
        costMicrodollars: 0,
        replayedFromCassette: false,
        request: req1,
        response: { p99Ms: 820 },
      },
      {
        stepIndex: 2,
        kind: 'llm_completion',
        name: 'conclude',
        modelOrServer: 'claude-sonnet-4-6',
        cassetteKey: computeClientCassetteKey('llm_completion', 'claude-sonnet-4-6', req2),
        startedAtMs: 1_764_590_000_480,
        durationMs: 520,
        ttftMs: 105,
        inputTokens: 1_250,
        outputTokens: 200,
        costMicrodollars: 6_800,
        replayedFromCassette: false,
        request: req2,
        response: { summary: 'scale worker pool' },
      },
    ],
  };
}

describe('ForkSession & deterministic cassette replay', () => {
  it('replays steps before forkStepIndex with zero cost and executes live from forkStepIndex', async () => {
    const parentRun = makeFixtureRun();
    let liveInvocations = 0;

    const fork = new ForkSession({
      parentRun,
      newRunId: 'run-fork',
      forkStepIndex: 2,
      nowMs: 1_764_590_010_000,
      liveExecutor: async () => {
        liveInvocations += 1;
        return {
          durationMs: 310,
          ttftMs: 70,
          inputTokens: 1_300,
          outputTokens: 160,
          costMicrodollars: 3_200,
          response: { summary: 'rollback commit 8f29c1a' },
        };
      },
    });

    const s0 = await fork.executeStep({
      kind: 'llm_completion',
      name: 'plan',
      modelOrServer: 'claude-sonnet-4-6',
      // Reordered object keys still hit the cassette cleanly.
      request: { temp: 0, messages: [{ content: 'diagnose latency', role: 'user' }] },
    });
    expect(s0.replayedFromCassette).toBe(true);
    expect(s0.costMicrodollars).toBe(0);

    const s1 = await fork.executeStep({
      kind: 'mcp_tool_call',
      name: 'tools/call:read_metrics',
      modelOrServer: 'mcp://telemetry',
      request: { params: { window: '5m', tool: 'read_metrics' }, method: 'tools/call' },
    });
    expect(s1.replayedFromCassette).toBe(true);
    expect(liveInvocations).toBe(0);

    const s2 = await fork.executeStep({
      kind: 'llm_completion',
      name: 'conclude_v2',
      modelOrServer: 'gpt-5.4',
      request: { messages: [{ role: 'tool', content: 'p99=820ms (new prompt)' }], temp: 0 },
    });
    expect(s2.replayedFromCassette).toBe(false);
    expect(s2.response).toEqual({ summary: 'rollback commit 8f29c1a' });
    expect(liveInvocations).toBe(1);

    const forkedRun = fork.toRun();
    expect(forkedRun.parentRunId).toBe('run-parent');
    expect(forkedRun.forkStepIndex).toBe(2);

    const series = toLumenTicksSeries(forkedRun);
    expect(series.latencySeries).toHaveLength(3);
    expect(series.cumulativeCostUsdSeries[2]?.value).toBeCloseTo(0.0032, 6);

    const lanes = toTimelineSwimlanes(forkedRun);
    expect(lanes.map((l) => l.trackId)).toEqual(['track-llm', 'track-mcp', 'track-llm']);
  });

  it("copies agents' turns, which enclose calls and are none", async () => {
    const recorded = makeFixtureRun();
    const turn = {
      ...recorded.steps[0],
      kind: 'subagent_spawn',
      name: 'triage',
      modelOrServer: 'agent://triage',
    } as TraceRun['steps'][number];
    const steps = [turn, ...recorded.steps].map((step, stepIndex) =>
      Object.assign({}, step, { stepIndex, parentStepIndex: stepIndex === 0 ? null : 0 }),
    );
    const fork = new ForkSession({
      parentRun: { ...recorded, steps },
      newRunId: 'run-agents',
      forkStepIndex: 3,
      liveExecutor: async () => {
        throw new Error('unreachable');
      },
    });
    for (const { kind, name, modelOrServer, request } of recorded.steps.slice(0, 2)) {
      // oxlint-disable-next-line no-await-in-loop -- a fork executes its steps strictly in order
      const step = await fork.executeStep({ kind, name, modelOrServer, request });
      expect(step.replayedFromCassette).toBe(true);
    }
    expect(fork.toRun().steps.map((step) => [step.stepIndex, step.name])).toEqual([
      [0, 'triage'],
      [1, 'plan'],
      [2, 'tools/call:read_metrics'],
    ]);
  });

  it('throws ReplayDivergenceError when a pre-fork step alters request semantics', async () => {
    const parentRun = makeFixtureRun();
    const fork = new ForkSession({
      parentRun,
      newRunId: 'run-diverged',
      forkStepIndex: 2,
      liveExecutor: async () => ({
        durationMs: 1,
        ttftMs: null,
        inputTokens: 0,
        outputTokens: 0,
        costMicrodollars: 0,
        response: null,
      }),
    });

    await expect(
      fork.executeStep({
        kind: 'llm_completion',
        name: 'plan',
        modelOrServer: 'claude-sonnet-4-6',
        request: { messages: [{ role: 'user', content: 'mutated prompt before fork' }], temp: 0 },
      }),
    ).rejects.toBeInstanceOf(ReplayDivergenceError);
  });
});

const parallelCall = (name: string) => ({
  kind: 'mcp_tool_call' as const,
  name,
  modelOrServer: 'mcp://fs',
  request: { name },
});

const forkAtTheStart = (durations: { readonly [name: string]: number }) => {
  const indexes: number[] = [];
  const session = new ForkSession({
    parentRun: makeFixtureRun(),
    newRunId: 'run-parallel',
    forkStepIndex: 0,
    nowMs: 1_000,
    liveExecutor: async (index, req) => {
      indexes.push(index);
      const durationMs = durations[req.name];
      // Shorter steps finish first, whatever order they started in.
      await new Promise((resolve) => setTimeout(resolve, durationMs ?? 0));
      if (durationMs === undefined) throw new Error(`${req.name} failed`);
      return {
        durationMs,
        ttftMs: null,
        inputTokens: 0,
        outputTokens: 0,
        costMicrodollars: 0,
        response: req.name,
      };
    },
  });
  return { session, indexes };
};

describe('ForkSession with parallel steps', () => {
  it('numbers steps in the order they start and records a valid run', async () => {
    const { session, indexes } = forkAtTheStart({ a: 30, b: 1, c: 10 });
    const steps = await Promise.all(
      ['a', 'b', 'c'].map((n) => session.executeStep(parallelCall(n))),
    );
    expect(steps.map((s) => [s.name, s.stepIndex, s.startedAtMs])).toEqual([
      ['a', 0, 1_000],
      ['b', 1, 1_000],
      ['c', 2, 1_000],
    ]);
    expect(indexes).toEqual([0, 1, 2]);
    const next = await session.executeStep(parallelCall('b'));
    expect([next.stepIndex, next.startedAtMs]).toEqual([3, 1_030]);
    const run = parseTraceRun(session.toRun());
    expect(run.steps.map((s) => s.name)).toEqual(['a', 'b', 'c', 'b']);
  });

  it('gives the index of a failed step to the next one', async () => {
    const { session, indexes } = forkAtTheStart({ a: 1, c: 5 });
    const settled = await Promise.allSettled(
      ['a', 'broken', 'c'].map((n) => session.executeStep(parallelCall(n))),
    );
    expect(settled.map((s) => s.status)).toEqual(['fulfilled', 'rejected', 'fulfilled']);
    const unfinished = parseTraceRun(session.toRun());
    expect(unfinished.steps.map((s) => [s.name, s.stepIndex])).toEqual([
      ['a', 0],
      ['c', 1],
    ]);
    const retried = await session.executeStep(parallelCall('a'));
    expect(retried.stepIndex).toBe(1);
    expect(indexes).toEqual([0, 1, 2, 1]);
    expect(session.toRun().steps.map((s) => s.name)).toEqual(['a', 'a', 'c']);
  });
});

describe('Cassette', () => {
  it('answers calls in any order, each recording once', () => {
    const { steps } = makeFixtureRun();
    const again = steps.map((step) => Object.assign({}, step, { response: 'the second time' }));
    const cassette = new Cassette([...steps, ...again]);
    expect(cassette.unplayed).toBe(6);
    for (const step of steps.toReversed()) {
      const reordered = Object.fromEntries(Object.entries(step.request as object).toReversed());
      expect(cassette.play(step.kind, step.modelOrServer, reordered)).toBe(step);
    }
    for (const step of steps) {
      const { response } = cassette.play(step.kind, step.modelOrServer, step.request);
      expect(response).toBe('the second time');
    }
    expect(cassette.unplayed).toBe(0);
    const [first] = steps;
    if (!first) throw new Error('fixture has no steps');
    expect(() => cassette.play(first.kind, first.modelOrServer, first.request)).toThrow(
      CassetteMissError,
    );
  });

  it('does not answer another model, kind or request', () => {
    const run = makeFixtureRun();
    const [first] = run.steps;
    if (!first) throw new Error('fixture has no steps');
    const cassette = Cassette.fromRun(run);
    for (const [kind, target, request] of [
      ['embedding', first.modelOrServer, first.request],
      [first.kind, 'another-model', first.request],
      [first.kind, first.modelOrServer, { messages: [], temp: 0 }],
    ] as const) {
      expect(() => cassette.play(kind, target, request)).toThrow(CassetteMissError);
    }
    expect(cassette.unplayed).toBe(run.steps.length);
  });
});

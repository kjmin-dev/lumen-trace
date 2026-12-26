import { readFileSync } from 'node:fs';
import { describe, expect, it } from 'vitest';
import {
  ForkSession,
  parseTraceBundle,
  ReplayDivergenceError,
  stringifyTraceBundle,
  toTimelineSwimlanes,
  TraceBundleError,
} from '../src/index.js';

// Written by `lumen-trace export`; `committed_demo_bundle_matches_a_fresh_export` keeps it current.
const raw: unknown = JSON.parse(
  readFileSync(new URL('../../../fixtures/demo-bundle.json', import.meta.url), 'utf8'),
);

function thrown(fn: () => unknown): unknown {
  try {
    fn();
  } catch (error) {
    return error;
  }
  return undefined;
}

function mutated(edit: (bundle: { runs: { [key: string]: unknown }[] }) => void): unknown {
  const copy = structuredClone(raw) as { runs: { [key: string]: unknown }[] };
  edit(copy);
  return copy;
}

describe('parseTraceBundle', () => {
  it('reads a bundle exported from a real .trace archive', () => {
    const bundle = parseTraceBundle(raw);
    expect(bundle.runs.map((r) => [r.runId, r.parentRunId, r.steps.length])).toEqual([
      ['run_01jdx9root', null, 3],
      ['run_01jdx9fork', 'run_01jdx9root', 2],
    ]);
    const [root] = bundle.runs;
    expect(root?.steps[1]?.kind).toBe('mcp_tool_call');
    expect(root?.steps[0]?.cassetteKey).toMatch(/^[0-9a-f]{64}$/);
  });

  it('shares a payload between the steps that name it', () => {
    const [root, fork] = parseTraceBundle(raw).runs;
    expect(fork?.steps[0]?.request).toBe(root?.steps[0]?.request);
  });

  it('reads the first layout, which wrote payloads in the steps', () => {
    const bundle = parseTraceBundle(raw);
    const inline: unknown = JSON.parse(JSON.stringify({ ...bundle, version: 1 }));
    expect(parseTraceBundle(inline)).toEqual(bundle);
    const steps = (inline as { runs: { steps: { [key: string]: unknown }[] }[] }).runs[0]?.steps;
    delete steps?.[2]?.['response'];
    expect((thrown(() => parseTraceBundle(inline)) as TraceBundleError).path).toBe(
      '$.runs[0].steps[2].response',
    );
  });

  it('reads what stringifyTraceBundle writes', () => {
    const { runs } = parseTraceBundle(raw);
    expect(parseTraceBundle(JSON.parse(stringifyTraceBundle(runs))).runs).toEqual(runs);
  });

  it('accepts tool calls and embeddings recorded from OpenTelemetry spans', () => {
    const withKinds = mutated((b) => {
      const steps = b.runs[0]?.['steps'] as { [key: string]: unknown }[];
      if (steps[0]) steps[0]['kind'] = 'embedding';
      if (steps[1]) steps[1]['kind'] = 'tool_call';
    });
    const [root] = parseTraceBundle(withKinds).runs;
    if (!root) throw new Error('fixture has no root run');
    expect(root.steps.map((s) => s.kind).slice(0, 2)).toEqual(['embedding', 'tool_call']);
    expect(toTimelineSwimlanes(root).map((l) => l.trackId)).toEqual([
      'track-llm',
      'track-mcp',
      'track-llm',
    ]);
  });

  it.each([
    ['wrong format', mutated((b) => Object.assign(b, { format: 'other' })), '$.format'],
    ['future version', mutated((b) => Object.assign(b, { version: 99 })), '$.version'],
    [
      'unknown step kind',
      mutated((b) => {
        const steps = b.runs[0]?.['steps'] as { [key: string]: unknown }[];
        if (steps[0]) steps[0]['kind'] = 'teleport';
      }),
      '$.runs[0].steps[0].kind',
    ],
    [
      'fractional token count',
      mutated((b) => {
        const steps = b.runs[0]?.['steps'] as { [key: string]: unknown }[];
        if (steps[1]) steps[1]['inputTokens'] = 1.5;
      }),
      '$.runs[0].steps[1].inputTokens',
    ],
    [
      'missing payload',
      mutated((b) => {
        const steps = b.runs[0]?.['steps'] as { [key: string]: unknown }[];
        if (steps[1]) steps[1]['requestHash'] = 'beef';
      }),
      '$.runs[0].steps[1].requestHash',
    ],
    [
      'missing response',
      mutated((b) => {
        const steps = b.runs[0]?.['steps'] as { [key: string]: unknown }[];
        if (steps[2]) delete steps[2]['responseHash'];
      }),
      '$.runs[0].steps[2].responseHash',
    ],
    [
      'unknown outcome',
      mutated((b) => {
        const steps = b.runs[0]?.['steps'] as { [key: string]: unknown }[];
        if (steps[0]) steps[0]['outcome'] = 'fine';
      }),
      '$.runs[0].steps[0].outcome',
    ],
    [
      'step made under one that is not there',
      mutated((b) => {
        const steps = b.runs[0]?.['steps'] as { [key: string]: unknown }[];
        if (steps[1]) steps[1]['parentStepIndex'] = 99;
      }),
      '$.runs[0].steps[1].parentStepIndex',
    ],
    [
      'steps out of order',
      mutated((b) => {
        const steps = b.runs[0]?.['steps'] as unknown[];
        steps.reverse();
      }),
      '$.runs[0].steps[0].stepIndex',
    ],
    [
      'dangling parent',
      mutated((b) => {
        if (b.runs[1]) b.runs[1]['parentRunId'] = 'run_missing';
      }),
      '$.runs[1].parentRunId',
    ],
  ])('rejects %s', (_name, input, path) => {
    const error = thrown(() => parseTraceBundle(input));
    expect(error).toBeInstanceOf(TraceBundleError);
    expect((error as TraceBundleError).path).toBe(path);
  });
});

describe('ForkSession over an exported run', () => {
  it('replays the prefix of a run whose cassette keys are archive SHA-256 digests', async () => {
    const parentRun = parseTraceBundle(raw).runs[0];
    if (!parentRun) throw new Error('fixture has no root run');
    let live = 0;
    const fork = new ForkSession({
      parentRun,
      newRunId: 'run_console_fork',
      forkStepIndex: 2,
      nowMs: 0,
      liveExecutor: async () => {
        live += 1;
        return {
          durationMs: 5,
          ttftMs: 1,
          inputTokens: 1,
          outputTokens: 1,
          costMicrodollars: 1,
          response: { decision: 'hold' },
        };
      },
    });
    for (const step of parentRun.steps) {
      // oxlint-disable-next-line no-await-in-loop -- a fork executes its steps strictly in order
      const replayed = await fork.executeStep({
        kind: step.kind,
        name: step.name,
        modelOrServer: step.modelOrServer,
        request: step.request,
      });
      expect(replayed.replayedFromCassette).toBe(step.stepIndex < 2);
    }
    expect(live).toBe(1);
  });

  it('still reports divergence against the recorded request', async () => {
    const parentRun = parseTraceBundle(raw).runs[0];
    if (!parentRun) throw new Error('fixture has no root run');
    const fork = new ForkSession({
      parentRun,
      newRunId: 'run_console_fork',
      forkStepIndex: 1,
      liveExecutor: async () => {
        throw new Error('unreachable');
      },
    });
    await expect(
      fork.executeStep({
        kind: 'llm_completion',
        name: 'classify_alert',
        modelOrServer: 'claude-sonnet-4-6',
        request: { messages: [{ role: 'user', content: 'a different alert' }] },
      }),
    ).rejects.toBeInstanceOf(ReplayDivergenceError);
  });
});

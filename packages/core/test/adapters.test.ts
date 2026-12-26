import { describe, expect, it } from 'vitest';
import {
  type JsonValue,
  type RunSummary,
  type StepKind,
  type StepSummary,
  tokenArrivals,
  toTimelineSwimlanes,
} from '../src/index.js';

function step(
  stepIndex: number,
  kind: StepKind,
  startedAtMs: number,
  parentStepIndex: number | null = null,
): StepSummary {
  return {
    stepIndex,
    kind,
    name: `step ${stepIndex}`,
    modelOrServer: 'm',
    cassetteKey: '0000000000000000',
    startedAtMs,
    durationMs: 10,
    ttftMs: null,
    inputTokens: 0,
    outputTokens: 0,
    costMicrodollars: 0,
    replayedFromCassette: false,
    outcome: 'ok',
    parentStepIndex,
  };
}

const run = (steps: readonly StepSummary[]): RunSummary => ({
  runId: 'run',
  agentName: 'agent',
  createdAtMs: 1_000,
  parentRunId: null,
  forkStepIndex: null,
  steps,
});

describe('toTimelineSwimlanes', () => {
  it('gives each agent lanes of its own', () => {
    const clips = toTimelineSwimlanes(
      run([
        step(0, 'subagent_spawn', 1_000),
        step(1, 'llm_completion', 1_010, 0),
        step(2, 'subagent_spawn', 1_020, 0),
        step(3, 'subagent_spawn', 1_020, 0),
        step(4, 'llm_completion', 1_030, 2),
        step(5, 'llm_completion', 1_030, 3),
        step(6, 'mcp_tool_call', 1_040, 5),
        step(7, 'tool_call', 1_050),
      ]),
    );
    expect(clips.map((clip) => clip.trackId)).toEqual([
      'track-agent',
      'track-llm:0',
      'track-agent',
      'track-agent',
      'track-llm:2',
      'track-llm:3',
      // Made under a model call, which was made under agent 3.
      'track-mcp:3',
      'track-mcp',
    ]);
    expect(clips.map((clip) => clip.startMs)).toEqual([0, 10, 20, 20, 30, 30, 40, 50]);
  });

  it('survives parents that name each other or nothing', () => {
    const clips = toTimelineSwimlanes(
      run([
        step(0, 'llm_completion', 1_000, 1),
        step(1, 'llm_completion', 1_000, 0),
        step(2, 'llm_completion', 1_000, 9),
      ]),
    );
    expect(clips.map((clip) => clip.trackId)).toEqual(['track-llm', 'track-llm', 'track-llm']);
  });
});

const stream = (...events: JsonValue[]): JsonValue => ({
  status: 200,
  events: events.map((data, i) => ({ ms: 10 * i, data })),
});

describe('tokenArrivals', () => {
  it('reads when text and other output arrived, for every provider', () => {
    for (const [response, expected] of [
      [
        stream(
          { choices: [{ delta: { role: 'assistant', content: '' } }] },
          { choices: [{ delta: { content: 'Hel' } }] },
          { choices: [{ delta: { tool_calls: [{ index: 0 }] } }] },
          { choices: [], usage: { completion_tokens: 2 } },
          '[DONE]',
        ),
        [
          { ms: 10, text: 'Hel' },
          { ms: 20, text: '' },
        ],
      ],
      [
        stream(
          { type: 'message_start', message: {} },
          { type: 'content_block_start', content_block: { type: 'text', text: '' } },
          { type: 'content_block_delta', delta: { type: 'thinking_delta', thinking: 'hm' } },
          { type: 'content_block_delta', delta: { type: 'text_delta', text: 'lo' } },
          { type: 'message_stop' },
        ),
        [
          { ms: 20, text: '' },
          { ms: 30, text: 'lo' },
        ],
      ],
      [
        stream(
          { type: 'response.created' },
          { type: 'response.output_text.delta', delta: 'a' },
          { type: 'response.function_call_arguments.delta', delta: '{' },
        ),
        [
          { ms: 10, text: 'a' },
          { ms: 20, text: '' },
        ],
      ],
      [
        stream({
          candidates: [
            { content: { parts: [{ text: 'why', thought: true }, { text: 'a' }, { text: 'b' }] } },
          ],
        }),
        [{ ms: 0, text: 'ab' }],
      ],
    ] as const) {
      expect(tokenArrivals(response)).toEqual(expected);
    }
  });

  it('finds none in other responses and in recordings without arrival times', () => {
    for (const response of [
      null,
      'text',
      [],
      { status: 200, body: {} },
      { events: 'none' },
      { events: [null, { data: { choices: [{ delta: { content: 'a' } }] } }] },
    ]) {
      expect(tokenArrivals(response)).toEqual([]);
    }
  });
});

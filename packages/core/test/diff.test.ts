import { describe, expect, it } from 'vitest';
import {
  compareFork,
  diffJson,
  diffText,
  formatPath,
  type JsonValue,
  type TextSegment,
  type TraceRun,
  type TraceStep,
} from '../src/index.js';

const side = (segments: readonly TextSegment[], drop: TextSegment['kind']) =>
  segments
    .filter((s) => s.kind !== drop)
    .map((s) => s.text)
    .join('');

const changes = (before: JsonValue, after: JsonValue) =>
  diffJson(before, after).map((c) => [formatPath(c.path), c.before, c.after]);

const answer = (args: string) => ({
  status: 200,
  body: {
    choices: [
      {
        message: {
          content: null,
          tool_calls: [
            { function: { name: 'query', arguments: args } },
            ...(args.includes('deep') ? [{ function: { name: 'open', arguments: '{}' } }] : []),
          ],
        },
      },
    ],
  },
});

const run = (
  runId: string,
  parentRunId: string | null,
  forkStepIndex: number | null,
  steps: readonly TraceStep[],
): TraceRun => ({ runId, agentName: 'a', createdAtMs: 0, parentRunId, forkStepIndex, steps });

const step = (stepIndex: number, system: string, args: string, replayed = false): TraceStep => ({
  stepIndex,
  kind: 'llm_completion',
  name: 'POST /v1/chat/completions',
  modelOrServer: 'm',
  cassetteKey: 'k',
  startedAtMs: 0,
  durationMs: replayed ? 0 : 900,
  ttftMs: null,
  inputTokens: 10,
  outputTokens: 5,
  costMicrodollars: replayed ? 0 : 70,
  replayedFromCassette: replayed,
  request: { messages: [{ role: 'system', content: system }] },
  response: answer(args),
});

describe('diffText', () => {
  it('marks the words that changed', () => {
    expect(diffText('You are terse.\nUse tools.\n', 'You are thorough.\nUse tools.\n')).toEqual([
      { kind: 'same', text: 'You are ' },
      { kind: 'removed', text: 'terse' },
      { kind: 'added', text: 'thorough' },
      { kind: 'same', text: '.\nUse tools.\n' },
    ]);
  });

  it.each([
    ['', ''],
    ['', 'new'],
    ['old', ''],
    ['same', 'same'],
    ['a\nb\nc', 'a\nc\nd'],
    ['한국어 프롬프트 🦀', '한국어 지시문 🦀!'],
    ['a\r\nb\n\n\nc', 'b\n\nc\n'],
  ])('keeps both texts whole: %j to %j', (before, after) => {
    const segments = diffText(before, after);
    expect(side(segments, 'added')).toBe(before);
    expect(side(segments, 'removed')).toBe(after);
  });

  it('stays bounded on long texts with nothing in common', () => {
    const before = Array.from({ length: 30_000 }, (_, i) => `a${i}\n`).join('');
    const after = Array.from({ length: 30_000 }, (_, i) => `b${i}\n`).join('');
    const segments = diffText(before, after);
    expect(side(segments, 'added')).toBe(before);
    expect(side(segments, 'removed')).toBe(after);
  });
});

describe('diffJson', () => {
  it('reports what changed and where, ignoring key order', () => {
    expect(changes({ a: 1, b: { c: [1, 2] } }, { b: { c: [1, 2] }, a: 1 })).toEqual([]);
    expect(changes({ a: 1, b: { c: 2 }, d: null }, { a: 1, b: { c: 3 }, e: null })).toEqual([
      ['b.c', 2, 3],
      ['d', null, undefined],
      ['e', undefined, null],
    ]);
    expect(changes([1], { 0: 1 })).toEqual([['', [1], { 0: 1 }]]);
  });

  it('aligns array items, so an insertion is one change', () => {
    const [a, b, c] = [{ name: 'a' }, { name: 'b', strict: false }, { name: 'c' }];
    expect(changes({ tools: [a, b, c] }, { tools: [{ name: 'new' }, a, b, c] })).toEqual([
      ['tools[0]', undefined, { name: 'new' }],
    ]);
    expect(changes([a, b, c], [a, c])).toEqual([['[1]', b, undefined]]);
    expect(changes([a, b, c], [a, { name: 'b', strict: true }, c])).toEqual([
      ['[1].strict', false, true],
    ]);
  });
});

describe('compareFork', () => {
  const root = run('root', null, null, [step(0, 'A', '{"d":1}'), step(1, 'B', '{"d":1}')]);
  const later = run('later', 'root', 1, [
    step(0, 'A', '{"d":1}', true),
    step(1, 'C', '{"d":2,"mode":"deep"}'),
  ]);

  it('compares the live step with the recording it replaced', () => {
    const comparison = compareFork([root, later], later);
    expect(comparison?.before).toBe(root.steps[1]);
    expect(comparison?.request.map((c) => [formatPath(c.path), c.before, c.after])).toEqual([
      ['messages[0].content', 'B', 'C'],
    ]);
    expect(comparison?.toolCalls).toEqual([
      {
        before: { name: 'query', arguments: { d: 1 } },
        after: { name: 'query', arguments: { d: 2, mode: 'deep' } },
        arguments: [
          { path: ['d'], before: 1, after: 2 },
          { path: ['mode'], before: undefined, after: 'deep' },
        ],
      },
      { before: null, after: { name: 'open', arguments: {} }, arguments: [] },
    ]);
  });

  it('looks through cassette copies to the live recording', () => {
    const again = run('again', 'later', 0, [step(0, 'Z', '{}')]);
    expect(compareFork([root, later, again], again)?.before).toBe(root.steps[0]);
  });

  it('is null without a live fork step or a parent to compare with', () => {
    expect(compareFork([root], root)).toBeNull();
    expect(compareFork([later], later)).toBeNull();
    const pending = run('pending', 'root', 1, [step(0, 'A', '{}', true)]);
    expect(compareFork([root, pending], pending)).toBeNull();
    const copied = [step(0, 'A', '{}', true)];
    const cycle = [run('x', 'y', 0, copied), run('y', 'x', 0, copied)];
    const child = run('child', 'x', 0, [step(0, 'B', '{}')]);
    expect(compareFork([...cycle, child], child)?.before.replayedFromCassette).toBe(true);
  });
});

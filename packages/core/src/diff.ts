import { canonicallyEqual } from './cassette.js';
import { type JsonPath, type ModelAnswer, readModelAnswer, type ToolCall } from './llm.js';
import type { JsonValue, RunSummary, StepSummary, TraceRun, TraceStep } from './types.js';

export type DiffKind = 'same' | 'removed' | 'added';

export interface TextSegment {
  readonly kind: DiffKind;
  readonly text: string;
}

/** A value that differs at `path`. `before` is `undefined` where it was added, `after` where removed. */
export interface JsonChange {
  readonly path: JsonPath;
  readonly before: JsonValue | undefined;
  readonly after: JsonValue | undefined;
}

export interface ToolCallChange {
  readonly before: ToolCall | null;
  readonly after: ToolCall | null;
  /** What differs between the arguments of a call both answers made. */
  readonly arguments: readonly JsonChange[];
}

/** A fork's live step against the recorded step it replaced. */
export interface StepComparison {
  readonly before: TraceStep;
  readonly after: TraceStep;
  readonly request: readonly JsonChange[];
  readonly answers: { readonly before: ModelAnswer; readonly after: ModelAnswer };
  readonly toolCalls: readonly ToolCallChange[];
}

/** Largest table the alignment fills; past it the differing middle counts as wholly replaced. */
const MAX_CELLS = 4_000_000;

interface Edit<T> {
  readonly kind: DiffKind;
  /** The item, from `b` where both sides have it. */
  readonly item: T;
  /** Index in `a`, and in `b`; -1 where that side lacks it. */
  readonly from: number;
  readonly to: number;
}

/** Aligns two lists on a longest common subsequence; at a change, removals come before additions. */
function align<T>(a: readonly T[], b: readonly T[], same: (x: T, y: T) => boolean): Edit<T>[] {
  const at = (items: readonly T[], i: number) => items[i] as T;
  let start = 0;
  while (start < a.length && start < b.length && same(at(a, start), at(b, start))) start += 1;
  let endA = a.length;
  let endB = b.length;
  while (endA > start && endB > start && same(at(a, endA - 1), at(b, endB - 1))) {
    endA -= 1;
    endB -= 1;
  }
  const edits: Edit<T>[] = [];
  const keep = (from: number, to: number) =>
    edits.push({ kind: 'same', item: at(b, to), from, to });
  for (let i = 0; i < start; i += 1) keep(i, i);

  const rows = endA - start;
  const cols = endB - start;
  const width = cols + 1;
  const aligned = rows * cols <= MAX_CELLS;
  // lengths[i * width + j]: longest common subsequence of a[start + i..endA] and b[start + j..endB].
  const lengths = new Uint32Array(aligned ? (rows + 1) * width : 0);
  const length = (i: number, j: number) => lengths[i * width + j] ?? 0;
  if (aligned) {
    for (let i = rows - 1; i >= 0; i -= 1) {
      for (let j = cols - 1; j >= 0; j -= 1) {
        lengths[i * width + j] = same(at(a, start + i), at(b, start + j))
          ? length(i + 1, j + 1) + 1
          : Math.max(length(i + 1, j), length(i, j + 1));
      }
    }
  }
  let i = 0;
  let j = 0;
  while (i < rows || j < cols) {
    const [from, to] = [start + i, start + j];
    if (aligned && i < rows && j < cols && same(at(a, from), at(b, to))) {
      keep(from, to);
      i += 1;
      j += 1;
    } else if (i < rows && (j === cols || length(i + 1, j) >= length(i, j + 1))) {
      edits.push({ kind: 'removed', item: at(a, from), from, to: -1 });
      i += 1;
    } else {
      edits.push({ kind: 'added', item: at(b, to), from: -1, to });
      j += 1;
    }
  }
  for (let k = 0; endA + k < a.length; k += 1) keep(endA + k, endB + k);
  return edits;
}

const sameString = (x: string, y: string) => x === y;

/** Splits edits into runs of unchanged items and hunks of removals and additions between them. */
function hunks<T>(edits: readonly Edit<T>[]): Edit<T>[][] {
  const groups: Edit<T>[][] = [];
  for (const edit of edits) {
    const group = groups.at(-1);
    if (group && (group[0]?.kind === 'same') === (edit.kind === 'same')) group.push(edit);
    else groups.push([edit]);
  }
  return groups;
}

function joined(edits: readonly Edit<string>[], kind: DiffKind): string {
  return edits
    .filter((edit) => edit.kind === kind)
    .map((edit) => edit.item)
    .join('');
}

const lines = (text: string) => text.match(/[^\n]*\n|[^\n]+$/g) ?? [];
const words = (text: string) => text.match(/\s+|[\p{L}\p{N}_]+|[^\s\p{L}\p{N}_]/gu) ?? [];

/** Differences between two texts: aligned by line, then by word within lines that changed. */
export function diffText(before: string, after: string): readonly TextSegment[] {
  const segments: { kind: DiffKind; text: string }[] = [];
  const push = (kind: DiffKind, text: string) => {
    if (text === '') return;
    const last = segments.at(-1);
    if (last?.kind === kind) last.text += text;
    else segments.push({ kind, text });
  };
  for (const hunk of hunks(align(lines(before), lines(after), sameString))) {
    if (hunk[0]?.kind === 'same') {
      push('same', joined(hunk, 'same'));
      continue;
    }
    const byWord = align(words(joined(hunk, 'removed')), words(joined(hunk, 'added')), sameString);
    for (const group of hunks(byWord)) {
      for (const kind of ['same', 'removed', 'added'] as const) push(kind, joined(group, kind));
    }
  }
  return segments;
}

/**
 * Where two JSON values differ, ignoring object key order. Array items are aligned first, so inserting a
 * message or a tool is one addition. Paths index the new value, except for removed items.
 */
export function diffJson(
  before: JsonValue,
  after: JsonValue,
  path: JsonPath = [],
): readonly JsonChange[] {
  if (canonicallyEqual(before, after)) return [];
  if (Array.isArray(before) && Array.isArray(after)) {
    const edits = align<JsonValue>(before, after, canonicallyEqual);
    return hunks(edits).flatMap((hunk) => {
      const removed = hunk.filter((edit) => edit.kind === 'removed');
      const added = hunk.filter((edit) => edit.kind === 'added');
      // Within a hunk, items at the same position are one item that changed.
      return Array.from({ length: Math.max(removed.length, added.length) }, (_, i) => {
        const [old, fresh] = [removed[i], added[i]];
        if (old && fresh) return diffJson(old.item, fresh.item, [...path, fresh.to]);
        return [
          {
            path: [...path, (fresh ?? old)?.[fresh ? 'to' : 'from'] ?? i],
            before: old?.item,
            after: fresh?.item,
          },
        ];
      }).flat();
    });
  }
  if (isPlainObject(before) && isPlainObject(after)) {
    const keys = [...new Set([...Object.keys(before), ...Object.keys(after)])].toSorted();
    return keys.flatMap((key): readonly JsonChange[] => {
      const old = Object.hasOwn(before, key) ? before[key] : undefined;
      const fresh = Object.hasOwn(after, key) ? after[key] : undefined;
      return old === undefined || fresh === undefined
        ? [{ path: [...path, key], before: old, after: fresh }]
        : diffJson(old, fresh, [...path, key]);
    });
  }
  return [{ path, before, after }];
}

function isPlainObject(value: JsonValue): value is { readonly [key: string]: JsonValue } {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function diffToolCalls(
  before: readonly ToolCall[],
  after: readonly ToolCall[],
): readonly ToolCallChange[] {
  return align(before, after, (x, y) => x.name === y.name).map(({ from, to }) => {
    const [old, fresh] = [before[from] ?? null, after[to] ?? null];
    return {
      before: old,
      after: fresh,
      arguments: old && fresh ? diffJson(old.arguments, fresh.arguments) : [],
    };
  });
}

export function compareSteps(before: TraceStep, after: TraceStep): StepComparison {
  const answers = {
    before: readModelAnswer(before.response),
    after: readModelAnswer(after.response),
  };
  return {
    before,
    after,
    request: diffJson(before.request, after.request),
    answers,
    toolCalls: diffToolCalls(answers.before.toolCalls, answers.after.toolCalls),
  };
}

/**
 * The step a fork ran live and the one it replaced, or `null` when `run` is not a fork, has not run its fork
 * step, or its parent is not among `runs`. A parent that is itself a fork may hold only a cassette copy of
 * the step, with no time or cost; the live recording it was copied from is returned.
 */
export function forkedSteps<S extends StepSummary>(
  runs: readonly RunSummary<S>[],
  run: RunSummary<S>,
): { readonly before: S; readonly after: S } | null {
  const index = run.forkStepIndex;
  if (index === null) return null;
  const after = run.steps[index];
  const parentOf = (child: RunSummary<S>) => runs.find((r) => r.runId === child.parentRunId);
  let ancestor = parentOf(run);
  // An archive from elsewhere could claim a cycle of parents; no lineage is longer than the run list.
  for (
    let hops = 0;
    hops < runs.length && ancestor?.steps[index]?.replayedFromCassette;
    hops += 1
  ) {
    ancestor = parentOf(ancestor) ?? ancestor;
  }
  const before = ancestor?.steps[index];
  return before && after && !after.replayedFromCassette ? { before, after } : null;
}

/** Compares the steps `forkedSteps` finds, or returns `null` when it finds none. */
export function compareFork(runs: readonly TraceRun[], run: TraceRun): StepComparison | null {
  const steps = forkedSteps(runs, run);
  return steps && compareSteps(steps.before, steps.after);
}

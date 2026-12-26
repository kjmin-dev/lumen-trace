import {
  diffText,
  formatPath,
  type JsonChange,
  type JsonValue,
  type ModelAnswer,
  type StepComparison,
  type TextSegment,
  type ToolCallChange,
  type TraceStep,
} from '@lumen-trace/core';
import { useMemo } from 'react';

const dollars = (micros: number) => `$${(micros / 1_000_000).toFixed(6)}`;
const count = (value: number) => value.toLocaleString('en-US');
const milliseconds = (value: number) => `${count(value)} ms`;

function cost(step: TraceStep): number | null {
  // The recorder stores 0 for a model its price table lacks.
  const unpriced = step.costMicrodollars === 0 && step.inputTokens + step.outputTokens > 0;
  return unpriced ? null : step.costMicrodollars;
}

const METRICS: readonly {
  readonly name: string;
  readonly read: (step: TraceStep) => number | null;
  readonly format: (value: number) => string;
  readonly missing: string;
}[] = [
  { name: 'Cost', read: cost, format: dollars, missing: 'no price' },
  { name: 'Input tokens', read: (s) => s.inputTokens, format: count, missing: '–' },
  { name: 'Output tokens', read: (s) => s.outputTokens, format: count, missing: '–' },
  { name: 'Latency', read: (s) => s.durationMs, format: milliseconds, missing: '–' },
  { name: 'First token', read: (s) => s.ttftMs, format: milliseconds, missing: '–' },
];

function change(before: number | null, after: number | null, format: (v: number) => string) {
  if (before === null || after === null) return '–';
  const delta = after - before;
  if (delta === 0) return 'same';
  const percent =
    before === 0
      ? ''
      : ` (${delta > 0 ? '+' : '−'}${Math.abs((delta / before) * 100).toFixed(0)}%)`;
  return `${delta > 0 ? '+' : '−'}${format(Math.abs(delta))}${percent}`;
}

function Metrics({ before, after }: { readonly before: TraceStep; readonly after: TraceStep }) {
  return (
    <table className="w-full text-left font-mono text-xs">
      <thead className="text-zinc-500">
        <tr>
          <th scope="col" className="py-1 font-normal">
            Metric
          </th>
          <th scope="col" className="py-1 font-normal">
            Recorded
          </th>
          <th scope="col" className="py-1 font-normal">
            Fork
          </th>
          <th scope="col" className="py-1 font-normal">
            Change
          </th>
        </tr>
      </thead>
      <tbody className="text-zinc-200">
        {METRICS.map(({ name, read, format, missing }) => {
          const [old, fresh] = [read(before), read(after)];
          return (
            <tr key={name} className="border-t border-zinc-800">
              <th scope="row" className="py-1.5 font-normal text-zinc-400">
                {name}
              </th>
              <td>{old === null ? missing : format(old)}</td>
              <td>{fresh === null ? missing : format(fresh)}</td>
              <td>{change(old, fresh, format)}</td>
            </tr>
          );
        })}
      </tbody>
    </table>
  );
}

const shown = (value: JsonValue | undefined) =>
  value === undefined
    ? undefined
    : typeof value === 'string'
      ? value
      : JSON.stringify(value, null, 2);

/** The differences between two texts, each identified by where it ends among them. */
function positioned(before: string, after: string) {
  const segments: (TextSegment & { readonly end: number })[] = [];
  let end = 0;
  for (const { kind, text } of diffText(before, after)) {
    end += text.length;
    segments.push({ kind, text, end });
  }
  return segments;
}

/** Two texts side by side, each with its own changes marked. */
function SideBySide({
  before,
  after,
}: {
  readonly before: string | undefined;
  readonly after: string | undefined;
}) {
  const segments = useMemo(() => positioned(before ?? '', after ?? ''), [before, after]);
  const side = (hidden: 'added' | 'removed', text: string | undefined) => (
    <pre className="max-h-72 overflow-auto whitespace-pre-wrap break-words rounded-lg bg-zinc-950 p-3 font-mono text-xs text-zinc-300">
      {text === undefined ? (
        <span className="text-zinc-600">absent</span>
      ) : text === '' ? (
        <span className="text-zinc-600">empty</span>
      ) : (
        segments
          .filter((segment) => segment.kind !== hidden)
          .map((segment) =>
            segment.kind === 'removed' ? (
              <del key={segment.end} className="bg-red-500/25 text-red-200 no-underline">
                {segment.text}
              </del>
            ) : segment.kind === 'added' ? (
              <ins key={segment.end} className="bg-emerald-500/25 text-emerald-200 no-underline">
                {segment.text}
              </ins>
            ) : (
              <span key={segment.end}>{segment.text}</span>
            ),
          )
      )}
    </pre>
  );
  return (
    <div className="grid gap-2 md:grid-cols-2">
      {side('added', before)}
      {side('removed', after)}
    </div>
  );
}

function Changes({ changes }: { readonly changes: readonly JsonChange[] }) {
  return changes.map((c) => (
    <div
      // A removed and an added array item can have the same index.
      key={`${formatPath(c.path)} ${c.before === undefined} ${c.after === undefined}`}
      className="space-y-1"
    >
      <p className="font-mono text-xs text-zinc-400">{formatPath(c.path) || '(whole value)'}</p>
      <SideBySide before={shown(c.before)} after={shown(c.after)} />
    </div>
  ));
}

function ToolCalls({ calls }: { readonly calls: readonly ToolCallChange[] }) {
  if (calls.length === 0) {
    return <p className="text-xs text-zinc-500">Neither answer calls a tool.</p>;
  }
  return calls.map((call, i) => {
    const verdict =
      call.after === null
        ? 'no longer called'
        : call.before === null
          ? 'newly called'
          : call.arguments.length === 0
            ? 'same arguments'
            : 'arguments changed';
    return (
      // oxlint-disable-next-line react/no-array-index-key -- calls have only their order, and never move
      <div key={i} className="space-y-1" data-testid="tool-call">
        <p className="font-mono text-xs text-zinc-200">
          {(call.after ?? call.before)?.name} <span className="text-zinc-400">· {verdict}</span>
        </p>
        <SideBySide before={shown(call.before?.arguments)} after={shown(call.after?.arguments)} />
      </div>
    );
  });
}

function Failure({ label, answer }: { readonly label: string; readonly answer: ModelAnswer }) {
  return answer.error === null ? null : (
    <p className="rounded-lg border border-red-500/50 bg-red-950/40 px-3 py-2 font-mono text-xs text-red-200">
      {label} failed: {answer.error}
    </p>
  );
}

/** A fork's live step beside the recorded step it replaced. */
export function ForkDiff({ comparison }: { readonly comparison: StepComparison }) {
  const { before, after, request, answers, toolCalls } = comparison;
  return (
    <section
      aria-label="Fork comparison"
      className="space-y-5 rounded-xl border border-zinc-800 bg-zinc-900/60 p-4"
    >
      <h2 className="text-sm font-medium text-zinc-300">
        Step {after.stepIndex}: recorded vs. fork
      </h2>
      <Failure label="The recorded call" answer={answers.before} />
      <Failure label="The fork's call" answer={answers.after} />
      <Metrics before={before} after={after} />
      <div className="space-y-2">
        <h3 className="text-xs font-medium text-zinc-400">What you changed</h3>
        {request.length === 0 ? (
          <p className="text-xs text-zinc-500">Nothing: the same request was run again.</p>
        ) : (
          <Changes changes={request} />
        )}
      </div>
      <div className="space-y-2">
        <h3 className="text-xs font-medium text-zinc-400">Tool calls</h3>
        <ToolCalls calls={toolCalls} />
      </div>
      <div className="space-y-2">
        <h3 className="text-xs font-medium text-zinc-400">Response text</h3>
        <SideBySide before={answers.before.text} after={answers.after.text} />
      </div>
    </section>
  );
}

import {
  diffJson,
  formatPath,
  type JsonValue,
  liveCallPath,
  replaceAt,
  systemPromptSlots,
  type RunSummary,
  type TraceStep,
} from '@lumen-trace/core';
import { useEffect, useId, useRef, useState } from 'react';
import { type DaemonClient, type DaemonRoute, suggestRoute } from './daemon.js';

const TABS = [
  ['prompt', 'System prompt'],
  ['tools', 'Tools'],
  ['request', 'Full request'],
] as const;
type Tab = (typeof TABS)[number][0];

const FIELD =
  'w-full rounded-lg border border-zinc-700 bg-zinc-950 p-3 font-mono text-xs text-zinc-200 focus:border-emerald-500/60 focus:outline-none';

/** `request` without its `tools`, or with them replaced. */
function withTools(request: JsonValue, tools: JsonValue): JsonValue {
  const { tools: _, ...rest } = request as { readonly [key: string]: JsonValue };
  return Array.isArray(tools) && tools.length === 0 ? rest : { ...rest, tools };
}

/** A JSON text area. It keeps what is typed, and passes on each value that parses and has no `problemWith` it. */
function JsonField({
  label,
  value,
  problemWith,
  onValue,
  onProblem,
}: {
  readonly label: string;
  readonly value: JsonValue;
  readonly problemWith: (value: JsonValue) => string | null;
  readonly onValue: (value: JsonValue) => void;
  readonly onProblem: (problem: string | null) => void;
}) {
  const [text, setText] = useState(() => JSON.stringify(value, null, 2));

  function edit(next: string) {
    setText(next);
    try {
      const parsed = JSON.parse(next) as JsonValue;
      const problem = problemWith(parsed);
      onProblem(problem);
      if (problem === null) onValue(parsed);
    } catch (error) {
      onProblem(error instanceof Error ? error.message : String(error));
    }
  }

  return (
    <textarea
      aria-label={label}
      className={`${FIELD} h-80`}
      spellCheck={false}
      value={text}
      onChange={(event) => edit(event.target.value)}
    />
  );
}

/** What happens to the steps before a fork at `index`. */
function prefix(index: number): string {
  if (index === 0) return '';
  return index === 1
    ? 'step 0 replays from cassette, '
    : `steps 0–${index - 1} replay from cassette, `;
}

const listProblem = (value: JsonValue) =>
  Array.isArray(value) ? null : 'Tools must be a JSON array.';
const objectProblem = (value: JsonValue) =>
  typeof value === 'object' && value !== null && !Array.isArray(value)
    ? null
    : 'The request must be a JSON object.';

export interface ForkEditorProps {
  readonly client: DaemonClient;
  readonly routes: readonly DaemonRoute[];
  readonly run: RunSummary;
  readonly step: TraceStep;
  readonly onForked: (fork: RunSummary) => void;
  readonly onClose: () => void;
}

/** Edits one recorded model call and runs it live, forking the run at that step. */
export function ForkEditor({ client, routes, run, step, onForked, onClose }: ForkEditorProps) {
  const [draft, setDraft] = useState<JsonValue>(step.request);
  const [tab, setTab] = useState<Tab>('prompt');
  const [route, setRoute] = useState(() => suggestRoute(step, routes));
  const [problem, setProblem] = useState<string | null>(null);
  const [failure, setFailure] = useState<string | null>(null);
  const [running, setRunning] = useState(false);
  const call = useRef<AbortController | null>(null);
  const id = useId();

  // Closing the editor abandons a call still running, which stops the provider.
  useEffect(() => () => call.current?.abort(), []);

  const slots = systemPromptSlots(draft);
  const edits = diffJson(step.request, draft);
  const target = routes.find((r) => r.name === route);
  const credential = target?.credential;
  const missingKey =
    credential?.required && !credential.available
      ? `Set ${credential.variable} and restart \`lumen-trace serve\` to call ${route}.`
      : null;

  async function runFork() {
    const controller = new AbortController();
    call.current = controller;
    setRunning(true);
    setFailure(null);
    try {
      const fork = await client.fork(
        {
          parentRunId: run.runId,
          forkStepIndex: step.stepIndex,
          cassetteKey: step.cassetteKey,
          route,
          request: draft,
        },
        controller.signal,
      );
      if (!controller.signal.aborted) onForked(fork);
    } catch (error) {
      if (!controller.signal.aborted) {
        setFailure(error instanceof Error ? error.message : String(error));
      }
    } finally {
      if (call.current === controller) setRunning(false);
    }
  }

  return (
    <section
      aria-labelledby={`${id}-title`}
      className="space-y-3 rounded-xl border border-emerald-500/40 bg-zinc-900/60 p-4"
    >
      <div className="flex flex-wrap items-center justify-between gap-3">
        <h2 id={`${id}-title`} className="text-sm font-medium text-zinc-200">
          Fork at step {step.stepIndex}{' '}
          <span className="font-mono text-xs text-zinc-400">
            {prefix(step.stepIndex)}step {step.stepIndex} runs live
          </span>
        </h2>
        <button
          type="button"
          className="rounded-lg border border-zinc-700 px-3 py-1.5 text-xs text-zinc-300 hover:border-zinc-500"
          onClick={onClose}
        >
          Close
        </button>
      </div>

      <div role="tablist" aria-label="What to edit" className="flex gap-2">
        {TABS.map(([key, label]) => (
          <button
            key={key}
            type="button"
            role="tab"
            id={`${id}-${key}`}
            aria-selected={tab === key}
            aria-controls={`${id}-panel`}
            // Leaving a tab drops text that is not valid JSON yet.
            disabled={running || (problem !== null && tab !== key)}
            className="rounded-lg border border-zinc-700 px-3 py-1.5 text-xs text-zinc-300 disabled:opacity-40 aria-selected:border-emerald-500/60 aria-selected:text-emerald-300"
            onClick={() => setTab(key)}
          >
            {label}
          </button>
        ))}
      </div>

      <fieldset
        id={`${id}-panel`}
        role="tabpanel"
        aria-labelledby={`${id}-${tab}`}
        disabled={running}
        className="space-y-3"
      >
        {tab === 'prompt' &&
          (slots.length === 0 ? (
            <p className="text-xs text-zinc-400">
              This request has no system prompt. Add one under “Full request”.
            </p>
          ) : (
            slots.map((slot) => {
              const label = formatPath(slot.path);
              return (
                <label key={label} className="block space-y-1 font-mono text-xs text-zinc-400">
                  <span>{label}</span>
                  <textarea
                    className={`${FIELD} h-48`}
                    value={slot.text}
                    onChange={(event) => {
                      const text = event.target.value;
                      setDraft((current) => replaceAt(current, slot.path, text));
                    }}
                  />
                </label>
              );
            })
          ))}
        {tab === 'tools' && (
          <JsonField
            label="Tool definitions (JSON)"
            value={(draft as { readonly tools?: JsonValue }).tools ?? []}
            problemWith={listProblem}
            onValue={(tools) => setDraft((current) => withTools(current, tools))}
            onProblem={setProblem}
          />
        )}
        {tab === 'request' && (
          <JsonField
            label="Request (JSON)"
            value={draft}
            problemWith={objectProblem}
            onValue={setDraft}
            onProblem={setProblem}
          />
        )}
      </fieldset>

      <div className="flex flex-wrap items-center gap-3 text-xs">
        <label className="flex items-center gap-2 text-zinc-300">
          Route
          <select
            className="rounded-lg border border-zinc-700 bg-zinc-900 px-2 py-1.5 font-mono text-xs text-zinc-200"
            value={route}
            disabled={running}
            onChange={(event) => setRoute(event.target.value)}
          >
            {routes.map((r) => (
              <option key={r.name} value={r.name}>
                {r.name}
              </option>
            ))}
          </select>
        </label>
        <span className="font-mono text-zinc-500">
          POST {target?.upstream}
          {liveCallPath(step)}
        </span>
        <span className="ml-auto font-mono text-zinc-400" data-testid="edit-count">
          {edits.length === 0
            ? 'no edits: runs the same request again'
            : `${edits.length} ${edits.length === 1 ? 'edit' : 'edits'}`}
        </span>
        {running ? (
          <button
            type="button"
            className="rounded-lg border border-red-500/50 px-3 py-2 text-red-200 hover:bg-red-950/40"
            onClick={() => call.current?.abort()}
          >
            Cancel
          </button>
        ) : null}
        <button
          type="button"
          className="rounded-lg bg-emerald-600 px-3 py-2 font-medium text-white hover:bg-emerald-500 disabled:opacity-40"
          disabled={running || problem !== null || missingKey !== null || !target}
          onClick={() => void runFork()}
        >
          {running ? 'Running…' : 'Run fork live'}
        </button>
      </div>

      {(problem ?? failure ?? missingKey) ? (
        <p
          role="alert"
          className="rounded-lg border border-red-500/50 bg-red-950/40 px-3 py-2 font-mono text-xs text-red-200"
        >
          {problem ?? failure ?? missingKey}
        </p>
      ) : null}
    </section>
  );
}

import {
  compareSteps,
  forkedSteps,
  liveCallPath,
  type RunSummary,
  toLumenTicksSeries,
  tokenArrivals,
} from '@lumen-trace/core';
import { type DragEvent, lazy, memo, Suspense, useEffect, useMemo, useState } from 'react';
import { DEMO_BUNDLE, type LoadedBundle, loadBundleFile, loadFromDaemon } from './bundle-source.js';
import { DaemonClient, forgetDaemonLink, takeDaemonLink } from './daemon.js';
import { ForkDiff } from './ForkDiff.js';
import { ForkEditor } from './ForkEditor.js';
import { type LoadingStep, useStep } from './use-step.js';

const LatencyChart = lazy(() => import('./LatencyChart.js'));

function lineage(run: RunSummary): string {
  return run.parentRunId === null
    ? 'root'
    : `fork of ${run.parentRunId} @ step ${run.forkStepIndex ?? 0}`;
}

/** How many steps enclose one made under `parent`, for indenting an agent's calls below its turn. */
function depthOf(run: RunSummary | undefined, parent: number | null | undefined): number {
  let depth = 0;
  // Parents come from outside and could name each other in a circle.
  for (let at = parent ?? null; at !== null && depth < 8; depth += 1) {
    at = run?.steps[at]?.parentStepIndex ?? null;
  }
  return depth;
}

/** How a streamed answer arrived: characters of text per event, over the time since the call started. */
function Cadence({ loading }: { readonly loading: LoadingStep }) {
  const { step } = loading;
  const arrivals = useMemo(() => (step ? tokenArrivals(step.response) : []), [step]);
  const last = arrivals.at(-1);
  if (!last || arrivals.length < 2) return null;
  const longest = Math.max(1, ...arrivals.map((a) => a.text.length));
  const gap = Math.max(...arrivals.slice(1).map((a, i) => a.ms - (arrivals[i]?.ms ?? 0)));
  return (
    <figure className="mb-3" data-testid="cadence">
      <svg
        viewBox="0 0 1000 40"
        preserveAspectRatio="none"
        className="h-10 w-full rounded bg-zinc-950"
        role="img"
        aria-label="Token arrival"
      >
        {arrivals.map((arrival, i) => {
          const height = arrival.text === '' ? 8 : 8 + (32 * arrival.text.length) / longest;
          return (
            <rect
              // oxlint-disable-next-line react/no-array-index-key -- events have only their order
              key={i}
              x={(990 * arrival.ms) / Math.max(1, last.ms)}
              y={40 - height}
              width={4}
              height={height}
              className={arrival.text === '' ? 'fill-zinc-500' : 'fill-emerald-400'}
            />
          );
        })}
      </svg>
      <figcaption className="font-mono text-xs text-zinc-500">
        {arrivals.length} events in {last.ms} ms · longest gap {gap} ms
      </figcaption>
    </figure>
  );
}

/** A step's payloads as JSON. Laying megabytes out is the costly part, so it is done once per step. */
const Payload = memo(({ loading }: { readonly loading: LoadingStep }) => {
  const { step, error } = loading;
  if (error !== undefined) {
    return (
      <p role="alert" className="font-mono text-xs text-red-200">
        {error}
      </p>
    );
  }
  return (
    <pre className="max-h-80 overflow-auto rounded-lg bg-zinc-950 p-3 font-mono text-xs text-zinc-300">
      {step
        ? JSON.stringify(
            { cassetteKey: step.cassetteKey, request: step.request, response: step.response },
            null,
            2,
          )
        : 'Loading…'}
    </pre>
  );
});

export function App() {
  const [source, setSource] = useState<LoadedBundle>(DEMO_BUNDLE);
  const [loadError, setLoadError] = useState<string | null>(null);
  const [runId, setRunId] = useState<string | null>(null);
  const [forkStep, setForkStep] = useState<number>(0);
  const [selectedIndex, setSelectedIndex] = useState<number>(0);
  const [editedIndex, setEditedIndex] = useState<number | null>(null);

  // Opened from the link `lumen-trace serve` prints, or reloaded since; pasting a new link into the same
  // tab changes only the fragment.
  useEffect(() => {
    let loading = new AbortController();
    async function connect() {
      const link = takeDaemonLink();
      if (!link) return;
      loading.abort();
      loading = new AbortController();
      const { signal } = loading;
      try {
        const loaded = await loadFromDaemon(new DaemonClient(link), signal);
        if (signal.aborted) return;
        setSource(loaded);
        setLoadError(null);
        setRunId(null);
        setEditedIndex(null);
      } catch (error) {
        if (signal.aborted) return;
        forgetDaemonLink();
        setLoadError(error instanceof Error ? error.message : String(error));
      }
    }
    const onHashChange = () => void connect();
    void connect();
    window.addEventListener('hashchange', onHashChange);
    return () => {
      loading.abort();
      window.removeEventListener('hashchange', onHashChange);
    };
  }, []);

  const { runs, loadStep } = source;
  const run: RunSummary | undefined = runs.find((r) => r.runId === runId) ?? runs[0];
  const stepCount = run?.steps.length ?? 0;

  const projectedRun = useMemo(
    () =>
      run
        ? {
            ...run,
            steps: run.steps.map((step) =>
              step.stepIndex < forkStep
                ? { ...step, durationMs: 1, costMicrodollars: 0, replayedFromCassette: true }
                : step,
            ),
          }
        : undefined,
    [run, forkStep],
  );

  const series = useMemo(
    () => (projectedRun ? toLumenTicksSeries(projectedRun) : undefined),
    [projectedRun],
  );

  function selectRun(next: RunSummary | undefined) {
    setRunId(next?.runId ?? null);
    setForkStep(0);
    setSelectedIndex(0);
    setEditedIndex(null);
  }

  /** Reads the daemon's archive again, for steps recorded since. */
  async function reload(client: DaemonClient) {
    try {
      setSource(await loadFromDaemon(client));
      setLoadError(null);
      // A recorder that stopped has renumbered its run, so an edit may no longer be of the same step.
      setEditedIndex(null);
    } catch (error) {
      setLoadError(error instanceof Error ? error.message : String(error));
    }
  }

  function showFork(fork: RunSummary) {
    setSource((current) => ({ ...current, runs: [...current.runs, fork] }));
    selectRun(fork);
    setSelectedIndex(fork.forkStepIndex ?? 0);
  }

  async function openFile(file: File | undefined) {
    if (!file) return;
    try {
      const loaded = await loadBundleFile(file);
      setSource(loaded);
      setLoadError(null);
      selectRun(loaded.runs[0]);
    } catch (error) {
      setLoadError(error instanceof Error ? error.message : String(error));
    }
  }

  function onDrop(event: DragEvent<HTMLDivElement>) {
    event.preventDefault();
    void openFile(event.dataTransfer.files[0]);
  }

  const activeStep = run?.steps[selectedIndex];
  const active = useStep(loadStep, activeStep);
  const { daemon } = source;
  const edited = useStep(loadStep, editedIndex === null ? undefined : run?.steps[editedIndex]);
  const forked = useMemo(() => (run ? forkedSteps(runs, run) : null), [runs, run]);
  const before = useStep(loadStep, forked?.before);
  const after = useStep(loadStep, forked?.after);
  const comparison = useMemo(
    () => (before.step && after.step ? compareSteps(before.step, after.step) : null),
    [before.step, after.step],
  );
  const failure = loadError ?? edited.error ?? before.error ?? after.error;
  const savedMicros = (run?.steps ?? [])
    .filter((s) => s.stepIndex < forkStep)
    .reduce((acc, s) => acc + s.costMicrodollars, 0);

  return (
    <div
      className="mx-auto max-w-6xl space-y-6 p-6"
      onDragOver={(event) => event.preventDefault()}
      onDrop={onDrop}
    >
      <header className="flex flex-wrap items-center justify-between gap-4 border-b border-zinc-800 pb-4">
        <div>
          <p className="font-mono text-xs uppercase tracking-widest text-emerald-400">
            lumen-trace · portable .trace inspector
          </p>
          <h1 className="text-2xl font-semibold tracking-tight">
            {run?.agentName ?? 'empty bundle'}{' '}
            {run ? <span className="font-mono text-sm text-zinc-400">({run.runId})</span> : null}
          </h1>
          <p className="font-mono text-xs text-zinc-500">source: {source.label}</p>
        </div>
        <div className="flex flex-wrap items-center gap-3">
          {daemon ? (
            <button
              type="button"
              className="rounded-lg border border-zinc-700 bg-zinc-900 px-3 py-2 text-sm text-zinc-200 hover:border-emerald-500/60"
              onClick={() => void reload(daemon.client)}
            >
              Reload
            </button>
          ) : null}
          <label className="cursor-pointer rounded-lg border border-zinc-700 bg-zinc-900 px-3 py-2 text-sm text-zinc-200 hover:border-emerald-500/60">
            Open .trace or bundle…
            <input
              type="file"
              accept=".trace,.json,application/json"
              className="sr-only"
              onChange={(event) => void openFile(event.target.files?.[0])}
            />
          </label>
          <select
            aria-label="Run"
            className="rounded-lg border border-zinc-700 bg-zinc-900 px-3 py-2 font-mono text-xs text-zinc-200"
            value={run?.runId ?? ''}
            onChange={(event) => selectRun(runs.find((r) => r.runId === event.target.value))}
          >
            {runs.map((r) => (
              <option key={r.runId} value={r.runId}>
                {r.runId} — {lineage(r)}
              </option>
            ))}
          </select>
        </div>
      </header>

      {failure ? (
        <p
          role="alert"
          className="rounded-lg border border-red-500/50 bg-red-950/40 px-4 py-2 font-mono text-xs text-red-200"
        >
          {failure}
        </p>
      ) : null}

      <div className="flex items-center gap-3 rounded-lg border border-zinc-800 bg-zinc-900 px-4 py-2 text-sm">
        <label htmlFor="fork-slider" className="text-zinc-300">
          Fork from step{' '}
          <span className="font-mono font-semibold text-emerald-400">{forkStep}</span>
        </label>
        <input
          id="fork-slider"
          type="range"
          min={0}
          max={stepCount}
          value={Math.min(forkStep, stepCount)}
          onChange={(e) => setForkStep(Number(e.target.value))}
        />
        <span className="font-mono text-xs text-zinc-400">
          saved ${(savedMicros / 1_000_000).toFixed(4)}
        </span>
        <span className="ml-auto font-mono text-xs text-zinc-500">
          drop a .trace archive or `lumen-trace export` bundle anywhere to open it
        </span>
      </div>

      {daemon && run && edited.step ? (
        <ForkEditor
          key={`${run.runId}:${edited.step.stepIndex}`}
          client={daemon.client}
          routes={daemon.status.routes}
          run={run}
          step={edited.step}
          onForked={showFork}
          onClose={() => setEditedIndex(null)}
        />
      ) : null}

      {comparison ? <ForkDiff comparison={comparison} /> : null}

      <section className="rounded-xl border border-zinc-800 bg-zinc-900/60 p-4">
        <div className="mb-2 flex items-center justify-between">
          <h2 className="text-sm font-medium text-zinc-300">
            Step Latency Waterfall (ms · rendered with @lumen-ticks/core)
          </h2>
          <span className="font-mono text-xs text-zinc-400">
            steps &lt; {forkStep} replayed from cassette
          </span>
        </div>
        <Suspense fallback={<div className="h-52 w-full rounded-lg bg-zinc-950/40" />}>
          {series ? <LatencyChart points={series.latencySeries} /> : null}
        </Suspense>
      </section>

      <div className="grid gap-6 lg:grid-cols-2">
        <section className="space-y-2 rounded-xl border border-zinc-800 bg-zinc-900/60 p-4">
          <h2 className="text-sm font-medium text-zinc-300">Execution &amp; MCP Span Timeline</h2>
          {(projectedRun?.steps ?? []).map((step) => (
            <button
              key={step.stepIndex}
              type="button"
              onClick={() => setSelectedIndex(step.stepIndex)}
              style={{
                paddingInlineStart: `${0.75 + 1.25 * depthOf(run, step.parentStepIndex)}rem`,
              }}
              className={`flex w-full items-center justify-between rounded-lg border px-3 py-2.5 text-left text-sm transition ${
                selectedIndex === step.stepIndex
                  ? 'border-emerald-500/60 bg-emerald-950/30'
                  : 'border-zinc-800 bg-zinc-950/60 hover:border-zinc-700'
              }`}
            >
              <div>
                <span className="mr-2 font-mono text-xs text-zinc-500">#{step.stepIndex}</span>
                <span className="font-medium text-zinc-100">{step.name}</span>
                {step.outcome && step.outcome !== 'ok' ? (
                  <span className="ml-2 rounded bg-red-500/20 px-2 py-0.5 font-mono text-xs text-red-300">
                    {step.outcome}
                  </span>
                ) : null}
                <p className="font-mono text-xs text-zinc-400">{step.modelOrServer}</p>
              </div>
              <div className="text-right font-mono text-xs">
                {step.replayedFromCassette ? (
                  <span className="rounded bg-emerald-500/20 px-2 py-0.5 text-emerald-300">
                    CASSETTE HIT
                  </span>
                ) : (
                  <span className="text-zinc-300">{step.durationMs} ms</span>
                )}
              </div>
            </button>
          ))}
        </section>

        <section className="rounded-xl border border-zinc-800 bg-zinc-900/60 p-4">
          <div className="mb-2 flex items-center justify-between gap-3">
            <h2 className="text-sm font-medium text-zinc-300">
              Canonical Request / Response Payload
            </h2>
            {activeStep && liveCallPath(activeStep) !== null ? (
              daemon ? (
                <button
                  type="button"
                  className="rounded-lg border border-emerald-500/60 px-3 py-1.5 text-xs text-emerald-300 hover:bg-emerald-950/40"
                  onClick={() => {
                    setForkStep(activeStep.stepIndex);
                    setEditedIndex(activeStep.stepIndex);
                  }}
                >
                  Edit and fork
                </button>
              ) : (
                <span className="font-mono text-xs text-zinc-500">
                  fork live with `lumen-trace serve`
                </span>
              )
            ) : null}
          </div>
          <Cadence loading={active} />
          {activeStep ? <Payload loading={active} /> : null}
        </section>
      </div>
    </div>
  );
}

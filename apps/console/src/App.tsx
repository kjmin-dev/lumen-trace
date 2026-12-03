import { createChart } from '@lumen-ticks/core';
import { toLumenTicksSeries, type TraceRun, type TraceStep } from '@lumen-trace/core';
import { type DragEvent, useEffect, useMemo, useRef, useState } from 'react';
import { DEMO_BUNDLE, type LoadedBundle, loadBundleFile } from './bundle-source.js';

function lineage(run: TraceRun): string {
  return run.parentRunId === null
    ? 'root'
    : `fork of ${run.parentRunId} @ step ${run.forkStepIndex ?? 0}`;
}

export function App() {
  const [source, setSource] = useState<LoadedBundle>(DEMO_BUNDLE);
  const [loadError, setLoadError] = useState<string | null>(null);
  const [runId, setRunId] = useState<string | null>(null);
  const [forkStep, setForkStep] = useState<number>(0);
  const [selectedIndex, setSelectedIndex] = useState<number>(0);
  const chartHostRef = useRef<HTMLDivElement | null>(null);

  const runs = source.bundle.runs;
  const run: TraceRun | undefined = runs.find((r) => r.runId === runId) ?? runs[0];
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

  useEffect(() => {
    const el = chartHostRef.current;
    if (!el || !series) return undefined;
    // The chart sizes itself to its container (`autoSize`), so the container sets the height.
    const chart = createChart(el, {
      worker: false,
      theme: 'dark',
      accessibility: {
        label: 'Step latency',
        description: 'Wall time of each step in milliseconds; replayed steps take 1 ms.',
      },
    });
    const latency = chart.addSeries('histogram');
    latency.setData([...series.latencySeries]);
    chart.timeScale().fitContent();
    return () => {
      chart.destroy();
    };
  }, [series]);

  function selectRun(next: TraceRun | undefined) {
    setRunId(next?.runId ?? null);
    setForkStep(0);
    setSelectedIndex(0);
  }

  async function openFile(file: File | undefined) {
    if (!file) return;
    try {
      const loaded = await loadBundleFile(file);
      setSource(loaded);
      setLoadError(null);
      selectRun(loaded.bundle.runs[0]);
    } catch (error) {
      setLoadError(error instanceof Error ? error.message : String(error));
    }
  }

  function onDrop(event: DragEvent<HTMLDivElement>) {
    event.preventDefault();
    void openFile(event.dataTransfer.files[0]);
  }

  const activeStep: TraceStep | undefined = projectedRun?.steps[selectedIndex];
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

      {loadError ? (
        <p
          role="alert"
          className="rounded-lg border border-red-500/50 bg-red-950/40 px-4 py-2 font-mono text-xs text-red-200"
        >
          {loadError}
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

      <section className="rounded-xl border border-zinc-800 bg-zinc-900/60 p-4">
        <div className="mb-2 flex items-center justify-between">
          <h2 className="text-sm font-medium text-zinc-300">
            Step Latency Waterfall (ms · rendered with @lumen-ticks/core)
          </h2>
          <span className="font-mono text-xs text-zinc-400">
            steps &lt; {forkStep} replayed from cassette
          </span>
        </div>
        <div ref={chartHostRef} className="h-52 w-full overflow-hidden rounded-lg" />
      </section>

      <div className="grid gap-6 lg:grid-cols-2">
        <section className="space-y-2 rounded-xl border border-zinc-800 bg-zinc-900/60 p-4">
          <h2 className="text-sm font-medium text-zinc-300">Execution &amp; MCP Span Timeline</h2>
          {(projectedRun?.steps ?? []).map((step) => (
            <button
              key={step.stepIndex}
              type="button"
              onClick={() => setSelectedIndex(step.stepIndex)}
              className={`flex w-full items-center justify-between rounded-lg border px-3 py-2.5 text-left text-sm transition ${
                selectedIndex === step.stepIndex
                  ? 'border-emerald-500/60 bg-emerald-950/30'
                  : 'border-zinc-800 bg-zinc-950/60 hover:border-zinc-700'
              }`}
            >
              <div>
                <span className="mr-2 font-mono text-xs text-zinc-500">#{step.stepIndex}</span>
                <span className="font-medium text-zinc-100">{step.name}</span>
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
          <h2 className="mb-2 text-sm font-medium text-zinc-300">
            Canonical Request / Response Payload
          </h2>
          {activeStep ? (
            <pre className="max-h-80 overflow-auto rounded-lg bg-zinc-950 p-3 font-mono text-xs text-zinc-300">
              {JSON.stringify(
                {
                  cassetteKey: activeStep.cassetteKey,
                  request: activeStep.request,
                  response: activeStep.response,
                },
                null,
                2,
              )}
            </pre>
          ) : null}
        </section>
      </div>
    </div>
  );
}

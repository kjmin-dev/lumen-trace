import { createChart } from '@lumen-ticks/core';
import { toLumenTicksSeries, type TraceStep } from '@lumen-trace/core';
import { useEffect, useMemo, useRef, useState } from 'react';
import { DEMO_RUN } from './fixture.js';

export function App() {
  const [forkStep, setForkStep] = useState<number>(2);
  const [selectedIndex, setSelectedIndex] = useState<number>(0);
  const chartHostRef = useRef<HTMLDivElement | null>(null);

  const projectedRun = useMemo(
    () => ({
      ...DEMO_RUN,
      steps: DEMO_RUN.steps.map((step) =>
        step.stepIndex < forkStep
          ? { ...step, durationMs: 1, costMicrodollars: 0, replayedFromCassette: true }
          : step,
      ),
    }),
    [forkStep],
  );

  const series = useMemo(() => toLumenTicksSeries(projectedRun), [projectedRun]);

  useEffect(() => {
    const el = chartHostRef.current;
    if (!el) return undefined;
    const chart = createChart(el, {
      worker: false,
      theme: 'dark',
      height: 200,
    });
    const latency = chart.addSeries('histogram');
    latency.setData([...series.latencySeries]);
    chart.timeScale().fitContent();
    return () => {
      chart.destroy();
    };
  }, [series]);

  const activeStep: TraceStep | undefined = projectedRun.steps[selectedIndex];
  const savedMicros = DEMO_RUN.steps
    .filter((s) => s.stepIndex < forkStep)
    .reduce((acc, s) => acc + s.costMicrodollars, 0);

  return (
    <div className="mx-auto max-w-6xl space-y-6 p-6">
      <header className="flex flex-wrap items-center justify-between gap-4 border-b border-zinc-800 pb-4">
        <div>
          <p className="font-mono text-xs uppercase tracking-widest text-emerald-400">
            lumen-trace · portable .trace inspector
          </p>
          <h1 className="text-2xl font-semibold tracking-tight">
            {DEMO_RUN.agentName}{' '}
            <span className="font-mono text-sm text-zinc-400">({DEMO_RUN.runId})</span>
          </h1>
        </div>
        <div className="flex items-center gap-3 rounded-lg border border-zinc-800 bg-zinc-900 px-4 py-2 text-sm">
          <label htmlFor="fork-slider" className="text-zinc-300">
            Fork from step{' '}
            <span className="font-mono font-semibold text-emerald-400">{forkStep}</span>
          </label>
          <input
            id="fork-slider"
            type="range"
            min={0}
            max={DEMO_RUN.steps.length}
            value={forkStep}
            onChange={(e) => setForkStep(Number(e.target.value))}
          />
          <span className="font-mono text-xs text-zinc-400">
            saved ${(savedMicros / 1_000_000).toFixed(4)}
          </span>
        </div>
      </header>

      <section className="rounded-xl border border-zinc-800 bg-zinc-900/60 p-4">
        <div className="mb-2 flex items-center justify-between">
          <h2 className="text-sm font-medium text-zinc-300">
            Step Latency Waterfall (ms · rendered with @lumen-ticks/core)
          </h2>
          <span className="font-mono text-xs text-zinc-400">
            steps &lt; {forkStep} replayed from SQLite cassette in O(1)
          </span>
        </div>
        <div ref={chartHostRef} className="w-full overflow-hidden rounded-lg" />
      </section>

      <div className="grid gap-6 lg:grid-cols-2">
        <section className="space-y-2 rounded-xl border border-zinc-800 bg-zinc-900/60 p-4">
          <h2 className="text-sm font-medium text-zinc-300">Execution &amp; MCP Span Timeline</h2>
          {projectedRun.steps.map((step) => (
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

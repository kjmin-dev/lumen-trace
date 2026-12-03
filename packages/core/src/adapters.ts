import type { StepKind, TraceRun } from './types.js';

export interface TimeValuePoint {
  readonly time: number;
  readonly value: number;
}

export interface TraceChartSeries {
  readonly latencySeries: readonly TimeValuePoint[];
  readonly cumulativeCostUsdSeries: readonly TimeValuePoint[];
  readonly tokenThroughputSeries: readonly TimeValuePoint[];
}

/**
 * Formats a `TraceRun` into strictly monotonic UTC-ms series directly consumable by `@lumen-ticks/core`.
 */
export function toLumenTicksSeries(run: TraceRun): TraceChartSeries {
  const latencySeries: TimeValuePoint[] = [];
  const cumulativeCostUsdSeries: TimeValuePoint[] = [];
  const tokenThroughputSeries: TimeValuePoint[] = [];

  let runningCostMicros = 0;
  let lastTime = 0;

  for (const step of run.steps) {
    const time = Math.max(step.startedAtMs, lastTime + 1);
    lastTime = time;
    runningCostMicros += step.costMicrodollars;

    latencySeries.push({ time, value: step.durationMs });
    cumulativeCostUsdSeries.push({
      time,
      value: Number((runningCostMicros / 1_000_000).toFixed(6)),
    });
    const seconds = step.durationMs > 0 ? step.durationMs / 1000 : 0.001;
    tokenThroughputSeries.push({
      time,
      value: step.outputTokens > 0 ? Math.round(step.outputTokens / seconds) : 0,
    });
  }

  return {
    latencySeries,
    cumulativeCostUsdSeries,
    tokenThroughputSeries,
  };
}

export interface TimelineClipDescriptor {
  readonly id: string;
  readonly trackId: string;
  readonly label: string;
  readonly kind: StepKind;
  readonly startMs: number;
  readonly durationMs: number;
  readonly replayedFromCassette: boolean;
}

/**
 * Adapter seam mapping agent & MCP spans onto multi-track clips for `@lumen-timeline/core` swimlanes:
 * MCP requests and other tool calls share the tool lane; model calls (completions, embeddings) the other.
 */
export function toTimelineSwimlanes(run: TraceRun): readonly TimelineClipDescriptor[] {
  const originMs = run.steps[0]?.startedAtMs ?? run.createdAtMs;
  return run.steps.map((step) => ({
    id: `${run.runId}:step:${step.stepIndex}`,
    trackId: step.kind.startsWith('mcp_') || step.kind === 'tool_call' ? 'track-mcp' : 'track-llm',
    label: `${step.name} (${step.modelOrServer})`,
    kind: step.kind,
    startMs: Math.max(0, step.startedAtMs - originMs),
    durationMs: Math.max(1, step.durationMs),
    replayedFromCassette: step.replayedFromCassette,
  }));
}

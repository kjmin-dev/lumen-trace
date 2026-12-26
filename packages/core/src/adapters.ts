import { eventText, generatesOutput } from './llm.js';
import type { JsonValue, RunSummary, StepKind, StepSummary } from './types.js';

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
 * Formats a run into strictly monotonic UTC-ms series directly consumable by `@lumen-ticks/core`.
 */
export function toLumenTicksSeries(run: RunSummary): TraceChartSeries {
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

/** The agent (`subagent_spawn` step) whose turn a step is part of, `null` for the run's own. */
function agentOf(run: RunSummary, step: StepSummary): StepSummary | null {
  let parent = step.parentStepIndex ?? null;
  // Parents come from outside and could name each other in a circle.
  for (let hops = 0; parent !== null && hops < run.steps.length; hops += 1) {
    const above: StepSummary | undefined = run.steps[parent];
    if (above === undefined) return null;
    if (above.kind === 'subagent_spawn') return above;
    parent = above.parentStepIndex ?? null;
  }
  return null;
}

/**
 * Adapter seam mapping agent & MCP spans onto multi-track clips for `@lumen-timeline/core` swimlanes: MCP
 * requests and other tool calls share the tool lane; model calls (completions, embeddings) the other. Agents'
 * turns have a lane of their own, and each agent's calls a pair of lanes named after its step, so agents that
 * work side by side do not overlap.
 */
export function toTimelineSwimlanes(run: RunSummary): readonly TimelineClipDescriptor[] {
  const first = run.steps[0]?.startedAtMs ?? run.createdAtMs;
  return run.steps.map((step) => {
    const agent = agentOf(run, step);
    const lane =
      step.kind === 'subagent_spawn'
        ? 'track-agent'
        : step.kind.startsWith('mcp_') || step.kind === 'tool_call'
          ? 'track-mcp'
          : 'track-llm';
    return {
      id: `${run.runId}:step:${step.stepIndex}`,
      trackId: agent && lane !== 'track-agent' ? `${lane}:${agent.stepIndex}` : lane,
      label: `${step.name} (${step.modelOrServer})`,
      kind: step.kind,
      startMs: Math.max(0, step.startedAtMs - first),
      durationMs: Math.max(1, step.durationMs),
      replayedFromCassette: step.replayedFromCassette,
    };
  });
}

/** What one streamed event brought, and when. */
export interface TokenArrival {
  /** Milliseconds since the call started. */
  readonly ms: number;
  /** Answer text the event carried; empty for reasoning, tool calls and the like. */
  readonly text: string;
}

/**
 * When each event that carried model output arrived, from a response `lumen-trace proxy` recorded as a
 * stream. Empty for other responses and for recordings that predate arrival times.
 */
export function tokenArrivals(response: JsonValue): readonly TokenArrival[] {
  if (typeof response !== 'object' || response === null || !('events' in response)) return [];
  const { events } = response;
  if (!Array.isArray(events)) return [];
  return events.flatMap((event: JsonValue): TokenArrival[] => {
    if (typeof event !== 'object' || event === null || !('ms' in event)) return [];
    const { ms } = event;
    const data = 'data' in event ? (event.data ?? null) : null;
    const text = eventText(data);
    return typeof ms === 'number' && (text !== '' || generatesOutput(data)) ? [{ ms, text }] : [];
  });
}

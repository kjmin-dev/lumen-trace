export type StepKind =
  | 'llm_completion'
  | 'mcp_tool_call'
  | 'mcp_resource_read'
  | 'mcp_request'
  | 'subagent_spawn'
  | 'system_checkpoint'
  | 'tool_call'
  | 'embedding';

/** How a step ended. `incomplete`: nobody saw the whole answer. */
export type StepOutcome = 'ok' | 'error' | 'cancelled' | 'incomplete';

export type JsonPrimitive = string | number | boolean | null;
export type JsonValue =
  | JsonPrimitive
  | readonly JsonValue[]
  | { readonly [key: string]: JsonValue };

export interface TraceStep {
  readonly stepIndex: number;
  readonly kind: StepKind;
  readonly name: string;
  readonly modelOrServer: string;
  readonly cassetteKey: string;
  readonly startedAtMs: number;
  readonly durationMs: number;
  readonly ttftMs: number | null;
  readonly inputTokens: number;
  readonly outputTokens: number;
  readonly costMicrodollars: number;
  readonly replayedFromCassette: boolean;
  /** Absent or `null` in recordings that predate it. */
  readonly outcome?: StepOutcome | null;
  /** The step this one was made under: the agent (`subagent_spawn`) whose turn it is part of. */
  readonly parentStepIndex?: number | null;
  readonly request: JsonValue;
  readonly response: JsonValue;
}

export interface TraceRun {
  readonly runId: string;
  readonly agentName: string;
  readonly createdAtMs: number;
  readonly parentRunId: string | null;
  readonly forkStepIndex: number | null;
  readonly steps: readonly TraceStep[];
}

/** What a step records besides its payloads: all that lists, charts and totals need. */
export type StepSummary = Omit<TraceStep, 'request' | 'response'>;

/** A step whose payloads are elsewhere, named by the SHA-256 digests the archive stores them under. */
export interface StepOutline extends StepSummary {
  readonly requestHash: string;
  readonly responseHash: string;
}

export interface RunSummary<S extends StepSummary = StepSummary> extends Omit<TraceRun, 'steps'> {
  readonly steps: readonly S[];
}

/** A run as `lumen-trace serve` lists it. */
export type RunOutline = RunSummary<StepOutline>;

export interface StepExecutionRequest {
  readonly kind: StepKind;
  readonly name: string;
  readonly modelOrServer: string;
  readonly request: JsonValue;
}

export interface LiveStepResult {
  readonly durationMs: number;
  readonly ttftMs: number | null;
  readonly inputTokens: number;
  readonly outputTokens: number;
  readonly costMicrodollars: number;
  readonly response: JsonValue;
}

export type LiveExecutor = (
  stepIndex: number,
  req: StepExecutionRequest,
) => Promise<LiveStepResult>;

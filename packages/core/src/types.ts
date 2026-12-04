export type StepKind =
  | 'llm_completion'
  | 'mcp_tool_call'
  | 'mcp_resource_read'
  | 'mcp_request'
  | 'subagent_spawn'
  | 'system_checkpoint'
  | 'tool_call'
  | 'embedding';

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

import type {
  JsonValue,
  LiveExecutor,
  StepExecutionRequest,
  StepKind,
  TraceRun,
  TraceStep,
} from './types.js';

export class ReplayDivergenceError extends Error {
  readonly stepIndex: number;
  readonly expectedKey: string;
  readonly actualKey: string;

  constructor(stepIndex: number, expectedKey: string, actualKey: string) {
    super(
      `Cassette divergence at step ${stepIndex}: expected key ${expectedKey}, received ${actualKey}`,
    );
    this.name = 'ReplayDivergenceError';
    this.stepIndex = stepIndex;
    this.expectedKey = expectedKey;
    this.actualKey = actualKey;
  }
}

export function canonicalizeJson(value: JsonValue): string {
  if (value === null || typeof value !== 'object') {
    return JSON.stringify(value);
  }
  if (Array.isArray(value)) {
    return `[${value.map((item) => canonicalizeJson(item)).join(',')}]`;
  }
  const obj = value as { readonly [key: string]: JsonValue };
  const keys = Object.keys(obj).toSorted();
  const entries = keys.map((key) => {
    const child = obj[key] ?? null;
    return `${JSON.stringify(key)}:${canonicalizeJson(child)}`;
  });
  return `{${entries.join(',')}}`;
}

/**
 * Deterministic portable FNV-1a 64-bit hex fingerprint for synchronous client-side cassette keys.
 * Server/CLI `.trace` archives store full SHA-256 digests over the identical canonical string.
 */
export function computeClientCassetteKey(
  kind: StepKind,
  modelOrServer: string,
  request: JsonValue,
): string {
  const input = `${kind}:${modelOrServer}:${canonicalizeJson(request)}`;
  let hash = 0xcbf29ce484222325n;
  const prime = 0x100000001b3n;
  const mask = 0xffffffffffffffffn;
  for (let i = 0; i < input.length; i += 1) {
    hash ^= BigInt(input.charCodeAt(i));
    hash = (hash * prime) & mask;
  }
  return hash.toString(16).padStart(16, '0');
}

export interface ForkSessionOptions {
  readonly parentRun: TraceRun;
  readonly newRunId: string;
  readonly forkStepIndex: number;
  readonly nowMs?: number;
  readonly liveExecutor: LiveExecutor;
}

/**
 * Replays steps `0..forkStepIndex - 1` deterministically from the parent run's cassette, verifying that
 * each request is canonically equivalent (same kind, target and canonical JSON) to the recorded one, then
 * switches to `liveExecutor` from `forkStepIndex` onward. Works for runs recorded by `ForkSession` and for
 * runs exported from a `.trace` archive alike.
 */
export class ForkSession {
  private readonly parentRun: TraceRun;
  private readonly newRunId: string;
  private readonly forkStepIndex: number;
  private readonly liveExecutor: LiveExecutor;
  private readonly recordedSteps: TraceStep[] = [];
  private cursor = 0;
  private clockMs: number;

  constructor(options: ForkSessionOptions) {
    this.parentRun = options.parentRun;
    this.newRunId = options.newRunId;
    this.forkStepIndex = options.forkStepIndex;
    this.liveExecutor = options.liveExecutor;
    this.clockMs = options.nowMs ?? Date.now();
  }

  async executeStep(req: StepExecutionRequest): Promise<TraceStep> {
    const index = this.cursor;
    const key = computeClientCassetteKey(req.kind, req.modelOrServer, req.request);

    if (index < this.forkStepIndex) {
      const recorded = this.parentRun.steps[index];
      if (!recorded) {
        throw new ReplayDivergenceError(index, '<missing-parent-step>', key);
      }
      // Recompute from the recorded request instead of trusting `recorded.cassetteKey`: runs exported
      // from a `.trace` archive carry SHA-256 keys, which a synchronous client key can never equal.
      const expectedKey = computeClientCassetteKey(
        recorded.kind,
        recorded.modelOrServer,
        recorded.request,
      );
      if (expectedKey !== key) {
        throw new ReplayDivergenceError(index, expectedKey, key);
      }
      const replayed: TraceStep = {
        ...recorded,
        stepIndex: index,
        startedAtMs: this.clockMs,
        durationMs: 0,
        ttftMs: 0,
        costMicrodollars: 0,
        replayedFromCassette: true,
      };
      this.recordedSteps.push(replayed);
      this.cursor += 1;
      return replayed;
    }

    const startedAtMs = this.clockMs;
    const live = await this.liveExecutor(index, req);
    this.clockMs += live.durationMs;
    const fresh: TraceStep = {
      stepIndex: index,
      kind: req.kind,
      name: req.name,
      modelOrServer: req.modelOrServer,
      cassetteKey: key,
      startedAtMs,
      durationMs: live.durationMs,
      ttftMs: live.ttftMs,
      inputTokens: live.inputTokens,
      outputTokens: live.outputTokens,
      costMicrodollars: live.costMicrodollars,
      replayedFromCassette: false,
      request: req.request,
      response: live.response,
    };
    this.recordedSteps.push(fresh);
    this.cursor += 1;
    return fresh;
  }

  toRun(): TraceRun {
    return {
      runId: this.newRunId,
      agentName: this.parentRun.agentName,
      createdAtMs: this.recordedSteps[0]?.startedAtMs ?? this.clockMs,
      parentRunId: this.parentRun.runId,
      forkStepIndex: this.forkStepIndex,
      steps: [...this.recordedSteps],
    };
  }
}

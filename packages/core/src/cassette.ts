import type {
  JsonValue,
  LiveExecutor,
  LiveStepResult,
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
 * Whether two JSON values have the same canonical form, i.e. `canonicalizeJson(a) === canonicalizeJson(b)`,
 * decided by walking both values instead of serializing them: object key order is ignored, array order is
 * not, and numbers compare as doubles (so `0` and `-0`, which both serialize as `0`, are equal).
 */
export function canonicallyEqual(a: JsonValue, b: JsonValue): boolean {
  if (a === b) return true;
  if (a === null || b === null || typeof a !== 'object' || typeof b !== 'object') return false;
  if (Array.isArray(a) || Array.isArray(b)) {
    if (!Array.isArray(a) || !Array.isArray(b) || a.length !== b.length) return false;
    const right: readonly JsonValue[] = b;
    return a.every((item: JsonValue, i) => canonicallyEqual(item, right[i] ?? null));
  }
  const left = a as { readonly [key: string]: JsonValue };
  const right = b as { readonly [key: string]: JsonValue };
  const keys = Object.keys(left);
  if (keys.length !== Object.keys(right).length) return false;
  return keys.every(
    (key) => Object.hasOwn(right, key) && canonicallyEqual(left[key] ?? null, right[key] ?? null),
  );
}

/**
 * Deterministic portable FNV-1a 64-bit hex fingerprint for synchronous client-side cassette keys, over the
 * UTF-16 code units of `kind:modelOrServer:canonicalJson`. Server/CLI `.trace` archives store full SHA-256
 * digests over the identical canonical string.
 */
export function computeClientCassetteKey(
  kind: StepKind,
  modelOrServer: string,
  request: JsonValue,
): string {
  const input = `${kind}:${modelOrServer}:${canonicalizeJson(request)}`;
  // 64-bit FNV-1a in two 32-bit halves. The prime is 2^40 + 0x1b3, so hash * prime is
  // hash * 0x1b3 + (hash << 40): every partial product stays below 2^53 and is exact in a double.
  let hi = 0xcbf29ce4;
  let lo = 0x84222325;
  for (let i = 0; i < input.length; i += 1) {
    lo = (lo ^ input.charCodeAt(i)) >>> 0;
    const loProduct = lo * 0x1b3;
    const carry = Math.floor(loProduct / 0x1_0000_0000);
    hi = (hi * 0x1b3 + carry + ((lo << 8) >>> 0)) >>> 0;
    lo = loProduct >>> 0;
  }
  return hi.toString(16).padStart(8, '0') + lo.toString(16).padStart(8, '0');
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
 *
 * Steps may run in parallel, as an agent's tool calls do: each takes its index when `executeStep` is called,
 * not when it finishes. A live step that fails gives its index back to the next call.
 */
export class ForkSession {
  private readonly parentRun: TraceRun;
  private readonly newRunId: string;
  private readonly forkStepIndex: number;
  private readonly liveExecutor: LiveExecutor;
  /** By step index; a live step still running, or one that failed, has no entry. */
  private readonly recordedSteps = new Map<number, TraceStep>();
  private cursor = 0;
  /** Indexes below `cursor` whose live step failed, lowest first. */
  private readonly released: number[] = [];
  private clockMs: number;

  constructor(options: ForkSessionOptions) {
    this.parentRun = options.parentRun;
    this.newRunId = options.newRunId;
    this.forkStepIndex = options.forkStepIndex;
    this.liveExecutor = options.liveExecutor;
    this.clockMs = options.nowMs ?? Date.now();
  }

  /** Copies the agents' turns the recording holds before its next call: they enclose calls, and are none. */
  private skipTurns(): void {
    for (;;) {
      const recorded = this.parentRun.steps[this.cursor];
      if (this.cursor >= this.forkStepIndex || recorded?.kind !== 'subagent_spawn') return;
      this.recordedSteps.set(this.cursor, { ...recorded, replayedFromCassette: true });
      this.cursor += 1;
    }
  }

  async executeStep(req: StepExecutionRequest): Promise<TraceStep> {
    this.skipTurns();
    const index = this.released[0] ?? this.cursor;
    const clientKey = () => computeClientCassetteKey(req.kind, req.modelOrServer, req.request);

    if (index < this.forkStepIndex) {
      const recorded = this.parentRun.steps[index];
      if (!recorded) {
        throw new ReplayDivergenceError(index, '<missing-parent-step>', clientKey());
      }
      // Compare with the recorded request itself rather than `recorded.cassetteKey`: runs exported from a
      // `.trace` archive carry SHA-256 keys, which a synchronous client key can never equal. Comparing
      // structures also avoids serializing and hashing megabytes of prompt on every replayed step.
      if (
        recorded.kind !== req.kind ||
        recorded.modelOrServer !== req.modelOrServer ||
        !canonicallyEqual(recorded.request, req.request)
      ) {
        throw new ReplayDivergenceError(
          index,
          computeClientCassetteKey(recorded.kind, recorded.modelOrServer, recorded.request),
          clientKey(),
        );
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
      this.recordedSteps.set(index, replayed);
      this.cursor += 1;
      return replayed;
    }

    const startedAtMs = this.clockMs;
    if (this.released.length > 0) this.released.shift();
    else this.cursor += 1;
    let live: LiveStepResult;
    try {
      live = await this.liveExecutor(index, req);
    } catch (error) {
      this.released.push(index);
      this.released.sort((a, b) => a - b);
      throw error;
    }
    // Steps that ran in parallel started together, so the clock moves on by the longest, not the sum.
    this.clockMs = Math.max(this.clockMs, startedAtMs + live.durationMs);
    const fresh: TraceStep = {
      stepIndex: index,
      kind: req.kind,
      name: req.name,
      modelOrServer: req.modelOrServer,
      cassetteKey: clientKey(),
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
    this.recordedSteps.set(index, fresh);
    return fresh;
  }

  /** The run so far. Steps that failed or are still running are left out, and those after them move up. */
  toRun(): TraceRun {
    const steps: TraceStep[] = [];
    for (let index = 0; index < this.cursor; index += 1) {
      const step = this.recordedSteps.get(index);
      if (step)
        steps.push(step.stepIndex === steps.length ? step : { ...step, stepIndex: steps.length });
    }
    return {
      runId: this.newRunId,
      agentName: this.parentRun.agentName,
      createdAtMs: steps[0]?.startedAtMs ?? this.clockMs,
      parentRunId: this.parentRun.runId,
      forkStepIndex: this.forkStepIndex,
      steps,
    };
  }
}

/** No unplayed recording of a call is left in the cassette. */
export class CassetteMissError extends Error {
  readonly kind: StepKind;
  readonly modelOrServer: string;

  constructor(kind: StepKind, modelOrServer: string, key: string) {
    super(`no recording left for ${kind} ${modelOrServer}: ${key}`);
    this.name = 'CassetteMissError';
    this.kind = kind;
    this.modelOrServer = modelOrServer;
  }
}

/**
 * Recorded steps keyed by call, for agents whose calls come in no fixed order: `play` returns the next
 * unplayed recording of a call (same kind, target and canonical request), in recorded order among equal
 * calls. Unlike `ForkSession` it does not care what was called before.
 */
export class Cassette {
  private readonly recordings = new Map<string, TraceStep[]>();

  constructor(steps: readonly TraceStep[]) {
    for (const step of steps) {
      const call = callOf(step.kind, step.modelOrServer, step.request);
      const equal = this.recordings.get(call);
      if (equal) equal.push(step);
      else this.recordings.set(call, [step]);
    }
  }

  static fromRun(run: TraceRun): Cassette {
    return new Cassette(run.steps);
  }

  /** The recording of this call. Throws `CassetteMissError` when none is left. */
  play(kind: StepKind, modelOrServer: string, request: JsonValue): TraceStep {
    const step = this.recordings.get(callOf(kind, modelOrServer, request))?.shift();
    if (step) return step;
    const key = computeClientCassetteKey(kind, modelOrServer, request);
    throw new CassetteMissError(kind, modelOrServer, key);
  }

  /** How many recordings no call has played yet. */
  get unplayed(): number {
    let count = 0;
    for (const equal of this.recordings.values()) count += equal.length;
    return count;
  }
}

/** Unlike a cassette key, never the same for two different calls. */
const callOf = (kind: StepKind, modelOrServer: string, request: JsonValue): string =>
  canonicalizeJson([kind, modelOrServer, request]);

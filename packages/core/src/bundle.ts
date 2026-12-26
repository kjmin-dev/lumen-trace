import type {
  JsonValue,
  RunOutline,
  RunSummary,
  StepKind,
  StepOutcome,
  StepOutline,
  StepSummary,
  TraceRun,
  TraceStep,
} from './types.js';

/** `format` value written by `lumen-trace export`. */
export const TRACE_BUNDLE_FORMAT = 'lumen-trace.bundle';
/**
 * Newest bundle layout this package reads. Version 1 wrote each step's request and response in the step;
 * version 2 writes every distinct payload once, in `payloads`, and names it by digest in the steps, since
 * forks repeat their parent's steps and requests repeat from run to run.
 */
export const TRACE_BUNDLE_VERSION = 2;
/** `format` of the run list `lumen-trace serve` answers with, whose payloads are fetched one by one. */
export const RUN_LIST_FORMAT = 'lumen-trace.runs';

export interface TraceBundle {
  readonly format: typeof TRACE_BUNDLE_FORMAT;
  readonly version: typeof TRACE_BUNDLE_VERSION;
  readonly runs: readonly TraceRun[];
}

export class TraceBundleError extends Error {
  readonly path: string;

  constructor(path: string, message: string) {
    super(`${path}: ${message}`);
    this.name = 'TraceBundleError';
    this.path = path;
  }
}

const STEP_KINDS: ReadonlySet<string> = new Set<StepKind>([
  'llm_completion',
  'mcp_tool_call',
  'mcp_resource_read',
  'mcp_request',
  'subagent_spawn',
  'system_checkpoint',
  'tool_call',
  'embedding',
]);

const OUTCOMES: ReadonlySet<unknown> = new Set<StepOutcome>([
  'ok',
  'error',
  'cancelled',
  'incomplete',
]);

type Fields = { readonly [key: string]: unknown };

function isFields(value: unknown): value is Fields {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function record(value: unknown, path: string): Fields {
  if (!isFields(value)) throw new TraceBundleError(path, 'expected an object');
  return value;
}

function str(obj: Fields, key: string, path: string): string {
  const value = obj[key];
  if (typeof value !== 'string') throw new TraceBundleError(`${path}.${key}`, 'expected a string');
  return value;
}

function int(obj: Fields, key: string, path: string): number {
  const value = obj[key];
  if (typeof value !== 'number' || !Number.isSafeInteger(value)) {
    throw new TraceBundleError(`${path}.${key}`, 'expected a safe integer');
  }
  return value;
}

function nonNegative(obj: Fields, key: string, path: string): number {
  const value = int(obj, key, path);
  if (value < 0) throw new TraceBundleError(`${path}.${key}`, 'expected a non-negative integer');
  return value;
}

function nullable<T>(
  obj: Fields,
  key: string,
  path: string,
  read: (o: Fields, k: string, p: string) => T,
): T | null {
  return obj[key] === null ? null : read(obj, key, path);
}

function bool(obj: Fields, key: string, path: string): boolean {
  const value = obj[key];
  if (typeof value !== 'boolean')
    throw new TraceBundleError(`${path}.${key}`, 'expected a boolean');
  return value;
}

function json(value: unknown, path: string): JsonValue {
  if (value === null || typeof value === 'string' || typeof value === 'boolean') return value;
  if (typeof value === 'number') {
    if (!Number.isFinite(value)) throw new TraceBundleError(path, 'expected a finite number');
    return value;
  }
  if (Array.isArray(value)) return value.map((item: unknown, i) => json(item, `${path}[${i}]`));
  if (isFields(value)) {
    const out: { [key: string]: JsonValue } = {};
    for (const [key, child] of Object.entries(value)) out[key] = json(child, `${path}.${key}`);
    return out;
  }
  throw new TraceBundleError(path, 'expected a JSON value');
}

function summary(obj: Fields, path: string): StepSummary {
  const kind = str(obj, 'kind', path);
  if (!STEP_KINDS.has(kind))
    throw new TraceBundleError(`${path}.kind`, `unknown step kind "${kind}"`);
  const outcome = obj['outcome'] ?? null;
  if (outcome !== null && !OUTCOMES.has(outcome)) {
    throw new TraceBundleError(`${path}.outcome`, `unknown outcome "${String(outcome)}"`);
  }
  const hasParent = (obj['parentStepIndex'] ?? null) !== null;
  return {
    stepIndex: nonNegative(obj, 'stepIndex', path),
    kind: kind as StepKind,
    name: str(obj, 'name', path),
    modelOrServer: str(obj, 'modelOrServer', path),
    cassetteKey: str(obj, 'cassetteKey', path),
    startedAtMs: int(obj, 'startedAtMs', path),
    durationMs: nonNegative(obj, 'durationMs', path),
    ttftMs: nullable(obj, 'ttftMs', path, nonNegative),
    inputTokens: nonNegative(obj, 'inputTokens', path),
    outputTokens: nonNegative(obj, 'outputTokens', path),
    costMicrodollars: nonNegative(obj, 'costMicrodollars', path),
    replayedFromCassette: bool(obj, 'replayedFromCassette', path),
    outcome: outcome as StepOutcome | null,
    parentStepIndex: hasParent ? nonNegative(obj, 'parentStepIndex', path) : null,
  };
}

/** A step with its payloads written in it. */
function inlineStep(value: unknown, path: string): TraceStep {
  const obj = record(value, path);
  const read = summary(obj, path);
  if (!('request' in obj)) throw new TraceBundleError(`${path}.request`, 'missing');
  if (!('response' in obj)) throw new TraceBundleError(`${path}.response`, 'missing');
  return {
    ...read,
    request: json(obj['request'], `${path}.request`),
    response: json(obj['response'], `${path}.response`),
  };
}

function outlineStep(value: unknown, path: string): StepOutline {
  const obj = record(value, path);
  return {
    ...summary(obj, path),
    requestHash: str(obj, 'requestHash', path),
    responseHash: str(obj, 'responseHash', path),
  };
}

/** Reads steps that name their payloads in `payloads`; steps naming the same one share its value. */
function payloadReader(payloads: Fields): (value: unknown, path: string) => TraceStep {
  const parsed = new Map<string, JsonValue>();
  const payload = (hash: string, path: string): JsonValue => {
    let value = parsed.get(hash);
    if (value === undefined) {
      if (!Object.hasOwn(payloads, hash)) {
        throw new TraceBundleError(path, `no payload "${hash}"`);
      }
      value = json(payloads[hash], `$.payloads.${hash}`);
      parsed.set(hash, value);
    }
    return value;
  };
  return (value, path) => {
    const { requestHash, responseHash, ...read } = outlineStep(value, path);
    return {
      ...read,
      request: payload(requestHash, `${path}.requestHash`),
      response: payload(responseHash, `${path}.responseHash`),
    };
  };
}

function run<S extends StepSummary>(
  value: unknown,
  path: string,
  step: (value: unknown, path: string) => S,
): RunSummary<S> {
  const obj = record(value, path);
  const steps = obj['steps'];
  if (!Array.isArray(steps)) throw new TraceBundleError(`${path}.steps`, 'expected an array');
  const parsed = steps.map((s: unknown, i) => step(s, `${path}.steps[${i}]`));
  parsed.forEach((s, i) => {
    if (s.stepIndex !== i) {
      throw new TraceBundleError(
        `${path}.steps[${i}].stepIndex`,
        `expected ${i}, got ${s.stepIndex}`,
      );
    }
    const parent = s.parentStepIndex ?? null;
    if (parent !== null && (parent >= parsed.length || parent === i)) {
      throw new TraceBundleError(`${path}.steps[${i}].parentStepIndex`, `no step ${parent}`);
    }
  });
  return {
    runId: str(obj, 'runId', path),
    agentName: str(obj, 'agentName', path),
    createdAtMs: int(obj, 'createdAtMs', path),
    parentRunId: nullable(obj, 'parentRunId', path, str),
    forkStepIndex: nullable(obj, 'forkStepIndex', path, nonNegative),
    steps: parsed,
  };
}

/** The runs in `root`, each id once and each fork with its parent. */
function runs<S extends StepSummary>(
  root: Fields,
  step: (value: unknown, path: string) => S,
): readonly RunSummary<S>[] {
  const listed = root['runs'];
  if (!Array.isArray(listed)) throw new TraceBundleError('$.runs', 'expected an array');
  const parsed = listed.map((r: unknown, i) => run(r, `$.runs[${i}]`, step));
  const ids = new Set(parsed.map((r) => r.runId));
  if (ids.size !== parsed.length) throw new TraceBundleError('$.runs', 'duplicate runId');
  parsed.forEach((r, i) => {
    if (r.parentRunId !== null && !ids.has(r.parentRunId)) {
      throw new TraceBundleError(`$.runs[${i}].parentRunId`, `unknown run "${r.parentRunId}"`);
    }
  });
  return parsed;
}

/** Validates one run whose steps hold their payloads, as `ForkSession.toRun` returns it. */
export function parseTraceRun(input: unknown): TraceRun {
  return run(input, '$', inlineStep);
}

/** Validates one run whose steps name their payloads, as `lumen-trace serve` answers a fork with. */
export function parseRunOutline(input: unknown): RunOutline {
  return run(input, '$', outlineStep);
}

/** Validates the run list `lumen-trace serve` answers with. */
export function parseRunList(input: unknown): readonly RunOutline[] {
  const root = record(input, '$');
  if (root['format'] !== RUN_LIST_FORMAT) {
    throw new TraceBundleError('$.format', `expected "${RUN_LIST_FORMAT}"`);
  }
  return runs(root, outlineStep);
}

/** Validates runs whose steps hold their payloads and wraps them as a bundle. */
export function bundleOf(input: readonly unknown[]): TraceBundle {
  return {
    format: TRACE_BUNDLE_FORMAT,
    version: TRACE_BUNDLE_VERSION,
    runs: runs({ runs: input }, inlineStep),
  };
}

/**
 * Validates the JSON written by `lumen-trace export` (already parsed with `JSON.parse`), of this layout
 * version or an earlier one, and returns it typed, each step with its payloads. Throws `TraceBundleError`
 * naming the first offending field, so a hand-edited or truncated file never reaches the UI half-read.
 */
export function parseTraceBundle(input: unknown): TraceBundle {
  const root = record(input, '$');
  if (root['format'] !== TRACE_BUNDLE_FORMAT) {
    throw new TraceBundleError('$.format', `expected "${TRACE_BUNDLE_FORMAT}"`);
  }
  const version = root['version'];
  if (version !== 1 && version !== TRACE_BUNDLE_VERSION) {
    throw new TraceBundleError('$.version', `unsupported version ${String(version)}`);
  }
  const step = version === 1 ? inlineStep : payloadReader(record(root['payloads'], '$.payloads'));
  return {
    format: TRACE_BUNDLE_FORMAT,
    version: TRACE_BUNDLE_VERSION,
    runs: runs(root, step),
  };
}

/**
 * The runs as a bundle's JSON text, which the console opens and `lumen-trace import` adds to an archive. It has
 * the first layout, with payloads written in the steps.
 */
export function stringifyTraceBundle(input: readonly TraceRun[]): string {
  return JSON.stringify({ format: TRACE_BUNDLE_FORMAT, version: 1, runs: input });
}

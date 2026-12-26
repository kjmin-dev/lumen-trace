import type { JsonValue, StepKind, TraceRun, TraceStep } from './types.js';

/** `format` value written by `lumen-trace export`. */
export const TRACE_BUNDLE_FORMAT = 'lumen-trace.bundle';
/** Bundle layout version this package reads. */
export const TRACE_BUNDLE_VERSION = 1;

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

function step(value: unknown, path: string): TraceStep {
  const obj = record(value, path);
  const kind = str(obj, 'kind', path);
  if (!STEP_KINDS.has(kind))
    throw new TraceBundleError(`${path}.kind`, `unknown step kind "${kind}"`);
  if (!('request' in obj)) throw new TraceBundleError(`${path}.request`, 'missing');
  if (!('response' in obj)) throw new TraceBundleError(`${path}.response`, 'missing');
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
    request: json(obj['request'], `${path}.request`),
    response: json(obj['response'], `${path}.response`),
  };
}

function run(value: unknown, path: string): TraceRun {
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

/** Validates one run in the bundle's layout, such as the fork `lumen-trace serve` answers with. */
export function parseTraceRun(input: unknown): TraceRun {
  return run(input, '$');
}

/**
 * Validates the JSON written by `lumen-trace export` (already parsed with `JSON.parse`) and returns it
 * typed. Throws `TraceBundleError` naming the first offending field, so a hand-edited or truncated file
 * never reaches the UI half-read.
 */
export function parseTraceBundle(input: unknown): TraceBundle {
  const root = record(input, '$');
  if (root['format'] !== TRACE_BUNDLE_FORMAT) {
    throw new TraceBundleError('$.format', `expected "${TRACE_BUNDLE_FORMAT}"`);
  }
  if (root['version'] !== TRACE_BUNDLE_VERSION) {
    throw new TraceBundleError('$.version', `unsupported version ${String(root['version'])}`);
  }
  const runs = root['runs'];
  if (!Array.isArray(runs)) throw new TraceBundleError('$.runs', 'expected an array');
  const parsed = runs.map((r: unknown, i) => run(r, `$.runs[${i}]`));
  const ids = new Set(parsed.map((r) => r.runId));
  if (ids.size !== parsed.length) throw new TraceBundleError('$.runs', 'duplicate runId');
  parsed.forEach((r, i) => {
    if (r.parentRunId !== null && !ids.has(r.parentRunId)) {
      throw new TraceBundleError(`$.runs[${i}].parentRunId`, `unknown run "${r.parentRunId}"`);
    }
  });
  return { format: TRACE_BUNDLE_FORMAT, version: TRACE_BUNDLE_VERSION, runs: parsed };
}

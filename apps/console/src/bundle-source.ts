import {
  isSqliteDatabase,
  parseTraceBundle,
  type RunSummary,
  type StepOutline,
  type StepSummary,
  type TraceBundle,
  TraceBundleError,
  type TraceStep,
} from '@lumen-trace/core';
import type { DaemonClient, DaemonStatus } from './daemon.js';
import demoBundleJson from '../../../fixtures/demo-bundle.json';
import { readTraceFile } from './trace-file.js';

export interface LoadedBundle {
  readonly label: string;
  readonly runs: readonly RunSummary[];
  /** A step of `runs` with its payloads: at once from a file, which is read whole, else from the daemon. */
  readonly loadStep: (step: StepSummary) => TraceStep | Promise<TraceStep>;
  /** The daemon the runs came from, which can fork them live. */
  readonly daemon?: { readonly client: DaemonClient; readonly status: DaemonStatus };
}

function fromFile(label: string, { runs }: TraceBundle): LoadedBundle {
  return { label, runs, loadStep: (step) => step as TraceStep };
}

/** Reads the archive a `lumen-trace serve` daemon has open. */
export async function loadFromDaemon(
  client: DaemonClient,
  signal?: AbortSignal,
): Promise<LoadedBundle> {
  const [status, runs] = await Promise.all([client.status(signal), client.runs(signal)]);
  return {
    label: `${status.archive} at ${client.link.url}`,
    runs,
    loadStep: (step) => client.step(step as StepOutline),
    daemon: { client, status },
  };
}

/** The bundle `lumen-trace demo` + `lumen-trace export` produce, committed at `fixtures/demo-bundle.json`. */
export const DEMO_BUNDLE: LoadedBundle = fromFile(
  'demo-bundle.json (lumen-trace demo)',
  parseTraceBundle(demoBundleJson),
);

/** Reads a user-chosen file: a `.trace` archive, or a bundle written by `lumen-trace export`. */
export async function loadBundleFile(file: File): Promise<LoadedBundle> {
  if (isSqliteDatabase(new Uint8Array(await file.slice(0, 16).arrayBuffer()))) {
    try {
      return fromFile(file.name, await readTraceFile(file));
    } catch (error) {
      throw new Error(`${file.name}: ${error instanceof Error ? error.message : String(error)}`, {
        cause: error,
      });
    }
  }
  let parsed: unknown;
  try {
    parsed = JSON.parse(await file.text());
  } catch (error) {
    throw new Error(`${file.name} is neither a .trace archive nor a JSON bundle.`, {
      cause: error,
    });
  }
  try {
    return fromFile(file.name, parseTraceBundle(parsed));
  } catch (error) {
    if (error instanceof TraceBundleError) {
      throw new Error(`${file.name}: ${error.message}`, { cause: error });
    }
    throw error;
  }
}

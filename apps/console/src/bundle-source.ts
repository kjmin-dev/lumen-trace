import {
  isSqliteDatabase,
  parseTraceBundle,
  type TraceBundle,
  TraceBundleError,
} from '@lumen-trace/core';
import type { DaemonClient, DaemonStatus } from './daemon.js';
import demoBundleJson from '../../../fixtures/demo-bundle.json';
import { readTraceFile } from './trace-file.js';

export interface LoadedBundle {
  readonly label: string;
  readonly bundle: TraceBundle;
  /** The daemon the runs came from, which can fork them live. */
  readonly daemon?: { readonly client: DaemonClient; readonly status: DaemonStatus };
}

/** Reads the archive a `lumen-trace serve` daemon has open. */
export async function loadFromDaemon(
  client: DaemonClient,
  signal?: AbortSignal,
): Promise<LoadedBundle> {
  const [status, bundle] = await Promise.all([client.status(signal), client.bundle(signal)]);
  return { label: `${status.archive} at ${client.link.url}`, bundle, daemon: { client, status } };
}

/** The bundle `lumen-trace demo` + `lumen-trace export` produce, committed at `fixtures/demo-bundle.json`. */
export const DEMO_BUNDLE: LoadedBundle = {
  label: 'demo-bundle.json (lumen-trace demo)',
  bundle: parseTraceBundle(demoBundleJson),
};

/** Reads a user-chosen file: a `.trace` archive, or a bundle written by `lumen-trace export`. */
export async function loadBundleFile(file: File): Promise<LoadedBundle> {
  if (isSqliteDatabase(new Uint8Array(await file.slice(0, 16).arrayBuffer()))) {
    try {
      return { label: file.name, bundle: await readTraceFile(file) };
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
    return { label: file.name, bundle: parseTraceBundle(parsed) };
  } catch (error) {
    if (error instanceof TraceBundleError) {
      throw new Error(`${file.name}: ${error.message}`, { cause: error });
    }
    throw error;
  }
}

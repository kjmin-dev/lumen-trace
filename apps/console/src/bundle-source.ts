import { parseTraceBundle, type TraceBundle, TraceBundleError } from '@lumen-trace/core';
import demoBundleJson from '../../../fixtures/demo-bundle.json';

export interface LoadedBundle {
  readonly label: string;
  readonly bundle: TraceBundle;
}

/** The bundle `lumen-trace demo` + `lumen-trace export` produce, committed at `fixtures/demo-bundle.json`. */
export const DEMO_BUNDLE: LoadedBundle = {
  label: 'demo-bundle.json (lumen-trace demo)',
  bundle: parseTraceBundle(demoBundleJson),
};

const SQLITE_MAGIC = 'SQLite format 3\u0000';

/** Reads a user-chosen file as a bundle, explaining the fix when it is a raw `.trace` archive instead. */
export async function loadBundleFile(file: File): Promise<LoadedBundle> {
  const head = new TextDecoder('latin1').decode(
    await file.slice(0, SQLITE_MAGIC.length).arrayBuffer(),
  );
  if (head === SQLITE_MAGIC) {
    throw new Error(
      `${file.name} is a .trace SQLite archive. Export it first: lumen-trace export ${file.name} -o bundle.json`,
    );
  }
  let parsed: unknown;
  try {
    parsed = JSON.parse(await file.text());
  } catch (error) {
    throw new Error(`${file.name} is not JSON. Open a bundle written by lumen-trace export.`, {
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

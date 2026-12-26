/** Runs the built `lumen-trace` binary and reads the archives it writes. */
import { type ChildProcess, spawn } from 'node:child_process';
import { createHash } from 'node:crypto';
import { join } from 'node:path';
import { createInterface } from 'node:readline';
import { DatabaseSync, type SQLInputValue } from 'node:sqlite';
import { inflateSync } from 'node:zlib';
import { readTraceArchive, type TraceBundle } from '@lumen-trace/core';

export const BINARY =
  process.env['LUMEN_TRACE_BIN'] ?? join(import.meta.dirname, '../../target/debug/lumen-trace');

export interface LumenTraceProcess {
  readonly child: ChildProcess;
  readonly base: string;
  /** Lines written to stderr so far. */
  readonly log: string[];
  readonly exited: Promise<number | null>;
}

/** Starts a command that serves HTTP, and waits until it prints where. */
export async function startLumenTrace(
  args: readonly string[],
  env: NodeJS.ProcessEnv = process.env,
): Promise<LumenTraceProcess> {
  const child = spawn(BINARY, args, { env, stdio: ['ignore', 'ignore', 'pipe'] });
  const exited = new Promise<number | null>((resolve) => {
    child.once('exit', (code) => resolve(code));
  });
  const log: string[] = [];
  const lines = createInterface({ input: child.stderr ?? process.stdin });
  const base = await new Promise<string>((resolve, reject) => {
    lines.on('line', (line) => {
      log.push(line);
      const at = line.indexOf('listening on ');
      if (at >= 0) resolve(line.slice(at + 'listening on '.length).trim());
    });
    void exited.then((code) =>
      reject(new Error(`lumen-trace ${args[0]} exited (${code}): ${log.join('\n')}`)),
    );
  });
  return { child, base, log, exited };
}

export function readArchive(path: string): Promise<TraceBundle> {
  const db = new DatabaseSync(path, { readOnly: true });
  const source = {
    rows(sql: string, params: readonly (string | number | bigint | Uint8Array | null)[] = []) {
      const statement = db.prepare(sql);
      statement.setReturnArrays(true);
      return statement.all(...(params as SQLInputValue[])) as unknown as readonly (readonly (
        | string
        | number
        | bigint
        | Uint8Array
        | null
      )[])[];
    },
  };
  const decoder = new TextDecoder('utf-8', { fatal: true });
  return readTraceArchive(source, {
    inflate: async (bytes) => new Uint8Array(inflateSync(bytes, { finishFlush: 0 })),
    sha256: async (bytes) => new Uint8Array(createHash('sha256').update(bytes).digest()),
    decodeUtf8: (bytes) => decoder.decode(bytes),
  }).finally(() => db.close());
}

import {
  type ArchiveCodecs,
  readTraceArchive,
  type SqlRowSource,
  type TraceBundle,
  walFreeCopy,
} from '@lumen-trace/core';
import type { SqlJsStatic } from 'sql.js';
import sqlWasmUrl from 'sql.js/dist/sql-wasm-browser.wasm?url';

/** zlib (`deflate` in Compression Streams) and SHA-256, as the archive writer uses them. */
const webCodecs: ArchiveCodecs = {
  async inflate(bytes) {
    const stream = new Blob([bytes.slice()])
      .stream()
      .pipeThrough(new DecompressionStream('deflate'));
    return new Uint8Array(await new Response(stream).arrayBuffer());
  },
  async sha256(bytes) {
    return new Uint8Array(await crypto.subtle.digest('SHA-256', bytes.slice()));
  },
  decodeUtf8: (bytes) => new TextDecoder('utf-8', { fatal: true }).decode(bytes),
};

let sqlite: Promise<SqlJsStatic> | undefined;

/** SQLite compiled to WebAssembly, fetched the first time a `.trace` is opened. */
function loadSqlite(): Promise<SqlJsStatic> {
  sqlite ??= import('sql.js').then(({ default: initSqlJs }) =>
    initSqlJs({ locateFile: () => sqlWasmUrl }),
  );
  return sqlite;
}

/**
 * Reads a `.trace` archive in the browser, verifying every payload's SHA-256 as `lumen-trace verify`
 * does. The file never leaves the page.
 */
export async function readTraceFile(file: Blob): Promise<TraceBundle> {
  const SQL = await loadSqlite();
  const db = new SQL.Database(walFreeCopy(new Uint8Array(await file.arrayBuffer())));
  const source: SqlRowSource = {
    rows: (sql, params = []) =>
      db.exec(
        sql,
        params.map((p) => (typeof p === 'bigint' ? Number(p) : p)),
      )[0]?.values ?? [],
  };
  try {
    return await readTraceArchive(source, webCodecs);
  } finally {
    db.close();
  }
}

import { readFileSync } from 'node:fs';
import initSqlJs, { type Database } from 'sql.js';
import { beforeAll, describe, expect, it } from 'vitest';
import {
  type ArchiveCodecs,
  isSqliteDatabase,
  parseTraceBundle,
  readTraceArchive,
  type SqlRowSource,
  TraceArchiveError,
  walFreeCopy,
} from '../src/index.js';

const fixture = (name: string) =>
  readFileSync(new URL(`../../../fixtures/${name}`, import.meta.url));

/** What a browser uses, and what the console passes: `deflate` in Compression Streams is zlib. */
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

type SqlJs = Awaited<ReturnType<typeof initSqlJs>>;
let SQL: SqlJs;
beforeAll(async () => {
  SQL = await initSqlJs();
});

function open(): Database {
  return new SQL.Database(walFreeCopy(fixture('sample.trace')));
}

function rows(db: Database): SqlRowSource {
  return {
    rows: (sql, params = []) =>
      db.exec(
        sql,
        params.map((p) => (typeof p === 'bigint' ? Number(p) : p)),
      )[0]?.values ?? [],
  };
}

function single(db: Database, sql: string): Uint8Array {
  const value = db.exec(sql)[0]?.values[0]?.[0];
  if (!(value instanceof Uint8Array)) throw new Error(`no blob for ${sql}`);
  return value;
}

async function rejection(db: Database): Promise<string> {
  try {
    await readTraceArchive(rows(db), webCodecs);
  } catch (error) {
    if (error instanceof TraceArchiveError) return error.message;
    throw error;
  }
  throw new Error('the archive was accepted');
}

describe('readTraceArchive', () => {
  it('reads a .trace exactly as lumen-trace export does', async () => {
    const bundle = await readTraceArchive(rows(open()), webCodecs);
    expect(bundle).toEqual(parseTraceBundle(JSON.parse(fixture('sample-bundle.json').toString())));
    const live = bundle.runs.find((run) => run.runId === 'run_live');
    expect(live?.steps.map((step) => step.kind)).toEqual([
      'mcp_request',
      'llm_completion',
      'mcp_tool_call',
    ]);
  });

  it('recognizes SQLite files and makes WAL archives openable in memory', () => {
    const file = fixture('sample.trace');
    expect(isSqliteDatabase(file)).toBe(true);
    expect(isSqliteDatabase(new TextEncoder().encode('{"format":"lumen-trace.bundle"}'))).toBe(
      false,
    );
    expect([file[18], file[19]]).toEqual([2, 2]);
    const copy = walFreeCopy(file);
    expect([copy[18], copy[19]]).toEqual([1, 1]);
    expect([file[18], file[19]]).toEqual([2, 2]);
  });

  it.each([
    [
      'a stored payload',
      "SELECT payload FROM blobs WHERE codec = 'none' LIMIT 1",
      'blobs',
      /integrity mismatch/,
    ],
    [
      'a deflated payload',
      "SELECT payload FROM blobs WHERE codec = 'deflate' LIMIT 1",
      'blobs',
      /corrupt|integrity mismatch/,
    ],
    [
      'a chunk manifest',
      "SELECT payload FROM blobs WHERE codec = 'chunked' LIMIT 1",
      'blobs',
      /chunk `[0-9a-f]{64}` is missing/,
    ],
    ['a chunk', 'SELECT payload FROM chunks LIMIT 1', 'chunks', /corrupt|integrity mismatch/],
  ])('rejects a flipped byte in %s', async (_, query, table, message) => {
    const db = open();
    const payload = single(db, query);
    const tampered = payload.slice();
    const at = Math.floor(tampered.length / 2);
    tampered[at] = (tampered[at] ?? 0) ^ 0x10;
    db.run(`UPDATE ${table} SET payload = ? WHERE payload = ?`, [tampered, payload]);
    expect(await rejection(db)).toMatch(message);
  });

  it('rejects a wrong size, bytes after the deflate stream, and a missing payload', async () => {
    let db = open();
    db.run("UPDATE blobs SET raw_size = raw_size + 1 WHERE codec = 'deflate'");
    expect(await rejection(db)).toMatch(/decodes to \d+ bytes, expected \d+/);

    db = open();
    const payload = single(db, "SELECT payload FROM blobs WHERE codec = 'deflate' LIMIT 1");
    const padded = new Uint8Array([...payload, 0]);
    db.run('UPDATE blobs SET payload = ? WHERE payload = ?', [padded, payload]);
    expect(await rejection(db)).toMatch(/invalid deflate stream/);

    db = open();
    db.run("DELETE FROM blobs WHERE codec = 'chunked'");
    expect(await rejection(db)).toMatch(/references missing blob/);
  });

  it('refuses archives from a newer schema and files that are not archives', async () => {
    const db = open();
    db.run("UPDATE meta SET value = '3' WHERE key = 'schema_version'");
    expect(await rejection(db)).toMatch(
      /schema version 3 is newer than this reader supports \(2\)/,
    );
    const empty = new SQL.Database();
    empty.run('CREATE TABLE meta (key TEXT, value TEXT)');
    expect(await rejection(empty)).toMatch(/not a \.trace archive/);
  });
});

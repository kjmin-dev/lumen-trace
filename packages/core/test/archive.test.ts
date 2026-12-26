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

async function sha256(bytes: Uint8Array): Promise<{ hash: Uint8Array; name: string }> {
  const hash = new Uint8Array(await crypto.subtle.digest('SHA-256', bytes.slice()));
  return { hash, name: [...hash].map((b) => b.toString(16).padStart(2, '0')).join('') };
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

  it('joins the groups of digests a very long payload is listed in', async () => {
    const db = open();
    const lists = rows(db).rows("SELECT sha256, payload FROM blobs WHERE codec = 'chunked'");
    expect(lists.length).toBeGreaterThan(0);
    const before = await readTraceArchive(rows(db), webCodecs);
    for (const [name, manifest] of lists) {
      if (!(manifest instanceof Uint8Array)) throw new Error('no manifest');
      const groups = [manifest.subarray(0, 64), manifest.subarray(64)];
      const list = new Uint8Array(groups.length * 32);
      // oxlint-disable-next-line no-await-in-loop -- a fixture has one such payload
      const digests = await Promise.all(groups.map(sha256));
      digests.forEach(({ hash, name: key }, at) => {
        const group = groups[at] ?? new Uint8Array();
        db.run("INSERT INTO chunks VALUES (?, 'none', ?, ?)", [key, group.length, group]);
        list.set(hash, at * 32);
      });
      db.run("UPDATE blobs SET codec = 'grouped', payload = ? WHERE sha256 = ?", [
        list,
        name as string,
      ]);
    }
    expect(await readTraceArchive(rows(db), webCodecs)).toEqual(before);
    db.run("UPDATE chunks SET payload = zeroblob(raw_size) WHERE codec = 'none'");
    expect(await rejection(db)).toMatch(/integrity mismatch|corrupt/);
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

  it('reads outcomes and parents, and archives that predate them', async () => {
    const db = open();
    db.run("UPDATE steps SET span_id = 'a' || step_index, parent_span_id = 'a0'");
    db.run("UPDATE steps SET outcome = 'error' WHERE step_index = 1");
    const [root] = (await readTraceArchive(rows(db), webCodecs)).runs;
    expect(root?.steps.slice(0, 3).map((s) => [s.outcome, s.parentStepIndex])).toEqual([
      ['ok', null],
      ['error', 0],
      ['ok', 0],
    ]);
    for (const column of ['outcome', 'span_id', 'parent_span_id']) {
      db.run(`ALTER TABLE steps DROP COLUMN ${column}`);
    }
    db.run("UPDATE meta SET value = '3' WHERE key = 'schema_version'");
    const [old] = (await readTraceArchive(rows(db), webCodecs)).runs;
    expect(old?.steps[0]).toMatchObject({ outcome: null, parentStepIndex: null });
  });

  it('refuses archives from a newer schema and files that are not archives', async () => {
    const db = open();
    db.run("UPDATE meta SET value = '99' WHERE key = 'schema_version'");
    expect(await rejection(db)).toMatch(/schema version 99 is newer than this reader supports/);
    const empty = new SQL.Database();
    empty.run('CREATE TABLE meta (key TEXT, value TEXT)');
    expect(await rejection(empty)).toMatch(/not a \.trace archive/);
  });
});

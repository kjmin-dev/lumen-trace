import { bundleOf, type TraceBundle } from './bundle.js';

/** A value SQLite returns to JavaScript (`sql.js` and `node:sqlite` both use these). */
export type SqlValue = string | number | bigint | Uint8Array | null;

/** Read-only access to an open `.trace` database: rows as arrays, in column order. */
export interface SqlRowSource {
  rows(sql: string, params?: readonly SqlValue[]): readonly (readonly SqlValue[])[];
}

/**
 * The byte transforms the reader needs, injected so this package stays free of platform APIs. In a
 * browser or Node: `DecompressionStream('deflate')` (zlib, as the Rust side writes),
 * `crypto.subtle.digest('SHA-256', …)` and `new TextDecoder('utf-8', { fatal: true })`.
 */
export interface ArchiveCodecs {
  /** Inflates a zlib stream; must reject corrupt input and bytes after the end of the stream. */
  inflate(bytes: Uint8Array): Promise<Uint8Array>;
  sha256(bytes: Uint8Array): Promise<Uint8Array>;
  /** Decodes UTF-8; must reject invalid sequences rather than replace them. */
  decodeUtf8(bytes: Uint8Array): string;
}

const SQLITE_MAGIC = 'SQLite format 3\u0000';

/** Whether `head` (at least the first 16 bytes of a file) starts like a SQLite database. */
export function isSqliteDatabase(head: Uint8Array): boolean {
  return (
    head.length >= SQLITE_MAGIC.length &&
    [...SQLITE_MAGIC].every((char, i) => head[i] === char.charCodeAt(0))
  );
}

/**
 * A copy of a database file that in-memory SQLite builds (sql.js) can open. `.trace` archives use WAL
 * journaling, which needs shared memory such builds lack; the main file of a closed archive holds every
 * committed page, so marking the copy as rollback-journaled (header bytes 18 and 19) is all it takes.
 * Steps a still-running recorder has not checkpointed live in its `-wal` file and are not in the copy.
 */
export function walFreeCopy(file: Uint8Array): Uint8Array {
  // `new Uint8Array(view)` copies; `slice` would not on a Node `Buffer`.
  const copy = new Uint8Array(file);
  if (copy.length > 19 && copy[18] === 2 && copy[19] === 2) {
    copy[18] = 1;
    copy[19] = 1;
  }
  return copy;
}

/** Newest `.trace` schema version this reader understands. */
export const TRACE_SCHEMA_VERSION = 4;

export class TraceArchiveError extends Error {
  constructor(message: string, options?: ErrorOptions) {
    super(message, options);
    this.name = 'TraceArchiveError';
  }
}

const DIGEST_BYTES = 32;

function hex(bytes: Uint8Array): string {
  let out = '';
  for (const byte of bytes) out += byte.toString(16).padStart(2, '0');
  return out;
}

function integer(value: SqlValue | undefined, what: string): number {
  const n = typeof value === 'bigint' ? Number(value) : value;
  if (typeof n !== 'number' || !Number.isSafeInteger(n)) {
    throw new TraceArchiveError(`${what} is not an integer`);
  }
  return n;
}

function text(value: SqlValue | undefined, what: string): string {
  if (typeof value !== 'string') throw new TraceArchiveError(`${what} is not text`);
  return value;
}

function blob(value: SqlValue | undefined, what: string): Uint8Array {
  if (value instanceof Uint8Array) return value;
  // SQLite hands back a zero-length blob as an empty string or null in some bindings.
  if (value === '' || value === null) return new Uint8Array();
  throw new TraceArchiveError(`${what} is not a blob`);
}

function concat(parts: readonly Uint8Array[]): Uint8Array {
  const out = new Uint8Array(parts.reduce((n, p) => n + p.length, 0));
  let offset = 0;
  for (const part of parts) {
    out.set(part, offset);
    offset += part.length;
  }
  return out;
}

/** The index of the step whose span the step in `row` was made under. */
function parentOf(
  row: readonly SqlValue[],
  bySpan: ReadonlyMap<SqlValue | undefined, SqlValue | undefined>,
): SqlValue {
  const parent = row[16];
  const index = typeof parent === 'string' ? bySpan.get(parent) : undefined;
  return index === undefined || index === row[0] ? null : index;
}

/**
 * Reads every run of a `.trace` archive into the bundle shape `lumen-trace export` writes, verifying each
 * payload the way `lumen-trace verify` does: a known codec, exactly `raw_size` decoded bytes, a SHA-256
 * equal to its key, and the same for every chunk of a chunked payload.
 */
export async function readTraceArchive(
  source: SqlRowSource,
  codecs: ArchiveCodecs,
): Promise<TraceBundle> {
  const meta = source.rows("SELECT value FROM meta WHERE key = 'schema_version'");
  const versionText = meta[0]?.[0];
  if (versionText === undefined) {
    throw new TraceArchiveError('not a .trace archive: it records no schema version');
  }
  const version = Number(versionText);
  if (!Number.isInteger(version) || version < 1) {
    throw new TraceArchiveError(`unrecognized schema version \`${String(versionText)}\``);
  }
  if (version > TRACE_SCHEMA_VERSION) {
    throw new TraceArchiveError(
      `archive schema version ${version} is newer than this reader supports (${TRACE_SCHEMA_VERSION})`,
    );
  }

  const chunks = new Map<string, Promise<Uint8Array>>();
  const payloads = new Map<string, Promise<unknown>>();

  async function verified(
    digest: string,
    codec: string,
    rawSize: number,
    stored: Uint8Array,
    resolveChunk: ((chunkDigest: string) => Promise<Uint8Array>) | null,
  ): Promise<Uint8Array> {
    const corrupt = (reason: string, cause?: unknown) =>
      new TraceArchiveError(
        `blob \`${digest}\` is corrupt: ${reason}`,
        cause === undefined ? undefined : { cause },
      );
    let decoded: Uint8Array;
    if (codec === 'none') {
      decoded = stored;
    } else if (codec === 'deflate') {
      try {
        decoded = await codecs.inflate(stored);
      } catch (error) {
        throw corrupt('invalid deflate stream', error);
      }
    } else if ((codec === 'chunked' || codec === 'grouped') && resolveChunk) {
      const join = async (manifest: Uint8Array): Promise<Uint8Array> => {
        if (manifest.length % DIGEST_BYTES !== 0) {
          throw corrupt(
            `chunk manifest of ${manifest.length} bytes is not a list of SHA-256 digests`,
          );
        }
        const parts: Promise<Uint8Array>[] = [];
        for (let at = 0; at < manifest.length; at += DIGEST_BYTES) {
          parts.push(resolveChunk(hex(manifest.subarray(at, at + DIGEST_BYTES))));
        }
        return concat(await Promise.all(parts));
      };
      // A grouped payload's manifest is itself cut into chunks.
      decoded = await join(codec === 'grouped' ? await join(stored) : stored);
    } else {
      throw corrupt(`unsupported codec \`${codec}\``);
    }
    if (decoded.length !== rawSize) {
      throw corrupt(`decodes to ${decoded.length} bytes, expected ${rawSize}`);
    }
    const actual = hex(await codecs.sha256(decoded));
    if (actual !== digest) {
      throw new TraceArchiveError(
        `blob integrity mismatch for \`${digest}\` (computed \`${actual}\`)`,
      );
    }
    return decoded;
  }

  function chunk(digest: string): Promise<Uint8Array> {
    let pending = chunks.get(digest);
    if (!pending) {
      const row = source.rows('SELECT codec, raw_size, payload FROM chunks WHERE sha256 = ?', [
        digest,
      ])[0];
      pending = row
        ? verified(
            digest,
            text(row[0], `chunk ${digest} codec`),
            integer(row[1], `chunk ${digest} raw_size`),
            blob(row[2], `chunk ${digest} payload`),
            null,
          )
        : Promise.reject(new TraceArchiveError(`chunk \`${digest}\` is missing`));
      chunks.set(digest, pending);
    }
    return pending;
  }

  function payload(digest: string, where: string): Promise<unknown> {
    let pending = payloads.get(digest);
    if (!pending) {
      const row = source.rows('SELECT codec, raw_size, payload FROM blobs WHERE sha256 = ?', [
        digest,
      ])[0];
      pending = row
        ? verified(
            digest,
            text(row[0], `blob ${digest} codec`),
            integer(row[1], `blob ${digest} raw_size`),
            blob(row[2], `blob ${digest} payload`),
            chunk,
          ).then((raw) => JSON.parse(codecs.decodeUtf8(raw)) as unknown)
        : Promise.reject(new TraceArchiveError(`${where} references missing blob \`${digest}\``));
      payloads.set(digest, pending);
    }
    return pending;
  }

  // Version 4 added how steps ended and the spans that link them.
  const linked = version >= 4 ? 'outcome, span_id, parent_span_id' : 'NULL, NULL, NULL';
  const runRows = source.rows(
    'SELECT run_id, agent_name, created_at_ms, parent_run_id, fork_step_index FROM runs ORDER BY created_at_ms ASC, run_id ASC',
  );
  const runs = await Promise.all(
    runRows.map(async (run) => {
      const runId = text(run[0], 'run_id');
      const stepRows = source.rows(
        `SELECT step_index, kind, name, model_or_server, cassette_key, started_at_ms, duration_ms,
                ttft_ms, input_tokens, output_tokens, cost_microdollars, replayed_from_cassette,
                request_hash, response_hash, ${linked}
         FROM steps WHERE run_id = ? ORDER BY step_index ASC`,
        [runId],
      );
      const bySpan = new Map(stepRows.map((row) => [row[15], row[0]]));
      const steps = await Promise.all(
        stepRows.map(async (row) => {
          const where = `step ${String(row[0])} of run \`${runId}\``;
          const [request, response] = await Promise.all([
            payload(text(row[12], `${where} request_hash`), where),
            payload(text(row[13], `${where} response_hash`), where),
          ]);
          return {
            stepIndex: integer(row[0], `${where} step_index`),
            kind: text(row[1], `${where} kind`),
            name: text(row[2], `${where} name`),
            modelOrServer: text(row[3], `${where} model_or_server`),
            cassetteKey: text(row[4], `${where} cassette_key`),
            startedAtMs: integer(row[5], `${where} started_at_ms`),
            durationMs: integer(row[6], `${where} duration_ms`),
            ttftMs: row[7] === null ? null : integer(row[7], `${where} ttft_ms`),
            inputTokens: integer(row[8], `${where} input_tokens`),
            outputTokens: integer(row[9], `${where} output_tokens`),
            costMicrodollars: integer(row[10], `${where} cost_microdollars`),
            replayedFromCassette: integer(row[11], `${where} replayed_from_cassette`) !== 0,
            outcome: row[14] ?? null,
            parentStepIndex: parentOf(row, bySpan),
            request,
            response,
          };
        }),
      );
      return {
        runId,
        agentName: text(run[1], `run ${runId} agent_name`),
        createdAtMs: integer(run[2], `run ${runId} created_at_ms`),
        parentRunId: run[3] === null ? null : text(run[3], `run ${runId} parent_run_id`),
        forkStepIndex: run[4] === null ? null : integer(run[4], `run ${runId} fork_step_index`),
        steps,
      };
    }),
  );
  // The bundle parser applies the same structural checks an exported bundle gets.
  return bundleOf(runs);
}

/** Stands in for the live APIs of OpenAI (Realtime) and Google (Gemini Live), over a WebSocket of its own. */
import { createHash } from 'node:crypto';
import { createServer, type IncomingMessage } from 'node:http';
import type { AddressInfo } from 'node:net';
import type { Duplex } from 'node:stream';

type Fields = { readonly [key: string]: unknown };

export interface LiveProvider {
  readonly url: string;
  /** The head of each connection. */
  readonly opened: IncomingMessage[];
  close(): Promise<void>;
}

/** Sound, as far as anyone who does not listen can tell. */
export const SOUND = Buffer.alloc(3_000, 7).toString('base64');

function send(socket: Duplex, event: Fields, binary: boolean): void {
  const payload = Buffer.from(JSON.stringify(event));
  const head =
    payload.length < 126
      ? Buffer.from([binary ? 0x82 : 0x81, payload.length])
      : Buffer.from([binary ? 0x82 : 0x81, 126, payload.length >> 8, payload.length & 0xff]);
  socket.write(Buffer.concat([head, payload]));
}

/** Calls back for each message of a client that sends every message in one frame shorter than 64 KiB. */
function onMessage(socket: Duplex, handle: (event: Fields) => void): void {
  let pending = Buffer.alloc(0);
  socket.on('data', (chunk: Buffer) => {
    pending = Buffer.concat([pending, chunk]);
    for (;;) {
      if (pending.length < 2) return;
      const short = (pending[1] ?? 0) & 0x7f;
      const start = short === 126 ? 4 : 2;
      if (pending.length < start) return;
      const length = short === 126 ? pending.readUInt16BE(2) : short;
      const end = start + 4 + length;
      if (pending.length < end) return;
      const mask = pending.subarray(start, start + 4);
      const payload = pending.subarray(start + 4, end).map((byte, i) => byte ^ (mask[i % 4] ?? 0));
      const opcode = (pending[0] ?? 0) & 0x0f;
      pending = pending.subarray(end);
      if (opcode === 8) {
        socket.end(Buffer.from([0x88, 0]));
        return;
      }
      if (opcode <= 2) handle(JSON.parse(Buffer.from(payload).toString('utf8')) as Fields);
    }
  });
}

function realtime(socket: Duplex): void {
  send(socket, { type: 'session.created', session: { model: 'gpt-realtime' } }, false);
  onMessage(socket, (event) => {
    if (event['type'] !== 'response.create') return;
    for (const answer of [
      { type: 'response.created', response: { id: 'resp_1' } },
      { type: 'response.output_audio.delta', delta: SOUND },
      { type: 'response.output_audio_transcript.delta', delta: 'Rolling ' },
      { type: 'response.output_audio_transcript.delta', delta: 'back' },
      {
        type: 'response.done',
        response: { status: 'completed', usage: { input_tokens: 40, output_tokens: 12 } },
      },
    ]) {
      send(socket, answer, false);
    }
  });
}

function gemini(socket: Duplex): void {
  onMessage(socket, (event) => {
    if ('setup' in event) send(socket, { setupComplete: {} }, true);
    if (!('clientContent' in event)) return;
    for (const text of ['Look', 'ing']) {
      send(socket, { serverContent: { modelTurn: { parts: [{ text }] } } }, true);
    }
    const usageMetadata = { promptTokenCount: 5, candidatesTokenCount: 2 };
    send(socket, { serverContent: { turnComplete: true }, usageMetadata }, true);
  });
}

export async function startLiveProvider(): Promise<LiveProvider> {
  const opened: IncomingMessage[] = [];
  const sockets = new Set<Duplex>();
  const server = createServer((_, res) => res.writeHead(404).end());
  server.on('upgrade', (request, socket) => {
    opened.push(request);
    sockets.add(socket);
    socket.on('error', () => undefined);
    const accept = createHash('sha1')
      .update(`${request.headers['sec-websocket-key']}258EAFA5-E914-47DA-95CA-C5AB0DC85B11`)
      .digest('base64');
    const isRealtime = request.url?.startsWith('/v1/realtime') ?? false;
    socket.write(
      [
        'HTTP/1.1 101 Switching Protocols',
        'Upgrade: websocket',
        'Connection: Upgrade',
        `Sec-WebSocket-Accept: ${accept}`,
        ...(isRealtime ? ['Sec-WebSocket-Protocol: realtime'] : []),
        '\r\n',
      ].join('\r\n'),
    );
    if (isRealtime) realtime(socket);
    else gemini(socket);
  });
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  const { port } = server.address() as AddressInfo;
  return {
    url: `http://127.0.0.1:${port}`,
    opened,
    close: () =>
      new Promise((resolve) => {
        for (const socket of sockets) socket.destroy();
        server.close(() => resolve());
      }),
  };
}

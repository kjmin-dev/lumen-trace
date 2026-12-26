/**
 * A fake LLM provider speaking the wire formats of OpenAI (chat completions, embeddings), Anthropic
 * (messages), Gemini (`streamGenerateContent?alt=sse`) and OpenRouter (OpenAI-compatible, with `usage.cost`).
 * Each answer carries fixed token usage, so recorded costs are exact.
 */
import { createServer, type IncomingMessage, type ServerResponse } from 'node:http';
import type { AddressInfo } from 'node:net';

export interface ProviderRequest {
  readonly method: string;
  readonly url: string;
  readonly credential: string | null;
  readonly body: unknown;
}

export interface FakeProvider {
  readonly url: string;
  readonly requests: ProviderRequest[];
  close(): Promise<void>;
}

type Fields = { readonly [key: string]: unknown };

function isFields(value: unknown): value is Fields {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function sse(res: ServerResponse, events: readonly (readonly [string | null, unknown])[]): void {
  res.writeHead(200, { 'content-type': 'text/event-stream', 'cache-control': 'no-cache' });
  for (const [event, data] of events) {
    const payload = typeof data === 'string' ? data : JSON.stringify(data);
    res.write(`${event === null ? '' : `event: ${event}\n`}data: ${payload}\n\n`);
  }
  res.end();
}

function json(res: ServerResponse, body: unknown): void {
  res.writeHead(200, { 'content-type': 'application/json' });
  res.end(JSON.stringify(body));
}

const OPENAI_MODEL = 'gpt-5.4-mini-2026-03-17';

function openAiStream(res: ServerResponse): void {
  const chunk = (delta: Fields, finish: string | null) => ({
    id: 'chatcmpl-stream',
    object: 'chat.completion.chunk',
    created: 1_796_256_000,
    model: OPENAI_MODEL,
    choices: [{ index: 0, delta, finish_reason: finish, logprobs: null }],
  });
  sse(res, [
    [null, chunk({ role: 'assistant', content: '' }, null)],
    [null, chunk({ content: 'Hello' }, null)],
    [null, chunk({ content: ' world' }, null)],
    [null, chunk({}, 'stop')],
    [
      null,
      {
        id: 'chatcmpl-stream',
        object: 'chat.completion.chunk',
        created: 1_796_256_000,
        model: OPENAI_MODEL,
        choices: [],
        usage: {
          prompt_tokens: 1200,
          completion_tokens: 40,
          total_tokens: 1240,
          prompt_tokens_details: { cached_tokens: 1000 },
        },
      },
    ],
    [null, '[DONE]'],
  ]);
}

/**
 * Streams one `query_deploys` call whose arguments follow the system prompt, so a fork that edits the
 * prompt gets a different call: a thorough agent looks back 7 days, any other 1.
 */
function openAiToolStream(res: ServerResponse, body: Fields): void {
  const [first] = Array.isArray(body['messages']) ? (body['messages'] as unknown[]) : [];
  const thorough = isFields(first) && String(first['content']).includes('thorough');
  const chunk = (delta: Fields, finish: string | null) => ({
    id: 'chatcmpl-tools',
    object: 'chat.completion.chunk',
    created: 1_796_256_000,
    model: OPENAI_MODEL,
    choices: [{ index: 0, delta, finish_reason: finish, logprobs: null }],
  });
  const call = (fn: Fields, rest: Fields = {}) => ({
    tool_calls: [{ index: 0, function: fn, ...rest }],
  });
  sse(res, [
    [
      null,
      chunk(
        {
          role: 'assistant',
          content: null,
          ...call({ name: 'query_deploys', arguments: '' }, { id: 'call_1', type: 'function' }),
        },
        null,
      ),
    ],
    [null, chunk(call({ arguments: '{"service":"checkout",' }), null)],
    [null, chunk(call({ arguments: `"days":${thorough ? 7 : 1}}` }), null)],
    [null, chunk({}, 'tool_calls')],
    [
      null,
      {
        id: 'chatcmpl-tools',
        object: 'chat.completion.chunk',
        created: 1_796_256_000,
        model: OPENAI_MODEL,
        choices: [],
        usage: {
          prompt_tokens: thorough ? 1300 : 1200,
          completion_tokens: 40,
          total_tokens: thorough ? 1340 : 1240,
        },
      },
    ],
    [null, '[DONE]'],
  ]);
}

function completion(model: string, usage: Fields): Fields {
  return {
    id: 'chatcmpl-json',
    object: 'chat.completion',
    created: 1_796_256_000,
    model,
    choices: [
      {
        index: 0,
        message: { role: 'assistant', content: 'Patched', refusal: null },
        finish_reason: 'stop',
        logprobs: null,
      },
    ],
    usage,
  };
}

function anthropicStream(res: ServerResponse): void {
  sse(res, [
    [
      'message_start',
      {
        type: 'message_start',
        message: {
          id: 'msg_e2e',
          type: 'message',
          role: 'assistant',
          model: 'claude-haiku-4-5-20251001',
          content: [],
          stop_reason: null,
          stop_sequence: null,
          usage: {
            input_tokens: 500,
            output_tokens: 1,
            cache_read_input_tokens: 2000,
            cache_creation_input_tokens: 0,
          },
        },
      },
    ],
    [
      'content_block_start',
      { type: 'content_block_start', index: 0, content_block: { type: 'text', text: '' } },
    ],
    [
      'content_block_delta',
      { type: 'content_block_delta', index: 0, delta: { type: 'text_delta', text: 'Ready' } },
    ],
    ['content_block_stop', { type: 'content_block_stop', index: 0 }],
    [
      'message_delta',
      {
        type: 'message_delta',
        delta: { stop_reason: 'end_turn', stop_sequence: null },
        usage: { output_tokens: 30 },
      },
    ],
    ['message_stop', { type: 'message_stop' }],
  ]);
}

const geminiChunk = (text: string, finish: boolean, usage: Fields) => ({
  candidates: [
    {
      content: { parts: [{ text }], role: 'model' },
      ...(finish ? { finishReason: 'STOP' } : {}),
      index: 0,
    },
  ],
  usageMetadata: usage,
  modelVersion: 'gemini-3-flash-preview',
});

function geminiStream(res: ServerResponse): void {
  sse(res, [
    [null, geminiChunk('Gem', false, { promptTokenCount: 100, totalTokenCount: 100 })],
    [
      null,
      geminiChunk('ini', true, {
        promptTokenCount: 100,
        candidatesTokenCount: 10,
        thoughtsTokenCount: 5,
        totalTokenCount: 115,
      }),
    ],
  ]);
}

function embeddings(res: ServerResponse): void {
  const vector = Buffer.from(new Float32Array([0.25, -0.5, 1]).buffer).toString('base64');
  json(res, {
    object: 'list',
    data: [{ object: 'embedding', index: 0, embedding: vector }],
    model: 'text-embedding-3-small',
    usage: { prompt_tokens: 8, total_tokens: 8 },
  });
}

async function readBody(req: IncomingMessage): Promise<unknown> {
  const parts: Buffer[] = [];
  for await (const part of req)
    parts.push(Buffer.isBuffer(part) ? part : Buffer.from(String(part)));
  const text = Buffer.concat(parts).toString('utf8');
  return text === '' ? null : (JSON.parse(text) as unknown);
}

function credentialOf(req: IncomingMessage): string | null {
  const header =
    req.headers['authorization'] ?? req.headers['x-api-key'] ?? req.headers['x-goog-api-key'];
  return typeof header === 'string' ? header : null;
}

export async function startFakeProvider(): Promise<FakeProvider> {
  const requests: ProviderRequest[] = [];
  const server = createServer((req, res) => {
    void (async () => {
      const body = await readBody(req);
      const url = req.url ?? '/';
      requests.push({ method: req.method ?? 'GET', url, credential: credentialOf(req), body });
      const path = url.split('?')[0];
      const streamed = isFields(body) && body['stream'] === true;
      if (path === '/v1/chat/completions') {
        if (streamed && Array.isArray(body['tools'])) openAiToolStream(res, body);
        else if (streamed) openAiStream(res);
        else
          json(
            res,
            completion(OPENAI_MODEL, {
              prompt_tokens: 300,
              completion_tokens: 20,
              total_tokens: 320,
            }),
          );
      } else if (path === '/v1/embeddings') {
        embeddings(res);
      } else if (path === '/v1/messages') {
        anthropicStream(res);
      } else if (
        /^\/v1(beta)?\/models\/gemini-3-flash-preview:streamGenerateContent$/.test(path ?? '')
      ) {
        geminiStream(res);
      } else if (path === '/api/v1/chat/completions') {
        json(
          res,
          completion('openai/gpt-5.4-mini', {
            prompt_tokens: 50,
            completion_tokens: 10,
            total_tokens: 60,
            cost: 0.000123,
          }),
        );
      } else {
        res.writeHead(404, { 'content-type': 'application/json' });
        res.end(JSON.stringify({ error: { message: `no fake for ${url}` } }));
      }
    })();
  });
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  const { port } = server.address() as AddressInfo;
  return {
    url: `http://127.0.0.1:${port}`,
    requests,
    close: () =>
      new Promise<void>((resolve) => {
        server.closeAllConnections();
        server.close(() => resolve());
      }),
  };
}

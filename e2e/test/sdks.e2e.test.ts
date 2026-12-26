/**
 * Milestone 3 acceptance, with the real SDKs: an agent that calls OpenAI, Anthropic, Gemini and OpenRouter
 * through `lumen-trace proxy`, a Streamable HTTP MCP server through an MCP route, a stdio MCP server through
 * `lumen-trace mcp`, and exports OpenTelemetry GenAI spans (OTLP/JSON and OTLP/protobuf) to the proxy's
 * `/v1/traces`, is recorded into one run: every call once, priced, and without a credential.
 *
 * Needs `target/debug/lumen-trace` (`cargo build -p lumen-trace`) and a built `@lumen-trace/core`;
 * `mise run check:e2e` does both.
 */
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import Anthropic from '@anthropic-ai/sdk';
import { GoogleGenAI } from '@google/genai';
import { type TraceBundle, type TraceStep, tokenArrivals } from '@lumen-trace/core';
import { Client } from '@modelcontextprotocol/sdk/client/index.js';
import { StdioClientTransport } from '@modelcontextprotocol/sdk/client/stdio.js';
import { StreamableHTTPClientTransport } from '@modelcontextprotocol/sdk/client/streamableHttp.js';
import {
  type Attributes,
  context,
  type Span,
  SpanKind,
  trace,
  type Tracer,
} from '@opentelemetry/api';
import { OTLPTraceExporter as JsonTraceExporter } from '@opentelemetry/exporter-trace-otlp-http';
import { OTLPTraceExporter as ProtobufTraceExporter } from '@opentelemetry/exporter-trace-otlp-proto';
import { resourceFromAttributes } from '@opentelemetry/resources';
import { SimpleSpanProcessor, type SpanExporter, TracerProvider } from '@opentelemetry/sdk-trace';
import OpenAI from 'openai';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import {
  BINARY,
  type LumenTraceProcess,
  readArchive,
  startLumenTrace,
} from '../fixtures/lumen-trace.ts';
import { startHttpMcpServer, type HttpMcpServer } from '../fixtures/mcp-http-server.ts';
import { startFakeProvider, type FakeProvider } from '../fixtures/provider.ts';

const RUN_ID = 'run-sdk-e2e';
const API_KEY = 'sk-e2e-never-recorded-58c1';
const STDIO_SERVER = fileURLToPath(new URL('../fixtures/stdio-server.ts', import.meta.url));

function startProxy(
  archive: string,
  provider: FakeProvider,
  mcp: HttpMcpServer,
): Promise<LumenTraceProcess> {
  return startLumenTrace([
    'proxy',
    '--archive',
    archive,
    '--run-id',
    RUN_ID,
    '--agent',
    'sdk-e2e-agent',
    '--listen',
    '127.0.0.1:0',
    '--route',
    `openai=${provider.url}`,
    '--route',
    `anthropic=${provider.url}`,
    '--route',
    `gemini=${provider.url}`,
    '--route',
    `openrouter=${provider.url}/api`,
    '--mcp-route',
    `weather=${mcp.url}`,
  ]);
}

function tracerExporting(exporter: SpanExporter): { tracer: Tracer; provider: TracerProvider } {
  const provider = new TracerProvider({
    resource: resourceFromAttributes({ 'service.name': 'sdk-e2e-agent' }),
    spanProcessors: [new SimpleSpanProcessor({ exporter })],
  });
  return { tracer: provider.getTracer('lumen-trace-e2e'), provider };
}

/** Runs `call` inside a span, ending the span when the call settles. */
async function inSpan<T>(
  tracer: Tracer,
  name: string,
  kind: SpanKind,
  attributes: Attributes,
  call: (span: Span) => Promise<T>,
  parent?: Span,
): Promise<T> {
  const parentContext = parent ? trace.setSpan(context.active(), parent) : context.active();
  const span = tracer.startSpan(name, { kind, attributes }, parentContext);
  try {
    return await call(span);
  } finally {
    span.end();
  }
}

describe('an agent built on the real SDKs', () => {
  let dir: string;
  let provider: FakeProvider;
  let mcpServer: HttpMcpServer;
  let proxy: LumenTraceProcess;
  let bundle: TraceBundle;
  let steps: readonly TraceStep[];
  /** `steps` without the agent's turn, which begins first. */
  let calls: readonly TraceStep[];
  let requestsWhileRecording = 0;
  /** What each client got back, asserted below: the proxy and the relay must pass every answer through. */
  const answers: Record<string, unknown> = {};

  beforeAll(async () => {
    dir = mkdtempSync(join(tmpdir(), 'lumen-trace-e2e-'));
    const archive = join(dir, 'session.trace');
    provider = await startFakeProvider();
    mcpServer = await startHttpMcpServer();
    proxy = await startProxy(archive, provider, mcpServer);
    const otlp = `${proxy.base}/v1/traces`;
    const json = tracerExporting(new JsonTraceExporter({ url: otlp }));
    const protobuf = tracerExporting(new ProtobufTraceExporter({ url: otlp }));

    const agentSpan = json.tracer.startSpan('invoke_agent triage', {
      kind: SpanKind.INTERNAL,
      attributes: { 'gen_ai.operation.name': 'invoke_agent', 'gen_ai.agent.name': 'triage' },
    });

    // MCP: a Streamable HTTP server behind the proxy, and a stdio server behind the relay.
    const weather = new Client({ name: 'sdk-e2e', version: '1.0.0' });
    const weatherTransport = new StreamableHTTPClientTransport(new URL(`${proxy.base}/weather`));
    await weather.connect(weatherTransport);
    const files = new Client({ name: 'sdk-e2e', version: '1.0.0' });
    const filesTransport = new StdioClientTransport({
      command: BINARY,
      args: [
        'mcp',
        '--archive',
        archive,
        '--run-id',
        RUN_ID,
        '--agent',
        'sdk-e2e-agent',
        '--',
        process.execPath,
        STDIO_SERVER,
      ],
      stderr: 'ignore',
    });
    await files.connect(filesTransport);

    // LLM calls through the proxy, each SDK pointed at its route.
    const openai = new OpenAI({
      apiKey: API_KEY,
      baseURL: `${proxy.base}/openai/v1`,
      maxRetries: 0,
    });
    const stream = await openai.chat.completions.create({
      model: 'gpt-5.4-mini',
      messages: [{ role: 'user', content: 'Fix the bug' }],
      stream: true,
      stream_options: { include_usage: true },
    });
    let streamed = '';
    for await (const chunk of stream) streamed += chunk.choices[0]?.delta.content ?? '';
    answers.openaiStream = streamed;

    // The same call as the SDK's instrumentation reports it: recorded once, by the proxy.
    const patched = await inSpan(
      protobuf.tracer,
      'chat gpt-5.4-mini',
      SpanKind.CLIENT,
      {
        'gen_ai.operation.name': 'chat',
        'gen_ai.provider.name': 'openai',
        'gen_ai.request.model': 'gpt-5.4-mini',
      },
      async (span) => {
        const response = await openai.chat.completions.create({
          model: 'gpt-5.4-mini',
          messages: [{ role: 'user', content: 'Patch it' }],
        });
        span.setAttributes({
          'gen_ai.response.model': response.model,
          'gen_ai.usage.input_tokens': response.usage?.prompt_tokens ?? 0,
          'gen_ai.usage.output_tokens': response.usage?.completion_tokens ?? 0,
        });
        return response;
      },
      agentSpan,
    );
    answers.openaiJson = patched.choices[0]?.message.content;

    const anthropic = new Anthropic({
      apiKey: API_KEY,
      baseURL: `${proxy.base}/anthropic`,
      maxRetries: 0,
    });
    const message = await anthropic.messages
      .stream({
        model: 'claude-haiku-4-5',
        max_tokens: 64,
        messages: [{ role: 'user', content: 'Ready?' }],
      })
      .finalMessage();
    answers.anthropic = message.content[0]?.type === 'text' ? message.content[0].text : null;

    const gemini = new GoogleGenAI({
      apiKey: API_KEY,
      httpOptions: { baseUrl: `${proxy.base}/gemini` },
    });
    let geminiText = '';
    for await (const chunk of await gemini.models.generateContentStream({
      model: 'gemini-3-flash-preview',
      contents: 'Summarize the incident',
    })) {
      geminiText += chunk.text ?? '';
    }
    answers.gemini = geminiText;

    const openrouter = new OpenAI({
      apiKey: API_KEY,
      baseURL: `${proxy.base}/openrouter/v1`,
      maxRetries: 0,
    });
    const routed = await openrouter.chat.completions.create({
      model: 'openai/gpt-5.4-mini',
      messages: [{ role: 'user', content: 'Route me' }],
    });
    answers.openrouter = routed.choices[0]?.message.content;

    const embedded = await openai.embeddings.create({
      model: 'text-embedding-3-small',
      input: 'checkout p99',
    });
    answers.embedding = embedded.data[0]?.embedding;

    // MCP tool calls, also reported as spans by client and server instrumentation.
    const forecast = await inSpan(
      protobuf.tracer,
      'tools/call forecast',
      SpanKind.CLIENT,
      {
        'mcp.method.name': 'tools/call',
        'gen_ai.operation.name': 'execute_tool',
        'gen_ai.tool.name': 'forecast',
      },
      async (clientSpan) => {
        const result = await weather.callTool({ name: 'forecast', arguments: { city: 'Seoul' } });
        // The server's span for the same request, a child of the client's.
        json.tracer
          .startSpan(
            'tools/call forecast',
            {
              kind: SpanKind.SERVER,
              attributes: { 'mcp.method.name': 'tools/call', 'gen_ai.tool.name': 'forecast' },
            },
            trace.setSpan(context.active(), clientSpan),
          )
          .end();
        return result;
      },
      agentSpan,
    );
    answers.forecast = forecast.content;
    const file = await inSpan(
      json.tracer,
      'tools/call read_file',
      SpanKind.CLIENT,
      {
        'mcp.method.name': 'tools/call',
        'gen_ai.tool.name': 'read_file',
        'server.address': 'e2e-files',
      },
      () => files.callTool({ name: 'read_file', arguments: { path: 'src/lib.rs' } }),
      agentSpan,
    );
    answers.readFile = file.content;

    // Calls only the spans saw: a local tool, an embedding and a completion made outside the proxy.
    await inSpan(
      json.tracer,
      'execute_tool lookup_runbook',
      SpanKind.INTERNAL,
      {
        'gen_ai.operation.name': 'execute_tool',
        'gen_ai.tool.name': 'lookup_runbook',
        'gen_ai.tool.call.id': 'call_7',
        'gen_ai.tool.call.arguments': '{"service":"checkout"}',
        'gen_ai.tool.call.result': '{"steps":3}',
      },
      async () => new Promise((resolve) => setTimeout(resolve, 5)),
      agentSpan,
    );
    await inSpan(
      protobuf.tracer,
      'embeddings text-embedding-3-large',
      SpanKind.CLIENT,
      {
        'gen_ai.operation.name': 'embeddings',
        'gen_ai.request.model': 'text-embedding-3-large',
        'gen_ai.usage.input_tokens': 12,
      },
      async () => new Promise((resolve) => setTimeout(resolve, 5)),
      agentSpan,
    );
    await inSpan(
      protobuf.tracer,
      'chat claude-sonnet-4-6',
      SpanKind.CLIENT,
      {
        'gen_ai.operation.name': 'chat',
        'gen_ai.provider.name': 'anthropic',
        'gen_ai.request.model': 'claude-sonnet-4-6',
        'gen_ai.usage.input_tokens': 1000,
        'gen_ai.usage.output_tokens': 100,
        'gen_ai.input.messages': JSON.stringify([
          { role: 'user', parts: [{ type: 'text', content: 'Plan' }] },
        ]),
      },
      async () => new Promise((resolve) => setTimeout(resolve, 5)),
      agentSpan,
    );
    agentSpan.end();

    // Shut down as an agent would: end the HTTP session, close the stdio server (the SDK closes its
    // stdin, then signals), flush the exporters, then stop the proxy.
    await weatherTransport.terminateSession();
    await weather.close();
    await files.close();
    await Promise.all([json.provider.shutdown(), protobuf.provider.shutdown()]);
    proxy.child.kill('SIGTERM');
    answers.proxyExit = await proxy.exited;
    bundle = await readArchive(archive);
    requestsWhileRecording = provider.requests.length;
    const [run] = bundle.runs;
    steps = run?.steps ?? [];
    calls = steps.slice(1);
  });

  afterAll(async () => {
    proxy?.child.kill('SIGKILL');
    await Promise.all([provider?.close(), mcpServer?.close()]);
    if (dir) rmSync(dir, { recursive: true, force: true });
  });

  it('passes every answer through to the SDKs, and stops cleanly', () => {
    expect(answers).toEqual({
      openaiStream: 'Hello world',
      openaiJson: 'Patched',
      anthropic: 'Ready',
      gemini: 'Gemini',
      openrouter: 'Patched',
      embedding: [0.25, -0.5, 1],
      forecast: [{ type: 'text', text: 'sunny in Seoul' }],
      readFile: [{ type: 'text', text: 'contents of src/lib.rs' }],
      proxyExit: 0,
    });
  });

  it('records every call once into one run, in start order', () => {
    expect(bundle.runs.map((r) => [r.runId, r.agentName])).toEqual([[RUN_ID, 'sdk-e2e-agent']]);
    expect(steps.map((s) => [s.kind, s.name, s.modelOrServer])).toEqual([
      ['subagent_spawn', 'triage', 'agent://triage'],
      ['mcp_request', 'initialize', 'mcp://weather'],
      ['mcp_request', 'initialize', 'mcp://e2e-files'],
      ['llm_completion', 'POST /v1/chat/completions', 'gpt-5.4-mini'],
      ['llm_completion', 'POST /v1/chat/completions', 'gpt-5.4-mini'],
      ['llm_completion', 'POST /v1/messages', 'claude-haiku-4-5'],
      [
        'llm_completion',
        'POST /v1/models/gemini-3-flash-preview:streamGenerateContent',
        'gemini-3-flash-preview',
      ],
      ['llm_completion', 'POST /v1/chat/completions', 'openai/gpt-5.4-mini'],
      ['embedding', 'POST /v1/embeddings', 'text-embedding-3-small'],
      ['mcp_tool_call', 'tools/call:forecast', 'mcp://weather'],
      ['mcp_tool_call', 'tools/call:read_file', 'mcp://e2e-files'],
      ['tool_call', 'lookup_runbook', 'tool://lookup_runbook'],
      ['embedding', 'embeddings text-embedding-3-large', 'text-embedding-3-large'],
      ['llm_completion', 'chat claude-sonnet-4-6', 'claude-sonnet-4-6'],
    ]);
    expect(steps.map((s) => s.stepIndex)).toEqual(steps.map((_, i) => i));
    const starts = steps.map((s) => s.startedAtMs);
    expect(starts).toEqual(starts.toSorted((a, b) => a - b));
    expect(proxy.log.join('\n')).toMatch(/\(3 spans already recorded by the proxy or a relay\)/);
  });

  it('answers the same SDK calls from the recording, in another order and without a provider', async () => {
    const replay = await startLumenTrace([
      'replay',
      join(dir, 'session.trace'),
      '--listen',
      '127.0.0.1:0',
    ]);
    const apiKey = 'not-a-key';
    // Another version of the client than the one recorded: its handshake is answered all the same.
    const weather = new Client({ name: 'sdk-e2e', version: '2.0.0' });
    await weather.connect(new StreamableHTTPClientTransport(new URL(`${replay.base}/weather`)));
    const forecast = await weather.callTool({ name: 'forecast', arguments: { city: 'Seoul' } });
    expect(forecast.content).toEqual(answers.forecast);
    await weather.close();

    const anthropic = new Anthropic({ apiKey, baseURL: `${replay.base}/anthropic` });
    const message = await anthropic.messages
      .stream({
        model: 'claude-haiku-4-5',
        max_tokens: 64,
        messages: [{ role: 'user', content: 'Ready?' }],
      })
      .finalMessage();
    expect(message.content[0]).toMatchObject({ type: 'text', text: answers.anthropic });

    const gemini = new GoogleGenAI({ apiKey, httpOptions: { baseUrl: `${replay.base}/gemini` } });
    let geminiText = '';
    for await (const chunk of await gemini.models.generateContentStream({
      model: 'gemini-3-flash-preview',
      contents: 'Summarize the incident',
    })) {
      geminiText += chunk.text ?? '';
    }
    expect(geminiText).toBe(answers.gemini);

    const openai = new OpenAI({ apiKey, baseURL: `${replay.base}/openai/v1` });
    const patched = await openai.chat.completions.create({
      model: 'gpt-5.4-mini',
      messages: [{ role: 'user', content: 'Patch it' }],
    });
    expect(patched.choices[0]?.message.content).toBe(answers.openaiJson);
    const stream = await openai.chat.completions.create({
      model: 'gpt-5.4-mini',
      messages: [{ role: 'user', content: 'Fix the bug' }],
      stream: true,
      stream_options: { include_usage: true },
    });
    let streamed = '';
    for await (const chunk of stream) streamed += chunk.choices[0]?.delta.content ?? '';
    expect(streamed).toBe(answers.openaiStream);
    const embedded = await openai.embeddings.create({
      model: 'text-embedding-3-small',
      input: 'checkout p99',
    });
    expect(embedded.data[0]?.embedding).toEqual(answers.embedding);

    // A changed prompt is refused, once, and the SDK's error says what changed.
    await expect(
      openai.chat.completions.create({
        model: 'openai/gpt-5.4-mini',
        messages: [{ role: 'user', content: 'Route me elsewhere' }],
      }),
    ).rejects.toThrow(/404.*departs from recorded step 7 at messages\[0\]\.content/);

    replay.child.kill('SIGTERM');
    expect(await replay.exited).toBe(1);
    expect(replay.log.at(-1)).toMatch(/7 calls replayed, 1 not recorded/);
    expect(provider.requests).toHaveLength(requestsWhileRecording);
  });

  it('tells which calls the agent made, also those the proxy and the relay recorded', () => {
    const underAgent = steps.filter((s) => s.parentStepIndex === 0);
    expect(underAgent.map((s) => s.name)).toEqual([
      'POST /v1/chat/completions',
      'tools/call:forecast',
      'tools/call:read_file',
      'lookup_runbook',
      'embeddings text-embedding-3-large',
      'chat claude-sonnet-4-6',
    ]);
    expect(underAgent[0]?.request).toMatchObject({ messages: [{ content: 'Patch it' }] });
    expect(new Set(steps.map((s) => s.outcome))).toEqual(new Set(['ok']));
  });

  it('keeps when each part of an answer arrived', () => {
    const arrivals = tokenArrivals(calls[2]?.response ?? null);
    expect(arrivals.map((a) => a.text).join('')).toBe('Hello world');
    expect(arrivals[0]?.ms).toBe(calls[2]?.ttftMs);
  });

  it('prices calls at list price, or as the provider reports', () => {
    const cost = (i: number) => [
      calls[i]?.inputTokens,
      calls[i]?.outputTokens,
      calls[i]?.costMicrodollars,
    ];
    // gpt-5.4-mini: 200 uncached at $0.75, 1,000 cached at $0.075, 40 out at $4.50 per million.
    expect(cost(2)).toEqual([1200, 40, 150 + 75 + 180]);
    expect(cost(3)).toEqual([300, 20, 225 + 90]);
    // claude-haiku-4-5: 500 uncached at $1, 2,000 cache reads at $0.10, 30 out at $5.
    expect(cost(4)).toEqual([2500, 30, 500 + 200 + 150]);
    // gemini-3-flash-preview: thoughts are billed as output.
    expect(cost(5)).toEqual([100, 15, 50 + 45]);
    // OpenRouter reports what it charged.
    expect(cost(6)).toEqual([50, 10, 123]);
    expect(cost(7)).toEqual([8, 0, 0]);
    expect(cost(12)).toEqual([1000, 100, 3000 + 1500]);
    expect(calls[2]?.ttftMs).not.toBeNull();
  });

  it('records MCP requests and span content the way a replay needs them', () => {
    expect(calls[8]?.request).toEqual({
      method: 'tools/call',
      params: { name: 'forecast', arguments: { city: 'Seoul' } },
    });
    expect(calls[8]?.response).toEqual({
      result: { content: [{ type: 'text', text: 'sunny in Seoul' }] },
    });
    expect(calls[9]?.response).toEqual({
      result: { content: [{ type: 'text', text: 'contents of src/lib.rs' }] },
    });
    expect(calls[10]?.request).toEqual({
      name: 'lookup_runbook',
      arguments: { service: 'checkout' },
    });
    expect(calls[10]?.response).toMatchObject({ result: { steps: 3 }, call_id: 'call_7' });
    expect(calls[12]?.request).toEqual({
      operation: 'chat',
      provider: 'anthropic',
      model: 'claude-sonnet-4-6',
      messages: [{ role: 'user', parts: [{ type: 'text', content: 'Plan' }] }],
    });
    expect(calls[12]?.response).toMatchObject({ otel: { service: 'sdk-e2e-agent' } });
  });

  it('passes credentials through without recording them', () => {
    expect(provider.requests).toHaveLength(6);
    for (const request of provider.requests) expect(request.credential).toContain(API_KEY);
    expect(provider.requests[3]?.url).toContain('alt=sse');
    const everything = JSON.stringify(bundle);
    expect(everything).not.toContain(API_KEY);
    expect(everything).not.toMatch(/mcp-session-id/i);
  });
});

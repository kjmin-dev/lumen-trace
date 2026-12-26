/** The live APIs, which speak WebSocket, used through the proxy with the real OpenAI and Google SDKs. */
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { GoogleGenAI, Modality } from '@google/genai';
import type { TraceStep } from '@lumen-trace/core';
import OpenAI from 'openai';
import { OpenAIRealtimeWebSocket } from 'openai/realtime/websocket';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { type LiveProvider, SOUND, startLiveProvider } from '../fixtures/live-provider.js';
import { readArchive, startLumenTrace } from '../fixtures/lumen-trace.js';

const API_KEY = 'live-key-not-to-be-recorded';

async function askOpenAi(base: string): Promise<string> {
  const client = new OpenAI({
    apiKey: API_KEY,
    baseURL: `${base.replace('http', 'ws')}/openai/v1`,
  });
  const session = new OpenAIRealtimeWebSocket({ model: 'gpt-realtime' }, client);
  return new Promise((resolve, reject) => {
    let transcript = '';
    session.on('error', reject);
    session.on('session.created', () => {
      session.send({ type: 'input_audio_buffer.append', audio: SOUND });
      session.send({ type: 'input_audio_buffer.append', audio: SOUND });
      session.send({ type: 'response.create' });
    });
    session.on('response.output_audio_transcript.delta', (event) => {
      transcript += event.delta;
    });
    session.on('response.done', () => {
      session.close();
      resolve(transcript);
    });
  });
}

async function askGemini(base: string): Promise<string> {
  const client = new GoogleGenAI({ apiKey: API_KEY, httpOptions: { baseUrl: `${base}/gemini` } });
  let text = '';
  const { promise: finished, resolve: done } = Promise.withResolvers<void>();
  const session = await client.live.connect({
    model: 'gemini-live-preview',
    config: { responseModalities: [Modality.TEXT] },
    callbacks: {
      onmessage: (message) => {
        for (const part of message.serverContent?.modelTurn?.parts ?? []) text += part.text ?? '';
        if (message.serverContent?.turnComplete) done();
      },
    },
  });
  session.sendClientContent({ turns: [{ role: 'user', parts: [{ text: 'Status?' }] }] });
  await finished;
  session.close();
  return text;
}

describe('live sessions through the proxy', () => {
  let dir: string;
  let provider: LiveProvider;
  let answers: readonly string[];
  let steps: readonly TraceStep[];
  let exitCode: number | null;

  beforeAll(async () => {
    dir = mkdtempSync(join(tmpdir(), 'lumen-trace-live-'));
    provider = await startLiveProvider();
    const archive = join(dir, 'live.trace');
    const args = ['proxy', '--archive', archive, '--listen', '127.0.0.1:0'];
    for (const route of ['openai', 'gemini']) args.push('--route', `${route}=${provider.url}`);
    const proxy = await startLumenTrace(args);
    answers = [await askOpenAi(proxy.base), await askGemini(proxy.base)];
    proxy.child.kill('SIGTERM');
    exitCode = await proxy.exited;
    steps = (await readArchive(archive)).runs[0]?.steps ?? [];
  });

  afterAll(async () => {
    await provider?.close();
    if (dir) rmSync(dir, { recursive: true, force: true });
  });

  it('relays both ways', () => {
    expect(exitCode).toBe(0);
    expect(answers).toEqual(['Rolling back', 'Looking']);
    expect(JSON.stringify(provider.opened.map((head) => [head.url, head.headers]))).toContain(
      API_KEY,
    );
  });

  it('records each answer as a step, without sound or keys', () => {
    expect(steps.map((s) => [s.kind, s.modelOrServer, s.outcome])).toEqual([
      ['llm_completion', 'gpt-realtime', 'ok'],
      ['llm_completion', 'gemini-live-preview', 'ok'],
    ]);
    expect(steps[0]?.name).toBe('WS /v1/realtime');
    expect(steps[1]?.name).toMatch(/^WS \/\/?ws\/.*BidiGenerateContent$/);
    expect(steps.map((s) => (s.response as { text: string }).text)).toEqual(answers);
    expect(steps.map((s) => [s.inputTokens, s.outputTokens])).toEqual([
      [40, 12],
      [5, 2],
    ]);
    expect(steps[0]?.request).toMatchObject({
      model: 'gpt-realtime',
      events: [
        { type: 'input_audio_buffer.append', audio: '[3000 bytes of media]', events: 2 },
        { type: 'response.create' },
      ],
    });
    const everything = JSON.stringify(steps);
    expect(everything).not.toContain(API_KEY);
    expect(everything).not.toContain(SOUND.slice(0, 100));
  });
});

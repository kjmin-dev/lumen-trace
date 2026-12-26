// @vitest-environment happy-dom
import type { TraceStep } from '@lumen-trace/core';
import { afterEach, describe, expect, it, vi } from 'vitest';
import {
  DaemonClient,
  type DaemonRoute,
  forgetDaemonLink,
  parseDaemonLink,
  suggestRoute,
  takeDaemonLink,
} from '../src/daemon.js';

const link = { url: 'http://127.0.0.1:8788', token: 'abc123' };

afterEach(() => {
  vi.unstubAllGlobals();
  forgetDaemonLink();
  window.location.hash = '';
});

const route = (name: string): DaemonRoute => ({ name, upstream: 'http://u', credential: null });
const step = (path: string, modelOrServer: string, response = {}) =>
  ({ kind: 'llm_completion', name: `POST ${path}`, modelOrServer, response }) as TraceStep;

describe('the daemon link', () => {
  it('is read from the fragment', () => {
    expect(parseDaemonLink('#daemon=http://127.0.0.1:8788&token=abc123')).toEqual(link);
    expect(parseDaemonLink('#daemon=http://127.0.0.1:8788/x?y#z&token=abc123')).toEqual(link);
    for (const other of [
      '',
      '#section',
      '#daemon=http://127.0.0.1:8788',
      '#daemon=127.0.0.1&token=a',
      '#daemon=javascript:alert(1)&token=a',
    ]) {
      expect(parseDaemonLink(other)).toBeNull();
    }
  });

  it('leaves the address bar and survives a reload of the tab', () => {
    expect(takeDaemonLink()).toBeNull();
    window.location.hash = '#daemon=http://127.0.0.1:8788&token=abc123';
    expect(takeDaemonLink()).toEqual(link);
    expect(window.location.href).not.toContain('abc123');
    expect(takeDaemonLink()).toEqual(link);
    forgetDaemonLink();
    expect(takeDaemonLink()).toBeNull();
  });
});

describe('suggestRoute', () => {
  const routes = ['openai', 'anthropic', 'openrouter', 'gemini', 'local'].map(route);
  it('is the recorded route when the daemon has it', () => {
    const local = step('/v1/chat/completions', 'm', { route: 'local' });
    expect(suggestRoute(local, routes)).toBe('local');
    expect(suggestRoute(local, [route('openai')])).toBe('openai');
  });

  it.each([
    ['/v1/chat/completions', 'gpt-5.4-mini', 'openai'],
    ['/v1/responses', 'gpt-5.4-mini', 'openai'],
    ['/v1/messages', 'claude-haiku-4-5', 'anthropic'],
    ['/v1/chat/completions', 'openai/gpt-5.4-mini', 'openrouter'],
    ['/v1beta/models/gemini-3-flash-preview:streamGenerateContent', 'gemini-3', 'gemini'],
  ])('follows the path and model otherwise: %s %s', (path, model, expected) => {
    expect(suggestRoute(step(path, model), routes)).toBe(expected);
  });

  it('falls back to a route the daemon has', () => {
    expect(suggestRoute(step('/v1/messages', 'm'), [route('local')])).toBe('local');
    expect(suggestRoute(step('/v1/messages', 'm'), [])).toBe('');
  });
});

describe('DaemonClient', () => {
  it('sends the token, and reports what went wrong', async () => {
    const answers = [
      () => Response.json({ archive: 'a.trace', routes: [] }),
      () =>
        Response.json(
          { error: { type: 'unauthorized', message: 'needs the token' } },
          { status: 401 },
        ),
      () => new Response('<html>', { status: 200 }),
      () => {
        throw new TypeError('fetch failed');
      },
    ];
    const fetched = vi.fn<typeof fetch>(async () => (answers.shift() ?? answers[0])!());
    vi.stubGlobal('fetch', fetched);
    const client = new DaemonClient(link);
    expect(await client.status()).toEqual({ archive: 'a.trace', routes: [] });
    expect(fetched.mock.calls[0]?.[0]).toBe('http://127.0.0.1:8788/api/status');
    expect(fetched.mock.calls[0]?.[1]?.headers).toEqual({ authorization: 'Bearer abc123' });
    await expect(client.status()).rejects.toThrow('needs the token');
    await expect(client.status()).rejects.toThrow('does not answer like');
    await expect(client.status()).rejects.toThrow('Is `lumen-trace serve` running?');
  });
});

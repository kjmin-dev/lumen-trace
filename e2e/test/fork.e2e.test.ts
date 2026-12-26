// @vitest-environment happy-dom
// @vitest-environment-options { "url": "http://localhost:5173/" }
/**
 * Milestone 4 acceptance: a session recorded by `lumen-trace proxy` is opened in the console through
 * `lumen-trace serve`; step 1's system prompt is edited there, step 0 replays from the cassette, step 1 runs
 * live, and the console compares the two answers' cost and tool arguments.
 *
 * The console is the real one, rendered in happy-dom, whose `fetch` enforces CORS as a browser does.
 */
import { mkdtempSync, rmSync } from 'node:fs';
import { request as httpRequest } from 'node:http';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { afterAll, beforeAll, describe, expect, it, vi } from 'vitest';
import { click, eventually, fill, text } from '../../apps/console/test/dom.ts';
import { type LumenTraceProcess, readArchive, startLumenTrace } from '../fixtures/lumen-trace.ts';
import { type FakeProvider, startFakeProvider } from '../fixtures/provider.ts';

// The chart draws on a canvas, which happy-dom does not have.
vi.mock('../../apps/console/src/LatencyChart.tsx', () => ({ default: () => null }));

const RUN_ID = 'run-fork-e2e';
const AGENT_KEY = 'sk-agent-never-recorded-1c22';
const DAEMON_KEY = 'sk-daemon-never-recorded-77d0';
const TOOLS = [
  {
    type: 'function',
    function: {
      name: 'query_deploys',
      parameters: { type: 'object', properties: { days: { type: 'integer' } } },
    },
  },
];
const conversation = (system: string) => ({
  model: 'gpt-5.4-mini',
  stream: true,
  stream_options: { include_usage: true },
  tools: TOOLS,
  messages: [
    { role: 'system', content: system },
    { role: 'user', content: 'Why is checkout slow?' },
  ],
});

/** The agent's side of a call; the page's own `fetch` would refuse the proxy, which sends no CORS headers. */
function post(url: string, body: unknown): Promise<string> {
  return new Promise((resolve, reject) => {
    const req = httpRequest(
      url,
      {
        method: 'POST',
        headers: { 'content-type': 'application/json', authorization: `Bearer ${AGENT_KEY}` },
      },
      (res) => {
        let answer = '';
        res.setEncoding('utf8');
        res.on('data', (chunk: string) => {
          answer += chunk;
        });
        res.on('end', () => resolve(answer));
        res.on('error', reject);
      },
    );
    req.on('error', reject);
    req.end(JSON.stringify(body));
  });
}

describe('editing a recorded step in the console', () => {
  let dir: string;
  let archive: string;
  let provider: FakeProvider;
  let daemon: LumenTraceProcess | undefined;

  beforeAll(async () => {
    dir = mkdtempSync(join(tmpdir(), 'lumen-trace-fork-e2e-'));
    archive = join(dir, 'session.trace');
    provider = await startFakeProvider();
    const route = `openai=${provider.url}`;
    const proxy = await startLumenTrace(
      ['proxy', '--archive', archive, '--run-id', RUN_ID, '--listen', '127.0.0.1:0'].concat([
        '--route',
        route,
      ]),
    );
    await post(`${proxy.base}/openai/v1/chat/completions`, {
      model: 'gpt-5.4-mini',
      messages: [{ role: 'user', content: 'Triage the alert' }],
    });
    await post(`${proxy.base}/openai/v1/chat/completions`, conversation('Be terse.'));
    proxy.child.kill('SIGTERM');
    if ((await proxy.exited) !== 0) throw new Error(proxy.log.join('\n'));
    daemon = await startLumenTrace(
      ['serve', archive, '--listen', '127.0.0.1:0', '--route', route],
      {
        ...process.env,
        OPENAI_API_KEY: DAEMON_KEY,
      },
    );
  });

  afterAll(async () => {
    daemon?.child.kill('SIGKILL');
    await provider?.close();
    if (dir) rmSync(dir, { recursive: true, force: true });
  });

  it('replays the steps before it, runs it live, and compares cost and tool arguments', async () => {
    const link = await eventually(() => {
      const line = daemon?.log.find((l) => l.includes('#daemon='));
      if (!line) throw new Error('no link yet');
      return new URL(line.trim());
    });
    expect(link.origin).toBe('http://localhost:5173');
    window.location.hash = link.hash;
    document.body.innerHTML = '<div id="root"></div>';
    const consoleEntry = join(import.meta.dirname, '../../apps/console/src/main.tsx');
    await import(/* @vite-ignore */ consoleEntry);

    await eventually(() => expect(text()).toContain(`session.trace at ${daemon?.base}`));
    expect(provider.requests).toHaveLength(2);
    const row = [...document.querySelectorAll('button')].find((b) =>
      b.textContent?.startsWith('#1'),
    );
    row?.click();
    await click('Edit and fork');
    await eventually(() => fill('messages[0].content', 'Be thorough.'));
    await eventually(() => expect(text()).toContain('1 edit'));
    await click('Run fork live');

    const comparison = await eventually(() => {
      const section = document.querySelector('[aria-label="Fork comparison"]');
      if (!section) throw new Error(text());
      return section;
    });
    // Only step 1 went to the provider, with the edit and the daemon's own key.
    expect(provider.requests).toHaveLength(3);
    expect(provider.requests[2]?.body).toEqual(conversation('Be thorough.'));
    expect(provider.requests[2]?.credential).toContain(DAEMON_KEY);

    const rows = [...comparison.querySelectorAll('tbody tr')].map((r) =>
      [...r.children].map((cell) => cell.textContent),
    );
    // List price: 1,200 or 1,300 input tokens at $0.75 and 40 output tokens at $4.50 per million.
    expect(rows.slice(0, 3)).toEqual([
      ['Cost', '$0.001080', '$0.001155', '+$0.000075 (+7%)'],
      ['Input tokens', '1,200', '1,300', '+100 (+8%)'],
      ['Output tokens', '40', '40', 'same'],
    ]);
    const tool = comparison.querySelector('[data-testid="tool-call"]');
    expect(tool?.textContent).toContain('query_deploys · arguments changed');
    expect(tool?.querySelector('del')?.textContent).toBe('1');
    expect(tool?.querySelector('ins')?.textContent).toBe('7');
    expect(text().match(/CASSETTE HIT/g)).toHaveLength(1);
  });

  it('keeps the fork in the archive, without a credential', async () => {
    daemon?.child.kill('SIGTERM');
    expect(await daemon?.exited).toBe(0);
    const { runs } = await readArchive(archive);
    const [parent, fork] = runs;
    expect(runs).toHaveLength(2);
    expect(fork).toMatchObject({ parentRunId: RUN_ID, forkStepIndex: 1 });
    expect(fork?.steps.map((s) => s.replayedFromCassette)).toEqual([true, false]);
    expect(fork?.steps[0]?.response).toEqual(parent?.steps[0]?.response);
    expect(fork?.steps[1]?.request).toEqual(conversation('Be thorough.'));
    const everything = JSON.stringify(runs);
    const token = daemon?.log.join('\n').match(/token=(\w+)/)?.[1];
    expect(token).toHaveLength(64);
    for (const secret of [AGENT_KEY, DAEMON_KEY, token ?? '']) {
      expect(everything).not.toContain(secret);
    }
    expect(daemon?.log.join('\n')).not.toContain(DAEMON_KEY);
  });
});

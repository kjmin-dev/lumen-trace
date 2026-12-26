// @vitest-environment happy-dom
/** The fork editor and comparison in the rendered console, against a daemon played by `fetch`. */
import type { JsonValue, RunOutline, TraceRun, TraceStep } from '@lumen-trace/core';
import { StrictMode } from 'react';
import { createRoot, type Root } from 'react-dom/client';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { App } from '../src/App.js';
import type { ForkRequest } from '../src/daemon.js';
import { alertText, button, click, control, eventually, fill, text } from './dom.js';

// The chart draws on a canvas, which happy-dom does not have.
vi.mock('../src/LatencyChart.js', () => ({ default: () => null }));

const CHAT = 'POST /v1/chat/completions';

function answer(content: string, days: number): JsonValue {
  return {
    status: 200,
    route: 'openai',
    body: {
      choices: [
        {
          message: {
            content,
            tool_calls: [{ function: { name: 'query_deploys', arguments: `{"days":${days}}` } }],
          },
        },
      ],
    },
  };
}

function step(stepIndex: number, over: Partial<TraceStep>): TraceStep {
  return {
    stepIndex,
    kind: 'llm_completion',
    name: CHAT,
    modelOrServer: 'gpt-5.4-mini',
    cassetteKey: `key-${stepIndex}`,
    startedAtMs: 1_000 + stepIndex,
    durationMs: 800,
    ttftMs: null,
    inputTokens: 1_000,
    outputTokens: 50,
    costMicrodollars: 2_000,
    replayedFromCassette: false,
    request: { model: 'gpt-5.4-mini', messages: [{ role: 'user', content: 'hi' }] },
    response: answer('Rolling back.', 1),
    ...over,
  };
}

const RUN: TraceRun = {
  runId: 'run-1',
  agentName: 'triage-agent',
  createdAtMs: 1_000,
  parentRunId: null,
  forkStepIndex: null,
  steps: [
    step(0, {}),
    step(1, { kind: 'mcp_tool_call', name: 'tools/call:query', modelOrServer: 'mcp://ledger' }),
    step(2, {
      request: {
        model: 'gpt-5.4-mini',
        messages: [
          { role: 'system', content: 'Be terse.' },
          { role: 'user', content: 'Why is checkout slow?' },
        ],
        tools: [{ type: 'function', function: { name: 'query_deploys' } }],
      },
    }),
  ],
};

/** The run the daemon records for `request`. */
function forkOf(request: ForkRequest): TraceRun {
  const copies = RUN.steps
    .slice(0, request.forkStepIndex)
    .map(({ stepIndex, ...recorded }) =>
      step(stepIndex, Object.assign(recorded, { costMicrodollars: 0, replayedFromCassette: true })),
    );
  return {
    ...RUN,
    runId: 'fork-1',
    parentRunId: request.parentRunId,
    forkStepIndex: request.forkStepIndex,
    steps: [
      ...copies,
      step(request.forkStepIndex, {
        request: request.request,
        response: answer('Checking deploys first.', 7),
        costMicrodollars: 3_000,
        inputTokens: 1_200,
      }),
    ],
  };
}

/** Payloads the daemon serves, by digest, and the digests asked for. */
let payloads: Map<string, JsonValue>;
let fetched: string[];

/** Puts a payload where the console can fetch it and returns its digest. */
function store(payload: JsonValue): string {
  const known = [...payloads].find(([, value]) => value === payload)?.[0];
  const digest = known ?? `digest-${payloads.size}`;
  payloads.set(digest, payload);
  return digest;
}

/** `run` as the daemon lists it. */
function outline(run: TraceRun): RunOutline {
  return {
    ...run,
    steps: run.steps.map(({ request, response, ...summary }) => ({
      ...summary,
      requestHash: store(request),
      responseHash: store(response),
    })),
  };
}

let root: Root;
let forks: ForkRequest[];
/** How the daemon answers a fork; each test may replace it. */
let answerFork: (request: ForkRequest, signal: AbortSignal | null) => Promise<Response>;

function daemonFetch(openaiKey: boolean): typeof fetch {
  return async (input, init) => {
    const path = new URL(String(input)).pathname;
    if (path === '/api/status') {
      const credential = { variable: 'OPENAI_API_KEY', available: openaiKey, required: true };
      return Response.json({
        archive: 'session.trace',
        routes: [
          { name: 'openai', upstream: 'https://api.openai.com', credential },
          { name: 'local', upstream: 'http://127.0.0.1:1', credential: null },
        ],
      });
    }
    if (path === '/api/runs') {
      return Response.json({ format: 'lumen-trace.runs', runs: [outline(RUN)] });
    }
    if (path.startsWith('/api/payloads/')) {
      const digest = path.slice('/api/payloads/'.length);
      fetched.push(digest);
      const payload = payloads.get(digest);
      return payload === undefined
        ? Response.json({ error: { message: `no payload ${digest}` } }, { status: 404 })
        : Response.json(payload);
    }
    const request = JSON.parse(String(init?.body)) as ForkRequest;
    forks.push(request);
    return answerFork(request, init?.signal ?? null);
  };
}

function open(): void {
  document.body.innerHTML = '<div id="root"></div>';
  root = createRoot(document.getElementById('root') as HTMLElement);
  root.render(
    <StrictMode>
      <App />
    </StrictMode>,
  );
}

/** Opens the console from a daemon's link and the editor on step 2. */
async function openEditor(openaiKey = true): Promise<void> {
  vi.stubGlobal('fetch', daemonFetch(openaiKey));
  window.location.hash = '#daemon=http://127.0.0.1:8788&token=t';
  open();
  await eventually(() => expect(text()).toContain('session.trace at http://127.0.0.1:8788'));
  await selectStep(2);
  await click('Edit and fork');
  await eventually(() => control('messages[0].content'));
}

async function selectStep(index: number): Promise<void> {
  const row = await eventually(() => {
    const found = [...document.querySelectorAll('button')].find((b) =>
      b.textContent?.startsWith(`#${index}`),
    );
    if (!found) throw new Error(`no step ${index}`);
    return found;
  });
  row.click();
  await eventually(() => expect(row.className).toContain('bg-emerald-950/30'));
}

beforeEach(() => {
  forks = [];
  payloads = new Map();
  fetched = [];
  answerFork = async (request) => Response.json({ run: outline(forkOf(request)) }, { status: 201 });
});

afterEach(() => {
  root.unmount();
  vi.unstubAllGlobals();
  sessionStorage.clear();
  window.location.hash = '';
});

describe('forking a step live', () => {
  it('runs the edited prompt and compares cost and tool arguments', async () => {
    await openEditor();
    expect(text()).toContain('steps 0–1 replay from cassette, step 2 runs live');
    expect(text()).toContain('POST https://api.openai.com/v1/chat/completions');
    expect(text()).toContain('no edits');
    fill('messages[0].content', 'Be thorough.');
    await eventually(() => expect(text()).toContain('1 edit'));
    await click('Run fork live');

    const comparison = await eventually(() => {
      const section = document.querySelector('[aria-label="Fork comparison"]');
      if (!section) throw new Error('no comparison');
      return section;
    });
    expect(forks).toEqual([
      {
        parentRunId: 'run-1',
        forkStepIndex: 2,
        cassetteKey: 'key-2',
        route: 'openai',
        request: {
          ...(RUN.steps[2]?.request as object),
          messages: [
            { role: 'system', content: 'Be thorough.' },
            { role: 'user', content: 'Why is checkout slow?' },
          ],
        },
      },
    ]);
    const rows = [...comparison.querySelectorAll('tbody tr')].map((row) =>
      [...row.children].map((cell) => cell.textContent),
    );
    expect(rows).toEqual([
      ['Cost', '$0.002000', '$0.003000', '+$0.001000 (+50%)'],
      ['Input tokens', '1,000', '1,200', '+200 (+20%)'],
      ['Output tokens', '50', '50', 'same'],
      ['Latency', '800 ms', '800 ms', 'same'],
      ['First token', '–', '–', '–'],
    ]);
    const marked = (tag: string) =>
      [...comparison.querySelectorAll(tag)].map((mark) => mark.textContent);
    expect(marked('del')).toEqual(['terse', '1', 'Rolling', 'back']);
    expect(marked('ins')).toEqual(['thorough', '7', 'Checking', 'deploys first']);
    expect(comparison.querySelector('[data-testid="tool-call"]')?.textContent).toContain(
      'query_deploys · arguments changed',
    );
    // The fork is now the open run, its prefix replayed and the editor closed.
    expect(text()).toContain('(fork-1)');
    expect(text().match(/CASSETTE HIT/g)).toHaveLength(2);
    expect(text()).not.toContain('Run fork live');
  });

  it('edits tools and the whole request as JSON, and runs only what parses', async () => {
    await openEditor();
    await click('Tools');
    await eventually(() => control('Tool definitions (JSON)'));
    fill('Tool definitions (JSON)', '[{');
    await eventually(() => expect(alertText()).toContain('JSON'));
    expect(button('Run fork live').disabled).toBe(true);
    expect(button('Full request').disabled).toBe(true);
    fill('Tool definitions (JSON)', '{}');
    await eventually(() => expect(alertText()).toBe('Tools must be a JSON array.'));
    fill('Tool definitions (JSON)', '[]');
    await eventually(() => expect(alertText()).toBeNull());

    await click('Full request');
    const field = await eventually(() => control('Request (JSON)'));
    const request = JSON.parse(field.value) as { [key: string]: JsonValue };
    expect(request).not.toHaveProperty('tools');
    fill('Request (JSON)', JSON.stringify({ ...request, model: 'gpt-5.4' }));
    fill('Route', 'local');
    await eventually(() => expect(text()).toContain('2 edits'));
    await click('Run fork live');
    await eventually(() => expect(forks).toHaveLength(1));
    expect(forks[0]?.route).toBe('local');
    expect(forks[0]?.request).toEqual({ ...request, model: 'gpt-5.4' });
  });

  it('shows why a fork failed and keeps the edit', async () => {
    answerFork = async () =>
      Response.json(
        { error: { type: 'upstream_unreachable', message: 'no route to host' } },
        { status: 502 },
      );
    await openEditor();
    fill('messages[0].content', 'Be thorough.');
    await click('Run fork live');
    await eventually(() => expect(alertText()).toBe('no route to host'));
    expect(control('messages[0].content').value).toBe('Be thorough.');
    expect(button('Run fork live').disabled).toBe(false);
  });

  it('cancels a running fork', async () => {
    let signal: AbortSignal | null = null;
    answerFork = (_request, given) =>
      new Promise((_resolve, reject) => {
        signal = given;
        given?.addEventListener('abort', () => reject(given.reason as Error));
      });
    await openEditor();
    await click('Run fork live');
    await click('Cancel');
    await eventually(() => expect(button('Run fork live').disabled).toBe(false));
    expect((signal as AbortSignal | null)?.aborted).toBe(true);
    expect(alertText()).toBeNull();
    expect(text()).toContain('(run-1)');
  });

  it('asks for the missing API key by its variable', async () => {
    await openEditor(false);
    expect(alertText()).toContain('Set OPENAI_API_KEY');
    expect(button('Run fork live').disabled).toBe(true);
    fill('Route', 'local');
    await eventually(() => expect(button('Run fork live').disabled).toBe(false));
  });

  it('offers no fork for tool steps, or without a daemon', async () => {
    await openEditor();
    await click('Close');
    await selectStep(1);
    expect(text()).not.toContain('Edit and fork');
    root.unmount();
    sessionStorage.clear();
    open();
    await eventually(() => expect(text()).toContain('incident-triage-agent'));
    expect(text()).not.toContain('Edit and fork');
  });

  it('fetches only the payloads it shows, and keeps them', async () => {
    vi.stubGlobal('fetch', daemonFetch(true));
    window.location.hash = '#daemon=http://127.0.0.1:8788&token=t';
    open();
    await eventually(() => expect(text()).toContain('"content": "hi"'));
    const [first] = outline(RUN).steps;
    // StrictMode opens the archive twice, so each may be asked for twice.
    expect(new Set(fetched)).toEqual(new Set([first?.requestHash, first?.responseHash]));
    await selectStep(2);
    await eventually(() => expect(text()).toContain('Why is checkout slow?'));
    const before = fetched.length;
    await selectStep(0);
    await eventually(() => expect(text()).toContain('"content": "hi"'));
    expect(fetched.length).toBe(before);
  });

  it("shows agents' calls under them, how calls ended and when answers arrived", async () => {
    const [first, , last] = RUN.steps;
    if (!first || !last) throw new Error('fixture has no steps');
    const streamed = {
      status: 200,
      events: [
        { ms: 5, data: { choices: [{ delta: { content: 'Look' } }] } },
        { ms: 90, data: { choices: [{ delta: { content: 'ing' } }] } },
        { ms: 95, data: '[DONE]' },
      ],
    };
    const agents: TraceRun = {
      ...RUN,
      steps: [
        { ...first, kind: 'subagent_spawn', name: 'triage', modelOrServer: 'agent://triage' },
        { ...last, stepIndex: 1, parentStepIndex: 0, outcome: 'error', response: streamed },
      ],
    };
    const serve = daemonFetch(true);
    vi.stubGlobal('fetch', async (input: string, init?: RequestInit) =>
      String(input).endsWith('/api/runs')
        ? Response.json({ format: 'lumen-trace.runs', runs: [outline(agents)] })
        : serve(input, init),
    );
    window.location.hash = '#daemon=http://127.0.0.1:8788&token=t';
    open();
    await eventually(() => expect(text()).toContain('triage'));
    await selectStep(1);
    await eventually(() => expect(text()).toContain('2 events in 90 ms · longest gap 85 ms'));
    const rows = [...document.querySelectorAll<HTMLElement>('button')].filter((row) =>
      row.style.paddingInlineStart.endsWith('rem'),
    );
    expect(rows.map((row) => row.style.paddingInlineStart)).toEqual(['0.75rem', '2rem']);
    expect(rows[1]?.textContent).toContain('error');
  });

  it('says why a payload cannot be shown', async () => {
    vi.stubGlobal('fetch', daemonFetch(true));
    window.location.hash = '#daemon=http://127.0.0.1:8788&token=t';
    open();
    await eventually(() => expect(text()).toContain('"content": "hi"'));
    payloads.clear();
    await selectStep(2);
    await eventually(() => expect(alertText()).toContain('no payload'));
  });

  it('says so when the daemon has gone', async () => {
    vi.stubGlobal('fetch', async () => {
      throw new TypeError('fetch failed');
    });
    window.location.hash = '#daemon=http://127.0.0.1:8788&token=t';
    open();
    await eventually(() => expect(alertText()).toContain('No daemon answers'));
    expect(text()).toContain('incident-triage-agent');
  });
});

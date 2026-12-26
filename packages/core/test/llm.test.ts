import { describe, expect, it } from 'vitest';
import {
  formatPath,
  type JsonValue,
  liveCallPath,
  parseTraceRun,
  readModelAnswer,
  replaceAt,
  systemPromptSlots,
} from '../src/index.js';

const events = (...data: JsonValue[]) => ({
  status: 200,
  route: 'x',
  text: 'streamed text',
  events: data.map((d) => ({ data: d })),
});

const chat = (index: number, fn: JsonValue) => ({
  choices: [{ delta: { tool_calls: [{ index, function: fn }] } }],
});

const step = (kind: string, name: string) => {
  const [parsed] = parseTraceRun({
    runId: 'r',
    agentName: 'a',
    createdAtMs: 0,
    parentRunId: null,
    forkStepIndex: null,
    steps: [
      {
        stepIndex: 0,
        kind,
        name,
        modelOrServer: 'm',
        cassetteKey: 'k',
        startedAtMs: 0,
        durationMs: 0,
        ttftMs: null,
        inputTokens: 0,
        outputTokens: 0,
        costMicrodollars: 0,
        replayedFromCassette: false,
        request: {},
        response: {},
      },
    ],
  }).steps;
  if (!parsed) throw new Error('no step');
  return parsed;
};

describe('systemPromptSlots', () => {
  it.each<[string, JsonValue, [string, string][]]>([
    [
      'OpenAI chat',
      {
        messages: [
          { role: 'system', content: 'Be brief.' },
          { role: 'user', content: 'hi' },
          { role: 'developer', content: [{ type: 'text', text: 'Use tools.' }] },
        ],
      },
      [
        ['messages[0].content', 'Be brief.'],
        ['messages[2].content[0].text', 'Use tools.'],
      ],
    ],
    [
      'OpenAI Responses',
      { instructions: 'Be brief.', input: [{ role: 'developer', content: 'Use tools.' }] },
      [
        ['instructions', 'Be brief.'],
        ['input[0].content', 'Use tools.'],
      ],
    ],
    ['Anthropic string', { system: 'Be brief.', messages: [] }, [['system', 'Be brief.']]],
    [
      'Anthropic blocks',
      { system: [{ type: 'text', text: 'A', cache_control: { type: 'ephemeral' } }] },
      [['system[0].text', 'A']],
    ],
    [
      'Gemini',
      { systemInstruction: { parts: [{ text: 'A' }, { text: 'B' }] }, contents: [] },
      [
        ['systemInstruction.parts[0].text', 'A'],
        ['systemInstruction.parts[1].text', 'B'],
      ],
    ],
    ['no system prompt', { messages: [{ role: 'user', content: 'hi' }], input: 'text' }, []],
    ['not a request', 'text', []],
  ])('finds the prompt in %s requests', (_name, request, expected) => {
    const slots = systemPromptSlots(request);
    expect(slots.map((slot) => [formatPath(slot.path), slot.text])).toEqual(expected);
    for (const slot of slots) {
      const edited = replaceAt(request, slot.path, 'edited');
      expect(systemPromptSlots(edited).filter((s) => s.text === 'edited')).toHaveLength(1);
    }
  });

  it('edits a copy, and refuses a path that is not there', () => {
    const request = { messages: [{ role: 'system', content: 'A' }, { role: 'user' }], n: 1 };
    const edited = replaceAt(request, ['messages', 0, 'content'], 'B') as typeof request;
    expect(edited).toEqual({
      messages: [{ role: 'system', content: 'B' }, { role: 'user' }],
      n: 1,
    });
    expect(request.messages[0]?.content).toBe('A');
    expect(edited.messages[1]).toBe(request.messages[1]);
    expect(() => replaceAt(request, ['messages', 7], null)).toThrow('no value at [7]');
    expect(formatPath(['a b', 0])).toBe('["a b"][0]');
  });
});

describe('readModelAnswer', () => {
  const call = { name: 'search', arguments: { q: 'p99', limit: 5 } };

  it.each<[string, JsonValue]>([
    [
      'OpenAI chat',
      {
        choices: [
          {
            message: {
              content: 'text',
              tool_calls: [
                { function: { name: 'search', arguments: '{"q":"p99","limit":5}' }, id: 'c1' },
              ],
            },
          },
        ],
      },
    ],
    [
      'OpenAI Responses',
      {
        output: [
          { type: 'reasoning', summary: [] },
          { type: 'message', content: [{ type: 'output_text', text: 'text' }] },
          { type: 'function_call', name: 'search', arguments: '{"q":"p99","limit":5}' },
        ],
      },
    ],
    [
      'Anthropic',
      {
        content: [
          { type: 'text', text: 'text' },
          { type: 'tool_use', id: 't1', name: 'search', input: { q: 'p99', limit: 5 } },
        ],
      },
    ],
    [
      'Gemini',
      {
        candidates: [
          {
            content: {
              parts: [
                { text: 'hidden', thought: true },
                { text: 'text' },
                { functionCall: { name: 'search', args: { q: 'p99', limit: 5 } } },
              ],
            },
          },
        ],
      },
    ],
  ])('reads text and tool calls from an %s body', (_name, body) => {
    expect(readModelAnswer({ status: 200, body })).toEqual({
      text: 'text',
      toolCalls: [call],
      error: null,
    });
  });

  it.each<[string, JsonValue]>([
    [
      'OpenAI chat',
      events(
        chat(0, { name: 'search', arguments: '' }),
        chat(1, { name: 'open', arguments: '' }),
        chat(0, { arguments: '{"q":"p99",' }),
        chat(0, { arguments: '"limit":5}' }),
        '[DONE]',
      ),
    ],
    [
      'Anthropic',
      events(
        { type: 'content_block_start', index: 0, content_block: { type: 'text', text: '' } },
        {
          type: 'content_block_start',
          index: 1,
          content_block: { type: 'tool_use', name: 'search', input: {} },
        },
        {
          type: 'content_block_delta',
          index: 1,
          delta: { type: 'input_json_delta', partial_json: '{"q":"p99"' },
        },
        {
          type: 'content_block_delta',
          index: 1,
          delta: { type: 'input_json_delta', partial_json: ',"limit":5}' },
        },
        {
          type: 'content_block_start',
          index: 2,
          content_block: { type: 'tool_use', name: 'open', input: {} },
        },
      ),
    ],
    [
      'OpenAI Responses',
      events(
        { type: 'response.function_call_arguments.delta', delta: '{"q"' },
        {
          type: 'response.output_item.done',
          item: { type: 'function_call', name: 'search', arguments: '{"q":"p99","limit":5}' },
        },
        {
          type: 'response.output_item.done',
          item: { type: 'function_call', name: 'open', arguments: '' },
        },
      ),
    ],
    [
      'Gemini',
      events(
        {
          candidates: [
            { content: { parts: [{ functionCall: { name: 'search', args: call.arguments } }] } },
          ],
        },
        { candidates: [{ content: { parts: [{ functionCall: { name: 'open' } }] } }] },
      ),
    ],
  ])('assembles tool calls from an %s stream', (_name, response) => {
    expect(readModelAnswer(response)).toEqual({
      text: 'streamed text',
      toolCalls: [call, { name: 'open', arguments: {} }],
      error: null,
    });
  });

  it('keeps arguments that are not valid JSON as text', () => {
    const response = events(chat(0, { name: 'search', arguments: '{"q":' }));
    expect(readModelAnswer(response).toolCalls).toEqual([{ name: 'search', arguments: '{"q":' }]);
  });

  it.each<[string, JsonValue, string]>([
    ['body', { status: 400, body: { error: { message: 'bad schema' } } }, 'bad schema'],
    ['text', { status: 503, body_text: 'busy' }, 'busy'],
    ['status only', { status: 500, body: {} }, 'HTTP 500'],
    [
      'given up',
      { client_disconnected: true, route: 'openai' },
      'the client disconnected before the provider answered',
    ],
    ['broken stream', { status: 200, text: 'a', events: [], upstream_error: 'reset' }, 'reset'],
    [
      'error event',
      events({ type: 'error', error: { type: 'overloaded_error', message: 'Overloaded' } }),
      'Overloaded',
    ],
  ])('reports a failed call: %s', (_name, response, error) => {
    expect(readModelAnswer(response).error).toBe(error);
  });
});

describe('liveCallPath', () => {
  it('is the path of a model call the proxy recorded, and null for anything else', () => {
    expect(liveCallPath(step('llm_completion', 'POST /v1/messages'))).toBe('/v1/messages');
    expect(liveCallPath(step('embedding', 'POST /v1/embeddings'))).toBe('/v1/embeddings');
    expect(liveCallPath(step('llm_completion', 'chat gpt-5.4'))).toBeNull();
    expect(liveCallPath(step('mcp_tool_call', 'tools/call:read'))).toBeNull();
    expect(liveCallPath(step('mcp_tool_call', 'POST /v1/messages'))).toBeNull();
  });
});

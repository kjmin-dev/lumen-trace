import type { JsonValue, StepSummary } from './types.js';

export type JsonPath = readonly (string | number)[];
type JsonObject = { readonly [key: string]: JsonValue };

/** One piece of a request's system prompt, and where it is. */
export interface PromptSlot {
  readonly path: JsonPath;
  readonly text: string;
}

export interface ToolCall {
  readonly name: string;
  /** Parsed arguments, or the raw text when the model did not write valid JSON. */
  readonly arguments: JsonValue;
}

/** What a model answered, whichever provider's format and whether or not it was streamed. */
export interface ModelAnswer {
  readonly text: string;
  readonly toolCalls: readonly ToolCall[];
  /** The provider's error message, or how the call failed; `null` when it succeeded. */
  readonly error: string | null;
}

function isObject(value: JsonValue | undefined): value is JsonObject {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function field(value: JsonValue | undefined, key: string): JsonValue | undefined {
  return isObject(value) && Object.hasOwn(value, key) ? value[key] : undefined;
}

function list(value: JsonValue | undefined): readonly JsonValue[] {
  return Array.isArray(value) ? value : [];
}

function str(value: JsonValue | undefined): string {
  return typeof value === 'string' ? value : '';
}

/** `value` with what is at `path` replaced; everything outside the path is shared, not copied. */
export function replaceAt(value: JsonValue, path: JsonPath, replacement: JsonValue): JsonValue {
  const [key, ...rest] = path;
  if (key === undefined) return replacement;
  if (Array.isArray(value) && typeof key === 'number' && key < value.length) {
    return value.map((item: JsonValue, i) =>
      i === key ? replaceAt(item, rest, replacement) : item,
    );
  }
  if (isObject(value) && typeof key === 'string') {
    return { ...value, [key]: replaceAt(value[key] ?? null, rest, replacement) };
  }
  throw new Error(`no value at ${formatPath(path)}`);
}

/** `['messages', 0, 'content']` as `messages[0].content`. */
export function formatPath(path: JsonPath): string {
  return path
    .map((key, i) => {
      if (typeof key === 'number') return `[${key}]`;
      if (!/^[A-Za-z_$][\w$]*$/.test(key)) return `[${JSON.stringify(key)}]`;
      return i === 0 ? key : `.${key}`;
    })
    .join('');
}

/** Text given either as a string or as a list of `{ text }` blocks. */
function textSlots(value: JsonValue | undefined, path: JsonPath): PromptSlot[] {
  if (typeof value === 'string') return [{ path, text: value }];
  return list(value).flatMap((block, i) => {
    const text = field(block, 'text');
    return typeof text === 'string' ? [{ path: [...path, i, 'text'], text }] : [];
  });
}

/**
 * The system prompt of an LLM request, wherever its API puts it: Anthropic's `system`, OpenAI Responses'
 * `instructions`, Gemini's `systemInstruction`, and `system` or `developer` messages. Write an edit back
 * with `replaceAt(request, slot.path, text)`.
 */
export function systemPromptSlots(request: JsonValue): readonly PromptSlot[] {
  const slots = [
    ...textSlots(field(request, 'system'), ['system']),
    ...textSlots(field(request, 'instructions'), ['instructions']),
  ];
  for (const key of ['systemInstruction', 'system_instruction']) {
    const instruction = field(request, key);
    slots.push(...textSlots(instruction, [key]));
    slots.push(...textSlots(field(instruction, 'parts'), [key, 'parts']));
  }
  for (const key of ['messages', 'input']) {
    list(field(request, key)).forEach((message, i) => {
      if (['system', 'developer'].includes(str(field(message, 'role')))) {
        slots.push(...textSlots(field(message, 'content'), [key, i, 'content']));
      }
    });
  }
  return slots;
}

function parsedArguments(text: string): JsonValue {
  if (text.trim() === '') return {};
  try {
    return JSON.parse(text) as JsonValue;
  } catch {
    return text;
  }
}

/** OpenAI chat `tool_calls` (function and custom tools). */
function chatToolCalls(calls: JsonValue | undefined): ToolCall[] {
  return list(calls).map((call) => {
    const custom = field(call, 'custom');
    return custom === undefined
      ? {
          name: str(field(field(call, 'function'), 'name')),
          arguments: parsedArguments(str(field(field(call, 'function'), 'arguments'))),
        }
      : { name: str(field(custom, 'name')), arguments: str(field(custom, 'input')) };
  });
}

/** Calls among OpenAI Responses `output` items. */
function outputToolCalls(items: readonly JsonValue[]): ToolCall[] {
  return items.flatMap((item): ToolCall[] => {
    const name = str(field(item, 'name'));
    if (field(item, 'type') === 'function_call') {
      return [{ name, arguments: parsedArguments(str(field(item, 'arguments'))) }];
    }
    if (field(item, 'type') === 'custom_tool_call') {
      return [{ name, arguments: str(field(item, 'input')) }];
    }
    return [];
  });
}

function geminiParts(body: JsonValue | undefined): readonly JsonValue[] {
  return list(field(field(list(field(body, 'candidates'))[0], 'content'), 'parts'));
}

function geminiToolCalls(parts: readonly JsonValue[]): ToolCall[] {
  return parts.flatMap((part) => {
    const call = field(part, 'functionCall');
    return call === undefined
      ? []
      : [{ name: str(field(call, 'name')), arguments: field(call, 'args') ?? {} }];
  });
}

/** The answer text one event of a recorded stream carries, as the recorder assembles `text`. */
export function eventText(data: JsonValue): string {
  const parts = geminiParts(data);
  if (parts.length > 0) return texts(parts.filter((part) => field(part, 'thought') !== true));
  const choice = list(field(data, 'choices'))[0];
  if (choice !== undefined) {
    return str(field(field(choice, 'delta'), 'content')) || str(field(choice, 'text'));
  }
  return field(data, 'type') === 'response.output_text.delta'
    ? str(field(data, 'delta'))
    : str(field(field(data, 'delta'), 'text'));
}

const filled = (value: JsonValue | undefined): boolean =>
  Array.isArray(value)
    ? value.length > 0
    : typeof value === 'string'
      ? value !== ''
      : isObject(value);

/** Whether an event carries generated output other than answer text: a tool call, reasoning, audio. */
export function generatesOutput(data: JsonValue): boolean {
  const parts = geminiParts(data);
  if (parts.length > 0) return true;
  const delta = field(data, 'delta');
  const choice = field(list(field(data, 'choices'))[0], 'delta');
  if (choice !== undefined) {
    return ['tool_calls', 'reasoning', 'reasoning_content', 'refusal', 'audio'].some((key) =>
      filled(field(choice, key)),
    );
  }
  const type = str(field(data, 'type'));
  if (type === 'content_block_start') {
    return str(field(field(data, 'content_block'), 'type')).endsWith('tool_use');
  }
  return type === 'content_block_delta'
    ? filled(field(delta, 'thinking')) || filled(field(delta, 'partial_json'))
    : type.startsWith('response.') && type.endsWith('.delta') && filled(delta);
}

const texts = (blocks: readonly JsonValue[]): string =>
  blocks.map((block) => str(field(block, 'text'))).join('');

function fromBody(body: JsonValue): Omit<ModelAnswer, 'error'> {
  const choice = list(field(body, 'choices'))[0];
  if (choice !== undefined) {
    const message = field(choice, 'message');
    const content = field(message, 'content');
    return {
      text: str(content) || texts(list(content)) || str(field(choice, 'text')),
      toolCalls: chatToolCalls(field(message, 'tool_calls')),
    };
  }
  const output = field(body, 'output');
  if (output !== undefined) {
    const items = list(output);
    return {
      text: texts(items.flatMap((item) => list(field(item, 'content')))),
      toolCalls: outputToolCalls(items),
    };
  }
  const content = field(body, 'content');
  if (content !== undefined) {
    return {
      text: texts(list(content)),
      toolCalls: list(content)
        .filter((block) => field(block, 'type') === 'tool_use')
        .map((block) => ({
          name: str(field(block, 'name')),
          arguments: field(block, 'input') ?? {},
        })),
    };
  }
  const parts = geminiParts(body);
  return {
    text: texts(parts.filter((part) => field(part, 'thought') !== true)),
    toolCalls: geminiToolCalls(parts),
  };
}

/** Tool calls of a recorded event stream, whose arguments arrive in fragments. */
function streamedToolCalls(events: readonly JsonValue[]): ToolCall[] {
  const fragments = new Map<string, { name: string; json: string }>();
  const append = (key: string, name: string, json: string) => {
    const call = fragments.get(key);
    if (call) {
      call.name += name;
      call.json += json;
    } else {
      fragments.set(key, { name, json });
    }
  };
  const whole: ToolCall[] = [];
  for (const event of events) {
    const data = field(event, 'data');
    // OpenAI chat: `tool_calls` deltas numbered by `index`.
    for (const call of list(field(field(list(field(data, 'choices'))[0], 'delta'), 'tool_calls'))) {
      const fn = field(call, 'function');
      append(
        `chat:${String(field(call, 'index') ?? 0)}`,
        str(field(fn, 'name')),
        str(field(fn, 'arguments')),
      );
    }
    // Anthropic: a `tool_use` content block, then `input_json_delta`s for it.
    const block = field(data, 'content_block');
    if (field(block, 'type') === 'tool_use') {
      append(`block:${String(field(data, 'index'))}`, str(field(block, 'name')), '');
    }
    const partial = field(field(data, 'delta'), 'partial_json');
    if (typeof partial === 'string' && fragments.has(`block:${String(field(data, 'index'))}`)) {
      append(`block:${String(field(data, 'index'))}`, '', partial);
    }
    // OpenAI Responses and Gemini send each call whole.
    const item =
      field(data, 'type') === 'response.output_item.done' ? field(data, 'item') : undefined;
    if (item !== undefined) whole.push(...outputToolCalls([item]));
    whole.push(...geminiToolCalls(geminiParts(data)));
  }
  return [
    ...[...fragments.values()].map(({ name, json }) => ({
      name,
      arguments: parsedArguments(json),
    })),
    ...whole,
  ];
}

function errorOf(response: JsonValue): string | null {
  const upstream = field(response, 'upstream_error');
  if (typeof upstream === 'string') return upstream;
  // Without a status the response never began: the agent (or its SDK's timeout) gave up on it.
  if (field(response, 'client_disconnected') === true && field(response, 'status') === undefined) {
    return 'the client disconnected before the provider answered';
  }
  const events = list(field(response, 'events')).map((event) => field(event, 'data'));
  for (const source of [field(response, 'body'), ...events]) {
    const error = field(source, 'error');
    if (typeof error === 'string') return error;
    if (isObject(error)) return str(field(error, 'message')) || JSON.stringify(error);
  }
  const status = field(response, 'status');
  return typeof status === 'number' && status >= 400
    ? str(field(response, 'body_text')) || `HTTP ${status}`
    : null;
}

/** Reads the answer out of the response `lumen-trace proxy` or a live fork recorded for a model call. */
export function readModelAnswer(response: JsonValue): ModelAnswer {
  const error = errorOf(response);
  const body = field(response, 'body');
  if (body !== undefined) return { ...fromBody(body), error };
  return {
    text: str(field(response, 'text')),
    toolCalls: streamedToolCalls(list(field(response, 'events'))),
    error,
  };
}

/**
 * The API path of a step that can be run again live: a model call `lumen-trace proxy` recorded, which it
 * names `POST /v1/messages`. `null` for MCP and tool steps, and for calls known only from their spans.
 */
export function liveCallPath(step: StepSummary): string | null {
  if (step.kind !== 'llm_completion' && step.kind !== 'embedding') return null;
  return /^POST (\/\S*)$/.exec(step.name)?.[1] ?? null;
}

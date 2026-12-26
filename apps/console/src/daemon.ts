import {
  type JsonValue,
  liveCallPath,
  parseRunList,
  parseRunOutline,
  type RunOutline,
  type StepOutline,
  type TraceStep,
} from '@lumen-trace/core';

/** Where a `lumen-trace serve` daemon is and the token it asks for, as its printed link carries them. */
export interface DaemonLink {
  readonly url: string;
  readonly token: string;
}

export interface DaemonRoute {
  readonly name: string;
  readonly upstream: string;
  /** The environment variable the daemon reads this route's API key from. Never the key itself. */
  readonly credential: {
    readonly variable: string;
    readonly available: boolean;
    readonly required: boolean;
  } | null;
}

export interface DaemonStatus {
  readonly archive: string;
  readonly routes: readonly DaemonRoute[];
}

export interface ForkRequest {
  readonly parentRunId: string;
  readonly forkStepIndex: number;
  readonly cassetteKey: string;
  readonly route: string;
  readonly request: JsonValue;
}

/** Payloads kept after they were fetched, most recently used last. */
const KEPT_PAYLOADS = 64;

/** Client of the daemon's `/api/`; see `crates/lumen-trace-recorder/src/daemon.rs`. */
export class DaemonClient {
  readonly link: DaemonLink;
  private readonly payloads = new Map<string, Promise<JsonValue>>();

  constructor(link: DaemonLink) {
    this.link = link;
  }

  async status(signal?: AbortSignal): Promise<DaemonStatus> {
    return (await this.call('/api/status', { signal })) as DaemonStatus;
  }

  /** Every run in the archive. Payloads stay behind: `step` fetches a step's. */
  async runs(signal?: AbortSignal): Promise<readonly RunOutline[]> {
    return parseRunList(await this.call('/api/runs', { signal }));
  }

  /** `outline` with its request and response. */
  async step(outline: StepOutline): Promise<TraceStep> {
    const { requestHash, responseHash, ...summary } = outline;
    const [request, response] = await Promise.all([
      this.payload(requestHash),
      this.payload(responseHash),
    ]);
    return { ...summary, request, response };
  }

  /** The payload stored under a digest, which never changes and so is fetched once. */
  private payload(hash: string): Promise<JsonValue> {
    const known = this.payloads.get(hash);
    const payload =
      known ??
      this.call(`/api/payloads/${hash}`, { signal: undefined }).then((json) => json as JsonValue);
    this.payloads.delete(hash);
    this.payloads.set(hash, payload);
    if (!known) {
      payload.catch(() => this.payloads.delete(hash));
      for (const oldest of this.payloads.keys()) {
        if (this.payloads.size <= KEPT_PAYLOADS) break;
        this.payloads.delete(oldest);
      }
    }
    return payload;
  }

  /** Runs the fork's step live and returns the recorded run. Aborting stops the provider's answer. */
  async fork(request: ForkRequest, signal?: AbortSignal): Promise<RunOutline> {
    const answer = (await this.call('/api/forks', {
      method: 'POST',
      body: JSON.stringify(request),
      signal,
    })) as { readonly run?: unknown };
    return parseRunOutline(answer.run);
  }

  private async call(
    path: string,
    init: { method?: string; body?: string; signal: AbortSignal | undefined },
  ): Promise<unknown> {
    let response: Response;
    try {
      response = await fetch(`${this.link.url}${path}`, {
        method: init.method ?? 'GET',
        headers: {
          authorization: `Bearer ${this.link.token}`,
          ...(init.body === undefined ? {} : { 'content-type': 'application/json' }),
        },
        body: init.body ?? null,
        signal: init.signal ?? null,
      });
    } catch (error) {
      if (init.signal?.aborted) throw error;
      throw new Error(`No daemon answers at ${this.link.url}. Is \`lumen-trace serve\` running?`, {
        cause: error,
      });
    }
    const body: unknown = await response.json().catch((error: unknown) => {
      if (init.signal?.aborted) throw error;
      throw new Error(`${this.link.url} does not answer like \`lumen-trace serve\`.`, {
        cause: error,
      });
    });
    if (!response.ok) {
      const { error } = body as { readonly error?: { readonly message?: string } };
      throw new Error(error?.message ?? `The daemon answered HTTP ${response.status}.`);
    }
    return body;
  }
}

const SESSION_KEY = 'lumen-trace.daemon';

/** Reads `#daemon=http://127.0.0.1:8788&token=…`, or returns `null` for any other fragment. */
export function parseDaemonLink(hash: string): DaemonLink | null {
  const params = new URLSearchParams(hash.replace(/^#/, ''));
  const [address, token] = [params.get('daemon'), params.get('token')];
  if (!address || !token || !URL.canParse(address)) return null;
  const { protocol, origin } = new URL(address);
  return protocol === 'http:' || protocol === 'https:' ? { url: origin, token } : null;
}

/**
 * The daemon this page was opened for. The link's fragment moves into the tab's session storage, so the
 * token leaves the address bar and the history but survives a reload.
 */
export function takeDaemonLink(): DaemonLink | null {
  const link = parseDaemonLink(window.location.hash);
  if (link) {
    sessionStorage.setItem(SESSION_KEY, `daemon=${link.url}&token=${link.token}`);
    window.history.replaceState(null, '', window.location.pathname + window.location.search);
    return link;
  }
  return parseDaemonLink(sessionStorage.getItem(SESSION_KEY) ?? '');
}

export function forgetDaemonLink(): void {
  sessionStorage.removeItem(SESSION_KEY);
}

/**
 * The route a step was recorded through, or, for recordings that predate that field, the one its path and
 * model suggest.
 */
export function suggestRoute(step: TraceStep, routes: readonly DaemonRoute[]): string {
  const has = (name: string) => routes.some((route) => route.name === name);
  const { response } = step;
  const recorded =
    typeof response === 'object' && response !== null && 'route' in response
      ? response.route
      : undefined;
  if (typeof recorded === 'string' && has(recorded)) return recorded;
  const path = liveCallPath(step) ?? '';
  const guess = path.includes('/models/')
    ? 'gemini'
    : step.modelOrServer.includes('/')
      ? 'openrouter'
      : path.endsWith('/messages')
        ? 'anthropic'
        : 'openai';
  return has(guess) ? guess : (routes[0]?.name ?? '');
}

/** A Streamable HTTP MCP server built with the official SDK, with sessions. */
import { randomUUID } from 'node:crypto';
import { createServer } from 'node:http';
import type { AddressInfo } from 'node:net';
import { McpServer } from '@modelcontextprotocol/sdk/server/mcp.js';
import { StreamableHTTPServerTransport } from '@modelcontextprotocol/sdk/server/streamableHttp.js';
import { z } from 'zod';

export interface HttpMcpServer {
  /** The MCP endpoint. */
  readonly url: string;
  close(): Promise<void>;
}

function weatherServer(): McpServer {
  const server = new McpServer({ name: 'weather-http', version: '1.0.0' });
  server.registerTool(
    'forecast',
    { description: 'Forecast for a city', inputSchema: { city: z.string() } },
    async ({ city }) => {
      await new Promise((resolve) => setTimeout(resolve, 20));
      return { content: [{ type: 'text', text: `sunny in ${city}` }] };
    },
  );
  return server;
}

export async function startHttpMcpServer(): Promise<HttpMcpServer> {
  const transports = new Map<string, StreamableHTTPServerTransport>();
  const http = createServer((req, res) => {
    void (async () => {
      const header = req.headers['mcp-session-id'];
      let transport = typeof header === 'string' ? transports.get(header) : undefined;
      if (!transport) {
        const created = new StreamableHTTPServerTransport({
          sessionIdGenerator: () => randomUUID(),
          onsessioninitialized: (id) => {
            transports.set(id, created);
          },
        });
        // The SDK's transports take callbacks, not event listeners.
        // oxlint-disable-next-line unicorn/prefer-add-event-listener
        created.onclose = () => {
          if (created.sessionId) transports.delete(created.sessionId);
        };
        await weatherServer().connect(created);
        transport = created;
      }
      await transport.handleRequest(req, res);
    })();
  });
  await new Promise<void>((resolve) => http.listen(0, '127.0.0.1', resolve));
  const { port } = http.address() as AddressInfo;
  return {
    url: `http://127.0.0.1:${port}/mcp`,
    close: async () => {
      await Promise.all([...transports.values()].map((t) => t.close()));
      http.closeAllConnections();
      await new Promise<void>((resolve) => http.close(() => resolve()));
    },
  };
}

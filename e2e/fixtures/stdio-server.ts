/** A stdio MCP server built with the official SDK; `lumen-trace mcp` runs it as `node stdio-server.ts`. */
import { McpServer } from '@modelcontextprotocol/sdk/server/mcp.js';
import { StdioServerTransport } from '@modelcontextprotocol/sdk/server/stdio.js';
import { z } from 'zod';

const server = new McpServer({ name: 'e2e-files', version: '1.0.0' });
server.registerTool(
  'read_file',
  { description: 'Read a file', inputSchema: { path: z.string() } },
  async ({ path }) => {
    await new Promise((resolve) => setTimeout(resolve, 15));
    return { content: [{ type: 'text', text: `contents of ${path}` }] };
  },
);
await server.connect(new StdioServerTransport());

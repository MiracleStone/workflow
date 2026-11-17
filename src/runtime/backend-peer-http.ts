import { randomUUID } from "node:crypto";
import { createServer } from "node:http";
import { assert } from "./util.js";
import type { RunnerContext, RunnerExecute } from "./backend-runner.js";
export async function startPeerHttp(context: RunnerContext, tools: RunnerExecute["tools"]) {
  const endpoint = "/mcp/" + randomUUID();
  const server = createServer((req, res) => { void (async () => {
    if (req.url !== endpoint) { res.writeHead(404).end(); return; }
    if (req.method !== "POST") { res.writeHead(405).end(); return; }
    let body = "";
    for await (const chunk of req) { body += String(chunk); if (Buffer.byteLength(body) > 64 * 1024) { res.writeHead(413).end(); return; } }
    const request = JSON.parse(body) as { id?: number | string; method: string; params?: { name?: string; arguments?: unknown } };
    if (request.id === undefined) { res.writeHead(202).end(); return; }
    let result: unknown;
    if (request.method === "initialize") result = { protocolVersion: "2024-11-05", capabilities: { tools: {} }, serverInfo: { name: "agents-team-peers", version: "1" } };
    else if (request.method === "tools/list") result = { tools: tools.map(tool => ({ name: tool.name, description: tool.description, inputSchema: tool.inputSchema })) };
    else if (request.method === "tools/call") {
      assert(tools.some(tool => tool.name === request.params?.name), "peer_scope_rejected");
      try { result = { content: [{ type: "text", text: JSON.stringify(await context.tool(request.params!.name!, request.params?.arguments)) }] }; }
      catch { result = { content: [{ type: "text", text: "peer_tool_failed" }], isError: true }; }
    } else if (request.method === "ping") result = {};
    else { res.writeHead(200, { "Content-Type": "application/json" }).end(JSON.stringify({ jsonrpc: "2.0", id: request.id, error: { code: -32601, message: "method_unsupported" } })); return; }
    res.writeHead(200, { "Content-Type": "application/json" }).end(JSON.stringify({ jsonrpc: "2.0", id: request.id, result }));
  })().catch(() => { if (!res.headersSent) res.writeHead(400); res.end(); }); });
  await new Promise<void>(resolve => server.listen(0, "127.0.0.1", resolve));
  const address = server.address(); assert(address && typeof address !== "string", "backend_mcp_unavailable");
  return { url: `http://127.0.0.1:${address.port}${endpoint}`, close: () => server.close() };
}


import { backendFailure } from "./backend-errors.js";
import { startPeerHttp } from "./backend-peer-http.js";
import { spawn, type ChildProcess } from "node:child_process";

import { mkdir, lstat, realpath } from "node:fs/promises";
import path from "node:path";
import { createOpencodeClient } from "@opencode-ai/sdk/client";
import { assert, SafeError } from "./util.js";
import { peerInstructions, type NativeReference, type RunnerContext, type RunnerExecute } from "./backend-runner.js";

async function startServer(context: RunnerContext, cwd: string, dataRoot: string, content: object) {
  const config = context.config.backend; assert(config.provider === "opencode", "backend_provider_invalid");
  await mkdir(dataRoot, { recursive: true });
  const child = spawn(config.executable, [...(config.executableArgs ?? []), "serve", "--hostname", "127.0.0.1", "--port", "0"], {
    cwd, windowsHide: true, stdio: ["ignore", "pipe", "pipe"], env: { ...process.env,
      XDG_DATA_HOME: dataRoot, XDG_CONFIG_HOME: path.join(context.config.directory, "config"), XDG_CACHE_HOME: path.join(context.config.directory, "cache"),
      OPENCODE_CONFIG_DIR: path.join(context.config.directory, "config"), OPENCODE_DISABLE_PROJECT_CONFIG: "true",
      OPENCODE_DISABLE_AUTOUPDATE: "true", OPENCODE_DISABLE_MODELS_FETCH: "true", OPENCODE_DISABLE_LSP_DOWNLOAD: "true", OPENCODE_DISABLE_DEFAULT_PLUGINS: "true", OPENCODE_DISABLE_CLAUDE_CODE: "true",
      OPENCODE_EXPERIMENTAL_OUTPUT_TOKEN_MAX: String(config.maxTokens ?? 4096),
      OPENCODE_CONFIG_CONTENT: JSON.stringify(content), ...(config.configFile ? { OPENCODE_CONFIG: config.configFile } : {}) } });
  let failure = false;
  const closed = new Promise<void>(resolve => { child.once("close", () => { failure = true; resolve(); }); });
  const url = await new Promise<string>((resolve, reject) => {
    let buffer = "";
    const timer = setTimeout(() => { child.kill(); reject(new SafeError("backend_server_timeout")); }, 30000);
    const receive = (chunk: Buffer) => { buffer = (buffer + chunk.toString()).slice(-4096); const match = buffer.match(/https?:\/\/127\.0\.0\.1:\d+/); if (match) { clearTimeout(timer); resolve(match[0]); } };
    child.stdout.on("data", receive); child.stderr.on("data", receive);
    child.once("error", () => { clearTimeout(timer); reject(new SafeError("backend_server_unavailable")); });
    child.once("close", () => { clearTimeout(timer); reject(new SafeError("backend_server_closed")); });
  });
  const client = createOpencodeClient({ baseUrl: url, directory: cwd, throwOnError: true });
  return { client, async close() { if (!failure) child.kill(); await closed; } };
}
export async function runOpenCode(context: RunnerContext, options: RunnerExecute) {
  const config = context.config.backend; assert(config.provider === "opencode", "backend_provider_invalid");
  const parts = options.profile.model.split("/"); assert(parts.length >= 2, "backend_model_provider_required");
  const providerID = parts.shift()!, modelID = parts.join("/");
  const peers = await startPeerHttp(context, options.tools);
  const dataRoot = path.join(context.config.directory, "opencode-data");
  const server = await startServer(context, options.cwd, dataRoot, {
    plugin: [], share: "disabled", permission: "allow", agent: { build: { maxSteps: config.maxSteps ?? 16,
      options: { maxTokens: config.maxTokens ?? 4096 }, tools: { task: false, question: false }, prompt: peerInstructions } },
    ...(options.tools.length ? { mcp: { agents_team_peers: { type: "remote", url: peers.url, enabled: true, oauth: false } } } : {}) });
  try {
    const created = await server.client.session.create({ body: { title: "agents-team owned attempt" } });
    assert(created.data?.id, "native_session_missing");
    const nativeId = created.data.id;
    const threadId = await context.register({ provider: "opencode", nativeId, cwd: options.cwd, dataRoot });
    const turnId = "turn-1"; context.event({ event: "thread", id: threadId }); context.event({ event: "turn", id: turnId });
    const response = await server.client.session.prompt({ path: { id: nativeId }, body: { model: { providerID, modelID }, agent: "build",
      system: peerInstructions, tools: { task: false, question: false }, parts: [{ type: "text", text: options.prompt }] } });
    assert(response.data?.info, "native_execution_failed");
    if (response.data.info.error) throw new SafeError(backendFailure(response.data.info.error));
    return { threadId, turnId };
  } catch (error) {
    throw error instanceof SafeError ? error : new SafeError(backendFailure(error));
  } finally { peers.close(); await server.close(); }
}
export async function readOpenCode(context: RunnerContext, ref: NativeReference): Promise<unknown[]> {
  const attempts = path.join(context.config.stateRoot, "processes");
  assert(ref.dataRoot && path.isAbsolute(ref.dataRoot) && ref.dataRoot.toLowerCase().startsWith(attempts.toLowerCase() + path.sep)
    && path.basename(ref.dataRoot) === "opencode-data" && !(await lstat(ref.dataRoot)).isSymbolicLink()
    && (await realpath(ref.dataRoot)).toLowerCase() === ref.dataRoot.toLowerCase(), "native_source_mismatch");
  const server = await startServer(context, ref.cwd, ref.dataRoot, { plugin: [], share: "disabled" });
  try { const response = await server.client.session.messages({ path: { id: ref.nativeId } }); assert(Array.isArray(response.data), "native_page_invalid"); return response.data; }
  finally { await server.close(); }
}










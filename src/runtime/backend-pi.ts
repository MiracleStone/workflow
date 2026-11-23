import { backendFailure } from "./backend-errors.js";
import path from "node:path";
import { mkdir, lstat, realpath, open } from "node:fs/promises";
import { assert, SafeError } from "./util.js";
import type { NativeReference, RunnerContext, RunnerExecute } from "./backend-runner.js";
import { peerInstructions } from "./backend-runner.js";

export async function runPi(context: RunnerContext, options: RunnerExecute) {
  const config = context.config.backend; assert(config.provider === "pi", "backend_provider_invalid");
  const effort = options.profile.effort;
  assert(effort !== "ultra", "backend_reasoning_unsupported");
  const apiKey = process.env.AGENTS_TEAM_PI_API_KEY;
  assert(typeof apiKey === "string" && apiKey.trim().length > 0, "provider_authentication");
  const sdk = await import("@earendil-works/pi-coding-agent");
  const sessionRoot = path.join(context.config.stateRoot, "backend-history", "pi", "sessions");
  await mkdir(sessionRoot, { recursive: true });
  const runtime = await sdk.ModelRuntime.create({ credentials: { async read() { return undefined; }, async list() { return []; }, async modify(_provider, fn) { return fn(undefined); }, async delete() {} }, modelsPath: null,
    allowModelNetwork: false, refreshOnCreate: false });
  await runtime.setRuntimeApiKey(config.providerId, apiKey);
  const selected = runtime.getModel(config.providerId, options.profile.model);
  assert(selected, "backend_model_unknown");
  const model = { ...selected, maxTokens: config.maxTokens ?? 4096, ...(config.baseUrl ? { baseUrl: config.baseUrl } : {}) };
  const settingsManager = sdk.SettingsManager.inMemory({ retry: { enabled: false }, compaction: { enabled: false } });
  const agentDir = config.agentDir ?? path.join(context.config.directory, "pi-agent");
  const resources = new sdk.DefaultResourceLoader({ cwd: options.cwd, agentDir, settingsManager, noExtensions: true,
    noSkills: true, noPromptTemplates: true, noThemes: true, noContextFiles: true, appendSystemPrompt: [peerInstructions] });
  await resources.reload();
  const manager = sdk.SessionManager.create(options.cwd, sessionRoot);
  const customTools = options.tools.map(tool => ({ name: tool.name, label: tool.name, description: tool.description,
    parameters: tool.inputSchema as unknown as import("@earendil-works/pi-coding-agent").ToolDefinition["parameters"],
    async execute(_callId: string, args: unknown) { return { content: [{ type: "text" as const, text: JSON.stringify(await context.tool(tool.name, args)) }], details: {} }; } }));
  const { session } = await sdk.createAgentSession({ cwd: options.cwd, agentDir, modelRuntime: runtime, model,
    thinkingLevel: effort, settingsManager, resourceLoader: resources, sessionManager: manager, customTools });
  let steps = 0, exceeded = false;
  const unsubscribe = session.subscribe(event => { if (event.type === "turn_end" && piStepLimit(++steps, config.maxSteps ?? 16, event.message)) { exceeded = true; void session.abort(); } });
  const file = manager.getSessionFile(); assert(file, "native_session_missing");
  const threadId = await context.register({ provider: "pi", nativeId: manager.getSessionId(), file, cwd: options.cwd });
  const turnId = "turn-1"; context.event({ event: "thread", id: threadId }); context.event({ event: "turn", id: turnId });
  try {
    await session.prompt(options.prompt);
    assert(!exceeded, "backend_step_limit");
    const last = [...session.messages].reverse().find(message => message.role === "assistant");
    assert(last && last.role === "assistant", "native_execution_failed");
    if (last.stopReason === "error" || last.stopReason === "aborted") throw new SafeError(backendFailure(last));
    return { threadId, turnId };
  } catch (error) { if (error instanceof SafeError) throw error; throw new SafeError(backendFailure(error)); }
  finally { unsubscribe(); session.dispose(); }
}
export async function readPi(context: RunnerContext, ref: NativeReference): Promise<unknown[]> {
  const root = path.join(context.config.stateRoot, "backend-history", "pi", "sessions");
  assert(ref.file && path.dirname(ref.file).toLowerCase() === root.toLowerCase()
    && !(await lstat(ref.file)).isSymbolicLink() && (await realpath(ref.file)).toLowerCase() === ref.file.toLowerCase(), "native_source_mismatch");
  const maximum = 32 * 1024 * 1024;
  const handle = await open(ref.file, "r");
  let source: string;
  try {
    assert((await handle.stat()).size <= maximum, "native_history_too_large");
    const chunks: Buffer[] = [];
    let total = 0;
    for (;;) {
      const chunk = Buffer.allocUnsafe(Math.min(64 * 1024, maximum + 1 - total));
      const { bytesRead } = await handle.read(chunk, 0, chunk.length, total);
      if (!bytesRead) break;
      total += bytesRead;
      assert(total <= maximum, "native_history_too_large");
      chunks.push(chunk.subarray(0, bytesRead));
    }
    source = Buffer.concat(chunks, total).toString("utf8");
  } finally { await handle.close(); }
  const lines = source.split(/\r?\n/).filter(line => line.trim());
  assert(lines.length > 0, "native_history_format_unsupported");
  const header = JSON.parse(lines[0]!) as { type?: unknown; version?: unknown; id?: unknown };
  assert(header.type === "session" && header.version === 3 && header.id === ref.nativeId, "native_history_format_unsupported");
  return lines.slice(1).map(line => {
    const entry: unknown = JSON.parse(line);
    assert(entry && typeof entry === "object" && "type" in entry && "id" in entry && "parentId" in entry, "native_history_format_unsupported");
    return entry;
  });
}


export function piStepLimit(steps: number, limit: number, message: { role: string; content?: unknown; stopReason?: string }): boolean {
  return steps >= limit && message.role === "assistant" && (message.stopReason === "toolUse"
    || (Array.isArray(message.content) && message.content.some((item: unknown) => !!item && typeof item === "object" && "type" in item && item.type === "toolCall")));
}





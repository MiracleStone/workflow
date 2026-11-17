import { spawn, type ChildProcessWithoutNullStreams } from "node:child_process";
import { createInterface } from "node:readline";
import { randomUUID } from "node:crypto";
import { mkdir, open, readdir, realpath, lstat } from "node:fs/promises";
import path from "node:path";
import type { BackendConfig } from "./contracts.js";
import type { NativeReference, RunnerContext, RunnerExecute } from "./backend-runner.js";
import { peerInstructions } from "./backend-runner.js";
import { startPeerHttp } from "./backend-peer-http.js";
import { backendFailure } from "./backend-errors.js";
import { assert, atomicJson, SafeError } from "./util.js";

type DshConfig = Extract<BackendConfig, { provider: "dsh" }>;
type RecordValue = Record<string, unknown>;
function record(value: unknown): value is RecordValue { return !!value && typeof value === "object" && !Array.isArray(value); }

export function dshCommand(config: DshConfig, args: string[]) {
  const values = [config.executable, ...(config.executableArgs ?? []), ...args];
  if (process.platform === "win32" && /\.(cmd|bat)$/i.test(config.executable)) {
    assert(values.every(value => !/["%!\r\n&|<>^]/.test(value)), "backend_cmd_arguments_unsupported");
    return { executable: path.join(process.env.SystemRoot ?? "C:\\Windows", "System32", "cmd.exe"),
      args: ["/d", "/s", "/c", '"' + values.map(value => '"' + value + '"').join(" ") + '"'], windowsVerbatimArguments: true };
  }
  return { executable: config.executable, args: values.slice(1), windowsVerbatimArguments: false };
}
function launch(config: DshConfig, args: string[], cwd: string, env: NodeJS.ProcessEnv): ChildProcessWithoutNullStreams {
  const command = dshCommand(config, args);
  return spawn(command.executable, command.args, { cwd, env, windowsHide: true, windowsVerbatimArguments: command.windowsVerbatimArguments, stdio: "pipe" });
}
async function version(config: DshConfig, cwd: string, env: NodeJS.ProcessEnv): Promise<void> {
  const child = launch(config, ["--version"], cwd, env); child.stderr.resume(); child.stdin.end();
  let output = "";
  const timer = setTimeout(() => child.kill(), 10000);
  try {
    await new Promise<void>((resolve, reject) => {
      child.stdout.on("data", (chunk: Buffer) => { if (output.length + chunk.length > 16384) child.kill(); else output += chunk.toString(); });
      child.once("error", () => reject(new SafeError("dsh_version_unsupported")));
      child.once("close", code => code === 0 && /(?:^|\s)0\.2\.1-rc\.2(?:\s|$)/.test(output.trim()) ? resolve() : reject(new SafeError("dsh_version_unsupported")));
    });
  } finally { clearTimeout(timer); }
}
class DshWire {
  private nextId = 0;
  private pending = new Map<number, { resolve(value: unknown): void; reject(error: Error): void }>();
  private failure?: Error;
  readonly closed: Promise<void>;
  constructor(readonly child: ChildProcessWithoutNullStreams, notify: (method: string, params: unknown) => void) {
    child.stderr.resume();
    this.closed = new Promise(resolve => { child.once("close", () => { this.fail(new SafeError("backend_closed")); resolve(); }); });
    child.once("error", () => this.fail(new SafeError("backend_launch_failed")));
    child.stdin.on("error", () => this.fail(new SafeError("backend_closed")));
    const lines = createInterface({ input: child.stdout, crlfDelay: Infinity });
    lines.on("line", line => {
      try {
        assert(Buffer.byteLength(line) <= 1024 * 1024, "native_frame_too_large");
        const frame: unknown = JSON.parse(line); assert(record(frame) && frame.jsonrpc === "2.0", "backend_protocol_invalid");
        if (typeof frame.id === "number") {
          const pending = this.pending.get(frame.id); if (!pending) return; this.pending.delete(frame.id);
          if (frame.error !== undefined) pending.reject(new SafeError(backendFailure(frame.error)));
          else pending.resolve(frame.result);
        } else if (typeof frame.method === "string") notify(frame.method, frame.params);
      } catch (error) { this.fail(error instanceof SafeError ? error : new SafeError("backend_protocol_invalid")); child.kill(); }
    });
  }
  private fail(error: Error) { this.failure ??= error; for (const item of this.pending.values()) item.reject(this.failure); this.pending.clear(); }
  request(method: string, params?: unknown): Promise<unknown> {
    if (this.failure) return Promise.reject(this.failure);
    const id = ++this.nextId;
    return new Promise((resolve, reject) => {
      this.pending.set(id, { resolve, reject });
      this.child.stdin.write(JSON.stringify({ jsonrpc: "2.0", id, method, ...(params === undefined ? {} : { params }) }) + "\n", error => { if (error) this.fail(new SafeError("backend_closed")); });
    });
  }
  async close() {
    const timer = setTimeout(() => this.child.kill(), 5000);
    try { try { await this.request("shutdown"); } catch {} this.child.stdin.end(); await this.closed; }
    finally { clearTimeout(timer); }
  }
}

async function within(root: string, target: string): Promise<void> {
  const relative = path.relative(root, target);
  assert(relative && !relative.startsWith("..") && !path.isAbsolute(relative), "native_source_mismatch");
  let current = root;
  for (const part of relative.split(path.sep)) { current = path.join(current, part); assert(!(await lstat(current)).isSymbolicLink(), "native_source_mismatch"); }
  assert((await realpath(target)).toLowerCase() === path.resolve(target).toLowerCase(), "native_source_mismatch");
}
async function historyFile(home: string, nativeId: string): Promise<string> {
  assert(/^[a-f0-9-]{36}$/.test(nativeId), "native_identity_invalid");
  const root = path.join(home, "sessions"), projects = await readdir(root, { withFileTypes: true });
  assert(projects.length <= 256, "native_history_too_large");
  for (const project of projects) {
    assert(!project.isSymbolicLink(), "native_source_mismatch"); if (!project.isDirectory()) continue;
    const directory = path.join(root, project.name, nativeId);
    let entries: string[];
    try { await within(home, directory); entries = await readdir(directory); } catch (error) { if (record(error) && error.code === "ENOENT") continue; throw error; }
    const files = entries.map(name => ({ name, version: name === "session.jsonl" ? 0 : /^session\.v([0-9]+)\.jsonl$/.test(name) ? Number(name.match(/^session\.v([0-9]+)\.jsonl$/)![1]) : -1 }))
      .filter(file => file.version >= 0).sort((a, b) => b.version - a.version);
    assert(files.length > 0, "native_history_format_unsupported");
    const file = path.join(directory, files[0]!.name); await within(home, file); return file;
  }
  throw new SafeError("conversation_unavailable");
}
export function dshPatches(peerUrl?: string): unknown[] {
  const patches: unknown[] = [
    { id: "compaction-basic", disabled: true }, { id: "image-offload", disabled: true },
    { id: "llm-retry", disabled: true }, { id: "session-log-deepseek", disabled: true },
    { id: "plugin-package-inventory-deepseek", disabled: true },
    { id: "sdk-jsonrpc-server", config: { maxTokensAsSuccess: false } },
  ];
  if (peerUrl) patches.push({ insert: [{ id: "agents-team-peers", name: "@deepseek-ai/dsh-mcp-client", config: {
    serverName: "agents_team_peers", transport: "streamable-http", url: peerUrl, failOnStartupError: true,
  } }] });
  return patches;
}

export async function runDsh(context: RunnerContext, options: RunnerExecute) {
  const config = context.config.backend; assert(config.provider === "dsh", "backend_provider_invalid");
  assert((config.profile ?? "sdk-minimal") === "sdk-minimal", "backend_profile_unsupported");
  assert(config.maxSteps === undefined, "backend_step_limit_unsupported");
  const maxTokens = config.maxTokens ?? 4096;
  assert(Number.isSafeInteger(maxTokens) && maxTokens > 0 && maxTokens <= 4096, "backend_budget_invalid");
  const route = options.profile.model.split("/"); assert(route.every(Boolean), "backend_model_provider_required");
  const provider = route.length === 1 ? "deepseek-official" : route.shift()!, model = route.join("/");
  assert(typeof process.env.AGENTS_TEAM_DSH_API_KEY === "string" && process.env.AGENTS_TEAM_DSH_API_KEY.length > 0, "provider_authentication");
  const home = path.join(context.config.directory, "dsh-home"); await mkdir(home, { recursive: true });
  const env: NodeJS.ProcessEnv = { ...process.env, DSH_HOME: home, DSH_SYSTEM_PROMPT: peerInstructions,
    DSH_TELEMETRY_MODE: "DISABLED", DSH_TELEMETRY_DISABLED: "1", DSH_MAX_TOKENS_AS_SUCCESS: "false", DSH_PRIMARY_RUNTIME: "",
    DEEPSEEK_API_KEY: process.env.AGENTS_TEAM_DSH_API_KEY ?? "" };
  delete env.AGENTS_TEAM_DSH_API_KEY;
  await version(config, options.cwd, env);
  const peers = await startPeerHttp(context, options.tools);
  try {
    const patches = dshPatches(options.tools.length ? peers.url : undefined);
    const patch = path.join(context.config.directory, "dsh.patch.json"); await atomicJson(patch, patches);
    const nativeId = randomUUID(); let terminal: RecordValue | undefined, turnId = "turn-1";
    const wire = new DshWire(launch(config, ["--profile", "sdk-minimal", "--patch", patch], options.cwd, env), (method, params) => {
      if (method === "subagent.started") throw new SafeError("backend_subagents_unsupported");
      if (method !== "session.event" || !record(params) || params.sessionId !== nativeId || !record(params.event)) return;
      const event = params.event;
      if (event.type === "turn/start" && record(event.data)) { turnId = String(event.data.turn); context.event({ event: "turn", id: turnId }); }
      if (event.type === "turn/end" && record(event.data)) terminal = event.data;
    });
    try {
      const initialized = await wire.request("initialize", { cwd: options.cwd, provider, model, reasoningEffort: options.profile.effort, maxTokens });
      assert(record(initialized) && record(initialized.serverInfo) && initialized.serverInfo.name === "deepseek-harness-sdk-runtime", "backend_protocol_unsupported");
      const threadId = await context.register({ provider: "dsh", nativeId, dataRoot: home, cwd: options.cwd });
      context.event({ event: "thread", id: threadId });
      const receipt = await wire.request("session/prompt", { sessionId: nativeId, contentBlocks: [{ type: "text", text: options.prompt }] });
      assert(record(receipt) && typeof receipt.messageId === "string" && receipt.messageId.length > 0, "backend_enqueue_invalid");
      await wire.request("session/wait", { sessionId: nativeId });
      assert(terminal && record(terminal.reason), "native_completion_missing");
      if (terminal.reason.kind === "error") throw new SafeError(backendFailure(terminal.reason.error));
      assert(terminal.reason.kind === "completed", "native_execution_failed");
      return { threadId, turnId };
    } finally { await wire.close(); }
  } finally { peers.close(); }
}
export async function readDsh(context: RunnerContext, ref: NativeReference): Promise<unknown[]> {
  const root = path.join(context.config.stateRoot, "processes");
  assert(ref.provider === "dsh" && ref.dataRoot && path.basename(ref.dataRoot) === "dsh-home", "native_source_mismatch");
  await within(root, ref.dataRoot);
  const file = await historyFile(ref.dataRoot, ref.nativeId);
  const handle = await open(file, "r");
  let source: string;
  try {
    const size = (await handle.stat()).size;
    assert(size <= 32 * 1024 * 1024, "native_history_too_large");
    const buffer = Buffer.alloc(size + 1); let offset = 0;
    while (offset < buffer.length) {
      const { bytesRead } = await handle.read(buffer, offset, buffer.length - offset, offset);
      if (!bytesRead) break; offset += bytesRead;
    }
    assert(offset <= size, "native_history_changed"); source = buffer.subarray(0, offset).toString("utf8");
  } finally { await handle.close(); }
  const lines = source.split("\n"); if (lines.at(-1) === "") lines.pop();
  const rows: unknown[] = lines.map(line => JSON.parse(line));
  const header = rows.shift();
  assert(record(header) && header.type === "session" && header.id === ref.nativeId, "native_source_mismatch");
  assert(rows.every(row => record(row) && typeof row.type === "string" && Number.isSafeInteger(row.seq)), "native_history_invalid");
  return rows;
}

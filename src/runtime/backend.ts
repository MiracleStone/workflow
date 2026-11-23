import { fileURLToPath } from "node:url";
import type { TeamConfig } from "./contracts.js";
import type { OwnedProcess } from "./process.js";
import { CodexRpc } from "./codex.js";
import { BackendRpc } from "./backend-rpc.js";
import { resolveCodexExecutable } from "./runtime.js";
import { canonical, hash, assert } from "./util.js";

export type BackendProvider = "codex" | "pi" | "opencode" | "dsh" | "none";
export type ExecuteOptions = Parameters<CodexRpc["execute"]>[0];
export type AgentSession = Pick<CodexRpc, "execute" | "read" | "interactions" | "validateAnswer"> & {
  on(event: "closed", listener: (code: string) => void): AgentSession;
  once(event: "closed", listener: (code: string) => void): AgentSession;
  answer(id: string, answers: unknown): void | Promise<void>;
  steer(threadId: string, expectedTurnId: string, text: string): Promise<void>;
};
export function backendProvider(config: TeamConfig): BackendProvider { return config.backend?.provider ?? "codex"; }
export function backendCapabilities(config: TeamConfig) {
  const provider = backendProvider(config), codex = provider === "codex", enabled = provider !== "none";
  return { sandbox: enabled ? codex ? ["read-only", "workspace-write", "danger-full-access"] : ["danger-full-access"] : [],
    network: enabled ? codex ? [false, true] : [true] : [], steer: codex, questions: codex,
    history: enabled, dynamicTools: enabled, effort: codex || provider === "pi" || provider === "dsh", stepLimit: provider === "pi" || provider === "opencode", ownership: enabled ? "per-attempt-job" : "none" };
}
export function backendIdentity(config: TeamConfig): { sourceId: string; providerInstanceId: string } {
  if (backendProvider(config) === "codex") {
    const sourceId = hash(config.codexHome.toLowerCase());
    return { sourceId, providerInstanceId: hash(canonical({ sourceId, executable: config.executable.toLowerCase() })) };
  }
  const sourceId = hash(canonical({ backend: config.backend, stateRoot: config.stateRoot.toLowerCase() }));
  return { sourceId, providerInstanceId: hash(canonical({ sourceId, backend: config.backend })) };
}
export async function backendLaunch(config: TeamConfig, directory: string): Promise<{ executable: string; args: string[]; env: NodeJS.ProcessEnv }> {
  const provider = backendProvider(config);
  assert(provider !== "none", "backend_execution_disabled");
  if (provider === "codex") return { executable: await resolveCodexExecutable(config), args: [...config.executableArgs], env: { ...process.env, CODEX_HOME: config.codexHome } };
  assert(config.codexExecutableOverride === undefined, "codex_executable_override_requires_codex");
  const source = fileURLToPath(new URL("./backend-runner.js", import.meta.url));
  const development = import.meta.url.endsWith(".ts");
  return { executable: process.execPath, args: [...(development ? ["--import", "tsx"] : []), development ? source.replace(/\.js$/, ".ts") : source,
    Buffer.from(JSON.stringify({ backend: config.backend, stateRoot: config.stateRoot, directory })).toString("base64url")], env: { ...process.env } };
}
export function connectBackend(config: TeamConfig, owned: OwnedProcess, _directory: string, feedback: (kind: "ready" | "rate-limit" | "auth") => void): AgentSession {
  if (backendProvider(config) === "codex") {
    const rpc = new CodexRpc(owned, feedback, config.codexHome);
    return Object.assign(rpc, { async steer(threadId: string, expectedTurnId: string, text: string) {
      await rpc.request("turn/steer", { threadId, expectedTurnId, input: [{ type: "text", text, text_elements: [] }] });
    } });
  }
  assert(backendProvider(config) !== "none", "backend_execution_disabled");
  return new BackendRpc(owned, feedback);
}






import { createRequire } from 'node:module';
const require = createRequire(import.meta.url);
import type { RemoteAgentRequest, RemoteCommandRequest } from './protocol.js';

/** Minimal adapter contract for the existing optional agent-link client/execution API. */
export interface AgentLinkConfig { peerId: string; [key: string]: unknown }
export interface AgentLinkProvider {
  client: {
    loadConfig(file: string): AgentLinkConfig;
    send(config: AgentLinkConfig, message: { to: string; type: string; payload: unknown }): Promise<unknown>;
  };
  execution: {
    ExecutionBridgeError: new (...args: any[]) => Error & { cleanupPending: boolean; code: string };
    requestRemoteCommand(options: { config: AgentLinkConfig; peerId: string; request: RemoteAgentRequest | RemoteCommandRequest; storeDir: string; timeoutMs: number; signal: AbortSignal; exclusiveMailbox: boolean; onDiagnostic(cause: unknown): void; onFrame(frame: unknown): Promise<void> }): Promise<unknown>;
    runExecutionHelper(options: { config: AgentLinkConfig; storeDir: string; workspaceRoot: string; signal: AbortSignal; drainSignal?: AbortSignal; pollMs?: number; leaseMs?: number; exclusiveMailbox: boolean; onReady(): Promise<void>; execute(value: unknown, context: {signal: AbortSignal; onFrame(frame: unknown): Promise<void>}): Promise<unknown> }): Promise<void>;
  };
}
/** Package initialization never loads the optional transport. */
export function loadAgentLink(): AgentLinkProvider {
  try {
    // Keep synchronous optional-peer loading inside the invoked transport adapter.
    // eslint-disable-next-line @typescript-eslint/no-require-imports
    return { client: require('@nomi/agent-link/client'), execution: require('@nomi/agent-link/execution') };
  } catch (cause) {
    throw new Error('This transport requires the optional @nomi/agent-link package. Install it in the consuming project.', { cause });
  }
}

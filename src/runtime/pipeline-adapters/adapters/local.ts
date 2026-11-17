import { isPipelineAgentId, type AgentAdapter, type PipelineAgentId } from '../agentAdapter.js';
import { codexAdapter } from './codex.js';
import { copilotAdapter } from './copilot.js';
import { opencodeAdapter } from './opencode.js';
import { claudeCodeAdapter } from './claudeCode.js';
import { piAdapter } from './pi.js';
import { configuredCliAgents, createCliAgentAdapter, type CliAgentDefinition } from './cliAgent.js';
import { resolveCliLaunch } from './cliTransport.js';

const registeredAgents = new Map<string, AgentAdapter>();
export function registerLocalAgent(adapter: AgentAdapter): () => void {
  if (!isPipelineAgentId(adapter.id)) throw new Error("Invalid logical agent ID");
  if (registeredAgents.has(adapter.id)) throw new Error("Agent already registered: " + adapter.id);
  registeredAgents.set(adapter.id, adapter);
  return () => { if (registeredAgents.get(adapter.id) === adapter) registeredAgents.delete(adapter.id); };
}

/** Remote helpers must resolve locally, regardless of the caller's stage routes. */
export function getLocalAgent(id: PipelineAgentId, definitions?: Record<string, CliAgentDefinition>): AgentAdapter {
  if (!isPipelineAgentId(id)) throw new Error('Invalid logical agent ID');
  const registered = registeredAgents.get(id);
  if (registered) return registered;
  if (id === 'mock') throw new Error('No mock adapter registered by the consuming application');
  if (id === 'codex') return codexAdapter;
  if (id === 'copilot') return copilotAdapter;
  if (id === 'opencode') return opencodeAdapter;
  if (id === 'claude-code') return claudeCodeAdapter;
  if (id === 'pi') return piAdapter;
  const configured = definitions ?? configuredCliAgents();
  if (Object.hasOwn(configured, id)) return createCliAgentAdapter(id, configured[id]!);
  throw new Error(`Agent ${id} is not registered on this execution host`);
}

/** Host-local launch inspection for non-inference preflight; no definition crosses transport. */
export function resolveLocalAgentLaunch(id: PipelineAgentId, env: NodeJS.ProcessEnv = process.env) {
  const builtins: Record<string, { command: string; packages: string[] }> = {
    codex: { command: 'codex', packages: ['@openai/codex'] },
    copilot: { command: 'copilot', packages: ['@github/copilot'] },
    opencode: { command: 'opencode', packages: ['opencode-ai'] },
    'claude-code': { command: 'claude', packages: ['@anthropic-ai/claude-code'] },
    pi: { command: 'pi', packages: ['@earendil-works/pi-coding-agent', '@mariozechner/pi-coding-agent'] },
  };
  if (!isPipelineAgentId(id) || id === 'mock') throw new Error('Real logical agent ID required');
  if (Object.hasOwn(builtins, id)) {
    const definition = builtins[id]!;
    return resolveCliLaunch(definition.command, definition.packages, env);
  }
  const definitions = configuredCliAgents();
  if (!Object.hasOwn(definitions, id)) throw new Error(`Agent ${id} is not registered on this execution host`);
  const definition = definitions[id]!;
  const launch = resolveCliLaunch(definition.command, [], env);
  return { command: launch.command, prefixArgs: [...launch.prefixArgs, ...(definition.args ?? [])] };
}

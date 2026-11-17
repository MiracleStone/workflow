import type { AgentAdapter, AgentStage } from '../agentAdapter.js';
import { createRemoteAgentAdapter, remoteLaunchCommand, type RemoteAgentTarget } from './remoteAdapter.js';

export interface RemoteAgentConfiguration {
  targets: Record<string, RemoteAgentTarget>;
  stages: Partial<Record<AgentStage, string>>;
}

const stages = new Set<AgentStage>(['author', 'elevate', 'refine', 'dispatch', 'planning']);
function object(value: unknown): value is Record<string, unknown> { return !!value && typeof value === 'object' && !Array.isArray(value); }

/** Operator-owned configuration; neither a prompt nor a YAML proposal can grant remote access. */
export function parseRemoteAgentConfiguration(value: unknown): RemoteAgentConfiguration {
  if (!object(value) || !object(value.targets) || !object(value.stages)
    || Object.keys(value).some((key) => key !== 'targets' && key !== 'stages')) throw new Error('remoteAgents requires targets and stages objects');
  const targets: Record<string, RemoteAgentTarget> = {};
  for (const [name, raw] of Object.entries(value.targets)) {
    if (!/^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$/.test(name) || !object(raw)) throw new Error(`Invalid remote target: ${name}`);
    const common = ['type', 'includePaths', 'maxBytes', 'cancelGraceMs'];
    const allowed = raw.type === 'ssh' ? [...common, 'host', 'remoteCommand', 'sshCommand']
      : raw.type === 'agent-link' ? [...common, 'configFile', 'peerId', 'storeDir'] : [...common, 'command', 'args'];
    if (Object.keys(raw).some((key) => !allowed.includes(key))) throw new Error(`Unknown field in remote target ${name}`);
    if (raw.type === 'ssh') {
      if (typeof raw.host !== 'string' || typeof raw.remoteCommand !== 'string'
        || (raw.sshCommand !== undefined && (typeof raw.sshCommand !== 'string' || !raw.sshCommand.trim()))) throw new Error(`Invalid SSH target ${name}`);
    } else if (raw.type === 'agent-link') {
      if (typeof raw.configFile !== 'string' || !raw.configFile.trim() || typeof raw.peerId !== 'string'
        || (raw.storeDir !== undefined && (typeof raw.storeDir !== 'string' || !raw.storeDir.trim()))) throw new Error(`Invalid agent-link target ${name}`);
    } else if (raw.type === 'command') {
      if (typeof raw.command !== 'string' || !Array.isArray(raw.args) || raw.args.some((arg) => typeof arg !== 'string')) throw new Error(`Invalid command target ${name}`);
    } else throw new Error(`Remote target ${name} type must be ssh, command or agent-link`);
    if (raw.includePaths !== undefined && (!Array.isArray(raw.includePaths) || !raw.includePaths.length
      || raw.includePaths.some((entry) => typeof entry !== 'string' || !entry))) throw new Error(`Invalid includePaths for ${name}`);
    if (raw.maxBytes !== undefined && (!Number.isSafeInteger(raw.maxBytes) || Number(raw.maxBytes) < 1 || Number(raw.maxBytes) > 64 * 1024 * 1024)) throw new Error(`maxBytes for ${name} must be 1..67108864`);
    if (raw.cancelGraceMs !== undefined && (!Number.isSafeInteger(raw.cancelGraceMs) || Number(raw.cancelGraceMs) < 1 || Number(raw.cancelGraceMs) > 60_000)) throw new Error(`Invalid cancelGraceMs for ${name}`);
    const target = raw as unknown as RemoteAgentTarget;
    remoteLaunchCommand(target);
    targets[name] = target;
  }
  const routes: RemoteAgentConfiguration['stages'] = {};
  for (const [stage, name] of Object.entries(value.stages)) {
    if (!stages.has(stage as AgentStage) || typeof name !== 'string' || !Object.hasOwn(targets, name)) throw new Error(`Unknown stage or target in remote route ${stage}`);
    routes[stage as AgentStage] = name;
  }
  return { targets, stages: routes };
}

export function configuredRemoteAgents(): RemoteAgentConfiguration | undefined {
  const raw = process.env.NOMI_IDEA_PIPELINE_REMOTE_CONFIG;
  if (!raw) return undefined;
  return parseRemoteAgentConfiguration(JSON.parse(raw));
}

/** Backend/model resolution stays local; placement is selected independently for each invocation. */
export function routeAgent(local: AgentAdapter, configuration?: RemoteAgentConfiguration): AgentAdapter {
  if (local.id === 'mock') return local;
  return {
    id: local.id,
    async run(input) {
      const config = configuration ?? configuredRemoteAgents();
      const name = input.stage ? config?.stages[input.stage] : undefined;
      if (!name) return local.run(input);
      return createRemoteAgentAdapter({ agent: local.id, targetName: name, target: config!.targets[name]! }).run(input);
    },
  };
}

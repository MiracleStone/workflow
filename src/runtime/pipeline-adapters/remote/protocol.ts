import { isPipelineAgentId, validateAgentSelection, type AgentRunResult, type AgentStage, type PipelineAgentId } from '../agentAdapter.js';
import { validateSnapshot, type WorkspaceChange, type WorkspaceSnapshot } from './workspace.js';
import { validateCommandInvocation, type CommandInvocation } from './command.js';

export const REMOTE_AGENT_PROTOCOL = 1 as const;
/** A 64 MiB workspace expands to about 86 MiB as base64, plus its manifest. */
export const MAX_REMOTE_FRAME_BYTES = 96 * 1024 * 1024;

export interface RemoteAgentRequest {
  type: 'start';
  protocol: 1;
  requestId: string;
  agent: PipelineAgentId;
  prompt: string;
  timeoutMs: number;
  attempt: number;
  model?: string;
  stage?: AgentStage;
  snapshot: WorkspaceSnapshot;
  env?: Record<string, string>;
}

export interface RemoteAgentCancel {
  type: 'cancel';
  requestId: string;
}

/** Command and argv are part of the caller's locked workflow, not a backend enum. */
export interface RemoteCommandRequest {
  type: 'start-command';
  protocol: 1;
  requestId: string;
  command: CommandInvocation;
  timeoutMs: number;
  attempt: number;
  snapshot: WorkspaceSnapshot;
}

export type RemoteExecutionResult = AgentRunResult & { stdout?: string; stderr?: string };

export interface RemoteAgentProgressFrame {
  type: 'progress';
  protocol: 1;
  requestId: string;
  sequence: number;
  at: number;
  elapsedMs: number;
  state: 'preparing' | 'running' | 'collecting';
  message: string;
}

export interface RemoteAgentResultFrame {
  type: 'result';
  protocol: 1;
  requestId: string;
  sequence: number;
  baseSnapshotHash: string;
  result: RemoteExecutionResult;
  changes: WorkspaceChange[];
}

export type RemoteAgentControlFrame = RemoteAgentRequest | RemoteCommandRequest | RemoteAgentCancel;
export type RemoteAgentFrame = RemoteAgentProgressFrame | RemoteAgentResultFrame;

const STAGES = new Set<AgentStage>(['author', 'elevate', 'refine', 'dispatch', 'planning']);
const HASH = /^[a-f0-9]{64}$/;
const REQUEST_ID = /^[a-zA-Z0-9._:-]{1,128}$/;
const ENV_VALUES: Record<string, string[]> = {
  NOMI_IDEA_PIPELINE_AUTHOR_WORKER: ['1'],
  NOMI_IDEA_PIPELINE_SUBSCRIPTION_ONLY: ['1'],
};

function record(value: unknown, label: string): asserts value is Record<string, unknown> {
  if (!value || typeof value !== 'object' || Array.isArray(value)) throw new Error(`${label} must be an object`);
}

function keys(value: Record<string, unknown>, allowed: string[], label: string): void {
  if (Object.keys(value).some((key) => !allowed.includes(key))) throw new Error(`${label} contains an unknown field`);
}

function text(value: unknown, label: string, maximum: number, allowEmpty = false): asserts value is string {
  if (typeof value !== 'string' || value.length > maximum || (!allowEmpty && !value.trim())) {
    throw new Error(`${label} must be a bounded string`);
  }
}

function integer(value: unknown, label: string, minimum: number): asserts value is number {
  if (!Number.isSafeInteger(value) || (value as number) < minimum) throw new Error(`${label} must be an integer >= ${minimum}`);
}

function identity(value: Record<string, unknown>): void {
  if (value.protocol !== REMOTE_AGENT_PROTOCOL) throw new Error('Unsupported remote agent protocol');
  if (typeof value.requestId !== 'string' || !REQUEST_ID.test(value.requestId)) throw new Error('Invalid remote requestId');
}

/** Only behavior flags cross machines. Account credentials stay on each host. */
export function sanitizeRemoteEnvironment(env: NodeJS.ProcessEnv | undefined): Record<string, string> | undefined {
  if (!env) return undefined;
  const clean: Record<string, string> = {};
  for (const [name, allowed] of Object.entries(ENV_VALUES)) {
    const value = env[name];
    if (value !== undefined) {
      if (!allowed.includes(value)) throw new Error(`Invalid remote environment flag ${name}`);
      clean[name] = value;
    }
  }
  return Object.keys(clean).length ? clean : undefined;
}

export function parseRemoteAgentRequest(value: unknown): RemoteAgentRequest {
  record(value, 'Remote request');
  keys(value, ['type', 'protocol', 'requestId', 'agent', 'prompt', 'timeoutMs', 'attempt', 'model', 'stage', 'snapshot', 'env'], 'Remote request');
  identity(value);
  if (value.type !== 'start') throw new Error('Expected a remote start request');
  if (!isPipelineAgentId(value.agent)) throw new Error('Invalid remote agent ID');
  text(value.prompt, 'Remote prompt', 4 * 1024 * 1024);
  integer(value.timeoutMs, 'Remote timeoutMs', 0);
  integer(value.attempt, 'Remote attempt', 1);
  if (value.model !== undefined) text(value.model, 'Remote model', 1024);
  validateAgentSelection({ agent: value.agent, ...(value.model !== undefined ? { model: value.model } : {}) });
  if (value.stage !== undefined && !STAGES.has(value.stage as AgentStage)) throw new Error('Unknown remote agent stage');
  validateSnapshot(value.snapshot as WorkspaceSnapshot);
  if (value.env !== undefined) {
    record(value.env, 'Remote environment');
    for (const [name, flag] of Object.entries(value.env)) {
      if (typeof flag !== 'string' || !ENV_VALUES[name]?.includes(flag)) throw new Error(`Remote environment flag is not allowed: ${name}`);
    }
  }
  return value as unknown as RemoteAgentRequest;
}

export function parseRemoteCommandRequest(value: unknown): RemoteCommandRequest {
  record(value, 'Remote command request');
  keys(value, ['type', 'protocol', 'requestId', 'command', 'timeoutMs', 'attempt', 'snapshot'], 'Remote command request');
  identity(value);
  if (value.type !== 'start-command') throw new Error('Expected a remote command start request');
  integer(value.timeoutMs, 'Remote command timeoutMs', 0);
  if ((value.timeoutMs as number) > 24 * 60 * 60 * 1000) throw new Error('Remote command timeout exceeds one day');
  integer(value.attempt, 'Remote command attempt', 1);
  validateSnapshot(value.snapshot as WorkspaceSnapshot);
  const command = validateCommandInvocation(value.command);
  return { ...value, command } as unknown as RemoteCommandRequest;
}

export function parseRemoteControlFrame(value: unknown): RemoteAgentControlFrame {
  record(value, 'Remote control frame');
  if (value.type === 'start') return parseRemoteAgentRequest(value);
  if (value.type === 'start-command') return parseRemoteCommandRequest(value);
  keys(value, ['type', 'requestId'], 'Remote cancel request');
  if (value.type !== 'cancel' || typeof value.requestId !== 'string' || !REQUEST_ID.test(value.requestId)) {
    throw new Error('Invalid remote cancel request');
  }
  return value as unknown as RemoteAgentCancel;
}

function result(value: unknown): asserts value is RemoteExecutionResult {
  record(value, 'Remote result');
  keys(value, ['ok', 'exitCode', 'durationMs', 'summary', 'usage', 'cleanupPending', 'stdout', 'stderr'], 'Remote result');
  if (typeof value.ok !== 'boolean') throw new Error('Remote result.ok must be boolean');
  if (value.exitCode !== null) integer(value.exitCode, 'Remote result.exitCode', 0);
  if (typeof value.durationMs !== 'number' || !Number.isFinite(value.durationMs) || value.durationMs < 0) throw new Error('Invalid remote result duration');
  text(value.summary, 'Remote result summary', 64 * 1024, true);
  for (const stream of ['stdout', 'stderr']) {
    if (value[stream] !== undefined) text(value[stream], `Remote result ${stream}`, 8 * 1024 * 1024, true);
  }
  if (value.cleanupPending !== undefined && typeof value.cleanupPending !== 'boolean') throw new Error('Invalid remote cleanupPending flag');
  if (value.ok && value.cleanupPending) throw new Error('Remote success requires confirmed agent termination');
  if (value.usage !== undefined) {
    record(value.usage, 'Remote token usage');
    keys(value.usage, ['inputTokens', 'cachedInputTokens', 'outputTokens', 'reasoningOutputTokens'], 'Remote token usage');
    for (const name of ['inputTokens', 'cachedInputTokens', 'outputTokens', 'reasoningOutputTokens']) {
      if (value.usage[name] !== undefined) integer(value.usage[name], `Remote usage.${name}`, 0);
    }
  }
}

/** Workspace application separately verifies paths, bytes and before hashes. */
export function parseRemoteAgentFrame(value: unknown): RemoteAgentFrame {
  record(value, 'Remote agent frame');
  identity(value);
  integer(value.sequence, 'Remote sequence', 1);
  if (value.type === 'progress') {
    keys(value, ['type', 'protocol', 'requestId', 'sequence', 'at', 'elapsedMs', 'state', 'message'], 'Remote progress');
    integer(value.at, 'Remote timestamp', 0);
    integer(value.elapsedMs, 'Remote elapsedMs', 0);
    if (!['preparing', 'running', 'collecting'].includes(value.state as string)) throw new Error('Invalid remote progress state');
    text(value.message, 'Remote progress message', 16 * 1024, true);
  } else if (value.type === 'result') {
    keys(value, ['type', 'protocol', 'requestId', 'sequence', 'baseSnapshotHash', 'result', 'changes'], 'Remote terminal result');
    if (typeof value.baseSnapshotHash !== 'string' || !HASH.test(value.baseSnapshotHash)) throw new Error('Invalid remote base snapshot hash');
    result(value.result);
    if (!Array.isArray(value.changes) || value.changes.length > 100_000) throw new Error('Invalid remote workspace changes');
    for (const change of value.changes) {
      record(change, 'Remote workspace change');
      keys(change, ['path', 'beforeHash', 'file'], 'Remote workspace change');
      text(change.path, 'Remote changed path', 4096);
      if (change.beforeHash !== null && (typeof change.beforeHash !== 'string' || !HASH.test(change.beforeHash))) throw new Error('Invalid remote before hash');
      if (change.file !== null) {
        record(change.file, 'Remote changed file');
        keys(change.file, ['path', 'content', 'hash', 'executable'], 'Remote changed file');
        if (change.file.path !== change.path || typeof change.file.content !== 'string'
          || typeof change.file.hash !== 'string' || !HASH.test(change.file.hash)
          || (change.file.executable !== undefined && typeof change.file.executable !== 'boolean')) throw new Error('Invalid remote changed file');
      }
    }
  } else {
    throw new Error('Unknown remote agent frame');
  }
  return value as unknown as RemoteAgentFrame;
}

/**
 * Code-agent adapter contract.
 *
 * An adapter takes a fully-composed prompt and modifies the working tree.
 * It does NOT commit, push, or move idea files — that is the runner's job.
 * Adapters MAY use any tools they like (file edits, shell, search) inside
 * the repo, subject to the rules baked into `prompts/base.md`.
 */

/** Built-ins have structured terminal/usage parsers; other IDs resolve on the execution host. */
export type BuiltinCodeAgentId = 'codex' | 'copilot' | 'opencode' | 'claude-code' | 'pi';
/** A logical registry name, never an executable path or a shell command. */
export type CodeAgentId = string;

/** Includes the deterministic adapter used by `--dry-run`. */
export type PipelineAgentId = 'mock' | CodeAgentId;

export interface AgentSelection {
  agent: PipelineAgentId;
  model?: string;
}

export function isPipelineAgentId(value: unknown): value is PipelineAgentId {
  return typeof value === 'string' && /^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$/.test(value)
    && !['__proto__', 'prototype', 'constructor'].includes(value);
}

export function isCodeAgentId(value: unknown): value is CodeAgentId {
  return isPipelineAgentId(value) && value !== 'mock';
}

/** Selection is portable workflow input. CLI definitions and credentials stay host-local. */
export function validateAgentSelection(value: unknown): AgentSelection {
  if (!value || typeof value !== 'object' || Array.isArray(value)) throw new Error('Agent selection must be an object');
  const raw = value as Record<string, unknown>;
  if (Object.keys(raw).some(key => !['agent', 'model'].includes(key)) || !isPipelineAgentId(raw.agent)) {
    throw new Error('Agent selection requires a valid logical agent ID');
  }
  if (raw.model !== undefined && (typeof raw.model !== 'string' || !raw.model.trim()
    || raw.model.length > 1024 || raw.model.startsWith('-') || /[\x00-\x1f]/.test(raw.model))) {
    throw new Error('Agent model must be a bounded model identifier');
  }
  return { agent: raw.agent, ...(raw.model !== undefined ? { model: raw.model as string } : {}) };
}

/** Execution placement belongs to an agent invocation, not the workflow engine. */
export type AgentStage = 'author' | 'elevate' | 'refine' | 'dispatch' | 'planning';

export interface AgentTokenUsage {
  inputTokens?: number;
  cachedInputTokens?: number;
  outputTokens?: number;
  reasoningOutputTokens?: number;
}

export interface AgentProgressEvent {
  requestId: string;
  target: string;
  sequence: number;
  at: number;
  elapsedMs: number;
  state: 'preparing' | 'running' | 'collecting' | 'applying' | 'completed' | 'failed' | 'cancelled';
  message: string;
}

export interface AgentRunInput {
  /** Complete CLI stdout/stderr text in observed chunk order, independent of summary logs. */
  onOutput?: (event: AgentOutputChunk) => void;
  /** Full prompt text, already composed (base + idea + previous failure). */
  prompt: string;
  /** Repo root — the agent's cwd. */
  repoRoot: string;
  /** Hard wall-clock cap for this single invocation. */
  timeoutMs: number;
  /** Bumps when retrying; adapters can pass it through to underlying CLIs. */
  attempt: number;
  /** Append a line to the run log; pipes adapter chatter into ideas/in-progress/<id>.log. */
  log: (line: string) => void;
  /** Cancel signal from the runner. */
  signal?: AbortSignal;
  /** Optional model override passed to the underlying agent CLI (e.g. `--model gpt-4.1`). */
  model?: string;
  /** Extra environment variables applied only to the spawned agent process. */
  env?: NodeJS.ProcessEnv;
  /** Only explicitly routed stages may use a remote account. */
  stage?: AgentStage;
  /** Optional structured counterpart to the live log stream. Observer errors are ignored. */
  onProgress?: (event: AgentProgressEvent) => void;
  /** Remote snapshots have no Git administrative directory. */
  isolatedWorkspace?: boolean;
}

export interface AgentOutputChunk {
  stream: 'stdout' | 'stderr';
  text: string;
}

export interface AgentRunResult {
  ok: boolean;
  exitCode: number | null;
  durationMs: number;
  /** One-line summary for the run log. */
  summary: string;
  /** Present only when the underlying CLI reports usage. */
  usage?: AgentTokenUsage;
  /** Retained remote result when delivery cannot safely be applied locally. */
  artifactPath?: string;
  /** A process could not be confirmed stopped; retain its workspace for diagnosis. */
  cleanupPending?: boolean;
}

export interface AgentAdapter {
  readonly id: PipelineAgentId;
  run(input: AgentRunInput): Promise<AgentRunResult>;
}

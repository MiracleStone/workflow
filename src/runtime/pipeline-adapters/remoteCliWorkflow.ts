import path from 'node:path';

import { validateData, type DataSchema, type JsonObject, type WorkflowCapability } from '@nomi-ai/workflow';

import { MAX_COMMAND_INPUT_BYTES, MAX_COMMAND_OUTPUT_BYTES, validateCommandInvocation, type CommandInvocation, type CommandRunResult } from './remote/command.js';
import { createRemoteCommandAdapter, remoteLaunchCommand, type RemoteAgentTarget, type RemoteCommandRunInput } from './remote/remoteAdapter.js';

export interface RemoteCliWorkflowCapabilityOptions {
  id?: string;
  version?: string;
  /** Caller-owned checkout used to capture input and apply verified changes. */
  repoRoot: string;
  timeoutMs: number;
  unboundedExecution?: true;
  /** Operator configuration; workflow inputs cannot choose a connection or cwd. */
  target: RemoteAgentTarget;
  targetName?: string;
  /** One slot by default; use distinct resources for independently owned targets. */
  resource?: string;
  /** Trusted transport injection, also useful for offline command fixtures. */
  executeCommand?: (command: CommandInvocation, input: RemoteCommandRunInput) => Promise<CommandRunResult>;
}

const argumentSchema: DataSchema = { type: 'array', items: { type: 'string', maxLength: MAX_COMMAND_INPUT_BYTES } };

/**
 * A workflow locks an executable, literal argv and stdin. This capability has
 * no vendor/model registry and does not interpret shell text or CLI protocols.
 * Host credentials and installed executable aliases stay on the receiving host.
 */
export function createRemoteCliWorkflowCapability(options: RemoteCliWorkflowCapabilityOptions): WorkflowCapability {
  if (typeof options.repoRoot !== 'string' || !options.repoRoot.trim()) throw new Error('Remote command capability requires a repoRoot');
  if ((!options.unboundedExecution || options.timeoutMs !== 0) &&
      (!Number.isSafeInteger(options.timeoutMs) || options.timeoutMs < 1 || options.timeoutMs > 86_400_000)) {
    throw new Error('Remote command timeoutMs must be an integer from 1 to 86400000');
  }
  if (!options.target || typeof options.target !== 'object') throw new Error('Remote command capability requires an operator-owned target');
  const target = structuredClone(options.target);
  remoteLaunchCommand(target);
  const repoRoot = path.resolve(options.repoRoot), timeoutMs = options.timeoutMs;
  const targetName = options.targetName ?? 'remote';
  if (!targetName.trim() || targetName.length > 256) throw new Error('Remote command targetName must be a bounded nonempty string');
  const resource = options.resource ?? 'remote-cli';
  if (!resource.trim() || resource.length > 256) throw new Error('Remote command resource must be a bounded nonempty string');
  const executeCommand = options.executeCommand ?? createRemoteCommandAdapter({ target, targetName }).run;
  const input: DataSchema = {
    type: 'object', required: ['command'], additionalProperties: false,
    properties: {
      command: { type: 'string', minLength: 1, maxLength: 4096 },
      args: argumentSchema,
      extraArgs: argumentSchema,
      stdin: { type: 'string', maxLength: MAX_COMMAND_INPUT_BYTES },
    },
  };
  const output: DataSchema = {
    type: 'object', required: ['ok', 'exitCode', 'durationMs', 'summary', 'stdout', 'stderr'], additionalProperties: false,
    properties: {
      ok: { type: 'boolean', enum: [true] }, exitCode: { type: 'integer', enum: [0] },
      durationMs: { type: 'number', minimum: 0 }, summary: { type: 'string' },
      stdout: { type: 'string', maxLength: MAX_COMMAND_OUTPUT_BYTES },
      stderr: { type: 'string', maxLength: MAX_COMMAND_OUTPUT_BYTES },
    },
  };
  return {
    id: options.id ?? 'remote-cli', version: options.version ?? '1', nodeType: 'remote-cli',
    description: 'Execute the workflow-defined command remotely and return verified workspace changes and literal output',
    input, output, effects: ['process.execute', 'filesystem.write'], resource,
    async execute(value, context) {
      const errors = validateData(value, input, 'Remote command input');
      if (errors.length) throw new Error(errors.join('; '));
      const command = validateCommandInvocation({ command: value.command,
        args: [...(value.args as string[] ?? []), ...(value.extraArgs as string[] ?? [])],
        ...(value.stdin !== undefined ? { stdin: value.stdin } : {}),
      });
      context.signal?.throwIfAborted();
      const result = await executeCommand(command, {
        prompt: '', repoRoot, timeoutMs, attempt: context.attempt, operationId: context.operationId, signal: context.signal,
        log: message => context.emit({ type: 'command.log', target: targetName, message }),
        onProgress: event => context.emit({ ...event, type: 'command.progress' }),
      });
      context.signal?.throwIfAborted();
      if (!result.ok || result.exitCode !== 0 || result.cleanupPending) throw new Error(`Remote command failed: ${result.summary}`);
      const answer: JsonObject = { ok: true, exitCode: 0, durationMs: result.durationMs, summary: result.summary,
        stdout: result.stdout, stderr: result.stderr };
      const outputErrors = validateData(answer, output, 'Remote command output');
      if (outputErrors.length || Buffer.byteLength(result.stdout) + Buffer.byteLength(result.stderr) > MAX_COMMAND_OUTPUT_BYTES) {
        throw new Error(`Invalid remote command output: ${outputErrors.join('; ') || 'output exceeds byte limit'}`);
      }
      return answer;
    },
  };
}

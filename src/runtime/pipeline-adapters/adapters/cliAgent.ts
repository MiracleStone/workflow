import { spawn } from 'node:child_process';
import { captureAgentOutput } from './outputCapture.js';
import { StringDecoder } from 'node:string_decoder';

import { isCodeAgentId, validateAgentSelection, type AgentAdapter, type CodeAgentId } from '../agentAdapter.js';
import { resolveCliLaunch } from './cliTransport.js';
import { agentProcessSpawnOptions, controlAgentProcess } from './processControl.js';

/** Operator-owned launch definition. Generic text CLIs explicitly use exit-code success. */
export interface CliAgentDefinition {
  command: string;
  args?: string[];
  prompt?: 'stdin' | 'argument';
  promptArgs?: string[];
  modelArgs?: string[];
}

const BUILTINS = new Set(['mock', 'codex', 'copilot', 'opencode', 'claude-code', 'pi']);
function argv(value: unknown, label: string): string[] {
  if (!Array.isArray(value) || value.length > 64 || value.some(arg => typeof arg !== 'string'
    || arg.length > 4096 || /[\x00\r\n]/.test(arg))) throw new Error(`Invalid CLI agent ${label}`);
  return [...value];
}

export function validateCliAgentDefinition(value: unknown): CliAgentDefinition {
  if (!value || typeof value !== 'object' || Array.isArray(value)) throw new Error('CLI agent definition must be an object');
  const raw = value as Record<string, unknown>;
  if (Object.keys(raw).some(key => !['command', 'args', 'prompt', 'promptArgs', 'modelArgs'].includes(key))
    || typeof raw.command !== 'string' || !raw.command.trim() || raw.command.length > 4096
    || /[\x00\r\n]/.test(raw.command)) throw new Error('Invalid CLI agent launch definition');
  if (raw.prompt !== undefined && (typeof raw.prompt !== 'string' || !['stdin', 'argument'].includes(raw.prompt))) throw new Error('CLI agent prompt must be stdin or argument');
  if (raw.promptArgs !== undefined && raw.prompt !== 'argument') throw new Error('promptArgs require argument prompt transport');
  return { command: raw.command, args: raw.args === undefined ? [] : argv(raw.args, 'args'),
    prompt: raw.prompt as CliAgentDefinition['prompt'] ?? 'stdin',
    ...(raw.promptArgs !== undefined ? { promptArgs: argv(raw.promptArgs, 'promptArgs') } : {}),
    ...(raw.modelArgs !== undefined ? { modelArgs: argv(raw.modelArgs, 'modelArgs') } : {}) };
}

/** Configured only on the machine that owns the CLI; workflow input cannot register commands. */
export function parseCliAgentConfiguration(value: unknown): Record<CodeAgentId, CliAgentDefinition> {
  if (!value || typeof value !== 'object' || Array.isArray(value)) throw new Error('CLI agents must be an object keyed by logical ID');
  const entries = Object.entries(value);
  if (entries.length > 64) throw new Error('Too many CLI agent definitions');
  return Object.fromEntries(entries.map(([id, definition]) => {
    if (!isCodeAgentId(id) || BUILTINS.has(id)) throw new Error(`Invalid or reserved CLI agent ID: ${id}`);
    return [id, validateCliAgentDefinition(definition)];
  }));
}

export function configuredCliAgents(): Record<CodeAgentId, CliAgentDefinition> {
  const raw = process.env.NOMI_IDEA_PIPELINE_CLI_AGENTS;
  return raw ? parseCliAgentConfiguration(JSON.parse(raw)) : {};
}

export function createCliAgentAdapter(id: CodeAgentId, definition: CliAgentDefinition): AgentAdapter {
  if (!isCodeAgentId(id)) throw new Error('Invalid logical CLI agent ID');
  const config = validateCliAgentDefinition(definition);
  return { id, async run(input) {
    const started = Date.now();
    validateAgentSelection({ agent: id, ...(input.model !== undefined ? { model: input.model } : {}) });
    if (input.signal?.aborted) return { ok: false, exitCode: null, durationMs: 0, summary: `${id} cancelled before spawn` };
    if (input.model && !config.modelArgs?.length) throw new Error(`CLI agent ${id} has no configured model arguments`);
    const launch = resolveCliLaunch(config.command, [], { ...process.env, ...input.env });
    const args = [...launch.prefixArgs, ...config.args!,
      ...(input.model ? [...config.modelArgs!, input.model] : []),
      ...(config.prompt === 'argument' ? [...(config.promptArgs ?? []), input.prompt] : [])];
    input.log(`[${id}] starting CLI (success contract: exit-code)`);
    const child = spawn(launch.command, args, { ...agentProcessSpawnOptions(), cwd: input.repoRoot,
      env: { ...process.env, ...input.env, NO_COLOR: '1', FORCE_COLOR: '0' }, shell: false, stdio: ['pipe', 'pipe', 'pipe'] });
    const capture = captureAgentOutput(child, input.onOutput);
    const observe = (stream: NodeJS.ReadableStream | null, label: string) => {
      const decoder = new StringDecoder('utf8');
      let pending = '';
      const consume = (text: string) => {
        pending += text;
        let newline;
        while ((newline = pending.indexOf('\n')) >= 0) {
          input.log(`[${id}/${label}] ${pending.slice(0, newline).replace(/\r$/, '').slice(0, 16 * 1024)}`);
          pending = pending.slice(newline + 1);
        }
        if (pending.length > 16 * 1024) { input.log(`[${id}/${label}] ${pending.slice(0, 16 * 1024)}`); pending = ''; }
      };
      stream?.on('data', (chunk: Buffer) => consume(decoder.write(chunk)));
      stream?.once('end', () => { consume(decoder.end()); if (pending) input.log(`[${id}/${label}] ${pending}`); });
    };
    observe(child.stdout, 'stdout'); observe(child.stderr, 'stderr');
    let stdinError: Error | undefined;
    child.stdin?.on('error', error => { stdinError = error; });
    child.stdin?.end(config.prompt === 'stdin' ? input.prompt : undefined);
    const control = controlAgentProcess(child, { signal: input.signal, timeoutMs: input.timeoutMs,
      onStop: reason => input.log(`[${id}] ${reason}; stopping CLI process tree`) });
    const exit = await control.closed;
    const error = capture.error ?? exit.terminationError ?? exit.spawnError ?? stdinError;
    const ok = exit.exitCode === 0 && !exit.stopReason && !error;
    return { ok, exitCode: exit.exitCode, durationMs: Date.now() - started,
      summary: error ? `${id} failed: ${error.message}` : `${id} ${exit.stopReason ?? `exited with code ${exit.exitCode}`}`,
      ...(exit.terminationError ? { cleanupPending: true } : {}) };
  } };
}

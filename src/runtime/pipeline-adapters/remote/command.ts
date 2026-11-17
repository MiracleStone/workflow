import { spawn } from 'node:child_process';
import { StringDecoder } from 'node:string_decoder';

import type { AgentRunInput, AgentRunResult } from '../agentAdapter.js';
import { oneLine, resolveCliLaunch } from '../adapters/cliTransport.js';
import { agentProcessSpawnOptions, controlAgentProcess } from '../adapters/processControl.js';

export interface CommandInvocation {
  command: string;
  args: string[];
  /** Literal pipe data. No prompt/model interpolation or shell interpretation. */
  stdin?: string;
}

export interface CommandRunResult extends AgentRunResult {
  stdout: string;
  stderr: string;
}

/** Installed entrypoints are operator-owned host configuration, never model selection. */
export interface HostCommandAlias {
  command: string;
  prefixArgs?: string[];
  npmPackages?: string[];
}

export interface WorkspaceCommandOptions {
  aliases?: Record<string, HostCommandAlias>;
  /** Shared stdout/stderr byte budget; can only reduce the default 8 MiB. */
  maxOutputBytes?: number;
  /** Stream long lines in bounded, complete UTF-8 fragments. */
  maxLogLineBytes?: number;
}

export const MAX_COMMAND_INPUT_BYTES = 8 * 1024 * 1024;
export const MAX_COMMAND_OUTPUT_BYTES = 8 * 1024 * 1024;
export const MAX_COMMAND_LOG_LINE_BYTES = 16 * 1024;

function object(value: unknown): value is Record<string, unknown> {
  return !!value && typeof value === 'object' && !Array.isArray(value);
}

function commandName(value: unknown): value is string {
  return typeof value === 'string' && !!value.trim() && Buffer.byteLength(value) <= 4096 && !/[\x00\r\n]/.test(value);
}

function copyArgs(value: unknown): string[] {
  if (!Array.isArray(value) || value.length > 256 || value.some(arg => typeof arg !== 'string' || arg.includes('\0'))
    || value.reduce((size, arg: string) => size + Buffer.byteLength(arg), 0) > MAX_COMMAND_INPUT_BYTES) {
    throw new Error('Command args must be bounded literal strings without NUL');
  }
  return [...value] as string[];
}

/** Validate the portable invocation and copy argv so caller mutation cannot alter it. */
export function validateCommandInvocation(value: unknown): CommandInvocation {
  if (!object(value) || Object.keys(value).some(key => !['command', 'args', 'stdin'].includes(key))
    || !commandName(value.command)) throw new Error('Command invocation requires a bounded executable and args');
  const args = copyArgs(value.args);
  if (value.stdin !== undefined && (typeof value.stdin !== 'string' || Buffer.byteLength(value.stdin) > MAX_COMMAND_INPUT_BYTES)) {
    throw new Error('Command stdin must be a bounded literal string');
  }
  return { command: value.command, args, ...(value.stdin !== undefined ? { stdin: value.stdin as string } : {}) };
}

export function validateHostCommandAliases(value: unknown): Record<string, HostCommandAlias> {
  if (!object(value) || Object.keys(value).length > 64) throw new Error('Host command aliases must be a bounded object');
  return Object.fromEntries(Object.entries(value).map(([name, entry]) => {
    if (!/^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$/.test(name) || ['__proto__', 'prototype', 'constructor'].includes(name)
      || !object(entry) || Object.keys(entry).some(key => !['command', 'prefixArgs', 'npmPackages'].includes(key))
      || !commandName(entry.command)) throw new Error('Invalid host command alias');
    const packages = entry.npmPackages;
    if (packages !== undefined && (!Array.isArray(packages) || packages.length > 16 || packages.some(pkg =>
      typeof pkg !== 'string' || !/^(?:@[a-z0-9][a-z0-9._-]*\/)?[a-z0-9][a-z0-9._-]*$/.test(pkg)
      || pkg.length > 214 || pkg.split('/').some(part => ['.', '..'].includes(part))))) throw new Error('Invalid host npm package aliases');
    return [name, { command: entry.command,
      ...(entry.prefixArgs !== undefined ? { prefixArgs: copyArgs(entry.prefixArgs) } : {}),
      ...(packages !== undefined ? { npmPackages: [...packages] as string[] } : {}) }];
  }));
}

/** Only the receiving host's environment defines installed npm/native aliases. */
export function configuredCommandAliases(env: NodeJS.ProcessEnv = process.env): Record<string, HostCommandAlias> {
  const raw = env.NOMI_REMOTE_COMMAND_ALIASES;
  if (!raw) return {};
  if (Buffer.byteLength(raw) > 1024 * 1024) throw new Error('Host command alias configuration exceeds size limit');
  return validateHostCommandAliases(JSON.parse(raw));
}

function boundedNumber(value: number | undefined, fallback: number, maximum: number, minimum = 1): number {
  const actual = value ?? fallback;
  if (!Number.isSafeInteger(actual) || actual < minimum || actual > maximum) throw new Error('Invalid command output limit');
  return actual;
}

/** Return a UTF-16 offset that keeps the prefix within bytes and whole codepoints. */
function prefixOffset(text: string, maximumBytes: number): number {
  let end = Math.min(text.length, maximumBytes);
  while (Buffer.byteLength(text.slice(0, end)) > maximumBytes) {
    end = Math.max(1, Math.floor(end * maximumBytes / Buffer.byteLength(text.slice(0, end))));
  }
  if (end < text.length && /[\uD800-\uDBFF]/.test(text[end - 1] ?? '')) end--;
  return end;
}

/**
 * Execute one explicit command in input.repoRoot. That directory is prepared by
 * the caller; cwd and shell:false are not an OS sandbox for the command's tools.
 * Completion is exit-code based. This layer does not infer model token usage.
 */
export async function runWorkspaceCommand(
  invocation: CommandInvocation,
  input: AgentRunInput,
  options: WorkspaceCommandOptions = {},
): Promise<CommandRunResult> {
  const started = Date.now();
  const failed = (reason: string): CommandRunResult => ({ ok: false, exitCode: null, durationMs: Date.now() - started,
    summary: `command failed: ${oneLine(reason)}`, stdout: '', stderr: '' });
  if (input.signal?.aborted) return failed('cancelled before spawn');
  let command: CommandInvocation, aliases: Record<string, HostCommandAlias>, maxOutputBytes: number, maxLogLineBytes: number;
  try {
    command = validateCommandInvocation(invocation);
    aliases = options.aliases === undefined ? configuredCommandAliases() : validateHostCommandAliases(options.aliases);
    maxOutputBytes = boundedNumber(options.maxOutputBytes, MAX_COMMAND_OUTPUT_BYTES, MAX_COMMAND_OUTPUT_BYTES);
    maxLogLineBytes = boundedNumber(options.maxLogLineBytes, MAX_COMMAND_LOG_LINE_BYTES, MAX_COMMAND_LOG_LINE_BYTES, 4);
    if (!Number.isSafeInteger(input.timeoutMs) || input.timeoutMs < 0) throw new Error('Command timeout must be a nonnegative integer');
  } catch (error) { return failed((error as Error).message); }
  const env = { ...process.env, ...input.env, NO_COLOR: '1', FORCE_COLOR: '0' };
  const alias = Object.hasOwn(aliases, command.command) ? aliases[command.command] : undefined;
  let child;
  try {
    const launch = resolveCliLaunch(alias?.command ?? command.command, alias?.npmPackages ?? [], env);
    child = spawn(launch.command, [...launch.prefixArgs, ...(alias?.prefixArgs ?? []), ...command.args], {
      ...agentProcessSpawnOptions(), cwd: input.repoRoot, env, shell: false, stdio: ['pipe', 'pipe', 'pipe'],
    });
  } catch (error) { return failed(`unable to spawn executable: ${(error as Error).message}`); }

  const abort = new AbortController(), onAbort = () => abort.abort();
  input.signal?.addEventListener('abort', onAbort, { once: true });
  if (input.signal?.aborted) onAbort();
  let ioError: string | undefined, outputBytes = 0, outputExceeded = false;
  const stopForError = (reason: string) => { ioError ??= reason; abort.abort(); };
  const log = (line: string) => {
    try { input.log(line); } catch { stopForError('command log observer failed'); }
  };
  const control = controlAgentProcess(child, { signal: abort.signal, timeoutMs: input.timeoutMs,
    onStop: reason => log(`[command] ${reason}; stopping owned process tree`) });
  const observe = (stream: NodeJS.ReadableStream | null, label: 'stdout' | 'stderr') => {
    const decoder = new StringDecoder('utf8'), parts: string[] = [];
    let pending = '', ended = false;
    const drainLogs = () => {
      while (pending) {
        const newline = pending.indexOf('\n');
        const line = newline >= 0 ? pending.slice(0, newline).replace(/\r$/, '') : pending;
        if (Buffer.byteLength(line) > maxLogLineBytes) {
          const offset = prefixOffset(line, maxLogLineBytes);
          log(`[command/${label}] ${pending.slice(0, offset)}`); pending = pending.slice(offset);
        } else if (newline >= 0) {
          log(`[command/${label}] ${line}`); pending = pending.slice(newline + 1);
        } else break;
      }
    };
    const consume = (text: string) => { if (text) { parts.push(text); pending += text; drainLogs(); } };
    stream?.on('data', (chunk: Buffer | string) => {
      if (ended || outputExceeded) return; // Keep draining the child without retaining more data.
      const bytes = typeof chunk === 'string' ? Buffer.from(chunk) : chunk;
      const available = Math.max(0, maxOutputBytes - outputBytes);
      const accepted = bytes.subarray(0, available);
      outputBytes += accepted.length; consume(decoder.write(accepted));
      if (bytes.length > available) { outputExceeded = true; stopForError(`command output exceeds ${maxOutputBytes} byte limit`); }
    });
    const finish = () => {
      if (ended) return;
      ended = true;
      // An overflow cutoff may leave half a Unicode character. Drop that
      // incomplete character rather than invent a replacement in the evidence.
      if (!outputExceeded) consume(decoder.end());
      if (pending) { log(`[command/${label}] ${pending.replace(/\r$/, '')}`); pending = ''; }
    };
    stream?.once('end', finish);
    stream?.on('error', () => stopForError(`command ${label} stream failed`));
    return { finish, value: () => parts.join('') };
  };
  const stdout = observe(child.stdout, 'stdout'), stderr = observe(child.stderr, 'stderr');
  child.stdin?.on('error', error => stopForError(`command stdin failed: ${error.message}`));
  try { child.stdin?.end(command.stdin ?? '', 'utf8'); } catch (error) { stopForError(`command stdin failed: ${(error as Error).message}`); }
  const exit = await control.closed;
  input.signal?.removeEventListener('abort', onAbort);
  stdout.finish(); stderr.finish();
  const failure = exit.terminationError?.message ?? exit.spawnError?.message ?? ioError
    ?? (exit.stopReason === 'timeout' ? `timeout after ${input.timeoutMs}ms` : exit.stopReason);
  const ok = exit.exitCode === 0 && !failure;
  return { ok, exitCode: exit.exitCode, durationMs: Date.now() - started,
    summary: ok ? 'command completed with exit code 0' : `command failed (exit=${exit.exitCode}${failure ? `, ${oneLine(failure)}` : ''})`,
    stdout: stdout.value(), stderr: stderr.value(), ...(exit.terminationError ? { cleanupPending: true } : {}) };
}

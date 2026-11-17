import { fileURLToPath } from 'node:url';
import { spawn } from 'node:child_process';
import { createHash, randomUUID } from 'node:crypto';
import fs from 'node:fs';
import path from 'node:path';

import type { AgentAdapter, AgentProgressEvent, AgentRunInput, AgentRunResult, PipelineAgentId } from '../agentAdapter.js';
import { MAX_REMOTE_FRAME_BYTES, parseRemoteAgentFrame, sanitizeRemoteEnvironment, type RemoteAgentRequest, type RemoteAgentResultFrame, type RemoteCommandRequest, type RemoteExecutionResult } from './protocol.js';
import { applyWorkspaceChanges, captureWorkspace } from './workspace.js';
import { validateCommandInvocation, type CommandInvocation, type CommandRunResult } from './command.js';

interface RemoteTargetOptions {
  /** Select the context to transfer; omitted means Git files plus non-ignored new files. */
  includePaths?: string[];
  maxBytes?: number;
  cancelGraceMs?: number;
}

export type RemoteAgentTarget = RemoteTargetOptions & (
  | { type: 'ssh'; host: string; remoteCommand: string; sshCommand?: string }
  | { type: 'command'; command: string; args: string[] }
  | { type: 'agent-link'; configFile: string; peerId: string; storeDir?: string }
);

export interface RemoteAgentAdapterOptions {
  agent: PipelineAgentId;
  targetName: string;
  target: RemoteAgentTarget;
}

export interface RemoteCommandAdapterOptions {
  targetName: string;
  target: RemoteAgentTarget;
}

export interface RemoteCommandRunInput extends AgentRunInput {
  /** Stable workflow operation identity; the same attempt can replay its saved result. */
  operationId?: string;
}

function proxyEntrypoint(): string {
  return fileURLToPath(new URL('./command-proxy.js', import.meta.url));
}

/** Only the operator's fixed launcher is placed in SSH's remote shell command. Task data uses stdin. */
export function remoteLaunchCommand(target: RemoteAgentTarget): { command: string; args: string[] } {
  if (target.type === 'agent-link') {
    if (!target.configFile.trim() || !/^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$/.test(target.peerId)
      || (target.storeDir !== undefined && !target.storeDir.trim())) throw new Error('Invalid agent-link target');
    return { command: process.execPath, args: [proxyEntrypoint(), '--config', path.resolve(target.configFile), '--peer', target.peerId,
      ...(target.storeDir ? ['--store-root', path.resolve(target.storeDir)] : [])] };
  }
  if (target.type === 'command') {
    if (!target.command.trim() || /[\r\n\0]/.test(target.command) || !Array.isArray(target.args)
      || target.args.some((arg) => typeof arg !== 'string' || arg.includes('\0'))) throw new Error('Invalid remote command target');
    return { command: target.command, args: [...target.args] };
  }
  if (!/^[A-Za-z0-9_][A-Za-z0-9_.@:-]*$/.test(target.host) || !target.remoteCommand.trim()
    || /[\r\n\0]/.test(target.remoteCommand)) throw new Error('Invalid SSH target or fixed remote command');
  return { command: target.sshCommand ?? 'ssh', args: [
    '-T', '-o', 'BatchMode=yes', '-o', 'StrictHostKeyChecking=yes', '-o', 'ConnectTimeout=15',
    target.host, target.remoteCommand,
  ] };
}

function detail(error: unknown): string { return error instanceof Error ? error.message : String(error); }

/** One invocation delegates one agent stage; workflow state, validation and delivery remain local. */
export function createRemoteAgentAdapter(options: RemoteAgentAdapterOptions): AgentAdapter {
  return createRemoteStageAdapter(options);
}

/** One generic command stage, transported with the same snapshot and cancellation contract. */
export function createRemoteCommandAdapter(options: RemoteCommandAdapterOptions) {
  return { async run(command: CommandInvocation, input: RemoteCommandRunInput): Promise<CommandRunResult> {
    if (input.operationId !== undefined && (typeof input.operationId !== 'string' || !input.operationId || input.operationId.length > 4096)) {
      throw new Error('Remote command operationId must be a bounded nonempty string');
    }
    const requestId = input.operationId === undefined ? undefined : `command-${createHash('sha256')
      .update(JSON.stringify([input.operationId, input.attempt])).digest('hex')}`;
    const result = await createRemoteStageAdapter(options, validateCommandInvocation(command), requestId).run(input);
    return { ...result, stdout: result.stdout ?? '', stderr: result.stderr ?? '' };
  } };
}

function createRemoteStageAdapter(options: RemoteCommandAdapterOptions & { agent?: PipelineAgentId }, command?: CommandInvocation, stableRequestId?: string) {
  const launcher = remoteLaunchCommand(options.target);
  const graceMs = options.target.cancelGraceMs ?? 5_000;
  if (!Number.isSafeInteger(graceMs) || graceMs < 1 || graceMs > 60_000) throw new Error('cancelGraceMs must be an integer from 1 to 60000');
  return {
    id: options.agent ?? 'remote-command',
    async run(input: Parameters<AgentAdapter['run']>[0]): Promise<RemoteExecutionResult> {
      const started = Date.now();
      const requestId = stableRequestId ?? randomUUID();
      let sequence = 0;
      const emit = (state: AgentProgressEvent['state'], message: string, at = Date.now(), elapsedMs = at - started) => {
        const event: AgentProgressEvent = { requestId, target: options.targetName, sequence, at, elapsedMs, state, message };
        input.log(`[remote:${options.targetName}] ${state} (${Math.round(elapsedMs / 1000)}s): ${message}`);
        try { input.onProgress?.(event); } catch { /* Observers cannot determine execution success. */ }
      };
      const failure = (summary: string): AgentRunResult => ({ ok: false, exitCode: null, durationMs: Date.now() - started, summary });
      if (input.signal?.aborted) return failure('remote call cancelled before launch');
      if (!Number.isSafeInteger(input.timeoutMs) || input.timeoutMs < 0) return failure('remote timeoutMs must be a nonnegative integer');
      emit('preparing', 'capturing stage input');
      let snapshot: ReturnType<typeof captureWorkspace>;
      let wire: string;
      try {
        snapshot = captureWorkspace(input.repoRoot, options.target);
        const common = {
          protocol: 1 as const, requestId,
          timeoutMs: input.timeoutMs, attempt: input.attempt, snapshot,
        };
        const request: RemoteAgentRequest | RemoteCommandRequest = command ? {
          ...common, type: 'start-command', command,
        } : {
          ...common, type: 'start', agent: options.agent!, prompt: input.prompt,
          ...(input.model ? { model: input.model } : {}), ...(input.stage ? { stage: input.stage } : {}),
          env: sanitizeRemoteEnvironment(input.env),
        };
        wire = `${JSON.stringify(request)}\n`;
        if (Buffer.byteLength(wire) > MAX_REMOTE_FRAME_BYTES) throw new Error('Remote request exceeds protocol frame limit; narrow includePaths');
      } catch (error) { emit('failed', detail(error)); return failure(detail(error)); }
      if (input.signal?.aborted || (input.timeoutMs > 0 && Date.now() - started >= input.timeoutMs)) return failure('remote call cancelled or timed out while preparing input');

      return await new Promise<RemoteExecutionResult>((resolve) => {
        const child = spawn(launcher.command, launcher.args, { cwd: input.repoRoot, shell: false, stdio: ['pipe', 'pipe', 'pipe'] });
        let terminal: RemoteAgentResultFrame | undefined;
        let error: string | undefined;
        let cancellation: string | undefined;
        let settled = false;
        let graceTimer: ReturnType<typeof setTimeout> | undefined;
        let killTimer: ReturnType<typeof setTimeout> | undefined;
        let frameBytes = 0;
        let frameParts: Buffer[] = [];
        const timeout = input.timeoutMs > 0 ? setTimeout(() => cancel(`timeout after ${input.timeoutMs}ms`), Math.max(1, input.timeoutMs - (Date.now() - started))) : undefined;

        const retain = (value: RemoteAgentResultFrame): string | undefined => {
          try {
            // Caller data stays in this task's existing ignored cache, never in the Git index.
            const directory = path.join(input.repoRoot, '.cache', 'remote-agent-results');
            for (const segment of [path.join(input.repoRoot, '.cache'), directory]) {
              if (fs.existsSync(segment) && (!fs.lstatSync(segment).isDirectory() || fs.lstatSync(segment).isSymbolicLink())) throw new Error('Result artifact directory must be a real directory');
            }
            fs.mkdirSync(directory, { recursive: true });
            const realRoot = fs.realpathSync(input.repoRoot);
            const realDirectory = fs.realpathSync(directory);
            const relative = path.relative(realRoot, realDirectory);
            if (relative.startsWith('..') || path.isAbsolute(relative)) throw new Error('Result artifact directory escapes workspace');
            const file = path.join(directory, `${requestId}.json`);
            fs.writeFileSync(file, `${JSON.stringify(value)}\n`, { flag: 'wx' });
            return file;
          } catch (cause) { input.log(`[remote:${options.targetName}] could not preserve returned edits: ${detail(cause)}`); return undefined; }
        };
        const finish = (result: RemoteExecutionResult) => {
          if (settled) return;
          settled = true;
          clearTimeout(timeout); clearTimeout(graceTimer); clearTimeout(killTimer);
          input.signal?.removeEventListener('abort', onAbort);
          frameParts = [];
          sequence++;
          emit(result.ok ? 'completed' : cancellation ? 'cancelled' : 'failed', result.summary);
          resolve(result);
        };
        const cancel = (reason: string) => {
          if (cancellation || settled) return;
          cancellation = reason;
          input.log(`[remote:${options.targetName}] requesting cancellation: ${reason}`);
          child.stdin?.write(`${JSON.stringify({ type: 'cancel', requestId })}\n`, () => {});
          graceTimer = setTimeout(() => {
            error ??= 'remote cancellation was not confirmed before transport shutdown';
            child.kill('SIGTERM');
            killTimer = setTimeout(() => {
              child.kill('SIGKILL');
              killTimer = setTimeout(() => {
                child.stdin?.destroy(); child.stdout?.destroy(); child.stderr?.destroy();
                child.unref();
                finish({ ...failure(`${reason}; ${error}; remote agent termination is unconfirmed`), cleanupPending: true });
              }, 1_000);
            }, 1_000);
          }, graceMs);
        };
        const onAbort = () => cancel('caller cancelled');
        const protocolFailure = (cause: unknown) => { error ??= detail(cause); cancel('remote protocol failed'); };
        input.signal?.addEventListener('abort', onAbort, { once: true });
        if (input.signal?.aborted) onAbort();

        const consume = (line: Buffer) => {
          if (settled || error) return;
          try {
            if (!line.length) throw new Error('Empty remote protocol frame');
            const frame = parseRemoteAgentFrame(JSON.parse(line.toString('utf8')));
            if (frame.requestId !== requestId || frame.sequence !== sequence + 1) throw new Error('Remote call identity or event sequence mismatch');
            if (terminal) throw new Error('Remote sent data after its terminal result');
            sequence = frame.sequence;
            if (frame.type === 'progress') emit(frame.state, frame.message, frame.at, frame.elapsedMs);
            else {
              if (frame.baseSnapshotHash !== snapshot.hash) throw new Error('Remote result does not match the stage input snapshot');
              terminal = frame;
              child.stdin?.end();
            }
          } catch (cause) { protocolFailure(cause); }
        };
        child.stdout?.on('data', (chunk: Buffer) => {
          if (settled || error) return;
          let offset = 0;
          while (offset < chunk.length) {
            const newline = chunk.indexOf(10, offset);
            const end = newline < 0 ? chunk.length : newline;
            const part = chunk.subarray(offset, end);
            frameBytes += part.length;
            if (frameBytes > MAX_REMOTE_FRAME_BYTES) { protocolFailure(new Error('Remote output frame exceeds protocol limit')); return; }
            frameParts.push(part);
            if (newline < 0) break;
            consume(Buffer.concat(frameParts, frameBytes));
            frameParts = []; frameBytes = 0; offset = newline + 1;
          }
        });
        child.stderr?.on('data', (chunk: Buffer) => {
          // stderr is diagnostic only; it never substitutes for a protocol result.
          input.log(`[remote:${options.targetName}] transport: ${chunk.toString('utf8').slice(0, 2_000).trim()}`);
        });
        child.stdin?.on('error', (cause) => { if (!terminal && !settled) protocolFailure(cause); });
        child.on('error', (cause) => finish(failure(`could not launch remote transport: ${detail(cause)}`)));
        child.on('close', (code) => {
          if (settled) return;
          if (frameBytes) error ??= 'Remote output ended with an incomplete protocol frame';
          if (cancellation || error || !terminal || (code !== 0 && !(code === 1 && !terminal.result.ok))) {
            const artifactPath = terminal?.changes.length ? retain(terminal) : undefined;
            const cleanupPending = !terminal || terminal.result.cleanupPending === true;
            const message = error ?? cancellation ?? (!terminal ? 'Remote disconnected without a complete result' : `Remote transport exited ${code}`);
            finish({ ...failure(`${message}${cleanupPending ? '; remote agent termination is unconfirmed' : ''}`), exitCode: code,
              ...(cleanupPending ? { cleanupPending: true } : {}), ...(terminal?.result.usage ? { usage: terminal.result.usage } : {}),
              ...(artifactPath ? { artifactPath } : {}) });
            return;
          }
          if (!terminal.result.ok) {
            const artifactPath = terminal.changes.length ? retain(terminal) : undefined;
            finish({ ...terminal.result, durationMs: Date.now() - started, ...(artifactPath ? { artifactPath } : {}) });
            return;
          }
          try {
            input.signal?.throwIfAborted();
            sequence++;
            emit('applying', `checking and applying ${terminal.changes.length} file changes`);
            applyWorkspaceChanges(input.repoRoot, snapshot, terminal.changes);
            finish({ ...terminal.result, durationMs: Date.now() - started });
          } catch (cause) {
            const artifactPath = retain(terminal);
            finish({ ...failure(`remote result retained; local application rejected: ${detail(cause)}`), ...(artifactPath ? { artifactPath } : {}) });
          }
        });
        // Keep stdin open during the call so cancel frames and disconnect detection work.
        child.stdin?.write(wire, (cause) => { if (cause) protocolFailure(cause); });
      });
    },
  };
}

import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import type { Readable, Writable } from 'node:stream';

import type { AgentAdapter, AgentRunInput, PipelineAgentId } from '../agentAdapter.js';
import { getLocalAgent } from '../adapters/local.js';
import {
  MAX_REMOTE_FRAME_BYTES, parseRemoteAgentFrame, parseRemoteControlFrame,
  type RemoteAgentFrame, type RemoteAgentProgressFrame, type RemoteAgentRequest, type RemoteCommandRequest, type RemoteExecutionResult,
} from './protocol.js';
import { runWorkspaceCommand, type CommandInvocation, type CommandRunResult } from './command.js';
import { diffWorkspace, materializeWorkspace, type WorkspaceChange } from './workspace.js';

export interface RemoteAgentStdioOptions {
  input?: Readable;
  output?: Writable;
  workspaceRoot?: string;
  adapterFor?: (id: PipelineAgentId) => AgentAdapter;
  commandRunner?: (command: CommandInvocation, input: AgentRunInput) => Promise<CommandRunResult>;
  heartbeatMs?: number;
}

function errorMessage(error: unknown): string { return error instanceof Error ? error.message : String(error); }

/** One invocation per process. Only NDJSON protocol frames are written to output. */
export async function runRemoteAgentStdio(options: RemoteAgentStdioOptions = {}): Promise<number> {
  const input = options.input ?? process.stdin;
  const output = options.output ?? process.stdout;
  const heartbeatMs = options.heartbeatMs ?? 1000;
  if (!Number.isSafeInteger(heartbeatMs) || heartbeatMs < 1) throw new Error('Remote heartbeatMs must be a positive integer');
  const controller = new AbortController();
  let request: RemoteAgentRequest | RemoteCommandRequest | undefined;
  let requestId = 'invalid-request';
  let baseSnapshotHash = '0'.repeat(64);
  let startedAt = Date.now();
  let sequence = 0;
  let terminal = false;
  let failure: Error | undefined;
  let outputFailure: Error | undefined;
  let directory: string | undefined;
  let retainWorkspace = false;
  let heartbeat: NodeJS.Timeout | undefined;
  let timeout: NodeJS.Timeout | undefined;
  let writeQueue = Promise.resolve();
  let queuedOutputBytes = 0;
  let pending: Buffer[] = [];
  let pendingBytes = 0;
  let receiveClosed = false;
  let resolveStart!: () => void;
  const startReceived = new Promise<void>((resolve) => { resolveStart = resolve; });

  const fail = (error: unknown): void => {
    failure ??= error instanceof Error ? error : new Error(errorMessage(error));
    if (!controller.signal.aborted) controller.abort(failure);
    resolveStart();
  };
  const processSignals = new Map<NodeJS.Signals, () => void>();
  if (options.input === undefined || options.input === process.stdin) {
    for (const signal of ['SIGINT', 'SIGTERM', 'SIGHUP'] as const) {
      const handler = () => { if (!terminal) fail(new Error(`Remote helper received ${signal}; cancelling agent`)); };
      processSignals.set(signal, handler);
      process.on(signal, handler);
    }
  }
  const onOutputError = (error: Error): void => { outputFailure ??= error; fail(error); };
  output.on('error', onOutputError);

  const writeFrame = (frame: RemoteAgentFrame): Promise<void> => {
    const encoded = `${JSON.stringify(frame)}\n`;
    const bytes = Buffer.byteLength(encoded);
    if (bytes > MAX_REMOTE_FRAME_BYTES) throw new Error('Remote output frame exceeds size limit');
    if (frame.type === 'progress' && queuedOutputBytes + bytes > 4 * 1024 * 1024) throw new Error('Remote progress output exceeded the bounded transport queue');
    queuedOutputBytes += bytes;
    const operation = writeQueue.then(() => new Promise<void>((resolve, reject) => {
      if (outputFailure) { reject(outputFailure); return; }
      output.write(encoded, (error) => error ? reject(error) : resolve());
    }));
    writeQueue = operation.catch((error) => { onOutputError(error instanceof Error ? error : new Error(String(error))); })
      .finally(() => { queuedOutputBytes -= bytes; });
    return operation;
  };
  const progress = (state: RemoteAgentProgressFrame['state'], message: string): void => {
    if (terminal || outputFailure || failure) return;
    const now = Date.now();
    try {
      const operation = writeFrame({ type: 'progress', protocol: 1, requestId, sequence: sequence + 1,
        at: now, elapsedMs: Math.max(0, now - startedAt), state, message: message.slice(0, 16 * 1024) });
      sequence++;
      void operation.catch(fail);
    } catch (error) { fail(error); }
  };

  const receiveLine = (line: Buffer): void => {
    if (terminal || receiveClosed || failure) return;
    if (!line.toString('utf8').trim()) return;
    try {
      const raw: unknown = JSON.parse(line.toString('utf8'));
      if (!request && raw && typeof raw === 'object' && 'requestId' in raw
        && typeof raw.requestId === 'string' && /^[a-zA-Z0-9._:-]{1,128}$/.test(raw.requestId)) requestId = raw.requestId;
      const frame = parseRemoteControlFrame(raw);
      if (frame.type === 'start' || frame.type === 'start-command') {
        if (request) throw new Error('Remote helper accepts exactly one start request');
        request = frame;
        requestId = frame.requestId;
        baseSnapshotHash = frame.snapshot.hash;
        startedAt = Date.now();
        if (frame.timeoutMs > 0) timeout = setTimeout(() => fail(new Error(`Remote agent timeout after ${frame.timeoutMs}ms`)), frame.timeoutMs);
        resolveStart();
      } else {
        if (!request || frame.requestId !== request.requestId) throw new Error('Remote cancel does not match the active request');
        fail(new Error('Remote agent cancelled by caller'));
      }
    } catch (error) { fail(new Error(`Invalid remote input: ${errorMessage(error)}`)); }
  };
  const onData = (chunk: Buffer | string): void => {
    if (receiveClosed || terminal || failure) return;
    const bytes = typeof chunk === 'string' ? Buffer.from(chunk) : chunk;
    let offset = 0;
    while (offset < bytes.length) {
      const newline = bytes.indexOf(10, offset);
      const end = newline < 0 ? bytes.length : newline;
      const part = bytes.subarray(offset, end);
      if (pendingBytes + part.length > MAX_REMOTE_FRAME_BYTES) {
        pending = [];
        pendingBytes = 0;
        fail(new Error('Remote input frame exceeds size limit'));
        return;
      }
      if (part.length) { pending.push(part); pendingBytes += part.length; }
      if (newline < 0) break;
      const line = pending.length === 1 ? pending[0]! : Buffer.concat(pending, pendingBytes);
      pending = [];
      pendingBytes = 0;
      receiveLine(line);
      if (failure || terminal) return;
      offset = newline + 1;
    }
  };
  const onEnd = (): void => {
    if (receiveClosed || terminal) return;
    receiveClosed = true;
    pending = [];
    pendingBytes = 0;
    fail(new Error(request ? 'Remote input disconnected; cancelling agent' : 'Remote input ended before a start request'));
  };
  const onInputError = (error: Error): void => fail(new Error(`Remote input failed: ${error.message}`));
  input.on('data', onData);
  input.on('end', onEnd);
  input.on('close', onEnd);
  input.on('error', onInputError);
  if (input.readableEnded || input.destroyed) onEnd();

  let result: RemoteExecutionResult = { ok: false, exitCode: null, durationMs: 0, summary: 'Remote execution did not start' };
  let changes: WorkspaceChange[] = [];
  try {
    await startReceived;
    if (failure) throw failure;
    if (!request) throw new Error('Remote helper did not receive a start request');
    progress('preparing', 'Preparing isolated remote workspace');
    const root = path.resolve(options.workspaceRoot ?? os.tmpdir());
    fs.mkdirSync(root, { recursive: true });
    directory = fs.mkdtempSync(path.join(root, 'nomi-remote-agent-'));
    materializeWorkspace(directory, request.snapshot);
    controller.signal.throwIfAborted();
    progress('running', `Running ${request.type === 'start-command' ? request.command.command : request.agent} on this machine`);
    heartbeat = setInterval(() => progress('running', 'Remote agent is still running'), heartbeatMs);
    const runInput: AgentRunInput = {
      prompt: [
        'This is one remote Agent stage controlled by the caller workflow.',
        'Your current working directory is an isolated snapshot of the caller workspace. Resolve caller workspace paths relative to this directory; caller absolute filesystem paths are not accessible here.',
        'Modify only the supplied workspace for the requested stage. Do not commit, push, open a PR, or advance the workflow lifecycle. The caller collects your changes and owns authoritative validation and delivery.',
        'Do not install dependencies or run builds merely to prepare this remote stage. Use tools only when the requested task requires them.',
        '', 'Original stage prompt:', request.type === 'start' ? request.prompt : '',
      ].join('\n'),
      repoRoot: directory, timeoutMs: request.timeoutMs, attempt: request.attempt,
      ...(request.type === 'start' ? { model: request.model, stage: request.stage, env: request.env } : {}), signal: controller.signal,
      isolatedWorkspace: true,
      log: (line) => progress('running', line),
    };
    result = request.type === 'start-command'
      ? await (options.commandRunner ?? runWorkspaceCommand)(request.command, runInput)
      : await (options.adapterFor ?? getLocalAgent)(request.agent).run(runInput);
    // A timed-out process tree can remain alive even after its adapter returns.
    // Its workspace must not be inspected or removed while it may still write.
    retainWorkspace = result.cleanupPending === true;
    if (heartbeat) { clearInterval(heartbeat); heartbeat = undefined; }
    controller.signal.throwIfAborted();
    if (retainWorkspace) {
      result = { ...result, ok: false,
        summary: `${result.summary}; remote workspace retained because process termination is unconfirmed: ${directory}`.slice(0, 64 * 1024) };
    } else {
      progress('collecting', 'Collecting remote workspace changes');
      changes = diffWorkspace(directory, request.snapshot);
    }
    // Validate adapter results before accepting a terminal protocol frame.
    const frame = { type: 'result' as const, protocol: 1 as const, requestId, sequence: sequence + 1,
      baseSnapshotHash, result, changes };
    parseRemoteAgentFrame(frame);
    if (Buffer.byteLength(JSON.stringify(frame)) + 1 > MAX_REMOTE_FRAME_BYTES) throw new Error('Remote output frame exceeds size limit');
    if (failure) throw failure;
  } catch (error) {
    result = { ok: false, exitCode: null, durationMs: Math.max(0, Date.now() - startedAt),
      ...(result.usage ? { usage: result.usage } : {}),
      ...(result.stdout !== undefined ? { stdout: result.stdout } : {}),
      ...(result.stderr !== undefined ? { stderr: result.stderr } : {}),
      ...(retainWorkspace ? { cleanupPending: true } : {}),
      summary: `${errorMessage(failure ?? error)}${retainWorkspace ? `; remote workspace retained because process termination is unconfirmed: ${directory}` : ''}`.slice(0, 64 * 1024) };
    changes = [];
  } finally {
    if (heartbeat) clearInterval(heartbeat);
    if (timeout) clearTimeout(timeout);
    if (directory && !retainWorkspace) {
      try { fs.rmSync(directory, { recursive: true, force: true }); }
      catch (error) {
        result = { ok: false, exitCode: null, durationMs: Math.max(0, Date.now() - startedAt),
          summary: `Remote workspace cleanup failed: ${errorMessage(error)}`.slice(0, 64 * 1024) };
        changes = [];
      }
    }
    terminal = true;
    try {
      await writeFrame({ type: 'result', protocol: 1, requestId, sequence: ++sequence, baseSnapshotHash, result, changes });
      await writeQueue;
    } catch { /* A disconnected caller cannot receive a terminal frame. */ }
    input.removeListener('data', onData);
    input.removeListener('end', onEnd);
    input.removeListener('close', onEnd);
    input.removeListener('error', onInputError);
    output.removeListener('error', onOutputError);
    for (const [signal, handler] of processSignals) process.removeListener(signal, handler);
  }
  return result.ok && !outputFailure ? 0 : 1;
}

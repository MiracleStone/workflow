import { createHash, randomUUID } from 'node:crypto';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { PassThrough, Writable } from 'node:stream';

import { WorkflowConflictError } from '@nomi-ai/workflow';
import { FileWorkflowStore } from '@nomi-ai/workflow/node';

import { runWorkspaceCommand, validateCommandInvocation, type CommandInvocation, type CommandRunResult } from './command.js';
import { createRemoteCommandAdapter, remoteLaunchCommand, type RemoteAgentTarget, type RemoteCommandRunInput } from './remoteAdapter.js';
import { parseRemoteAgentFrame, type RemoteAgentResultFrame } from './protocol.js';
import { runRemoteAgentStdio } from './stdio.js';
import { applyWorkspaceChanges, captureWorkspace, diffWorkspace, materializeWorkspace } from './workspace.js';

export type FleetTargetStatus = 'offline' | 'ready' | 'busy' | 'unknown';
export interface FleetCommandTarget {
  deviceId?: string;
  name?: string;
  target: RemoteAgentTarget;
  status?: FleetTargetStatus;
  lastSeenAt?: number | null;
}
export interface FleetRunnerConfiguration {
  target?: RemoteAgentTarget;
  targets?: FleetCommandTarget[];
  /** Trusted local fleet administration URL, never a public pairing URL. */
  fleetURL?: string;
  devices?: string[];
  fallback?: 'local' | 'wait' | 'error';
  waitMs?: number;
  freshMs?: number;
  pollMs?: number;
  preflight?: CommandInvocation;
  /** Use the same operator-owned snapshot selection on every target and local fallback. */
  workspace?: { includePaths?: string[]; maxBytes?: number };
}
export interface FleetCommandRouterOptions {
  /** Host-wide state; all workflows on this controller must share this root. */
  reservationRoot?: string;
  fetchTargets?: (signal?: AbortSignal) => Promise<FleetCommandTarget[]>;
  executeRemote?: (target: FleetCommandTarget, command: CommandInvocation, input: RemoteCommandRunInput) => Promise<CommandRunResult>;
  executeLocal?: (command: CommandInvocation, input: RemoteCommandRunInput) => Promise<CommandRunResult>;
  unboundedLocalWorkspace?: true;
}

const statusNames = new Set<FleetTargetStatus>(['offline', 'ready', 'busy', 'unknown']);
function digest(value: string): string { return createHash('sha256').update(value).digest('hex'); }
function message(error: unknown): string { return error instanceof Error ? error.message : String(error); }
function conflict(error: unknown): boolean {
  // The core and /node package entrypoints have separate bundled class identities.
  return error instanceof WorkflowConflictError || (error instanceof Error && error.name === 'WorkflowConflictError');
}
function object(value: unknown): value is Record<string, unknown> { return !!value && typeof value === 'object' && !Array.isArray(value); }
function bounded(value: number | undefined, fallback: number, ceiling: number): number {
  const result = value ?? fallback;
  if (!Number.isSafeInteger(result) || result < 1 || result > ceiling) throw new Error('Invalid fleet timing limit');
  return result;
}

/** A paired peer retains its controller slot when the public tunnel address changes. */
export function fleetTargetKey(candidate: FleetCommandTarget): string {
  const target = candidate.target;
  if (target.type === 'agent-link') {
    const raw: unknown = JSON.parse(fs.readFileSync(target.configFile, 'utf8'));
    if (!object(raw) || typeof raw.url !== 'string') throw new Error('Fleet controller config requires a URL');
    new URL(raw.url);
    return digest(JSON.stringify(['agent-link', target.peerId]));
  }
  return digest(JSON.stringify(target.type === 'ssh' ? ['ssh', target.sshCommand ?? 'ssh', target.host]
    : ['command', target.command, target.args]));
}

function loopbackURL(value: string): URL {
  const url = new URL(value);
  if (url.protocol !== 'http:' || !['localhost', '127.0.0.1', '[::1]'].includes(url.hostname)
    || url.username || url.password || url.search || url.hash || !['', '/'].includes(url.pathname)) {
    throw new Error('Fleet URL must be a plain HTTP loopback administration origin');
  }
  return url;
}

/** Reads credentials only from the fleet's trusted, CSRF-protected loopback endpoint. */
export async function fetchFleetTargets(fleetURL: string, devices: string[] = [], signal?: AbortSignal): Promise<FleetCommandTarget[]> {
  const base = loopbackURL(fleetURL);
  const timeout = AbortSignal.timeout(5000);
  const requestSignal = signal ? AbortSignal.any([signal, timeout]) : timeout;
  const session = await fetch(new URL('/api/session', base), { signal: requestSignal, redirect: 'error' });
  if (!session.ok) throw new Error(`Fleet session returned HTTP ${session.status}`);
  const auth: unknown = await session.json();
  if (!object(auth) || typeof auth.csrf !== 'string' || !auth.csrf || auth.csrf.length > 4096) throw new Error('Invalid fleet session');
  const response = await fetch(new URL('/api/targets', base), { signal: requestSignal, redirect: 'error',
    headers: { 'X-Nomi-CSRF': auth.csrf } });
  if (!response.ok) throw new Error(`Fleet targets returned HTTP ${response.status}`);
  const body: unknown = await response.json();
  if (!object(body) || !Array.isArray(body.targets) || body.targets.length > 1000) throw new Error('Invalid fleet target catalog');
  const targets = body.targets.map((entry): FleetCommandTarget => {
    if (!object(entry) || typeof entry.deviceId !== 'string' || typeof entry.name !== 'string'
      || typeof entry.peerId !== 'string' || typeof entry.controllerConfigFile !== 'string'
      || !statusNames.has(entry.status as FleetTargetStatus)
      || (entry.lastSeenAt !== null && (!Number.isSafeInteger(entry.lastSeenAt) || Number(entry.lastSeenAt) < 0))) {
      throw new Error('Invalid fleet target entry');
    }
    const configFile = path.resolve(entry.controllerConfigFile);
    return { deviceId: entry.deviceId, name: entry.name, status: entry.status as FleetTargetStatus, lastSeenAt: entry.lastSeenAt as number | null,
      target: { type: 'agent-link', configFile, peerId: entry.peerId, storeDir: path.join(path.dirname(configFile), 'command-controller') } };
  });
  if (!devices.length) return targets;
  const selected: FleetCommandTarget[] = [];
  for (const selector of devices) {
    const matches = targets.filter(target => target.deviceId === selector || target.name === selector);
    if (matches.length > 1) throw new Error(`Fleet device selector is ambiguous: ${selector}`);
    if (matches[0] && !selected.some(target => target.deviceId === matches[0]!.deviceId)) selected.push(matches[0]);
  }
  return selected;
}

function pause(ms: number, signal?: AbortSignal): Promise<void> {
  signal?.throwIfAborted();
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => { signal?.removeEventListener('abort', abort); resolve(); }, ms);
    const abort = () => { clearTimeout(timer); reject(signal?.reason ?? new Error('Fleet wait cancelled')); };
    signal?.addEventListener('abort', abort, { once: true });
    if (signal?.aborted) abort();
  });
}

/** Local fallback uses the same isolated snapshot, verified diff and cancellation contract. */
export async function runLocalIsolatedCommand(command: CommandInvocation, input: RemoteCommandRunInput,
  workspace: FleetRunnerConfiguration['workspace'] = {}): Promise<CommandRunResult> {
  const snapshot = captureWorkspace(input.repoRoot, workspace);
  const requestId = `local-${randomUUID()}`, incoming = new PassThrough();
  let terminal: RemoteAgentResultFrame | undefined, pending = '';
  const output = new Writable({ write(chunk: Buffer, _encoding, callback) {
    try {
      pending += chunk.toString('utf8');
      let newline: number;
      while ((newline = pending.indexOf('\n')) >= 0) {
        const frame = parseRemoteAgentFrame(JSON.parse(pending.slice(0, newline))); pending = pending.slice(newline + 1);
        if (frame.requestId !== requestId) throw new Error('Local command identity mismatch');
        if (frame.type === 'result') { terminal = frame; incoming.end(); }
        else {
          input.log(`[local] ${frame.state}: ${frame.message}`);
          input.onProgress?.({ requestId, target: 'local', sequence: frame.sequence, at: frame.at,
            elapsedMs: frame.elapsedMs, state: frame.state, message: frame.message });
        }
      }
      callback();
    } catch (error) { callback(error instanceof Error ? error : new Error(String(error))); }
  } });
  const cancel = () => incoming.write(`${JSON.stringify({ type: 'cancel', requestId })}\n`);
  try {
    const execution = runRemoteAgentStdio({ input: incoming, output });
    incoming.write(`${JSON.stringify({ type: 'start-command', protocol: 1, requestId, command: validateCommandInvocation(command),
      timeoutMs: input.timeoutMs, attempt: input.attempt, snapshot })}\n`);
    input.signal?.addEventListener('abort', cancel, { once: true });
    if (input.signal?.aborted) cancel();
    await execution;
    if (!terminal) throw new Error('Local isolated command did not confirm a result');
    if (terminal.result.ok && !input.signal?.aborted) {
      try { applyWorkspaceChanges(input.repoRoot, snapshot, terminal.changes); }
      catch (error) { return { ...terminal.result, ok: false, summary: `Local result application rejected: ${message(error)}`,
        stdout: terminal.result.stdout ?? '', stderr: terminal.result.stderr ?? '' }; }
    }
    return { ...terminal.result, stdout: terminal.result.stdout ?? '', stderr: terminal.result.stderr ?? '' };
  } finally { input.signal?.removeEventListener('abort', cancel); incoming.destroy(); output.destroy(); }
}

async function runUnboundedLocalCommand(command: CommandInvocation, input: RemoteCommandRunInput,
  includePaths: string[] | undefined): Promise<CommandRunResult> {
  input.signal?.throwIfAborted();
  const snapshot = captureWorkspace(input.repoRoot, { includePaths, maxBytes: null });
  const directory = fs.mkdtempSync(path.join(os.tmpdir(), 'nomi-local-workflow-'));
  let retain = false;
  try {
    materializeWorkspace(directory, snapshot, null);
    input.signal?.throwIfAborted();
    retain = true;
    const result = await runWorkspaceCommand(command, { ...input, repoRoot: directory, isolatedWorkspace: true });
    retain = result.cleanupPending === true;
    if (retain) return { ...result, summary: `${result.summary}; isolated workspace retained: ${directory}` };
    if (!result.ok) return result;
    if (input.signal?.aborted) return { ...result, ok: false, summary: 'Local command cancelled before result application' };
    try {
      const changes = diffWorkspace(directory, snapshot, null);
      input.signal?.throwIfAborted();
      applyWorkspaceChanges(input.repoRoot, snapshot, changes, { maxBytes: null });
      return result;
    } catch (error) {
      return { ...result, ok: false, summary: `Local result application rejected: ${message(error)}` };
    }
  } finally {
    if (!retain) fs.rmSync(directory, { recursive: true, force: true });
  }
}

/** Select before invocation; an invoked command is never moved or repeated automatically. */
export function createFleetCommandRouter(configuration: FleetRunnerConfiguration, options: FleetCommandRouterOptions = {}) {
  const config = structuredClone(configuration);
  if ([config.target !== undefined, config.targets !== undefined, config.fleetURL !== undefined].filter(Boolean).length > 1) throw new Error('Choose one target, targets, or fleetURL');
  if (config.fallback !== undefined && !['local', 'wait', 'error'].includes(config.fallback)) throw new Error('Invalid remote fallback');
  if (config.devices !== undefined && (!Array.isArray(config.devices) || config.devices.some(item => typeof item !== 'string' || !item.trim()))) throw new Error('Invalid fleet selectors');
  if (config.fleetURL) loopbackURL(config.fleetURL);
  const staticTargets = config.target ? [{ target: config.target }] : config.targets ?? [];
  for (const target of staticTargets) {
    remoteLaunchCommand(target.target);
    if (target.status !== undefined && !statusNames.has(target.status)) throw new Error('Invalid target status');
  }
  if (config.preflight) config.preflight = validateCommandInvocation(config.preflight);
  if (config.workspace && (Object.keys(config.workspace).some(key => !['includePaths', 'maxBytes'].includes(key))
    || (config.workspace.includePaths !== undefined && (!Array.isArray(config.workspace.includePaths) || !config.workspace.includePaths.length
      || config.workspace.includePaths.some(value => typeof value !== 'string' || !value.trim())))
    || (config.workspace.maxBytes !== undefined && (!Number.isSafeInteger(config.workspace.maxBytes) || config.workspace.maxBytes < 1 || config.workspace.maxBytes > 64 * 1024 * 1024)))) throw new Error('Invalid fleet workspace selection');
  const waitMs = bounded(config.waitMs, 120000, 86_400_000), freshMs = bounded(config.freshMs, 30000, 3600000), pollMs = bounded(config.pollMs, 250, 60000);
  const store = new FileWorkflowStore(options.reservationRoot ?? process.env.NOMI_REMOTE_FLEET_STATE_DIR ?? path.join(os.homedir(), '.nomi', 'remote-cli'));
  const localSelection = config.workspace ?? (config.target ? { includePaths: config.target.includePaths, maxBytes: config.target.maxBytes }
    : staticTargets[0] ? { includePaths: staticTargets[0].target.includePaths, maxBytes: staticTargets[0].target.maxBytes } : {});
  const local = options.executeLocal ?? ((command, input) => options.unboundedLocalWorkspace
    ? runUnboundedLocalCommand(command, input, localSelection.includePaths)
    : runLocalIsolatedCommand(command, input, localSelection));
  const remote = options.executeRemote ?? ((target, command, input) => createRemoteCommandAdapter({ target: target.target,
    targetName: target.name ?? target.deviceId ?? 'remote' }).run(command, input));
  const list = options.fetchTargets ?? (config.fleetURL ? signal => fetchFleetTargets(config.fleetURL!, config.devices, signal) : async () => staticTargets);
  const run = async (command: CommandInvocation, input: RemoteCommandRunInput): Promise<CommandRunResult> => {
    command = validateCommandInvocation(command);
    const started = Date.now(), deadline = started + Math.min(waitMs, input.timeoutMs || waitMs);
    const operation = input.operationId ?? `untracked-${randomUUID()}`, operationKey = `routing/operations/${digest(operation)}`;
    const previous = (await store.read(operationKey))?.value;
    if (object(previous) && ['unknown', 'invoking'].includes(String(previous.state))) {
      return { ok: false, exitCode: null, durationMs: 0,
        summary: 'Previous invocation cleanup is unknown; automatic retry or fallback is blocked', cleanupPending: true, stdout: '', stderr: '' };
    }
    const commandHash = digest(JSON.stringify(command));
    if (object(previous) && previous.state === 'completed' && object(previous.result)
      && (previous.result.ok === true || input.attempt <= Number(previous.attempt))) {
      if (previous.commandHash !== commandHash) throw new Error('Workflow operation was already invoked with a different command');
      return previous.result as unknown as CommandRunResult;
    }
    const save = async (documentKey: string, value: import('@nomi-ai/workflow').JsonObject) => {
      const current = await store.read(documentKey);
      await store.compareAndSwap(documentKey, current?.revision ?? null, value);
    };
    let selected: FleetCommandTarget | undefined, key: string | undefined, release: (() => void) | undefined;
    let waitingAnnounced = false, discoveryError: string | undefined;
    for (;;) {
      input.signal?.throwIfAborted();
      let candidates: FleetCommandTarget[];
      try { candidates = await list(input.signal); discoveryError = undefined; }
      catch (error) {
        input.signal?.throwIfAborted();
        if (discoveryError !== message(error)) input.log(`Fleet unavailable: ${message(error)}`);
        discoveryError = message(error); candidates = [];
      }
      let busy = false;
      for (const original of candidates) {
        const candidate = config.workspace ? { ...original, target: { ...original.target, ...config.workspace } } : original;
        const state = candidate.status ?? 'ready';
        const fresh = candidate.lastSeenAt === undefined || (candidate.lastSeenAt !== null && Date.now() - candidate.lastSeenAt <= freshMs);
        if (!fresh || state === 'offline' || state === 'unknown') continue;
        if (state === 'busy') { busy = true; continue; }
        const candidateKey = fleetTargetKey(candidate);
        if (await store.read(`routing/quarantine/${candidateKey}`)) {
          if (!waitingAnnounced) input.log(`Remote target ${candidate.name ?? candidate.deviceId ?? candidate.target.type} is quarantined until prior cleanup is confirmed`);
          continue;
        }
        try { release = await store.acquireRun(`device-${candidateKey}`); }
        catch (error) {
          if (!conflict(error)) throw error;
          busy = true; continue;
        }
        try {
          const unfinished = (await store.read(`routing/devices/${candidateKey}`))?.value;
          if (object(unfinished) && unfinished.state === 'invoking') {
            await save(`routing/quarantine/${candidateKey}`, { ...unfinished, state: 'unknown', reason: 'Controller stopped before recording confirmed cleanup' });
            release(); release = undefined; continue;
          }
        } catch (error) { release?.(); release = undefined; throw error; }
        selected = candidate; key = candidateKey; break;
      }
      if (selected) break;
      if ((!busy && config.fallback !== 'wait') || Date.now() >= deadline) {
        if ((config.fallback ?? 'local') === 'local') {
          input.log('No available remote target; executing locally in an isolated snapshot');
          input.signal?.throwIfAborted();
          const remaining = input.timeoutMs > 0 ? input.timeoutMs - (Date.now() - started) : 0;
          if (input.timeoutMs > 0 && remaining <= 0) return { ok: false, exitCode: null, durationMs: Date.now() - started,
            summary: 'Remote CLI deadline elapsed while waiting for a target', stdout: '', stderr: '' };
          await save(operationKey, { state: 'invoking', operationId: operation, attempt: input.attempt, target: 'local', at: Date.now() });
          try {
            const result = await local(command, { ...input, timeoutMs: remaining });
            await save(operationKey, { state: result.cleanupPending ? 'unknown' : 'completed', operationId: operation,
              attempt: input.attempt, target: 'local', at: Date.now(), commandHash, result: result as unknown as import('@nomi-ai/workflow').JsonValue });
            return result;
          } catch (error) {
            await save(operationKey, { state: 'unknown', operationId: operation, attempt: input.attempt, target: 'local', at: Date.now(), reason: message(error) });
            throw error;
          }
        }
        return { ok: false, exitCode: null, durationMs: Date.now() - started, summary: 'No ready remote CLI target before the wait deadline', stdout: '', stderr: '' };
      }
      if (!waitingAnnounced) input.log('Waiting for an available remote CLI target');
      waitingAnnounced = true;
      await pause(Math.min(pollMs, Math.max(1, deadline - Date.now())), input.signal);
    }
    const quarantine = async (reason: string) => {
      const record = { state: 'unknown', operationId: operation, attempt: input.attempt, deviceKey: key!, reason, at: Date.now() };
      for (const documentKey of [operationKey, `routing/quarantine/${key!}`]) {
        await save(documentKey, record);
      }
    };
    let invoked = false;
    try {
      input.signal?.throwIfAborted();
      const remaining = input.timeoutMs > 0 ? Math.max(1, input.timeoutMs - (Date.now() - started)) : input.timeoutMs;
      const executionInput = { ...input, timeoutMs: remaining };
      input.log(`Selected remote CLI target: ${selected.name ?? selected.deviceId ?? selected.target.type}`);
      const invoking = { state: 'invoking', operationId: operation, attempt: input.attempt, deviceKey: key!, pid: process.pid, at: Date.now() };
      await save(operationKey, invoking);
      await save(`routing/devices/${key!}`, invoking);
      invoked = true;
      if (config.preflight) {
        const result = await remote(selected, config.preflight, { ...executionInput, operationId: `${operation}:preflight` });
        if (result.cleanupPending) await quarantine(result.summary);
        if (!result.ok || result.cleanupPending) {
          if (!result.cleanupPending) {
            await save(operationKey, { ...invoking, state: 'completed', commandHash, result: result as unknown as import('@nomi-ai/workflow').JsonValue });
            await save(`routing/devices/${key!}`, { ...invoking, state: 'completed' });
          }
          return result;
        }
      }
      if (input.signal?.aborted || (input.timeoutMs > 0 && Date.now() - started >= input.timeoutMs)) {
        const stopped: CommandRunResult = { ok: false, exitCode: null, durationMs: Date.now() - started,
          summary: 'Task cancelled or its deadline elapsed before command invocation', stdout: '', stderr: '' };
        await save(operationKey, { ...invoking, state: 'completed', commandHash, result: stopped as unknown as import('@nomi-ai/workflow').JsonValue });
        await save(`routing/devices/${key!}`, { ...invoking, state: 'completed' });
        return stopped;
      }
      const result = await remote(selected, command, { ...executionInput,
        timeoutMs: input.timeoutMs > 0 ? Math.max(1, input.timeoutMs - (Date.now() - started)) : 0 });
      if (result.cleanupPending) await quarantine(result.summary);
      else {
        await save(operationKey, { ...invoking, state: 'completed', commandHash, result: result as unknown as import('@nomi-ai/workflow').JsonValue });
        await save(`routing/devices/${key!}`, { ...invoking, state: 'completed' });
      }
      return result;
    } catch (error) {
      if (invoked) await quarantine(message(error));
      throw error;
    } finally { release?.(); }
  };
  return { async run(command: CommandInvocation, input: RemoteCommandRunInput): Promise<CommandRunResult> {
    const operationId = input.operationId ?? `untracked-${randomUUID()}`;
    let releaseOperation: () => void;
    try { releaseOperation = await store.acquireRun(`operation-${digest(operationId)}`); }
    catch (error) {
      if (!conflict(error)) throw error;
      return { ok: false, exitCode: null, durationMs: 0, cleanupPending: true,
        summary: 'This workflow operation is already owned by another invocation; duplicate dispatch is blocked', stdout: '', stderr: '' };
    }
    try { return await run(command, { ...input, operationId }); }
    finally { releaseOperation(); }
  } };
}

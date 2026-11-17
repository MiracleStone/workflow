import { execFile, type ChildProcess } from 'node:child_process';

export type AgentProcessStopReason = 'cancelled' | 'timeout';

export interface AgentProcessExit {
  exitCode: number | null;
  signal: NodeJS.Signals | null;
  spawnError?: Error;
  stopReason?: AgentProcessStopReason;
  /** A stop request is not proof that the process actually exited. */
  terminationError?: Error;
}

export interface AgentProcessControlOptions {
  signal?: AbortSignal;
  timeoutMs?: number;
  onStop: (reason: AgentProcessStopReason) => void;
  graceMs?: number;
  forceWaitMs?: number;
}

/** Each POSIX CLI owns a process group; Windows termination uses its real PID. */
export function agentProcessSpawnOptions(): { detached: boolean; windowsHide: boolean } {
  return { detached: process.platform !== 'win32', windowsHide: true };
}

function delay(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function processGroupAlive(pid: number): boolean {
  try {
    process.kill(-pid, 0);
    return true;
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code === 'ESRCH') return false;
    throw error;
  }
}

function signalProcessGroup(pid: number, signal: NodeJS.Signals): void {
  try { process.kill(-pid, signal); } catch (error) {
    if ((error as NodeJS.ErrnoException).code !== 'ESRCH') throw error;
  }
}

function taskkill(child: ChildProcess, force: boolean, timeoutMs: number): Promise<void> {
  // Never target a saved PID after the owned root exited: it may be reused.
  if (!child.pid || child.exitCode !== null || child.signalCode !== null) return Promise.resolve();
  return new Promise((resolve, reject) => {
    execFile('taskkill.exe', ['/PID', String(child.pid), '/T', ...(force ? ['/F'] : [])], {
      windowsHide: true,
      timeout: timeoutMs,
    }, (error) => error ? reject(error) : resolve());
  });
}

/**
 * Observe close, then settle cancellation only after tree termination finishes.
 * This covers descendants remaining in the CLI's process group/tree; an escaped
 * daemon is outside that ownership boundary and must be managed by its adapter.
 */
export function controlAgentProcess(child: ChildProcess, options: AgentProcessControlOptions): {
  closed: Promise<AgentProcessExit>;
} {
  const graceMs = options.graceMs ?? 1_000;
  const forceWaitMs = options.forceWaitMs ?? 5_000;
  let spawnError: Error | undefined;
  let stopReason: AgentProcessStopReason | undefined;
  let stopping: Promise<void> | undefined;
  let closedResult: AgentProcessExit | undefined;
  let settled = false;
  let resolveClose!: (exit: AgentProcessExit) => void;
  const closeObserved = new Promise<AgentProcessExit>((resolve) => { resolveClose = resolve; });
  let resolveResult!: (exit: AgentProcessExit) => void;
  const closed = new Promise<AgentProcessExit>((resolve) => { resolveResult = resolve; });

  const finish = (terminationError?: Error): void => {
    if (settled) return;
    settled = true;
    if (timeout) clearTimeout(timeout);
    options.signal?.removeEventListener('abort', onAbort);
    resolveResult({
      exitCode: closedResult?.exitCode ?? null,
      signal: closedResult?.signal ?? null,
      ...(spawnError ? { spawnError } : {}),
      ...(stopReason ? { stopReason } : {}),
      ...(terminationError ? { terminationError } : {}),
    });
  };

  const waitForClose = async (): Promise<void> => {
    let deadline: ReturnType<typeof setTimeout> | undefined;
    try {
      await Promise.race([
        closeObserved,
        new Promise<never>((_, reject) => {
          deadline = setTimeout(() => reject(new Error('process close was not observed after forced tree termination')), forceWaitMs);
        }),
      ]);
    } finally { if (deadline) clearTimeout(deadline); }
  };

  const stopTree = async (): Promise<void> => {
    if (!child.pid) { await waitForClose(); return; }
    let terminationError: Error | undefined;
    try {
      if (process.platform === 'win32') {
        let gracefulError: Error | undefined;
        try { await taskkill(child, false, graceMs); } catch (error) { gracefulError = error as Error; }
        if (!closedResult) await Promise.race([closeObserved, delay(graceMs)]);
        if (child.exitCode === null && child.signalCode === null) {
          await taskkill(child, true, forceWaitMs);
        } else if (gracefulError) {
          // The root vanished before a successful tree kill; do not target a
          // potentially recycled PID or claim that descendants were stopped.
          throw new Error(`process tree termination could not be confirmed: ${gracefulError.message}`);
        }
      } else {
        signalProcessGroup(child.pid, 'SIGTERM');
        if (processGroupAlive(child.pid)) await delay(graceMs);
        if (processGroupAlive(child.pid)) signalProcessGroup(child.pid, 'SIGKILL');
      }
    } catch (error) {
      terminationError = error as Error;
      // A restricted Windows session can deny taskkill even for an owned child.
      // Stop its root through our existing handle, but do not certify the tree.
      if (process.platform === 'win32' && child.exitCode === null && child.signalCode === null) {
        try { child.kill('SIGKILL'); } catch { /* Keep the original tree error. */ }
      }
    }
    // A failed kill command can race a real close; still observe the bounded
    // close window rather than releasing ownership at the command's rejection.
    try { await waitForClose(); } catch (error) { terminationError ??= error as Error; }
    if (terminationError) throw terminationError;
  };

  const requestStop = (reason: AgentProcessStopReason): void => {
    if (settled || stopReason) return;
    stopReason = reason;
    try { options.onStop(reason); } catch { /* A log observer must not prevent cancellation. */ }
    stopping = stopTree();
    void stopping.then(() => finish(), (error: Error) => finish(error));
  };
  const onAbort = () => requestStop('cancelled');
  const timeout = options.timeoutMs && options.timeoutMs > 0
    ? setTimeout(() => requestStop('timeout'), options.timeoutMs)
    : undefined;
  child.on('error', (error) => { spawnError ??= error; });
  child.once('close', (exitCode, signal) => {
    closedResult = { exitCode, signal };
    resolveClose(closedResult);
    if (!stopping) finish();
  });
  options.signal?.addEventListener('abort', onAbort, { once: true });
  // Covers an abort occurring between the adapter's preflight and spawn.
  if (options.signal?.aborted) requestStop('cancelled');
  return { closed };
}

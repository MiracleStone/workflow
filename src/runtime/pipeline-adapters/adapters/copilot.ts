/**
 * GitHub Copilot CLI adapter.
 *
 * Spawns `copilot -p <prompt> --allow-all-tools --no-ask-user -s` so the CLI
 * runs unattended. The CLI inherits cwd; tool permissions are granted via
 * flags rather than interactive prompts.
 *
 * Auth: relies on the user already having logged in via `copilot` (token
 * lives in `~/.copilot/`). The pipeline does not handle auth.
 */

import { spawn } from 'node:child_process';
import { StringDecoder } from 'node:string_decoder';
import { captureAgentOutput } from './outputCapture.js';

import type { AgentAdapter, AgentRunInput, AgentRunResult } from '../agentAdapter.js';
import { agentProcessSpawnOptions, controlAgentProcess } from './processControl.js';
import { resolveCliLaunch } from './cliTransport.js';

const COPILOT_BIN = 'copilot';

export const copilotAdapter: AgentAdapter = {
  id: 'copilot',
  async run(input: AgentRunInput): Promise<AgentRunResult> {
    const started = Date.now();
    if (input.signal?.aborted) {
      return { ok: false, exitCode: null, durationMs: Date.now() - started, summary: 'copilot cancelled before spawn' };
    }

    const args = [
      '-p',
      input.prompt,
      '--allow-all',     // = --allow-all-tools --allow-all-paths --allow-all-urls; pre-approves all tools for non-interactive mode
      '--no-auto-update',
      '--no-ask-user',
      '--output-format', 'json',
      '--stream', 'on',
      '-s',
      '--no-color',
      ...(input.model ? ['--model', input.model] : []),
    ];

    input.log(`[copilot] spawning ${COPILOT_BIN} (prompt ${input.prompt.length} chars)`);

    const env = { ...process.env, ...input.env, FORCE_COLOR: '0', CI: '1', COPILOT_ALLOW_ALL: '1' };
    const launch = resolveCliLaunch(COPILOT_BIN, ['@github/copilot'], env);
    const child = spawn(launch.command, [...launch.prefixArgs, ...args], {
      ...agentProcessSpawnOptions(),
      cwd: input.repoRoot,
      env,
      stdio: ['ignore', 'pipe', 'pipe'],
      shell: false,
    });

    const capture = captureAgentOutput(child, input.onOutput);
    const control = controlAgentProcess(child, {
      signal: input.signal,
      timeoutMs: input.timeoutMs,
      onStop: (reason) => {
        input.log(reason === 'cancelled'
          ? '[copilot] abort signal received, killing child'
          : `[copilot] timeout after ${input.timeoutMs}ms, killing child`);
      },
    });

    let modelLogged = false, sessionError: string | undefined;
    const readers = (['stdout', 'stderr'] as const).map(stream => {
      const decoder = new StringDecoder('utf8');
      let pending = '', ended = false;
      const line = (text: string) => {
        if (!text) return;
        input.log(`[copilot] ${text}`);
        if (stream !== 'stdout') return;
        let event: unknown;
        try { event = JSON.parse(text); } catch { return; } // Plain output remains permitted.
        if (!event || typeof event !== 'object' || Array.isArray(event)) return;
        const raw = event as Record<string, unknown>, data = raw.data;
        if (!data || typeof data !== 'object' || Array.isArray(data)) return;
        const payload = data as Record<string, unknown>;
        if (!modelLogged && raw.type === 'session.tools_updated' && typeof payload.model === 'string' && payload.model.trim()) {
          modelLogged = true;
          input.log(`[copilot] actual-model=${payload.model}`);
        }
        if (raw.type === 'session.error' && typeof payload.message === 'string' && payload.message.trim()) sessionError ??= payload.message;
      };
      const consume = (text: string) => {
        pending += text;
        let newline: number;
        while ((newline = pending.indexOf('\n')) >= 0) {
          line(pending.slice(0, newline).replace(/\r$/, '')); pending = pending.slice(newline + 1);
        }
      };
      const finish = () => { if (!ended) { ended = true; consume(decoder.end()); if (pending) line(pending); pending = ''; } };
      child[stream]?.on('data', (chunk: Buffer | string) => { if (!ended) consume(typeof chunk === 'string' ? chunk : decoder.write(chunk)); });
      child[stream]?.once('end', finish);
      return { finish };
    });

    const exit = await control.closed;
    for (const reader of readers) reader.finish();
    const failure = capture.error?.message ?? exit.terminationError?.message
      ?? (exit.stopReason === 'timeout' ? `timeout after ${input.timeoutMs}ms` : exit.stopReason)
      ?? (exit.exitCode !== 0 ? sessionError : undefined);
    return {
      ok: exit.exitCode === 0 && !exit.spawnError && !failure,
      exitCode: exit.exitCode,
      durationMs: Date.now() - started,
      summary: exit.spawnError ? `failed to spawn copilot: ${exit.spawnError.message}`
        : failure ? `copilot failed (${failure}, exit=${exit.exitCode})`
          : `copilot exited with code ${exit.exitCode}`,
      ...(exit.terminationError ? { cleanupPending: true } : {}),
    };
  },
};

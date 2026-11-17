/**
 * OpenAI Codex CLI adapter.
 *
 * Runs `codex exec` non-interactively with the prompt on stdin. JSONL output
 * keeps the pipeline log useful without depending on terminal formatting.
 * Codex is restricted to the pipeline worktree with `workspace-write`; git
 * commits, pushes, and PR creation remain the runner's responsibility.
 *
 * Auth: reuses the user's existing Codex CLI login or CODEX_API_KEY setup.
 */

import { spawn } from 'node:child_process';
import { captureAgentOutput } from './outputCapture.js';
import readline from 'node:readline';

import type { AgentAdapter, AgentRunInput, AgentRunResult } from '../agentAdapter.js';
import { agentProcessSpawnOptions, controlAgentProcess } from './processControl.js';
import { resolveCliLaunch } from './cliTransport.js';

const CODEX_BIN = 'codex';

interface CodexEvent {
  type?: string;
  thread_id?: string;
  message?: string;
  error?: { message?: string } | string;
  usage?: {
    input_tokens?: number;
    cached_input_tokens?: number;
    output_tokens?: number;
    reasoning_output_tokens?: number;
  };
  item?: {
    id?: string;
    type?: string;
    text?: string;
    command?: string;
    status?: string;
    exit_code?: number | null;
    aggregated_output?: string;
  };
}

/** Build argv separately so the automation contract stays unit-testable. */
export function buildCodexArgs(
  input: Pick<AgentRunInput, 'repoRoot' | 'model' | 'isolatedWorkspace' | 'env'>,
): string[] {
  return [
    'exec',
    '--json',
    '--ephemeral',
    '--color',
    'never',
    '--sandbox',
    'workspace-write',
    '--cd',
    input.repoRoot,
    ...(input.isolatedWorkspace ? ['--skip-git-repo-check'] : []),
    // Goal workers need the loopback coordinator; ordinary invocations retain
    // the caller's network policy. This override applies only to this process.
    ...(input.env?.NOMI_AGENT_COORDINATION === '1'
      ? ['-c', 'sandbox_workspace_write.network_access=true'] : []),
    // This explicit smoke-test flag keeps custom provider configuration from
    // changing a subscription-authorized invocation into an API-key call.
    ...(input.env?.NOMI_IDEA_PIPELINE_SUBSCRIPTION_ONLY === '1'
      ? ['-c', 'model_provider="openai"', '-c', 'forced_login_method="chatgpt"']
      : []),
    ...(input.model ? ['--model', input.model] : []),
    '-',
  ];
}

function oneLine(value: string, maxLength = 800): string {
  const compact = value.replace(/\s+/g, ' ').trim();
  return compact.length > maxLength
    ? `${compact.slice(0, maxLength - 1)}…`
    : compact;
}

export const codexAdapter: AgentAdapter = {
  id: 'codex',
  async run(input: AgentRunInput): Promise<AgentRunResult> {
    const started = Date.now();
    if (input.signal?.aborted) {
      return { ok: false, exitCode: null, durationMs: Date.now() - started, summary: 'codex cancelled before spawn' };
    }
    const args = buildCodexArgs(input);
    input.log(
      `[codex] spawning ${CODEX_BIN} exec (prompt ${input.prompt.length} chars, model=${input.model ?? 'auto'})`,
    );

    const env = { ...process.env, ...input.env, FORCE_COLOR: '0', CI: '1' };
    const launch = resolveCliLaunch(CODEX_BIN, ['@openai/codex'], env);
    const child = spawn(launch.command, [...launch.prefixArgs, ...args], {
      ...agentProcessSpawnOptions(),
      cwd: input.repoRoot,
      env,
      stdio: ['pipe', 'pipe', 'pipe'],
      shell: false,
    });

    const capture = captureAgentOutput(child, input.onOutput);
    let turnCompleted = false;
    let terminalError: string | null = null;
    let reportedUsage: AgentRunResult['usage'];
    const control = controlAgentProcess(child, {
      signal: input.signal,
      timeoutMs: input.timeoutMs,
      onStop: (reason) => {
        input.log(reason === 'cancelled'
          ? '[codex] abort signal received, killing child'
          : `[codex] timeout after ${input.timeoutMs}ms, killing child`);
      },
    });

    const output = readline.createInterface({ input: child.stdout! });
    output.on('line', (line) => {
      if (!line.trim()) return;
      let event: CodexEvent;
      try {
        event = JSON.parse(line) as CodexEvent;
      } catch {
        input.log(`[codex] ${oneLine(line)}`);
        return;
      }

      switch (event.type) {
        case 'thread.started':
          input.log(`[codex] thread=${event.thread_id ?? 'unknown'}`);
          break;
        case 'turn.started':
          input.log('[codex] turn started');
          break;
        case 'item.started':
          if (event.item?.type === 'command_execution') {
            input.log(`[codex] command: ${oneLine(event.item.command ?? '(unknown)')}`);
          } else {
            input.log(`[codex] ${event.item?.type ?? 'item'} started`);
          }
          break;
        case 'item.completed': {
          const item = event.item;
          if (item?.type === 'agent_message' && item.text) {
            input.log(`[codex] ${oneLine(item.text)}`);
          } else if (item?.type === 'command_execution') {
            input.log(
              `[codex] command completed (status=${item.status ?? 'unknown'}, exit=${item.exit_code ?? 'unknown'})`,
            );
            if (item.aggregated_output) {
              input.log(`[codex]   ↳ ${oneLine(item.aggregated_output)}`);
            }
          } else {
            input.log(`[codex] ${item?.type ?? 'item'} completed`);
          }
          break;
        }
        case 'turn.completed': {
          turnCompleted = true;
          const usage = event.usage;
          if (usage) {
            const mapped: NonNullable<AgentRunResult['usage']> = {};
            for (const [source, target] of [
              ['input_tokens', 'inputTokens'],
              ['cached_input_tokens', 'cachedInputTokens'],
              ['output_tokens', 'outputTokens'],
              ['reasoning_output_tokens', 'reasoningOutputTokens'],
            ] as const) {
              const value = usage[source];
              if (typeof value === 'number' && Number.isSafeInteger(value) && value >= 0) mapped[target] = value;
            }
            if (Object.keys(mapped).length) reportedUsage = mapped;
          }
          input.log(
            `[codex] turn completed` +
              (reportedUsage
                ? ` (${Object.entries(reportedUsage).map(([name, value]) => `${name}=${value}`).join(', ')})`
                : ''),
          );
          break;
        }
        case 'turn.failed':
        case 'error': {
          const detail = typeof event.error === 'string'
            ? event.error
            : event.error?.message ?? event.message ?? event.type;
          terminalError = oneLine(detail);
          input.log(`[codex] ERROR: ${terminalError}`);
          break;
        }
        default:
          input.log(`[codex] event=${event.type ?? 'unknown'}`);
      }
    });

    child.stderr?.on('data', (chunk: Buffer) => {
      for (const line of chunk.toString('utf8').split(/\r?\n/)) {
        if (line.trim()) input.log(`[codex] ${oneLine(line)}`);
      }
    });

    child.stdin?.on('error', (err) => {
      terminalError = `stdin error: ${err.message}`;
    });
    child.stdin?.end(input.prompt);
    const exit = await control.closed;
    output.close();
    const failure = capture.error?.message ?? exit.terminationError?.message
      ?? (exit.stopReason === 'timeout' ? `timeout after ${input.timeoutMs}ms` : exit.stopReason)
      ?? terminalError;
    const ok = exit.exitCode === 0 && turnCompleted && failure == null && !exit.spawnError;
    return {
      ok,
      exitCode: exit.exitCode,
      durationMs: Date.now() - started,
      summary: exit.spawnError
        ? `failed to spawn codex: ${exit.spawnError.message}`
        : ok ? 'codex completed successfully'
          : `codex failed (exit=${exit.exitCode}, ${failure ?? 'turn did not complete'})`,
      ...(reportedUsage ? { usage: reportedUsage } : {}),
      ...(exit.terminationError ? { cleanupPending: true } : {}),
    };
  },
};

/**
 * Claude Code print-mode adapter. Reuses the CLI's existing local auth/config.
 * dontAsk and an explicit tool allowlist keep the call unattended; this is not
 * an OS sandbox. No --bare: current Claude bare mode skips subscription auth.
 * Protocol: https://code.claude.com/docs/en/headless
 */
import { spawn } from 'node:child_process';
import { captureAgentOutput } from './outputCapture.js';

import type { AgentAdapter, AgentRunInput, AgentRunResult, AgentTokenUsage } from '../agentAdapter.js';
import { oneLine, readCliJsonLines, resolveCliLaunch } from './cliTransport.js';
import { agentProcessSpawnOptions, controlAgentProcess } from './processControl.js';

const TOOLS = 'Read,Edit,Write,Bash,Glob,Grep';

export function buildClaudeCodeArgs(input: Pick<AgentRunInput, 'model'>): string[] {
  return ['--print', '--output-format', 'stream-json', '--verbose', '--include-partial-messages', '--no-session-persistence',
    '--permission-mode', 'dontAsk', '--tools', TOOLS, '--allowedTools', TOOLS,
    ...(input.model ? ['--model', input.model] : [])];
}

function usageFromResult(event: Record<string, unknown>): AgentTokenUsage | undefined {
  const total: AgentTokenUsage = {};
  const add = (usage: unknown, mapping: readonly (readonly [string, keyof AgentTokenUsage])[]) => {
    if (!usage || typeof usage !== 'object' || Array.isArray(usage)) return;
    for (const [source, target] of mapping) {
      const value = (usage as Record<string, unknown>)[source];
      if (typeof value === 'number' && Number.isSafeInteger(value) && value >= 0
        && Number.isSafeInteger((total[target] ?? 0) + value)) total[target] = (total[target] ?? 0) + value;
    }
  };
  // modelUsage is cumulative across the query pipeline, including subagents.
  // result.usage is main-loop/per-turn; do not add both or assistant deltas.
  if (event.modelUsage && typeof event.modelUsage === 'object' && !Array.isArray(event.modelUsage)) {
    for (const usage of Object.values(event.modelUsage)) add(usage, [
      ['inputTokens', 'inputTokens'], ['outputTokens', 'outputTokens'],
      ['cacheReadInputTokens', 'cachedInputTokens'], ['thinkingTokens', 'reasoningOutputTokens'],
    ]);
  }
  if (!Object.keys(total).length) {
    add(event.usage, [['input_tokens', 'inputTokens'], ['output_tokens', 'outputTokens'], ['cache_read_input_tokens', 'cachedInputTokens']]);
    const usage = event.usage as { output_tokens_details?: { thinking_tokens?: unknown } } | undefined;
    add(usage?.output_tokens_details, [['thinking_tokens', 'reasoningOutputTokens']]);
  }
  return Object.keys(total).length ? total : undefined;
}

export const claudeCodeAdapter: AgentAdapter = {
  id: 'claude-code',
  async run(input): Promise<AgentRunResult> {
    const started = Date.now();
    if (input.signal?.aborted) return { ok: false, exitCode: null, durationMs: Date.now() - started, summary: 'claude-code cancelled before spawn' };
    const env = { ...process.env, ...input.env, FORCE_COLOR: '0', NO_COLOR: '1', CI: '1' };
    input.log(`[claude-code] spawning print mode (prompt ${input.prompt.length} chars, model=${input.model ?? 'auto'})`);
    let child;
    try {
      const launch = resolveCliLaunch('claude', ['@anthropic-ai/claude-code'], env);
      child = spawn(launch.command, [...launch.prefixArgs, ...buildClaudeCodeArgs(input)], {
        ...agentProcessSpawnOptions(), cwd: input.repoRoot, env, stdio: ['pipe', 'pipe', 'pipe'], shell: false,
      });
    } catch (error) {
      return { ok: false, exitCode: null, durationMs: Date.now() - started, summary: `failed to spawn claude-code: ${oneLine((error as Error).message)}` };
    }
    const capture = captureAgentOutput(child, input.onOutput);
    let result: Record<string, unknown> | undefined, streamError: string | undefined;
    const abort = new AbortController(), onAbort = () => abort.abort();
    input.signal?.addEventListener('abort', onAbort, { once: true });
    if (input.signal?.aborted) onAbort();
    const control = controlAgentProcess(child, { signal: abort.signal, timeoutMs: input.timeoutMs,
      onStop: reason => input.log(reason === 'timeout' ? `[claude-code] timeout after ${input.timeoutMs}ms, killing child` : '[claude-code] cancelled, killing child') });
    const output = readCliJsonLines(child.stdout!, event => {
      // Print-mode stream-json ends with one result. Keep that first result so
      // a later success cannot replace an earlier failure or hide extra work.
      if (result) {
        streamError ??= 'unexpected CLI event after terminal result';
        abort.abort();
        return;
      }
      switch (event.type) {
        case 'system':
          input.log(`[claude-code] ${String(event.subtype ?? 'system')}${typeof event.model === 'string' ? ` model=${oneLine(event.model)}` : ''}`);
          break;
        case 'assistant': {
          const message = event.message as { content?: { type?: string; text?: string; name?: string }[] } | undefined;
          if (Array.isArray(message?.content)) for (const block of message.content) {
            if (block.type === 'text' && typeof block.text === 'string') input.log(`[claude-code] ${oneLine(block.text)}`);
            else if (block.type === 'tool_use') input.log(`[claude-code] tool=${oneLine(block.name ?? 'unknown')}`);
          }
          break;
        }
        case 'result':
          result = event;
          input.log(`[claude-code] result=${String(event.subtype ?? 'unknown')}${typeof event.result === 'string' ? ` ${oneLine(event.result)}` : ''}`);
          break;
        default: input.log(`[claude-code] event=${String(event.type ?? 'unknown')}`);
      }
    }, message => { streamError ??= message; input.log(`[claude-code] ERROR: ${message}`); abort.abort(); });
    child.stderr?.on('data', (chunk: Buffer) => {
      const text = oneLine(chunk.toString('utf8'));
      if (text) input.log(`[claude-code] ${text}`);
    });
    child.stdin?.on('error', error => { streamError ??= `stdin error: ${error.message}`; abort.abort(); });
    child.stdin?.end(input.prompt, 'utf8');
    const exit = await control.closed;
    input.signal?.removeEventListener('abort', onAbort);
    output.finish();
    const terminalReason = typeof result?.terminal_reason === 'string' ? result.terminal_reason : undefined;
    const completed = result?.subtype === 'success' && result.is_error === false
      && (!terminalReason || terminalReason === 'completed')
      && (!Array.isArray(result.permission_denials) || result.permission_denials.length === 0)
      && (!Array.isArray(result.errors) || result.errors.length === 0);
    const failure = capture.error?.message ?? exit.terminationError?.message
      ?? streamError ?? (exit.stopReason === 'timeout' ? `timeout after ${input.timeoutMs}ms` : exit.stopReason)
      ?? (completed ? undefined : terminalReason ?? String(result?.subtype ?? 'no result'));
    const usage = result ? usageFromResult(result) : undefined;
    const ok = exit.exitCode === 0 && !exit.spawnError && !failure && completed;
    return { ok, exitCode: exit.exitCode, durationMs: Date.now() - started,
      summary: exit.spawnError ? `failed to spawn claude-code: ${oneLine(exit.spawnError.message)}`
        : ok ? 'claude-code completed successfully' : `claude-code failed (exit=${exit.exitCode}, ${oneLine(failure ?? 'incomplete result')})`,
      ...(usage ? { usage } : {}), ...(exit.terminationError ? { cleanupPending: true } : {}) };
  },
};

/**
 * Pi coding-agent one-shot JSON adapter (badlogic/pi-mono, now earendil-works/pi).
 * Local CLI credentials/providers remain local; model accepts provider/id.
 * The CLI's tools and cwd are not an OS sandbox. No RPC daemon is started.
 * Protocol: https://github.com/earendil-works/pi/blob/main/packages/coding-agent/docs/json.md
 */
import { spawn } from 'node:child_process';
import { StringDecoder } from 'node:string_decoder';
import { captureAgentOutput } from './outputCapture.js';
import { piShellGuidance } from './shellGuidance.js';

import type { AgentAdapter, AgentRunInput, AgentRunResult, AgentTokenUsage } from '../agentAdapter.js';
import { oneLine, readCliJsonLines, resolveCliLaunch } from './cliTransport.js';
import { agentProcessSpawnOptions, controlAgentProcess } from './processControl.js';

export function buildPiArgs(input: Pick<AgentRunInput, 'model' | 'env'>): string[] {
  return ['--print', '--mode', 'json', '--no-session',
    ...(input.env?.NOMI_IDEA_PIPELINE_PI_NO_EXTENSIONS === '1' ? ['--no-extensions'] : []),
    ...(input.model ? ['--model', input.model] : [])];
}

interface PiMessage {
  role?: string;
  stopReason?: string;
  errorMessage?: string;
  usage?: Record<string, unknown>;
  content?: { type?: string; text?: string }[];
}

export const piAdapter: AgentAdapter = {
  id: 'pi',
  async run(input): Promise<AgentRunResult> {
    const started = Date.now();
    if (input.signal?.aborted) return { ok: false, exitCode: null, durationMs: Date.now() - started, summary: 'pi cancelled before spawn' };
    const env = { ...process.env, ...input.env, FORCE_COLOR: '0', NO_COLOR: '1', CI: '1' };
    const prompt = `${input.prompt}\n\n${piShellGuidance()}`;
    input.log(`[pi] spawning print JSON mode (prompt ${prompt.length} chars, model=${input.model ?? 'auto'})`);
    let child;
    try {
      const launch = resolveCliLaunch('pi', ['@earendil-works/pi-coding-agent', '@mariozechner/pi-coding-agent'], env);
      child = spawn(launch.command, [...launch.prefixArgs, ...buildPiArgs(input)], {
        ...agentProcessSpawnOptions(), cwd: input.repoRoot, env, stdio: ['pipe', 'pipe', 'pipe'], shell: false,
      });
    } catch (error) {
      return { ok: false, exitCode: null, durationMs: Date.now() - started, summary: `failed to spawn pi: ${oneLine((error as Error).message)}` };
    }
    const capture = captureAgentOutput(child, input.onOutput);
    let lastAssistant: PiMessage | undefined, ended = false, willRetry = false, streamError: string | undefined, credentialError: string | undefined;
    const usage: AgentTokenUsage = {};
    const abort = new AbortController(), onAbort = () => abort.abort();
    input.signal?.addEventListener('abort', onAbort, { once: true });
    if (input.signal?.aborted) onAbort();
    const control = controlAgentProcess(child, { signal: abort.signal, timeoutMs: input.timeoutMs,
      onStop: reason => input.log(reason === 'timeout' ? `[pi] timeout after ${input.timeoutMs}ms, killing child` : '[pi] cancelled, killing child') });
    const output = readCliJsonLines(child.stdout!, event => {
      switch (event.type) {
        case 'agent_start': ended = false; lastAssistant = undefined; input.log('[pi] agent started'); break;
        case 'message_end': {
          const message = event.message as PiMessage | undefined;
          if (message?.role !== 'assistant') break;
          lastAssistant = message;
          for (const [source, target] of [['input', 'inputTokens'], ['output', 'outputTokens'],
            ['cacheRead', 'cachedInputTokens'], ['reasoning', 'reasoningOutputTokens']] as const) {
            const value = message.usage?.[source];
            if (typeof value === 'number' && Number.isSafeInteger(value) && value >= 0
              && Number.isSafeInteger((usage[target] ?? 0) + value)) usage[target] = (usage[target] ?? 0) + value;
          }
          if (Array.isArray(message.content)) for (const block of message.content) {
            if (block.type === 'text' && typeof block.text === 'string') input.log(`[pi] ${oneLine(block.text)}`);
          }
          input.log(`[pi] assistant stop=${message.stopReason ?? 'unknown'}`);
          break;
        }
        case 'tool_execution_start': input.log(`[pi] tool=${oneLine(String(event.toolName ?? 'unknown'))} started`); break;
        case 'tool_execution_end': input.log(`[pi] tool=${oneLine(String(event.toolName ?? 'unknown'))} ${event.isError === true ? 'failed' : 'finished'}`); break;
        case 'agent_end':
          ended = true; willRetry = event.willRetry === true;
          input.log(`[pi] agent ended${willRetry ? ', retry pending' : ''}`);
          break;
        case 'agent_settled': willRetry = false; input.log('[pi] agent settled'); break;
        // Delta usage is cumulative; authoritative message_end is counted
        // once. agent_end.messages repeats those messages and is not added.
        case 'message_update': break;
        default: input.log(`[pi] event=${String(event.type ?? 'unknown')}`);
      }
    }, message => { streamError ??= message; input.log(`[pi] ERROR: ${message}`); abort.abort(); });
    const stderrDecoder = new StringDecoder('utf8');
    let stderrPending = '';
    const stderrLine = (line: string) => {
      const text = oneLine(line);
      if (text.startsWith('Credential store read failed for ')) credentialError ??= text;
      if (text) input.log(`[pi] ${text}`);
    };
    child.stderr?.on('data', (chunk: Buffer) => {
      stderrPending += stderrDecoder.write(chunk);
      let newline: number;
      while ((newline = stderrPending.indexOf('\n')) >= 0) {
        stderrLine(stderrPending.slice(0, newline));
        stderrPending = stderrPending.slice(newline + 1);
      }
    });
    child.stdin?.on('error', error => { streamError ??= `stdin error: ${error.message}`; abort.abort(); });
    child.stdin?.end(prompt, 'utf8');
    const exit = await control.closed;
    input.signal?.removeEventListener('abort', onAbort);
    output.finish();
    stderrPending += stderrDecoder.end();
    if (stderrPending) stderrLine(stderrPending);
    // JSON-mode Pi can exit 0 after an assistant error; agent_end can also be
    // followed by automatic work. Evaluate the final message only after close.
    const completed = ended && !willRetry && lastAssistant?.stopReason === 'stop';
    const failure = capture.error?.message ?? exit.terminationError?.message
      ?? streamError ?? (exit.stopReason === 'timeout' ? `timeout after ${input.timeoutMs}ms` : exit.stopReason)
      ?? (completed ? undefined : lastAssistant?.errorMessage ?? credentialError ?? `incomplete agent run (stop=${lastAssistant?.stopReason ?? 'unknown'})`);
    const ok = exit.exitCode === 0 && !exit.spawnError && !failure && completed;
    return { ok, exitCode: exit.exitCode, durationMs: Date.now() - started,
      summary: exit.spawnError ? `failed to spawn pi: ${oneLine(exit.spawnError.message)}`
        : ok ? 'pi completed successfully' : `pi failed (exit=${exit.exitCode}, ${oneLine(failure ?? 'incomplete agent run')})`,
      ...(Object.keys(usage).length ? { usage } : {}), ...(exit.terminationError ? { cleanupPending: true } : {}) };
  },
};

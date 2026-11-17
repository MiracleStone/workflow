/**
 * OpenCode CLI adapter.
 *
 * Spawns `opencode run --model <provider/model> --auto --format json` with the
 * full prompt piped via stdin. JSON output gives us structured events for
 * logging tool calls, text output, and step tokens.
 *
 * Flags we use:
 *   --model      provider/model (e.g. `minimax-cn/MiniMax-M2.7`).
 *                OpenCode does not auto-resolve a default; the caller must
 *                supply one (via the idea's `model` frontmatter or --model).
 *   --auto       auto-approve every tool call (equivalent to copilot's --yolo).
 *                OpenCode exposes this as "dangerous" — it's exactly what we
 *                want for an unattended pipeline.
 *   --format json
 *                emit JSONL events (one event per line). Lets us log tool
 *                activity without parsing free-form terminal output.
 *   --agent build
 *                the only agent that actually edits files; the other primary
 *                agents (plan/title/summary/compaction) are read-only by design.
 *   --dir <cwd>  working directory; matches `input.repoRoot` so OpenCode
 *                operates inside the worktree the pipeline created.
 *
 * Prompt transport: stdin.  This sidesteps every Windows shell-quoting / newline
 * pitfall described in the copilot adapter and the auto-pipeline-notes.md memory.
 * OpenCode's `run` subcommand reads its message from argv AND stdin; if both
 * are present argv wins, so we deliberately pass NO positional arg.
 *
 * Success detection: exit code 0 + at least one terminal `step_finish` event
 * with `reason: "stop"`.  OpenCode also emits `{"type":"error"}` events when
 * the model server fails — those surface as exit code 1 in our testing.
 */

import { spawn } from 'node:child_process';
import { captureAgentOutput } from './outputCapture.js';
import readline from 'node:readline';

import type { AgentAdapter, AgentRunInput, AgentRunResult } from '../agentAdapter.js';
import { agentProcessSpawnOptions, controlAgentProcess } from './processControl.js';
import { resolveCliLaunch } from './cliTransport.js';

const OPENCODE_BIN = 'opencode';

/** JSONL event types emitted by `opencode run --format json`.
 *  We use a permissive structural type rather than a discriminated union so
 *  future opencode versions can add fields without breaking the parser.
 *  Each `case` casts to the more specific shape it expects. */
interface OpenCodeEvent {
  type: string;
  sessionID?: string;
  part?: {
    type?: string;
    reason?: string;
    text?: string;
    messageID?: string;
    tool?: string;
    state?: {
      status?: string;
      input?: unknown;
      output?: string;
      title?: string;
    };
    tokens?: {
      total?: number;
      input?: number;
      output?: number;
      reasoning?: number;
      cache?: { read?: number; write?: number };
    };
    cost?: number;
  };
  error?: {
    name?: string;
    data?: { message?: string };
  };
}

interface ToolUseEvent extends OpenCodeEvent {
  type: 'tool_use';
  part: {
    type: 'tool';
    tool: string;
    state: { status: string; input: unknown; output?: string; title?: string };
  };
}

function asToolUse(e: OpenCodeEvent): ToolUseEvent | null {
  if (e.type !== 'tool_use' || !e.part || e.part.type !== 'tool' || !e.part.tool) {
    return null;
  }
  return e as ToolUseEvent;
}

const MODEL_RE = /\b(gpt-[\w.]+|claude-[\w.-]+|gemini-[\w.-]+|o\d+(?:-[\w]+)?|mistral-[\w.-]+|MiniMax-[\w.\-]+)\b/i;

/** Pick the most informative single line out of a tool_use event for logging. */
function summarizeToolUse(event: ToolUseEvent): string {
  const { tool, state } = event.part;
  const title = state.title?.trim();
  if (title) return `${tool}: ${title}`;

  const input = state.input as Record<string, unknown> | undefined;
  if (!input || typeof input !== 'object') return tool;

  // Pick the most readable field per tool family.
  switch (tool) {
    case 'bash':
    case 'shell': {
      const cmd = typeof input.command === 'string' ? input.command : '';
      return `${tool}: ${cmd.length > 200 ? cmd.slice(0, 200) + '…' : cmd}`;
    }
    case 'read':
    case 'write':
    case 'edit': {
      const p = (input.filePath ?? input.path ?? input.filepath) as string | undefined;
      return p ? `${tool}: ${p}` : tool;
    }
    case 'glob':
    case 'grep':
    case 'list': {
      const p = (input.pattern ?? input.path ?? input.query) as string | undefined;
      return p ? `${tool}: ${p}` : tool;
    }
    case 'webfetch':
    case 'fetch': {
      const url = typeof input.url === 'string' ? input.url : '';
      return `${tool}: ${url}`;
    }
    default:
      return tool;
  }
}

export const opencodeAdapter: AgentAdapter = {
  id: 'opencode',
  async run(input: AgentRunInput): Promise<AgentRunResult> {
    const started = Date.now();
    if (input.signal?.aborted) {
      return { ok: false, exitCode: null, durationMs: Date.now() - started, summary: 'opencode cancelled before spawn' };
    }

    const args = [
      'run',
      '--auto',
      '--format', 'json',
      '--agent', 'build',
      ...(input.model ? ['--model', input.model] : []),
      '--dir', input.repoRoot,
      // No positional message — we pipe via stdin.
    ];

    input.log(
      `[opencode] spawning ${OPENCODE_BIN} (prompt ${input.prompt.length} chars, model=${input.model ?? 'unset'})`,
    );

    const env = { ...process.env, ...input.env, NO_COLOR: '1', FORCE_COLOR: '0' };
    const launch = resolveCliLaunch(OPENCODE_BIN, ['opencode-ai'], env);
    const child = spawn(launch.command, [...launch.prefixArgs, ...args], {
      ...agentProcessSpawnOptions(),
      cwd: input.repoRoot,
      env,
      stdio: ['pipe', 'pipe', 'pipe'],
      shell: false,
    });

    // Pipe the prompt in via stdin then close so the child proceeds.
    // If the child exits before consuming stdin we just get EPIPE on
    // write — non-fatal because we resolve on close either way.
    child.once('spawn', () => {
      child.stdin?.on('error', () => {
        // Pipe closed early — child is gone. Nothing to do.
      });
      child.stdin?.end(input.prompt, 'utf8');
    });

    const capture = captureAgentOutput(child, input.onOutput);
    const control = controlAgentProcess(child, {
      signal: input.signal,
      timeoutMs: input.timeoutMs,
      onStop: (reason) => {
        input.log(reason === 'cancelled'
          ? '[opencode] abort signal received, killing child'
          : `[opencode] timeout after ${input.timeoutMs}ms, killing child`);
      },
    });

    // Track aggregate stats for the summary line.
    let totalCost = 0;
    let totalOutputTokens = 0;
    let stepCount = 0;
    let lastStepReason: string | null = null;
    let firstErrorMessage: string | null = null;
    let modelLogged = false;
    const reportedUsage: NonNullable<AgentRunResult['usage']> = {};

    // Parse stdout as JSONL — one event per line.
    const stdoutReader = readline.createInterface({ input: child.stdout! });
    stdoutReader.on('line', (raw) => {
      const line = raw.trim();
      if (!line) return;

      // Log every event at debug level so the run log captures the agent's
      // full activity. Tool calls + text are most useful so we surface them
      // verbatim; everything else is summarised.
      let event: OpenCodeEvent;
      try {
        event = JSON.parse(line) as OpenCodeEvent;
      } catch {
        // Non-JSON line (e.g. OpenCode prints a warning before JSON output
        // when running interactively). Log and move on.
        input.log(`[opencode] ${line}`);
        return;
      }

      switch (event.type) {
        case 'step_start':
          stepCount++;
          input.log(`[opencode] --- step ${stepCount} ---`);
          break;
        case 'tool_use': {
          const tu = asToolUse(event);
          if (!tu) {
            input.log(`[opencode] tool_use (unparseable): ${line}`);
            break;
          }
          input.log(`[opencode] ${summarizeToolUse(tu)}`);
          // Detect model from tool output if it embeds the model name
          // (rare; mainly a fallback if --model was not provided).
          if (!modelLogged && typeof tu.part.state.title === 'string') {
            const m = MODEL_RE.exec(tu.part.state.title);
            if (m) {
              modelLogged = true;
              input.log(`[opencode] actual-model=${m[1]}`);
            }
          }
          break;
        }
        case 'tool_result': {
          // Tool results can be very large; truncate so the log stays readable.
          const out = event.part?.state?.output ?? '';
          const trimmed = out.length > 400 ? out.slice(0, 400) + '…' : out;
          if (trimmed) input.log(`[opencode]   ↳ ${trimmed.replace(/\n+/g, ' / ')}`);
          break;
        }
        case 'text': {
          const text = (event.part?.text ?? '').trim();
          if (!text) break;
          const preview = text.length > 240 ? text.slice(0, 240) + '…' : text;
          for (const t of preview.split(/\r?\n/)) {
            if (t.length) input.log(`[opencode] ${t}`);
          }
          // Text often contains the agent's reasoning that names its model
          // (e.g. "Switched to gpt-4.1"). Capture on first sighting.
          if (!modelLogged) {
            const m = MODEL_RE.exec(text);
            if (m) {
              modelLogged = true;
              input.log(`[opencode] actual-model=${m[1]}`);
            }
          }
          break;
        }
        case 'step_finish': {
          const reason = event.part?.reason ?? 'unknown';
          lastStepReason = reason;
          const outTokens = event.part?.tokens?.output ?? 0;
          totalOutputTokens += outTokens;
          const tokens = event.part?.tokens;
          for (const [key, value] of [
            ['inputTokens', tokens?.input],
            ['outputTokens', tokens?.output],
            ['reasoningOutputTokens', tokens?.reasoning],
            ['cachedInputTokens', tokens?.cache?.read],
          ] as const) {
            if (typeof value === 'number' && Number.isSafeInteger(value) && value >= 0) {
              reportedUsage[key] = (reportedUsage[key] ?? 0) + value;
            }
          }
          if (typeof event.part?.cost === 'number') totalCost += event.part.cost;
          const costStr = typeof event.part?.cost === 'number' ? ` $${event.part.cost.toFixed(4)}` : '';
          input.log(
            `[opencode] step done (reason=${reason}, out=${outTokens} tok${costStr})`,
          );
          break;
        }
        case 'error': {
          const msg = event.error?.data?.message ?? event.error?.name ?? 'unknown error';
          firstErrorMessage ??= msg;
          input.log(`[opencode] ERROR: ${msg}`);
          break;
        }
        default:
          // Unknown event types — log raw so we can add handling later.
          input.log(`[opencode] event type=${event.type}`);
      }
    });

    // Stderr: opencode writes warnings + the help text on bad flags here.
    // Surface as log lines so users can see them.
    child.stderr?.on('data', (chunk: Buffer) => {
      for (const line of chunk.toString('utf8').split(/\r?\n/)) {
        if (line.length === 0) continue;
        input.log(`[opencode] ${line}`);
        if (!firstErrorMessage) firstErrorMessage = line;
      }
    });

    const exit = await control.closed;
    stdoutReader.close();
    if (exit.spawnError) {
      return {
        ok: false,
        exitCode: null,
        durationMs: Date.now() - started,
        summary: `failed to spawn opencode: ${exit.spawnError.message}`,
      };
    }
    const failure = capture.error?.message ?? exit.terminationError?.message
      ?? (exit.stopReason === 'timeout' ? `timeout after ${input.timeoutMs}ms` : exit.stopReason)
      ?? firstErrorMessage
      ?? (lastStepReason === 'stop' ? undefined : 'missing successful terminal step');
    const ok = exit.exitCode === 0 && failure == null;
    const tail = `${stepCount} steps · ${totalOutputTokens} out-tok · $${totalCost.toFixed(4)}`;
    const summary = ok
      ? `opencode ok (${tail}${lastStepReason ? `, stop=${lastStepReason}` : ''})`
      : `opencode failed (exit=${exit.exitCode}${failure ? `, ${failure}` : ''})`;

    return {
      ok,
      exitCode: exit.exitCode,
      durationMs: Date.now() - started,
      summary,
      ...(Object.keys(reportedUsage).length ? { usage: reportedUsage } : {}),
      ...(exit.terminationError ? { cleanupPending: true } : {}),
    };
  },
};

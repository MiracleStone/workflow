/** Exact counters reported by Codex App Server, never locally estimated. */
export interface CodexTokenCounters {
  totalTokens: number;
  inputTokens: number;
  cachedInputTokens: number;
  outputTokens: number;
  reasoningOutputTokens: number;
  cacheWriteInputTokens?: number;
}

export interface CodexTokenUsage {
  source: "codex-app-server";
  threadId: string;
  turnId: string;
  observedAt: string;
  /** Cumulative native usage, scoped to the turn when a retained thread is reused. */
  total: CodexTokenCounters;
  /** The provider's last request counters, which are not a notification delta. */
  last: CodexTokenCounters;
  modelContextWindow?: number | null;
}

function record(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}

function count(value: unknown): value is number {
  return typeof value === "number" && Number.isSafeInteger(value) && value >= 0;
}

function counters(value: unknown): CodexTokenCounters | undefined {
  if (!record(value) || !count(value.totalTokens) || !count(value.inputTokens) || !count(value.cachedInputTokens) ||
      !count(value.outputTokens) || !count(value.reasoningOutputTokens) ||
      value.cacheWriteInputTokens !== undefined && !count(value.cacheWriteInputTokens)) return;
  return { totalTokens: value.totalTokens, inputTokens: value.inputTokens, cachedInputTokens: value.cachedInputTokens,
    outputTokens: value.outputTokens, reasoningOutputTokens: value.reasoningOutputTokens,
    ...(value.cacheWriteInputTokens === undefined ? {} : { cacheWriteInputTokens: value.cacheWriteInputTokens as number }) };
}

export function parseCodexTokenUsage(params: unknown): CodexTokenUsage | undefined {
  if (!record(params) || typeof params.threadId !== "string" || !params.threadId || params.threadId.length >= 256 ||
      typeof params.turnId !== "string" || !params.turnId || params.turnId.length >= 256 || !record(params.tokenUsage)) return;
  const total = counters(params.tokenUsage.total), last = counters(params.tokenUsage.last);
  const window = params.tokenUsage.modelContextWindow;
  if (!total || !last || window !== undefined && window !== null && !count(window)) return;
  return { source: "codex-app-server", threadId: params.threadId, turnId: params.turnId, observedAt: new Date().toISOString(), total, last,
    ...(window === undefined ? {} : { modelContextWindow: window as number | null }) };
}

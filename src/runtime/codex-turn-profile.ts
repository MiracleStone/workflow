import { open, realpath } from "node:fs/promises";
import path from "node:path";
import { createInterface } from "node:readline";
import type { Profile } from "./contracts.js";
import { assert, SafeError, sleep } from "./util.js";

export interface VerifiedTurnProfile {
  source: "codex-turn-context";
  threadId: string;
  turnId: string;
  model: string;
  effort: Profile["effort"];
}

const failure = "native_turn_profile_unconfirmed";
async function nativeFile(home: string, file: string, threadId: string) {
  const root = await realpath(path.join(home, "sessions"));
  const actual = await realpath(file);
  const relative = path.relative(root, actual);
  assert(relative && !relative.startsWith("..") && !path.isAbsolute(relative) &&
    path.basename(actual).endsWith(`-${threadId}.jsonl`), failure);
  return actual;
}

/** A resumed thread already has a header and history. Verify the header and skip its prior turns. */
export async function resumedTurnProfileOffset(home: string, file: string, threadId: string) {
  const actual = await nativeFile(home, file, threadId);
  const handle = await open(actual, "r");
  try {
    const stat = await handle.stat();
    assert(stat.isFile() && stat.size > 0, failure);
    const stream = handle.createReadStream({ end: Math.min(stat.size, 4 * 1024 * 1024) - 1, autoClose: false });
    const lines = createInterface({ input: stream, crlfDelay: Infinity });
    try {
      const first = await lines[Symbol.asyncIterator]().next();
      const header = JSON.parse(first.value ?? "null");
      assert(header?.type === "session_meta" && header.payload?.id === threadId, failure);
    } finally { lines.close(); stream.destroy(); }
    return { actual, size: stat.size, ino: stat.ino, dev: stat.dev };
  } finally { await handle.close(); }
}

/** The path comes from the owned app-server's thread/read response after completion. */
export async function readVerifiedTurnProfile(home: string, file: string, threadId: string, turnId: string,
  profile: Profile, signal: AbortSignal, prior?: Awaited<ReturnType<typeof resumedTurnProfileOffset>>): Promise<VerifiedTurnProfile> {
  const actual = await nativeFile(home, file, threadId);
  assert(!prior || prior.actual === actual, failure);
  // The app-server may finish flushing the last record after notifying turn/completed.
  for (const delay of [0, 100, 250, 500]) {
    signal.throwIfAborted();
    if (delay) await sleep(delay, signal);
    const handle = await open(actual, "r");
    try {
      const stat = await handle.stat();
      assert(stat.isFile(), failure);
      if (prior) assert(stat.dev === prior.dev && stat.ino === prior.ino && stat.size >= prior.size, failure);
      const start = prior?.size ?? 0;
      if (stat.size === start) continue;
      const stream = handle.createReadStream({ start, end: stat.size - 1, autoClose: false });
      const lines = createInterface({ input: stream, crlfDelay: Infinity });
      let identity = !!prior;
      let confirmed: VerifiedTurnProfile | undefined;
      try {
        for await (const line of lines) {
          if (!line.includes('"session_meta"') && !line.includes('"turn_context"')) continue;
          let entry;
          try { entry = JSON.parse(line); } catch { continue; }
          if (entry?.type === "session_meta") identity = entry.payload?.id === threadId;
          if (entry?.type !== "turn_context" || entry.payload?.turn_id !== turnId) continue;
          const { model, effort } = entry.payload;
          assert(model === profile.model && effort === profile.effort, "native_turn_profile_mismatch");
          confirmed = { source: "codex-turn-context", threadId, turnId, model, effort };
        }
      } finally { lines.close(); stream.destroy(); }
      if (identity && confirmed) return confirmed;
    } finally { await handle.close(); }
  }
  throw new SafeError(failure);
}

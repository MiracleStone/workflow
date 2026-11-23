import test from "node:test";
import assert from "node:assert/strict";
import { EventEmitter } from "node:events";
import { PassThrough } from "node:stream";
import { CodexRpc } from "../../src/runtime/codex.js";
import { parseCodexTokenUsage, type CodexTokenUsage } from "../../src/runtime/codex-token-usage.js";
import { Ledger } from "../../src/runtime/ledger.js";
import type { OwnedProcess } from "../../src/runtime/process.js";
import { fixture } from "./fixture.js";

const counters = (totalTokens: number) => ({ inputTokens: totalTokens - 10, cachedInputTokens: 5, outputTokens: 10,
  reasoningOutputTokens: 2, totalTokens });
const params = (n: number, threadId = "thread", turnId = "turn") => ({ threadId, turnId,
  tokenUsage: { last: counters(20), total: counters(n), modelContextWindow: 200_000 } });

test("usage parser keeps exact reported fields and refuses malformed or missing counters without estimating", () => {
  const reported = parseCodexTokenUsage(params(100))!;
  assert.deepEqual(reported.total, counters(100));
  assert.deepEqual(reported.last, counters(20));
  assert.equal(reported.source, "codex-app-server");
  assert.equal(reported.modelContextWindow, 200_000);
  assert(Number.isFinite(Date.parse(reported.observedAt)));
  const event = params(0);
  event.tokenUsage.last = { inputTokens: 0, cachedInputTokens: 0, outputTokens: 0, reasoningOutputTokens: 0, totalTokens: 0 };
  event.tokenUsage.total = event.tokenUsage.last;
  assert.equal(parseCodexTokenUsage(event)!.total.totalTokens, 0);
  for (const invalid of [undefined, {}, { ...params(100), turnId: undefined }, { ...params(100), threadId: "" },
    { ...params(100), tokenUsage: { total: counters(100) } },
    ...[-1, 1.5, NaN, Infinity, Number.MAX_SAFE_INTEGER + 1, "100"].map(inputTokens => ({
      ...params(100), tokenUsage: { ...params(100).tokenUsage, total: { ...counters(100), inputTokens } },
    }))]) assert.equal(parseCodexTokenUsage(invalid), undefined);
  const extended = { ...params(100), tokenUsage: { total: { ...counters(100), cacheWriteInputTokens: 4 }, last: counters(20),
    modelContextWindow: null, secret: "omit-me" } };
  assert.equal(parseCodexTokenUsage(extended)!.total.cacheWriteInputTokens, 4);
  assert(!JSON.stringify(parseCodexTokenUsage(extended)).includes("omit-me"));
});

test("owned App Server turn keeps the latest cumulative usage, including pre-reply notifications, without summing", async () => {
  const run = async (mode: "success" | "failure" | "unreported" | "early-completion") => {
    const child = Object.assign(new EventEmitter(), { stdout: new PassThrough(), stdin: new PassThrough() });
    const rpc = new CodexRpc({ child, birth: Promise.resolve({}), stop: async () => ({}) } as unknown as OwnedProcess);
    const observed: CodexTokenUsage[] = [];
    const send = (...events: unknown[]) => child.stdout.write(events.map(event => JSON.stringify(event) + "\n").join(""));
    const usage = (n: number, threadId = "thread", turnId = "turn") => ({ method: "thread/tokenUsage/updated", params: params(n, threadId, turnId) });
    child.stdin.on("data", bytes => {
      const request = JSON.parse(bytes.toString());
      const reply = (result: unknown) => send({ id: request.id, result });
      if (request.method === "initialize") reply({ codexHome: "F:/fixture" });
      if (request.method === "account/read") reply({ account: { type: "chatgpt" } });
      if (request.method === "account/rateLimits/read") reply({ rateLimits: null });
      if (request.method === "thread/start") reply({ thread: { id: "thread" }, model: "fixture", approvalPolicy: "never",
        sandbox: { type: "readOnly", networkAccess: false } });
      if (request.method === "turn/start") {
        if (mode !== "unreported") send(usage(100), usage(9_999, "another-thread"), usage(8_888, "thread", "another-turn"));
        if (mode === "early-completion") send({ method: "turn/completed", params: { threadId: "thread", turn: { id: "turn", status: "completed" } } });
        reply({ turn: { id: "turn" } });
        if (mode === "early-completion") return;
        setImmediate(() => {
          if (mode !== "unreported") send(usage(200), usage(200), usage(250), { method: "thread/tokenUsage/updated", params: { ...params(500), tokenUsage: {} } });
          send({ method: "turn/completed", params: { threadId: "thread", turn: { id: "turn", status: mode === "failure" ? "failed" : "completed" } } }, usage(999));
        });
      }
    });
    const execution = rpc.execute({ cwd: "F:/fixture", profile: { model: "fixture", effort: "low", sandbox: "read-only", network: false },
      prompt: "fixture", signal: new AbortController().signal, maxMs: 5_000, onThread: () => {}, onTurn: () => {},
      onTokenUsage: usage => observed.push(usage) });
    if (mode === "failure") await assert.rejects(execution, /native_execution_failed/);
    else {
      const result = await execution;
      assert.equal(result.tokenUsage?.total.totalTokens, mode === "unreported" ? undefined : mode === "early-completion" ? 100 : 250);
    }
    assert.deepEqual(observed.map(usage => usage.total.totalTokens), mode === "unreported" ? [] : mode === "early-completion" ? [100] : [100, 200, 200, 250]);
    assert(observed.every(usage => usage.threadId === "thread" && usage.turnId === "turn"));
    assert.equal(rpc.listenerCount("notification"), 0);
    child.stdout.write(JSON.stringify(usage(1000)) + "\n");
    assert.equal(observed.length, mode === "unreported" ? 0 : mode === "early-completion" ? 1 : 4);
  };
  await run("success");
  await run("failure");
  await run("unreported");
  await run("early-completion");
});

test("attempt usage survives reopen and historical attempts while stale, terminal and cancelled writes are fenced", async () => {
  const root = await fixture("codex-token-usage-ledger");
  let ledger = new Ledger(root);
  const prepare = (number: number) => {
    const attempt = ledger.prepare({ runId: "usage-run", nodePath: "develop", taskId: "develop", number,
      operationId: `operation-${number}`, group: "test", demand: { memoryBytes: 1, cpuUnits: 1, diskBytes: 1, exclusive: [] } });
    attempt.phase = "owned"; attempt.occupancy = true; attempt.turn = true;
    attempt.session = { provider: "codex", hostId: "host", sourceId: "source", providerInstanceId: "instance", threadId: `thread-${number}`, turnId: `turn-${number}` };
    ledger.put(attempt);
    return attempt;
  };
  const first = prepare(1), second = prepare(2);
  const usage = (n: number, attempt = first) => parseCodexTokenUsage(params(n, attempt.session!.threadId, attempt.session!.turnId))!;
  try {
    assert.equal(ledger.recordTokenUsage(first.id, usage(100)), true);
    assert.equal(ledger.recordTokenUsage(first.id, usage(100)), true);
    assert.equal(ledger.recordTokenUsage(first.id, usage(250)), true);
    assert.equal(ledger.recordTokenUsage(second.id, usage(999)), false);
    assert.equal(ledger.attempt(second.id).tokenUsage, undefined);
    assert.equal(ledger.recordTokenUsage(second.id, usage(300, second)), true);
    ledger.close(); ledger = new Ledger(root);
    assert.equal(ledger.attempt(first.id).tokenUsage!.total.totalTokens, 250);
    assert.equal(ledger.attempt(second.id).tokenUsage!.total.totalTokens, 300);
    for (const transition of ["completed", "delivering", "failed", "cancelled", "uncertain", "cancel", "no-turn", "released"] as const) {
      const attempt = ledger.attempt(first.id);
      attempt.phase = "owned"; attempt.cancel = false; attempt.occupancy = true; attempt.turn = true;
      if (transition === "cancel") attempt.cancel = true;
      else if (transition === "no-turn") attempt.turn = false;
      else if (transition === "released") attempt.occupancy = false;
      else attempt.phase = transition;
      ledger.put(attempt);
      assert.equal(ledger.recordTokenUsage(first.id, usage(999)), false, transition);
      assert.equal(ledger.attempt(first.id).tokenUsage!.total.totalTokens, 250);
    }
    ledger.setMeta("run-cancellation:usage-run", { requestId: "fixture-cancel", requestedAt: Date.now() });
    assert.equal(ledger.recordTokenUsage(second.id, usage(999, second)), false);
    assert.equal(ledger.attempt(second.id).tokenUsage!.total.totalTokens, 300);
  } finally { ledger.close(); }
});

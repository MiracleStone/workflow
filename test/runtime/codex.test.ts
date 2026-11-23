import test from "node:test";
import assert from "node:assert/strict";
import { EventEmitter } from "node:events";
import { PassThrough } from "node:stream";
import { setImmediate as nextEventLoop } from "node:timers/promises";
import { CodexRpc, NativeRpcError, TaskSessionWriterBusyError, providerCode, quotaBlocked } from "../../src/runtime/codex.js";
import type { OwnedProcess } from "../../src/runtime/process.js";
import { peerTools } from "../../src/runtime/peer.js";
import { Ledger } from "../../src/runtime/ledger.js";
import { fixture } from "./fixture.js";
import { hash, SafeError, safeCode } from "../../src/runtime/util.js";
test("structured provider errors affect quotas while arbitrary task words do not", () => {
  assert.equal(
    providerCode({ message: "rate limit authentication unauthorized 401" }),
    "native_execution_failed",
  );
  assert.equal(
    providerCode({ codexErrorInfo: "rateLimitExceeded" }),
    "provider_rate_limit",
  );
  assert.equal(
    providerCode({
      codexErrorInfo: { httpConnectionFailed: { httpStatusCode: 401 } },
    }),
    "provider_authentication",
  );
  assert.equal(quotaBlocked({ ordinaryUsageAllowed: false }), true);
  assert.equal(
    quotaBlocked({
      rateLimits: { rateLimitReachedType: "rate_limit_reached" },
    }),
    true,
  );
  assert.equal(
    quotaBlocked({ rateLimits: { primary: { usedPercent: 100 } } }),
    false,
  );
});
test("Codex credits cover ordinary exhaustion in their own bucket only", () => {
  const exhausted = {
    limitId: "codex",
    primary: { usedPercent: 100 },
    rateLimitReachedType: "rate_limit_reached",
  };
  const funded = { ...exhausted, credits: { hasCredits: true, unlimited: false } };
  const response = {
    ordinaryUsageAllowed: false,
    rateLimits: funded,
    rateLimitsByLimitId: { codex: funded },
  };
  assert.equal(quotaBlocked(response), false);
  assert.equal(quotaBlocked({ ...response, rateLimits: null }), false);
  for (const credits of [undefined, null, { hasCredits: false }]) {
    assert.equal(quotaBlocked({ ...response, rateLimits: { ...exhausted, credits } }), true);
  }
  assert.equal(quotaBlocked({
    ordinaryUsageAllowed: false,
    rateLimitsByLimitId: { codex_other: { ...funded, limitId: "codex_other" } },
  }), true);
  assert.equal(quotaBlocked({
    ...response,
    rateLimitsByLimitId: { codex: funded, codex_other: { ...exhausted, limitId: "codex_other" } },
  }), true);
  assert.equal(quotaBlocked({ ...response, rateLimits: { ...funded, spendControlReached: true } }), true);
  for (const rateLimitReachedType of [
    "workspace_owner_credits_depleted",
    "workspace_member_credits_depleted",
    "workspace_owner_usage_limit_reached",
    "workspace_member_usage_limit_reached",
  ]) {
    assert.equal(quotaBlocked({
      ...response,
      rateLimitsByLimitId: { codex: { ...funded, rateLimitReachedType } },
    }), true);
  }
});
test("native UTF-8 framing preserves every byte split and active quota notifications", () => {
  const bytes = Buffer.from(
    JSON.stringify({ method: "fixture", params: { text: "你好" } }) + "\n",
  );
  for (let split = 1; split < bytes.length; split++) {
    const child = Object.assign(new EventEmitter(), {
      stdout: new PassThrough(),
      stdin: new PassThrough(),
    });
    const owned = { child } as unknown as OwnedProcess;
    const rpc = new CodexRpc(owned);
    let output: unknown;
    rpc.on("notification", (_method, params) => (output = params));
    child.stdout.write(bytes.subarray(0, split));
    child.stdout.write(bytes.subarray(split));
    assert.deepEqual(output, { text: "你好" });
  }
  const child = Object.assign(new EventEmitter(), {
    stdout: new PassThrough(),
    stdin: new PassThrough(),
  });
  const feedback: string[] = [];
  new CodexRpc({ child } as unknown as OwnedProcess, (kind) =>
    feedback.push(kind),
  );
  child.stdout.write(
    JSON.stringify({
      method: "account/rateLimits/updated",
      params: { rateLimits: { rateLimitReachedType: "rate_limit_reached", credits: { hasCredits: true } } },
    }) + "\n",
  );
  assert.deepEqual(feedback, []);
  child.stdout.write(
    JSON.stringify({
      method: "account/rateLimits/updated",
      params: { rateLimits: { rateLimitReachedType: "rate_limit_reached" } },
    }) + "\n",
  );
  assert.deepEqual(feedback, ["rate-limit"]);
});

test("transport failures reject safely without EPIPE or follow-on frame exceptions", () => {
  const child = Object.assign(new EventEmitter(), {
    stdout: new PassThrough(),
    stdin: new PassThrough(),
  });
  const rpc = new CodexRpc({ child } as unknown as OwnedProcess);
  const closed: string[] = [];
  rpc.on("closed", (code) => closed.push(code));
  assert.doesNotThrow(() => child.stdin.emit("error", new Error("EPIPE")));
  assert.equal(closed.length, 1);
  assert.doesNotThrow(() =>
    child.stdout.write('{"id":7,"method":"approval"}\n'),
  );
});

test("unknown JSON-RPC failures retain only safe method/code/category/hash metadata through formal attempt persistence", async () => {
  const child = Object.assign(new EventEmitter(), { stdout: new PassThrough(), stdin: new PassThrough() });
  const rpc = new CodexRpc({ child } as unknown as OwnedProcess);
  const privateMessage = "SECRET-token fixture: authentication rate limit account@example.invalid 私密";
  child.stdin.once("data", bytes => {
    const request = JSON.parse(bytes.toString());
    child.stdout.write(JSON.stringify({ id: request.id, error: { code: -32000, message: privateMessage,
      codexErrorInfo: "SECRET-provider-extension", data: { token: "SECRET-data", account: { email: "SECRET-account" } } } }) + "\n");
  });
  let failure: NativeRpcError | undefined;
  await assert.rejects(rpc.request("thread/start", {}), error => {
    assert(error instanceof NativeRpcError); failure = error;
    assert.equal(safeCode(error), "native_execution_failed");
    assert.equal(error.message, "native_execution_failed");
    assert.deepEqual(error.diagnostic, { method: "thread/start", rpcCode: -32000, providerCategory: "unclassified",
      messageSha256: hash(privateMessage), messageBytes: Buffer.byteLength(privateMessage) });
    assert.equal(Object.isFrozen(error.diagnostic), true);
    assert.equal(Object.hasOwn(error, "cause"), false);
    assert(!JSON.stringify(error).includes("SECRET"));
    return true;
  });
  const root = await fixture("native-rpc-safe-attempt-diagnostic");
  const ledger = new Ledger(root);
  try {
    const attempt = ledger.prepare({ runId: "fixture-run", nodePath: "stage", number: 1, operationId: "fixture-operation", taskId: "stage", group: "fixture",
      demand: { memoryBytes: 1, cpuUnits: 1, diskBytes: 1, exclusive: [] } });
    attempt.phase = "failed";
    attempt.result = { code: safeCode(failure), evidence: [], nativeRpc: failure!.diagnostic };
    ledger.put(attempt);
    assert.deepEqual(ledger.attempt(attempt.id).result, attempt.result);
    const row = ledger.db.prepare("SELECT data FROM attempts WHERE id=?").get(attempt.id) as { data: string };
    assert(!row.data.includes("SECRET")); assert(!row.data.includes("account@example.invalid")); assert(!row.data.includes("私密"));
  } finally { ledger.close(); }
});

test("RPC diagnostic categories and methods are allowlisted and invalid numeric codes are omitted", () => {
  const unknown = new NativeRpcError("SECRET-method", { code: "SECRET-code", message: 42, data: { raw: "SECRET-body" } });
  assert.deepEqual(unknown.diagnostic, { method: "unknown", providerCategory: "unclassified" });
  assert.equal(new NativeRpcError("account/read", { codexErrorInfo: "unauthorized" }).diagnostic.providerCategory, "authentication");
  assert.equal(new NativeRpcError("turn/start", { data: { codexErrorInfo: "rateLimitExceeded" } }).diagnostic.providerCategory, "rate-limit");
  assert.equal(new NativeRpcError("initialize", { code: 1.5 }).diagnostic.rpcCode, undefined);
});

test("account lookup retries a workspace routing timeout once before creating a thread", async () => {
  const timeout = { code: -32603, message: "workspace routing discovery timed out" };
  for (const [first, second, expected] of [
    [timeout, null, ["account/read", "account/read", "account/rateLimits/read"]],
    [timeout, timeout, ["account/read", "account/read"]],
    [{ ...timeout, message: "other internal failure" }, null, ["account/read"]],
    [{ ...timeout, data: { codexErrorInfo: "unauthorized" } }, null, ["account/read"]],
  ] as const) {
    const child = Object.assign(new EventEmitter(), { stdout: new PassThrough(), stdin: new PassThrough() });
    const rpc = new CodexRpc({ child } as unknown as OwnedProcess);
    const calls: string[] = [];
    child.stdin.on("data", bytes => {
      const frame = JSON.parse(bytes.toString());
      calls.push(frame.method);
      const error = calls.length === 1 ? first : calls.length === 2 ? second : null;
      if (frame.method === "account/read") assert.deepEqual(frame.params, { refreshToken: false });
      const result = frame.method === "account/read" ? { account: { type: "chatgpt" } } : { rateLimits: null };
      child.stdout.write(JSON.stringify({ id: frame.id, ...(error ? { error } : { result }) }) + "\n");
    });
    if (expected.length === 3) assert.deepEqual(await rpc.account(), { authenticated: true, quota: "unknown" });
    else await assert.rejects(rpc.account(), NativeRpcError);
    assert.deepEqual(calls, expected);
  }
});

test("structured turn output uses the latest terminal item from the exact completed turn", async () => {
  const schema = { type: "object", properties: { title: { type: "string" } }, required: ["title"], additionalProperties: false };
  const item = (text: string, phase?: string | null, threadId = "thread", turnId = "turn", method = "item/completed") => ({
    method,
    params: { threadId, turnId, item: { type: "agentMessage", phase, text } },
  });
  const complete = (turnId: string) => ({ method: "turn/completed", params: { threadId: "thread", turn: { id: turnId, status: "completed" } } });
  const run = async (beforeReply: unknown[], afterReply: unknown[] = [], outputSchema: typeof schema | null = schema, confirmEphemeral = true, explicitEphemeral = false, retained = false) => {
    const child = Object.assign(new EventEmitter(), { stdout: new PassThrough(), stdin: new PassThrough() });
    const owned = { child, birth: Promise.resolve({}), stop: async () => ({}) } as unknown as OwnedProcess;
    const rpc = new CodexRpc(owned);
    let forwarded: unknown, ephemeralRequested: unknown, turnStarted = false, title: unknown;
    child.stdin.on("data", (bytes) => {
      const frame = JSON.parse(bytes.toString());
      const send = (...frames: unknown[]) => child.stdout.write(frames.map(entry => JSON.stringify(entry) + "\n").join(""));
      const reply = (result: unknown) => send({ id: frame.id, result });
      if (frame.method === "initialize") reply({ codexHome: "F:/fixture" });
      if (frame.method === "account/read") reply({ account: { type: "chatgpt" } });
      if (frame.method === "account/rateLimits/read") reply({ rateLimits: null });
      if (frame.method === "thread/start") {
        ephemeralRequested = frame.params.ephemeral;
        reply({ thread: { id: "thread", ...(outputSchema || explicitEphemeral ? { ephemeral: retained ? false : confirmEphemeral } : {}) },
          model: "test", approvalPolicy: "never", sandbox: { type: "readOnly", networkAccess: false } });
      }
      if (frame.method === "thread/name/set") {
        assert.equal(frame.params.threadId, "thread");
        title = frame.params.name;
        reply({});
      }
      if (frame.method === "turn/start") {
        turnStarted = true;
        forwarded = frame.params.outputSchema;
        send(...beforeReply, { id: frame.id, result: { turn: { id: "turn" } } });
        setImmediate(() => send(complete("foreign"), ...afterReply, complete("turn"), item('{"title":"too late"}', "final_answer")));
      }
    });
    const execution = rpc.execute({ cwd: "F:/fixture", profile: { model: "test", effort: "low", sandbox: "read-only", network: false },
      prompt: "fixture", signal: new AbortController().signal, maxMs: 5000, outputSchema: outputSchema ?? undefined,
      ...(retained ? { sessionPersistence: "retained", sessionTitle: "Nomi · development" } : {}),
      ...(explicitEphemeral ? { ephemeral: true } : {}), onThread: () => {}, onTurn: () => {} });
    if (!confirmEphemeral) {
      await assert.rejects(execution, /ephemeral_session_unconfirmed/);
      assert.equal(ephemeralRequested, true);
      assert.equal(turnStarted, false);
      return;
    }
    const result = await execution;
    assert.equal(ephemeralRequested, (outputSchema !== null || explicitEphemeral) && !retained);
    assert.equal(title, retained ? "Nomi · development" : undefined);
    assert.deepEqual(forwarded, outputSchema ?? undefined);
    return result;
  };
  const identity = { threadId: "thread", turnId: "turn" };
  assert.deepEqual(await run([], [item('{"title":"kept"}', "final_answer")], schema, true, false, true),
    { ...identity, structuredOutput: { title: "kept" } });
  assert.deepEqual(await run([
    item('{"title":"early final"}', "final_answer"),
    item('{"title":"foreign turn"}', "final_answer", "thread", "foreign"),
    item('{"title":"foreign thread"}', "final_answer", "foreign"),
  ], [
    item('{"title":"最后"}', "final_answer"),
    item('{"title":"commentary"}', "commentary"),
    item('{"title":"partial answer"}', "partial_answer"),
    item('{"title":"unknown phase"}', "unknown"),
    item('{"title":"phase missing after explicit"}'),
    item('{"title":"partial"}', "final_answer", "thread", "turn", "item/agentMessage/delta"),
  ]), { ...identity, structuredOutput: { title: "最后" } });
  assert.deepEqual(await run([item('{"title":"legacy"}', null), complete("turn")]), { ...identity, structuredOutput: { title: "legacy" } });
  assert.deepEqual(await run([], [item('{"title":"commentary"}', "commentary")]), identity);
  assert.deepEqual(await run([], [item('{"title":"ordinary"}', "final_answer")], null), identity);
  await run([], [], schema, false);
  assert.deepEqual(await run([], [], null, true, true), identity);
  await run([], [], null, false, true);
  for (const invalid of ["SECRET invalid JSON", "[]", "null", JSON.stringify({ title: "中".repeat(90_000) })]) {
    assert.deepEqual(await run([], [item('{"title":"previous"}', "final_answer"), item(invalid, "final_answer")]), identity);
  }
});

test("retained session waits only for the requested native writer to release", async () => {
  const run = async (message: string, headStatus = "interrupted") => {
    const child = Object.assign(new EventEmitter(), { stdout: new PassThrough(), stdin: new PassThrough() });
    const owned = { child, birth: Promise.resolve({}), stop: async () => ({}) } as unknown as OwnedProcess;
    const rpc = new CodexRpc(owned);
    const requests: string[] = [];
    let resumes = 0;
    child.stdin.on("data", bytes => {
      const frame = JSON.parse(bytes.toString());
      const send = (entry: unknown) => child.stdout.write(JSON.stringify(entry) + "\n");
      const reply = (result: unknown) => send({ id: frame.id, result });
      requests.push(frame.method);
      if (frame.method === "initialize") reply({ codexHome: "F:/fixture" });
      if (frame.method === "account/read") reply({ account: { type: "chatgpt" } });
      if (frame.method === "account/rateLimits/read") reply({ rateLimits: null });
      if (frame.method === "thread/resume") {
        assert.equal(frame.params.threadId, "thread");
        assert.equal(frame.params.sandbox, "read-only");
        if (++resumes === 1) send({ id: frame.id, error: { code: -32600, message } });
        else reply({ thread: { id: "thread", ephemeral: false, status: { type: "idle" } }, cwd: "F:/fixture",
          model: "test", approvalPolicy: "never", sandbox: { type: "readOnly", networkAccess: false } });
      }
      if (frame.method === "thread/turns/list") reply({ data: [{ id: "old-turn", status: headStatus }] });
      if (frame.method === "turn/start") {
        assert.equal(frame.params.threadId, "thread");
        reply({ turn: { id: "next-turn" } });
        send({ method: "turn/completed", params: { threadId: "thread", turn: { id: "next-turn", status: "completed" } } });
      }
    });
    const exact = "thread thread already has an active writer";
    const execution = rpc.execute({ cwd: "F:/fixture", profile: { model: "test", effort: "low", sandbox: "read-only", network: false },
      signal: new AbortController().signal, prompt: "fixture", sessionPersistence: "retained",
      outputSchema: { type: "object", additionalProperties: false }, onThread: () => {}, onTurn: () => {},
      taskSession: { threadId: "thread", lastTurnId: "old-turn", operationId: "stable", interruptedTurnRequired: true, beforeTurn: () => {} },
    });
    if (message !== exact) await assert.rejects(execution, NativeRpcError);
    else if (headStatus !== "interrupted") await assert.rejects(execution, { code: "task_session_history_changed" });
    else assert.deepEqual(await execution, { threadId: "thread", turnId: "next-turn" });
    assert.equal(resumes, message === exact ? 2 : 1);
    assert.equal(requests.filter(method => method === "turn/start").length, message === exact && headStatus === "interrupted" ? 1 : 0);
    assert(!requests.includes("thread/start"));
  };
  await run("thread thread already has an active writer");
  await run("thread thread already has an active writer", "completed");
  await run("thread foreign already has an active writer");
  await run("thread resume not allowed");
});

for (const [outcome, title] of [
  ["resumed", "opt-in writer wait resumes the original retained session beyond the legacy retry limit"],
  ["cancelled", "cancelling a writer wait ignores a late native resume"],
  ["legacy", "bounded writer wait reports a typed error with the exact native diagnostic"],
] as const) test(title, async t => {
  t.mock.timers.enable({ apis: ["setTimeout"] });
  const child = Object.assign(new EventEmitter(), { stdout: new PassThrough(), stdin: new PassThrough() });
  const owned = { child, birth: Promise.resolve({}), stop: async () => ({}) } as unknown as OwnedProcess;
  const rpc = new CodexRpc(owned), signal = new AbortController();
  const original = "original-thread", checkpoint = "old-turn";
  const message = `thread ${original} already has an active writer`;
  const requests: string[] = [], events: string[] = [];
  let resumes = 0, lateResume: (() => void) | undefined;
  child.stdin.on("data", bytes => {
    const frame = JSON.parse(bytes.toString());
    const send = (entry: unknown) => child.stdout.write(JSON.stringify(entry) + "\n");
    const reply = (result: unknown) => send({ id: frame.id, result });
    requests.push(frame.method);
    if (frame.method === "initialize") reply({ codexHome: "F:/fixture" });
    if (frame.method === "account/read") reply({ account: { type: "chatgpt" } });
    if (frame.method === "account/rateLimits/read") reply({ rateLimits: null });
    if (frame.method === "thread/resume") {
      assert.equal(frame.params.threadId, original);
      const acceptResume = () => reply({ thread: { id: original, ephemeral: false, status: { type: "idle" } }, cwd: "F:/fixture",
        model: "test", approvalPolicy: "never", sandbox: { type: "readOnly", networkAccess: false } });
      resumes++;
      if (outcome === "cancelled" && resumes === 2) lateResume = acceptResume;
      else if (outcome === "resumed" && resumes === 7) acceptResume();
      else send({ id: frame.id, error: { code: -32600, message } });
    }
    if (frame.method === "thread/turns/list") {
      events.push("history");
      assert.equal(frame.params.threadId, original);
      reply({ data: [{ id: checkpoint, status: "completed" }] });
    }
    if (frame.method === "turn/start") {
      assert.equal(frame.params.threadId, original);
      assert.equal(frame.params.clientUserMessageId, "stable-operation");
      reply({ turn: { id: "new-turn" } });
      send({ method: "turn/completed", params: { threadId: original, turn: { id: "new-turn", status: "completed" } } });
    }
  });
  const execution = rpc.execute({ cwd: "F:/fixture", profile: { model: "test", effort: "low", sandbox: "read-only", network: false },
    signal: signal.signal, prompt: "fixture", sessionPersistence: "retained", outputSchema: { type: "object", additionalProperties: false },
    ...(outcome !== "legacy" && { onWriterWait: (waiting: boolean) => events.push(waiting ? "waiting" : "released") }),
    onThread: id => events.push(id), onTurn: id => events.push(id),
    taskSession: { threadId: original, lastTurnId: checkpoint, operationId: "stable-operation",
      beforeTurn: () => events.push("dispatch"), replaceUnavailable: () => events.push("replacement") },
  });
  await nextEventLoop();
  assert.equal(resumes, 1);
  assert.deepEqual(events, outcome === "legacy" ? [] : ["waiting"]);
  if (outcome === "cancelled") {
    t.mock.timers.tick(250);
    await nextEventLoop();
    assert(lateResume);
    const aborted = assert.rejects(execution, { code: "cancelled" });
    signal.abort(new SafeError("cancelled"));
    await aborted;
    lateResume();
    await nextEventLoop();
    assert.deepEqual(events, ["waiting", "released"]);
  } else {
    const settled = outcome === "legacy" ? assert.rejects(execution, error => {
      assert(error instanceof TaskSessionWriterBusyError);
      assert.equal(safeCode(error), "task_session_writer_busy");
      assert.deepEqual(error.diagnostic, { method: "thread/resume", rpcCode: -32600, providerCategory: "unclassified",
        messageSha256: hash(message), messageBytes: Buffer.byteLength(message) });
      return true;
    }) : execution;
    for (const delay of [250, 500, 1000, 2000, 4000]) {
      t.mock.timers.tick(delay);
      await nextEventLoop();
    }
    assert.equal(resumes, 6);
    if (outcome === "resumed") {
      assert.deepEqual(events, ["waiting"]);
      t.mock.timers.tick(4000);
      assert.deepEqual(await settled, { threadId: original, turnId: "new-turn" });
      assert.deepEqual(events, ["waiting", "released", "history", original, "dispatch", "new-turn"]);
    } else {
      await settled;
      assert.deepEqual(events, []);
    }
  }
  assert(!requests.includes("thread/start"));
  assert.equal(requests.filter(method => method === "turn/start").length, outcome === "resumed" ? 1 : 0);
});

test("retained reviewer handoff requires both completed checkpoints on the resumed thread", async () => {
  const original = { id: "original-turn", status: "completed" };
  const supplemental = { id: "supplemental-turn", status: "completed" };
  const run = async (history: unknown[], error?: string, activeThreadId: string | null = "thread") => {
    const child = Object.assign(new EventEmitter(), { stdout: new PassThrough(), stdin: new PassThrough() });
    const owned = { child, birth: Promise.resolve({}), stop: async () => ({}) } as unknown as OwnedProcess;
    const rpc = new CodexRpc(owned), requests: string[] = [];
    const callbacks: string[] = [];
    child.stdin.on("data", bytes => {
      const frame = JSON.parse(bytes.toString());
      const send = (entry: unknown) => child.stdout.write(JSON.stringify(entry) + "\n");
      const reply = (result: unknown) => send({ id: frame.id, result });
      requests.push(frame.method);
      if (frame.method === "initialize") reply({ codexHome: "F:/fixture" });
      if (frame.method === "account/read") reply({ account: { type: "chatgpt" } });
      if (frame.method === "account/rateLimits/read") reply({ rateLimits: null });
      if (frame.method === "thread/resume") {
        assert.equal(frame.params.threadId, "thread");
        if (error) send({ id: frame.id, error: { code: -32600, message: error } });
        else reply({ thread: { id: "thread", ephemeral: false, status: { type: "idle" } }, cwd: "F:/fixture",
          model: "test", approvalPolicy: "never", sandbox: { type: "readOnly", networkAccess: false } });
      }
      if (frame.method === "thread/turns/list") {
        assert.deepEqual(frame.params, { threadId: "thread", cursor: null, limit: 2, sortDirection: "desc", itemsView: "summary" });
        reply({ data: history });
      }
      if (frame.method === "turn/start") {
        assert.equal(frame.params.threadId, "thread");
        assert.equal(frame.params.clientUserMessageId, "formal-operation");
        reply({ turn: { id: "formal-turn" } });
        send({ method: "turn/completed", params: { threadId: "thread", turn: { id: "formal-turn", status: "completed" } } });
      }
    });
    const execution = rpc.execute({ cwd: "F:/fixture", profile: { model: "test", effort: "low", sandbox: "read-only", network: false },
      signal: new AbortController().signal, prompt: "fixture", sessionPersistence: "retained",
      outputSchema: { type: "object", additionalProperties: false }, onThread: id => callbacks.push(id), onTurn: id => callbacks.push(id),
      taskSession: { threadId: activeThreadId ?? undefined, lastTurnId: original.id, handoffTurnId: supplemental.id,
        operationId: "formal-operation", beforeTurn: () => callbacks.push("dispatch"), replaceUnavailable: () => callbacks.push("replace") },
    });
    return { execution, requests, callbacks };
  };

  const valid = await run([supplemental, original]);
  assert.deepEqual(await valid.execution, { threadId: "thread", turnId: "formal-turn" });
  assert.deepEqual(valid.callbacks, ["thread", "dispatch", "formal-turn"]);
  assert.deepEqual(valid.requests.slice(-3), ["thread/resume", "thread/turns/list", "turn/start"]);

  for (const history of [[supplemental], [original, supplemental], [{ ...supplemental, id: "other" }, original],
    [supplemental, { ...original, id: "other" }], [{ ...supplemental, status: "failed" }, original],
    [supplemental, { ...original, status: "interrupted" }]]) {
    const rejected = await run(history);
    await assert.rejects(rejected.execution, { code: "task_session_history_changed" });
    assert.deepEqual(rejected.requests.slice(-2), ["thread/resume", "thread/turns/list"]);
    assert.deepEqual(rejected.callbacks, []);
  }
  const unavailable = await run([], "no rollout found for thread id thread");
  await assert.rejects(unavailable.execution, NativeRpcError);
  assert.equal(unavailable.requests.at(-1), "thread/resume");
  assert.deepEqual(unavailable.callbacks, []);
  const noOwner = await run([], undefined, null);
  await assert.rejects(noOwner.execution, { code: "task_session_history_changed" });
  assert(!noOwner.requests.some(method => method.startsWith("thread/") || method.startsWith("turn/")));
  assert.deepEqual(noOwner.callbacks, []);
});

test("dynamic peer tools require exact thread/turn identity and do not approve other interactions", async () => {
  const child = Object.assign(new EventEmitter(), { stdout: new PassThrough(), stdin: new PassThrough() });
  const owned = { child, birth: Promise.resolve({}), stop: async () => ({}) } as unknown as OwnedProcess;
  const rpc = new CodexRpc(owned), calls: string[] = [], results: { id: string; result?: { success: boolean }; error?: unknown }[] = [];
  let buffer = "", experimental = false, declared = false;
  const receive = (frame: unknown) => child.stdout.write(JSON.stringify(frame) + "\n");
  child.stdin.on("data", (bytes) => {
    buffer += bytes.toString();
    for (;;) {
      const end = buffer.indexOf("\n"); if (end < 0) break;
      const frame = JSON.parse(buffer.slice(0, end)); buffer = buffer.slice(end + 1);
      const reply = (result: unknown) => receive({ id: frame.id, result });
      if (frame.method === "initialize") { experimental = frame.params.capabilities.experimentalApi; reply({ codexHome: "F:/fixture" }); }
      if (frame.method === "account/read") reply({ account: { type: "chatgpt" } });
      if (frame.method === "account/rateLimits/read") reply({ rateLimits: null });
      if (frame.method === "thread/start") { declared = frame.params.dynamicTools.length === 3; reply({ thread: { id: "thread" }, model: "test", approvalPolicy: "never", sandbox: { type: "readOnly", networkAccess: false } }); }
      if (frame.method === "turn/start") {
        child.stdout.write(JSON.stringify({ id: frame.id, result: { turn: { id: "turn" } } }) + "\n"
          + JSON.stringify({ id: "valid", method: "item/tool/call", params: { threadId: "thread", turnId: "turn", tool: "peer_status", arguments: {}, callId: "one" } }) + "\n"
          + JSON.stringify({ id: "foreign", method: "item/tool/call", params: { threadId: "other", turnId: "turn", tool: "peer_status", arguments: {}, callId: "two" } }) + "\n"
          + JSON.stringify({ id: "approval", method: "item/commandExecution/requestApproval", params: {} }) + "\n");
        setImmediate(() => receive({ method: "turn/completed", params: { threadId: "thread", turn: { id: "turn", status: "completed" } } }));
      }
      if (typeof frame.id === "string") results.push(frame);
    }
  });
  await rpc.execute({ cwd: "F:/fixture", profile: { model: "test", effort: "low", sandbox: "read-only", network: false }, prompt: "fixture", signal: new AbortController().signal, maxMs: 5000,
    tools: peerTools, toolCall: (tool) => { calls.push(tool); return { immediate: true }; }, onThread: () => {}, onTurn: () => {} });
  assert.equal(experimental, true); assert.equal(declared, true); assert.deepEqual(calls, ["peer_status"]);
  assert.equal(results.find((row) => row.id === "valid")!.result!.success, true);
  assert.equal(results.find((row) => row.id === "foreign")!.result!.success, false);
  assert.ok(results.find((row) => row.id === "approval")!.error);
});

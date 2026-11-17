import test from "node:test";
import assert from "node:assert/strict";
import { readFile, readdir } from "node:fs/promises";
import path from "node:path";
import { Host } from "../../src/runtime/host.js";
import { Ledger, type Attempt } from "../../src/runtime/ledger.js";
import { SafeError } from "../../src/runtime/util.js";
import { fixture } from "./fixture.js";
import { config } from "./config.js";

async function setup() {
  const root = await fixture("stage-d-native-control"), ledger = new Ledger(root);
  const attempt = { id: "attempt", runId: "run", nodePath: "task", taskId: "task", number: 0, phase: "owned", cancel: false,
    session: { provider: "codex", hostId: "host", providerInstanceId: "provider", sourceId: "source", threadId: "thread", turnId: "turn" } } as Attempt;
  ledger.put(attempt);
  const sent: string[] = [];
  let question = true;
  const rpc = { request: async () => { sent.push("input"); return {}; },
    steer: async () => rpc.request(),
    validateAnswer: (id: string, answers: unknown) => {
      if (!question || id !== "question") throw new SafeError("native_interaction_expired");
      if (JSON.stringify(answers) !== '{"choice":{"answers":["yes"]}}') throw new SafeError("invalid_native_answers");
    }, answer: () => { question = false; sent.push("answer"); } };
  const host = Object.assign(Object.create(Host.prototype) as Host, { config, ledger, remote: {}, active: new Map([[attempt.id, { rpc }]]) });
  return { root, ledger, host, sent, rpc };
}
test("deterministic native validation remains rejected across retries without persisting bodies", async () => {
  const s = await setup();
  try {
    const cases = [
      ["input", { text: "", expectedTurnId: "turn" }, "invalid_native_input"],
      ["input", { text: "x".repeat(8193), expectedTurnId: "turn" }, "invalid_native_input"],
      ["input", { text: "NATIVE_INPUT_CANARY", expectedTurnId: "old" }, "native_turn_changed"],
      ["answer", { interactionId: "old", answers: {} }, "native_interaction_expired"],
      ["answer", { interactionId: "question", answers: { choice: { answers: [] } } }, "invalid_native_answers"],
    ] as const;
    for (let n = 0; n < cases.length; n++) {
      const [operation, params, code] = cases[n]!;
      assert.deepEqual(await s.host.interact("attempt", operation, `request-${n}`, params), { requestId: `request-${n}`, status: "rejected", code });
      assert.deepEqual(await s.host.interact("attempt", operation, `request-${n}`, params), { requestId: `request-${n}`, status: "rejected", code, replayed: false });
    }
    assert.equal(s.sent.length, 0);
    await assert.rejects(s.host.interact("attempt", "input", "pre-abort", { text: "NATIVE_INPUT_CANARY", expectedTurnId: "turn" }, "owner", AbortSignal.abort()), /control_read_aborted/);
    assert.equal(s.ledger.getMeta("native-control:pre-abort"), null);
    assert.equal(s.sent.length, 0);
    s.ledger.db.exec("PRAGMA wal_checkpoint(FULL)");
    for (const file of await readdir(s.root)) if (file.startsWith("host.sqlite")) assert.equal((await readFile(path.join(s.root, file))).includes(Buffer.from("NATIVE_INPUT_CANARY")), false);
  } finally { s.ledger.close(); }
});

test("trusted local input commands retain exact attempt binding and reject unsupported backend controls before send", async () => {
  const s = await setup();
  try {
    const params = { attemptId: "attempt", requestId: "local-input", expectedTurnId: "turn", text: "LOCAL_INPUT_BODY" };
    assert.deepEqual(await s.host.dispatch("input", params), { requestId: "local-input", status: "accepted" });
    assert.deepEqual(await s.host.dispatch("receipt", { attemptId: "attempt", targetRequestId: "local-input" }), { requestId: "local-input", status: "accepted", replayed: false });
    assert.deepEqual(await s.host.dispatch("input", params), { requestId: "local-input", status: "accepted", replayed: false });
    assert.deepEqual(s.sent, ["input"]);
    Object.assign(s.host, { config: { ...config, backend: { provider: "pi", providerId: "minimax-cn" } } });
    assert.deepEqual(await s.host.dispatch("input", { ...params, requestId: "unsupported-input" }), { requestId: "unsupported-input", status: "rejected", code: "backend_steer_unsupported" });
    assert.deepEqual(await s.host.dispatch("answer", { attemptId: "attempt", requestId: "unsupported-answer", interactionId: "question", answers: { choice: { answers: ["yes"] } } }), { requestId: "unsupported-answer", status: "rejected", code: "backend_questions_unsupported" });
    assert.deepEqual(s.sent, ["input"]);
    const capabilities = await s.host.dispatch("capabilities", {}) as Record<string, unknown>;
    assert.equal(capabilities.provider, "pi");
    assert.equal(capabilities.steer, false);
    assert.equal(capabilities.questions, false);
    assert.equal(capabilities.ownership, "per-attempt-job");
  } finally { s.ledger.close(); }
});
test("native input receipt survives a lost reply and never sends the same operation twice", async () => {
  const s = await setup();
  try {
    s.rpc.request = async () => { s.sent.push("input"); throw new SafeError("native_transport_closed"); };
    const params = { text: "NATIVE_INPUT_CANARY", expectedTurnId: "turn" };
    assert.deepEqual(await s.host.interact("attempt", "input", "lost", params), { requestId: "lost", status: "unknown", code: "native_transport_closed" });
    s.host.active.clear();
    assert.deepEqual(await s.host.interact("attempt", "input", "lost", params), { requestId: "lost", status: "unknown", code: "native_transport_closed", replayed: false });
    assert.deepEqual(s.sent, ["input"]);
    await assert.rejects(s.host.interact("attempt", "input", "lost", params, "different-user"), /request_content_mismatch/);
  } finally { s.ledger.close(); }
});
test("answers validate before the uncertainty receipt and are never replayed after native send", async () => {
  const s = await setup();
  try {
    const params = { interactionId: "question", answers: { choice: { answers: ["yes"] } } };
    assert.deepEqual(await s.host.interact("attempt", "answer", "answer", params), { requestId: "answer", status: "unknown" });
    assert.deepEqual(await s.host.interact("attempt", "answer", "answer", params), { requestId: "answer", status: "unknown", replayed: false });
    assert.deepEqual(s.sent, ["answer"]);
    assert.deepEqual(await s.host.interact("attempt", "answer", "late", params), { requestId: "late", status: "rejected", code: "native_interaction_expired" });
  } finally { s.ledger.close(); }
});
test("receipt queries cannot create an input operation and are scoped to the original subject and attempt", async () => {
  const s = await setup();
  try {
    assert.deepEqual(await s.host.interact("attempt", "receipt", "query", { targetRequestId: "missing" }), { requestId: "missing", status: "not-recorded" });
    assert.equal(s.ledger.getMeta("native-control:missing"), null); assert.equal(s.sent.length, 0);
    await s.host.interact("attempt", "input", "sent", { text: "NATIVE_INPUT_CANARY", expectedTurnId: "turn" });
    s.host.active.clear();
    assert.deepEqual(await s.host.interact("attempt", "receipt", "query-2", { targetRequestId: "sent" }), { requestId: "sent", status: "accepted", replayed: false });
    await assert.rejects(s.host.interact("attempt", "receipt", "query-3", { targetRequestId: "sent" }, "different-user"), /control_scope_rejected/);
    assert.deepEqual(s.sent, ["input"]);
  } finally { s.ledger.close(); }
});

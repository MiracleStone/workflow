import test from "node:test";
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { mkdir, writeFile } from "node:fs/promises";
import path from "node:path";
import { lockRun, taskWorkspacePath, type LockedRun } from "../../src/runtime/contracts.js";
import { Ledger, type Attempt } from "../../src/runtime/ledger.js";
import { openTaskSession } from "../../src/runtime/task-session.js";
import { atomicJson, hash } from "../../src/runtime/util.js";
import { config } from "./config.js";
import { fixture } from "./fixture.js";

test("first reviewer adoption carries an explicit supplemental turn beside the original proof", async () => {
  const root = await fixture("task-session-reviewer-handoff");
  const settings = { ...config, workspaceRoot: root };
  const workspaceId = randomUUID(), workspace = taskWorkspacePath(root, workspaceId);
  await mkdir(workspace, { recursive: true });
  await writeFile(path.join(workspace, "prompt.md"), "Review the change.");
  const projectFile = path.join(root, "project.json"), contractFile = path.join(root, "contract.json");
  await atomicJson(projectFile, { id: "project", root: workspace, revision: "revision", inputs: [] });
  const task = {
    id: "review", role: "verifier", dependsOn: [], retries: 0, template: "small", group: "main", profile: "test",
    cwd: ".", promptFile: "prompt.md", demand: config.templates.small!.minimum, sessionPersistence: "retained",
    evidence: [{ id: "result", file: "result.json", independent: true }],
    structuredOutput: { obligation: "result", schema: { type: "object", additionalProperties: false } },
  };
  const lock = async (id: string, fields: Record<string, unknown> = {}) => {
    await atomicJson(contractFile, { id: "workflow", tasks: [{ ...task, ...fields }] });
    return lockRun(id, projectFile, contractFile, settings, hash("runtime"), workspaceId);
  };
  const threadId = randomUUID(), originalTurnId = randomUUID(), handoffTurnId = randomUUID(), nextTurnId = randomUUID();
  const predecessor = { operationId: randomUUID(), threadId, handoffTurnId };
  const binding = { key: hash("reviewer"), role: "reviewer", forbiddenThreadId: randomUUID(), predecessor };
  await assert.rejects(lock("invalid-handoff", { taskSession: { ...binding, predecessor: { ...predecessor, handoffTurnId: "invalid" } } }),
    { code: "invalid_task_session_predecessor" });
  await assert.rejects(lock("developer-handoff", { role: "worker", taskSession: { key: binding.key, role: "developer", predecessor } }),
    { code: "invalid_task_session_predecessor" });
  await assert.rejects(lock("no-predecessor", { taskSession: { ...binding, predecessor: undefined, handoffTurnId } }),
    { code: "invalid_task_session" });

  const priorRun = await lock("prior"), currentRun = await lock("current", { taskSession: binding });
  const currentTask = currentRun.contract.tasks[0]!;
  assert.deepEqual(currentTask.taskSession?.predecessor, predecessor);
  const device = { hostId: "host", providerInstanceId: "provider", sourceId: "source" };
  const ledger = new Ledger(path.join(root, "ledger"));
  const prepare = (run: LockedRun) => ledger.prepare({ runId: run.id, taskId: task.id, nodePath: task.id, number: 0,
    operationId: `sha256:${hash(run.id)}`, demand: task.demand, group: task.group, workspace });
  const complete = (attempt: Attempt, turnId: string) => ledger.put({ ...attempt, phase: "completed", occupancy: false, turn: false,
    session: { provider: "codex", ...device, threadId, turnId }, result: { code: "success", evidence: [] },
    proof: { token: attempt.token, kind: "empty-job", jobName: "fixture", at: new Date().toISOString() },
  });
  try {
    ledger.submit(randomUUID(), currentRun);
    const current = prepare(currentRun);
    assert.throws(() => openTaskSession(ledger, currentRun, currentTask, current, device, 0),
      { code: "task_session_predecessor_unproven" });
    assert.equal(ledger.getMeta(`task-session-adoption:${binding.key}`), null);

    ledger.submit(predecessor.operationId, priorRun);
    const prior = prepare(priorRun);
    complete(prior, originalTurnId);
    const session = openTaskSession(ledger, currentRun, currentTask, current, device, 0)!;
    assert.equal(session.threadId, threadId);
    assert.equal(session.lastTurnId, originalTurnId);
    assert.equal(session.handoffTurnId, handoffTurnId);
    assert.throws(() => session.replaceUnavailable(threadId), { code: "task_session_replacement_unproven" });
    session.bindThread(threadId);
    const adoption = ledger.getMeta(`task-session-adoption:${binding.key}`) as { predecessor: unknown; turnId: unknown };
    assert.deepEqual(adoption.predecessor, predecessor);
    assert.equal(adoption.turnId, originalTurnId);

    ledger.put({ ...current, phase: "owned", occupancy: true, turn: true, session: { provider: "codex", ...device, threadId } });
    session.beforeTurn();
    session.bindTurn(nextTurnId);
    complete(current, nextTurnId);
    const followingRun = await lock("following", { taskSession: binding });
    const following = openTaskSession(ledger, followingRun, followingRun.contract.tasks[0]!, prepare(followingRun), device, 0)!;
    assert.equal(following.threadId, threadId);
    assert.equal(following.lastTurnId, nextTurnId);
    assert.equal(following.handoffTurnId, undefined);
  } finally { ledger.close(); }
});

test("local exit reconciliation clears the writer wait only after proof", async () => {
  const ledger = new Ledger(await fixture("task-session-writer-exit"));
  try {
    const attempt = ledger.prepare({ runId: "fixture", nodePath: "review", number: 0, operationId: hash("review"),
      taskId: "review", group: "main", demand: config.templates.small!.minimum });
    ledger.put({ ...attempt, phase: "uncertain", occupancy: true, turn: true, waitingFor: "thread-writer" });
    const proof = { token: attempt.token, jobName: `Local\\AgentsTeam-${attempt.token}`,
      kind: "empty-job" as const, at: new Date().toISOString() };
    assert.throws(() => ledger.release(attempt.id, { ...proof, token: "wrong-token" }), { code: "exit_proof_required" });
    assert.equal(ledger.attempt(attempt.id).waitingFor, "thread-writer");
    assert.equal(ledger.attempt(attempt.id).occupancy, true);

    ledger.release(attempt.id, proof);
    const exited = ledger.attempt(attempt.id);
    assert.equal(exited.waitingFor, undefined);
    assert.equal(exited.occupancy, false);
    assert.deepEqual(exited.proof, proof);
  } finally { ledger.close(); }
});

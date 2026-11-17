import test from "node:test";
import assert from "node:assert/strict";
import path from "node:path";
import { randomUUID } from "node:crypto";
import { mkdir, readFile, symlink, writeFile } from "node:fs/promises";
import { prepareWorkspace } from "../../src/runtime/workspace.js";
import { canonical, hash } from "../../src/runtime/util.js";
import { taskWorkspacePath, type LockedRun, type Task } from "../../src/runtime/contracts.js";
import { Host } from "../../src/runtime/host.js";
import { collectEvidence, verifyEvidence } from "../../src/runtime/evidence.js";
import type { Attempt } from "../../src/runtime/ledger.js";
import { config } from "./config.js";
import { fixture } from "./fixture.js";

test("unbounded local workspaces copy complete locked inputs while preserving exclusive creation and SHA checks", async () => {
  const root = await fixture("unbounded-workspace");
  const source = path.join(root, "source");
  await mkdir(source);
  const input = path.join(source, "input.txt");
  const bytes = Buffer.alloc(384 * 1024, "test input");
  await writeFile(input, bytes);
  const task: Task = {
    id: "node", cwd: source, promptFile: "input.txt", group: "main", profile: "test", role: "worker", template: "small",
    dependsOn: [], inputArtifacts: [], demand: { memoryBytes: 0, cpuUnits: 0, diskBytes: 1, exclusive: [] }, retries: 0, evidence: [],
  };
  const run: LockedRun = {
    id: "run", project: { id: "fixture", root: source, revision: "revision", inputs: ["input.txt"] },
    contract: { id: "contract", tasks: [task] }, configHash: "config", sourceHash: "source", adapterHash: "adapter",
    executableHash: "executable", createdAt: Date.now(), inputHashes: { [input]: hash(bytes) },
  };
  const destination = path.join(root, "copy");
  await assert.rejects(prepareWorkspace(run, task, path.join(root, "bounded")), /workspace_budget_exceeded/);
  assert.equal(await prepareWorkspace(run, task, destination, { unbounded: true }), bytes.length);
  assert.deepEqual(await readFile(path.join(destination, "input.txt")), bytes);
  await assert.rejects(prepareWorkspace(run, task, destination, { unbounded: true }), { code: "EEXIST" });
  await writeFile(input, "changed");
  await assert.rejects(prepareWorkspace(run, task, path.join(root, "changed"), { unbounded: true }), /locked_input_changed/);
});

test("one admitted Host stage owns the task workspace and the next stage locks the in-place inputs", async t => {
  const root = await fixture("task-workspace");
  const team = { ...config, stateRoot: path.join(root, "state"), workspaceRoot: path.join(root, "workspaces") };
  await mkdir(team.stateRoot);
  const workspaceId = randomUUID();
  const workspace = taskWorkspacePath(team.workspaceRoot, workspaceId);
  assert.throws(() => taskWorkspacePath(team.workspaceRoot, "../../outside"), /invalid_task_workspace_id/);
  await mkdir(workspace, { recursive: true });
  const input = path.join(workspace, "input.txt");
  await writeFile(input, "initial");
  const projectPath = path.join(root, "project.json");
  const contractPath = path.join(root, "contract.json");
  await writeFile(projectPath, JSON.stringify({ id: "fixture", root: workspace, revision: "revision", inputs: ["input.txt"] }));
  const task = {
    id: "stage", cwd: ".", promptFile: "input.txt", group: "main", profile: "test", role: "worker", template: "small",
    dependsOn: [], inputArtifacts: [], demand: team.templates.small!.minimum, retries: 0, evidence: [],
  };
  const writeContract = (tasks: unknown[]) => writeFile(contractPath, JSON.stringify({ id: "contract", tasks }));
  await writeContract([task, { ...task, id: "other" }]);

  const host = new Host(team, "fixture");
  t.after(() => host.ledger.close());
  await assert.rejects(host.submitInWorkspace("multi", projectPath, contractPath, workspaceId), /task_workspace_requires_single_local_task/);
  await assert.rejects(host.submitInWorkspace("wrong-root", projectPath, contractPath, randomUUID()), /task_workspace_root_mismatch/);
  await writeContract([task]);
  const aliasId = randomUUID();
  const alias = taskWorkspacePath(team.workspaceRoot, aliasId);
  const aliasProject = path.join(root, "alias-project.json");
  await symlink(workspace, alias, "junction");
  await writeFile(aliasProject, JSON.stringify({ id: "fixture", root: alias, revision: "revision", inputs: ["input.txt"] }));
  await assert.rejects(host.submitInWorkspace("reparse", aliasProject, contractPath, aliasId), /artifact_reparse_rejected/);

  let executions = 0;
  const firstStarted = Promise.withResolvers<void>();
  const finishFirst = Promise.withResolvers<void>();
  host.workflow.capabilities.find(capability => capability.id === "workflow.runtime.agent")!.execute = async () => {
    executions += 1;
    if (executions === 1) {
      firstStarted.resolve();
      await finishFirst.promise;
    }
    return { attemptId: "fixture", evidence: [] };
  };
  let preparations = 0;
  const preparing = Promise.withResolvers<void>();
  const finishPreparing = Promise.withResolvers<void>();
  const firstSubmission = host.submitInWorkspace("first", projectPath, contractPath, workspaceId, async () => {
    preparations += 1;
    preparing.resolve();
    await finishPreparing.promise;
    await writeFile(input, "staged!");
  });
  try {
    await Promise.race([preparing.promise, firstSubmission.then(() => assert.fail("fixture prepare did not start"))]);
    await assert.rejects(host.assertTaskWorkspaceAvailable(workspaceId), /task_workspace_busy/);
    await assert.rejects(host.submitInWorkspace("busy", projectPath, contractPath, workspaceId, async () => {
      assert.fail("competing prepare must never start");
    }), /task_workspace_busy/);
    assert.equal(host.ledger.runReceipt("first").state, "not-recorded");
  } finally {
    finishPreparing.resolve();
  }
  const first = await firstSubmission;
  const pending = host.pendingRuns.get(first.runId);
  assert.ok(pending);
  try {
    await Promise.race([firstStarted.promise, pending.then(() => assert.fail("fixture stage did not start"))]);
    const lock = host.ledger.run(first.runId);
    assert.equal(lock.taskWorkspaceId, workspaceId);
    assert.equal(lock.inputHashes[input], hash("staged!"));
    assert.deepEqual(await host.submitInWorkspace("first", projectPath, contractPath, workspaceId, async () => {
      assert.fail("recorded prepare must never run");
    }), first);
    assert.equal(preparations, 1);
    await assert.rejects(host.assertTaskWorkspaceAvailable(workspaceId), /task_workspace_busy/);
    await assert.rejects(host.submitInWorkspace("next", projectPath, contractPath, workspaceId), /task_workspace_busy/);
    assert.equal(await prepareWorkspace(lock, lock.contract.tasks[0]!, workspace, { workspaceRoot: team.workspaceRoot }), 7);
    await writeFile(input, "changed");
    await assert.rejects(prepareWorkspace(lock, lock.contract.tasks[0]!, workspace, { workspaceRoot: team.workspaceRoot }), /locked_input_changed/);
  } finally {
    finishFirst.resolve();
    await pending;
  }
  await host.assertTaskWorkspaceAvailable(workspaceId);
  const second = await host.submitInWorkspace("next", projectPath, contractPath, workspaceId);
  await host.pendingRuns.get(second.runId);
  assert.notEqual(second.runId, first.runId);
  assert.equal(host.ledger.run(second.runId).inputHashes[input], hash("changed"));
  assert.equal(executions, 2);
  await assert.rejects(host.resume(first.runId), /task_workspace_run_superseded/);
  assert.equal((await host.inspect(first.runId)).workflow?.status, "succeeded");
});

test("shared-workspace evidence accepts edited inputs only through the completed bound local delivery", async () => {
  const root = await fixture("workspace-evidence");
  const workspaceId = randomUUID();
  const workspace = taskWorkspacePath(root, workspaceId);
  await mkdir(workspace, { recursive: true });
  const input = path.join(workspace, "input.txt");
  await writeFile(input, "original");
  await writeFile(path.join(workspace, "proof.txt"), "validated");
  const task: Task = {
    id: "stage", cwd: workspace, promptFile: input, group: "main", profile: "test", role: "worker", template: "small",
    dependsOn: [], inputArtifacts: [], demand: config.templates.small!.minimum, retries: 0,
    evidence: [{ id: "result", file: "proof.txt", contains: "validated", independent: true }],
  };
  const inputHashes = { [input]: hash("original") };
  const revision = "revision";
  const sourceHash = hash(canonical({ revision, inputHashes, workspaceRecipeHash: undefined }));
  const run: LockedRun = {
    id: "run", project: { id: "fixture", root: workspace, revision, inputs: ["input.txt"] },
    contract: { id: "contract", tasks: [task] }, taskWorkspaceId: workspaceId, configHash: "config", sourceHash,
    adapterHash: "adapter", executableHash: "executable", createdAt: Date.now(), inputHashes,
  };
  const attemptId = randomUUID();
  const ref = await collectEvidence(root, run, task, attemptId);
  const inputArtifactsSha256 = hash(canonical([]));
  const receipt: Attempt = {
    id: attemptId, runId: run.id, taskId: task.id, phase: "completed", workspace, nodePath: task.id,
    number: 1, operationId: randomUUID(), group: task.group, token: "fixture", demand: task.demand,
    occupancy: false, turn: false, cancel: false, createdAt: Date.now(),
    proof: { token: "fixture", jobName: "Local\\AgentsTeam-fixture", kind: "empty-job", at: new Date().toISOString() },
    delivery: { executionCompletedAt: Date.now(), deadline: Date.now() + 100, inputArtifactsSha256 },
    result: { code: "success", evidence: [ref] },
  };
  const verify = (locked = run, attempt = receipt) => verifyEvidence(root, locked, [ref], { [attemptId]: inputArtifactsSha256 }, {}, undefined,
    { workspaceRoot: root, attempt });

  await writeFile(input, "updated by stage");
  assert.equal((await verify()).kind, "verified");
  for (const report of [
    await verify({ ...run, taskWorkspaceId: undefined }),
    await verify({ ...run, sourceHash: "f".repeat(64) }),
    await verify(run, { ...receipt, proof: undefined }),
    await verify(run, { ...receipt, id: randomUUID() }),
    await verify(run, { ...receipt, workspace: path.join(root, "different") }),
  ]) assert.equal(report.kind, "unverified");
});

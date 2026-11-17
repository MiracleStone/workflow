import test from "node:test";
import assert from "node:assert/strict";
import path from "node:path";
import { writeFile } from "node:fs/promises";
import { lockRun } from "../../src/runtime/contracts.js";
import { atomicJson } from "../../src/runtime/util.js";
import { fixture } from "./fixture.js";
import { config } from "./config.js";

test("ephemeral task contracts admit standalone Codex and reject peer or steer participation", async () => {
  const root = await fixture("standalone ephemeral contract");
  const project = path.join(root, "project.json"), contract = path.join(root, "contract.json");
  await writeFile(path.join(root, "prompt.txt"), "fixture");
  await atomicJson(project, { id: "fixture", root, revision: "1", inputs: ["prompt.txt"] });
  const task = {
    id: "temporary", dependsOn: [], promptFile: "prompt.txt", cwd: ".", group: "main", profile: "test", template: "small",
    role: "worker", retries: 0, demand: config.templates.small!.minimum, evidence: [], ephemeral: true,
  };
  const persistent = { ...task, id: "interactive", ephemeral: undefined };
  const lock = async (tasks: unknown[]) => {
    await atomicJson(contract, { id: "fixture", tasks });
    return lockRun("run", project, contract, config, "mock");
  };
  const accepted = await lock([task, persistent]);
  assert.equal(accepted.contract.tasks[0]?.ephemeral, true);
  assert.equal(accepted.contract.tasks[1]?.ephemeral, undefined);
  await assert.rejects(lock([{ ...task, peers: [persistent.id] }, persistent]), /ephemeral_session_scope_rejected/);
  await assert.rejects(lock([{ ...task, steerTargets: [persistent.id] }, persistent]), /ephemeral_session_scope_rejected/);
  await assert.rejects(lock([task, { ...persistent, steerTargets: [task.id] }]), /invalid_steer_scope/);
});

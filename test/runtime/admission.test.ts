import test from "node:test";
import assert from "node:assert/strict";
import { Ledger } from "../../src/runtime/ledger.js";
import { decide, type Commitment, type Observation } from "../../src/runtime/admission.js";
import { observe } from "../../src/runtime/observation.js";
import type { TeamConfig, Demand } from "../../src/runtime/contracts.js";
import { fixture } from "./fixture.js";
import { monotonicNow } from "../../src/runtime/util.js";
const demand: Demand = {
  memoryBytes: 100,
  cpuUnits: 1,
  diskBytes: 100,
  exclusive: [],
};
import { config } from "./config.js";
const observation: Observation = {
  at: 1000,
  available: { memoryBytes: 500, cpuUnits: 10, diskBytes: 500 },
  consumed: {},
  complete: true,
};
const ready = { kind: "ready" as const, until: 0, started: 0, probe: null };
test("unbounded execution skips resource inventory but still fences quotas, exclusive work and ownership", async () => {
  const root = await fixture("unbounded-admission");
  const ledger = new Ledger(root);
  try {
    const unbounded: TeamConfig = { ...config, unboundedExecution: true };
    const skipped = await observe(unbounded, ledger);
    assert.equal(skipped.complete, false);
    const heavy = { memoryBytes: 2 ** 40, cpuUnits: 300, diskBytes: 2 ** 44, exclusive: ["same"] };
    const occupied: Commitment = { id: "other", demand: heavy, group: "main", turn: false, uncertain: true };
    assert.deepEqual(decide(config, heavy, "main", [], observation, ready, 1000), { kind: "waiting", reason: "resources" });
    assert.deepEqual(decide(unbounded, heavy, "main", [], skipped, ready, 1000), { kind: "admitted" });
    assert.deepEqual(decide(unbounded, heavy, "main", [occupied], skipped, ready, 1000), { kind: "waiting", reason: "resources" });
    assert.deepEqual(decide(unbounded, heavy, "main", [], skipped, { ...ready, kind: "blocked-auth" }, 1000),
      { kind: "blocked", reason: "authentication" });
    const attempt = ledger.prepare({ runId: "r", nodePath: "node", number: 1, operationId: "operation-1", taskId: "node", group: "main", demand: heavy });
    ledger.setMeta("drain", true);
    assert.deepEqual(ledger.admit(attempt.id, unbounded, skipped), { kind: "waiting", reason: "drain" });
    ledger.setMeta("drain", false);
    assert.deepEqual(ledger.admit(attempt.id, unbounded, skipped), { kind: "admitted" });
    const retry = ledger.prepare({ runId: "r", nodePath: "node", number: 2, operationId: "operation-2", taskId: "node", group: "main", demand: heavy });
    assert.deepEqual(ledger.admit(retry.id, unbounded, skipped), { kind: "waiting", reason: "recovery" });
    const reader = ledger.reserveReader(attempt, unbounded, skipped);
    assert.equal(reader.sourceAttemptId, attempt.id);
    assert.equal(reader.occupancy, true);
  } finally { ledger.close(); }
});

test("admission preserves each commitment and avoids counting owned usage twice", () => {
  const c: Commitment[] = [
    {
      id: "a",
      demand: { ...demand, memoryBytes: 200 },
      group: "main",
      turn: false,
      uncertain: false,
    },
    {
      id: "b",
      demand: { ...demand, memoryBytes: 200 },
      group: "main",
      turn: false,
      uncertain: false,
    },
  ];
  assert.equal(
    decide(
      config,
      { ...demand, memoryBytes: 250 },
      "main",
      c,
      {
        ...observation,
        consumed: {
          a: { memoryBytes: 200, cpuUnits: 1, diskBytes: 100 },
          b: { memoryBytes: 0, cpuUnits: 0, diskBytes: 0 },
        },
      },
      ready,
      1000,
    ).kind,
    "admitted",
  );
  assert.equal(
    decide(
      config,
      { ...demand, memoryBytes: 300 },
      "main",
      c,
      {
        ...observation,
        consumed: { a: { memoryBytes: 1000, cpuUnits: 1, diskBytes: 100 } },
      },
      ready,
      1000,
    ).kind,
    "waiting",
  );
  assert.equal(
    decide(config, demand, "main", [], { ...observation, at: 0 }, ready, 2000)
      .kind,
    "waiting",
  );
  assert.equal(
    decide(
      config,
      demand,
      "main",
      [],
      observation,
      { ...ready, kind: "blocked-auth" },
      1000,
    ).kind,
    "blocked",
  );
});
test("quota precedes heavy reservation, single probe, drain and uncertain retry occupancy", async () => {
  const ledger = new Ledger(await fixture("ledger-admission"));
  try {
    const prepare = (node: string, num = 1) =>
      ledger.prepare({
        runId: "r",
        nodePath: node,
        number: num,
        operationId: node,
        taskId: node,
        group: "main",
        demand,
      });
    const a = prepare("a"),
      b = prepare("b"),
      c = prepare("c");
    assert.equal(
      ledger.admit(a.id, config, observation, 1000).kind,
      "admitted",
    );
    assert.equal(
      ledger.admit(b.id, config, observation, 1000).kind,
      "admitted",
    );
    assert.equal(ledger.admit(c.id, config, observation, 1000).kind, "waiting");
    assert.equal(ledger.attempt(c.id).occupancy, false);
    ledger.feedback("main", "rate-limit", config, 1000);
    assert.equal(ledger.quota("main").kind, "cooldown");
    for (const item of [a, b])
      ledger.release(item.id, {
        token: item.token,
        jobName: `Local\\AgentsTeam-${item.token}`,
        kind: "empty-job",
        at: new Date().toISOString(),
      });
    assert.equal(
      ledger.admit(c.id, config, { ...observation, at: 1101 }, 1101).kind,
      "admitted",
    );
    assert.equal(ledger.quota("main").kind, "probing");
    const next = prepare("d");
    assert.equal(
      ledger.admit(next.id, config, { ...observation, at: 1101 }, 1101).kind,
      "waiting",
    );
    ledger.feedback("main", "ready", config, 1102);
    ledger.setMeta("drain", true);
    assert.equal(
      ledger.admit(next.id, config, { ...observation, at: 1102 }, 1102).kind,
      "waiting",
    );
    ledger.setMeta("drain", false);
    const current = ledger.attempt(c.id);
    current.phase = "uncertain";
    ledger.put(current);
    const retry = prepare("c", 2);
    assert.equal(
      ledger.admit(retry.id, config, { ...observation, at: 1102 }, 1102).kind,
      "waiting",
    );
    assert.throws(() =>
      ledger.release(c.id, {
        token: "wrong",
        jobName: "wrong",
        kind: "empty-job",
        at: "",
      }),
    );
  } finally {
    ledger.close();
  }
});

test("old success cannot reopen a newer group block and failed probe returns to cooldown", async () => {
  const ledger = new Ledger(await fixture("quota-generation"));
  try {
    ledger.feedback("main", "rate-limit", config, 1000);
    ledger.feedback("main", "ready", config, 1001, "old-attempt");
    assert.equal(ledger.quota("main").kind, "cooldown");
    ledger.feedback("main", "auth", config, 1002);
    ledger.feedback("main", "rate-limit", config, 1003);
    ledger.feedback("main", "ready", config, 1004, "old-attempt");
    assert.equal(ledger.quota("main").kind, "blocked-auth");
    const now = monotonicNow();
    ledger.setQuota("main", {
      kind: "cooldown",
      started: now - 200,
      until: now - 100,
      probe: null,
    });
    const attempt = ledger.prepare({
      runId: "r",
      nodePath: "probe",
      number: 1,
      operationId: "probe",
      taskId: "probe",
      group: "main",
      demand,
    });
    assert.equal(
      ledger.admit(attempt.id, config, { ...observation, at: now }, now).kind,
      "admitted",
    );
    assert.equal(ledger.quota("main").kind, "probing");
    ledger.release(
      attempt.id,
      {
        token: attempt.token,
        jobName: `Local\\AgentsTeam-${attempt.token}`,
        kind: "empty-job",
        at: new Date().toISOString(),
      },
      config,
    );
    assert.equal(ledger.quota("main").kind, "cooldown");
  } finally {
    ledger.close();
  }
});

test("exhausted quota cooldown budget stays paused under late in-flight feedback", async () => {
  const ledger = new Ledger(await fixture("bounded-quota-pause"));
  try {
    ledger.feedback("main", "rate-limit", config, 1000, "first");
    ledger.feedback("main", "rate-limit", config, 2001, "second");
    assert.equal(ledger.quota("main").kind, "blocked-quota");
    ledger.feedback("main", "rate-limit", config, 2002, "late");
    ledger.feedback("main", "ready", config, 2003, "older");
    assert.equal(ledger.quota("main").kind, "blocked-quota");
  } finally {
    ledger.close();
  }
});

test("cooldown recovery fails closed and explicit quota retry admits only one probe", async () => {
  const ledger = new Ledger(await fixture("quota-restart-retry"));
  try {
    ledger.feedback("main", "rate-limit", config, 1000);
    ledger.rebaseQuotas(config, 1900);
    ledger.feedback("main", "rate-limit", config, 2001);
    assert.equal(ledger.quota("main").kind, "blocked-quota");
    assert.throws(
      () => ledger.retryQuota("missing", config, 2002),
      /unknown_quota_group/,
    );
    const a = ledger.prepare({
      runId: "r",
      nodePath: "a",
      number: 1,
      operationId: "a",
      taskId: "a",
      group: "main",
      demand,
    });
    a.occupancy = true;
    a.turn = true;
    ledger.put(a);
    assert.throws(
      () => ledger.retryQuota("main", config, 2002),
      /quota_group_active/,
    );
    ledger.release(
      a.id,
      {
        token: a.token,
        jobName: `Local\\AgentsTeam-${a.token}`,
        kind: "empty-job",
        at: new Date().toISOString(),
      },
      config,
    );
    ledger.retryQuota("main", config, 2002);
    assert.equal(ledger.quota("main").kind, "cooldown");
    const b = ledger.prepare({
      runId: "r",
      nodePath: "b",
      number: 1,
      operationId: "b",
      taskId: "b",
      group: "main",
      demand,
    });
    assert.equal(
      ledger.admit(b.id, config, { ...observation, at: 2002 }, 2002).kind,
      "admitted",
    );
    assert.equal(ledger.quota("main").kind, "probing");
    const c = ledger.prepare({
      runId: "r",
      nodePath: "c",
      number: 1,
      operationId: "c",
      taskId: "c",
      group: "main",
      demand,
    });
    assert.equal(
      ledger.admit(c.id, config, { ...observation, at: 2002 }, 2002).kind,
      "waiting",
    );
  } finally {
    ledger.close();
  }
});

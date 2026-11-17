import test from "node:test";
import assert from "node:assert/strict";
import path from "node:path";
import { createRequire } from "node:module";
import { randomBytes } from "node:crypto";
import { readFile } from "node:fs/promises";
import { Ledger, type Attempt } from "../../src/runtime/ledger.js";
import type { LockedRun, Task } from "../../src/runtime/contracts.js";
import { PeerService, parseEnvelope, peerKey, receipt, receiptVersion } from "../../src/runtime/peer.js";
import { atomicJson, canonical, hash, id, sleep } from "../../src/runtime/util.js";
import { fixture } from "./fixture.js";
import { config as base } from "./config.js";
import { Host } from "../../src/runtime/host.js";
import { TeamWorker } from "../../src/runtime/worker.js";
import { RemoteCoordinator } from "../../src/runtime/remote.js";
import { hostId } from "../../src/runtime/local.js";

const require = createRequire(import.meta.url), { createAgentLinkServer } = require("@nomi/agent-link"), client = require("@nomi/agent-link/client");

function task(id: string, peers: string[]): Task {
  return { id, peers, dependsOn: [], inputArtifacts: [], promptFile: "prompt.txt", cwd: ".", group: "main", profile: "test", role: "worker", template: "small", retries: 0,
    demand: { memoryBytes: 100, cpuUnits: 1, diskBytes: 100, exclusive: [] }, evidence: [] };
}
export function populate(ledger: Ledger, worker = false, projectId = "project", runId = "run") {
  const run = { id: runId, project: { id: projectId, root: "F:/unused", revision: "peer-test", inputs: [] }, contract: { id: "peer", tasks: [task("one", ["two"]), task("two", ["one"])] },
    configHash: hash("config"), sourceHash: hash("source"), inputHashes: {}, adapterHash: hash("adapter"), executableHash: hash("exe"), createdAt: Date.now() } as LockedRun;
  ledger.submit(runId, run);
  const attempts = run.contract.tasks.map((task) => {
    const attempt = ledger.prepare({ runId, nodePath: task.id, taskId: task.id, number: 1, operationId: `${runId}-${task.id}`, group: task.group, demand: task.demand });
    attempt.phase = "owned"; attempt.occupancy = true; attempt.turn = true; ledger.put(attempt);
    if (worker) ledger.setMeta(`peer-grant:${attempt.operationId}`, { projectId, runId, taskId: task.id, attemptId: attempt.operationId, peers: task.peers });
    return attempt;
  });
  return { run, attempts };
}
async function setup(worker = false) {
  const root = await fixture("stage-c-peer-ledger"), ledger = new Ledger(root), peer = new PeerService(ledger); peer.worker = worker;
  return { root, ledger, peer, ...populate(ledger, worker) };
}
function sending(target: Attempt, messageId = "message-1", payload = "hello") {
  return { messageId, toTask: target.taskId, toAttempt: target.id, payload };
}

test("peer send commits without transport or reservations; delivery, reading and idempotent retries are distinct", async () => {
  const f = await setup();
  try {
    const [one, two] = f.attempts as [Attempt, Attempt], before = canonical(f.ledger.attempts()), start = performance.now();
    const sent = f.peer.send(one.id, sending(two));
    assert.equal(sent.state, "queued"); assert.ok(performance.now() - start < 1000);
    assert.equal(canonical(f.ledger.attempts()), before);
    const row = f.peer.records()[0]!;
    f.peer.acceptSource(row.envelope);
    assert.equal(f.peer.status(one.id).outbox[0]!.state, "at-coordinator");
    f.peer.applyReceipt(f.peer.deliver(row.envelope), true);
    const inbox = f.peer.inbox(two.id, {});
    assert.equal(inbox.messages.length, 1); assert.equal(inbox.messages[0]!.readAt, null);
    assert.equal(f.peer.status(one.id).outbox[0]!.state, "delivered");
    f.peer.inbox(two.id, { markRead: [row.key] });
    assert.equal(f.peer.status(one.id).outbox[0]!.state, "read");
    f.peer.send(one.id, sending(two)); f.peer.deliver(row.envelope);
    assert.equal(f.peer.records().length, 1); assert.equal(f.peer.inbox(two.id, {}).messages.length, 1);
    assert.throws(() => f.peer.send(one.id, sending(two, "message-1", "changed")), /peer_message_content_mismatch/);
  } finally { f.ledger.close(); }
});

test("persisted message and unread inbox survive restart; duplicate delivery after target exit keeps original receipt", async () => {
  const f = await setup();
  const [one, two] = f.attempts as [Attempt, Attempt];
  f.peer.send(one.id, sending(two));
  const row = f.peer.records()[0]!; f.peer.acceptSource(row.envelope); const delivery = f.peer.deliver(row.envelope);
  two.phase = "completed"; two.occupancy = false; two.turn = false; f.ledger.put(two); f.ledger.close();
  const ledger = new Ledger(f.root), peer = new PeerService(ledger);
  try {
    assert.deepEqual(peer.deliver(row.envelope), delivery);
    assert.equal(peer.records().length, 1); assert.equal(peer.records()[0]!.readAt, undefined);
    assert.throws(() => peer.send(one.id, sending(two, "new")), /peer_target_ended/);
    assert.throws(() => peer.inbox(two.id, {}), /peer_source_ended/);
    assert.equal(peer.send(one.id, sending(two)).messageId, "message-1");
  } finally { ledger.close(); }
});

test("peer authority rejects other projects, attempts, admin fields, malformed receipts and oversized payloads", async () => {
  const f = await setup();
  try {
    const [one, two] = f.attempts as [Attempt, Attempt], foreign = populate(f.ledger, false, "foreign", "foreign-run");
    assert.throws(() => f.peer.send(one.id, sending(foreign.attempts[1]!)), /peer_target_unknown/);
    for (const field of ["provider", "profile", "cwd", "projectId", "from", "dependsOn", "sandbox"])
      assert.throws(() => f.peer.send(one.id, { ...sending(two), [field]: "escape" }), /peer_scope_rejected/);
    assert.throws(() => f.peer.send(one.id, sending(two, "large", "你".repeat(3000))), /peer_payload_limit/);
    assert.throws(() => f.peer.send(one.id, sending(two, "escaped-large", "\u0000".repeat(2000))), /peer_payload_limit/);
    assert.equal(f.peer.records().length, 0);
    f.peer.send(one.id, sending(two)); const row = f.peer.records()[0]!;
    assert.throws(() => f.peer.applyReceipt({ ...receipt(row), readAt: Date.now() }), /peer_invalid_receipt/);
    assert.throws(() => f.peer.applyReceipt({ ...receipt(row), digest: hash("forged"), deliveredAt: Date.now() }), /peer_receipt_mismatch/);
    assert.throws(() => parseEnvelope({ ...row.envelope, to: { ...row.envelope.to, projectId: "foreign" } }), /peer_scope_rejected/);
    assert.throws(() => f.peer.acceptSource(row.envelope, "wrong-link"), /peer_scope_rejected/);
    one.phase = "cancelled"; f.ledger.put(one);
    assert.throws(() => f.peer.send(one.id, sending(two, "after-end")), /peer_source_ended/);
    assert.equal(f.ledger.run(f.run.id).contract.tasks[1]!.dependsOn.length, 0);
  } finally { f.ledger.close(); }
});

test("worker exchange records explicit read receipts until coordinator confirms, without implicit read", async () => {
  const f = await setup(true);
  try {
    const [one, two] = f.attempts as [Attempt, Attempt];
    const source = f.peer.context(one.id), target = f.peer.context(two.id);
    const { peers: _p1, ...from } = source, { peers: _p2, ...to } = target;
    const envelope = parseEnvelope({ messageId: "exchange", from, to, type: "message", payload: "untrusted", createdAt: Date.now() });
    const exchange = { protocol: "agents-team-peer-v1", directory: [], deliveries: [envelope], receipts: [], confirmations: [] };
    const first = f.peer.exchange(exchange); assert.equal(first.receipts.length, 1); assert.equal(first.receipts[0]!.readAt, undefined);
    assert.equal(f.peer.inbox(two.id, {}).messages[0]!.readAt, null);
    const delivered = first.receipts[0]!;
    f.peer.exchange({ ...exchange, deliveries: [], confirmations: [{ key: delivered.key, version: receiptVersion(delivered) }] });
    assert.equal(f.peer.exchange({ ...exchange, deliveries: [] }).receipts.length, 0);
    const duplicate = f.peer.exchange(exchange);
    assert.deepEqual(duplicate.receipts, [delivered]);
    assert.equal(f.peer.inbox(two.id, {}).messages.length, 1);
    f.peer.inbox(two.id, { markRead: [peerKey(envelope)] });
    const read = f.peer.exchange({ ...exchange, deliveries: [] }).receipts[0]!;
    assert.ok(read.readAt); assert.equal(f.peer.exchange({ ...exchange, deliveries: [] }).receipts.length, 1);
    two.phase = "completed"; two.occupancy = false; f.ledger.put(two);
    assert.deepEqual(f.peer.exchange(exchange).receipts, [read]);
  } finally { f.ledger.close(); }
});

test("two authenticated links route original identities and two-hop receipts; coordinator restart retransmits durable worker outbox", async () => {
  const root = await fixture("stage-c-two-authenticated-links");
  const config = { ...base, stateRoot: path.join(root, "coordinator"), artifacts: { backend: "local" as const, capacityBytes: 1e8, minimumFreeBytes: 0, temporaryBytes: 1e7, maxTransferBytes: 1e6, warningRatio: 0.8 }, remoteWorkers: {} as NonNullable<typeof base.remoteWorkers> };
  const ledger = new Ledger(config.stateRoot), peer = new PeerService(ledger), origin = populate(ledger);
  const workers: { host: Host; source: Attempt; stop: AbortController; pending: Promise<unknown>; server: { close(): Promise<void> } }[] = [];
  let remote: RemoteCoordinator | undefined;
  try {
    for (const [index, workerId] of ["a", "b"].entries()) {
      const server = createAgentLinkServer({ stateDir: path.join(root, `transport-${workerId}`) }), address = await server.listen(), url = `http://127.0.0.1:${address.port}`;
      const token = randomBytes(32).toString("base64url"), response = await client.request({ url }, { method: "POST", path: "/pair", json: { invite: server.invite, peerName: workerId, pairingId: id(), peerToken: token } });
      const connection = { url, token, peerId: JSON.parse(response.body).peerId }, controllerFile = path.join(root, `${workerId}.json`);
      await atomicJson(controllerFile, { url, token: server.controllerToken, peerId: "controller" });
      const runtimeHash = hash(workerId), workerConfig = { ...config, remoteWorkers: {}, stateRoot: path.join(root, workerId), workspaceRoot: path.join(root, `${workerId}-workspaces`) };
      const host = new Host(workerConfig, runtimeHash), native = populate(host.ledger, true, "project", `worker-${workerId}`), source = native.attempts[index]!;
      const coordinator = origin.attempts[index]!;
      source.operationId = coordinator.id; host.ledger.put(source);
      host.ledger.setMeta(`peer-grant:${source.operationId}`, peer.context(coordinator.id));
      for (const other of native.attempts.filter((attempt) => attempt !== source)) { other.phase = "completed"; other.occupancy = false; host.ledger.put(other); }
      config.remoteWorkers[workerId] = { configFile: controllerFile, peerId: connection.peerId, hostId, runtimeHash, disconnect: "cancel", endpoint: "temporary-test" };
      coordinator.remote = { workerId, hostId, adapterHash: runtimeHash, requestHash: hash(workerId), requestFile: "unused" }; ledger.put(coordinator);
      let ready!: () => void; const started = new Promise<void>((done) => { ready = done; }), stop = new AbortController();
      const runtime = new TeamWorker(host), pending = runtime.run({ config: connection, storeDir: path.join(root, `bridge-${workerId}`), signal: stop.signal, pollMs: 10, onReady: ready }).catch((error) => error);
      workers.push({ host, source, stop, pending, server }); await started;
    }
    remote = new RemoteCoordinator(config, ledger, peer);
    async function until(check: () => boolean) { for (let n = 0; n < 100; n++) { if (check()) return; await sleep(100); } throw Error("peer_links_timeout"); }
    await until(() => workers.every((worker) => worker.host.peer.status(worker.source.id).peers.length === 1));
    const a = workers[0]!, b = workers[1]!, target = origin.attempts[1]!;
    a.host.peer.send(a.source.id, sending(target, "cross-link"));
    await until(() => a.host.peer.status(a.source.id).outbox[0]?.state === "delivered");
    const inbox = b.host.peer.inbox(b.source.id, {});
    assert.equal(inbox.messages.length, 1); assert.equal(inbox.messages[0]!.envelope.from.attemptId, origin.attempts[0]!.id);
    assert.equal(inbox.messages[0]!.readAt, null);
    a.host.peer.send(a.source.id, sending(target, "cross-link"));
    assert.equal(b.host.peer.inbox(b.source.id, {}).messages.length, 1);
    b.host.peer.inbox(b.source.id, { markRead: [inbox.messages[0]!.key] });
    await until(() => a.host.peer.status(a.source.id).outbox[0]?.state === "read");
    await remote.close(); remote = undefined;
    a.host.peer.send(a.source.id, sending(target, "offline"));
    assert.equal(a.host.peer.status(a.source.id).outbox[1]!.state, "queued");
    assert.equal(ledger.attempts().length, 2);
    remote = new RemoteCoordinator(config, ledger, peer);
    await until(() => a.host.peer.status(a.source.id).outbox[1]?.state === "delivered");
    assert.equal(b.host.peer.inbox(b.source.id, {}).messages.length, 2);
    assert.equal(peer.records().length, 2);
    assert.ok(peer.records().every((row) => row.sourceWorker === "a" && row.targetWorker === "b" && row.coordinatorAt && row.deliveredAt));
    assert.equal(canonical(ledger.run(origin.run.id).contract), canonical(origin.run.contract));
    await remote.close(); remote = undefined;
    a.host.peer.send(a.source.id, sending(target, "last-outbox"));
    const terminalMembers: string[] = [];
    for (let number = 2; number <= 36; number++) {
      const attempt = ledger.prepare({ runId: origin.run.id, nodePath: "two", taskId: "two", number,
        operationId: `terminal-two-${number}`, group: "main", demand: target.demand });
      attempt.phase = "completed"; ledger.put(attempt); terminalMembers.push(attempt.id);
    }
    for (const worker of workers) {
      const source = worker.host.ledger.attempt(worker.source.id);
      source.phase = "completed"; source.occupancy = false; source.turn = false; worker.host.ledger.put(source);
    }
    for (const original of origin.attempts) {
      const attempt = ledger.attempt(original.id);
      attempt.phase = "completed"; attempt.occupancy = false; attempt.turn = false;
      attempt.remote!.delivered = true; attempt.remote!.exitConfirmed = true;
      ledger.put(attempt); ledger.setMeta(`remote-ack:${attempt.id}`, true);
    }
    ledger.setMeta(`remote-ack:${origin.attempts[0]!.id}`, false);
    remote = new RemoteCoordinator(config, ledger, peer);
    await until(() => peer.records().some((row) => row.envelope.messageId === "last-outbox" && !!row.rejectedAt));
    await sleep(1200);
    assert.equal(ledger.getMeta("peer-routing-settled:a"), null);
    ledger.setMeta(`remote-ack:${origin.attempts[0]!.id}`, true);
    await until(() => ["a", "b"].every((worker) => typeof ledger.getMeta(`peer-routing-settled:${worker}`) === "string"));
    assert.equal(peer.records().length, 3);
    assert.ok(terminalMembers.every((attemptId) => a.host.peer.members().some((member) => member.attemptId === attemptId && member.phase === "completed")));
    const transportSequences = async () => await Promise.all(["a", "b"].map(async (worker) => {
      const state = JSON.parse(await readFile(path.join(root, `transport-${worker}`, "state.json"), "utf8"));
      return Object.fromEntries(Object.entries(state.inboxes).map(([actor, value]) => [actor, (value as { nextSequence: number }).nextSequence]));
    }));
    const settled = await transportSequences();
    await sleep(1200);
    assert.deepEqual(await transportSequences(), settled);
    await remote.close(); remote = new RemoteCoordinator(config, ledger, peer);
    await sleep(1200);
    assert.deepEqual(await transportSequences(), settled);
    const next = populate(ledger, false, "project", "next-run"), nextSources: Attempt[] = [];
    for (const [index, workerId] of ["a", "b"].entries()) {
      const worker = workers[index]!, native = populate(worker.host.ledger, true, "project", `next-worker-${workerId}`), source = native.attempts[index]!;
      source.operationId = next.attempts[index]!.id; worker.host.ledger.put(source);
      worker.host.ledger.setMeta(`peer-grant:${source.operationId}`, peer.context(next.attempts[index]!.id));
      for (const other of native.attempts.filter((attempt) => attempt !== source)) { other.phase = "completed"; other.occupancy = false; worker.host.ledger.put(other); }
      const attempt = next.attempts[index]!;
      attempt.remote = { workerId, hostId, adapterHash: hash(workerId), requestHash: hash(workerId), requestFile: "unused" }; ledger.put(attempt);
      nextSources.push(source);
    }
    await until(() => workers.every((worker, index) => worker.host.peer.status(nextSources[index]!.id).peers.length === 1));
    a.host.peer.send(nextSources[0]!.id, sending(next.attempts[1]!, "after-quiet"));
    await until(() => a.host.peer.status(nextSources[0]!.id).outbox[0]?.state === "delivered");
  } finally {
    await remote?.close();
    for (const worker of workers) {
      worker.stop.abort(); await worker.pending; await worker.host.remote.close(); worker.host.ledger.close(); await worker.server.close();
    }
    ledger.close();
  }
});

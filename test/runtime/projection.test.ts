import test from "node:test";
import assert from "node:assert/strict";
import { Ledger } from "../../src/runtime/ledger.js";
import { projectionPage, recordProjection, summarizeAttempt } from "../../src/runtime/projection.js";
import { createServer } from "node:http";
import { spawn } from "node:child_process";
import { generateKeyPairSync } from "node:crypto";
import path from "node:path";
import type { LockedRun } from "../../src/runtime/contracts.js";
import type { Attempt } from "../../src/runtime/ledger.js";
import type { Host } from "../../src/runtime/host.js";
import { publishEndpoint, type ControlConfig } from "../../src/runtime/control.js";
import { atomicJson } from "../../src/runtime/util.js";
import { fixture } from "./fixture.js";
test("projection keyset pages remain bounded past 100 records, filter cursors and expose only typed DTOs", async () => {
  const ledger = new Ledger(await fixture("stage-d-projection-pages"));
  try {
    for (let n = 0; n < 260; n++) recordProjection(ledger, { id: `run-${n}`, kind: "run", projectId: n % 2 ? "a" : "b", runId: `run-${n}`, data: { id: `run-${n}` } });
    let cursor: string | undefined, count = 0, version = 0;
    do { const page = projectionPage(ledger, { limit: 17, projectId: "a", ...(cursor ? { cursor } : {}) }); assert(page.rows.length <= 17); count += page.rows.length; version = page.version; cursor = page.cursor ?? undefined; if (cursor) { const wrongCursor = cursor; assert.throws(() => projectionPage(ledger, { cursor: wrongCursor, projectId: "b" }), /invalid_projection_cursor/); } } while (cursor);
    assert.equal(count, 130); assert.equal(projectionPage(ledger, { since: version }).rows.length, 0);
    recordProjection(ledger, { id: "run-extra", kind: "run", projectId: "a", runId: "run-extra", data: { id: "run-extra" } });
    assert.equal(projectionPage(ledger, { since: version }).rows.length, 1);
    assert.throws(() => projectionPage(ledger, { limit: 100 }), /invalid_page_size/);
  } finally { ledger.close(); }
});

const run = { id: "run", project: { id: "project", revision: "locked" }, contract: { id: "contract", tasks: [] }, sourceHash: "source", createdAt: 1 } as unknown as LockedRun;
test("projection uses the owning host's validated exit proof", () => {
  const proof = { token: "token", kind: "empty-job", jobName: "job", at: "fixture" } as const;
  const attempt = { id: "attempt", runId: "run", taskId: "task", number: 0, phase: "completed", occupancy: false, turn: false, cancel: false, createdAt: 1,
    remote: { workerId: "worker", exitConfirmed: true, proof } } as Attempt;
  assert.equal(summarizeAttempt(attempt, run).data.exitConfirmed, true);
  assert.equal(summarizeAttempt({ ...attempt, occupancy: true }, run).data.exitConfirmed, false);
  assert.equal(summarizeAttempt({ ...attempt, phase: "delivering", occupancy: true }, run).data.exitConfirmed, true);
  assert.equal(summarizeAttempt({ ...attempt, remote: { ...attempt.remote!, exitConfirmed: false } }, run).data.exitConfirmed, false);
  const { remote: _remote, ...local } = attempt;
  assert.equal(summarizeAttempt({ ...local, proof }, run).data.exitConfirmed, true);
});
test("process exit between authoritative insertion and outbox append rolls both back", async () => {
  const root = await fixture("stage-d-projection-crash");
  const module = new URL("../../src/runtime/ledger.ts", import.meta.url).href;
  const code = `import { Ledger } from ${JSON.stringify(module)};
    const ledger = new Ledger(process.argv[1]);
    ledger.db.function('stop_at_outbox', () => process.exit(37));
    ledger.db.exec("CREATE TEMP TRIGGER stop_at_outbox BEFORE INSERT ON projection_changes BEGIN SELECT stop_at_outbox(); END");
    ledger.submit('request', JSON.parse(process.argv[2]));`;
  const child = spawn(process.execPath, ["--import", "tsx", "--input-type=module", "-e", code, root, JSON.stringify(run)], { stdio: "ignore", windowsHide: true });
  const exit = await new Promise<number | null>((resolve, reject) => { child.once("error", reject); child.once("exit", resolve); });
  assert.equal(exit, 37);
  const reopened = new Ledger(root);
  try {
    assert.equal(reopened.runs().length, 0);
    assert.equal(projectionPage(reopened, {}).rows.length, 0);
    reopened.submit("request", run);
    assert.equal(projectionPage(reopened, {}).rows.length, 1);
    reopened.db.exec("BEGIN IMMEDIATE");
    reopened.put({ id: "a", runId: run.id, nodePath: "task", number: 0, phase: "prepared" } as Attempt);
    reopened.db.exec("ROLLBACK");
    assert.equal(reopened.attempts().length, 0);
    assert.equal(projectionPage(reopened, {}).rows.length, 1);
  } finally { reopened.close(); }
});
test("projection publisher resumes a 4001-change snapshot after its bounded batch budget and a restart", async () => {
  const root = await fixture("stage-d-projection-publication"), received: string[] = [];
  const site = createServer((req, res) => {
    let body = ""; req.on("data", chunk => { body += chunk.toString(); });
    req.on("end", () => { const data = JSON.parse(body); received.push(...data.page.rows.map((row: { id: string }) => row.id)); res.writeHead(200); res.end("{}"); });
  });
  await new Promise<void>(resolve => site.listen(0, "127.0.0.1", resolve));
  const keys = generateKeyPairSync("ed25519");
  const identityFile = path.join(root, "identity.json");
  await atomicJson(identityFile, { publicKey: keys.publicKey.export({ type: "spki", format: "der" }).toString("base64url"), privateKey: keys.privateKey.export({ type: "pkcs8", format: "der" }).toString("base64url") });
  const config = { controllerId: "controller", identityFile, endpointFile: path.join(root, "endpoint.json"), site: { url: `http://127.0.0.1:${(site.address() as { port: number }).port}`, authorization: "fixture", serviceKey: "fixture" } } as ControlConfig;
  let ledger = new Ledger(root);
  const host = () => ({ ledger, active: new Map(), project: (query: Parameters<typeof projectionPage>[1]) => projectionPage(ledger, query) }) as unknown as Host;
  try {
    ledger.atomic(() => { for (let n = 0; n < 4001; n++) recordProjection(ledger, { id: `run-${n}`, kind: "run", runId: `run-${n}`, projectId: "project", data: { id: `run-${n}` } }); });
    await assert.rejects(publishEndpoint(host(), config, "https://controller.invalid"), /projection_sync_budget/);
    assert.equal(received.length, 4000);
    ledger.close(); ledger = new Ledger(root);
    recordProjection(ledger, { id: "newer", kind: "run", runId: "newer", projectId: "project", data: {} });
    await publishEndpoint(host(), config, "https://controller.invalid");
    assert.equal(received.length, 4001); assert.equal(ledger.getMeta("projection-published"), 4001);
    await publishEndpoint(host(), config, "https://controller.invalid");
    assert.equal(received.length, 4002); assert.equal(new Set(received).size, 4002);
    assert.equal(ledger.getMeta("projection-published"), 4002);
  } finally { ledger.close(); await new Promise<void>(resolve => site.close(() => resolve())); }
});

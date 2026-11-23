import test from "node:test";
import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";
import { Ledger } from "../../src/runtime/ledger.js";

test("peer eligibility polling avoids repeated run payload reads and observes external submissions", async () => {
  const root = await mkdtemp(path.join(tmpdir(), "workflow-peer-poll-"));
  const ledger = new Ledger(root);
  const writer = new DatabaseSync(path.join(root, "host.sqlite"));
  const prepare = ledger.db.prepare.bind(ledger.db);
  let payloadQueries = 0;
  ledger.db.prepare = ((sql: string) => {
    if (sql.includes("json_each")) payloadQueries++;
    assert(!sql.includes("SELECT data FROM runs"));
    return prepare(sql);
  }) as typeof ledger.db.prepare;
  try {
    const insert = writer.prepare("INSERT INTO runs VALUES (?,?,?,?)");
    insert.run("local", "local", "hash", JSON.stringify({ contract: { tasks: [{}] }, padding: "x".repeat(1024 * 1024) }));
    for (let index = 0; index < 100; index++) assert.equal(ledger.hasPeerRuns(), false);
    assert.equal(payloadQueries, 1);
    insert.run("peer", "peer", "hash", JSON.stringify({ contract: { tasks: [{ peers: ["worker"] }] } }));
    assert.equal(ledger.hasPeerRuns(), true);
    for (let index = 0; index < 100; index++) assert.equal(ledger.hasPeerRuns(), true);
    assert.equal(payloadQueries, 2);
  } finally {
    writer.close(); ledger.close();
    await rm(root, { recursive: true, force: true });
  }
});

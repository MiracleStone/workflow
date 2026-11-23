import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { EventEmitter } from "node:events";
import { mkdir, mkdtemp, readFile, readdir, writeFile } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { PassThrough } from "node:stream";
import test from "node:test";
import { CodexRpc } from "../../src/runtime/codex.js";
import type { OwnedProcess } from "../../src/runtime/process.js";
import { SessionArchive } from "../../src/runtime/session-archive.js";

const identity = { attemptId: "attempt-id", runId: "run-id", taskId: "stage" };
const archiveDirectory = (root: string) => path.join(root, "session-archives", identity.attemptId);

function execute(archive: SessionArchive | undefined, options: { ephemeral: boolean; retained?: boolean; interrupted?: boolean; flood?: boolean }) {
  const child = Object.assign(new EventEmitter(), { stdout: new PassThrough(), stdin: new PassThrough() });
  const rpc = new CodexRpc({ child, birth: Promise.resolve({}), stop: async () => ({}) } as unknown as OwnedProcess);
  child.stdin.on("data", bytes => {
    const frame = JSON.parse(bytes.toString());
    const send = (...frames: unknown[]) => child.stdout.write(frames.map(value => JSON.stringify(value) + "\n").join(""));
    const reply = (result: unknown) => ({ id: frame.id, result });
    const item = (type: string, value: object, threadId = "thread", turnId = "turn", method = "item/completed") =>
      ({ method, params: { threadId, turnId, item: { type, ...value } } });
    if (frame.method === "initialize") send(reply({ codexHome: "F:/fixture" }));
    if (frame.method === "account/read") send(reply({ account: { type: "chatgpt", email: "account-secret" } }));
    if (frame.method === "account/rateLimits/read") send(reply({ rateLimits: null }));
    if (frame.method === "thread/start") {
      assert.equal(frame.params.ephemeral, options.ephemeral);
      send(reply({ thread: { id: "thread", ephemeral: options.ephemeral },
        model: "test", approvalPolicy: "never", sandbox: { type: "readOnly", networkAccess: false } }));
    }
    if (frame.method === "turn/start") {
      send(
        item("agentMessage", { text: "foreign-thread" }, "elsewhere"),
        item("agentMessage", { text: "foreign-turn" }, "thread", "elsewhere"),
        item("agentMessage", { text: 'An early note: token="opaque-secret". password is "prose-secret", --token flag-secret, pnpm config set token npm-secret.', phase: "commentary" }),
        item("reasoning", { text: "private-reasoning" }),
        item("userMessage", { text: "user-prompt" }),
        item("commandExecution", { id: "cmd-1", command: "command-secret", status: "inProgress" }, "thread", "turn", "item/started"),
        ...(options.flood ? [
          item("agentMessage", { text: "oversized-secret".repeat(2048) }),
          ...Array.from({ length: 300 }, () => item("agentMessage", { text: "Buffered note." })),
        ] : []),
        reply({ turn: { id: "turn" } }),
      );
      setImmediate(() => {
        send(item("commandExecution", { id: "cmd-1", command: "command-secret", aggregatedOutput: "stdout-secret",
          durationMs: 23, exitCode: 0, status: "completed" }));
        if (options.interrupted) child.emit("close");
        else send(
          { method: "turn/completed", params: { threadId: "thread", turn: { id: "turn", status: "completed", error: "raw-error" } } },
          item("agentMessage", { text: "post-completion" }),
        );
      });
    }
  });
  return rpc.execute({
    cwd: "F:/fixture", profile: { model: "test", effort: "low", sandbox: "read-only", network: false },
    prompt: "operator-command-secret", signal: new AbortController().signal, maxMs: 5000,
    ...(options.ephemeral ? { ephemeral: true } : {}),
    ...(options.retained ? { sessionPersistence: "retained" } : {}),
    archive, onThread: () => {}, onTurn: () => {},
  });
}

test("an opted-in ephemeral session archives only its allowed events and binds the final digest", async () => {
  const root = await mkdtemp(path.join(os.tmpdir(), "workflow-session-archive-"));
  const archive = new SessionArchive(root, identity);
  assert.deepEqual(await execute(archive, { ephemeral: true }), { threadId: "thread", turnId: "turn" });
  await archive.finish();
  const directory = archiveDirectory(root);
  const data = await readFile(path.join(directory, "events.jsonl"), "utf8");
  const events = data.trim().split("\n").map(line => JSON.parse(line));
  assert.deepEqual(events.map(event => event.type), [
    "thread.identified", "turn.identified", "assistantMessage", "item/started", "item/completed", "turn/completed",
  ]);
  assert.match(events[2].text, /token=\[redacted\]. password is \[redacted\], --token \[redacted\], pnpm config set token \[redacted\]/);
  assert.deepEqual(events.map(event => event.sequence), [1, 2, 3, 4, 5, 6]);
  assert(events[2].elapsedMs <= events[1].elapsedMs, "the early item was observed before turn acknowledgement");
  assert.equal(events[4].durationMs, 23);
  assert.equal(events[4].exitCode, 0);
  assert.doesNotMatch(data, /opaque-secret|foreign-thread|foreign-turn|private-reasoning|user-prompt|secret|raw-error|post-completion/);
  const receipt = JSON.parse(await readFile(path.join(directory, "receipt.json"), "utf8"));
  assert.equal(receipt.status, "complete");
  assert.equal(receipt.threadId, "thread");
  assert.equal(receipt.turnId, "turn");
  assert.equal(receipt.attemptId, identity.attemptId);
  assert.equal(receipt.runId, identity.runId);
  assert.equal(receipt.sha256, createHash("sha256").update(data).digest("hex"));
  assert.equal(receipt.bytes, Buffer.byteLength(data));
  assert.equal(receipt.records, events.length);
});

test("an interrupted ephemeral session leaves a verifiable partial record and its original execution error", async () => {
  const root = await mkdtemp(path.join(os.tmpdir(), "workflow-session-archive-"));
  const archive = new SessionArchive(root, identity);
  await assert.rejects(execute(archive, { ephemeral: true, interrupted: true }), /native_transport_closed/);
  await archive.finish();
  const directory = archiveDirectory(root);
  const data = await readFile(path.join(directory, "events.jsonl"), "utf8");
  const receipt = JSON.parse(await readFile(path.join(directory, "receipt.json"), "utf8"));
  assert.match(data, /An early note/);
  assert.equal(receipt.status, "incomplete");
  assert.equal(receipt.sha256, createHash("sha256").update(data).digest("hex"));
});

test("ephemeral execution succeeds when the archive is off or archive storage becomes unavailable", async () => {
  assert.deepEqual(await execute(undefined, { ephemeral: true }), { threadId: "thread", turnId: "turn" });
  const root = await mkdtemp(path.join(os.tmpdir(), "workflow-session-archive-"));
  await writeFile(path.join(root, "session-archives"), "existing file");
  const processes = path.join(root, "processes", identity.attemptId);
  await mkdir(processes, { recursive: true });
  const archive = new SessionArchive(root, identity);
  assert.deepEqual(await execute(archive, { ephemeral: true }), { threadId: "thread", turnId: "turn" });
  await archive.finish();
  assert.deepEqual(await readdir(root), ["processes", "session-archives"]);
  assert.equal(await readFile(path.join(root, "session-archives"), "utf8"), "existing file");
  const unavailable = JSON.parse(await readFile(path.join(processes, "session-archive-unavailable.json"), "utf8"));
  assert.equal(unavailable.status, "unavailable");
  assert.equal(unavailable.threadId, "thread");
  assert.equal(unavailable.attemptId, identity.attemptId);

  const persistent = path.join(root, "persistent");
  await mkdir(persistent);
  const persistentArchive = new SessionArchive(persistent, identity);
  assert.deepEqual(await execute(persistentArchive, { ephemeral: false }), { threadId: "thread", turnId: "turn" });
  await persistentArchive.finish();
  assert.equal(await readFile(path.join(archiveDirectory(persistent), "events.jsonl"), "utf8"), "");
  const retained = path.join(root, "retained");
  await mkdir(retained);
  const retainedArchive = new SessionArchive(retained, identity);
  assert.deepEqual(await execute(retainedArchive, { ephemeral: false, retained: true }), { threadId: "thread", turnId: "turn" });
  await retainedArchive.finish();
  assert.match(await readFile(path.join(archiveDirectory(retained), "events.jsonl"), "utf8"), /turn\/completed/);
});

test("archive-only pressure retains early bindings and keeps Codex completion independent", async () => {
  const root = await mkdtemp(path.join(os.tmpdir(), "workflow-session-archive-"));
  const archive = new SessionArchive(root, identity);
  assert.deepEqual(await execute(archive, { ephemeral: true, flood: true }), { threadId: "thread", turnId: "turn" });
  await archive.finish();
  const directory = archiveDirectory(root);
  const data = await readFile(path.join(directory, "events.jsonl"), "utf8");
  const events = data.trim().split("\n").map(line => JSON.parse(line));
  const receipt = JSON.parse(await readFile(path.join(directory, "receipt.json"), "utf8"));
  assert.equal(events[0].type, "thread.identified");
  assert.equal(events[1].type, "turn.identified");
  assert.match(events[2].text, /An early note/);
  assert.equal(receipt.status, "incomplete");
  assert.equal(receipt.truncatedMessages, 1);
  assert(receipt.droppedRecords > 0);
  assert.equal(receipt.records, events.length);
  assert.doesNotMatch(data, /oversized-secret/);
});

test("an archive observer failure does not interrupt native completion parsing", async () => {
  const root = await mkdtemp(path.join(os.tmpdir(), "workflow-session-archive-"));
  const archive = new SessionArchive(root, identity);
  archive.observe = () => { throw new Error("capture failed"); };
  assert.deepEqual(await execute(archive, { ephemeral: true }), { threadId: "thread", turnId: "turn" });
  await archive.finish();
  const receipt = JSON.parse(await readFile(path.join(archiveDirectory(root), "receipt.json"), "utf8"));
  assert.equal(receipt.status, "incomplete");
  assert(receipt.droppedRecords > 0);
});

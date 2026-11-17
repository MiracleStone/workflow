import test from "node:test";
import assert from "node:assert/strict";
import { readFile, mkdir, writeFile, symlink } from "node:fs/promises";
import path from "node:path";
import childProcess from "node:child_process";
import { syncBuiltinESMExports } from "node:module";
import { fixture } from "./fixture.js";
import { id, sleep } from "../../src/runtime/util.js";
import {
  acquireHostLock,
  inspectJob,
  launchOwned,
  observeJob,
  inventoryDirectory,
} from "../../src/runtime/process.js";

test("native inventory uses complete metadata, skips reparse targets and enforces its entry budget", async () => {
  const directory = await fixture("native-inventory-bounds"), root = path.join(directory, "tree"), outside = path.join(directory, "outside");
  await mkdir(path.join(root, "nested"), {recursive:true}); await mkdir(outside);
  await writeFile(path.join(root, "a.bin"), "root"); await writeFile(path.join(root, "nested", "b.bin"), "nested");
  await writeFile(path.join(root, ".metadata"), "names"); await writeFile(path.join(outside, "not-counted.bin"), Buffer.alloc(65536));
  await symlink(outside, path.join(root, "linked"), "junction");
  assert.deepEqual(await inventoryDirectory(root, 5), {bytes:15, entries:5});
  await assert.rejects(inventoryDirectory(root, 4), /inventory_limit/);
  await writeFile(path.join(root, "a.bin"), "new");
  assert.deepEqual(await inventoryDirectory(root, 5), {bytes:14, entries:5});
  const alias = path.join(directory, "root-link"); await symlink(root, alias, "junction");
  await assert.rejects(inventoryDirectory(alias), /inventory_reparse/);
  await assert.rejects(inventoryDirectory(path.join(directory, "missing")), /inventory_unavailable/);
});

test("inventory timeout and excessive output reject only after the owned helper exits", async context => {
  const directory = await fixture("native-inventory-process-bounds"), original = childProcess.spawn;
  let mode = "output", child: ReturnType<typeof original> | undefined;
  context.mock.method(childProcess, "spawn", (...args: Parameters<typeof original>) => {
    if (Array.isArray(args[1]) && args[1][0] === "inventory") {
      child = original(process.execPath, ["-e", mode === "output"
        ? 'process.stdout.write("x".repeat(2048));setInterval(()=>{},1000);'
        : 'setInterval(()=>{},1000);'], {stdio:"pipe"});
      return child;
    }
    return original(...args);
  });
  syncBuiltinESMExports();
  try {
    await assert.rejects(inventoryDirectory(directory), /inventory_response_limit/);
    assert.ok(child?.pid); assert.throws(() => process.kill(child!.pid!, 0));
    mode = "timeout";
    await assert.rejects(inventoryDirectory(directory), /inventory_timeout/);
    assert.ok(child?.pid); assert.throws(() => process.kill(child!.pid!, 0));
  } finally { context.mock.restoreAll(); syncBuiltinESMExports(); }
});

test(
  "atomic Windows job contains a real descendant and cleans it on stdin loss",
  { skip: process.platform !== "win32" },
  async () => {
    const directory = await fixture("atomic-job-descendant-cleanup");
    const processDomain = await launchOwned({
      executable: process.execPath,
      args: [
        "-e",
        'const {spawn}=require("child_process");const c=spawn(process.execPath,["-e","setInterval(()=>{},1000)"],{stdio:"ignore"});console.log(c.pid);setInterval(()=>{},1000)',
      ],
      cwd: directory,
      directory,
      token: id(),
    });
    let text = "";
    processDomain.child.stdout.on(
      "data",
      (chunk: Buffer) => (text += chunk.toString()),
    );
    const birth = await processDomain.birth;
    for (let i = 0; i < 100 && !text.trim(); i++) await sleep(25);
    const descendant = Number(text.trim());
    assert.ok(descendant > 0);
    assert.equal(birth.atomicJobList, true);
    assert.equal(await inspectJob(processDomain.token), "active");
    const observation = await observeJob(processDomain.token);
    const proof = await processDomain.stop();
    assert.equal(proof.kind, "empty-job");
    assert.ok(observation && observation.memoryBytes > 0);
    assert.throws(() => process.kill(descendant, 0));
    assert.match(
      await readFile(path.join(directory, "exit.json"), "utf8"),
      /empty-job/,
    );
  },
);

test("native machine ownership excludes a second independent owner", async () => {
  const machine = id().replaceAll("-", "");
  const release = await acquireHostLock(machine);
  try {
    await assert.rejects(acquireHostLock(machine), /host_already_owned/);
  } finally {
    release();
  }
});

test(
  "killing supervisor leaves no live owned child job",
  { skip: process.platform !== "win32" },
  async () => {
    const directory = await fixture("supervisor-crash-cleanup");
    const domain = await launchOwned({
      executable: process.execPath,
      args: ["-e", "setInterval(()=>{},1000)"],
      cwd: directory,
      directory,
      token: id(),
    });
    const birth = await domain.birth;
    domain.child.kill();
    const proof = await domain.exited;
    assert.ok(["absent-job", "empty-job"].includes(proof.kind));
    assert.throws(() => process.kill(birth.pid, 0));
  },
);

test(
  "fenced launch intent cannot create a delayed process",
  { skip: process.platform !== "win32" },
  async () => {
    const directory = await fixture("pre-birth-launch-fence");
    const token = id();
    assert.equal(await inspectJob(token, directory), "absent");
    const domain = await launchOwned({
      executable: process.execPath,
      args: ["-e", "setInterval(()=>{},1000)"],
      cwd: directory,
      directory,
      token,
    });
    await assert.rejects(domain.birth, /native_containment_unavailable/);
    assert.ok(["empty-job", "absent-job"].includes((await domain.exited).kind));
    assert.equal(await inspectJob(token), "absent");
  },
);

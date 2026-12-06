import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { spawn, spawnSync } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import test, { type TestContext } from 'node:test';

import { FileWorkflowStore } from '../src/node/index';
import { WorkflowConflictError } from '../src/planTypes';
import { contentHash } from '../src/values';

function fixture(t: TestContext) {
  const temporaryRoot = fs.realpathSync(os.tmpdir());
  const root = fs.mkdtempSync(path.join(temporaryRoot, 'happycrafter-workflow-store-'));
  const store = new FileWorkflowStore(path.join(root, 'store'));
  t.after(() => {
    assert.equal(path.dirname(root), temporaryRoot);
    assert.ok(path.basename(root).startsWith('happycrafter-workflow-store-'));
    fs.rmSync(root, { recursive: true, force: true });
  });
  return { root, store };
}

function documentPath(store: FileWorkflowStore, key: string) {
  return path.join(store.root, 'documents', `${contentHash(key).slice(7)}.json`);
}

const storeModule = new URL('../src/node/index.ts', import.meta.url).href;
const packageRoot = fileURLToPath(new URL('..', import.meta.url));

test('persists cloned documents with optimistic revisions across store instances', async (t) => {
  const { store } = fixture(t);
  const key = 'runs/example';
  assert.equal(await store.read(key), null);
  const input = { nested: { value: 1 } };
  const initial = await store.compareAndSwap(key, null, input);
  assert.equal(initial.revision, 0);
  input.nested.value = 9;
  (initial.value as typeof input).nested.value = 8;
  const reopened = new FileWorkflowStore(store.root);
  assert.deepEqual(await reopened.read(key), { revision: 0, value: { nested: { value: 1 } } });
  await assert.rejects(reopened.compareAndSwap(key, null, {}), WorkflowConflictError);
  assert.deepEqual(await reopened.compareAndSwap(key, 0, ['updated']), { revision: 1, value: ['updated'] });
  await assert.rejects(store.compareAndSwap(key, 0, {}), WorkflowConflictError);
  for (const revision of [-1, 1.5, NaN, Infinity]) {
    await assert.rejects(store.compareAndSwap(key, revision, {}), /revision/);
  }
  assert.deepEqual(fs.readdirSync(path.join(store.root, 'locks')), []);
});

test('stores exact immutable YAML artifacts and checks content integrity', async (t) => {
  const { store } = fixture(t);
  const yaml = '# preserved comment\r\nname: 你好\r\nnodes: []\r\n';
  const ref = await store.putArtifact(yaml);
  assert.equal(ref, contentHash(yaml));
  assert.equal(await new FileWorkflowStore(store.root).getArtifact(ref), yaml);
  const file = path.join(store.root, 'artifacts', `${ref.slice(7)}.yaml`);
  const before = fs.statSync(file);
  assert.equal(await store.putArtifact(yaml), ref);
  assert.equal(fs.statSync(file).mtimeMs, before.mtimeMs);
  fs.writeFileSync(file, 'corrupt');
  await assert.rejects(store.getArtifact(ref), /Corrupt/);
  await assert.rejects(store.putArtifact(yaml), /Corrupt/);
  await assert.rejects(store.getArtifact(contentHash('missing')), /not found/);
  for (const invalid of ['../outside', 'sha256:../outside', 'abc', 'sha256:' + 'g'.repeat(64)]) {
    await assert.rejects(store.getArtifact(invalid), /reference/);
  }
  assert.deepEqual(fs.readdirSync(path.join(store.root, 'locks')), []);
});

test('rejects unsafe keys and corrupt snapshot schema, version, revision or hash', async (t) => {
  const { store } = fixture(t);
  for (const key of ['', '../outside', 'runs/../outside', '/absolute', 'C:\\absolute', 'a\0b', 'a//b', 'x'.repeat(1025)]) {
    await assert.rejects(store.read(key), /key/);
    await assert.rejects(store.compareAndSwap(key, null, {}), /key/);
    await assert.rejects(store.acquireRun(key), /key/);
  }
  await store.compareAndSwap('registry/index', null, { intact: true });
  const file = documentPath(store, 'registry/index');
  const original = fs.readFileSync(file, 'utf8');
  const mutations = [
    '{', 'null', '[]',
    JSON.stringify({ ...JSON.parse(original), formatVersion: 2 }),
    JSON.stringify({ ...JSON.parse(original), key: 'another' }),
    JSON.stringify({ ...JSON.parse(original), revision: 2 }),
    JSON.stringify({ ...JSON.parse(original), value: { intact: false } }),
    JSON.stringify({ ...JSON.parse(original), extra: true }),
  ];
  for (const invalid of mutations) {
    fs.writeFileSync(file, invalid);
    await assert.rejects(store.read('registry/index'), /Corrupt/);
    await assert.rejects(store.compareAndSwap('registry/index', 0, {}), /Corrupt/);
    assert.deepEqual(fs.readdirSync(path.join(store.root, 'locks')), []);
  }
  fs.writeFileSync(file, original);
  assert.deepEqual(await store.compareAndSwap('registry/index', 0, null), { revision: 1, value: null });
  assert.ok(fs.readdirSync(path.join(store.root, 'documents')).every((name) => name.endsWith('.json')));
});

test('rejects linked managed directories and files without touching their targets', async (t) => {
  const { root, store } = fixture(t);
  const outside = path.join(root, 'outside');
  fs.mkdirSync(outside);
  fs.writeFileSync(path.join(outside, 'keep.txt'), 'untouched');
  const documents = path.join(store.root, 'documents');
  fs.rmdirSync(documents);
  fs.symlinkSync(outside, documents, process.platform === 'win32' ? 'junction' : 'dir');
  await assert.rejects(store.read('safe'), /link/);
  await assert.rejects(store.compareAndSwap('safe', null, {}), /link/);
  assert.throws(() => new FileWorkflowStore(store.root), /link/);
  fs.unlinkSync(documents);
  fs.mkdirSync(documents);
  // A directory junction at a document filename works without Windows symlink privileges.
  fs.symlinkSync(outside, documentPath(store, 'safe'), process.platform === 'win32' ? 'junction' : 'dir');
  await assert.rejects(store.read('safe'), /regular file/);
  await assert.rejects(store.compareAndSwap('safe', null, {}), /regular file/);
  assert.equal(fs.readFileSync(path.join(outside, 'keep.txt'), 'utf8'), 'untouched');
  assert.deepEqual(fs.readdirSync(outside), ['keep.txt']);
});

test('run leases exclude competing callers until explicit release and recover exited owners', async (t) => {
  const { store } = fixture(t);
  const other = new FileWorkflowStore(store.root);
  const release = await store.acquireRun('run-a');
  await assert.rejects(other.acquireRun('run-a'), WorkflowConflictError);
  const independent = await other.acquireRun('run-b');
  independent();
  // A held run lease does not block its own document checkpoints.
  await store.compareAndSwap('runs/run-a', null, { status: 'running' });
  release();
  release();
  (await other.acquireRun('run-a'))();

  const exitedOwner = spawnSync(process.execPath, ['--import', 'tsx', '--input-type=module', '-e', `
    import { FileWorkflowStore } from ${JSON.stringify(storeModule)};
    await new FileWorkflowStore(process.argv[1]).acquireRun('abandoned');
  `, store.root], { cwd: packageRoot, encoding: 'utf8', timeout: 15_000, windowsHide: true });
  assert.equal(exitedOwner.status, 0, exitedOwner.stderr);
  assert.equal(fs.readdirSync(path.join(store.root, 'locks')).length, 1);
  (await store.acquireRun('abandoned'))();
  assert.deepEqual(fs.readdirSync(path.join(store.root, 'locks')), []);
});

test('unknown lock ownership fails closed instead of deleting it', async (t) => {
  const { store } = fixture(t);
  const prefix = `document-${contentHash('run').slice(7)}.`;
  const invalid = path.join(store.root, 'locks', `${prefix}unknown.lock`);
  fs.writeFileSync(invalid, '');
  await assert.rejects(store.compareAndSwap('run', null, {}), /Invalid workflow lock owner/);
  assert.deepEqual(fs.readdirSync(path.join(store.root, 'locks')), [path.basename(invalid)]);
  assert.equal(await store.read('run'), null);
});

test('atomic replacement failure retains the previous snapshot and releases its lock', async (t) => {
  const { store } = fixture(t);
  await store.compareAndSwap('runs/busy', null, { saved: true });
  const rename = t.mock.method(fs, 'renameSync', () => {
    throw Object.assign(new Error('simulated replacement contention'), { code: 'EPERM' });
  });
  await assert.rejects(store.compareAndSwap('runs/busy', 0, { saved: false }),
    process.platform === 'win32' ? WorkflowConflictError : /simulated replacement contention/);
  rename.mock.restore();
  assert.deepEqual(await store.read('runs/busy'), { revision: 0, value: { saved: true } });
  assert.deepEqual(fs.readdirSync(path.join(store.root, 'locks')), []);
  assert.deepEqual(fs.readdirSync(path.join(store.root, 'documents')), [path.basename(documentPath(store, 'runs/busy'))]);
  assert.equal((await store.compareAndSwap('runs/busy', 0, { saved: false })).revision, 1);
});

test('two processes cannot overwrite one another during repeated CAS contention', { timeout: 30_000 }, async (t) => {
  const { store } = fixture(t);
  await store.compareAndSwap('runs/shared', null, { count: 0 });
  const increments = 12;
  const source = `
    import { FileWorkflowStore } from ${JSON.stringify(storeModule)};
    const store = new FileWorkflowStore(process.argv[1]);
    process.stdout.write('ready\\n');
    await new Promise(resolve => process.stdin.once('data', resolve));
    for (let index = 0; index < ${increments}; index++) {
      let saved = false;
      for (let attempt = 0; attempt < 200; attempt++) {
        try {
          const current = await store.read('runs/shared');
          await store.compareAndSwap('runs/shared', current.revision, { count: current.value.count + 1 });
          saved = true;
          break;
        } catch (error) {
          if (error.name !== 'WorkflowConflictError') throw error;
          await new Promise(resolve => setTimeout(resolve, 2 + Math.random() * 8));
        }
      }
      if (!saved) throw new Error('CAS retries exhausted');
    }
  `;
  const workers = Array.from({ length: 2 }, () => {
    const child = spawn(process.execPath, ['--import', 'tsx', '--input-type=module', '-e', source, store.root], {
      cwd: packageRoot, stdio: ['pipe', 'pipe', 'pipe'], windowsHide: true,
    });
    t.after(() => { if (child.exitCode === null) child.kill(); });
    let stderr = '';
    child.stderr.on('data', (chunk) => { stderr += chunk.toString(); });
    const ready = new Promise<void>((resolve, reject) => {
      child.stdout.once('data', () => resolve());
      child.once('error', reject);
      child.once('exit', (code) => { if (code !== 0) reject(new Error(stderr || `Child exited ${code}`)); });
    });
    const done = new Promise<void>((resolve, reject) => {
      child.once('error', reject);
      child.once('exit', (code) => code === 0 ? resolve() : reject(new Error(stderr || `Child exited ${code}`)));
    });
    return { child, ready, done };
  });
  await Promise.all(workers.map((worker) => worker.ready));
  for (const worker of workers) worker.child.stdin.end('go');
  await Promise.all(workers.map((worker) => worker.done));
  assert.deepEqual(await store.read('runs/shared'), {
    revision: 2 * increments, value: { count: 2 * increments },
  });
  assert.deepEqual(fs.readdirSync(path.join(store.root, 'locks')), []);
});

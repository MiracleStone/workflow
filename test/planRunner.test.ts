import assert from 'node:assert/strict';
import test from 'node:test';
import { stringify } from 'yaml';

import { MemoryWorkflowStore } from '../src/memoryStore';
import { compileWorkflowPlan } from '../src/planning';
import { executeWorkflowPlan, WorkflowRunError } from '../src/planRunner';
import { WorkflowRegistry } from '../src/registry';
import type { PlannedWorkflowNode, WorkflowCapability, WorkflowDefinition, WorkflowRunRecord } from '../src/planTypes';
import type { JsonValue } from '../src/values';

const turn = () => new Promise<void>((resolve) => setImmediate(resolve));
function deferred() {
  let resolve!: () => void;
  const promise = new Promise<void>((yes) => { resolve = yes; });
  return { promise, resolve };
}

function capability(id: string, execute: WorkflowCapability['execute'], extra: Partial<WorkflowCapability> = {}): WorkflowCapability {
  return { id, version: '1', description: id, input: { type: 'object' }, output: { type: 'object' }, execute, ...extra };
}
function code(name: string, fn = name, extra: Partial<PlannedWorkflowNode> = {}): PlannedWorkflowNode {
  return { name, type: 'code', function: fn, ...extra };
}
function definition(nodes: PlannedWorkflowNode[], extra: Partial<WorkflowDefinition> = {}): WorkflowDefinition {
  return { name: 'root', version: '1', description: 'test', input: { type: 'object' }, output: { type: 'object' }, outputs: {}, nodes, ...extra };
}
async function prepare(nodes: PlannedWorkflowNode[], capabilities: WorkflowCapability[], extra: Partial<WorkflowDefinition> = {}, store = new MemoryWorkflowStore()) {
  const registry = new WorkflowRegistry(store);
  const plan = await compileWorkflowPlan(stringify(definition(nodes, extra)), { registry, capabilities, policy: { allowedEffects: [], maxRetries: 3 } });
  return { plan, store, capabilities, input: {}, runId: 'test-run' };
}
async function storedRun(store: MemoryWorkflowStore, id = 'test-run') {
  return (await store.read(`runs/${id}`))!.value as unknown as WorkflowRunRecord;
}

test('persists running attempts before effects and records void-emitted events before completion', async () => {
  const store = new MemoryWorkflowStore();
  const observed: string[] = [];
  const cap = capability('work', async (_input, context) => {
    const saved = await storedRun(store);
    assert.equal(saved.nodes.work!.status, 'running');
    assert.equal(saved.nodes.work!.attempt, context.attempt);
    context.emit({ progress: 'last event before returning' });
    return { answer: 42 };
  });
  const options = await prepare([code('work')], [cap], { outputs: { result: { node: 'work' } } }, store);
  const run = await executeWorkflowPlan({ ...options, onEvent: (event) => {
    observed.push(event.type);
    throw new Error('observer is broken');
  } });
  assert.equal(run.status, 'succeeded');
  assert.deepEqual(run.output, { result: { answer: 42 } });
  assert.ok(observed.indexOf('capability_event') < observed.indexOf('node_completed'));
  assert.deepEqual(run.events.map((event) => event.sequence), run.events.map((_, index) => index + 1));
  assert.deepEqual((await storedRun(store)).events, run.events);
});

test('each node receives only its resolved inputs and cannot mutate another node output', async () => {
  const options = await prepare([
    code('source'),
    code('mutate', 'mutate', { depends_on: ['source'], inputs: { payload: { node: 'source' } } }),
    code('observe', 'observe', { depends_on: ['source'], inputs: { payload: { node: 'source' } } }),
  ], [
    capability('source', async () => ({ nested: { value: 1 } })),
    capability('mutate', async (input) => { (input.payload as { nested: { value: number } }).nested.value = 9; return {}; }),
    capability('observe', async (input) => { assert.deepEqual(input, { payload: { nested: { value: 1 } } }); return {}; }),
  ]);
  assert.equal((await executeWorkflowPlan(options)).status, 'succeeded');
});

test('LLM execution receives immutable declared prompt/tools alongside explicit inputs', async () => {
  const options = await prepare([{
    name: 'agent', type: 'llm', runner: 'agent', tools: ['read'], prompt: { template: 'custom', instructions: 'do the task' },
    inputs: { task: { value: 'hello' } },
  }], [capability('agent', async (input) => {
    assert.deepEqual(input, { task: 'hello', prompt: { template: 'custom', instructions: 'do the task' }, tools: ['read'] });
    return {};
  }, { input: { type: 'object', properties: { task: { type: 'string' }, prompt: { type: 'object' }, tools: { type: 'array', items: { type: 'string' } } }, required: ['task', 'prompt', 'tools'], additionalProperties: false } })]);
  assert.equal((await executeWorkflowPlan(options)).status, 'succeeded');
});

test('LLM produces is injected exactly when declared, including an empty declaration', async () => {
  const received: JsonValue[] = [];
  const options = await prepare([
    { name: 'files', type: 'llm', runner: 'agent', tools: [], prompt: { template: 'custom' }, produces: ['result.ts'] },
    { name: 'empty', type: 'llm', runner: 'agent', tools: [], prompt: { template: 'custom' }, produces: [] },
    { name: 'omitted', type: 'llm', runner: 'agent', tools: [], prompt: { template: 'custom' } },
  ], [capability('agent', async (input) => { received.push(input); return {}; })]);
  await executeWorkflowPlan(options);
  assert.deepEqual(received, [
    { prompt: { template: 'custom' }, tools: [], produces: ['result.ts'] },
    { prompt: { template: 'custom' }, tools: [], produces: [] },
    { prompt: { template: 'custom' }, tools: [] },
  ]);
});

test('condition skips and fallback bindings can join without running an unselected capability', async () => {
  let unwanted = false;
  const options = await prepare([
    code('branch', 'branch', { when: { binding: { input: 'selected' }, equals: true } }),
    code('join', 'join', { depends_on: ['branch'], trigger_rule: 'all_done', inputs: { result: { node: 'branch', fallback: null } } }),
  ], [capability('branch', async () => { unwanted = true; return {}; }), capability('join', async (input) => input)], {
    outputs: { result: { node: 'join' } },
  });
  const run = await executeWorkflowPlan({ ...options, input: { selected: false } });
  assert.equal(unwanted, false);
  assert.equal(run.nodes.branch!.status, 'skipped');
  assert.deepEqual(run.output, { result: { result: null } });
});

test('all_done cleanup cannot turn a failed run into success', async () => {
  let cleanup = false;
  const options = await prepare([
    code('fail'), code('cleanup', 'cleanup', { depends_on: ['fail'], trigger_rule: 'all_done' }),
  ], [capability('fail', async () => { throw new Error('required work failed'); }), capability('cleanup', async () => { cleanup = true; return {}; })]);
  await assert.rejects(executeWorkflowPlan(options), /required work failed/);
  assert.equal(cleanup, true);
  assert.equal((await storedRun(options.store)).status, 'failed');
});

test('retry attempts are durable and operation identity is stable across retries', async () => {
  const ids: string[] = [];
  const attempts: number[] = [];
  const cap = capability('flaky', async (_input, context) => {
    ids.push(context.operationId);
    attempts.push(context.attempt);
    if (context.attempt < 3) throw new Error('transient');
    return { ok: true };
  });
  const options = await prepare([code('flaky', 'flaky', { retry: { attempts: 2, backoff_ms: [0] } })], [cap]);
  const run = await executeWorkflowPlan(options);
  assert.deepEqual(attempts, [1, 2, 3]);
  assert.equal(new Set(ids).size, 1);
  assert.equal(run.nodes.flaky!.attempt, 3);
  assert.equal(run.events.filter((event) => event.type === 'node_started').length, 3);
});

test('manual resume reuses valid completed nodes and restarts failed attempts with the same operation identity', async () => {
  let firstCalls = 0;
  const secondIds: string[] = [];
  const options = await prepare([
    code('first'), code('second', 'second', { depends_on: ['first'], inputs: { result: { node: 'first' } } }),
  ], [capability('first', async () => { firstCalls++; return { value: 1 }; }), capability('second', async (_input, context) => {
    secondIds.push(context.operationId);
    if (secondIds.length === 1) throw new Error('interrupted');
    return { done: true };
  })], { outputs: { result: { node: 'second' } } });
  await assert.rejects(executeWorkflowPlan(options), /interrupted/);
  await assert.rejects(executeWorkflowPlan(options), /already exists/);
  const run = await executeWorkflowPlan({ ...options, resume: true });
  assert.equal(firstCalls, 1);
  assert.equal(new Set(secondIds).size, 1);
  assert.equal(run.nodes.second!.attempt, 2);
  assert.equal(run.status, 'succeeded');
  assert.ok(run.events.some((event) => event.type === 'node_reused' && event.nodePath === 'first'));
});

test('resume rejects changed inputs and changed capability versions without changing the saved run', async () => {
  const options = await prepare([code('work')], [capability('work', async () => ({}))]);
  await executeWorkflowPlan(options);
  const before = await options.store.read('runs/test-run');
  await assert.rejects(executeWorkflowPlan({ ...options, resume: true, input: { changed: true } }), /different workflow input/);
  await assert.rejects(executeWorkflowPlan({ ...options, resume: true, capabilities: [{ ...options.capabilities[0]!, version: '2' }] }), /version|hash mismatch/);
  assert.deepEqual(await options.store.read('runs/test-run'), before);
});

test('resume revalidates cached output schema instead of accepting a completed marker alone', async () => {
  let calls = 0;
  const options = await prepare([code('work')], [capability('work', async () => { calls++; return { answer: 1 }; })]);
  await executeWorkflowPlan(options);
  const saved = (await options.store.read('runs/test-run'))!;
  const run = saved.value as unknown as WorkflowRunRecord;
  run.nodes.work!.output = 'invalid object output';
  await options.store.compareAndSwap('runs/test-run', saved.revision, run as unknown as JsonValue);
  await executeWorkflowPlan({ ...options, resume: true });
  assert.equal(calls, 2);
});

test('resume recomputes dependent input hashes when a previously failed upstream succeeds', async () => {
  let sourceCalls = 0;
  const received: JsonValue[] = [];
  const options = await prepare([
    code('source'), code('join', 'join', { depends_on: ['source'], trigger_rule: 'all_done', inputs: { value: { node: 'source', fallback: 0 } } }),
  ], [capability('source', async () => { if (++sourceCalls === 1) throw new Error('first failed'); return 7; }, { output: { type: 'integer' } }),
    capability('join', async (input) => { received.push(input.value!); return input; })]);
  await assert.rejects(executeWorkflowPlan(options), /first failed/);
  await executeWorkflowPlan({ ...options, resume: true });
  assert.deepEqual(received, [0, 7]);
});

test('nested workflows use locked versions, independent inputs and a shared leaf/resource capacity', { timeout: 2000 }, async () => {
  const store = new MemoryWorkflowStore();
  const registry = new WorkflowRegistry(store);
  await registry.register(stringify(definition([code('a', 'leaf'), code('b', 'leaf')], { name: 'child', outputs: { a: { node: 'a' } } })), { activate: true });
  let active = 0;
  let maximum = 0;
  const paths: string[] = [];
  const cap = capability('leaf', async (_input, context) => {
    paths.push(context.nodePath);
    maximum = Math.max(maximum, ++active);
    await turn();
    active--;
    return { ok: true };
  }, { resource: 'gpu' });
  const options = await prepare([
    { name: 'left', type: 'sub-workflow', subworkflow: { source: 'named', name: 'child' } },
    { name: 'right', type: 'sub-workflow', subworkflow: { source: 'named', name: 'child' } },
  ], [cap], {}, store);
  // Changing the default definition after compilation cannot affect this plan.
  await registry.register(stringify(definition([code('different', 'leaf')], { name: 'child', version: '2' })));
  const index = (await store.read('registry/index'))!;
  (index.value as { defaults: Record<string, string> }).defaults.child = '2';
  await store.compareAndSwap('registry/index', index.revision, index.value);
  const result = await executeWorkflowPlan({ ...options, maxConcurrency: 2, resources: { gpu: 1 } });
  assert.equal(result.status, 'succeeded');
  assert.equal(maximum, 1);
  assert.deepEqual(paths.sort(), ['left/a', 'left/b', 'right/a', 'right/b']);
  assert.equal(result.nodes.left!.status, 'completed');
});

test('nested parent attempts do not multiply an exhausted child retry budget', async () => {
  const store = new MemoryWorkflowStore();
  await new WorkflowRegistry(store).register(stringify(definition([
    code('leaf', 'leaf', { retry: { attempts: 1, backoff_ms: [0] } }),
  ], { name: 'child' })), { activate: true });
  let calls = 0;
  const options = await prepare([{ name: 'parent', type: 'sub-workflow', subworkflow: { source: 'named', name: 'child' }, retry: { attempts: 1, backoff_ms: [0] } }], [
    capability('leaf', async () => { calls++; throw new Error('still unavailable'); }),
  ], {}, store);
  await assert.rejects(executeWorkflowPlan(options), /retry budget exhausted/);
  assert.equal(calls, 2);
});

test('timeout retains run/resource ownership until the ignoring handler really exits', { timeout: 2000 }, async () => {
  const entered = deferred();
  const timedOut = deferred();
  const release = deferred();
  let secondStarted = false;
  let returned = false;
  const options = await prepare([
    code('slow', 'slow', { timeout_ms: 10 }), code('second'),
  ], [capability('slow', async (_input, context) => {
    context.signal!.addEventListener('abort', timedOut.resolve, { once: true });
    entered.resolve();
    await release.promise;
    return {};
  }, { resource: 'gpu' }), capability('second', async () => { secondStarted = true; return {}; }, { resource: 'gpu' })]);
  const result = executeWorkflowPlan({ ...options, maxConcurrency: 2 });
  const failed = assert.rejects(result, /timed out/).then(() => { returned = true; });
  await entered.promise;
  await timedOut.promise;
  await turn();
  assert.equal(secondStarted, false);
  assert.equal(returned, false);
  await assert.rejects(options.store.acquireRun(options.runId), /already executing/);
  release.resolve();
  await failed;
  assert.equal(secondStarted, true);
  assert.equal((await storedRun(options.store)).status, 'failed');
  (await options.store.acquireRun(options.runId))();
});

test('cancellation drains an ignoring handler, cancels resource waiters and persists cancelled', { timeout: 2000 }, async () => {
  const entered = deferred();
  const release = deferred();
  const abort = new AbortController();
  let secondStarted = false;
  const options = await prepare([code('slow'), code('second')], [
    capability('slow', async () => { entered.resolve(); await release.promise; return {}; }, { resource: 'gpu' }),
    capability('second', async () => { secondStarted = true; return {}; }, { resource: 'gpu' }),
  ]);
  const result = executeWorkflowPlan({ ...options, signal: abort.signal });
  const failed = assert.rejects(result, (error) => error instanceof WorkflowRunError && error.runId === options.runId);
  await entered.promise;
  abort.abort();
  await turn();
  await assert.rejects(options.store.acquireRun(options.runId), /already executing/);
  release.resolve();
  await failed;
  assert.equal(secondStarted, false);
  assert.equal((await storedRun(options.store)).status, 'cancelled');
});

test('a failed void-event write stops further calls and holds the lock while active work drains', { timeout: 2000 }, async () => {
  const failedWrite = deferred();
  const release = deferred();
  class FaultStore extends MemoryWorkflowStore {
    rejected = false;
    override async compareAndSwap(key: string, revision: number | null, value: JsonValue) {
      if (key.startsWith('runs/') && !this.rejected
        && (value as unknown as WorkflowRunRecord).events.at(-1)?.type === 'capability_event') {
        this.rejected = true;
        failedWrite.resolve();
        throw new Error('event persistence failed');
      }
      return super.compareAndSwap(key, revision, value);
    }
  }
  const store = new FaultStore();
  let nextCalled = false;
  const options = await prepare([code('first'), code('next')], [
    capability('first', async (_input, context) => { context.emit({ progress: 1 }); await release.promise; return {}; }),
    capability('next', async () => { nextCalled = true; return {}; }),
  ], {}, store);
  const result = executeWorkflowPlan({ ...options, maxConcurrency: 1 });
  const failed = assert.rejects(result, /event persistence failed/);
  await failedWrite.promise;
  await turn();
  assert.equal(nextCalled, false);
  await assert.rejects(store.acquireRun(options.runId), /already executing/);
  release.resolve();
  await failed;
  assert.equal(nextCalled, false);
  assert.equal((await storedRun(store)).status, 'failed');
});

test('duplicate concurrent execution is rejected and cannot overwrite the active run', async () => {
  const entered = deferred();
  const release = deferred();
  const options = await prepare([code('work')], [capability('work', async () => { entered.resolve(); await release.promise; return {}; })]);
  const first = executeWorkflowPlan(options);
  await entered.promise;
  await assert.rejects(executeWorkflowPlan({ ...options, resume: true }), /already executing/);
  assert.equal((await storedRun(options.store)).status, 'running');
  release.resolve();
  await first;
});

test('invalid capability output fails validation and never reaches downstream effects', async () => {
  let downstream = false;
  const options = await prepare([code('bad'), code('after', 'after', { depends_on: ['bad'] })], [
    capability('bad', async () => 'not an object'), capability('after', async () => { downstream = true; return {}; }),
  ]);
  await assert.rejects(executeWorkflowPlan(options), /expected object/);
  assert.equal(downstream, false);
  assert.equal((await storedRun(options.store)).nodes.after!.status, 'skipped');
});

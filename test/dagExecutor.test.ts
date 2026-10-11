import assert from 'node:assert/strict';
import { getEventListeners } from 'node:events';
import test from 'node:test';

import {
  executeWorkflow,
  type ExecuteOptions,
  type Workflow,
  type WorkflowCheckpoint,
  type WorkflowNode,
} from '../src/dagExecutor';

type Context = Record<string, unknown>;
type Node = WorkflowNode<Context, never>;

function node(id: string, handler: Node['handler'] = async () => ({}), extra: Partial<Node> = {}): Node {
  return { id, label: id, kind: 'apply', handler, ...extra };
}

function run(nodes: Node[], options: Partial<ExecuteOptions<Context, never>> = {}) {
  return executeWorkflow<Context, never>({
    workflow: { id: 'test', nodes }, initialCtx: {}, emit: () => {}, ...options,
  });
}

function deferred<T = void>() {
  let resolve!: (value: T) => void;
  let reject!: (reason: unknown) => void;
  const promise = new Promise<T>((yes, no) => { resolve = yes; reject = no; });
  return { promise, resolve, reject };
}

const turn = () => new Promise<void>((resolve) => setImmediate(resolve));

test('more than 32 sibling expansions and repeated definitions are unrestricted', async () => {
  let handled = 0;
  await run(Array.from({ length: 80 }, (_, index) => node(`sub-${index}`, undefined, { type: 'sub-workflow' })), {
    resolveSubworkflow: async () => ({ id: 'shared-definition', nodes: [node('child', async () => { handled++; return {}; })] }),
  });
  assert.equal(handled, 80);
});

test('deep acyclic expansion has no fixed count limit', async () => {
  let resolved = 0;
  await run([node('sub', undefined, { type: 'sub-workflow' })], {
    resolveSubworkflow: async () => {
      resolved++;
      return { id: `definition-${resolved}`, nodes: resolved < 70 ? [node('next', undefined, { type: 'sub-workflow' })] : [node('leaf')] };
    },
  });
  assert.equal(resolved, 70);
});

test('ancestor recursion is rejected before children are spliced, including a resumed expansion', async () => {
  for (const resumed of [false, true]) {
    let childRan = false;
    await assert.rejects(run([node('sub', undefined, { type: 'sub-workflow' })], {
      initialExpandedNodeIds: resumed ? ['sub'] : [],
      resolveSubworkflow: async () => ({ id: 'test', nodes: [node('child', async () => { childRan = true; return {}; })] }),
    }), /recursive sub-workflow definition/);
    assert.equal(childRan, false);
  }
});

test('indirect recursion compares stable definition identity rather than object identity', async () => {
  let calls = 0;
  await assert.rejects(run([node('sub', undefined, { type: 'sub-workflow' })], {
    resolveSubworkflow: async () => {
      calls++;
      return { id: calls % 2 ? 'A' : 'B', nodes: [node('next', undefined, { type: 'sub-workflow' })] };
    },
  }), /A -> B -> A/);
  assert.equal(calls, 3);
});

test('ready queue releases a fast branch before its unrelated sibling finishes', { timeout: 1000 }, async () => {
  const slow = deferred();
  const downstream = deferred();
  const order: string[] = [];
  const result = run([
    node('fast', async () => ({ fast: true })),
    node('slow', async () => { await slow.promise; order.push('slow'); return {}; }),
    node('next', async ({ ctx }) => {
      assert.equal(ctx.fast, true);
      order.push('next');
      downstream.resolve();
      return {};
    }, { depends_on: ['fast'] }),
  ], { maxConcurrency: 2 });
  await downstream.promise;
  assert.deepEqual(order, ['next']);
  slow.resolve();
  await result;
  assert.deepEqual(order, ['next', 'slow']);
});

test('capacity defaults to four and validates explicit limits before starting', async () => {
  let starts = 0;
  const gate = deferred();
  const nodes = Array.from({ length: 7 }, (_, index) => node(String(index), async () => {
    starts++;
    await gate.promise;
    return {};
  }));
  const result = run(nodes);
  await turn();
  assert.equal(starts, 4);
  gate.resolve();
  await result;
  assert.equal(starts, 7);
  for (const maxConcurrency of [0, -1, 1.5, Infinity, NaN]) {
    await assert.rejects(run(nodes, { maxConcurrency }), /positive integer/);
  }
  assert.equal(starts, 7);
});

test('checkpoints are serial and dependencies wait for their persistence', async () => {
  const persist = deferred();
  const entered = deferred();
  let calls = 0;
  let inside = 0;
  let maxInside = 0;
  let downstream = false;
  const checkpoints: WorkflowCheckpoint<Context>[] = [];
  const result = run([
    node('a', async () => ({ a: 1 })),
    node('b', async () => ({ b: 2 })),
    node('after', async () => { downstream = true; return {}; }, { depends_on: ['a'] }),
  ], { onCheckpoint: async (checkpoint) => {
    calls++;
    inside++;
    maxInside = Math.max(maxInside, inside);
    checkpoints.push(checkpoint);
    if (calls === 1) { entered.resolve(); await persist.promise; }
    inside--;
  } });
  await entered.promise;
  await turn();
  assert.equal(calls, 1);
  assert.equal(downstream, false);
  assert.equal(checkpoints[0]!.nodeStatuses.b, 'running');
  persist.resolve();
  await result;
  assert.equal(maxInside, 1);
  assert.equal(calls, 3);
  assert.equal(downstream, true);
  assert.equal(checkpoints[0]!.nodeStatuses.b, 'running', 'older snapshots do not mutate');
});

test('checkpoint rejection drains already-started work and never starts more nodes', async () => {
  const sibling = deferred();
  const failed = deferred();
  const failure = new Error('storage offline');
  let siblingEnded = false;
  let startedLater = false;
  let finished = false;
  let checkpoints = 0;
  const result = run([
    node('first'),
    node('sibling', async () => { await sibling.promise; siblingEnded = true; return {}; }),
    node('later', async () => { startedLater = true; return {}; }),
  ], { maxConcurrency: 2, onCheckpoint: async () => {
    checkpoints++;
    failed.resolve();
    throw failure;
  } });
  const rejected = assert.rejects(result, (error) => error === failure).then(() => { finished = true; });
  await failed.promise;
  await turn();
  assert.equal(finished, false);
  assert.equal(startedLater, false);
  sibling.resolve();
  await rejected;
  assert.equal(siblingEnded, true);
  assert.equal(startedLater, false);
  assert.equal(checkpoints, 1);
});

test('concurrent top-level context writes conflict atomically by default', async () => {
  let checkpoint: WorkflowCheckpoint<Context> | undefined;
  await assert.rejects(run([
    node('a', async () => ({ shared: 'first' })),
    node('b', async () => ({ shared: 'second', other: 'must not apply' })),
  ], { onCheckpoint: (value) => { checkpoint = value; } }), /context write conflict.*shared/);
  assert.equal(checkpoint!.ctx.shared, 'first');
  assert.equal(checkpoint!.ctx.other, undefined);
  assert.equal(checkpoint!.nodeStatuses.b, 'error');
});

test('same-value concurrent writes and downstream overwrites are allowed', async () => {
  const result = await run([
    node('a', async () => ({ shared: 1 })),
    node('b', async () => ({ shared: 1 })),
    node('next', async () => ({ shared: 2 }), { depends_on: ['a', 'b'] }),
  ]);
  assert.equal(result.shared, 2);
});

test('explicit last-completion-wins follows settlement order during slow checkpoints', async () => {
  const persistence = deferred();
  const checkpointEntered = deferred();
  const a = deferred();
  const b = deferred();
  const result = run([
    node('trigger'),
    node('a', async () => { await a.promise; return { value: 'a' }; }),
    node('b', async () => { await b.promise; return { value: 'b' }; }),
  ], { contextConflictPolicy: 'last-completion-wins', onCheckpoint: async ({ completedNodeIds }) => {
    if (completedNodeIds.length === 1) { checkpointEntered.resolve(); await persistence.promise; }
  } });
  await checkpointEntered.promise;
  b.resolve();
  await turn();
  a.resolve();
  await turn();
  persistence.resolve();
  assert.equal((await result).value, 'a');
});

test('each handler receives a separate shallow snapshot', async () => {
  const service = new Map([['key', 'value']]);
  const initialCtx = { name: 'initial', service };
  await run([
    node('mutate', async ({ ctx }) => { ctx.name = 'local mutation'; return {}; }),
    node('observe', async ({ ctx }) => {
      assert.equal(ctx.name, 'initial');
      assert.equal(ctx.service, service);
      return {};
    }),
  ], { initialCtx });
  assert.equal(initialCtx.name, 'initial');
});

test('lifecycle callbacks occur once per attempt and once per terminal node', async () => {
  const starts: string[] = [];
  const ends: string[] = [];
  const workflow: Workflow<Context, never> = {
    id: 'events',
    nodes: [node('work', async ({ attempt, iteration }) => {
      if (attempt === 1) throw new Error('retry');
      return { done: iteration === 2 };
    }, { retry: { attempts: 1, backoffMs: () => 0 }, loop: { until: (ctx) => !!ctx.done, max_iterations: 2 } })],
    onNodeStart: (current, attempt, iteration) => starts.push(`${current.id}:${attempt}:${iteration}`),
    onNodeEnd: (current, status) => ends.push(`${current.id}:${status}`),
  };
  await run([], { workflow });
  assert.deepEqual(starts, ['work:1:1', 'work:2:1', 'work:1:2', 'work:2:2']);
  assert.deepEqual(ends, ['work:completed']);
});

test('when=false prevents resolving or executing a sub-workflow', async () => {
  let resolved = false;
  const result = await run([node('sub', undefined, { type: 'sub-workflow', when: () => false })], {
    resolveSubworkflow: async () => { resolved = true; return { id: 'child', nodes: [node('child')] }; },
  });
  assert.equal(resolved, false);
  assert.deepEqual(result, {});
});

test('all_done sub-workflow entry runs cleanup children after upstream failure', async () => {
  const ran: string[] = [];
  let checkpoint: WorkflowCheckpoint<Context> | undefined;
  await assert.rejects(run([
    node('fail', async () => { throw new Error('upstream failure'); }),
    node('cleanup', undefined, { type: 'sub-workflow', depends_on: ['fail'], trigger_rule: 'all_done' }),
  ], {
    resolveSubworkflow: async () => ({ id: 'cleanup', nodes: [node('child', async () => { ran.push('child'); return {}; })] }),
    onCheckpoint: (value) => { checkpoint = value; },
  }), /upstream failure/);
  assert.deepEqual(ran, ['child']);
  assert.equal(checkpoint!.nodeStatuses.cleanup, 'completed');
});

test('one_success is evaluated at entry and cannot hide a sub-workflow failure at exit', async () => {
  let ran = false;
  let checkpoint: WorkflowCheckpoint<Context> | undefined;
  await assert.rejects(run([
    node('success'),
    node('skipped', undefined, { when: () => false }),
    node('sub', undefined, { type: 'sub-workflow', depends_on: ['success', 'skipped'], trigger_rule: 'one_success' }),
  ], {
    resolveSubworkflow: async () => ({ id: 'child', nodes: [node('child', async () => { ran = true; throw new Error('child failure'); })] }),
    onCheckpoint: (value) => { checkpoint = value; },
  }), /child failure/);
  assert.equal(ran, true);
  assert.equal(checkpoint!.nodeStatuses.sub, 'skipped');
});

test('resolver failures become node errors so all_done cleanup still runs', async () => {
  let cleanup = false;
  await assert.rejects(run([
    node('sub', undefined, { type: 'sub-workflow' }),
    node('cleanup', async () => { cleanup = true; return {}; }, { depends_on: ['sub'], trigger_rule: 'all_done' }),
  ], { resolveSubworkflow: async () => { throw new Error('resolver failed'); } }), /resolver failed/);
  assert.equal(cleanup, true);
});

test('sub-workflow definitions are reusable and do not emit implicit entry events', async () => {
  const starts: string[] = [];
  const ends: string[] = [];
  const workflow: Workflow<Context, never> = {
    id: 'reuse', nodes: [node('sub', undefined, { type: 'sub-workflow' }), node('after', undefined, { depends_on: ['sub'] })],
    onNodeStart: (current) => starts.push(current.id),
    onNodeEnd: (current) => ends.push(current.id),
  };
  const sub: Workflow<Context, never> = { id: 'child', nodes: [node('child')] };
  for (let index = 0; index < 2; index++) await run([], { workflow, resolveSubworkflow: async () => sub });
  assert.deepEqual(starts, ['sub', 'sub/child', 'after', 'sub', 'sub/child', 'after']);
  assert.deepEqual(ends, ['sub/child', 'sub', 'after', 'sub/child', 'sub', 'after']);
  assert.equal(workflow.nodes[0]!.type, 'sub-workflow');
  assert.equal(workflow.nodes[0]!.depends_on, undefined);
  assert.equal(sub.nodes[0]!.id, 'child');
});

test('restore preserves skipped/error states and reschedules interrupted running nodes', async () => {
  const ran: string[] = [];
  let checkpoint: WorkflowCheckpoint<Context> | undefined;
  const record = (id: string, extra: Partial<Node> = {}) => node(id, async () => { ran.push(id); return {}; }, extra);
  await assert.rejects(run([
    record('done'), record('skipped'), record('failed'), record('interrupted'),
    record('cleanup', { depends_on: ['failed'], trigger_rule: 'all_done' }),
  ], {
    initialCompletedNodeIds: ['done', 'skipped'],
    initialNodeStatuses: { skipped: 'skipped', failed: 'error', interrupted: 'running' },
    onCheckpoint: (value) => { checkpoint = value; },
  }), /restored workflow node "failed"/);
  assert.deepEqual(ran, ['interrupted', 'cleanup']);
  assert.equal(checkpoint!.nodeStatuses.skipped, 'skipped');
  assert.equal(checkpoint!.nodeStatuses.failed, 'error');
});

test('restore reuses subgraph entry decisions and namespaced completed children', async () => {
  const ran: string[] = [];
  await run([
    node('sub', undefined, { type: 'sub-workflow', when: () => { throw new Error('must not reevaluate'); } }),
  ], {
    initialExpandedNodeIds: ['sub'],
    initialCompletedNodeIds: ['sub/first'],
    resolveSubworkflow: async () => ({ id: 'sub', nodes: [
      node('first', async () => { throw new Error('must not rerun'); }),
      node('second', async () => { ran.push('second'); return {}; }, { depends_on: ['first'] }),
    ] }),
  });
  assert.deepEqual(ran, ['second']);
});

test('restoring a terminal subgraph preserves descendant failure without resolving again', async () => {
  await assert.rejects(run([node('sub', undefined, { type: 'sub-workflow' })], {
    initialNodeStatuses: { sub: 'skipped', 'sub/failed': 'error' },
    initialExpandedNodeIds: ['sub'],
    resolveSubworkflow: async () => { throw new Error('must not resolve a terminal subgraph'); },
  }), /restored workflow node "sub\/failed"/);
});

test('restores an actual persisted expansion checkpoint without reevaluating its guard', async () => {
  let captured: WorkflowCheckpoint<Context> | undefined;
  let guardCalls = 0;
  const workflow: Workflow<Context, never> = { id: 'restore', nodes: [node('sub', undefined, {
    type: 'sub-workflow', when: () => { guardCalls++; return true; },
  })] };
  const resolveSubworkflow = async (): Promise<Workflow<Context, never>> => ({
    id: 'child', nodes: [node('child', async () => ({ value: 42 }))],
  });
  await assert.rejects(run([], { workflow, resolveSubworkflow, onCheckpoint: (checkpoint) => {
    captured = checkpoint;
    throw new Error('interrupt after expansion');
  } }), /interrupt after expansion/);
  assert.deepEqual(captured!.expandedNodeIds, ['sub']);
  assert.deepEqual(captured!.nodeStatuses, { sub: 'pending', 'sub/child': 'pending' });
  const result = await run([], {
    workflow, resolveSubworkflow, initialCtx: captured!.ctx,
    initialNodeStatuses: captured!.nodeStatuses, initialExpandedNodeIds: captured!.expandedNodeIds,
  });
  assert.equal(result.value, 42);
  assert.equal(guardCalls, 1);
});

test('aborting a just-completed handler stops its dependents', async () => {
  const abort = new AbortController();
  let downstream = false;
  await assert.rejects(run([
    node('first', async () => { abort.abort(); return { externalEffectMayHaveHappened: true }; }),
    node('after', async () => { downstream = true; return {}; }, { depends_on: ['first'] }),
  ], { signal: abort.signal }), { name: 'AbortError' });
  assert.equal(downstream, false);
});

test('abort while checkpointing does not release pending work', async () => {
  const abort = new AbortController();
  let downstream = false;
  await assert.rejects(run([
    node('first'), node('after', async () => { downstream = true; return {}; }, { depends_on: ['first'] }),
  ], { signal: abort.signal, onCheckpoint: () => { abort.abort(); } }), { name: 'AbortError' });
  assert.equal(downstream, false);
});

test('cancellation from start observers prevents invoking handlers and resolvers', async () => {
  for (const type of ['code', 'sub-workflow'] as const) {
    const abort = new AbortController();
    let invoked = false;
    await assert.rejects(run([], {
      workflow: {
        id: 'cancel-on-start',
        nodes: [node('work', async () => { invoked = true; return {}; }, { type })],
        onNodeStart: () => abort.abort(),
      },
      signal: abort.signal,
      resolveSubworkflow: async () => { invoked = true; return null; },
    }), { name: 'AbortError' });
    assert.equal(invoked, false);
  }
});

test('already-aborted retry failures do not wait for backoff or rerun', { timeout: 1000 }, async () => {
  const abort = new AbortController();
  let attempts = 0;
  await assert.rejects(run([node('retry', async () => {
    attempts++;
    abort.abort();
    throw new Error('failed during cancellation');
  }, { retry: { attempts: 2, backoffMs: () => 60_000 } })], { signal: abort.signal }), { name: 'AbortError' });
  assert.equal(attempts, 1);
  assert.equal(getEventListeners(abort.signal, 'abort').length, 0);
});

test('successful retry timers remove abort listeners', async () => {
  const abort = new AbortController();
  await run([node('retry', async ({ attempt }) => {
    if (attempt < 4) throw new Error('transient');
    return {};
  }, { retry: { attempts: 3, backoffMs: () => 1 } })], { signal: abort.signal });
  assert.equal(getEventListeners(abort.signal, 'abort').length, 0);
});

test('abort during retry backoff removes its listener', async () => {
  const abort = new AbortController();
  const result = run([node('retry', async () => { throw new Error('transient'); }, {
    retry: { attempts: 1, backoffMs: () => 60_000 },
  })], { signal: abort.signal });
  const rejected = assert.rejects(result, { name: 'AbortError' });
  await turn();
  assert.equal(getEventListeners(abort.signal, 'abort').length, 1);
  abort.abort();
  await rejected;
  assert.equal(getEventListeners(abort.signal, 'abort').length, 0);
});

test('invalid initial and expanded DAGs fail without partially scheduling children', async () => {
  await assert.rejects(run([node('a', undefined, { depends_on: ['missing'] })]), /unknown node/);
  await assert.rejects(run([node('a'), node('a')]), /duplicate node/);
  await assert.rejects(run([node('a', undefined, { depends_on: ['b'] }), node('b', undefined, { depends_on: ['a'] })]), /cycle/);
  let childRan = false;
  await assert.rejects(run([node('sub', undefined, { type: 'sub-workflow' })], {
    resolveSubworkflow: async () => ({ id: 'invalid', nodes: [
      node('first', async () => { childRan = true; return {}; }),
      node('second', undefined, { depends_on: ['outside'] }),
    ] }),
  }), /not a sibling/);
  assert.equal(childRan, false);
});

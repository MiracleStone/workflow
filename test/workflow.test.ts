import assert from 'node:assert/strict';
import test from 'node:test';

import { executeWorkflow, loadWorkflow, validateWorkflowYaml, type NodeHandler } from '../src/index';

test('executes a loaded workflow with injected code operations', async () => {
  const workflow = loadWorkflow<Record<string, unknown>, never>(
    `name: independent\nnodes:\n  - name: write\n    brief: write\n    icon_hint: apply\n    type: code\n    function: write\n`,
    { codeOps: { write: async () => ({ value: 42 }) } },
  );
  const result = await executeWorkflow({ workflow, initialCtx: {}, emit: () => {} });
  assert.equal(result.value, 42);
});

test('validates graph dependencies without app configuration', () => {
  const errors = validateWorkflowYaml(
    `name: invalid\nnodes:\n  - name: child\n    brief: child\n    icon_hint: apply\n    type: code\n    function: write\n    depends_on: [missing]\n`,
    {
      toolSets: new Set(),
      toolNames: new Set(),
      codeOps: new Set(['write']),
      dynamicRefPrefixes: [],
      staticKeys: new Set(),
      namedWorkflows: new Set(),
    },
  );
  assert.ok(errors.some((error) => error.includes('depends on unknown node')));
});

const loopYaml = (maxIterations?: number) => `name: uncapped
nodes:
  - name: repair
    brief: repair
    icon_hint: apply
    type: code
    function: repair
    loop:
      until_context_key: done
${maxIterations === undefined ? '' : `      max_iterations: ${maxIterations}\n`}`;

function loadLoop(handler: NodeHandler<Record<string, unknown>, never>, maxIterations?: number) {
  return loadWorkflow<Record<string, unknown>, never>(loopYaml(maxIterations), {
    codeOps: { repair: handler },
  });
}

test('a loaded loop with no iteration cap continues beyond three iterations until success', async () => {
  const errors = validateWorkflowYaml(loopYaml(), {
    toolSets: new Set(), toolNames: new Set(), codeOps: new Set(['repair']),
    dynamicRefPrefixes: [], staticKeys: new Set(), namedWorkflows: new Set(),
  });
  assert.deepEqual(errors, []);
  const iterations: number[] = [];
  const workflow = loadLoop(async ({ ctx, iteration }) => {
    iterations.push(iteration);
    assert.equal(ctx.count ?? 0, iteration - 1);
    return { count: iteration, done: iteration === 6 };
  });
  assert.equal(workflow.nodes[0]!.loop!.max_iterations, undefined);
  const result = await executeWorkflow({ workflow, initialCtx: {}, emit: () => {} });
  assert.deepEqual(iterations, [1, 2, 3, 4, 5, 6]);
  assert.deepEqual(result, { count: 6, done: true });
});

test('an explicitly capped loop still stops at its configured limit', async () => {
  let calls = 0;
  const workflow = loadLoop(async () => { calls++; return { done: false }; }, 3);
  await assert.rejects(executeWorkflow({ workflow, initialCtx: {}, emit: () => {} }), /exceeded 3 iterations/);
  assert.equal(calls, 3);
});

test('an uncapped loop stops on user abort without another iteration', async () => {
  const controller = new AbortController();
  let calls = 0;
  const workflow = loadLoop(async () => {
    calls++;
    if (calls === 5) controller.abort();
    return { done: false };
  });
  // An abort from the handler must also stop before entering a long backoff.
  workflow.nodes[0]!.loop!.backoffMs = (iteration) => iteration === 5 ? 60_000 : 0;
  await assert.rejects(executeWorkflow({ workflow, initialCtx: {}, emit: () => {}, signal: controller.signal }), { name: 'AbortError' });
  assert.equal(calls, 5);
});

test('a user abort interrupts an uncapped loop while waiting between iterations', async () => {
  const controller = new AbortController();
  let calls = 0;
  const workflow = loadLoop(async () => {
    calls++;
    setTimeout(() => controller.abort(), 0);
    return { done: false };
  });
  workflow.nodes[0]!.loop!.backoffMs = () => 60_000;
  await assert.rejects(executeWorkflow({ workflow, initialCtx: {}, emit: () => {}, signal: controller.signal }), { name: 'AbortError' });
  assert.equal(calls, 1);
});

test('a zero-backoff uncapped loop yields to user cancellation', async () => {
  const controller = new AbortController();
  let calls = 0;
  const workflow = loadLoop(async () => {
    calls++;
    if (calls === 1) setTimeout(() => controller.abort(), 0);
    return { done: false };
  });
  await assert.rejects(executeWorkflow({ workflow, initialCtx: {}, emit: () => {}, signal: controller.signal }), { name: 'AbortError' });
  assert.equal(calls, 1);
});

test('an uncapped loop propagates the original handler failure without retrying it', async () => {
  const failure = new Error('storage unavailable');
  let calls = 0;
  const workflow = loadLoop(async () => { calls++; throw failure; });
  await assert.rejects(executeWorkflow({ workflow, initialCtx: {}, emit: () => {} }), (error) => error === failure);
  assert.equal(calls, 1);
});

test('explicit loop caps must remain positive safe integers', () => {
  for (const maxIterations of [0, -1, 1.5, Number.MAX_SAFE_INTEGER + 1]) {
    assert.throws(() => loadLoop(async () => ({}), maxIterations), /loop\.max_iterations must be an integer >= 1/);
  }
});

test('the removed ask-user quota is no longer accepted in workflow YAML', () => {
  const errors = validateWorkflowYaml(loopYaml().replace('    loop:', '    max_ask_user: 1\n    loop:'), {
    toolSets: new Set(), toolNames: new Set(), codeOps: new Set(['repair']),
    dynamicRefPrefixes: [], staticKeys: new Set(), namedWorkflows: new Set(),
  });
  assert.ok(errors.some((error) => error.includes('max_ask_user')));
});

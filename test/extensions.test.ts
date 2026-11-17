import assert from 'node:assert/strict';
import test from 'node:test';
import { stringify } from 'yaml';
import { MemoryWorkflowStore } from '../src/memoryStore';
import { WorkflowRegistry } from '../src/registry';
import { WorkflowNodeRegistry } from '../src/nodeRegistry';
import { compileWorkflowPlan } from '../src/planning';
import { executeWorkflowPlan } from '../src/planRunner';
import type { WorkflowCapability, PlannedWorkflowNode, WorkflowRunRecord } from '../src/planTypes';

const object = { type: 'object' } as const;
const base = (nodes: PlannedWorkflowNode[]) => ({ name: 'root', version: '1', description: 'extensions', input: object, output: object, outputs: {}, nodes });
const cap = (extra: Partial<WorkflowCapability> = {}): WorkflowCapability => ({ id: 'work', version: '1', description: 'test executor', input: object, output: object, execute: async () => ({}), ...extra });
async function setup(nodes: PlannedWorkflowNode[], capabilities: WorkflowCapability[], store = new MemoryWorkflowStore()) {
  const registry = new WorkflowRegistry(store);
  const plan = await compileWorkflowPlan(stringify(base(nodes)), { registry, capabilities, policy: { allowedEffects: [], maxNodes: 100 } });
  return { plan, capabilities, store, input: {}, runId: 'extensions' };
}
const work: PlannedWorkflowNode = { name: 'work', type: 'code', function: 'work' };

test('namespaced nodes require explicit registration, validate config and lock executor metadata', async () => {
  let received: unknown;
  const executor = cap({ nodeType: 'team.review', configSchema: { type: 'object', properties: { mode: { type: 'string', enum: ['strict'] } }, required: ['mode'], additionalProperties: false }, execute: async (input) => { received = input; return {}; } });
  const nodes: PlannedWorkflowNode[] = [{ name: 'review', type: 'team.review', runner: 'work', config: { mode: 'strict' } }];
  const registry = new WorkflowNodeRegistry().register(executor);
  assert.equal(registry.resolve(nodes[0]!), executor);
  assert.throws(() => registry.register(executor), /Duplicate/);
  await assert.rejects(setup(nodes, []), /capability/i);
  await assert.rejects(setup([{ ...nodes[0]!, config: { mode: 'weak' } }], [executor]), /enum/i);
  const options = await setup(nodes, registry.list());
  await executeWorkflowPlan(options);
  assert.deepEqual(received, { config: { mode: 'strict' } });
  await assert.rejects(executeWorkflowPlan({ ...options, resume: true, capabilities: [{ ...executor, configSchema: object }] }), /metadata hash mismatch/);
  await assert.rejects(setup([{ name: 'review', type: 'typo' as never }], [executor]), /namespaced/);
  await assert.rejects(setup(nodes, [cap({ nodeType: 'other.review' })]), /cannot execute/);
});

test('agent is a base node and receives declared prompt and tools', async () => {
  let received: unknown;
  const executor = cap({ id: 'agent', nodeType: 'agent', execute: async (input) => { received = input; return {}; } });
  const options = await setup([{ name: 'agent', type: 'agent', prompt: { template: 'implement' }, tools: [] }], [executor]);
  await executeWorkflowPlan(options);
  assert.deepEqual(received, { prompt: { template: 'implement' }, tools: [] });
});

test('uncertain external effects cannot execute again until reconciled; recovered output is reused', async () => {
  let executions = 0, reconciliations = 0;
  const ids: string[] = [];
  let known = false;
  const executor = cap({ recovery: 'reconcile', execute: async (_input, context) => { executions++; ids.push(context.operationId); throw new Error('response lost after effect'); },
    reconcile: async (_input, context) => { reconciliations++; ids.push(context.operationId); return known ? { status: 'completed', output: { done: true } } : { status: 'unknown', reason: 'offline' }; } });
  const options = await setup([work], [executor]);
  await assert.rejects(executeWorkflowPlan(options), /response lost/);
  const saved = (await options.store.read('runs/extensions'))!.value as unknown as WorkflowRunRecord;
  assert.equal(saved.nodes.work!.status, 'uncertain');
  await assert.rejects(executeWorkflowPlan({ ...options, resume: true }), /uncertain/);
  assert.equal(executions, 1);
  known = true;
  const recovered = await executeWorkflowPlan({ ...options, resume: true });
  assert.equal(recovered.nodes.work!.status, 'completed');
  assert.equal(executions, 1);
  assert.equal(reconciliations, 2);
  assert.equal(new Set(ids).size, 1);
});

test('not-started reconciliation permits resend; invalid recovered output never completes', async () => {
  let executions = 0;
  let invalid = false;
  const executor = cap({ recovery: 'reconcile', output: { type: 'object', required: ['done'], properties: { done: { type: 'boolean' } } },
    execute: async () => { if (++executions === 1) throw new Error('not sent'); return { done: true }; },
    reconcile: async () => invalid ? { status: 'completed', output: { wrong: true } } : { status: 'not-started' } });
  const options = await setup([work], [executor]);
  await assert.rejects(executeWorkflowPlan(options));
  invalid = true;
  await assert.rejects(executeWorkflowPlan({ ...options, resume: true }), /done/);
  assert.equal(executions, 1);
  invalid = false;
  await executeWorkflowPlan({ ...options, resume: true });
  assert.equal(executions, 2);
});

test('bounded child loops persist each iteration and resume without replaying completed effects', async () => {
  const store = new MemoryWorkflowStore();
  const registry = new WorkflowRegistry(store);
  const seen: number[] = [];
  let fail = true;
  const executor = cap({ execute: async (input) => { const n = input.n as number; if (n === 1 && fail) throw new Error('iteration interruption'); seen.push(n); return { n: n + 1 }; } });
  await registry.register(stringify({ name: 'child', version: '1', description: 'increment', input: object, output: object, outputs: { n: { node: 'increment', path: ['n'] } }, nodes: [{ name: 'increment', type: 'code', function: 'work', inputs: { n: { input: 'n' } } }] }));
  const node: PlannedWorkflowNode = { name: 'loop', type: 'sub-workflow', subworkflow: { source: 'named', name: 'child', version: '1' }, inputs: { n: { value: 0 } }, repeat: { max_iterations: 3, until: { binding: { input: 'n' }, equals: 3 } } };
  const options = await setup([node], [executor], store);
  await assert.rejects(executeWorkflowPlan(options), /interruption/);
  fail = false;
  const result = await executeWorkflowPlan({ ...options, resume: true });
  assert.deepEqual(seen, [0, 1, 2]);
  assert.equal(result.nodes['loop/iteration-1/increment']!.attempt, 1);
  assert.deepEqual(result.nodes.loop!.output, { n: 3 });
  assert.equal(Object.keys(result.nodes).length, 4);
  const exhausted = await setup([{ ...node, repeat: { ...node.repeat!, max_iterations: 2 } }], [executor], store);
  await assert.rejects(executeWorkflowPlan({ ...exhausted, runId: 'exhausted' }), /repeat budget/);
  await assert.rejects(compileWorkflowPlan(stringify(base([node])), { registry, capabilities: [executor], policy: { allowedEffects: [], maxNodes: 3 } }), /maxNodes/);
  await assert.rejects(setup([{ ...node, repeat: { ...node.repeat!, max_iterations: 0 } }], [executor], store), /bounded/);
});


test('automatic retry reconciles a lost effect reply instead of repeating the effect', async () => {
  let effects = 0, reconciliations = 0;
  const executor = cap({ recovery: 'reconcile', execute: async () => { effects++; throw new Error('lost reply'); },
    reconcile: async () => { reconciliations++; return { status: 'completed', output: { recovered: true } }; } });
  const options = await setup([{ ...work, retry: { attempts: 1, backoff_ms: [0] } }], [executor]);
  // The setup policy intentionally defaults to the library retry allowance.
  const result = await executeWorkflowPlan(options);
  assert.equal(effects, 1);
  assert.equal(reconciliations, 1);
  assert.deepEqual(result.nodes.work!.output, { recovered: true });
});

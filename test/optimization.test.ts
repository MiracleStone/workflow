import assert from 'node:assert/strict';
import test from 'node:test';
import { parse, stringify } from 'yaml';

import { MemoryWorkflowStore } from '../src/memoryStore';
import { optimizeWorkflow } from '../src/optimization';
import { executeWorkflowPlan } from '../src/planRunner';
import { compileWorkflowPlan } from '../src/planning';
import type { WorkflowCapability } from '../src/planTypes';
import { WorkflowRegistry } from '../src/registry';

const contract = { type: 'object' as const, properties: { text: { type: 'string' as const } }, required: ['text'], additionalProperties: false };
const yaml = (version: string, operation = 'echo') => stringify({
  name: 'format', version, description: 'Format text', input: contract, output: contract,
  outputs: { text: { node: 'format' } },
  nodes: [{ name: 'format', type: 'code', function: operation, inputs: { text: { input: 'text' } } }],
});
const capabilities: WorkflowCapability[] = ['echo', 'uppercase'].map((id) => ({
  id, version: '1', description: id, input: contract, output: { type: 'string' },
  execute: async (input) => id === 'uppercase' ? String(input.text).toUpperCase() : input.text!,
}));

test('improvement evaluates actual candidate executions, promotes a winner and preserves pinned old runs', async () => {
  const store = new MemoryWorkflowStore();
  const registry = new WorkflowRegistry(store);
  await registry.register(yaml('1'), { activate: true });
  const oldPlan = await compileWorkflowPlan(yaml('1'), { registry, capabilities, policy: { allowedEffects: [] } });
  let counter = 0;
  const result = await optimizeWorkflow({ name: 'format', baselineVersion: '1', task: 'Uppercase text', input: { text: 'hello' },
    observations: { failedCase: 'mixed-case' }, registry, capabilities, policy: { allowedEffects: [] }, caseIds: ['mixed-case'], promote: true,
    planner: { plan: async (request) => {
      assert.ok(request.constraints.some((value) => value.includes('format@1')));
      return { yaml: yaml('2', 'uppercase'), rationale: 'Use the uppercase capability' };
    } },
    evaluate: async (workflow, caseId) => {
      const plan = await compileWorkflowPlan(await store.getArtifact(workflow.yamlRef), { registry, capabilities, policy: { allowedEffects: [] } });
      const run = await executeWorkflowPlan({ plan, capabilities, store, runId: `evaluation-${++counter}`, input: { text: 'Hello' } });
      const passed = run.output?.text === 'HELLO';
      return { caseId, passed, quality: passed ? 1 : 0, durationMs: 1, cost: 0, evidence: [`runs/${run.id}`] };
    },
  });
  assert.equal(result.promoted, true);
  assert.equal((await registry.resolve('format')).definition.version, '2');
  assert.equal((await registry.resolve('format', '2')).derivedFrom, 'format@1');
  const oldRun = await executeWorkflowPlan({ plan: oldPlan, capabilities, store, runId: 'old-pinned', input: { text: 'Hello' } });
  assert.deepEqual(oldRun.output, { text: 'Hello' });
});

test('regressions and contract changes cannot silently replace a reusable workflow', async () => {
  const registry = new WorkflowRegistry(new MemoryWorkflowStore());
  await registry.register(yaml('1'), { activate: true });
  const options = { name: 'format', baselineVersion: '1', task: 'Optimize format', input: { text: 'a' }, observations: {},
    registry, capabilities, policy: { allowedEffects: [] }, caseIds: ['regression'], promote: true,
    evaluate: async (_workflow: unknown, caseId: string) => ({ caseId, passed: false, quality: 0, durationMs: 1, cost: 0, evidence: ['fixture:regression'] }),
  };
  const result = await optimizeWorkflow({ ...options, planner: { plan: async () => ({ yaml: yaml('2'), rationale: 'Try again' }) } });
  assert.equal(result.promoted, false);
  assert.equal((await registry.resolve('format')).definition.version, '1');
  const changed = parse(yaml('3'));
  changed.input.required = [];
  await assert.rejects(optimizeWorkflow({ ...options, planner: { plan: async () => ({
    yaml: stringify(changed), rationale: 'Change contract',
  }) } }), /contract/);
});

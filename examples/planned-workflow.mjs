import { resolve } from 'node:path';
import { stringify } from 'yaml';
import { WorkflowRegistry, planWorkflow, executeWorkflowPlan } from '@happy-crafter/workflow';
import { FileWorkflowStore } from '@happy-crafter/workflow/node';

// A deterministic planner keeps this example runnable without model credentials.
// Real callers inject their model/agent adapter into the same plan() contract.
const directory = resolve(process.argv[2] ?? '.cache/workflow-example');
const store = new FileWorkflowStore(directory);
const registry = new WorkflowRegistry(store);
const schema = { type: 'object', properties: { text: { type: 'string' } }, required: ['text'], additionalProperties: false };
const capabilities = [{ id: 'uppercase', version: '1', description: 'Uppercase text', input: schema, output: { type: 'string' },
  execute: async ({ text }) => text.toUpperCase() }];
await registry.register(stringify({ name: 'format', version: '1', description: 'Format text', input: schema, output: schema,
  outputs: { text: { node: 'format' } }, nodes: [{ name: 'format', type: 'code', function: 'uppercase', inputs: { text: { input: 'text' } } }],
}), { activate: true });
const planner = { plan: async ({ workflows }) => {
  const reusable = workflows.find(({ definition }) => definition.name === 'format');
  if (!reusable) throw new Error('Expected a reusable formatting workflow');
  return { rationale: 'Reuse the registered formatter', yaml: stringify({ name: 'task', version: '1', description: 'Format task input', input: schema, output: schema,
    outputs: { text: { node: 'reuse', path: ['text'] } }, nodes: [{ name: 'reuse', type: 'sub-workflow',
      subworkflow: { source: 'named', name: reusable.definition.name, version: reusable.definition.version }, inputs: { text: { input: 'text' } } }],
  }) };
} };
const proposal = await planWorkflow({ task: 'format text', input: { text: 'hello' }, planner, registry, capabilities, policy: { allowedEffects: [] } });
const runId = 'example';
const run = await executeWorkflowPlan({ plan: proposal.plan, capabilities, store, runId, input: { text: 'hello' }, resume: Boolean(await store.read(`runs/${runId}`)) });
console.log(JSON.stringify({ directory, yaml: proposal.plan.workflows[proposal.plan.root].yamlRef,
  planHash: proposal.plan.hash, output: run.output, reused: run.events.filter(({ type }) => type === 'node_reused').length }, null, 2));

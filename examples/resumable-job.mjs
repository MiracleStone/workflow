import assert from 'node:assert/strict';
import { resolve } from 'node:path';
import { WorkflowRegistry, compileWorkflowPlan, executeWorkflowPlan } from '@happy-crafter/workflow';
import { FileWorkflowStore } from '@happy-crafter/workflow/node';

const store = new FileWorkflowStore(resolve(process.argv[2] ?? '.cache/recovery'));
const registry = new WorkflowRegistry(store);
const input = { text: 'hello' };
let calls = 0;
const schema = { type: 'object', properties: { text: { type: 'string' } }, required: ['text'], additionalProperties: false };
const capabilities = [{ id: 'uppercase', version: '1', description: 'Uppercase text', input: schema, output: schema,
  execute: async ({ text }) => { calls++; return { text: text.toUpperCase() }; } }];
const yaml = `
name: format
version: "1"
description: Format text
input:
  type: object
  properties: {text: {type: string}}
  required: [text]
  additionalProperties: false
output:
  type: object
  properties: {text: {type: string}}
  required: [text]
  additionalProperties: false
outputs:
  text: {node: format, path: [text]}
nodes:
  - name: format
    type: code
    function: uppercase
    inputs:
      text: {input: text}
`;
const runId = 'format-example';
const saved = await store.read(`runs/${runId}`);
const plan = saved ? saved.value.plan : await compileWorkflowPlan(yaml, { registry, capabilities, policy: { allowedEffects: [] } });
const run = await executeWorkflowPlan({ plan, capabilities, store, runId, input, resume: Boolean(saved) });
assert.deepEqual(run.output, { text: 'HELLO' });
assert.equal(calls, saved ? 0 : 1);
console.log(JSON.stringify({ output: run.output, capabilityCalls: calls, resumed: Boolean(saved) }));

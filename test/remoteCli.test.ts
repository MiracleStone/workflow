import assert from 'node:assert/strict';
import test from 'node:test';
import { stringify } from 'yaml';

import { parseWorkflowDefinition, serializeWorkflowDefinition } from '../src/definitions';
import { MemoryWorkflowStore } from '../src/memoryStore';
import { compileWorkflowPlan, planWorkflow, verifyWorkflowPlan } from '../src/planning';
import { executeWorkflowPlan } from '../src/planRunner';
import type { PlannedWorkflowNode, RemoteCliTemplateDefinition, WorkflowCapability, WorkflowPlan, WorkflowPlannerRequest } from '../src/planTypes';
import { WorkflowRegistry } from '../src/registry';
import { parseRemoteCliTemplate, RemoteCliTemplateRegistry, serializeRemoteCliTemplate } from '../src/remoteCliTemplates';
import { canonicalJson, cloneJson, contentHash, type JsonValue } from '../src/values';
import { loadWorkflow } from '../src/workflowLoader';

const commandSchema = { type: 'object' as const, properties: {
  command: { type: 'string' as const }, args: { type: 'array' as const, items: { type: 'string' as const } },
  extraArgs: { type: 'array' as const, items: { type: 'string' as const } }, stdin: { type: 'string' as const },
}, required: ['command'], additionalProperties: false };
function capability(execute: WorkflowCapability['execute'] = async (input) => input): WorkflowCapability {
  return { id: 'remote-cli', nodeType: 'remote-cli', version: '1', description: 'Run remote command', input: commandSchema,
    output: { type: 'object' }, effects: ['process.execute', 'filesystem.write'], resource: 'remote-test-host', execute };
}
function template(version = '1', command = 'example-cli'): RemoteCliTemplateDefinition {
  return { type: 'remote-cli', name: 'example', version, description: 'Example command', input: {
    type: 'object', properties: { prompt: { type: 'string' }, modelArgs: { type: 'array', items: { type: 'string' } } }, required: ['prompt'], additionalProperties: false,
  }, inputs: { command: { value: command }, args: { value: ['--print', '--json'] }, stdin: { input: 'prompt' }, extraArgs: { input: 'modelArgs', fallback: [] } } };
}
function node(extra: Partial<PlannedWorkflowNode> = {}): PlannedWorkflowNode {
  return { name: 'execute', type: 'remote-cli', template: { name: 'example', version: '1' }, inputs: { prompt: { value: 'quoted "prompt" $literal\n二' } }, ...extra };
}
function workflow(nodes = [node()]): string {
  return serializeWorkflowDefinition({ name: 'main', version: '1', description: 'Remote CLI test', input: { type: 'object' }, output: { type: 'object' }, outputs: { result: { node: nodes[0]!.name } }, nodes });
}
async function environment(cap = capability()) {
  const store = new MemoryWorkflowStore(), registry = new WorkflowRegistry(store), remoteCliTemplates = new RemoteCliTemplateRegistry(store);
  await remoteCliTemplates.register(serializeRemoteCliTemplate(template()));
  return { store, registry, remoteCliTemplates, capabilities: [cap], policy: { allowedEffects: ['process.execute', 'filesystem.write'] } };
}
function rehash(plan: WorkflowPlan, modify: (plan: WorkflowPlan) => void): WorkflowPlan {
  const result = cloneJson(plan as unknown as JsonValue) as unknown as WorkflowPlan;
  modify(result);
  const { hash: _hash, ...body } = result;
  result.hash = contentHash(canonicalJson(body as unknown as JsonValue));
  return result;
}

test('remote-cli is a distinct node type with pinned templates and no cross-type fields', () => {
  assert.equal(parseWorkflowDefinition(workflow()).nodes[0]!.type, 'remote-cli');
  for (const extra of [{ function: 'remote-cli' }, { prompt: { template: 'custom' } }, { tools: [] }, { produces: [] }, { subworkflow: { source: 'named', name: 'example' } }]) {
    assert.throws(() => parseWorkflowDefinition(workflow([node(extra)])), /remote-cli.*(?:cannot contain|another node type)/);
  }
  for (const reference of [null, {}, { name: 'example' }, { name: 'example', version: '' }, { name: 'example', version: '1', command: 'escape' }]) {
    assert.throws(() => parseWorkflowDefinition(workflow([node({ template: reference as PlannedWorkflowNode['template'] })])), /template|version|unsupported field/);
  }
  assert.throws(() => parseWorkflowDefinition(workflow([{ name: 'code', type: 'code', function: 'echo', template: { name: 'example', version: '1' } }])), /exclusive/);
  assert.throws(() => loadWorkflow(workflow([{ name: 'execute', type: 'remote-cli' }]), { codeOps: {} }), /remote-cli.*compileWorkflowPlan/);
});

test('CLI template parser restricts documents and mappings to this type', () => {
  const source = template();
  assert.deepEqual(parseRemoteCliTemplate(serializeRemoteCliTemplate(source)), source);
  for (const field of ['nodes', 'outputs', 'output', 'runner', 'target']) {
    assert.throws(() => parseRemoteCliTemplate(stringify({ ...source, [field]: {} })), /unsupported field/);
  }
  assert.throws(() => parseRemoteCliTemplate(stringify({ ...source, type: 'code' })), /type: remote-cli/);
  assert.throws(() => parseRemoteCliTemplate(stringify({ ...source, version: undefined })), /version/);
  assert.throws(() => parseRemoteCliTemplate(stringify({ ...source, inputs: { command: { node: 'other' } } })), /cannot reference workflow nodes/);
  assert.throws(() => parseRemoteCliTemplate(stringify({ ...source, inputs: { command: { value: 'x' }, cwd: { value: '/tmp' } } })), /unsupported field cwd/);
  assert.throws(() => parseRemoteCliTemplate(stringify({ ...source, inputs: { stdin: { input: 'prompt' } } })), /command mapping/);
});

test('templates and named workflows have separate namespaces with immutable versions', async () => {
  const env = await environment();
  await env.registry.register(serializeWorkflowDefinition({ name: 'example', version: '1', description: 'A DAG', input: { type: 'object' }, output: { type: 'object' }, outputs: {}, nodes: [
    { name: 'call', type: 'code', function: 'echo' },
  ] }));
  assert.equal((await env.registry.resolve('example', '1')).definition.nodes[0]!.type, 'code');
  assert.equal((await env.remoteCliTemplates.resolve('example', '1')).definition.type, 'remote-cli');
  assert.deepEqual(await env.remoteCliTemplates.register(serializeRemoteCliTemplate(template())), await env.remoteCliTemplates.resolve('example', '1'));
  await assert.rejects(env.remoteCliTemplates.register(serializeRemoteCliTemplate(template('1', 'changed-cli'))), /immutable/);
  await assert.rejects(env.remoteCliTemplates.resolve('example', undefined as unknown as string), /version/);
});

test('compiler locks full CLI template content and execution/resume ignores later registry changes', async () => {
  let count = 0;
  const env = await environment(capability(async (input, context) => { count++; context.emit({ stdout: 'progress' }); return input; }));
  const plan = await compileWorkflowPlan(workflow(), env);
  const locked = plan.workflows[plan.root]!.remoteCliTemplates!.execute!;
  assert.deepEqual(locked, await env.remoteCliTemplates.resolve('example', '1'));
  await env.remoteCliTemplates.register(serializeRemoteCliTemplate(template('2', 'new-cli')));
  const index = await env.store.read('remote-cli-templates/index');
  await env.store.compareAndSwap('remote-cli-templates/index', index!.revision, { entries: {} });
  const options = { store: env.store, plan, capabilities: env.capabilities, runId: 'locked', input: {} };
  const result = await executeWorkflowPlan(options);
  assert.equal(result.status, 'succeeded');
  assert.deepEqual(result.output!.result, { command: 'example-cli', args: ['--print', '--json'], stdin: 'quoted "prompt" $literal\n二', extraArgs: [] });
  assert.ok(result.events.some((event) => event.type === 'capability_event'));
  assert.equal((await executeWorkflowPlan({ ...options, resume: true })).status, 'succeeded');
  assert.equal(count, 1);
});

test('verification rejects altered, missing and unreferenced locked CLI templates', async () => {
  const env = await environment(), plan = await compileWorkflowPlan(workflow(), env);
  await assert.rejects(verifyWorkflowPlan(rehash(plan, (copy) => {
    copy.workflows[copy.root]!.remoteCliTemplates!.execute!.definition.inputs.command = { value: 'different' };
  }), env), /template definition hash mismatch/);
  await assert.rejects(verifyWorkflowPlan(rehash(plan, (copy) => { delete copy.workflows[copy.root]!.remoteCliTemplates; }), env), /invalid locked remote CLI template/);
  await assert.rejects(verifyWorkflowPlan(rehash(plan, (copy) => {
    copy.workflows[copy.root]!.remoteCliTemplates!.unused = copy.workflows[copy.root]!.remoteCliTemplates!.execute!;
  }), env), /unexpected locked remote CLI template/);
  await assert.rejects(executeWorkflowPlan({ store: env.store, plan: rehash(plan, (copy) => {
    copy.workflows[copy.root]!.remoteCliTemplates!.execute!.definition.inputs.command = { value: 'different' };
  }), capabilities: env.capabilities, runId: 'tampered', input: {} }), /template definition hash mismatch/);
  assert.equal(await env.store.read('runs/tampered'), null);
});

test('capability category, effect grants and template input mappings are checked before execution', async () => {
  const env = await environment();
  const direct = workflow([{ name: 'execute', type: 'remote-cli', inputs: { command: { value: 'node' }, args: { value: ['--version'] } } }]);
  await compileWorkflowPlan(direct, env);
  const ordinary = { ...env.capabilities[0]! }; delete ordinary.nodeType;
  await assert.rejects(compileWorkflowPlan(direct, { ...env, capabilities: [ordinary] }), /cannot execute node type remote-cli/);
  await assert.rejects(compileWorkflowPlan(workflow([{ name: 'execute', type: 'code', function: 'remote-cli' }]), env), /cannot execute node type code/);
  await assert.rejects(compileWorkflowPlan(workflow([{ name: 'execute', type: 'llm', runner: 'remote-cli', tools: [], prompt: { template: 'custom' } }]), env), /cannot execute node type llm/);
  await assert.rejects(compileWorkflowPlan(workflow(), { ...env, policy: { allowedEffects: ['filesystem.write'] } }), /unauthorized effect process.execute/);
  await assert.rejects(compileWorkflowPlan(workflow([node({ inputs: { prompt: { value: 42 } } })]), env), /expected string/);
  await assert.rejects(compileWorkflowPlan(workflow([node({ inputs: {} })]), env), /missing required input prompt/);
  await env.remoteCliTemplates.register(serializeRemoteCliTemplate({ ...template('3'), inputs: { command: { value: 42 } } }));
  await assert.rejects(compileWorkflowPlan(workflow([node({ template: { name: 'example', version: '3' } })]), env), /expected string/);
});

test('planner receives a dedicated template catalog and compiles the referenced version', async () => {
  const env = await environment();
  let received: WorkflowPlannerRequest | undefined;
  const planned = await planWorkflow({ ...env, task: 'Call example CLI', input: {}, planner: { plan: async (request) => {
    received = request;
    return { yaml: workflow(), rationale: 'Use a dedicated remote CLI template' };
  } } });
  assert.equal(received!.workflows.length, 0);
  assert.equal(received!.remoteCliTemplates![0]!.definition.name, 'example');
  assert.equal(received!.capabilities[0]!.nodeType, 'remote-cli');
  assert.equal(planned.plan.workflows[planned.plan.root]!.remoteCliTemplates!.execute!.definition.version, '1');
});

test('native remote CLI nodes honor named resources and cancellation waits for handler cleanup', async () => {
  const controller = new AbortController();
  let started!: () => void;
  const running = new Promise<void>((resolve) => { started = resolve; });
  let calls = 0, cleaned = false;
  const env = await environment(capability(async (_input, context) => {
    calls++; started();
    await new Promise<void>((resolve) => {
      context.signal!.addEventListener('abort', () => { setTimeout(() => { cleaned = true; resolve(); }, 15); }, { once: true });
    });
    return {};
  }));
  const plan = await compileWorkflowPlan(workflow([node({ name: 'first' }), node({ name: 'second' })]), env);
  const execution = executeWorkflowPlan({ ...env, plan, input: {}, runId: 'cancelled', signal: controller.signal, maxConcurrency: 2 });
  await running;
  controller.abort(new Error('cancel test'));
  await assert.rejects(execution, /cancel test|Aborted/);
  assert.equal(calls, 1);
  assert.equal(cleaned, true);
  assert.equal(((await env.store.read('runs/cancelled'))!.value as { status: string }).status, 'cancelled');
});

test('a custom runner is explicit and a template from another store is copied into the locked plan store', async () => {
  const env = await environment({ ...capability(), id: 'other-host' });
  const templates = new RemoteCliTemplateRegistry(new MemoryWorkflowStore());
  await templates.register(serializeRemoteCliTemplate(template()));
  const plan = await compileWorkflowPlan(workflow([node({ runner: 'other-host' })]), { ...env, remoteCliTemplates: templates });
  await verifyWorkflowPlan(plan, env);
  assert.deepEqual(Object.keys(plan.capabilities), ['other-host']);
  assert.equal((await executeWorkflowPlan({ ...env, plan, input: {}, runId: 'other-host' })).status, 'succeeded');
});

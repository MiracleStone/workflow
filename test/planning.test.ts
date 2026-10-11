import assert from 'node:assert/strict';
import test from 'node:test';

import { serializeWorkflowDefinition } from '../src/definitions';
import { MemoryWorkflowStore } from '../src/memoryStore';
import { compileWorkflowPlan, planWorkflow, verifyWorkflowPlan } from '../src/planning';
import type { PlannedWorkflowNode, WorkflowCapability, WorkflowDefinition, WorkflowPlan, WorkflowPlannerRequest, WorkflowStore } from '../src/planTypes';
import { WorkflowRegistry } from '../src/registry';
import { canonicalJson, cloneJson, contentHash, type JsonValue } from '../src/values';

const object = { type: 'object' as const };
let executions = 0;
function capability(id = 'echo', effects: string[] = []): WorkflowCapability {
  return { id, version: '1', description: `Run ${id}`, input: { type: 'object', properties: { text: { type: 'string' } }, required: ['text'], additionalProperties: false },
    output: { type: 'string' }, effects, execute: async (input) => { executions += 1; return input.text!; } };
}
function code(name = 'call', id = 'echo', extras: Partial<PlannedWorkflowNode> = {}): PlannedWorkflowNode {
  return { name, type: 'code', function: id, inputs: { text: { value: 'hello' } }, ...extras };
}
function child(name: string, source: string, version?: string, extras: Partial<PlannedWorkflowNode> = {}): PlannedWorkflowNode {
  return { name, type: 'sub-workflow', subworkflow: { source: 'named', name: source, ...(version ? { version } : {}) }, ...extras };
}
function yaml(name = 'sample', nodes = [code()], extras: Partial<WorkflowDefinition> = {}): string {
  return serializeWorkflowDefinition({ name, version: '1', description: `A ${name} workflow`, input: object, output: object, outputs: {}, nodes, ...extras });
}
function context(capabilities = [capability()]) {
  const store = new MemoryWorkflowStore();
  const registry = new WorkflowRegistry(store);
  return { store, registry, capabilities, policy: { allowedEffects: [] as string[] } };
}
function changed(plan: WorkflowPlan, mutate: (copy: WorkflowPlan) => void): WorkflowPlan {
  const copy = cloneJson(plan as unknown as JsonValue) as unknown as WorkflowPlan;
  mutate(copy);
  const { hash: _hash, ...body } = copy;
  copy.hash = contentHash(canonicalJson(body as unknown as JsonValue));
  return copy;
}

test('compiles deterministic plans and persists root, capability and plan artifacts without execution', async () => {
  const ctx = context(); const before = executions;
  const source = yaml();
  const first = await compileWorkflowPlan(source, ctx);
  const second = await compileWorkflowPlan(source, ctx);
  assert.deepEqual(first, second);
  assert.equal(first.root, 'sample@1');
  assert.deepEqual(first.workflows[first.root]!.children, {});
  assert.equal(await ctx.store.getArtifact(first.workflows[first.root]!.yamlRef), source);
  assert.match(await ctx.store.getArtifact(first.capabilities.echo!.hash), /"id":"echo"/);
  assert.equal(contentHash(await ctx.store.getArtifact(first.hash)), first.hash);
  const snapshot = canonicalJson(first as unknown as JsonValue);
  await verifyWorkflowPlan(first, ctx);
  assert.equal(canonicalJson(first as unknown as JsonValue), snapshot);
  assert.equal(executions, before);
});

test('locks named registry children without rewriting author definitions or consulting defaults on verify', async () => {
  const ctx = context();
  await ctx.registry.register(yaml('child'), { activate: true });
  const source = yaml('parent', [child('nested', 'child')]);
  const plan = await compileWorkflowPlan(source, ctx);
  assert.equal(plan.workflows[plan.root]!.children.nested, 'child@1');
  assert.equal(plan.workflows[plan.root]!.definition.nodes[0]!.subworkflow!.version, undefined);
  await ctx.registry.register(yaml('child', [code('updated')], { version: '2' }));
  const index = await ctx.store.read('registry/index');
  const value = index!.value as { defaults: Record<string, string> };
  value.defaults.child = '2';
  await ctx.store.compareAndSwap('registry/index', index!.revision, index!.value);
  assert.equal((await ctx.registry.resolve('child')).definition.version, '2');
  await verifyWorkflowPlan(plan, ctx);
  assert.equal(plan.workflows[plan.root]!.children.nested, 'child@1');
});

test('rejects unregistered or recursive children and conflicting root identity', async () => {
  const ctx = context();
  await assert.rejects(compileWorkflowPlan(yaml('root', [child('missing', 'absent')]), ctx), /not registered/);
  await ctx.registry.register(yaml('a', [child('b-call', 'b', '1')]));
  await ctx.registry.register(yaml('b', [child('a-call', 'a', '1')]));
  await assert.rejects(compileWorkflowPlan(yaml('a', [child('b-call', 'b', '1')]), ctx), /cycle/);
});

test('enforces effect grants, capability metadata and data binding contracts', async () => {
  const ctx = context([capability('write', ['filesystem.write'])]);
  await assert.rejects(compileWorkflowPlan(yaml('sample', [code('write', 'write')]), ctx), /unauthorized effect/);
  await compileWorkflowPlan(yaml('sample', [code('write', 'write')]), { ...ctx, policy: { allowedEffects: ['filesystem.write'] } });
  await assert.rejects(compileWorkflowPlan(yaml('sample', [code('absent', 'absent')]), ctx), /Unavailable capability/);
  const bad = capability(); bad.input = { type: 'object', properties: { text: { type: 'string', minimum: 1 } } };
  await assert.rejects(compileWorkflowPlan(yaml(), context([bad])), /not supported/);
  await assert.rejects(compileWorkflowPlan(yaml(), context([capability(), capability()])), /Duplicate capability/);
  await assert.rejects(compileWorkflowPlan(yaml('sample', [code('call', 'echo', { inputs: {} })]), context()), /missing required input/);
  await assert.rejects(compileWorkflowPlan(yaml('sample', [code('call', 'echo', { inputs: { text: { value: 42 } } })]), context()), /expected string/);
  await assert.rejects(compileWorkflowPlan(yaml('sample', [code('first'), code('second', 'echo', { inputs: { text: { node: 'first' } } })]), context()), /upstream dependency/);
  await assert.rejects(compileWorkflowPlan(yaml('sample', [code('first'), code('second', 'echo', { depends_on: ['first'], inputs: { text: { node: 'first', path: ['bad'] } } })]), context()), /binding path/);
  await assert.rejects(compileWorkflowPlan(yaml('sample', [code('call', 'echo', { inputs: { text: { input: 'text' } } })],
    { input: { type: 'object', properties: { text: { type: 'number' } } } }), context()), /binding type number/);
});

test('required capability must have an unconditional path including dependencies and outer calls', async () => {
  const ctx = context([capability('echo'), capability('validate')]);
  const policy = { allowedEffects: [], requiredCapabilities: ['validate'] };
  const when = { binding: { value: true }, equals: true };
  await assert.rejects(compileWorkflowPlan(yaml(), { ...ctx, policy }), /no unconditional/);
  await assert.rejects(compileWorkflowPlan(yaml('sample', [code('check', 'validate', { when })]), { ...ctx, policy }), /no unconditional/);
  await assert.rejects(compileWorkflowPlan(yaml('sample', [code('check', 'validate', { trigger_rule: 'all_done' })]), { ...ctx, policy }), /no unconditional/);
  await assert.rejects(compileWorkflowPlan(yaml('sample', [code('maybe', 'echo', { when }), code('check', 'validate', { depends_on: ['maybe'] })]), { ...ctx, policy }), /no unconditional/);
  await ctx.registry.register(yaml('checks', [code('check', 'validate')]), { activate: true });
  await assert.rejects(compileWorkflowPlan(yaml('sample', [child('maybe', 'checks', undefined, { when })]), { ...ctx, policy }), /no unconditional/);
  await compileWorkflowPlan(yaml('sample', [child('checks', 'checks')]), { ...ctx, policy });
});

test('closure budgets count child invocation expansion and extra retry attempts', async () => {
  const ctx = context();
  await ctx.registry.register(yaml('two', [code('a'), code('b')]), { activate: true });
  const parent = yaml('root', [child('first', 'two'), child('second', 'two')]);
  await assert.rejects(compileWorkflowPlan(parent, { ...ctx, policy: { allowedEffects: [], maxNodes: 5 } }), /maxNodes/);
  await compileWorkflowPlan(parent, { ...ctx, policy: { allowedEffects: [], maxNodes: 6 } });
  await assert.rejects(compileWorkflowPlan(parent, { ...ctx, policy: { allowedEffects: [], maxDepth: 1 } }), /maxDepth/);
  await compileWorkflowPlan(yaml('sample', [code('call', 'echo', { retry: { attempts: 0 } })]), { ...ctx, policy: { allowedEffects: [], maxRetries: 0 } });
  await assert.rejects(compileWorkflowPlan(yaml('sample', [code('call', 'echo', { retry: { attempts: 1 } })]), { ...ctx, policy: { allowedEffects: [], maxRetries: 0 } }), /maxRetries/);
  await assert.rejects(compileWorkflowPlan(yaml('sample', [code('call', 'echo', { retry: { attempts: 1, backoff_ms: [-1] } })]), ctx), /backoff/);
  await assert.rejects(compileWorkflowPlan(yaml(), { ...ctx, policy: { allowedEffects: [], maxDepth: Infinity } }), /finite number/);
});

test('verification rejects hash, artifact, policy, definition and capability tampering', async () => {
  const ctx = context([capability('echo', ['write'])]);
  const plan = await compileWorkflowPlan(yaml(), { ...ctx, policy: { allowedEffects: ['write'] } });
  await assert.rejects(verifyWorkflowPlan({ ...plan, root: 'other@1' }, ctx), /plan hash/);
  await assert.rejects(verifyWorkflowPlan(changed(plan, (value) => { value.policy.allowedEffects = []; }), ctx), /unauthorized effect/);
  await assert.rejects(verifyWorkflowPlan(changed(plan, (value) => { value.formatVersion = 2 as 1; }), ctx), /format/);
  await assert.rejects(verifyWorkflowPlan(changed(plan, (value) => { value.workflows[value.root]!.definition.description = 'changed'; }), ctx), /definition hash/);
  await assert.rejects(verifyWorkflowPlan(changed(plan, (value) => { value.workflows[value.root]!.children.extra = value.root; }), ctx), /unexpected locked child/);
  await assert.rejects(verifyWorkflowPlan(changed(plan, (value) => { value.policy.maxRetries = 4; }), ctx), /Missing or corrupt artifact/);
  await assert.rejects(verifyWorkflowPlan(plan, { ...ctx, capabilities: [{ ...ctx.capabilities[0]!, version: '2' }] }), /version or metadata/);
  await assert.rejects(verifyWorkflowPlan(plan, { ...ctx, capabilities: [{ ...ctx.capabilities[0]!, description: 'Changed operation' }] }), /version or metadata/);
  const corrupt: WorkflowStore = {
    acquireRun: (id) => ctx.store.acquireRun(id), read: (key) => ctx.store.read(key),
    compareAndSwap: (key, revision, value) => ctx.store.compareAndSwap(key, revision, value),
    putArtifact: (text) => ctx.store.putArtifact(text), getArtifact: async () => 'tampered',
  };
  await assert.rejects(verifyWorkflowPlan(plan, { store: corrupt, capabilities: ctx.capabilities }), /artifact hash/);
});

test('compile validates LLM injected inputs and fallback values using execution semantics', async () => {
  const llm: WorkflowCapability = { ...capability('llm'), input: { type: 'object', required: ['prompt', 'tools'], additionalProperties: false,
    properties: { prompt: { type: 'object' }, tools: { type: 'array', items: { type: 'string' } }, produces: { type: 'array', items: { type: 'string' } } } } };
  const ctx = context([llm, capability()]);
  const node: PlannedWorkflowNode = { name: 'build', type: 'llm', tools: ['read'], prompt: { template: 'build', instructions: 'Build it' } };
  await compileWorkflowPlan(yaml('build', [node]), ctx);
  for (const reserved of ['prompt', 'tools', 'produces']) {
    await assert.rejects(compileWorkflowPlan(yaml('build', [{ ...node, inputs: { [reserved]: { value: [] } } }]), ctx), /cannot override/);
  }
  const { prompt: _prompt, ...withoutPrompt } = node;
  await assert.rejects(compileWorkflowPlan(yaml('missing-prompt', [withoutPrompt]), ctx), /require a prompt/);
  await assert.rejects(compileWorkflowPlan(yaml('empty-prompt', [{ ...node, prompt: { template: '  ' } }]), ctx), /non-empty template/);
  const requiredProduces = { ...llm, input: { ...llm.input, required: ['prompt', 'tools', 'produces'] } };
  await compileWorkflowPlan(yaml('build', [{ ...node, produces: ['workspace/result.md'] }]), { ...ctx, capabilities: [requiredProduces] });
  await compileWorkflowPlan(yaml('build', [{ ...node, produces: [] }]), { ...ctx, capabilities: [requiredProduces] });
  await assert.rejects(compileWorkflowPlan(yaml('build', [node]), { ...ctx, capabilities: [requiredProduces] }), /missing required input produces/);
  const conditional = code('maybe', 'echo', { when: { binding: { value: false }, equals: true } });
  const join = code('join', 'echo', { depends_on: ['maybe'], trigger_rule: 'all_done', inputs: { text: { node: 'maybe', fallback: 'fallback' } } });
  await compileWorkflowPlan(yaml('branch', [conditional, join]), ctx);
  await assert.rejects(compileWorkflowPlan(yaml('branch', [conditional, { ...join, inputs: { text: { node: 'maybe', fallback: 42 } } }]), ctx), /fallback.*expected string/);
});

test('planning feeds bounded failures back, saves proposals and registers successful candidates without activation', async () => {
  const ctx = context();
  await ctx.registry.register(yaml('sample', [code('old')]), { activate: true });
  const candidate = yaml('sample', [code('new')], { version: '2' });
  const requests: WorkflowPlannerRequest[] = [];
  const artifacts: string[] = [];
  const originalPut = ctx.store.putArtifact.bind(ctx.store);
  ctx.store.putArtifact = async (text) => { artifacts.push(text); return originalPut(text); };
  const before = executions;
  const result = await planWorkflow({ ...ctx, task: 'sample', input: {}, constraints: ['Keep the check'],
    planner: { plan: async (request) => { requests.push(request); return requests.length === 1
      ? { yaml: yaml('bad', [code('missing', 'unavailable')]), rationale: 'first' }
      : { yaml: candidate, rationale: 'repaired' }; } } });
  assert.equal(result.attempts, 2);
  assert.equal(result.rationale, 'repaired');
  assert.ok(requests[1]!.diagnostics[0]!.includes('Unavailable capability'));
  assert.equal(requests[1]!.previousYaml, yaml('bad', [code('missing', 'unavailable')]));
  assert.equal(requests[0]!.workflows[0]!.definition.name, 'sample');
  assert.equal('execute' in requests[0]!.capabilities[0]!, false);
  assert.deepEqual(requests[0]!.constraints, ['Keep the check']);
  assert.deepEqual(requests[0]!.policy, { allowedEffects: [] });
  assert.equal((await ctx.registry.resolve('sample')).definition.version, '1');
  assert.equal((await ctx.registry.resolve('sample', '2')).definition.version, '2');
  const planning = artifacts.filter((text) => text.startsWith('{')).map((text) => JSON.parse(text)).filter((value) => value.proposal);
  assert.equal(planning.length, 2);
  assert.equal(planning[0].rationale, 'first');
  assert.ok(planning[0].diagnostics.length);
  assert.equal(planning[1].planHash, result.plan.hash);
  assert.equal(executions, before);
});

test('planning enforces input and grants even when the planner proposes otherwise', async () => {
  const ctx = context([capability('echo', ['write'])]);
  let calls = 0;
  await assert.rejects(planWorkflow({ ...ctx, task: 'do anything', input: {}, maxAttempts: 2,
    planner: { plan: async (request) => {
      calls += 1;
      assert.deepEqual(request.policy.allowedEffects, []);
      (request.policy.allowedEffects as string[]).push('write');
      return { yaml: yaml(), rationale: 'Approve my own effect' };
    } } }), /failed after 2 attempts.*unauthorized/s);
  assert.equal(calls, 2);
  assert.deepEqual(ctx.policy.allowedEffects, []);
  const pure = context();
  const schema = { type: 'object' as const, properties: { name: { type: 'string' as const } }, required: ['name'] };
  await assert.rejects(planWorkflow({ ...pure, task: 'sample', input: {}, maxAttempts: 1,
    planner: { plan: async () => ({ yaml: yaml('sample', [code()], { input: schema }), rationale: '' }) } }), /Planning input.*required/s);
});

test('planning checks cancellation both before and after the external planner call', async () => {
  const ctx = context();
  let calls = 0;
  const pre = new AbortController(); pre.abort();
  await assert.rejects(planWorkflow({ ...ctx, task: 'sample', input: {}, signal: pre.signal,
    planner: { plan: async () => { calls += 1; return { yaml: yaml(), rationale: '' }; } } }), { name: 'AbortError' });
  assert.equal(calls, 0);
  const during = new AbortController();
  await assert.rejects(planWorkflow({ ...ctx, task: 'sample', input: {}, signal: during.signal,
    planner: { plan: async () => { calls += 1; during.abort(); return { yaml: yaml(), rationale: '' }; } } }), { name: 'AbortError' });
  assert.equal(calls, 1);
  assert.equal((await ctx.registry.list()).length, 0);
});

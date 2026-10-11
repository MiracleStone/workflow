import assert from 'node:assert/strict';
import test from 'node:test';
import { stringify } from 'yaml';

import { MemoryWorkflowStore } from '../src/memoryStore';
import { WorkflowRegistry } from '../src/registry';
import type { WorkflowCapability, WorkflowEvaluation } from '../src/planTypes';
import { parseWorkflowDefinition, resolveBindings } from '../src/definitions';
import { compileWorkflowPlan } from '../src/planning';
import { executeWorkflowPlan } from '../src/planRunner';
import type { JsonValue } from '../src/values';

const yaml = (version = '1', operation = 'echo') => stringify({
  name: 'reusable', version, description: 'Validate repository changes', tags: ['repository', 'verify'],
  input: { type: 'object', properties: { task: { type: 'string' } }, required: ['task'], additionalProperties: false },
  output: { type: 'object' }, outputs: { result: { node: 'run' } },
  nodes: [{ name: 'run', type: 'code', function: operation, inputs: { task: { input: 'task' } } }],
});

test('registry persists reusable definitions, resolves defaults and rejects version mutation', async () => {
  const store = new MemoryWorkflowStore();
  const registry = new WorkflowRegistry(store);
  const first = await registry.register(yaml(), { activate: true });
  assert.equal(await store.getArtifact(first.yamlRef), yaml());
  assert.equal((await new WorkflowRegistry(store).resolve('reusable')).hash, first.hash);
  assert.equal((await registry.search('repository'))[0]?.hash, first.hash);
  await assert.rejects(registry.register(yaml('1', 'different')), /immutable/);
  await registry.register(yaml('2'), { derivedFrom: 'reusable@1' });
  assert.equal((await registry.resolve('reusable')).definition.version, '1');
  await assert.rejects(registry.register(yaml('2'), { activate: true }), /evaluated promotion/);
});

test('only independently evaluated improvements can replace the default and old versions remain', async () => {
  const registry = new WorkflowRegistry(new MemoryWorkflowStore());
  await registry.register(yaml(), { activate: true });
  await registry.register(yaml('2'), { derivedFrom: 'reusable@1' });
  const evaluated = await registry.evaluate({
    name: 'reusable', candidateVersion: '2', baselineVersion: '1', caseIds: ['success', 'failure'],
    evaluate: async (entry, caseId): Promise<WorkflowEvaluation> => ({
      caseId, passed: true, quality: 1, cost: entry.definition.version === '2' ? 1 : 2,
      durationMs: entry.definition.version === '2' ? 10 : 20, evidence: [`fixture:${caseId}`],
    }),
  });
  assert.equal(evaluated.passed, true);
  await registry.promote(evaluated.ref);
  assert.equal((await registry.resolve('reusable')).definition.version, '2');
  assert.equal((await registry.resolve('reusable', '1')).definition.version, '1');
  await assert.rejects(registry.promote(evaluated.ref), /default changed/);
});

test('a faster candidate failing acceptance cannot be promoted', async () => {
  const registry = new WorkflowRegistry(new MemoryWorkflowStore());
  await registry.register(yaml(), { activate: true });
  await registry.register(yaml('2'));
  const result = await registry.evaluate({
    name: 'reusable', candidateVersion: '2', baselineVersion: '1', caseIds: ['regression'],
    evaluate: async (entry, caseId) => ({ caseId, passed: entry.definition.version === '1', quality: 1,
      durationMs: 1, cost: 0, evidence: ['test:regression'] }),
  });
  assert.equal(result.passed, false);
  await assert.rejects(registry.promote(result.ref), /did not pass/);
  await assert.rejects(registry.evaluate({ name: 'reusable', candidateVersion: '2', baselineVersion: '1', caseIds: [],
    evaluate: async () => { throw new Error('must not execute'); } }), /case IDs/);
});

test('bindings require declared data dependencies and preserve literal objects', () => {
  const raw = parseWorkflowDefinition(yaml());
  raw.nodes.push({ name: 'later', type: 'code', function: 'echo', inputs: { task: { node: 'run' } } });
  assert.throws(() => parseWorkflowDefinition(stringify(raw)), /upstream dependency/);
  const input = { task: 'hello' };
  assert.deepEqual(resolveBindings({ task: { input: 'task' }, missing: { node: 'skipped', fallback: null }, literal: { value: { input: 'not-a-binding' } } }, input, {}),
    { task: 'hello', missing: null, literal: { input: 'not-a-binding' } });
  assert.throws(() => resolveBindings({ result: { node: 'missing' } }, {}, {}), /unavailable/);
});

test('promotion rejects a fabricated success flag with no matching evaluation evidence', async () => {
  const store = new MemoryWorkflowStore();
  const registry = new WorkflowRegistry(store);
  const baseline = await registry.register(yaml(), { activate: true });
  const candidate = await registry.register(yaml('2'));
  const ref = await store.putArtifact(JSON.stringify({ formatVersion: 1, registryKey: 'registry/index',
    name: 'reusable', baselineVersion: '1', candidateVersion: '2', baselineHash: baseline.hash,
    candidateHash: candidate.hash, passed: true, caseIds: [], evaluations: [], costRatio: 1, durationRatio: 1 }));
  await store.compareAndSwap(`evaluations/${ref.slice(7)}`, null, { ref, passed: true, registryKey: 'registry/index' });
  await assert.rejects(registry.promote(ref), /Invalid evaluation assessment/);
  assert.equal((await registry.resolve('reusable')).definition.version, '1');
});

test('memory documents isolate callers and reject stale revisions and duplicate run ownership', async () => {
  const store = new MemoryWorkflowStore();
  const value = { nested: { count: 1 } };
  await store.compareAndSwap('run', null, value);
  value.nested.count = 2;
  assert.deepEqual((await store.read('run'))?.value, { nested: { count: 1 } });
  await assert.rejects(store.compareAndSwap('run', null, {}), /changed/);
  const release = await store.acquireRun('same');
  await assert.rejects(store.acquireRun('same'), /already executing/);
  release();
  const nextRelease = await store.acquireRun('same');
  release();
  await assert.rejects(store.acquireRun('same'), /already executing/);
  nextRelease();
});

test('registration reconciles name/id aliases before applying explicit identity', async () => {
  const nodes = [{ name: 'run', type: 'code', function: 'echo' }];
  const registry = new WorkflowRegistry(new MemoryWorkflowStore());
  const aliasYaml = stringify({ id: 'alias', version: '1', nodes });
  assert.equal((await registry.register(aliasYaml)).definition.name, 'alias');
  await assert.rejects(registry.register(aliasYaml, { name: 'renamed' }), /identity does not match/);
  await assert.rejects(registry.register(aliasYaml, { version: '2' }), /identity does not match/);
  assert.throws(() => parseWorkflowDefinition(stringify({ name: 'one', id: 'two', nodes })), /name and id/);
  assert.equal(parseWorkflowDefinition(stringify({ name: 'same', id: 'same', nodes })).name, 'same');
  for (const invalid of [null, '', false]) {
    for (const field of ['name', 'id', 'version']) {
      assert.throws(() => parseWorkflowDefinition(stringify({ [field]: invalid, nodes }), { name: 'supplied', version: '1' }), /safe, non-empty identifier/);
    }
  }
  const supplied = await registry.register(stringify({ nodes }), { name: 'supplied', version: '3' });
  assert.equal(supplied.definition.name, 'supplied');
  assert.equal((await registry.resolve('supplied', '3')).hash, supplied.hash);
});

test('corrupt registry structure, references, provenance and defaults fail before index mutation', async () => {
  const sourceStore = new MemoryWorkflowStore();
  const source = new WorkflowRegistry(sourceStore);
  const first = await source.register(yaml(), { activate: true });
  const entry = { yamlRef: first.yamlRef, hash: first.hash };
  const validEntries = { 'reusable@1': entry };
  const withEntry = (value: JsonValue): JsonValue => ({ entries: { 'reusable@1': value }, defaults: {} });
  const corrupted: JsonValue[] = [
    null, [], true, { entries: true, defaults: 1 },
    { entries: {}, defaults: [] }, { entries: {} },
    { entries: {}, defaults: {}, extra: true },
    { entries: { 'missing-version': entry }, defaults: {} },
    { entries: { 'reusable@1@2': entry }, defaults: {} },
    withEntry(null), withEntry([]), withEntry(false),
    withEntry({ ...entry, extra: true }), withEntry({ hash: entry.hash }),
    withEntry({ ...entry, yamlRef: '../outside' }), withEntry({ ...entry, hash: 'invalid' }),
    withEntry({ ...entry, derivedFrom: 1 }), withEntry({ ...entry, derivedFrom: 'missing@1' }),
    withEntry({ ...entry, derivedFrom: 'reusable@1' }),
    { entries: validEntries, defaults: { reusable: 1 } },
    { entries: validEntries, defaults: { reusable: '2' } },
    { entries: validEntries, defaults: { 'bad name': '1' } },
  ];
  for (const value of corrupted) {
    const store = new MemoryWorkflowStore();
    await store.compareAndSwap('registry/index', null, value);
    const registry = new WorkflowRegistry(store);
    await assert.rejects(registry.list(), /Corrupt workflow registry/);
    await assert.rejects(registry.register(yaml('2')), /Corrupt workflow registry/);
    assert.deepEqual(await store.read('registry/index'), { revision: 0, value });
  }
  for (const derivedFrom of ['', 'constructor', 'reusable@1']) {
    await assert.rejects(source.register(yaml(), { derivedFrom }), /registry key|derive from itself/);
  }
  assert.equal((await source.resolve('reusable')).hash, first.hash);
});

test('registry rejects inherited adapter data and does not execute persisted getters', async (t) => {
  const store = new MemoryWorkflowStore();
  const registry = new WorkflowRegistry(store);
  const inherited = Object.assign(Object.create({ entries: {} }), { defaults: {} });
  const read = t.mock.method(store, 'read', async () => ({ revision: 0, value: inherited }));
  await assert.rejects(registry.list(), /plain JSON/);
  read.mock.restore();
  let accessed = false;
  const getter = Object.defineProperty({ defaults: {} }, 'entries', {
    enumerable: true, get: () => { accessed = true; return {}; },
  });
  t.mock.method(store, 'read', async () => ({ revision: 0, value: getter as JsonValue }));
  await assert.rejects(registry.list(), /enumerable data property/);
  assert.equal(accessed, false);
});

const reusableChild = (version: string) => stringify({ name: 'child', version,
  nodes: [{ name: 'run', type: 'code', function: 'echo', inputs: { value: { value: version } } }],
  outputs: { result: { node: 'run' } },
});
const reusableParent = (name: string, version: string, childName: string, childVersion?: string) => stringify({ name, version,
  nodes: [{ name: 'reuse', type: 'sub-workflow', subworkflow: { source: 'named', name: childName,
    ...(childVersion ? { version: childVersion } : {}) } }], outputs: { result: { node: 'reuse' } },
});
const passingEvaluation = async (_entry: unknown, caseId: string): Promise<WorkflowEvaluation> => ({
  caseId, passed: true, quality: 1, cost: 1, durationMs: 1, evidence: ['fixture:acceptance'],
});

test('evaluated parent keeps its pinned child when the child default changes, while ordinary plans may resolve defaults', async () => {
  const store = new MemoryWorkflowStore(), registry = new WorkflowRegistry(store);
  const capabilities: WorkflowCapability[] = [{ id: 'echo', version: '1', description: 'Return the value',
    input: { type: 'object' }, output: { type: 'string' }, execute: async (input) => input.value! }];
  const compile = (text: string) => compileWorkflowPlan(text, { registry, capabilities, policy: { allowedEffects: [] } });
  await registry.register(reusableChild('1'), { activate: true });
  await registry.register(reusableChild('2'));
  const movingParent = reusableParent('ordinary', '1', 'child');
  const ordinaryPlan = await compile(movingParent);
  assert.equal(ordinaryPlan.workflows[ordinaryPlan.root]!.children.reuse, 'child@1');
  await registry.register(reusableParent('parent', '1', 'child', '1'), { activate: true });
  await registry.register(reusableParent('parent', '2', 'child', '1'));
  const evaluatedChildren: string[] = [];
  const assessment = await registry.evaluate({ name: 'parent', baselineVersion: '1', candidateVersion: '2', caseIds: ['acceptance'],
    evaluate: async (entry, caseId) => {
      const plan = await compile(await store.getArtifact(entry.yamlRef));
      evaluatedChildren.push(plan.workflows[plan.root]!.children.reuse!);
      return { ...await passingEvaluation(entry, caseId), evidence: [plan.hash] };
    },
  });
  const childAssessment = await registry.evaluate({ name: 'child', baselineVersion: '1', candidateVersion: '2', caseIds: ['acceptance'], evaluate: passingEvaluation });
  await registry.promote(childAssessment.ref);
  await registry.promote(assessment.ref);
  const parent = await registry.resolve('parent');
  const promotedPlan = await compile(await store.getArtifact(parent.yamlRef));
  assert.deepEqual(evaluatedChildren, ['child@1', 'child@1']);
  assert.equal(parent.definition.version, '2');
  assert.equal(promotedPlan.workflows[promotedPlan.root]!.children.reuse, 'child@1');
  const run = await executeWorkflowPlan({ plan: promotedPlan, store, capabilities, runId: 'pinned-parent', input: {} });
  assert.deepEqual(run.output, { result: { result: '1' } });
  const nextOrdinary = await compile(movingParent);
  assert.equal(nextOrdinary.workflows[nextOrdinary.root]!.children.reuse, 'child@2');
});

test('evaluation rejects unpinned transitive dependencies on either side before calling the evaluator', async () => {
  for (const movingVersion of ['1', '2']) {
    const registry = new WorkflowRegistry(new MemoryWorkflowStore());
    await registry.register(reusableChild('1'), { activate: true });
    await registry.register(reusableParent('middle', '1', 'child'));
    await registry.register(reusableParent('parent', '1', movingVersion === '1' ? 'middle' : 'child', '1'), { activate: true });
    await registry.register(reusableParent('parent', '2', movingVersion === '2' ? 'middle' : 'child', '1'));
    let calls = 0;
    await assert.rejects(registry.evaluate({ name: 'parent', baselineVersion: '1', candidateVersion: '2', caseIds: ['acceptance'],
      evaluate: async (entry, caseId) => { calls++; return passingEvaluation(entry, caseId); },
    }), /version-pinned sub-workflows: middle@1\/reuse.*planner.*subworkflow.version/);
    assert.equal(calls, 0);
  }
});

test('promotion rechecks historical assessments and rejects unpinned dependencies without updating the default', async () => {
  const store = new MemoryWorkflowStore(), registry = new WorkflowRegistry(store);
  await registry.register(reusableChild('1'), { activate: true });
  const baseline = await registry.register(reusableParent('parent', '1', 'child', '1'), { activate: true });
  const candidate = await registry.register(reusableParent('parent', '2', 'child'));
  const evaluation = await passingEvaluation(candidate, 'acceptance');
  const ref = await store.putArtifact(JSON.stringify({ formatVersion: 1, registryKey: 'registry/index', name: 'parent',
    baselineVersion: '1', candidateVersion: '2', baselineHash: baseline.hash, candidateHash: candidate.hash,
    caseIds: ['acceptance'], evaluations: [{ baseline: evaluation, candidate: evaluation }], costRatio: 1, durationRatio: 1, passed: true }));
  await store.compareAndSwap(`evaluations/${ref.slice(7)}`, null, { ref, passed: true, registryKey: 'registry/index' });
  await assert.rejects(registry.promote(ref), /version-pinned sub-workflows/);
  assert.equal((await registry.resolve('parent')).definition.version, '1');
});

test('evaluation rejects missing, recursive and oversized pinned closures before invoking business evaluation', async () => {
  for (const scenario of ['missing', 'cycle', 'depth', 'nodes'] as const) {
    const registry = new WorkflowRegistry(new MemoryWorkflowStore());
    await registry.register(reusableChild('1'), { activate: true });
    await registry.register(reusableParent('parent', '1', 'child', '1'), { activate: true });
    if (scenario === 'cycle') await registry.register(reusableParent('dependency', '1', 'parent', '2'));
    if (scenario === 'depth') {
      for (let i = 1; i <= 16; i++) await registry.register(reusableParent(`deep${i}`, '1', i === 16 ? 'child' : `deep${i + 1}`, '1'));
    }
    if (scenario === 'nodes') {
      await registry.register(stringify({ name: 'wide', version: '1', nodes: Array.from({ length: 600 }, (_, index) => ({ name: `n${index}`, type: 'code', function: 'echo' })) }));
      await registry.register(stringify({ name: 'dependency', version: '1', nodes: ['first', 'second'].map(name => ({ name, type: 'sub-workflow', subworkflow: { source: 'named', name: 'wide', version: '1' } })) }));
    }
    await registry.register(reusableParent('parent', '2', scenario === 'depth' ? 'deep1' : 'dependency', '1'));
    let calls = 0;
    await assert.rejects(registry.evaluate({ name: 'parent', baselineVersion: '1', candidateVersion: '2', caseIds: ['acceptance'],
      evaluate: async (entry, caseId) => { calls++; return passingEvaluation(entry, caseId); },
    }), scenario === 'missing' ? /not registered/ : scenario === 'cycle' ? /dependency cycle/ : scenario === 'depth' ? /maximum depth/ : /maximum node count/);
    assert.equal(calls, 0);
  }
});

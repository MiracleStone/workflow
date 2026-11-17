import { mkdir } from 'node:fs/promises';
import path from 'node:path';
import { atomicJson, canonical, hash } from '../../src/runtime/util.js';
import { authorizeRuntimeResume } from '../../src/runtime/reconciliation.js';
import test from 'node:test';
import assert from 'node:assert/strict';
import { WorkflowRuntime } from '../../src/runtime/api.js';
import { Host } from '../../src/runtime/host.js';
import { Ledger, type Attempt } from '../../src/runtime/ledger.js';
import type { LockedRun, Task } from '../../src/runtime/contracts.js';
import { config } from './config.js';
import { fixture } from './fixture.js';

async function setup(grant = true, retries = 0) {
  const ledger = new Ledger(await fixture('namespaced-runtime-api'));
  const tasks = ['source', 'target'].map(id => ({ id, peers: [id === 'source' ? 'target' : 'source'],
    ...(id === 'source' && grant ? { steerTargets: ['target'] } : {}), dependsOn: [], inputArtifacts: [], promptFile: 'p', cwd: '.',
    group: 'main', profile: 'test', role: 'worker', template: 'small', retries,
    demand: { memoryBytes: 100, cpuUnits: 1, diskBytes: 100, exclusive: [] }, evidence: [] } as Task));
  const run = { id: 'run', project: { id: 'project', root: 'F:/unused', revision: 'test', inputs: [] }, contract: { id: 'contract', tasks },
    configHash: 'config', sourceHash: 'source', inputHashes: {}, adapterHash: 'adapter', executableHash: 'exe', createdAt: Date.now() } as LockedRun;
  ledger.submit('submission', run);
  const attempts = tasks.map(task => {
    const attempt = ledger.prepare({ runId: run.id, nodePath: task.id, taskId: task.id, number: 1, operationId: 'operation-' + task.id, group: 'main', demand: task.demand });
    attempt.phase = 'owned'; attempt.occupancy = true; attempt.turn = true;
    attempt.session = { provider: 'codex', hostId: 'host', sourceId: 'source', providerInstanceId: 'provider', threadId: 'thread-' + task.id, turnId: 'turn-' + task.id };
    ledger.put(attempt); return attempt;
  });
  const sent: string[] = [];
  const rpc = { steer: async (_thread: string, _turn: string, text: string) => { sent.push(text); }, validateAnswer: () => {} };
  const host = Object.assign(Object.create(Host.prototype) as Host, { config, ledger, remote: {}, active: new Map([[attempts[1]!.id, { rpc }]]) });
  return { ledger, host, runtime: new WorkflowRuntime(host), source: attempts[0]!, target: attempts[1]!, sent, rpc };
}

test('cross-node steer is separately granted, exact-attempt scoped and deduplicated', async () => {
  const s = await setup();
  try {
    const request = { requestId: 'steer-one', sourceAttemptId: s.source.id, targetAttemptId: s.target.id, expectedTurnId: 'turn-target', text: 'bounded input' };
    assert.equal((await s.runtime.sessions.steerFromNode(request) as { status: string }).status, 'accepted');
    assert.equal((await s.runtime.sessions.steerFromNode(request) as { status: string }).status, 'accepted');
    assert.deepEqual(s.sent, ['bounded input']);
    assert.equal((await s.runtime.sessions.nodeReceipt(s.source.id, s.target.id, request.requestId) as { status: string }).status, 'accepted');
    await assert.rejects(s.runtime.sessions.steerFromNode({ ...request, text: 'changed' }), /request_content_mismatch/);
    const ended = s.ledger.attempt(s.source.id); ended.phase = 'completed'; s.ledger.put(ended);
    assert.throws(() => s.runtime.sessions.steerFromNode({ ...request, requestId: 'after-end' }), /native_control_source_ended/);
  } finally { s.ledger.close(); }
});

test('advisory peer permission does not authorize cross-node native control', async () => {
  const s = await setup(false);
  try {
    assert.throws(() => s.runtime.sessions.steerFromNode({ requestId: 'denied', sourceAttemptId: s.source.id, targetAttemptId: s.target.id, expectedTurnId: 'turn-target', text: 'input' }), /native_control_scope_rejected/);
    assert.equal(s.sent.length, 0);
  } finally { s.ledger.close(); }
});

test('lost steer replies remain unknown through retry and independent receipt reads', async () => {
  const s = await setup();
  try {
    s.rpc.steer = async () => { s.sent.push('attempted'); throw new Error('transport failed'); };
    const request = { requestId: 'lost-one', sourceAttemptId: s.source.id, targetAttemptId: s.target.id, expectedTurnId: 'turn-target', text: 'input' };
    assert.equal((await s.runtime.sessions.steerFromNode(request) as { status: string }).status, 'unknown');
    assert.equal((await s.runtime.sessions.steerFromNode(request) as { status: string }).status, 'unknown');
    assert.equal((await s.runtime.sessions.nodeReceipt(s.source.id, s.target.id, request.requestId) as { status: string }).status, 'unknown');
    assert.equal(s.sent.length, 1);
  } finally { s.ledger.close(); }
});

test('runtime capability recovery reports owned unknown state instead of invoking again', async () => {
  const s = await setup();
  try {
    const capability = s.runtime.capabilities().find(capability => capability.nodeType === 'agent')!;
    const context = { runId: 'run', nodePath: 'source', operationId: s.source.operationId, attempt: 1, emit() {} };
    assert.deepEqual(await capability.reconcile!({ taskId: 'source' }, context), { status: 'unknown', reason: 'owned_attempt_requires_reconciliation' });
    assert.deepEqual(await capability.reconcile!({ taskId: 'source' }, { ...context, operationId: 'never-started' }), { status: 'not-started' });
    assert.equal(s.sent.length, 0);
  } finally { s.ledger.close(); }
});

test('only confirmed failed attempts inside the locked retry budget permit the next attempt', async () => {
  const s = await setup(true, 1);
  try {
    const source = s.ledger.attempt(s.source.id);
    source.phase = 'failed'; source.occupancy = false; source.turn = false;
    source.result = { code: 'fixture_failure', evidence: [] };
    source.proof = { token: source.token, jobName: 'Local\\AgentsTeam-' + source.token, kind: 'empty-job', exitCode: 1, at: new Date().toISOString() };
    s.ledger.put(source);
    const capability = s.runtime.capabilities().find(capability => capability.nodeType === 'agent')!;
    const context = { runId: 'run', nodePath: 'source', operationId: source.operationId, attempt: 2, emit() {} };
    assert.deepEqual(await capability.reconcile!({}, context), { status: 'not-started' });
    assert.equal((await capability.reconcile!({}, { ...context, attempt: 3 })).status, 'unknown');
    source.occupancy = true; s.ledger.put(source);
    assert.equal((await capability.reconcile!({}, context)).status, 'unknown');
    source.occupancy = false; source.cancel = true; s.ledger.put(source);
    assert.equal((await capability.reconcile!({}, context)).status, 'unknown');
  } finally { s.ledger.close(); }
});

test('explicit resume grants only the next settled attempt even when automatic retry budget is zero', async () => {
  const s = await setup(true, 0);
  try {
    const source = s.ledger.attempt(s.source.id), target = s.ledger.attempt(s.target.id);
    source.phase = 'failed'; source.occupancy = false; source.turn = false; source.result = { code: 'daemon_interrupted', evidence: [] };
    source.proof = { token: source.token, jobName: 'Local\\AgentsTeam-' + source.token, kind: 'empty-job', exitCode: 125, at: new Date().toISOString() };
    target.phase = 'completed'; target.occupancy = false; target.turn = false;
    s.ledger.put(source); s.ledger.put(target);
    const capability = s.runtime.capabilities().find(capability => capability.nodeType === 'agent')!;
    const context = { runId: 'run', nodePath: 'source', operationId: source.operationId, attempt: 2, emit() {} };
    assert.equal((await capability.reconcile!({}, context)).status, 'unknown');
    authorizeRuntimeResume(s.ledger, 'run');
    assert.deepEqual(await capability.reconcile!({}, context), { status: 'not-started' });
    assert.equal((await capability.reconcile!({}, { ...context, attempt: 3 })).status, 'unknown');
    source.occupancy = true; s.ledger.put(source);
    assert.throws(() => authorizeRuntimeResume(s.ledger, 'run'), /recovery_uncertain/);
    assert.equal((await capability.reconcile!({}, context)).status, 'unknown');
  } finally { s.ledger.close(); }
});

test('explicit resume distinguishes confirmed lease cancellation from caller cancellation', async () => {
  const s = await setup(true, 0);
  try {
    const source = s.ledger.attempt(s.source.id), target = s.ledger.attempt(s.target.id);
    source.phase = 'cancelled'; source.occupancy = false; source.turn = false;
    source.result = { code: 'cancelled', evidence: [] };
    source.remote = { workerId: 'worker', hostId: 'host', adapterHash: 'adapter', requestHash: 'request', requestFile: 'request.json', exitConfirmed: true, delivered: true,
      proof: { token: 'worker-token', jobName: 'Local\\AgentsTeam-worker-token', kind: 'empty-job', exitCode: 125, at: new Date().toISOString() } };
    target.phase = 'completed'; target.occupancy = false; target.turn = false;
    s.ledger.put(source); s.ledger.put(target);
    const capability = s.runtime.capabilities().find(capability => capability.nodeType === 'agent')!;
    const context = { runId: 'run', nodePath: 'source', operationId: source.operationId, attempt: 2, emit() {} };
    assert.equal((await capability.reconcile!({}, context)).status, 'unknown');
    authorizeRuntimeResume(s.ledger, 'run');
    assert.deepEqual(await capability.reconcile!({}, context), { status: 'not-started' });
    source.cancel = true; s.ledger.put(source);
    assert.equal((await capability.reconcile!({}, context)).status, 'unknown');
  } finally { s.ledger.close(); }
});

test('background checkpoint continuation does not grant a failed operation another attempt', async () => {
  const s = await setup(true, 0);
  try {
    const source = s.ledger.attempt(s.source.id), target = s.ledger.attempt(s.target.id);
    source.phase = 'failed'; source.occupancy = false; source.turn = false; source.result = { code: 'daemon_interrupted', evidence: [] };
    source.proof = { token: source.token, jobName: 'Local\\AgentsTeam-' + source.token, kind: 'empty-job', exitCode: 125, at: new Date().toISOString() };
    target.phase = 'completed'; target.occupancy = false; target.turn = false;
    s.ledger.put(source); s.ledger.put(target);
    const hostConfig = { ...config, stateRoot: s.ledger.root };
    const locked = s.ledger.run('run'); locked.configHash = hash(canonical(hostConfig));
    s.ledger.db.prepare('UPDATE runs SET data=? WHERE id=?').run(canonical(locked), locked.id);
    await mkdir(path.join(s.ledger.root, 'plans'));
    await atomicJson(path.join(s.ledger.root, 'plans', 'run.json'), {});
    let starts = 0;
    Object.assign(s.host, { config: hostConfig, adapterHash: 'adapter', runs: new Map(), start() { starts++; } });
    await s.host.resume('run', { authorizeRetry: false });
    assert.equal(starts, 1);
    const key = 'runtime-explicit-resume:run:' + source.operationId;
    assert.equal(s.ledger.getMeta(key), null);
    await s.host.resume('run');
    assert.equal(starts, 2);
    assert.deepEqual(s.ledger.getMeta(key), { attemptId: source.id, number: source.number });
    s.host.runs.set('run', new AbortController());
    s.ledger.cancelRun('run', 'owner-stop');
    await assert.rejects(s.host.resume('run'), /cancelled/);
  } finally { s.ledger.close(); }
});

import type { CapabilityExecutionContext, WorkflowCapability } from '@nomi-ai/workflow';
import { reconcileRuntimeOperation } from './reconciliation.js';
import { Host } from './host.js';
import type { TeamConfig } from './contracts.js';
import { assert } from './util.js';

export interface NodeSteerRequest {
  requestId: string;
  sourceAttemptId: string;
  targetAttemptId: string;
  expectedTurnId: string;
  text: string;
}

/** Runtime services share one authoritative Host ledger and process owner. */
export class WorkflowRuntime {
  constructor(readonly host: Host) {}
  readonly execution = {
    agent: (taskId: string, context: CapabilityExecutionContext) => this.execute('agent', taskId, context),
    code: (taskId: string, context: CapabilityExecutionContext) => this.execute('code', taskId, context),
    submit: (requestId: string, project: string, contract: string) => this.host.submit(requestId, project, contract),
    receipt: (requestId: string) => this.host.runReceipt(requestId),
    cancelRun: (runId: string, requestId: string) => this.host.cancelRun(runId, requestId),
    cancelAttempt: (attemptId: string) => this.host.cancel(attemptId),
    recover: () => this.host.recover(),
  };
  readonly sessions = {
    read: (attemptId: string, cursor: string | null, limit = 20, signal?: AbortSignal) => this.host.history(attemptId, cursor, limit, signal),
    interactions: (attemptId: string, signal?: AbortSignal) => this.host.interact(attemptId, 'interactions', '', {}, 'runtime-owner', signal),
    steer: (attemptId: string, requestId: string, expectedTurnId: string, text: string, signal?: AbortSignal) => this.host.interact(attemptId, 'input', requestId, { expectedTurnId, text }, 'runtime-owner', signal),
    answer: (attemptId: string, requestId: string, interactionId: string, answers: unknown, signal?: AbortSignal) => this.host.interact(attemptId, 'answer', requestId, { interactionId, answers }, 'runtime-owner', signal),
    receipt: (attemptId: string, requestId: string, signal?: AbortSignal) => this.host.interact(attemptId, 'receipt', '', { targetRequestId: requestId }, 'runtime-owner', signal),
    steerFromNode: (request: NodeSteerRequest, signal?: AbortSignal) => this.steerFromNode(request, signal),
    nodeReceipt: (sourceAttemptId: string, targetAttemptId: string, requestId: string, signal?: AbortSignal) => {
      this.assertNodeScope(sourceAttemptId, targetAttemptId, false);
      return this.host.interact(targetAttemptId, 'receipt', '', { targetRequestId: requestId }, 'node:' + sourceAttemptId, signal);
    },
  };
  readonly machines = {
    list: () => this.host.dispatch('workers', {}),
    drain: (worker: string) => this.host.dispatch('drain-worker', { worker }),
    undrain: (worker: string) => this.host.dispatch('undrain-worker', { worker }),
    reconcile: () => this.host.dispatch('reconcile', {}),
  };
  readonly messages = {
    status: (attemptId: string, input: unknown = {}) => this.host.peer.status(attemptId, input),
    send: (attemptId: string, input: unknown) => this.host.peer.send(attemptId, input),
    inbox: (attemptId: string, input: unknown = {}) => this.host.peer.inbox(attemptId, input),
  };
  private execute(kind: 'agent' | 'code', taskId: string, context: CapabilityExecutionContext) {
    const task = this.host.ledger.run(context.runId).contract.tasks.find(task => task.id === taskId);
    assert(task && (kind === 'code' ? !!task.execution : !task.execution), 'runtime_execution_kind_mismatch');
    return this.host.executeTask(taskId, context);
  }
  private assertNodeScope(sourceId: string, targetId: string, live: boolean) {
    const source = this.host.ledger.attempt(sourceId), target = this.host.ledger.attempt(targetId);
    assert(source.id !== target.id && source.runId === target.runId, 'native_control_scope_rejected');
    const run = this.host.ledger.run(source.runId);
    const task = run.contract.tasks.find(task => task.id === source.taskId);
    assert(task?.steerTargets?.includes(target.taskId), 'native_control_scope_rejected');
    assert(!this.host.ledger.runCancellation(run.id), 'cancelled');
    if (live) assert(source.phase === 'owned' && source.occupancy && !source.cancel, 'native_control_source_ended');
  }
  private steerFromNode(request: NodeSteerRequest, signal?: AbortSignal) {
    assert(!signal?.aborted, 'control_read_aborted');
    this.assertNodeScope(request.sourceAttemptId, request.targetAttemptId, true);
    return this.host.interact(request.targetAttemptId, 'input', request.requestId,
      { expectedTurnId: request.expectedTurnId, text: request.text }, 'node:' + request.sourceAttemptId, signal);
  }
  capabilities(): WorkflowCapability[] {
    return (['agent', 'code'] as const).map(kind => ({
      id: 'workflow.runtime.' + kind, version: '1', nodeType: kind,
      description: 'Execute a locked ' + kind + ' task with owned processes and durable recovery',
      input: { type: 'object', properties: { taskId: { type: 'string' }, ...(kind === 'agent' ? { prompt: { type: 'object' as const, properties: { template: { type: 'string' as const } }, required: ['template'], additionalProperties: false }, tools: { type: 'array' as const, items: { type: 'string' as const } } } : {}) }, required: ['taskId'], additionalProperties: false },
      output: { type: 'object', properties: { attemptId: { type: 'string' }, evidence: { type: 'array', items: { type: 'string' } } }, required: ['attemptId', 'evidence'], additionalProperties: false },
      effects: ['local-execution', 'paired-execution'], recovery: 'reconcile',
      execute: (input, context) => { assert(typeof input.taskId === 'string', 'task_missing'); return this.execution[kind](input.taskId, context); },
      reconcile: (_input, context) => reconcileRuntimeOperation(this.host.ledger, context),
    }));
  }
}
export function createWorkflowRuntime(config: TeamConfig, adapterHash: string): WorkflowRuntime {
  return new WorkflowRuntime(new Host(config, adapterHash));
}

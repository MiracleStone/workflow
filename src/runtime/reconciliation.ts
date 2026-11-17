import type { CapabilityExecutionContext, CapabilityReconciliation } from '@nomi-ai/workflow';
import type { Ledger, Attempt } from './ledger.js';
import { assert } from './util.js';

interface ResumeAuthorization { attemptId: string; number: number }
const settledOwnership = (attempt: Attempt) => !attempt.occupancy && !attempt.turn && !attempt.cancel && !attempt.delivery
  && !attempt.remote?.executionCompleted && !!(attempt.proof || attempt.remote?.exitConfirmed && attempt.remote.proof);
const settledFailure = (attempt: Attempt) => attempt.phase === 'failed' && settledOwnership(attempt);
// Lease/controller loss can cancel native execution without a caller cancellation intent.
const explicitlyResumable = (attempt: Attempt) => ['failed', 'cancelled'].includes(attempt.phase) && settledOwnership(attempt);

/** Explicit resume authorizes one next attempt; it does not enlarge automatic retry budgets. */
export function authorizeRuntimeResume(ledger: Ledger, runId: string): void {
  assert(!ledger.runCancellation(runId), 'cancelled');
  const attempts = ledger.attempts(runId);
  assert(!attempts.some(attempt => attempt.occupancy) && !ledger.readers().some(reader => reader.occupancy && attempts.some(attempt => attempt.id === reader.sourceAttemptId)), 'recovery_uncertain');
  const latest = new Map<string, Attempt>();
  for (const attempt of attempts) {
    const previous = latest.get(attempt.operationId);
    if (!previous || previous.number < attempt.number) latest.set(attempt.operationId, attempt);
  }
  for (const attempt of latest.values()) if (explicitlyResumable(attempt)) {
    const authorization: ResumeAuthorization = { attemptId: attempt.id, number: attempt.number };
    ledger.setMeta('runtime-explicit-resume:' + runId + ':' + attempt.operationId, authorization);
  }
}


/** A bounded, explicitly authorized retry follows settled ownership, never an unknown send. */
export async function reconcileRuntimeOperation(ledger: Ledger, context: CapabilityExecutionContext): Promise<CapabilityReconciliation> {
  const attempts = ledger.attempts(context.runId).filter(attempt => attempt.operationId === context.operationId);
  if (!attempts.length) return { status: 'not-started' };
  const completed = attempts.find(attempt => attempt.phase === 'completed' && (attempt.proof || attempt.remote?.exitConfirmed) && attempt.result?.code === 'success');
  if (completed) return { status: 'completed', output: { attemptId: completed.id, evidence: completed.result!.evidence } };
  const run = ledger.run(context.runId), task = run.contract.tasks.find(task => task.id === attempts[0]!.taskId);
  const authorization = ledger.getMeta('runtime-explicit-resume:' + run.id + ':' + context.operationId) as ResumeAuthorization | null;
  const explicitResume = authorization && attempts.some(attempt => attempt.id === authorization.attemptId && attempt.number === authorization.number)
    && context.attempt === authorization.number + 1 && attempts.every(attempt => attempt.number <= authorization.number && explicitlyResumable(attempt));
  const allowedRetry = task && !ledger.runCancellation(run.id) && context.attempt <= task.retries + 1
    && attempts.length <= task.retries && attempts.every(attempt => attempt.number < context.attempt && settledFailure(attempt));
  // Here not-started means the next authorized attempt has not started; prior failures remain recorded.
  if (allowedRetry || explicitResume && !ledger.runCancellation(run.id)) return { status: 'not-started' };
  return { status: 'unknown', reason: 'owned_attempt_requires_reconciliation' };
}

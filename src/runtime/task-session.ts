import type { LockedRun, NativePlanHandoff, NativeTaskSessionRetry, Task } from "./contracts.js";
import type { CodexTokenCounters, CodexTokenUsage } from "./codex-token-usage.js";
import type { Attempt, Ledger } from "./ledger.js";
import { assert, canonical, hash } from "./util.js";

type Device = Pick<NonNullable<Attempt["session"]>, "hostId" | "providerInstanceId" | "sourceId">;
interface Owner {
  role: NonNullable<Task["taskSession"]>["role"];
  projectId: string;
  workspace: string;
  device: Device;
  threadId: string;
  handoff?: { workspace: string; attemptId: string };
  last?: { operationId: string; attemptId: string; turnId?: string };
}
type Dispatch = { key: string; owner: Owner; runId: string; workspaceBytes: number; at: string };
function object(value: unknown): value is Record<string, unknown> {
  return !!value && typeof value === "object" && !Array.isArray(value);
}

export function verifyInterruptedTaskSession(ledger: Ledger, binding: NonNullable<Task["taskSession"]>, retry: NativeTaskSessionRetry, device: Device) {
  const failure = "task_session_interruption_unproven";
  const receipt = ledger.runReceipt(retry.operationId);
  assert(receipt.state === "recorded" && !receipt.cancellation, failure);
  const run = ledger.run(receipt.runId);
  const attempts = ledger.attempts(run.id);
  const attempt = attempts.length === 1 ? attempts[0] : undefined;
  const task = run.contract.tasks.length === 1 ? run.contract.tasks[0] : undefined;
  const session = attempt?.session;
  const owner = ledger.getMeta(`task-session-owner:${binding.key}`) as Owner | null;
  const dispatch = attempt && ledger.getMeta(`task-session-operation:${attempt.operationId}`) as Dispatch | null;
  assert(run.taskWorkspaceId && task?.taskSession?.key === binding.key && task.taskSession.role === binding.role &&
    attempt?.id === retry.attemptId && attempt.operationId === retry.nativeOperationId &&
    attempt.workspace === run.project.root && attempt.taskId === task.id &&
    !attempt.cancel && !attempt.occupancy && !attempt.turn && !attempt.remote && !attempt.delivery &&
    (attempt.phase === "cancelled" && attempt.result?.code === "cancelled" ||
      attempt.phase === "failed" && attempt.result?.code === "daemon_interrupted") && attempt.result.evidence.length === 0 &&
    attempt.born?.token === attempt.token && attempt.proof?.token === attempt.token &&
    session?.provider === "codex" && !session.ephemeral && session.threadId === retry.threadId && session.turnId === retry.turnId &&
    session.hostId === device.hostId && session.providerInstanceId === device.providerInstanceId && session.sourceId === device.sourceId &&
    owner?.threadId === retry.threadId && owner.workspace === attempt.workspace && owner.projectId === run.project.id &&
    owner.role === binding.role && canonical(owner.device) === canonical(device) && owner.last?.attemptId === attempt.id &&
    owner.last.operationId === attempt.operationId && owner.last.turnId === retry.turnId && dispatch?.key === binding.key &&
    dispatch.runId === run.id && dispatch.owner.last?.attemptId === attempt.id && dispatch.owner.last.operationId === attempt.operationId &&
    !ledger.getMeta(`task-session-completion:${attempt.id}`) && !ledger.getMeta(`task-session-retry:${retry.recoveryId}`), failure);
  return { run, attempt, owner };
}

function delta(current: CodexTokenCounters, baseline: CodexTokenCounters): CodexTokenCounters | undefined {
  const result = {
    totalTokens: current.totalTokens - baseline.totalTokens,
    inputTokens: current.inputTokens - baseline.inputTokens,
    cachedInputTokens: current.cachedInputTokens - baseline.cachedInputTokens,
    outputTokens: current.outputTokens - baseline.outputTokens,
    reasoningOutputTokens: current.reasoningOutputTokens - baseline.reasoningOutputTokens,
    ...(current.cacheWriteInputTokens === undefined && baseline.cacheWriteInputTokens === undefined ? {} :
      { cacheWriteInputTokens: (current.cacheWriteInputTokens ?? 0) - (baseline.cacheWriteInputTokens ?? 0) }),
  };
  return Object.values(result).every(value => value >= 0) ? result : undefined;
}

export async function recoverTaskSession(
  ledger: Ledger, run: LockedRun, task: Task, attempt: Attempt, device: Device, read: (threadId: string) => Promise<unknown>,
): Promise<{ output: Record<string, unknown>; workspaceBytes: number } | undefined> {
  const binding = task.taskSession, session = attempt.session;
  if (!binding || session?.provider !== "codex" || !attempt.workspace || !attempt.turn || !attempt.occupancy || attempt.cancel) return;
  const ownerKey = `task-session-owner:${binding.key}`;
  const owner = ledger.getMeta(ownerKey) as Owner | null;
  const dispatch = ledger.getMeta(`task-session-operation:${attempt.operationId}`) as Dispatch | null;
  if (!dispatch) return;
  assert(owner?.last?.attemptId === attempt.id && owner.last.operationId === attempt.operationId &&
    owner.threadId === session.threadId && owner.threadId !== binding.forbiddenThreadId &&
    owner.workspace === attempt.workspace && owner.projectId === run.project.id && owner.role === binding.role &&
    canonical(owner.device) === canonical(device) && session.hostId === device.hostId &&
    session.providerInstanceId === device.providerInstanceId && session.sourceId === device.sourceId &&
    dispatch.key === binding.key && dispatch.runId === run.id && dispatch.owner.last?.attemptId === attempt.id &&
    dispatch.owner.last?.operationId === attempt.operationId && dispatch.owner.threadId === session.threadId &&
    Number.isSafeInteger(dispatch.workspaceBytes) && dispatch.workspaceBytes >= 0,
  "task_session_recovery_identity_mismatch");
  const page = await read(session.threadId);
  assert(object(page) && Array.isArray(page.data) && page.data.length <= 1, "task_session_history_unconfirmed");
  const turn: unknown = page.data[0];
  if (!object(turn) || !Array.isArray(turn.items) || typeof turn.id !== "string" || turn.id.length === 0 || turn.id.length >= 256) return;
  if (session.turnId && turn.id !== session.turnId || owner.last.turnId && turn.id !== owner.last.turnId) return;
  if (!["completed", "interrupted", "failed"].includes(String(turn.status))) return;
  const user = turn.items.find(item => object(item) && item.type === "userMessage" && item.clientId === attempt.operationId);
  if (!object(user) || !Array.isArray(user.content) || user.content.length !== 1) return;
  const input: unknown = user.content[0];
  if (!object(input) || input.type !== "text" || typeof input.text !== "string" ||
      hash(input.text) !== run.inputHashes[task.promptFile]) return;
  const turnId = turn.id;
  ledger.atomic(() => {
    const current = ledger.attempt(attempt.id);
    assert(canonical(ledger.getMeta(ownerKey)) === canonical(owner) && current.session?.threadId === session.threadId &&
      !current.cancel && current.occupancy && (!current.session.turnId || current.session.turnId === turnId), "task_session_recovery_changed");
    current.session.turnId = turnId;
    ledger.put(current);
    ledger.setMeta(ownerKey, { ...owner, last: { ...owner.last, turnId } });
  });
  if (turn.status !== "completed") return;
  const messages = turn.items.filter(item => object(item) && item.type === "agentMessage");
  const final = messages.findLast(item => item.phase === "final_answer") ?? messages.findLast(item => item.phase == null);
  if (!final || typeof final.text !== "string" || Buffer.byteLength(final.text) > 256 * 1024) return;
  try {
    const output: unknown = JSON.parse(final.text);
    return object(output) ? { output, workspaceBytes: dispatch.workspaceBytes } : undefined;
  } catch { return undefined; }
}

export function openTaskSession(ledger: Ledger, run: LockedRun, task: Task, attempt: Attempt, device: Device, workspaceBytes: number) {
  const binding = task.taskSession;
  if (!binding) return undefined;
  assert(run.taskWorkspaceId && attempt.workspace && run.project.root === attempt.workspace && task.cwd === attempt.workspace,
    "task_session_workspace_mismatch");
  const workspace = attempt.workspace;
  const ownerKey = `task-session-owner:${binding.key}`;
  const transferKey = (sourceKey: string) => `task-session-plan-transfer:${sourceKey}`;
  assert(!ledger.getMeta(transferKey(binding.key)), "task_session_planner_transferred");
  const operationKey = `task-session-operation:${attempt.operationId}`;
  const identity = { role: binding.role, projectId: run.project.id, workspace, device };
  const read = () => ledger.getMeta(ownerKey) as Owner | null;
  const stored = read();
  const retry = binding.retry;
  if (retry) {
    const prior = verifyInterruptedTaskSession(ledger, binding, retry, device);
    assert(stored && prior.run.taskWorkspaceId === run.taskWorkspaceId && prior.owner.workspace === workspace &&
      prior.run.project.id === run.project.id && prior.run.project.revision === run.project.revision,
    "task_session_interruption_unproven");
  }
  let owner = stored;
  let adoptedAttempt: Attempt | undefined;
  let handoffTurnId: string | undefined;
  let planning: { owner: Owner; authority: NativePlanHandoff } | undefined;
  const handoff = binding.planningHandoff;
  if (!stored && handoff && !ledger.getMeta(transferKey(handoff.sourceKey))) {
    const authority = ledger.getMeta(`task-session-plan-proof:${handoff.runId}`);
    if (authority && canonical(authority) === canonical(handoff)) {
      const original = ledger.run(handoff.runId);
      const receipt = ledger.runReceipt(handoff.operationId);
      const prior = ledger.attempt(handoff.attemptId);
      const previous = ledger.getMeta(`task-session-owner:${handoff.sourceKey}`) as Owner | null;
      const planner = original.contract.tasks[0];
      if (receipt.state === "recorded" && receipt.runId === original.id && !receipt.cancellation &&
          original.taskWorkspaceId && original.taskWorkspaceId !== run.taskWorkspaceId && original.project.id === run.project.id &&
          original.contract.id === run.contract.id && original.contract.tasks.length === 1 &&
          planner?.role === "planner" && !planner.structuredOutput?.workspaceWrites && planner.sessionPersistence === "retained" &&
          planner.taskSession?.key === handoff.sourceKey && planner.taskSession.role === "developer" &&
          prior.runId === original.id && prior.taskId === planner.id && prior.phase === "completed" && prior.result?.code === "success" &&
          prior.workspace && prior.workspace === original.project.root && prior.workspace !== workspace &&
          previous?.role === "developer" && previous.projectId === identity.projectId && previous.workspace === prior.workspace &&
          canonical(previous.device) === canonical(device) && previous.threadId === handoff.threadId &&
          previous.last?.operationId === prior.operationId && previous.last.attemptId === prior.id && previous.last.turnId === handoff.turnId) {
        planning = { owner: previous, authority: handoff };
        owner = { ...identity, threadId: previous.threadId, last: previous.last, handoff: { workspace: prior.workspace, attemptId: prior.id } };
      }
    }
  }
  if (!stored && binding.predecessor) {
    const predecessor = binding.predecessor;
    const receipt = ledger.runReceipt(predecessor.operationId);
    assert(receipt.state === "recorded" && !receipt.cancellation && receipt.runId !== run.id,
      "task_session_predecessor_unproven");
    const original = ledger.run(receipt.runId);
    const predecessorTask = original.contract.tasks.length === 1 ? original.contract.tasks[0] : undefined;
    const attempts = ledger.attempts(original.id).filter(candidate => candidate.phase === "completed");
    adoptedAttempt = attempts.length === 1 ? attempts[0] : undefined;
    const session = adoptedAttempt?.session;
    assert(original.taskWorkspaceId === run.taskWorkspaceId && original.project.id === run.project.id &&
      original.project.root === workspace && original.contract.id === run.contract.id &&
      predecessorTask && !predecessorTask.taskSession && predecessorTask.sessionPersistence === "retained" &&
      !predecessorTask.ephemeral && (binding.role === "developer" ? ["worker", "planner"].includes(predecessorTask.role) : predecessorTask.role === "verifier") &&
      adoptedAttempt && adoptedAttempt.taskId === predecessorTask.id && adoptedAttempt.result?.code === "success" &&
      session?.provider === "codex" && !session.ephemeral && session.threadId === predecessor.threadId && session.turnId &&
      (predecessor.handoffTurnId === undefined || binding.role === "reviewer" && predecessor.handoffTurnId !== session.turnId),
    "task_session_predecessor_unproven");
    handoffTurnId = predecessor.handoffTurnId;
    owner = { ...identity, threadId: session.threadId,
      last: { operationId: adoptedAttempt.operationId, attemptId: adoptedAttempt.id, turnId: session.turnId } };
  }
  let baseline: CodexTokenCounters | undefined;
  let requiresBaseline = false;
  let replacements = 0;
  if (owner) {
    assert(owner.role === identity.role && owner.projectId === identity.projectId && owner.workspace === workspace &&
      canonical(owner.device) === canonical(device), "task_session_owner_mismatch");
    assert(owner.threadId !== binding.forbiddenThreadId, "task_session_independence");
    if (owner.last) {
      const previous = ledger.attempt(owner.last.attemptId);
      assert(previous.operationId === owner.last.operationId && previous.session?.threadId === owner.threadId &&
        previous.session?.provider === "codex" && previous.session?.hostId === device.hostId &&
        previous.session?.providerInstanceId === device.providerInstanceId && previous.session?.sourceId === device.sourceId &&
        previous.workspace === (owner.handoff?.attemptId === previous.id ? owner.handoff.workspace : workspace) &&
        !previous.occupancy && !previous.turn && previous.proof,
      "task_session_ownership_unsettled");
      assert(owner.last.turnId && owner.last.turnId === previous.session.turnId, "task_session_turn_unreconciled");
      // The legacy checkpoint's total does not include the supplemental turn.
      if (handoffTurnId === undefined) baseline = previous.taskSessionTokenTotal ?? (adoptedAttempt ? previous.tokenUsage?.total : undefined);
      requiresBaseline = true;
    }
  }
  assert(!ledger.getMeta(operationKey), "task_session_operation_already_dispatched");
  let replacement: Owner | undefined;
  return {
    threadId: owner?.threadId,
    lastTurnId: owner?.last?.turnId,
    ...(handoffTurnId !== undefined && { handoffTurnId }),
    operationId: attempt.operationId,
    ...(retry && { interruptedTurnRequired: true as const }),
    forbiddenThreadId: binding.forbiddenThreadId,
    replaceUnavailable(threadId: string) {
      assert(!retry && handoffTurnId === undefined && replacements++ === 0 && owner?.threadId === threadId, "task_session_replacement_unproven");
      replacement = owner;
      baseline = undefined;
      requiresBaseline = false;
    },
    bindThread(threadId: string) {
      assert(threadId !== binding.forbiddenThreadId && (!owner || (replacement ? threadId !== owner.threadId : threadId === owner.threadId)),
        "task_session_independence");
      assert(canonical(read()) === canonical(stored), "task_session_owner_changed");
      if (!stored || replacement) {
        if (adoptedAttempt) ledger.setMeta(`task-session-adoption:${binding.key}`, {
          role: binding.role, predecessor: binding.predecessor, runId: adoptedAttempt.runId, attemptId: adoptedAttempt.id,
          turnId: adoptedAttempt.session?.turnId, operationId: attempt.operationId, at: new Date().toISOString(),
        });
        if (replacement) ledger.setMeta(`task-session-replacement:${binding.key}:${replacement.threadId}`, {
          prior: replacement, threadId, operationId: attempt.operationId, at: new Date().toISOString(), reason: "native-rollout-missing",
        });
        if (planning && !replacement) {
          const sourceKey = planning.authority.sourceKey;
          assert(!ledger.getMeta(transferKey(sourceKey)) &&
            canonical(ledger.getMeta(`task-session-owner:${sourceKey}`)) === canonical(planning.owner),
          "task_session_plan_owner_changed");
          ledger.setMeta(transferKey(sourceKey), { target: binding.key, authority: planning.authority,
            operationId: attempt.operationId, at: new Date().toISOString(), workspace });
        }
        if (!owner || replacement) owner = { ...identity, threadId };
        ledger.setMeta(ownerKey, owner);
      }
    },
    beforeTurn() {
      ledger.atomic(() => {
        const current = ledger.attempt(attempt.id);
        assert(owner && canonical(read()) === canonical(owner) && !ledger.getMeta(operationKey) &&
          current.session?.threadId === owner.threadId && current.occupancy && current.turn && !current.cancel,
        "task_session_dispatch_unproven");
        owner = { ...owner, last: { operationId: attempt.operationId, attemptId: attempt.id } };
        ledger.setMeta(ownerKey, owner);
        ledger.setMeta(operationKey, { key: binding.key, owner, runId: run.id, workspaceBytes, at: new Date().toISOString() });
        if (retry) ledger.setMeta(`task-session-retry:${retry.recoveryId}`, { ...retry, attemptId: retry.attemptId,
          replacementRunId: run.id, replacementAttemptId: attempt.id, replacementOperationId: attempt.operationId });
      });
    },
    bindTurn(turnId: string) {
      assert(owner?.last?.attemptId === attempt.id && !owner.last.turnId && canonical(read()) === canonical(owner),
        "task_session_turn_unproven");
      owner = { ...owner, last: { ...owner.last, turnId } };
      ledger.setMeta(ownerKey, owner);
    },
    usage(usage: CodexTokenUsage) {
      const total = baseline ? delta(usage.total, baseline) : requiresBaseline ? undefined : usage.total;
      ledger.recordTokenUsage(attempt.id, usage, { total });
    },
  };
}

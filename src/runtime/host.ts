import { readFile, realpath, mkdir, open } from "node:fs/promises";
import path from "node:path";
import type {
  CapabilityExecutionContext,
  JsonObject,
  WorkflowPlan,
} from "@nomi-ai/workflow";
import {
  checkInputs,
  checkWorkerBindings,
  lockRun,
  scopedPath,
  taskWorkspacePath,
  type LockedRun,
  type Task,
  type TeamConfig,
} from "./contracts.js";
import { Ledger, type Attempt } from "./ledger.js";
import {
  acquireHostLock,
  inspectJob,
  launchOwned,
  parseExit,
  type OwnedProcess,
  type ExitProof,
} from "./process.js";
import { backendCapabilities, backendIdentity, backendLaunch, backendProvider, connectBackend, type AgentSession } from "./backend.js";
import { NativeReaders } from "./native-readers.js";
import { NativeRpcError, TaskSessionWriterBusyError } from "./codex.js";
import { SessionArchive } from "./session-archive.js";
import { artifactDataJob } from "./artifact-data.js";
import { artifactAssignment, artifactAssignmentFile, artifactAuthorization, checkArtifactBinding, issueArtifactAssignment, loadArtifactAccess } from "./artifact-access.js";
import { checkCommandBinding, closedCommandEnvironment, loadTrustedCommands, trustedCommand } from "./commands.js";
import {
  collectEvidence,
  resolveArtifact,
  verifyEvidence,
} from "./evidence.js";
import { authorizeRuntimeResume, reconcileRuntimeOperation } from "./reconciliation.js";
import { openTaskSession, recoverTaskSession } from "./task-session.js";
import { WorkflowBoundary } from "./workflow.js";
import { observe } from "./observation.js";
import { assertArtifactPath } from "./lan-store.js";
import { prepareWorkspace } from "./workspace.js";
import { assertBackendRuntime, backendExecutableHash } from "./runtime.js";
import { RemoteCoordinator, evidenceAuthorities, type BoundInput } from "./remote.js";
import { PeerService, peerTools } from "./peer.js";
import { PrivatePeerService, loadPrivatePeerConfig } from "./private-peer.js";
import { loadWorkspacePolicy, workspaceRecipeHash } from "./workspace-policy.js";
import { workspaceDataJob } from "./workspace-data.js";
import { hostId, machineId, initializeState, serve } from "./local.js";
import { projectionPage } from "./projection.js";
import { ControlServer, type ControlConfig } from "./control.js";
import {
  assert,
  atomicJson,
  canonical,
  hash,
  id,
  json,
  monotonicNow,
  SafeError,
  safeCode,
  sleep,
} from "./util.js";

export interface RuntimeHostOptions {
  applicationDispatch?: (method: string, args: Record<string, unknown>) => Promise<unknown>;
  archiveEphemeralSessions?: boolean;
}
export class Host {
  readonly ledger: Ledger;
  readonly workflow: WorkflowBoundary;
  readonly active = new Map<
    string,
    { controller: AbortController; owned?: OwnedProcess; rpc?: AgentSession }
  >();
  readonly runs = new Map<string, AbortController>();
  readonly pendingRuns = new Map<string, Promise<void>>();
  readonly pendingDeliveries = new Map<string, Promise<{ attemptId: string; evidence: string[] }>>();
  readonly pendingReconciliations = new Map<string, Promise<void>>();
  readonly reconciliationStop = new AbortController();
  private readonly workspaceAdmissions = new Set<string>();
  private readonly controllerContacts = new Map<string, number>();
  readonly sourceId: string;
  readonly providerInstanceId: string;
  readonly remote: RemoteCoordinator;
  readonly peer: PeerService;
  readonly privatePeer: PrivatePeerService;
  readonly nativeReaders: NativeReaders;
  private readonly startupBindings: Promise<string>;
  controllerContact(requestId: string, leaseMs: number): void {
    const now = performance.now(); for (const [key, expiry] of this.controllerContacts) if (expiry < now) this.controllerContacts.delete(key);
    this.controllerContacts.set(requestId, now + leaseMs);
  }
  private controllerConnected(operationId: string): boolean { return !this.peer.worker || performance.now() < (this.controllerContacts.get(operationId) ?? 0); }
  constructor(
    readonly config: TeamConfig,
    readonly adapterHash: string,
    readonly options: RuntimeHostOptions = {},
  ) {
    this.startupBindings = Promise.all([loadArtifactAccess(config), loadTrustedCommands(config), loadPrivatePeerConfig(config), loadWorkspacePolicy(config)]).then(([artifact, command, privatePeer, workspace]) => canonical({ artifact: artifact?.binding ?? null, command: command?.binding ?? null, privatePeer: privatePeer?.binding ?? null, workspace: workspace?.binding ?? null }));
    void this.startupBindings.catch(() => {});
    this.ledger = new Ledger(config.stateRoot);
    this.nativeReaders = new NativeReaders(config, this.ledger);
    this.peer = new PeerService(this.ledger);
    this.privatePeer = new PrivatePeerService(config, this.peer, hostId, (attemptId, cursor, limit, signal) => this.history(attemptId, cursor, limit, signal), adapterHash);
    this.remote = new RemoteCoordinator(config, this.ledger, this.peer, this.privatePeer, () => !this.active.size
      && !this.runs.size && !this.pendingRuns.size && !this.pendingDeliveries.size && !this.pendingReconciliations.size);
    this.workflow = new WorkflowBoundary(config.stateRoot, (taskId, context) =>
      this.execute(taskId, context),
      context => reconcileRuntimeOperation(this.ledger, context),
    );
    const identity = backendIdentity(config);
    this.sourceId = identity.sourceId;
    this.providerInstanceId = identity.providerInstanceId;
  }
  async recover(): Promise<void> {
    this.ledger.setMeta("recovering", true);
    await this.startupBindings;
    await this.privatePeer.start();
    await this.nativeReaders.release();
    this.ledger.rebaseQuotas(this.config);
    for (const reader of this.ledger.readers().filter((r) => r.occupancy)) {
      const directory = path.join(this.config.stateRoot, "reads", reader.id);
      try {
        const state = await inspectJob(reader.token, directory);
        assert(state === "empty" || state === "absent", "process_exit_uncertain");
        this.ledger.releaseReader(reader, { token: reader.token, jobName: `Local\\AgentsTeam-${reader.token}`,
          kind: state === "empty" ? "empty-job" : "absent-job", at: new Date().toISOString() });
      } catch {}
    }
    const deliveries: Attempt[] = [];
    for (const attempt of this.ledger.attempts().filter((a) => a.occupancy)) {
      if (attempt.remote) {
        try { await this.remote.recover(attempt); }
        catch { const current = this.ledger.attempt(attempt.id); if (current.occupancy) { current.phase = "uncertain"; this.ledger.put(current); this.reconcileRemote(current); } }
        continue;
      }
      const directory = this.receiptDirectory(attempt);
      try {
        assert(!this.ledger.readers().some(reader => reader.sourceAttemptId === attempt.id && reader.occupancy), "artifact_exit_uncertain");
        let proof;
        try {
          proof = parseExit(
            await json<unknown>(path.join(directory, "exit.json")),
            attempt.token,
          );
        } catch {
          const state = await inspectJob(attempt.token, directory);
          assert(
            state === "empty" || state === "absent",
            "process_exit_uncertain",
          );
          proof = {
            token: attempt.token,
            jobName: `Local\\AgentsTeam-${attempt.token}`,
            kind:
              state === "empty"
                ? ("empty-job" as const)
                : ("absent-job" as const),
            at: new Date().toISOString(),
          };
        }
        if (attempt.delivery && attempt.proof && !attempt.cancel && attempt.phase !== "completed") {
          assert(proof.token === attempt.proof.token && attempt.workspace && !attempt.turn
            && attempt.delivery.inputArtifactsSha256 === hash(canonical(attempt.inputArtifacts ?? [])), "delivery_marker_invalid");
          const state = await inspectJob(attempt.token, directory);
          assert(state === "empty" || state === "absent", "process_exit_uncertain");
          await checkArtifactBinding(this.config, this.ledger.run(attempt.runId).artifactBinding);
          attempt.phase = "delivering"; this.ledger.put(attempt); deliveries.push(attempt); continue;
        }
        if (attempt.phase === "owned" && attempt.session && !attempt.cancel) {
          const delivery = await this.recoverTaskSessionDelivery(attempt, proof).catch(error => {
            this.ledger.setMeta(`task-session-recovery-error:${attempt.id}`, { code: safeCode(error), at: Date.now() });
            return undefined;
          });
          if (delivery) { deliveries.push(delivery); continue; }
        }
        this.ledger.release(attempt.id, proof, this.config);
        const updated = this.ledger.attempt(attempt.id);
        if (updated.phase !== "completed") {
          updated.phase = updated.cancel ? "cancelled" : "failed";
          updated.result = { code: "daemon_interrupted", evidence: [] };
          updated.completedAt = Date.now();
          this.ledger.put(updated);
        }
      } catch {
        const current = this.ledger.attempt(attempt.id);
        current.phase = "uncertain";
        this.ledger.put(current);
      }
    }
    for (const attempt of this.ledger.attempts().filter((a) => a.remote?.delivered && this.ledger.getMeta(`remote-ack:${a.id}`) !== true)) {
      try { await this.remote.recover(attempt); } catch {}
    }
    for (const reader of this.ledger.readers().filter((r) => r.occupancy)) {
      const directory = path.join(this.config.stateRoot, "reads", reader.id);
      try {
        const state = await inspectJob(reader.token, directory);
        assert(
          state === "empty" || state === "absent",
          "process_exit_uncertain",
        );
        this.ledger.releaseReader(reader, {
          token: reader.token,
          jobName: `Local\\AgentsTeam-${reader.token}`,
          kind: state === "empty" ? "empty-job" : "absent-job",
          at: new Date().toISOString(),
        });
      } catch {}
    }
    this.ledger.setMeta(
      "recovering",
      this.ledger.attempts().some((a) => a.occupancy && !deliveries.some(delivery => delivery.id === a.id)) ||
        this.ledger.readers().some((r) => r.occupancy),
    );
    if (this.ledger.getMeta("recovering") !== true) {
      const sessionDeliveries: Promise<void>[] = [];
      for (const delivery of deliveries) {
        const run = this.ledger.run(delivery.runId);
        const retained = run.contract.tasks.some(task => task.id === delivery.taskId && task.taskSession);
        const finished = this.resumeDelivery(delivery).then(async () => {
          if (retained && (await this.workflow.inspect(run.id))?.status === "running") {
            await this.resume(run.id, { authorizeRetry: false });
            await this.pendingRuns.get(run.id);
          }
        }).catch(() => {});
        if (retained) sessionDeliveries.push(finished);
      }
      await Promise.all(sessionDeliveries);
    }
  }
  private async recoverTaskSessionDelivery(attempt: Attempt, proof: ExitProof): Promise<Attempt | undefined> {
    const run = this.ledger.run(attempt.runId);
    const task = run.contract.tasks.find(candidate => candidate.id === attempt.taskId);
    if (!task?.taskSession) return;
    assert(run.taskWorkspaceId && this.ledger.latestTaskWorkspaceRun(run.taskWorkspaceId) === run.id &&
      run.project.root === attempt.workspace && run.adapterHash === this.adapterHash &&
      run.configHash === hash(canonical(this.config)), "task_session_recovery_binding_changed");
    const device = { hostId, providerInstanceId: this.providerInstanceId, sourceId: this.sourceId };
    const completion = this.ledger.getMeta(`task-session-completion:${attempt.id}`) as {
      threadId: string; turnId: string; output: Record<string, unknown>; workspaceBytes: number;
    } | null;
    let recovered: { output: Record<string, unknown>; workspaceBytes: number } | undefined;
    if (completion) {
      const session = attempt.session;
      assert(session?.provider === "codex" && session.threadId === completion.threadId && session.turnId === completion.turnId &&
        session.hostId === device.hostId && session.sourceId === device.sourceId && session.providerInstanceId === device.providerInstanceId &&
        Number.isSafeInteger(completion.workspaceBytes) && completion.workspaceBytes >= 0,
      "task_session_recovery_identity_mismatch");
      recovered = completion;
    } else {
      recovered = await recoverTaskSession(this.ledger, run, task, attempt, device, async threadId => {
        const token = id().replaceAll("-", "");
        const directory = path.join(this.receiptDirectory(attempt), "native-recovery", token);
        const owned = await launchOwned({ ...await backendLaunch(this.config, directory),
          cwd: this.config.stateRoot, directory, token, signal: this.reconciliationStop.signal });
        try {
          return await connectBackend(this.config, owned, directory, () => {}).read(threadId, null, 1);
        } finally { await owned.stop(); }
      });
    }
    if (!recovered) return;
    await this.writeStructuredOutput(task, attempt.workspace!, recovered.output, recovered.workspaceBytes, true);
    const access = await loadArtifactAccess(this.config);
    return this.ledger.beginDelivery(attempt.id, proof, access?.config.deliveryTimeoutMs ?? 60_000);
  }
  receiptDirectory(attempt: Attempt): string {
    return path.join(this.config.stateRoot, "processes", attempt.id);
  }
  runReceipt(requestId: string) {
    assert(/^[a-zA-Z0-9._-]{1,128}$/.test(requestId), "invalid_request_id");
    return this.ledger.runReceipt(requestId);
  }
  async cancelRun(runId: string, requestId: string) {
    assert(/^[a-zA-Z0-9._-]{1,128}$/.test(requestId), "invalid_request_id");
    const receipt = this.ledger.cancelRun(runId, requestId);
    this.runs.get(runId)?.abort(new SafeError("cancelled"));
    const attempts = this.ledger.attempts(runId), attemptIds = new Set(attempts.map(attempt => attempt.id));
    for (const attempt of attempts) {
      const active = this.active.get(attempt.id);
      active?.controller.abort(new SafeError("cancelled"));
      if (active?.owned) void active.owned.stop().catch(() => {});
    }
    void this.nativeReaders.release([...attemptIds]).catch(() => {});
    const pendingAttempts = this.ledger.attempts(runId).filter(attempt => attempt.occupancy).map(attempt => attempt.id);
    const pendingReaders = this.ledger.readers().filter(reader => reader.occupancy && attemptIds.has(reader.sourceAttemptId)).map(reader => reader.id);
    const pendingRemote = this.ledger.attempts(runId).filter(attempt => attempt.remote && attempt.occupancy).map(attempt => attempt.id);
    const activeAttempts = [...attemptIds].filter(attemptId => this.active.has(attemptId));
    const workflowActive = this.runs.has(runId) || this.pendingRuns.has(runId);
    return { runId, requestId, requested: true as const, ...receipt,
      settled: !pendingAttempts.length && !pendingReaders.length && !activeAttempts.length && !workflowActive,
      pendingAttempts, pendingReaders, pendingRemote, activeAttempts, workflowActive };
  }
  async submit(requestId: string, projectPath: string, contractPath: string): Promise<{ runId: string }> {
    return this.submitRun(requestId, projectPath, contractPath);
  }
  async submitInWorkspace(requestId: string, projectPath: string, contractPath: string, workspaceId: string,
    prepare?: () => Promise<void>): Promise<{ runId: string }> {
    taskWorkspacePath(this.config.workspaceRoot, workspaceId);
    return this.withWorkspaceAdmission(workspaceId, () => this.submitRun(requestId, projectPath, contractPath, workspaceId, prepare));
  }
  async assertTaskWorkspaceAvailable(workspaceId: string): Promise<void> {
    taskWorkspacePath(this.config.workspaceRoot, workspaceId);
    await this.withWorkspaceAdmission(workspaceId, () => this.assertWorkspaceIdle(workspaceId));
  }
  private async withWorkspaceAdmission<T>(workspaceId: string, operation: () => Promise<T>): Promise<T> {
    assert(!this.workspaceAdmissions.has(workspaceId), "task_workspace_busy");
    this.workspaceAdmissions.add(workspaceId);
    try {
      return await operation();
    } finally {
      this.workspaceAdmissions.delete(workspaceId);
    }
  }
  private async assertWorkspaceIdle(workspaceId: string, currentRunId?: string): Promise<void> {
    for (const other of this.ledger.runs()) {
      if (other.taskWorkspaceId !== workspaceId || other.id === currentRunId) continue;
      assert(!this.pendingRuns.has(other.id) && !this.ledger.attempts(other.id).some(attempt => attempt.occupancy), "task_workspace_busy");
      if (this.ledger.runCancellation(other.id)) continue;
      const state = await this.workflow.inspect(other.id);
      assert(state && state.status !== "running", "task_workspace_busy");
    }
  }
  private attemptWorkspace(run: LockedRun, attemptId: string): string {
    return run.taskWorkspaceId === undefined ? path.join(this.config.workspaceRoot, attemptId)
      : taskWorkspacePath(this.config.workspaceRoot, run.taskWorkspaceId);
  }
  private async submitRun(
    requestId: string,
    projectPath: string,
    contractPath: string,
    workspaceId?: string,
    prepare?: () => Promise<void>,
  ): Promise<{ runId: string }> {
    assert(/^[a-zA-Z0-9._-]{1,128}$/.test(requestId), "invalid_request_id");
    const recorded = this.runReceipt(requestId);
    assert(recorded.state !== "recorded" || !recorded.cancellation, "cancelled");
    assert(this.ledger.getMeta("drain") !== true, "draining");
    if (workspaceId !== undefined && recorded.state !== "recorded") {
      await this.assertWorkspaceIdle(workspaceId);
      await prepare?.();
    }
    const run = this.ledger.submit(
      requestId,
      await lockRun(
        id(),
        projectPath,
        contractPath,
        this.config,
        this.adapterHash,
        workspaceId,
      ),
    );
    let plan: WorkflowPlan;
    const planFile = path.join(
      this.config.stateRoot,
      "plans",
      `${run.id}.json`,
    );
    try {
      plan = await json<WorkflowPlan>(planFile);
    } catch {
      plan = await this.workflow.plan(run);
      await atomicJson(planFile, plan);
    }
    if (!(await this.workflow.inspect(run.id))) {
      if (workspaceId !== undefined) {
        assert(this.ledger.latestTaskWorkspaceRun(workspaceId) === run.id, "task_workspace_run_superseded");
        await this.assertWorkspaceIdle(workspaceId, run.id);
      }
      this.start(run, plan, false);
    }
    return { runId: run.id };
  }
  private start(run: LockedRun, plan: WorkflowPlan, resume: boolean) {
    assert(!this.ledger.runCancellation(run.id), "cancelled");
    if (this.runs.has(run.id)) return;
    const controller = new AbortController();
    this.runs.set(run.id, controller);
    const pending = this.workflow
      .execute(run, plan, controller.signal, resume)
      .catch(() => {})
      .finally(() => {
        this.runs.delete(run.id);
        this.pendingRuns.delete(run.id);
      });
    this.pendingRuns.set(run.id, pending);
  }
  async resume(runId: string, options: { authorizeRetry?: boolean } = {}) {
    const run = this.ledger.run(runId);
    const workspaceId = run.taskWorkspaceId;
    if (workspaceId === undefined || this.runs.has(run.id)) return this.resumeRun(run, options);
    return this.withWorkspaceAdmission(workspaceId, async () => {
      assert(this.ledger.latestTaskWorkspaceRun(workspaceId) === runId, "task_workspace_run_superseded");
      await this.assertWorkspaceIdle(workspaceId, runId);
      return this.resumeRun(run, options);
    });
  }
  private async resumeRun(run: LockedRun, options: { authorizeRetry?: boolean }) {
    const runId = run.id;
    assert(!this.ledger.runCancellation(runId), "cancelled");
    if (this.runs.has(runId)) return { runId };
    assert(this.ledger.getMeta("recovering") !== true, "recovery_uncertain");
    assert(
      run.configHash === hash(canonical(this.config)) &&
        run.adapterHash === this.adapterHash,
      "locked_runtime_changed",
    );
    if (run.taskWorkspaceId === undefined) await checkInputs(run);
    const plan = await json<WorkflowPlan>(
      path.join(this.config.stateRoot, "plans", `${run.id}.json`),
    );
    if (options.authorizeRetry !== false) authorizeRuntimeResume(this.ledger, runId);
    this.start(run, plan, true);
    return { runId };
  }
  /** Execute a graph node through the same durable ownership and admission boundary. */
  async executeTask(taskId: string, context: CapabilityExecutionContext): Promise<{ attemptId: string; evidence: string[] }> {
    return this.execute(taskId, context);
  }
  private async execute(
    taskId: string,
    context: CapabilityExecutionContext,
    externalInputs?: BoundInput[],
    lifecycle?: { retainLocalUntil(deadline: number): number },
  ): Promise<{ attemptId: string; evidence: string[] }> {
    const run = this.ledger.run(context.runId),
      task = run.contract.tasks.find((t) => t.id === taskId);
    assert(!context.signal?.aborted && !this.ledger.runCancellation(run.id), "cancelled");
    assert(task, "task_missing");
    if (run.taskWorkspaceId !== undefined) assert(externalInputs === undefined, "task_workspace_external_input");
    assert(
      run.configHash === hash(canonical(this.config)) &&
        run.adapterHash === this.adapterHash,
      "locked_runtime_changed",
    );
    if (run.taskWorkspaceId === undefined) await checkInputs(run);
    const artifactBinding = await checkArtifactBinding(this.config, run.artifactBinding), commandBinding = await checkCommandBinding(this.config, run.commandBinding);
    const privatePeer = (await loadPrivatePeerConfig(this.config))?.binding;
    const workspace = await loadWorkspacePolicy(this.config), recipe = workspace?.policy.repositories[run.project.id];
    assert(workspace?.binding === run.workspaceBinding && (recipe ? workspaceRecipeHash(recipe) : undefined) === run.workspaceRecipeHash, "locked_workspace_configuration_changed");
    assert(privatePeer === run.privatePeerBinding && await this.startupBindings === canonical({ artifact: artifactBinding ?? null, command: commandBinding ?? null, privatePeer: privatePeer ?? null, workspace: workspace?.binding ?? null }), "locked_runtime_configuration_changed");
    assert(
      await backendExecutableHash(this.config) === run.executableHash,
      "locked_executable_changed",
    );
    const previous = this.ledger
      .attempts(run.id)
      .filter((a) => a.nodePath === context.nodePath);
    assert(!previous.some((a) => a.cancel), "cancelled");
    const complete = previous.find(
      (a) => a.phase === "completed" && (a.proof || a.remote?.exitConfirmed) && a.result?.code === "success",
    );
    if (complete)
      return { attemptId: complete.id, evidence: complete.result!.evidence };
    const executionEnded = previous.find(a => a.delivery || a.remote?.executionCompleted);
    if (executionEnded && executionEnded.phase !== "delivering") throw new SafeError(executionEnded.result?.code ?? "artifact_delivery_pending");
    const delivering = previous.find((a) => !a.remote && a.delivery && a.phase === "delivering");
    if (delivering) return await this.resumeDelivery(delivering, context.signal, value => context.emit(value));
    await checkWorkerBindings(run);
    assert(!context.signal?.aborted && !this.ledger.runCancellation(run.id), "cancelled");
    assert(!previous.some((a) => a.remote && a.occupancy), "remote_result_unknown");
    let attempt = this.ledger.prepare({
      runId: run.id,
      nodePath: context.nodePath,
      number: context.attempt,
      operationId: context.operationId,
      taskId,
      group: task.group,
      demand: task.demand,
    });
    if (!task.worker || task.worker === "local") attempt.workspace = this.attemptWorkspace(run, attempt.id);
    this.ledger.put(attempt);
    if (attempt.occupancy) throw new SafeError("attempt_requires_recovery");
    const controller = new AbortController();
    const abort = () => controller.abort(new SafeError("cancelled"));
    context.signal?.addEventListener("abort", abort, { once: true });
    if (context.signal?.aborted) abort();
    this.active.set(attempt.id, { controller });
    if (task.worker && task.worker !== "local") {
      try {
        return await this.remote.execute(attempt, run, task, await this.artifactInputs(run, task), controller.signal,
          (value) => context.emit(value as JsonObject));
      } finally {
        this.active.delete(attempt.id);
        const current = this.ledger.attempt(attempt.id); if (current.remote && current.occupancy && current.phase === "uncertain") this.reconcileRemote(current);
        context.signal?.removeEventListener("abort", abort);
      }
    }
    if (externalInputs) { attempt.inputArtifacts = externalInputs.map((input) => input.info); this.ledger.put(attempt); }
    let owned: OwnedProcess | undefined;
    try {
      await this.nativeReaders.releaseIdle();
      let lastAdmission = "";
      for (;;) {
        assert(!controller.signal.aborted, "cancelled");
        attempt = this.ledger.attempt(attempt.id);
        assert(!attempt.cancel, "cancelled");
        const observation = await observe(this.config, this.ledger);
        const admission = this.ledger.admit(
          attempt.id,
          this.config,
          observation,
        );
        const fingerprint = canonical(admission);
        if (fingerprint !== lastAdmission) {
          context.emit({
            attemptId: attempt.id,
            admission: admission.kind,
            reason: admission.kind === "admitted" ? "ready" : admission.reason,
          });
          lastAdmission = fingerprint;
        }
        if (admission.kind === "admitted") break;
        if (admission.kind === "blocked")
          throw new SafeError(`admission_${admission.reason}`);
        await sleep(250, controller.signal);
      }
      attempt = this.ledger.attempt(attempt.id);
      assert(attempt.workspace, "workspace_missing");
      const admittedCommand = await trustedCommand(this.config, task, run.commandBinding);
      if (admittedCommand && task.execution?.disconnect === "finish-local" && lifecycle) {
        const artifacts = await loadArtifactAccess(this.config);
        // Approved input preparation belongs to the admitted command; the bridge keeps its original hard deadline.
        lifecycle.retainLocalUntil(Date.now() + this.config.maxTurnMs! + (artifacts?.config.deliveryTimeoutMs ?? 0));
      }
      let preparedBytes = 0;
      if (workspace && recipe) {
        const result = await workspaceDataJob(this.config, this.ledger, attempt, { policy: workspace.policy, recipe, target: attempt.workspace,
          revision: run.project.revision, maximumBytes: task.demand.diskBytes }, controller.signal);
        assert(result.recipeHash === run.workspaceRecipeHash, "workspace_recipe_changed");
        preparedBytes = result.bytes; this.ledger.setMeta("workspace:" + attempt.id, result);
      }
      let workspaceBytes = await prepareWorkspace(run, task, attempt.workspace, {
        allowExisting: !!recipe, initialBytes: preparedBytes, unbounded: this.config.unboundedExecution === true,
        workspaceRoot: this.config.workspaceRoot,
      });
      const inputs = externalInputs ?? await this.artifactInputs(run, task);
      const access = await loadArtifactAccess(this.config);
      let assignment = await artifactAssignment(this.config.stateRoot, attempt.operationId);
      if (access && !assignment) {
        assignment = await issueArtifactAssignment(this.config, { backendId: access.config.connection.backendId, teamId: this.config.teamId,
          projectId: run.project.id, runId: run.id, attemptId: attempt.id }, access.identity.publicKey, hostId,
          task.artifactBytes ?? Math.min(task.demand.diskBytes, access.config.maximumAttemptBytes),
          inputs.filter(input => input.external).map(input => ({ destination: input.info.destination, external: input.external! })));
        await atomicJson(artifactAssignmentFile(this.config.stateRoot, attempt.operationId), assignment);
      }
      attempt.inputArtifacts = [];
      for (const input of inputs) {
        workspaceBytes += input.external?.scope.bytes ?? input.data?.length ?? 0;
        assert(
          this.config.unboundedExecution || workspaceBytes <= task.demand.diskBytes,
          "workspace_budget_exceeded",
        );
        const destination = path.join(attempt.workspace, input.info.destination);
        await mkdir(path.dirname(destination), { recursive: true });
        if (input.external) {
          assert(assignment && access, "artifact_assignment_required");
          const authorization = await artifactAuthorization(this.config, assignment, "download", input.info.destination, input.external);
          await artifactDataJob(this.config, this.ledger, attempt, { ...authorization, method: "download", file: destination, external: input.external },
            { signal: controller.signal, timeoutMs: access.config.deliveryTimeoutMs });
        } else {
          assert(input.data, "artifact_input_missing");
          const file = await open(destination, "wx");
          try { await file.writeFile(input.data); await file.sync(); } finally { await file.close(); }
        }
        attempt.inputArtifacts.push(input.info);
      }
      this.ledger.put(attempt);
      if (access) assert(workspaceBytes + (task.artifactBytes ?? assignment!.maximumBytes) <= task.demand.diskBytes, "workspace_budget_exceeded");
      const command = await trustedCommand(this.config, task, run.commandBinding);
      if (command && task.execution?.disconnect === "finish-local" && lifecycle) lifecycle.retainLocalUntil(Date.now() + this.config.maxTurnMs! + (access?.config.deliveryTimeoutMs ?? 0));
      const launch = command ? { executable: command.executable, args: command.args, env: closedCommandEnvironment() }
        : await backendLaunch(this.config, this.receiptDirectory(attempt));
      assert(!controller.signal.aborted && !this.ledger.runCancellation(run.id), "cancelled");
      owned = await launchOwned({
        ...launch,
        cwd: attempt.workspace,
        directory: this.receiptDirectory(attempt),
        token: attempt.token,
        signal: controller.signal,
      });
      this.active.set(attempt.id, { controller, owned });
      assert(!controller.signal.aborted && !this.ledger.runCancellation(run.id), "cancelled");
      attempt.born = await owned.birth;
      assert(!controller.signal.aborted && !this.ledger.runCancellation(run.id), "cancelled");
      attempt.phase = "owned";
      attempt.startedAt = Date.now();
      this.ledger.put(attempt);
      let commandProof: ExitProof | undefined;
      let structuredOutput: Record<string, unknown> | undefined;
      if (command) {
        owned.child.stdout.resume();
        const stopCommand = () => { void owned!.stop().catch(() => {}); };
        const timeout = this.config.unboundedExecution || command.timeoutMs === undefined ? undefined :
          setTimeout(() => controller.abort(new SafeError("command_timeout")), command.timeoutMs);
        controller.signal.addEventListener("abort", stopCommand, { once: true });
        try {
          if (controller.signal.aborted) stopCommand();
          commandProof = await owned.exited;
          assert(!controller.signal.aborted && !this.ledger.attempt(attempt.id).cancel,
            controller.signal.reason instanceof SafeError ? controller.signal.reason.code : "cancelled");
          assert(commandProof.exitCode === 0, "closed_command_failed");
        } finally { clearTimeout(timeout); controller.signal.removeEventListener("abort", stopCommand); }
      } else {
      const provider = backendProvider(this.config);
      assert(provider !== "none", "agent_backend_disabled");
      const rpc = connectBackend(
        this.config,
        owned,
        this.receiptDirectory(attempt),
        (kind) => {
          this.ledger.feedback(
            task.group,
            kind,
            this.config,
            monotonicNow(),
            attempt.id,
          );
          context.emit({ kind: "quota", state: kind });
        },
      );
      this.active.set(attempt.id, { controller, owned, rpc });
      const profile = this.config.profiles[task.profile]!;
      const retained = task.sessionPersistence === "retained";
      const ephemeral = task.ephemeral === true || task.structuredOutput !== undefined && !retained;
      const prompt = await readFile(task.promptFile, "utf8");
      const archive = this.options.archiveEphemeralSessions && provider === "codex" && (ephemeral || retained)
        ? new SessionArchive(this.config.stateRoot, { attemptId: attempt.id, runId: run.id, taskId: task.id })
        : undefined;
      const device = { hostId, providerInstanceId: this.providerInstanceId, sourceId: this.sourceId };
      const taskSession = openTaskSession(this.ledger, run, task, attempt, device, workspaceBytes);
      const response = await rpc.execute({
        cwd: attempt.workspace,
        profile: task.structuredOutput ? { ...profile,
          sandbox: task.structuredOutput.workspaceWrites ? "workspace-write" : "read-only", network: false } : profile,
        prompt,
        signal: controller.signal,
        ...(!this.config.unboundedExecution && this.config.maxTurnMs !== undefined ? { maxMs: this.config.maxTurnMs } : {}),
        ...(ephemeral ? { ephemeral: true as const } : {}),
        ...(retained ? { sessionPersistence: "retained" as const, ...(task.sessionTitle && { sessionTitle: task.sessionTitle }) } : {}),
        ...(taskSession && { taskSession }),
        ...(provider === "codex" && retained && taskSession?.threadId && { onWriterWait: (waiting: boolean) => {
          const current = this.ledger.attempt(attempt.id);
          if (waiting) {
            assert(current.phase === "owned" && current.occupancy && !current.session && !current.cancel,
              "task_session_dispatch_unproven");
            current.waitingFor = "thread-writer";
          } else {
            if (!current.waitingFor) return;
            delete current.waitingFor;
          }
          this.ledger.put(current);
        } }),
        ...(archive ? { archive } : {}),
        ...(task.structuredOutput ? { outputSchema: task.structuredOutput.schema } : {}),
        ...(!ephemeral && !retained && (this.peer.worker ? this.ledger.getMeta(`peer-grant:${attempt.operationId}`) : task.peers?.length))
          ? { tools: peerTools, toolCall: (tool: string, input: unknown) => this.peer.call(attempt.id, tool, input) } : {},
        onThread: (threadId) => {
          const a = this.ledger.attempt(attempt.id);
          a.session = {
            provider,
            ...device,
            threadId,
            ...(ephemeral ? { ephemeral: true } : {}),
          };
          this.ledger.atomic(() => { taskSession?.bindThread(threadId); this.ledger.put(a); });
          context.emit({ kind: "session", attemptId: a.id, runId: run.id, session: a.session });
        },
        onTurn: (turnId) => {
          const a = this.ledger.attempt(attempt.id);
          assert(a.session, "native_thread_missing");
          a.session.turnId = turnId;
          this.ledger.atomic(() => { taskSession?.bindTurn(turnId); this.ledger.put(a); });
          context.emit({ kind: "session", attemptId: a.id, runId: run.id, session: a.session });
        },
        onVerifiedProfile: (evidence) => {
          const current = this.ledger.attempt(attempt.id);
          assert(current.session?.threadId === evidence.threadId && current.session.turnId === evidence.turnId,
            "native_turn_profile_unconfirmed");
          current.verifiedTurnProfile = evidence;
          this.ledger.put(current);
        },
        onTokenUsage: (usage) => {
          if (!controller.signal.aborted) {
            if (taskSession) taskSession.usage(usage);
            else this.ledger.recordTokenUsage(attempt.id, usage);
          }
        },
      }).finally(() => { void archive?.finish(); });
      structuredOutput = response.structuredOutput;
      if (taskSession && structuredOutput) {
        const recorded = this.ledger.attempt(attempt.id).session;
        assert(recorded?.threadId === response.threadId && recorded.turnId === response.turnId && !controller.signal.aborted,
          "task_session_completion_unproven");
        this.ledger.setMeta(`task-session-completion:${attempt.id}`, {
          threadId: response.threadId, turnId: response.turnId, output: structuredOutput, workspaceBytes,
        });
      }
      }
      const proof = commandProof ?? await owned.stop();
      if (task.structuredOutput) {
        assert(structuredOutput && !controller.signal.aborted, "structured_output_missing");
        await this.writeStructuredOutput(task, attempt.workspace, structuredOutput, workspaceBytes);
      }
      attempt = this.ledger.beginDelivery(attempt.id, proof, access?.config.deliveryTimeoutMs ?? 60_000);
      if (access && lifecycle) { attempt.delivery!.deadline = lifecycle.retainLocalUntil(attempt.delivery!.deadline); this.ledger.put(attempt); }
      return await this.finishDelivery(attempt, controller.signal, value => context.emit(value));
    } catch (error) {
      let code = controller.signal.aborted ? controller.signal.reason instanceof SafeError ? controller.signal.reason.code : "cancelled" : safeCode(error);
      if (owned && task.taskSession && !controller.signal.aborted &&
          ["native_transport_closed", "native_transport_error", "native_request_timeout"].includes(code)) {
        try {
          const current = this.ledger.attempt(attempt.id);
          const recovered = await this.recoverTaskSessionDelivery(current, await owned.stop());
          if (recovered) return await this.finishDelivery(recovered, controller.signal, value => context.emit(value));
        } catch (recoveryError) {
          this.ledger.setMeta(`task-session-recovery-error:${attempt.id}`, { code: safeCode(recoveryError), at: Date.now() });
        }
      }
      try {
        assert(!this.ledger.readers().some(reader => reader.sourceAttemptId === attempt.id && reader.occupancy), "artifact_exit_uncertain");
        if (owned)
          this.ledger.release(attempt.id, await owned.stop(), this.config);
        else if (this.ledger.attempt(attempt.id).occupancy) {
          const state = await inspectJob(
            attempt.token,
            this.receiptDirectory(attempt),
          );
          assert(
            state === "absent" || state === "empty",
            "process_exit_uncertain",
          );
          this.ledger.release(
            attempt.id,
            {
              token: attempt.token,
              jobName: `Local\\AgentsTeam-${attempt.token}`,
              kind: state === "empty" ? "empty-job" : "absent-job",
              at: new Date().toISOString(),
            },
            this.config,
          );
        }
      } catch {
        code = "process_exit_uncertain";
      }
      const failed = this.ledger.attempt(attempt.id);
      failed.phase = failed.occupancy
        ? "uncertain"
        : code === "cancelled"
          ? "cancelled"
          : "failed";
      failed.result = { code, evidence: failed.result?.evidence ?? [],
        ...(error instanceof NativeRpcError || error instanceof TaskSessionWriterBusyError ? { nativeRpc: error.diagnostic } : {}) };
      failed.completedAt = Date.now();
      this.ledger.put(failed);
      throw new SafeError(code);
    } finally {
      this.active.delete(attempt.id);
      context.signal?.removeEventListener("abort", abort);
    }
  }
  private async writeStructuredOutput(task: Task, workspace: string, result: Record<string, unknown>, workspaceBytes: number, recovery = false) {
    const output = task.evidence.find(entry => entry.id === task.structuredOutput?.obligation);
    assert(output, "structured_output_missing");
    const bytes = Buffer.from(canonical(result));
    assert(bytes.length <= 256 * 1024 && (this.config.unboundedExecution || workspaceBytes + bytes.length <= task.demand.diskBytes),
      "structured_output_size_limit");
    const parent = await scopedPath(workspace, path.dirname(output.file));
    const destination = path.join(parent, path.basename(output.file));
    try {
      const file = await open(destination, "wx");
      try { await file.writeFile(bytes); await file.sync(); } finally { await file.close(); }
    } catch (error) {
      if (!recovery || (error as NodeJS.ErrnoException).code !== "EEXIST") throw error;
      await assertArtifactPath(destination, "file");
      assert((await readFile(destination)).equals(bytes), "structured_output_recovery_changed");
    }
  }
  private async finishDelivery(attempt: Attempt, signal: AbortSignal, emit: (value: JsonObject) => void = () => {}): Promise<{ attemptId: string; evidence: string[] }> {
    const run = this.ledger.run(attempt.runId), task = run.contract.tasks.find(task => task.id === attempt.taskId);
    assert(task && attempt.phase === "delivering" && attempt.occupancy && !attempt.turn && attempt.proof && attempt.workspace && attempt.delivery
      && attempt.delivery.inputArtifactsSha256 === hash(canonical(attempt.inputArtifacts ?? [])), "delivery_marker_invalid");
    if (run.taskWorkspaceId !== undefined) {
      assert(attempt.workspace === this.attemptWorkspace(run, attempt.id) && attempt.workspace === run.project.root, "delivery_workspace_invalid");
      await assertArtifactPath(attempt.workspace, "directory");
    } else {
      assert(path.resolve(attempt.workspace).toLowerCase() === this.attemptWorkspace(run, attempt.id).toLowerCase()
        && (await realpath(attempt.workspace)).toLowerCase() === path.resolve(attempt.workspace).toLowerCase(), "delivery_workspace_invalid");
    }
    const processState = await inspectJob(attempt.token, this.receiptDirectory(attempt));
    assert(processState === "empty" || processState === "absent", "process_exit_uncertain");
    await checkArtifactBinding(this.config, run.artifactBinding);
    const access = await loadArtifactAccess(this.config), assignment = await artifactAssignment(this.config.stateRoot, attempt.operationId);
    emit({ kind: "delivery", attemptId: attempt.id, runId: run.id, proof: { ...attempt.proof } });
    for (;;) {
      assert(!signal.aborted && !this.ledger.attempt(attempt.id).cancel, "cancelled");
      assert(Date.now() < attempt.delivery.deadline, "artifact_delivery_timeout");
      if (access && !this.controllerConnected(attempt.operationId)) {
        const progress = this.ledger.getMeta(`artifact-progress:${attempt.id}`) as { waiting?: boolean } | null;
        if (!progress?.waiting) this.ledger.setMeta(`artifact-progress:${attempt.id}`, { code: "artifact_controller_disconnected", waiting: true, at: Date.now() });
        await sleep(250, signal); continue;
      }
      try {
        let bytes = 0;
        const upload = access ? async (obligation: Task["evidence"][number], file: string) => {
          assert(assignment, "artifact_assignment_required");
          const authorization = await artifactAuthorization(this.config, assignment, "upload");
          const remaining = Math.floor(attempt.delivery!.deadline - Date.now()); assert(remaining >= 1000, "artifact_delivery_timeout");
          const disconnect = new AbortController();
          const contactTimer = this.peer.worker ? setInterval(() => { if (!this.controllerConnected(attempt.operationId)) disconnect.abort(); }, 100) : undefined;
          let result;
          try { result = await artifactDataJob(this.config, this.ledger, attempt, { ...authorization, method: "upload", file,
            scope: assignment.scope, maximumBytes: assignment.maximumBytes - bytes, acceptance: {
              ...(obligation.sha256 ? { sha256: obligation.sha256 } : {}), ...(obligation.contains ? { contains: obligation.contains } : {}) } },
          { signal: AbortSignal.any([signal, disconnect.signal]), timeoutMs: Math.min(remaining, access.config.deliveryTimeoutMs), onProgress: progress => {
            this.ledger.setMeta(`artifact-progress:${attempt.id}`, { ...progress, at: Date.now() });
          } }); } catch (error) { if (disconnect.signal.aborted && !signal.aborted) throw new SafeError("artifact_controller_disconnected"); throw error; }
          finally { if (contactTimer) clearInterval(contactTimer); }
          bytes += result.bytes; return result;
        } : undefined;
        const manifest = await collectEvidence(this.config.stateRoot, run, { ...task, cwd: attempt.workspace }, attempt.id, attempt.inputArtifacts, upload);
        assert(!signal.aborted && !this.ledger.attempt(attempt.id).cancel, "cancelled");
        const result = this.ledger.attempt(attempt.id);
        result.phase = "completed"; result.result = { code: "success", evidence: [manifest] }; result.completedAt = Date.now();
        this.ledger.put(result); this.ledger.release(attempt.id, attempt.proof, this.config);
        return { attemptId: attempt.id, evidence: [manifest] };
      } catch (error) {
        const code = safeCode(error);
        assert(!signal.aborted && !this.ledger.attempt(attempt.id).cancel, "cancelled");
        if (![/^artifact_transport_(econnreset|econnrefused|etimedout|epipe|enetunreach|ehostunreach)$/, /^artifact_(worker_closed|worker_transport_failed|request_failed|aborted|controller_disconnected)$/].some(pattern => pattern.test(code))) throw error;
        this.ledger.setMeta(`artifact-progress:${attempt.id}`, { code, retrying: true, at: Date.now() });
        await sleep(1000, signal);
      }
    }
  }
  async resumeDelivery(attempt: Attempt, signal?: AbortSignal, emit: (value: JsonObject) => void = () => {}): Promise<{ attemptId: string; evidence: string[] }> {
    const previous = this.pendingDeliveries.get(attempt.id); if (previous) return await previous;
    const controller = new AbortController(), abort = () => controller.abort(new SafeError("cancelled"));
    signal?.addEventListener("abort", abort, { once: true }); if (signal?.aborted) abort();
    this.active.set(attempt.id, { controller });
    const pending = this.finishDelivery(attempt, controller.signal, emit).catch(async error => {
      const current = this.ledger.attempt(attempt.id);
      let uncertain = this.ledger.readers().some(reader => reader.sourceAttemptId === attempt.id && reader.occupancy);
      if (!uncertain) { const state = await inspectJob(attempt.token, this.receiptDirectory(attempt)).catch(() => "unknown"); uncertain = state !== "empty" && state !== "absent"; }
      if (!uncertain && current.proof) this.ledger.release(current.id, current.proof, this.config);
      const failed = this.ledger.attempt(current.id); failed.phase = uncertain ? "uncertain" : controller.signal.aborted || failed.cancel ? "cancelled" : "failed";
      failed.result = { code: uncertain ? "artifact_exit_uncertain" : controller.signal.aborted ? "cancelled" : safeCode(error), evidence: [] };
      failed.completedAt = Date.now(); this.ledger.put(failed); throw error;
    }).finally(() => { this.active.delete(attempt.id); this.pendingDeliveries.delete(attempt.id); signal?.removeEventListener("abort", abort); });
    this.pendingDeliveries.set(attempt.id, pending); return await pending;
  }
  private reconcileRemote(attempt: Attempt): void {
    const task = this.ledger.run(attempt.runId).contract.tasks.find(task => task.id === attempt.taskId);
    if ((!this.config.artifactBackendFile && task?.execution?.disconnect !== "finish-local") || !attempt.remote || this.pendingReconciliations.has(attempt.id)) return;
    const deadline = attempt.createdAt + this.config.maxTurnMs! + 6 * 3_600_000 + 60_000;
    const pending = (async () => {
      while (!this.ledger.closed && !this.reconciliationStop.signal.aborted && Date.now() < deadline) {
        try {
          const current = this.ledger.attempt(attempt.id);
          if (current.occupancy || current.remote?.delivered && this.ledger.getMeta(`remote-ack:${current.id}`) !== true) await this.remote.recover(current);
          const result = this.ledger.attempt(attempt.id);
          if (!result.occupancy) {
            this.ledger.setMeta("recovering", this.ledger.attempts().some(a => a.occupancy && a.phase === "uncertain")
              || this.ledger.readers().some(reader => reader.occupancy && !this.active.has(reader.sourceAttemptId) && !this.nativeReaders.owns(reader.id)));
            const settling = this.pendingRuns.get(result.runId); if (settling) await settling;
            if (result.result?.code === "success" && !result.cancel && !this.runs.has(result.runId) && this.ledger.getMeta("recovering") !== true && !this.reconciliationStop.signal.aborted) {
              await this.resume(result.runId, { authorizeRetry: false }).catch(error => this.ledger.setMeta(`remote-resume:${result.id}`, { code: safeCode(error), at: Date.now() }));
            }
            return;
          }
        } catch (error) { if (!this.ledger.closed) this.ledger.setMeta(`remote-recovery:${attempt.id}`, { code: safeCode(error), at: Date.now() }); }
        await sleep(1000, this.reconciliationStop.signal);
      }
    })().catch(() => {}).finally(() => this.pendingReconciliations.delete(attempt.id));
    this.pendingReconciliations.set(attempt.id, pending);
  }
  private async artifactInputs(run: LockedRun, task: Task): Promise<BoundInput[]> {
    const workflow = await this.workflow.inspect(run.id), result: BoundInput[] = [];
    const access = await loadArtifactAccess(this.config);
    for (const binding of task.inputArtifacts) {
      const predecessor = workflow?.nodes[binding.task];
      assert(predecessor?.status === "completed" && predecessor.output && typeof predecessor.output === "object"
        && !Array.isArray(predecessor.output), "artifact_predecessor_incomplete");
      const refs = (predecessor.output as Record<string, unknown>).evidence;
      assert(Array.isArray(refs) && refs.every((ref) => typeof ref === "string"), "artifact_refs_invalid");
      const artifact = await resolveArtifact(this.config.stateRoot, run, binding.task, binding.obligation, refs,
        evidenceAuthorities(this.ledger.attempts(run.id)), access?.config.connection);
      result.push({ info: { ...binding, sha256: artifact.sha256, manifest: artifact.manifest },
        ...(artifact.external ? { external: artifact.external } : { data: artifact.data! }) });
    }
    return result;
  }
  async external(requestId: string, run: LockedRun, inputs: BoundInput[], signal: AbortSignal, emit: (value: JsonObject) => void, lifecycle?: { retainLocalUntil(deadline: number): number }): Promise<Attempt> {
    assert(run.taskWorkspaceId === undefined, "task_workspace_external_input");
    const locked = this.ledger.submit(`link:${requestId}`, run), task = locked.contract.tasks[0];
    assert(task && locked.contract.tasks.length === 1, "external_task_required");
    this.ledger.setMeta(`assignment:${requestId}`, locked.id);
    try {
      await this.execute(task.id, { runId: locked.id, nodePath: task.id, attempt: 1, operationId: requestId, signal, emit }, inputs, lifecycle);
    } catch {}
    const attempt = this.ledger.attempts(locked.id)[0];
    assert(attempt, "external_attempt_missing");
    return attempt;
  }
  async inspect(runId?: string): Promise<unknown> {
    if (!runId)
      return {
        hostId,
        teamId: this.config.teamId,
        drain: this.ledger.getMeta("drain") === true,
        recovering: this.ledger.getMeta("recovering") === true,
        runs: this.ledger
          .runs()
          .map((r) => ({ id: r.id, projectId: r.project.id })),
        quotas: Object.fromEntries(
          Object.keys(this.config.groups).map((g) => [g, this.ledger.quota(g)]),
        ),
        remoteWorkers: Object.entries(this.config.remoteWorkers ?? {}).map(([workerId, worker]) => ({ workerId, hostId: worker.hostId, endpoint: worker.endpoint, disconnect: worker.disconnect })),
        pendingDelivery: this.ledger.attempts().filter((a) => a.remote?.delivered && this.ledger.getMeta(`remote-ack:${a.id}`) !== true).map((a) => a.id),
        peer: this.peer.summary(),
        privatePeer: { enabled: !!this.config.privatePeerFile, routerPaused: this.ledger.getMeta("peer-router-paused") === true,
          link: this.ledger.getMeta("private-peer-link"), received: this.ledger.getMeta("private-peer-received") },
      };
    const run = this.ledger.run(runId);
    const workflow = await this.workflow.inspect(runId);
    return {
      runId,
      projectId: run.project.id,
      peer: this.peer.view(runId),
      workflow,
      attempts: this.ledger.attempts(runId),
      goal: await this.verify(runId),
    };
  }
  async verify(runId: string) {
    const run = this.ledger.run(runId);
    const workflow = await this.workflow.inspect(runId);
    const selected = new Set(
      Object.values(workflow?.nodes ?? {}).flatMap((node) => {
        const output = node.output;
        return node.status === "completed" &&
          output &&
          typeof output === "object" &&
          !Array.isArray(output) &&
          typeof output.attemptId === "string"
          ? [output.attemptId]
          : [];
      }),
    );
    const selectedAttempts = this.ledger.attempts(runId).filter(attempt => selected.has(attempt.id));
    const refs = selectedAttempts.flatMap(attempt => attempt.result?.evidence ?? []);
    const inputs = Object.fromEntries(
      this.ledger
        .attempts(runId)
        .map((attempt) => [
          attempt.id,
          hash(canonical(attempt.inputArtifacts ?? [])),
        ]),
    );
    const report = await verifyEvidence(
      this.config.stateRoot,
      run,
      refs,
      inputs,
      evidenceAuthorities(this.ledger.attempts(runId)),
      (await loadArtifactAccess(this.config))?.config.connection,
      run.taskWorkspaceId === undefined ? undefined : {
        workspaceRoot: this.config.workspaceRoot, attempt: selectedAttempts.length === 1 ? selectedAttempts[0] : undefined,
      },
    );
    if (workflow?.status !== "succeeded" && report.kind === "verified") {
      report.kind = "unverified";
      report.missing.push("workflow-success");
    }
    return report;
  }
  async cancel(attemptId: string) {
    const attempt = this.ledger.attempt(attemptId);
    attempt.cancel = true;
    this.ledger.put(attempt);
    this.active.get(attemptId)?.controller.abort(new SafeError("cancelled"));
    return { attemptId, requested: true, exitConfirmed: !attempt.occupancy };
  }
  async history(
    attemptId: string,
    cursor: string | null,
    limit: number,
    signal?: AbortSignal,
  ): Promise<unknown> {
    const attempt = this.ledger.attempt(attemptId);
    assert(!signal?.aborted, "control_read_aborted");
    assert(!this.ledger.runCancellation(attempt.runId), "cancelled");
    assert(cursor === null || typeof cursor === "string" && cursor.length <= 4096, "invalid_history_cursor");
    if (attempt.remote) {
      assert(this.remote.readHistory, "conversation_unavailable");
      return this.remote.readHistory(attempt, cursor, limit, signal);
    }
    assert(attempt.session && !attempt.session.ephemeral, "conversation_unavailable");
    assert(
      attempt.session.sourceId === this.sourceId &&
        attempt.session.providerInstanceId === this.providerInstanceId &&
        attempt.session.hostId === hostId,
      "native_source_mismatch",
    );
    assert(
      Number.isInteger(limit) && limit >= 1 && limit <= 50,
      "invalid_page_size",
    );
    return await this.nativeReaders.read(attempt, cursor, limit, signal);
  }
  project(query: { cursor?: string; projectId?: string; limit?: number; since?: number }) {
    return projectionPage(this.ledger, query);
  }
  async interact(attemptId: string, operation: "interactions" | "receipt" | "input" | "answer", requestId: string, params: Record<string, unknown>, subject = "local-owner", signal?: AbortSignal): Promise<unknown> {
    assert(!signal?.aborted, "control_read_aborted");
    const attempt = this.ledger.attempt(attemptId), rpc = this.active.get(attemptId)?.rpc;
    if (attempt.remote) { assert(this.remote.interaction, "native_interaction_unavailable"); return this.remote.interaction(attempt, operation, requestId, params, subject, signal); }
    if (operation === "interactions") { assert(rpc && attempt.phase === "owned" && !attempt.session?.ephemeral, "native_interaction_unavailable"); return rpc.interactions(); }
    if (operation === "receipt") {
      assert(typeof params.targetRequestId === "string" && /^[a-zA-Z0-9-]{1,100}$/.test(params.targetRequestId), "invalid_request_id");
      const receipt = this.ledger.getMeta(`native-control:${params.targetRequestId}`) as { attemptId: string; subject: string; status: string; code?: string } | null;
      if (!receipt) return { requestId: params.targetRequestId, status: "not-recorded" };
      assert(receipt.attemptId === attemptId && receipt.subject === subject, "control_scope_rejected");
      return { requestId: params.targetRequestId, status: receipt.status, ...(receipt.code ? { code: receipt.code } : {}), replayed: false };
    }
    assert(/^[a-zA-Z0-9-]{1,100}$/.test(requestId), "invalid_request_id");
    const key = `native-control:${requestId}`, digest = hash(canonical({ attemptId, operation, params, subject }));
    const previous = this.ledger.getMeta(key) as { digest: string; status: string; code?: string } | null;
    if (previous) { assert(previous.digest === digest, "request_content_mismatch"); return { requestId, status: previous.status, ...(previous.code ? { code: previous.code } : {}), replayed: false }; }
    try {
      assert(attempt.session && !attempt.session.ephemeral && rpc && attempt.phase === "owned" && !attempt.cancel, "native_interaction_unavailable");
      if (operation === "input") {
        assert(typeof params.text === "string" && Buffer.byteLength(params.text) > 0 && Buffer.byteLength(params.text) <= 8192, "invalid_native_input");
        assert(typeof attempt.session.turnId === "string" && params.expectedTurnId === attempt.session.turnId, "native_turn_changed");
        assert(backendCapabilities(this.config).steer, "backend_steer_unsupported");
      } else {
        assert(backendCapabilities(this.config).questions, "backend_questions_unsupported");
        rpc.validateAnswer(String(params.interactionId), params.answers);
      }
    } catch (error) {
      const code = safeCode(error);
      this.ledger.setMeta(key, { digest, attemptId, operation, subject, status: "rejected", code });
      return { requestId, status: "rejected", code };
    }
    assert(!signal?.aborted, "control_read_aborted");
    this.ledger.setMeta(key, { digest, attemptId, operation, subject, status: "unknown" });
    try {
      if (operation === "input") {
        await rpc!.steer(attempt.session!.threadId, attempt.session!.turnId!, params.text as string);
      } else await rpc!.answer(String(params.interactionId), params.answers);
      const status = operation === "answer" ? "unknown" : "accepted";
      this.ledger.setMeta(key, { digest, attemptId, operation, subject, status });
      return { requestId, status };
    } catch (error) {
      const code = safeCode(error);
      this.ledger.setMeta(key, { digest, attemptId, operation, subject, status: "unknown", code });
      return { requestId, status: "unknown", code };
    }
  }
  async dispatch(
    method: string,
    args: Record<string, unknown>,
  ): Promise<unknown> {
    const text = (key: string) => {
      assert(
        typeof args[key] === "string" && String(args[key]).length < 32768,
        "invalid_argument",
      );
      return args[key] as string;
    };
    switch (method) {
      case "peer.routing":
        assert(typeof args.paused === "boolean" && Object.keys(args).length === 1, "invalid_argument");
        this.ledger.setMeta("peer-router-paused", args.paused);
        return { paused: args.paused };
      case "run":
        return await this.submit(
          text("requestId"),
          text("project"),
          text("contract"),
        );
      case "run-receipt":
        return this.runReceipt(text("requestId"));
      case "cancel-run":
        return await this.cancelRun(text("runId"), text("requestId"));
      case "resume":
        return await this.resume(text("runId"));
      case "status":
        return await this.inspect(
          typeof args.runId === "string" ? args.runId : undefined,
        );
      case "projection":
        return this.project({ ...(typeof args.cursor === "string" ? { cursor: args.cursor } : {}), ...(typeof args.projectId === "string" ? { projectId: args.projectId } : {}),
          ...(typeof args.limit === "number" ? { limit: args.limit } : {}), ...(typeof args.since === "number" ? { since: args.since } : {}) });
      case "attempts":
        return this.ledger.attempts(
          typeof args.runId === "string" ? args.runId : undefined,
        );
      case "cancel":
        return await this.cancel(text("attemptId"));
      case "history":
        return await this.history(
          text("attemptId"),
          typeof args.cursor === "string" ? args.cursor : null,
          typeof args.limit === "number" ? args.limit : 20,
        );
      case "interactions":
      case "receipt":
      case "input":
      case "answer":
        return await this.interact(text("attemptId"), method, typeof args.requestId === "string" ? args.requestId : "", args);
      case "capabilities":
        return { provider: backendProvider(this.config), ...backendCapabilities(this.config) };
      case "execution-catalog": {
        assert(Object.keys(args).length === 0, "invalid_argument");
        const demand = (value: TeamConfig["capacity"]) => ({ memoryBytes: value.memoryBytes, cpuUnits: value.cpuUnits,
          diskBytes: value.diskBytes, exclusive: [...value.exclusive] });
        return { teamId: this.config.teamId, backend: { provider: backendProvider(this.config), ...backendCapabilities(this.config) },
          groups: Object.entries(this.config.groups).map(([id, group]) => ({ id, concurrency: group.concurrency })),
          profiles: Object.entries(this.config.profiles).map(([id, profile]) => ({ id, model: profile.model, effort: profile.effort,
            sandbox: profile.sandbox, network: profile.network })),
          templates: Object.entries(this.config.templates).map(([id, template]) => ({ id, minimum: demand(template.minimum), maximum: demand(template.maximum) })),
          ...(this.config.unboundedExecution ? { unboundedExecution: true } :
            this.config.maxTurnMs === undefined ? {} : { maxTurnMs: this.config.maxTurnMs }) };
      }
      case "verify":
        return await this.verify(text("runId"));
      case "retry-quota":
        return this.ledger.retryQuota(text("group"), this.config);
      case "workers":
        return await Promise.all(Object.keys(this.config.remoteWorkers ?? {}).map(async (workerId) => {
          try { return { workerId, state: "reachable", snapshot: await this.remote.snapshot(workerId) }; }
          catch (error) { return { workerId, state: "unavailable", code: safeCode(error) }; }
        }));
      case "artifact-status":
        return await this.remote.store.snapshot();
      case "drain-worker":
        return await this.remote.drain(text("worker"));
      case "undrain-worker":
        return await this.remote.undrain(text("worker"));
      case "drain":
        this.ledger.setMeta("drain", true);
        await this.nativeReaders.release();
        return {
          drain: true,
          pending: this.ledger
            .attempts()
            .filter((a) => a.occupancy)
            .map((a) => a.id),
          pendingReaders: this.ledger.readers().filter((reader) => reader.occupancy).map((reader) => reader.id),
          pendingDelivery: this.ledger.attempts().filter((a) => a.remote?.delivered && this.ledger.getMeta(`remote-ack:${a.id}`) !== true).map((a) => a.id),
        };
      case "undrain":
        assert(
          !this.ledger
            .attempts()
            .some((a) => a.phase === "uncertain" && a.occupancy),
          "recovery_uncertain",
        );
        this.ledger.setMeta("drain", false);
        return { drain: false };
      case "close-readers":
        assert(Object.keys(args).length === 0, "invalid_argument");
        await this.nativeReaders.release(); return { closed: true };
      case "close-worker-readers":
        return await this.remote.releaseReaders(text("worker"));
      case "reconcile":
        assert(this.active.size === 0, "active_attempts");
        await this.recover();
        return await this.inspect();
      default:
        if (this.options.applicationDispatch) return this.options.applicationDispatch(method, args);
        throw new SafeError("unknown_command");
    }
  }
}

export async function daemon(
  config: TeamConfig,
  adapterHash: string,
  options: RuntimeHostOptions & { configureHost?: (host: Host) => void | Promise<void> } = {},
): Promise<void> {
  assertBackendRuntime(config);
  const releaseHost = await acquireHostLock(machineId);
  let createdHost: Host | undefined;
  let createdServer: import("node:net").Server | undefined;
  let control: ControlServer | undefined;
  try {
    await initializeState(config);
    if (backendProvider(config) === "codex") config.codexHome = await realpath(config.codexHome);
    const instance = new Host(config, adapterHash, options);
    await options.configureHost?.(instance);
    createdHost = instance;
    createdServer = await serve(config, (method, args) =>
      instance.dispatch(method, args),
    );
    await instance.recover();
    if (config.controlPlaneFile) { control = new ControlServer(instance, await json<ControlConfig>(config.controlPlaneFile)); await control.listen(); }
  } catch (error) {
    createdServer?.close();
    await control?.close();
    await createdHost?.nativeReaders.close();
    await createdHost?.privatePeer.close();
    createdHost?.ledger.close();
    releaseHost();
    throw new SafeError(safeCode(error));
  }
  const host = createdHost,
    server = createdServer;
  assert(host && server, "daemon_startup_failed");
  process.once("exit", releaseHost);
  process.stdout.write(
    JSON.stringify({ ready: true, hostId, teamId: config.teamId }) + "\n",
  );
  let stopping = false;
  const stop = () => {
    if (stopping) return;
    stopping = true;
    host.ledger.setMeta("drain", true);
    host.reconciliationStop.abort();
    for (const controller of host.runs.values())
      controller.abort(new SafeError("daemon_stopping"));
    const closed = new Promise<void>((resolve) =>
      server.close(() => resolve()),
    );
    void (async () => {
      await Promise.allSettled(
        [...host.active.values()].map(async (active) => {
          active.controller.abort();
          if (active.owned) await active.owned.stop();
        }),
      );
      await Promise.allSettled([...host.pendingRuns.values()]);
      await Promise.allSettled([...host.pendingDeliveries.values()]);
      await Promise.allSettled([...host.pendingReconciliations.values()]);
      await host.remote.close();
      await host.privatePeer.close();
      await control?.close();
      await host.nativeReaders.close();
      await closed;
      host.ledger.close();
      releaseHost();
      process.exit(0);
    })();
  };
  process.on("SIGINT", stop);
  process.on("SIGTERM", stop);
}

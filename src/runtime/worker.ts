import { createRequire } from "node:module";
import { mkdir, open, readFile, realpath } from "node:fs/promises";
import path from "node:path";
import type { ExecutionHelperOptions, ExecutionLinkConfig, ExecutionRequest, ExecutionContext } from "@nomi/agent-link/execution";
import { Host } from "./host.js";
import { lockRun, safeId, type LockedRun, type TeamConfig } from "./contracts.js";
import { ArtifactStore } from "./artifact-store.js";
import { hostId, machineId, initializeState } from "./local.js";
import { acquireHostLock } from "./process.js";
import { assert, atomicJson, canonical, hash, json, safeCode } from "./util.js";
import { transferBytes, type BoundInput, type TeamRequest, type TeamTerminal, type TeamRejection } from "./remote.js";
import type { Manifest } from "./evidence.js";
import { backendCapabilities } from "./backend.js";
import { assertBackendRuntime } from "./runtime.js";
import { parseGrant } from "./peer.js";
import { serveWorkerReads } from "./control.js";
import { artifactAssignmentFile, artifactAuthorization, loadArtifactAccess } from "./artifact-access.js";
import { artifactScope, verifyArtifactReceipt } from "./artifact-protocol.js";
import { loadTrustedCommands } from "./commands.js";
import { loadWorkspacePolicy, workspaceRecipeHash } from "./workspace-policy.js";

const require = createRequire(import.meta.url);
const bridge = require("@nomi/agent-link/execution") as { runExecutionHelper(options: ExecutionHelperOptions): Promise<void> };
const client = require("@nomi/agent-link/client") as { loadConfig(file: string): ExecutionLinkConfig };
export interface WorkerOptions {
  config: ExecutionLinkConfig;
  storeDir: string;
  signal?: AbortSignal;
  drainSignal?: AbortSignal;
  maxConcurrent?: number;
  leaseMs?: number;
  pollMs?: number;
  onReady?(): void | Promise<void>;
}
export class TeamWorker {
  readonly store: ArtifactStore;
  readonly draining = new AbortController();
  private commandView?: Promise<string[]>;
  private workspaceView?: Promise<Record<string, string>>;
  constructor(readonly host: Host) { this.store = new ArtifactStore(host.config, host.ledger); host.peer.worker = true; }
  async snapshot() {
    const attempts = this.host.ledger.attempts(), delivery = (this.host.ledger.getMeta("worker-delivery") ?? {}) as Record<string, boolean>;
    const access = await loadArtifactAccess(this.host.config);
    const closedCommands = await (this.commandView ??= loadTrustedCommands(this.host.config).then(policy => Object.keys(policy?.commands ?? {}).sort()));
    const workspaces = await (this.workspaceView ??= loadWorkspacePolicy(this.host.config).then(policy => Object.fromEntries(Object.entries(policy?.policy.repositories ?? {}).map(([id, recipe]) => [id, workspaceRecipeHash(recipe)]))));
    return { domain: "agents-team-worker-v1", hostId, runtimeHash: this.host.adapterHash, teamId: this.host.config.teamId,
      disconnect: ["cancel", ...(closedCommands.length ? ["finish-local"] : [])], drain: this.host.ledger.getMeta("drain") === true, recovering: this.host.ledger.getMeta("recovering") === true || (Number(this.host.ledger.getMeta("link-recovery-pending")) > 0),
      capacity: this.host.config.capacity, profiles: this.host.config.profiles, templates: this.host.config.templates,
      groups: this.host.config.groups, accepted: this.host.active.size,
      quotas: Object.fromEntries(Object.keys(this.host.config.groups).map((group) => [group, this.host.ledger.quota(group)])),
      occupied: attempts.filter((a) => a.occupancy).length, pendingDelivery: Object.values(delivery).filter(Boolean).length,
      artifacts: this.store.summary(), peer: this.host.peer.summary(),
      provider: this.host.config.backend?.provider ?? "codex", capabilities: backendCapabilities(this.host.config),
      closedCommands,
      workspaces,
      ...(this.host.privatePeer.view() ? { privatePeer: this.host.privatePeer.view() } : {}),
      ...(access ? { artifactAccess: { backendId: access.config.connection.backendId, publicKey: access.identity.publicKey, authorityPublicKey: access.config.authorityPublicKey } } : {}) };
  }
  private async prepare(request: TeamRequest): Promise<{ run: LockedRun; inputs: BoundInput[] }> {
    const config = this.host.config, policy = config.artifacts;
    const access = await loadArtifactAccess(config);
    assert(policy && request.domain === "agents-team-attempt-v1" && request.expectedHostId === hostId
      && request.expectedRuntimeHash === this.host.adapterHash && request.teamId === config.teamId, "worker_identity_mismatch");
    safeId(request.requestId);
    assert(config.maxTurnMs !== undefined && !config.unboundedExecution &&
      request.timeoutMs <= config.maxTurnMs + (access?.config.deliveryTimeoutMs ?? 0) && request.task && request.task.worker === "local"
      && request.task.dependsOn.length === 0 && request.task.inputArtifacts.length === 0 && request.task.retries === 0, "worker_contract_rejected");
    assert(canonical(config.profiles[request.task.profile]) === canonical(request.profile), "worker_profile_mismatch");
    if (request.peerGrant) {
      const grant = parseGrant(request.peerGrant);
      assert(grant.attemptId === request.requestId && grant.taskId === request.origin?.taskId && grant.runId === request.origin.runId
        && grant.taskId === request.task.id && !request.task.peers?.length, "peer_scope_rejected");
      const old = this.host.ledger.getMeta(`peer-grant:${request.requestId}`);
      assert(old === null || canonical(old) === canonical(grant), "peer_scope_rejected");
      this.host.ledger.setMeta(`peer-grant:${request.requestId}`, grant);
    }
    assert(request.origin && hash(canonical({ revision: request.origin.revision, inputHashes: request.origin.inputHashes })) === request.origin.sourceHash, "remote_source_binding");
    assert(Array.isArray(request.files) && request.files.length > 0 && request.files.length <= 1000
      && Array.isArray(request.artifactFiles) && Array.isArray(request.inputArtifacts)
      && request.artifactFiles.length + (request.externalInputs?.length ?? 0) === request.inputArtifacts.length, "remote_inputs_invalid");
    const original = Object.entries(request.origin.inputHashes), seen = new Set<string>();
    assert(original.length === request.files.length, "remote_source_binding");
    let total = 0;
    const files = request.files.map((file) => {
      const data = transferBytes(file, policy.maxTransferBytes), normalized = file.file.replaceAll("\\", "/").toLowerCase();
      assert(!seen.has(normalized), "duplicate_transfer_path"); seen.add(normalized);
      assert(original.some(([source, digest]) => path.win32.relative(request.origin.root, source).replaceAll("\\", "/") === file.file.replaceAll("\\", "/")
        && digest === file.sha256), "remote_source_binding");
      total += data.length;
      return { file: file.file, data };
    });
    const inputs: BoundInput[] = request.artifactFiles.map((file) => {
      const data = transferBytes(file, policy.maxTransferBytes), info = request.inputArtifacts.find((input) => input.destination.replaceAll("\\", "/") === file.file.replaceAll("\\", "/"));
      assert(info, "remote_artifact_binding");
      safeId(info.task); safeId(info.obligation);
      assert(info.destination.replaceAll("\\", "/") === file.file.replaceAll("\\", "/") && info.sha256 === file.sha256
        && /^[a-f0-9]{64}$/.test(info.manifest), "remote_artifact_binding");
      total += data.length;
      return { info, data };
    });
    if (request.artifactAssignment) {
      assert(access && request.origin.projectId, "artifact_backend_required");
      const assignment = request.artifactAssignment;
      assert(assignment.scope.backendId === access.config.connection.backendId && assignment.scope.teamId === config.teamId
        && assignment.scope.projectId === request.origin.projectId && assignment.scope.runId === request.origin.runId
        && assignment.scope.attemptId === request.requestId && assignment.maximumBytes === request.task.artifactBytes, "artifact_delegation_scope_rejected");
      await artifactAuthorization(config, assignment, "upload");
      for (const input of request.externalInputs ?? []) {
        transferBytes({ file: input.info.destination, sha256: hash(""), bytes: 0, data: "" }, policy.maxTransferBytes);
        assert(request.inputArtifacts.some((info) => canonical(info) === canonical(input.info)) && input.info.sha256 === input.external.scope.sha256
          && /^[a-f0-9]{64}$/.test(input.info.manifest), "remote_artifact_binding");
        const scope = artifactScope(input.external.scope); verifyArtifactReceipt(input.external.receipt, access.config.connection.receiptPublicKey, scope);
        await artifactAuthorization(config, assignment, "download", input.info.destination, input.external);
        inputs.push(input);
      }
      assert(new Set(inputs.map((input) => input.info.destination.replaceAll("\\", "/").toLowerCase())).size === inputs.length, "remote_artifact_binding");
      const assignmentFile = artifactAssignmentFile(config.stateRoot, request.requestId);
      const old = await json(assignmentFile).catch((error: NodeJS.ErrnoException) => { if (error.code === "ENOENT") return null; throw error; });
      assert(old === null || canonical(old) === canonical(assignment), "artifact_assignment_changed");
      await atomicJson(assignmentFile, assignment);
    } else assert(!access && !request.externalInputs?.length, "artifact_assignment_required");
    inputs.sort((a, b) => request.inputArtifacts.findIndex((info) => info.destination === a.info.destination) - request.inputArtifacts.findIndex((info) => info.destination === b.info.destination));
    assert(total <= policy.maxTransferBytes && typeof request.task.artifactBytes === "number"
      && request.task.artifactBytes > 0 && request.task.artifactBytes <= (access?.config.maximumAttemptBytes ?? policy.maxTransferBytes), "transfer_size_limit");
    await this.store.reserve(`worker:${request.requestId}`, Math.ceil(total * 6 + (access ? 0 : request.task.artifactBytes * 8) + 1024 * 1024));
    const root = path.join(config.stateRoot, "sources", request.requestId);
    await mkdir(root, { recursive: true });
    assert((await realpath(root)).toLowerCase() === path.resolve(root).toLowerCase(), "reparse_path_rejected");
    for (const file of files) {
      const target = path.join(root, file.file);
      await mkdir(path.dirname(target), { recursive: true });
      try {
        const stream = await open(target, "wx");
        try { await stream.writeFile(file.data); await stream.sync(); } finally { await stream.close(); }
      } catch (error) {
        if ((error as NodeJS.ErrnoException).code !== "EEXIST") throw error;
        assert(hash(await readFile(target)) === hash(file.data), "remote_source_changed");
      }
    }
    const projectFile = path.join(root, ".team-project.json"), contractFile = path.join(root, ".team-contract.json");
    assert(!seen.has(".team-project.json") && !seen.has(".team-contract.json"), "reserved_transfer_path");
    await atomicJson(projectFile, { id: access || request.task.assetLocks?.length || request.origin.workspaceRecipeHash ? request.origin.projectId : "remote", root, revision: request.origin.revision,
      assetLockAuthority: request.origin.assetLockAuthority, inputs: request.files.map((file) => file.file) });
    await atomicJson(contractFile, { id: "remote", tasks: [request.task] });
    const run = await lockRun(`remote-${request.requestId}`, projectFile, contractFile, config, this.host.adapterHash);
    run.sourceHash = request.origin.sourceHash;
    assert(run.workspaceRecipeHash === request.origin.workspaceRecipeHash, "worker_workspace_recipe_mismatch");
    return { run, inputs };
  }
  private delivery(requestId: string, pending: boolean) {
    const values = (this.host.ledger.getMeta("worker-delivery") ?? {}) as Record<string, boolean>;
    values[requestId] = pending;
    this.host.ledger.setMeta("worker-delivery", values);
  }
  private async terminal(requestId: string): Promise<TeamTerminal | TeamRejection | undefined> {
    const rejected = this.host.ledger.getMeta(`worker-rejection:${requestId}`);
    if (rejected) return rejected as TeamRejection;
    const runId = this.host.ledger.getMeta(`assignment:${requestId}`);
    if (typeof runId !== "string") return;
    const run = this.host.ledger.run(runId), attempt = this.host.ledger.attempts(runId)[0];
    if (!attempt || attempt.occupancy || !["completed", "failed", "cancelled"].includes(attempt.phase)) return;
    const requestHash = this.host.ledger.getMeta(`worker-request:${requestId}`);
    assert(typeof requestHash === "string", "remote_request_missing");
    const manifests: TeamTerminal["manifests"] = {}, objects: Record<string, string> = {};
    let bytes = 0;
    let failure: string | undefined;
    try { for (const ref of attempt.result?.evidence ?? []) {
      const manifest = await json<Manifest>(path.join(this.host.config.stateRoot, "evidence", "manifests", `${ref}.json`));
      assert(hash(canonical(manifest)) === ref, "artifact_corrupt");
      manifests[ref] = manifest;
      for (const artifact of manifest.artifacts) {
        bytes += artifact.bytes;
        assert(bytes <= run.contract.tasks[0]!.artifactBytes!, "artifact_estimate_exceeded");
        if (artifact.external) continue;
        const data = await readFile(path.join(this.host.config.stateRoot, "evidence", "objects", artifact.sha256));
        assert(hash(data) === artifact.sha256 && data.length === artifact.bytes, "artifact_corrupt");
        objects[artifact.sha256] = data.toString("base64");
      }
    } } catch (error) { failure = safeCode(error); }
    const metadata = { ...attempt };
    delete metadata.workspace;
    if (failure) { metadata.phase = "failed"; metadata.result = { code: failure, evidence: [] }; }
    return { domain: "agents-team-result-v1", requestId, requestHash, hostId, adapterHash: this.host.adapterHash,
      sourceHash: run.sourceHash, attempt: metadata, manifests, objects };
  }
  private async execute(input: ExecutionRequest, context: ExecutionContext) {
    const request = input as TeamRequest, digest = hash(canonical(request));
    safeId(request.requestId);
    const previous = this.host.ledger.getMeta(`worker-request:${request.requestId}`);
    assert(previous === null || previous === digest, "request_content_mismatch");
    this.host.ledger.setMeta(`worker-request:${request.requestId}`, digest);
    this.delivery(request.requestId, true);
    try {
      const { run, inputs } = await this.prepare(request);
      await this.host.external(request.requestId, run, inputs, context.signal, (frame) => { void context.onFrame(frame); }, context);
      const terminal = await this.terminal(request.requestId);
      assert(terminal, "worker_exit_uncertain");
      return terminal;
    } catch (error) {
      if (this.host.ledger.getMeta(`assignment:${request.requestId}`)) throw error;
      const rejection: TeamRejection = { domain: "agents-team-result-v1", requestId: request.requestId, requestHash: digest,
        hostId, adapterHash: this.host.adapterHash, sourceHash: request.origin?.sourceHash ?? "", rejection: { code: safeCode(error), executed: false } };
      this.host.ledger.setMeta(`worker-rejection:${request.requestId}`, rejection);
      return rejection;
    }
  }
  async run(options: WorkerOptions) {
    this.store.addRoot(options.storeDir);
    const drain = () => { this.host.ledger.setMeta("drain", true); this.draining.abort(); };
    options.drainSignal?.addEventListener("abort", drain, { once: true });
    if (options.drainSignal?.aborted) drain();
    try {
      await bridge.runExecutionHelper({ ...options, drainSignal: this.draining.signal, workspaceRoot: this.host.config.workspaceRoot,
        maxConcurrent: options.maxConcurrent ?? 64, exclusiveMailbox: true, requireResultAck: true,
        onReady: async (status) => { this.host.ledger.setMeta("link-recovery-pending", status.recoveryPending); await options.onReady?.(); },
        onRecoveryChange: (status) => { this.host.ledger.setMeta("link-recovery-pending", status.recoveryPending); },
        onControllerContact: (requestId, leaseMs) => this.host.controllerContact(requestId, leaseMs),
        execute: (request, context) => this.execute(request, context),
        capabilities: () => this.snapshot(),
        activity: () => this.host.ledger.attempts().filter((a) => a.occupancy).length
          + this.host.ledger.readers().filter((reader) => reader.occupancy).length
          + Object.values((this.host.ledger.getMeta("worker-delivery") ?? {}) as Record<string, boolean>).filter(Boolean).length,
        isDraining: () => this.host.ledger.getMeta("drain") === true,
        recover: (requestId) => this.terminal(requestId),
        onAcknowledged: async (requestId) => { this.delivery(requestId, false); await this.store.release(`worker:${requestId}`); },
        rpcHandlers: {
          "worker.close-readers": async () => { await this.host.nativeReaders.release(); return { closed: true }; },
          "peer.exchange": async (input) => ({ ...this.host.peer.exchange(input) }),
          "peer.authorize": async (input) => {
            assert(typeof input.lease === "string" && Object.keys(input).length === 1, "peer_lease_invalid");
            await this.host.privatePeer.start(); this.host.privatePeer.authorize(input.lease); return { accepted: true };
          },
          "worker.drain": async () => { this.host.ledger.setMeta("drain", true); return { drain: true, snapshot: await this.snapshot() }; },
          "worker.undrain": async () => { await this.host.dispatch("undrain", {}); return { drain: false, snapshot: await this.snapshot() }; },
          "worker.reconcile": async () => { assert(this.host.active.size === 0, "active_attempts"); await this.host.recover(); return await this.snapshot(); }
        } });
    } finally { options.drainSignal?.removeEventListener("abort", drain); }
  }
}

export async function workerDaemon(config: TeamConfig, adapterHash: string, options: Omit<WorkerOptions, "config"> & { configFile: string }) {
  assert(!Object.keys(config.remoteWorkers ?? {}).length && config.artifacts, "worker_configuration_invalid");
  assertBackendRuntime(config);
  const release = await acquireHostLock(machineId);
  let host: Host | undefined;
  let reporting: NodeJS.Timeout | undefined;
  const readStop = new AbortController();
  let reads: Promise<void> | undefined;
  try {
    await initializeState(config);
    if (!config.backend || config.backend.provider === "codex") config.codexHome = await realpath(config.codexHome);
    host = new Host(config, adapterHash);
    host.peer.worker = true;
    await host.recover();
    if (config.readWorkerFile) reads = serveWorkerReads(host, config.readWorkerFile, AbortSignal.any([readStop.signal, ...(options.signal ? [options.signal] : [])]));
    const worker = new TeamWorker(host);
    await worker.run({ ...options, config: client.loadConfig(options.configFile), onReady: async () => {
      if (process.connected) process.send?.({ event: "helper.ready", snapshot: await worker.snapshot() });
      if (process.connected) reporting = setInterval(() => { void worker.snapshot().then((snapshot) => {
        if (process.connected) process.send?.({ event: "helper.status", snapshot });
      }).catch(() => {}); }, 5000);
      process.stdout.write(JSON.stringify({ ready: true, hostId, runtimeHash: adapterHash, teamId: config.teamId }) + "\n");
      await options.onReady?.();
    } });
  } finally {
    readStop.abort();
    await reads;
    if (reporting) clearInterval(reporting);
    if (host) {
      host.reconciliationStop.abort();
      for (const active of host.active.values()) active.controller.abort();
      await Promise.allSettled([...host.pendingDeliveries.values()]);
      await host.nativeReaders.close(); await host.remote.close(); await host.privatePeer.close(); host.ledger.close();
    }
    release();
  }
}

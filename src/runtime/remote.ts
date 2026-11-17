import { createRequire } from "node:module";
import { readFile, stat } from "node:fs/promises";
import path from "node:path";
import type { ExecutionBridgeError, ExecutionController, ExecutionLinkConfig, ExecutionRequest } from "@nomi/agent-link/execution";
import type { BackendConfig, Demand, LockedRun, Profile, Task, TeamConfig } from "./contracts.js";
import { safeId } from "./contracts.js";
import type { Attempt, Ledger } from "./ledger.js";
import type { Manifest, EvidenceAuthority } from "./evidence.js";
import { ArtifactStore } from "./artifact-store.js";
import { PeerService, parseEnvelope, parseGrant, receipt, receiptVersion, type PeerExchange, type PeerExchangeReply, type PeerGrant, type PeerMember, type PeerRecord } from "./peer.js";
import { issuePrivatePeerLease, loadPrivatePeerConfig, type PrivatePeerService, type PrivatePeerMember } from "./private-peer.js";
import { hostId as localHostId } from "./local.js";
import { loadWorkspacePolicy, workspaceRecipeHash } from "./workspace-policy.js";
import { assert, atomicJson, canonical, hash, json, SafeError, safeCode, sleep } from "./util.js";
import type { ExternalArtifact } from "./artifact-worker.js";
import { artifactAssignmentFile, issueArtifactAssignment, loadArtifactAccess, type ArtifactAssignment } from "./artifact-access.js";
import { verifyExternalArtifact } from "./evidence.js";
import { linkMaintenance } from "./link-maintenance.js";

const require = createRequire(import.meta.url);
const link = require("@nomi/agent-link/execution") as {
  openExecutionController(options: unknown): Promise<ExecutionController>;
  ExecutionBridgeError: typeof ExecutionBridgeError;
};
const client = require("@nomi/agent-link/client") as { loadConfig(file: string): ExecutionLinkConfig };
const noInvocationCodes = new Set(["execution-helper-busy", "execution-cancelled-before-invocation", "execution-state-uncertain-not-retried"]);
function nativeSession(input: unknown, expectedHost: string): NonNullable<Attempt["session"]> {
  assert(input && typeof input === "object" && !Array.isArray(input), "remote_native_source_mismatch");
  const session = input as NonNullable<Attempt["session"]>;
  assert(["codex", "pi", "opencode", "dsh"].includes(session.provider) && session.hostId === expectedHost && typeof session.threadId === "string" && session.threadId.length > 0 && session.threadId.length <= 256
    && /^[a-f0-9]{64}$/.test(session.sourceId) && /^[a-f0-9]{64}$/.test(session.providerInstanceId)
    && (session.turnId === undefined || typeof session.turnId === "string" && session.turnId.length > 0 && session.turnId.length <= 256)
    && Object.keys(session).every((key) => ["provider", "hostId", "threadId", "turnId", "sourceId", "providerInstanceId"].includes(key)), "remote_native_source_mismatch");
  return session;
}
export interface BoundInput {
  info: NonNullable<Attempt["inputArtifacts"]>[number];
  data?: Buffer;
  external?: ExternalArtifact;
}
export interface TransferFile { file: string; sha256: string; bytes: number; data: string }
export interface TeamRequest extends ExecutionRequest {
  domain: "agents-team-attempt-v1";
  expectedHostId: string;
  expectedRuntimeHash: string;
  teamId: string;
  origin: { runId: string; taskId: string; sourceHash: string; revision: string; root: string; inputHashes: Record<string, string>; projectId?: string; assetLockAuthority?: "coordinator"; workspaceRecipeHash?: string };
  task: Task;
  profile: Profile;
  files: TransferFile[];
  inputArtifacts: NonNullable<Attempt["inputArtifacts"]>;
  artifactFiles: TransferFile[];
  peerGrant?: PeerGrant;
  artifactAssignment?: ArtifactAssignment;
  externalInputs?: { info: BoundInput["info"]; external: ExternalArtifact }[];
}
export interface TeamTerminal {
  domain: "agents-team-result-v1";
  requestId: string;
  requestHash: string;
  hostId: string;
  adapterHash: string;
  sourceHash: string;
  attempt: Attempt;
  manifests: Record<string, Manifest>;
  objects: Record<string, string>;
}
export type TeamRejection = Omit<TeamTerminal, "attempt" | "manifests" | "objects"> & { rejection: { code: string; executed: false } };
export interface WorkerSnapshot {
  protocol: number;
  maxConcurrent: number;
  domain: string;
  hostId: string;
  runtimeHash: string;
  teamId: string;
  disconnect: string[];
  drain: boolean;
  recovering: boolean;
  capacity: Demand;
  profiles: Record<string, Profile>;
  occupied: number;
  pendingDelivery: number;
  peer?: { protocol: string };
  privatePeer?: { protocol: string; publicKey: string; authorityPublicKey: string };
  artifactAccess?: { backendId: string; publicKey: string; authorityPublicKey: string };
  provider?: BackendConfig["provider"];
  capabilities?: ReturnType<typeof import("./backend.js").backendCapabilities>;
  closedCommands?: string[];
  workspaces?: Record<string, string>;
}
export function transferFile(file: string, data: Buffer): TransferFile {
  return { file, sha256: hash(data), bytes: data.length, data: data.toString("base64") };
}
export function transferBytes(value: TransferFile, limit: number): Buffer {
  assert(value && typeof value.file === "string" && value.file.length < 32768 && !path.win32.isAbsolute(value.file)
    && !value.file.split(/[\\/]/).some((s) => ["..", "", "."].includes(s) || /[. ]$/.test(s)
      || /^(?:con|prn|aux|nul|com[0-9]|lpt[0-9])(?:\.|$)/i.test(s)) && !/[\x00-\x1f<>:"|?*]/.test(value.file), "invalid_transfer_path");
  assert(Number.isSafeInteger(value.bytes) && value.bytes >= 0 && value.bytes <= limit && typeof value.data === "string"
    && value.data.length <= Math.ceil(limit / 3) * 4, "transfer_size_limit");
  const bytes = Buffer.from(value.data, "base64");
  assert(bytes.toString("base64") === value.data && bytes.length === value.bytes && hash(bytes) === value.sha256, "transfer_integrity");
  return bytes;
}
export function evidenceAuthorities(attempts: Attempt[]): Record<string, EvidenceAuthority> {
  return Object.fromEntries(attempts.flatMap((a) => a.remote?.delivered && a.remote.runId && a.remote.attemptId
    ? (a.result?.evidence ?? []).map((ref) => [ref, { runId: a.remote!.runId!, attemptId: a.remote!.attemptId!, hostId: a.remote!.hostId,
      adapterHash: a.remote!.adapterHash, inputArtifactsSha256: hash(canonical(a.inputArtifacts ?? [])), artifactRunId: a.runId, artifactAttemptId: a.id }]) : []));
}
interface PeerWork {
  members: PeerMember[];
  rows: PeerRecord[];
  settled: boolean;
  version: string;
  directoryVersion: string;
}
export class RemoteCoordinator {
  readHistory?: (attempt: Attempt, cursor: string | null, limit: number, signal?: AbortSignal) => Promise<unknown>;
  interaction?: (attempt: Attempt, operation: "interactions" | "receipt" | "input" | "answer", requestId: string, params: Record<string, unknown>, subject: string, signal?: AbortSignal) => Promise<unknown>;
  readonly store: ArtifactStore;
  private readonly controllers = new Map<string, Promise<ExecutionController>>();
  private peerTimer?: NodeJS.Timeout;
  private peerPending: Promise<void> | undefined;
  private closed = false;
  private controlActivity = 0;
  private controlPending = 0;
  private readonly archiveMaintenance: ReturnType<typeof linkMaintenance>;
  constructor(readonly config: TeamConfig, readonly ledger: Ledger, readonly peer?: PeerService, readonly privatePeers?: PrivatePeerService,
    private readonly maintenanceIdle: () => boolean = () => false) {
    this.store = new ArtifactStore(config, ledger);
    this.archiveMaintenance = linkMaintenance(config, ledger, () => this.maintenanceIdle() && ledger.getMeta("peer-router-paused") === true
      && !this.peerPending && !this.controlPending,
      () => {
        const changes = ledger.db.prepare("SELECT total_changes() AS count").get() as { count: number };
        const version = changes.count + this.controlActivity;
        assert(Number.isSafeInteger(version) && version >= 0, "maintenance_revision_invalid");
        return version;
      });
    if (peer) {
      this.peerTimer = setInterval(() => {
        if (ledger.closed) { if (this.peerTimer) clearInterval(this.peerTimer); return; }
        if (!this.closed && !this.peerPending && !peer.worker && ledger.getMeta("recovering") !== true && ledger.runs().some((run) => run.contract.tasks.some((task) => task.peers?.length))) {
          this.peerPending = this.pumpPeers().catch((error) => { if (!ledger.closed) ledger.setMeta("peer-routing-error", safeCode(error)); }).finally(() => { this.peerPending = undefined; });
        }
      }, 500);
      this.peerTimer.unref();
    }
  }
  private peerWork(workerId: string): PeerWork | undefined {
    const peer = this.peer!;
    const attempts = this.ledger.attempts().filter((attempt) => attempt.remote?.workerId === workerId
      && this.ledger.run(attempt.runId).contract.tasks.some((task) => task.peers?.length));
    if (!attempts.length) return;
    const scopes = attempts.map((attempt) => peer.context(attempt.id));
    const members = peer.members().filter((member) => scopes.some((scope) => scope.projectId === member.projectId
      && scope.runId === member.runId && scope.peers.includes(member.taskId)));
    const rows = peer.records().filter((row) => row.sourceWorker === workerId || row.targetWorker === workerId);
    const states = attempts.map((attempt) => ({ id: attempt.id, phase: attempt.phase, occupancy: attempt.occupancy, cancel: attempt.cancel,
      delivered: attempt.remote!.delivered === true, exitConfirmed: attempt.remote!.exitConfirmed === true,
      acknowledged: this.ledger.getMeta(`remote-ack:${attempt.id}`) === true }));
    return { members, rows, settled: states.every((state) => !state.occupancy && ["completed", "failed", "cancelled"].includes(state.phase)
      && state.delivered && state.exitConfirmed && state.acknowledged), directoryVersion: hash(canonical(members)),
      version: hash(canonical({ states, members, rows: rows.map((row) => ({ ...receipt(row), source: row.source, route: row.route,
        sourceWorker: row.sourceWorker, targetWorker: row.targetWorker, sourceSeen: row.sourceSeen, targetSeen: row.targetSeen })) })) };
  }
  /** Background transport only; native tools never await this path. */
  async pumpPeers(): Promise<void> {
    const peer = this.peer; assert(peer && !peer.worker && !this.closed, "peer_router_unavailable");
    if (this.ledger.getMeta("peer-router-paused") === true) return;
    await this.authorizePrivatePeers();
    for (const row of peer.records().filter((row) => row.source && !row.coordinatorAt && !row.rejectedAt)) peer.acceptSource(row.envelope);
    for (const row of peer.records().filter((row) => row.route && !row.deliveredAt && !row.rejectedAt)) {
      const target = this.ledger.attempt(row.envelope.to.attemptId);
      if (!row.targetWorker && (["delivering", "completed", "failed", "cancelled", "uncertain"].includes(target.phase) || target.cancel)) { peer.reject(row.key, "peer_target_ended"); continue; }
      if (!row.targetWorker && target.phase === "owned") peer.applyReceipt(peer.deliver(row.envelope), true);
    }
    await Promise.allSettled(Object.keys(this.config.remoteWorkers ?? {}).map(async (workerId) => {
      const work = this.peerWork(workerId), quietKey = `peer-routing-settled:${workerId}`;
      if (!work || work.settled && this.ledger.getMeta(quietKey) === work.version) return;
      try {
        const snapshot = await this.snapshot(workerId); assert(snapshot.peer?.protocol === "agents-team-peer-v1", "worker_peer_unsupported");
        const { members, rows } = work;
        const directoryKey = `peer-directory-version:${workerId}`;
        const directoryCompleteKey = `peer-directory-complete:${workerId}`;
        const directoryComplete = this.ledger.getMeta(directoryCompleteKey) === work.directoryVersion;
        const offset = this.ledger.getMeta(directoryKey) === work.directoryVersion
          ? Number(this.ledger.getMeta(`peer-directory-offset:${workerId}`) ?? 0) % Math.max(members.length, 1) : 0;
        const receipts = rows.filter((row) => row.route && row.sourceWorker === workerId && row.sourceSeen !== receiptVersion(receipt(row))).slice(0, 8).map(receipt);
        const confirmations = rows.filter((row) => row.route && row.targetWorker === workerId && row.targetSeen).slice(0, 8).map((row) => ({ key: row.key, version: row.targetSeen! }));
        const request: PeerExchange = { protocol: "agents-team-peer-v1", directory: work.settled && directoryComplete ? [] : members.slice(offset, offset + 32),
          deliveries: rows.filter((row) => row.route && row.targetWorker === workerId && !row.deliveredAt && !row.rejectedAt
            && !["prepared", "reserved"].includes(this.ledger.attempt(row.envelope.to.attemptId).phase)).slice(0, 2).map((row) => row.envelope), receipts, confirmations };
        assert(Buffer.byteLength(canonical(request)) < 44 * 1024, "peer_batch_limit");
        const reply = await (await this.controller(workerId)).call("peer.exchange", { ...request }) as unknown as PeerExchangeReply;
        assert(reply?.protocol === "agents-team-peer-v1" && Array.isArray(reply.outbox) && reply.outbox.length <= 2 && Array.isArray(reply.receipts) && reply.receipts.length <= 8
          && Buffer.byteLength(canonical(reply)) < 44 * 1024, "peer_protocol_rejected");
        for (const envelope of reply.outbox) peer.acceptSource(parseEnvelope(envelope), workerId);
        for (const value of reply.receipts) {
          const row = peer.record(value.key); assert(row?.route && row.targetWorker === workerId, "peer_receipt_mismatch");
          peer.applyReceipt(value); const current = peer.record(value.key)!; current.targetSeen = receiptVersion(value); peer.save(current);
        }
        for (const value of receipts) { const row = peer.record(value.key)!; row.sourceSeen = receiptVersion(value); peer.save(row); }
        for (const value of confirmations) { const row = peer.record(value.key)!; if (row.targetSeen === value.version) { delete row.targetSeen; peer.save(row); } }
        this.ledger.setMeta(`peer-directory-offset:${workerId}`, offset + 32 >= members.length ? 0 : offset + 32);
        this.ledger.setMeta(directoryKey, work.directoryVersion);
        if (offset + 32 >= members.length) this.ledger.setMeta(directoryCompleteKey, work.directoryVersion);
        this.ledger.setMeta(`peer-link:${workerId}`, { state: "connected", at: Date.now() });
        const after = this.peerWork(workerId);
        if (work.settled && after?.settled && after.version === work.version && directoryComplete && !request.directory.length
          && !request.deliveries.length && !receipts.length && !confirmations.length && !reply.outbox.length && !reply.receipts.length) {
          this.ledger.setMeta(quietKey, after.version);
        }
      } catch (error) {
        this.ledger.setMeta(`peer-link:${workerId}`, { state: "retrying", at: Date.now(), code: error instanceof link.ExecutionBridgeError ? error.code : safeCode(error) });
      }
    }));
  }
  private async authorizePrivatePeers(): Promise<void> {
    if (!this.privatePeers || !this.config.privatePeerFile) return;
    const access = await loadArtifactAccess(this.config), policy = await loadPrivatePeerConfig(this.config);
    assert(access?.authority && policy, "peer_authority_required");
    const attempts = this.ledger.attempts().filter(a => a.phase === "owned" && a.occupancy && !a.cancel);
    for (let i = 0; i < attempts.length; i++) for (const b of attempts.slice(i + 1)) {
      const a = attempts[i]!, left = this.peer!.context(a.id), right = this.peer!.context(b.id);
      if (left.projectId !== right.projectId || left.runId !== right.runId || !left.peers.includes(right.taskId) || !right.peers.includes(left.taskId)) continue;
      const hosts = [a.remote?.hostId ?? localHostId, b.remote?.hostId ?? localHostId];
      if (hosts[0] === hosts[1]) continue;
      const key = "private-peer-issued:" + hash(canonical([a.id, b.id]));
      const previous = this.ledger.getMeta(key) as { expiresAt?: number } | null;
      if ((previous?.expiresAt ?? 0) > Date.now() + policy.config.leaseMs / 2) continue;
      const members: PrivatePeerMember[] = [];
      for (const attempt of [a, b]) {
        const scope = this.peer!.context(attempt.id), { peers: _peers, ...member } = scope;
        if (attempt.remote) {
          const snapshot = await this.snapshot(attempt.remote.workerId);
          assert(snapshot.privatePeer?.protocol === "agents-team-private-peer-v1" && snapshot.privatePeer.authorityPublicKey === access.config.authorityPublicKey, "peer_identity_mismatch");
          members.push({ ...member, hostId: snapshot.hostId, publicKey: snapshot.privatePeer.publicKey });
        } else members.push({ ...member, hostId: localHostId, publicKey: access.identity.publicKey });
      }
      const lease = issuePrivatePeerLease(this.config.teamId, members as [PrivatePeerMember, PrivatePeerMember], access.authority.privateKey, policy.config.leaseMs);
      for (const attempt of [a, b]) {
        if (attempt.remote) await (await this.controller(attempt.remote.workerId)).call("peer.authorize", { lease });
        else { await this.privatePeers.start(); this.privatePeers.authorize(lease); }
      }
      this.ledger.setMeta(key, { expiresAt: Date.now() + policy.config.leaseMs });
    }
  }
  private controller(workerId: string) {
    let promise = this.controllers.get(workerId);
    if (!promise) {
      this.controlActivity++;
      promise = (async () => {
        const worker = this.config.remoteWorkers?.[workerId];
        assert(worker, "unknown_worker");
        const connection = client.loadConfig(worker.configFile), endpoint = new URL(connection.url);
        assert(connection.peerId === "controller", "controller_role_required");
        if (worker.endpoint === "stable-https") assert(endpoint.protocol === "https:" && !endpoint.hostname.endsWith(".trycloudflare.com"), "stable_https_required");
        if (worker.endpoint === "stable-https") connection.endpointPolicy = "stable-https";
        const controller = await link.openExecutionController({ config: connection, peerId: worker.peerId,
          storeDir: path.join(this.config.stateRoot, "links", workerId), timeoutMs: 15000, pollMs: 1000,
          archiveMaintenance: this.archiveMaintenance });
        const call = controller.call;
        controller.call = async (...args: Parameters<ExecutionController["call"]>) => {
          this.controlActivity++; this.controlPending++;
          try { return await call(...args); }
          finally { this.controlActivity++; this.controlPending--; }
        };
        return controller;
      })().finally(() => { this.controlActivity++; });
      this.controllers.set(workerId, promise);
      void promise.catch(() => this.controllers.delete(workerId));
    }
    return promise;
  }
  async releaseReaders(workerId: string): Promise<unknown> { return await (await this.controller(workerId)).call("worker.close-readers", {}); }
  async snapshot(workerId: string): Promise<WorkerSnapshot> {
    const worker = this.config.remoteWorkers?.[workerId];
    assert(worker, "unknown_worker");
    let snapshot: WorkerSnapshot;
    try { snapshot = await (await this.controller(workerId)).call("capabilities", {}) as WorkerSnapshot; }
    catch (error) {
      if (error instanceof link.ExecutionBridgeError && /^[a-z0-9_-]{1,128}$/.test(error.code)) throw new SafeError(error.code);
      throw error;
    }
    assert(snapshot && snapshot.protocol === 2 && snapshot.maxConcurrent >= 2 && snapshot.domain === "agents-team-worker-v1", "worker_multi_attempt_unsupported");
    assert(snapshot.hostId === worker.hostId && snapshot.runtimeHash === worker.runtimeHash && snapshot.teamId === this.config.teamId, "worker_identity_mismatch");
    assert(Array.isArray(snapshot.disconnect) && snapshot.disconnect.includes(worker.disconnect), "disconnect_policy_unsupported");
    return snapshot;
  }
  private async prepare(attempt: Attempt, run: LockedRun, task: Task, inputs: BoundInput[]) {
    assert(task.worker, "unknown_worker");
    const worker = this.config.remoteWorkers?.[task.worker];
    assert(worker && this.config.artifacts, "unknown_worker");
    if (attempt.remote) {
      const request = await json<TeamRequest>(attempt.remote.requestFile, 96 * 1024 * 1024);
      assert(attempt.remote.workerId === task.worker && hash(canonical(request)) === attempt.remote.requestHash, "remote_binding_changed");
      return request;
    }
    const snapshot = await this.snapshot(task.worker);
    assert(!snapshot.drain && !snapshot.recovering, "worker_unavailable");
    if (task.peers?.length) assert(snapshot.peer?.protocol === "agents-team-peer-v1", "worker_peer_unsupported");
    if (task.execution) assert(snapshot.closedCommands?.includes(task.execution.command)
      && snapshot.disconnect.includes(task.execution.disconnect), "worker_closed_command_unsupported");
    if (run.workspaceRecipeHash) assert(snapshot.workspaces?.[run.project.id] === run.workspaceRecipeHash, "worker_workspace_recipe_mismatch");
    assert(canonical(snapshot.profiles[task.profile]) === canonical(this.config.profiles[task.profile]), "worker_profile_mismatch");
    const files: TransferFile[] = [];
    let total = 0;
    for (const [file, digest] of Object.entries(run.inputHashes)) {
      const info = await stat(file);
      assert(info.isFile() && info.size <= this.config.artifacts.maxTransferBytes, "transfer_size_limit");
      const bytes = await readFile(file);
      assert(hash(bytes) === digest, "locked_input_changed");
      total += bytes.length;
      assert(total <= this.config.artifacts.maxTransferBytes, "transfer_size_limit");
      files.push(transferFile(path.relative(run.project.root, file).split(path.sep).join("/"), bytes));
    }
    const access = await loadArtifactAccess(this.config);
    const externalInputs = inputs.filter((input) => input.external).map((input) => ({ info: input.info, external: input.external! }));
    assert(!externalInputs.length || access, "artifact_backend_required");
    let assignment: ArtifactAssignment | undefined;
    if (access) {
      assert(snapshot.artifactAccess?.backendId === access.config.connection.backendId && snapshot.artifactAccess.authorityPublicKey === access.config.authorityPublicKey, "worker_artifact_backend_mismatch");
      assignment = await issueArtifactAssignment(this.config, { backendId: access.config.connection.backendId, teamId: this.config.teamId,
        projectId: run.project.id, runId: run.id, attemptId: attempt.id }, snapshot.artifactAccess.publicKey, worker.hostId, task.artifactBytes!,
        externalInputs.map((input) => ({ destination: input.info.destination, external: input.external })));
      await atomicJson(artifactAssignmentFile(this.config.stateRoot, attempt.operationId), assignment);
    }
    const artifactFiles = inputs.filter((input) => !input.external).map((input) => { assert(input.data, "artifact_input_missing"); return transferFile(input.info.destination.split(path.sep).join("/"), input.data); });
    total += artifactFiles.reduce((sum, f) => sum + f.bytes, 0);
    assert(total <= this.config.artifacts.maxTransferBytes && task.artifactBytes && (access ? task.artifactBytes <= access.config.maximumAttemptBytes : task.artifactBytes <= this.config.artifacts.maxTransferBytes), "transfer_size_limit");
    await this.store.reserve(attempt.id, Math.ceil(total * 6 + (access ? 0 : task.artifactBytes * 8) + 1024 * 1024));
    const request: TeamRequest = JSON.parse(canonical({ type: "start-command", protocol: 1, requestId: attempt.id, timeoutMs: this.config.maxTurnMs! + (access?.config.deliveryTimeoutMs ?? 0),
      domain: "agents-team-attempt-v1", expectedHostId: worker.hostId, expectedRuntimeHash: worker.runtimeHash, teamId: this.config.teamId,
      origin: { runId: run.id, taskId: task.id, sourceHash: run.sourceHash, revision: run.project.revision, root: run.project.root, inputHashes: run.inputHashes, projectId: run.project.id,
        assetLockAuthority: run.project.assetLockAuthority, workspaceRecipeHash: run.workspaceRecipeHash },
      task: { ...task, demand: { ...task.demand, exclusive: task.demand.exclusive.filter(key => !key.startsWith("asset:")) },
        peers: undefined, steerTargets: undefined, worker: "local", cwd: path.relative(run.project.root, task.cwd) || ".", promptFile: path.relative(run.project.root, task.promptFile), dependsOn: [], inputArtifacts: [], retries: 0 },
      ...(task.peers?.length ? { peerGrant: parseGrant({ projectId: run.project.id, runId: run.id, taskId: task.id, attemptId: attempt.id, peers: task.peers }) } : {}),
      profile: this.config.profiles[task.profile], files, inputArtifacts: inputs.map((i) => i.info), artifactFiles,
      ...(assignment ? { artifactAssignment: assignment, externalInputs } : {}) }));
    const requestFile = path.join(this.config.stateRoot, "remote-requests", `${attempt.id}.json`);
    await atomicJson(requestFile, request);
    attempt.remote = { workerId: task.worker, hostId: worker.hostId, adapterHash: worker.runtimeHash, requestFile, requestHash: hash(canonical(request)) };
    attempt.inputArtifacts = request.inputArtifacts;
    this.ledger.put(attempt);
    return request;
  }
  async execute(attempt: Attempt, run: LockedRun, task: Task, inputs: BoundInput[], signal: AbortSignal, emit: (value: unknown) => void) {
    try {
      const request = await this.prepare(attempt, run, task, inputs);
      for (;;) {
        assert(!signal.aborted && !this.ledger.attempt(attempt.id).cancel, "cancelled");
        const gate = this.ledger.admit(attempt.id, this.config, { at: 0, available: { memoryBytes: 0, cpuUnits: 0, diskBytes: 0 }, consumed: {}, complete: false });
        emit({ attemptId: attempt.id, workerId: task.worker, admission: gate.kind, reason: gate.kind === "admitted" ? "ready" : gate.reason });
        if (gate.kind === "admitted") break;
        assert(gate.kind !== "blocked", "remote_admission_blocked");
        await sleep(250, signal);
      }
      const controller = await this.controller(task.worker!);
      const terminal = await controller.execute(request, { signal, onFrame: (frame) => {
        if (!frame || typeof frame !== "object" || Array.isArray(frame)) return;
        const value = frame as Record<string, unknown>;
        if (value.kind === "session") {
          safeId(value.attemptId); safeId(value.runId);
          const current = this.ledger.attempt(attempt.id), session = nativeSession(value.session, request.expectedHostId);
          assert(current.remote && (!current.remote.attemptId || current.remote.attemptId === value.attemptId)
            && (!current.remote.runId || current.remote.runId === value.runId) && (!current.session || current.session.provider === session.provider && current.session.threadId === session.threadId
              && current.session.sourceId === session.sourceId && current.session.providerInstanceId === session.providerInstanceId), "remote_attempt_source_changed");
          current.remote.attemptId = value.attemptId; current.remote.runId = value.runId;
          current.session = session;
          if (current.occupancy) current.phase = "owned";
          this.ledger.put(current);
        }
        if (value.kind === "delivery") {
          const current = this.ledger.attempt(attempt.id), proof = value.proof as Attempt["proof"];
          safeId(value.attemptId); safeId(value.runId);
          assert(current.remote && (!current.remote.attemptId || value.attemptId === current.remote.attemptId) && (!current.remote.runId || value.runId === current.remote.runId)
            && proof && typeof proof.token === "string" && /^[a-f0-9-]{36}$/.test(proof.token) && proof.jobName === `Local\\AgentsTeam-${proof.token}`
            && ["empty-job", "absent-job"].includes(proof.kind) && Number.isFinite(Date.parse(proof.at)), "remote_exit_unconfirmed");
          current.remote.proof = proof; current.remote.exitConfirmed = true; current.phase = "delivering"; current.turn = false;
          current.remote.executionCompleted = true;
          current.remote.attemptId = value.attemptId; current.remote.runId = value.runId;
          this.ledger.put(current);
        }
        if (value.kind === "quota" && ["ready", "rate-limit", "auth"].includes(String(value.state)))
          this.ledger.feedback(task.group, value.state as "ready" | "rate-limit" | "auth", this.config, undefined, attempt.id);
        emit({ attemptId: attempt.id, workerId: task.worker, state: typeof value.admission === "string" ? value.admission : value.kind === "session" ? "owned" : "progress" });
      } });
      await this.accept(attempt.id, terminal);
      await this.acknowledge(attempt.id).catch(() => {});
      const completed = this.ledger.attempt(attempt.id);
      assert(completed.result?.code === "success", completed.result?.code ?? "remote_execution_failed");
      return { attemptId: attempt.id, evidence: completed.result.evidence };
    } catch (error) {
      const failure = error as { code?: string; cleanupPending?: boolean };
      if (this.ledger.attempt(attempt.id).remote && noInvocationCodes.has(failure.code ?? "") && failure.cleanupPending === false) {
        await this.noInvocation(attempt.id, failure.code!);
        await this.acknowledge(attempt.id).catch(() => {});
      }
      const current = this.ledger.attempt(attempt.id);
      if (!current.remote?.delivered) {
        current.phase = current.occupancy ? "uncertain" : current.cancel || signal.aborted ? "cancelled" : "failed";
        current.result = { code: current.occupancy ? "remote_result_unknown" : safeCode(error), evidence: [] };
        this.ledger.put(current);
      }
      if (!current.occupancy) await this.store.release(attempt.id);
      throw new SafeError(current.result?.code === "success" ? safeCode(error) : current.result?.code ?? safeCode(error));
    }
  }
  private async noInvocation(attemptId: string, code: string) {
    const attempt = this.ledger.attempt(attemptId);
    assert(attempt.remote && noInvocationCodes.has(code), "remote_no_invocation_receipt_required");
    attempt.remote.exitConfirmed = true; attempt.remote.delivered = true;
    attempt.phase = code === "execution-cancelled-before-invocation" ? "cancelled" : "failed";
    attempt.result = { code, evidence: [] }; attempt.completedAt = Date.now();
    this.ledger.put(attempt); this.ledger.setMeta(`remote-no-invocation:${attempt.id}`, code);
    this.ledger.releaseRemote(attempt.id, this.config); await this.store.release(attempt.id);
  }
  private async accept(attemptId: string, input: unknown) {
    const attempt = this.ledger.attempt(attemptId), binding = attempt.remote;
    assert(binding && input && typeof input === "object" && !Array.isArray(input), "remote_result_invalid");
    const terminal = input as TeamTerminal | TeamRejection;
    assert(terminal.domain === "agents-team-result-v1" && terminal.requestId === attempt.id && terminal.requestHash === binding.requestHash
      && terminal.hostId === binding.hostId && terminal.adapterHash === binding.adapterHash, "remote_result_binding");
    const run = this.ledger.run(attempt.runId);
    if ("rejection" in terminal) {
      assert(terminal.sourceHash === run.sourceHash && terminal.rejection?.executed === false && /^[a-z0-9_-]{1,128}$/.test(terminal.rejection.code), "remote_rejection_invalid");
      binding.exitConfirmed = true; binding.delivered = true;
      attempt.phase = "failed"; attempt.result = { code: terminal.rejection.code, evidence: [] }; attempt.completedAt = Date.now();
      this.ledger.put(attempt); this.ledger.releaseRemote(attempt.id, this.config); await this.store.release(attempt.id);
      return;
    }
    const remote = terminal.attempt;
    assert(terminal.sourceHash === run.sourceHash && remote && remote.taskId === attempt.taskId && !remote.occupancy
      && ["completed", "failed", "cancelled"].includes(remote.phase) && remote.result && /^[a-z0-9_-]{1,128}$/.test(remote.result.code), "remote_exit_unconfirmed");
    assert((!binding.attemptId || binding.attemptId === remote.id) && (!binding.runId || binding.runId === remote.runId), "remote_attempt_source_changed");
    assert(remote.inputArtifacts && canonical(remote.inputArtifacts) === canonical(attempt.inputArtifacts ?? []), "remote_input_binding");
    if (remote.born || remote.result.code === "success") assert(remote.proof && remote.proof.token === remote.token
      && remote.proof.jobName === `Local\\AgentsTeam-${remote.token}` && ["absent-job", "empty-job"].includes(remote.proof.kind)
      && Number.isFinite(Date.parse(remote.proof.at)), "remote_exit_unconfirmed");
    if (remote.session) nativeSession(remote.session, binding.hostId);
    assert(!attempt.session || remote.session && attempt.session.provider === remote.session.provider && attempt.session.threadId === remote.session.threadId
      && attempt.session.sourceId === remote.session.sourceId && attempt.session.providerInstanceId === remote.session.providerInstanceId, "remote_attempt_source_changed");
    const task = run.contract.tasks.find((t) => t.id === attempt.taskId)!;
    const access = await loadArtifactAccess(this.config);
    let bytes = 0;
    assert(Array.isArray(remote.result.evidence) && remote.result.evidence.length <= 10, "remote_evidence_invalid");
    for (const ref of remote.result.evidence) {
      const manifest = terminal.manifests?.[ref];
      assert(manifest && hash(canonical(manifest)) === ref && manifest.attemptId === remote.id && manifest.runId === remote.runId
        && manifest.taskId === task.id && manifest.sourceHash === run.sourceHash && manifest.adapterHash === binding.adapterHash
        && manifest.inputArtifactsSha256 === hash(canonical(attempt.inputArtifacts ?? [])), "remote_evidence_binding");
      for (const artifact of manifest.artifacts) {
        assert(task.evidence.some((e) => e.id === artifact.obligationId && e.file === artifact.file), "remote_evidence_invalid");
        bytes += artifact.bytes;
        assert(Number.isSafeInteger(bytes) && artifact.bytes >= 0 && bytes <= task.artifactBytes!, "artifact_estimate_exceeded");
        if (artifact.external) {
          assert(access, "artifact_backend_required");
          verifyExternalArtifact(artifact, access.config.connection, run, manifest, { runId: remote.runId, attemptId: remote.id,
            hostId: binding.hostId, adapterHash: binding.adapterHash, inputArtifactsSha256: manifest.inputArtifactsSha256,
            artifactRunId: run.id, artifactAttemptId: attempt.id });
          assert(!terminal.objects?.[artifact.sha256], "remote_external_body_rejected"); continue;
        }
        const encoded = terminal.objects?.[artifact.sha256];
        const data = transferBytes({ file: "artifact", sha256: artifact.sha256, bytes: artifact.bytes, data: encoded! }, this.config.artifacts!.maxTransferBytes);
        await this.store.put("objects", artifact.sha256, data);
      }
      await this.store.putManifest(ref, manifest);
    }
    binding.runId = remote.runId; binding.attemptId = remote.id;
    if (remote.proof) binding.proof = remote.proof;
    binding.exitConfirmed = true; binding.delivered = true;
    if (remote.delivery) binding.executionCompleted = true;
    attempt.phase = remote.phase; attempt.result = { code: remote.result.code, evidence: [...remote.result.evidence] };
    attempt.cancel = attempt.cancel || this.ledger.attempt(attempt.id).cancel;
    if (remote.session) attempt.session = remote.session;
    if (remote.startedAt) attempt.startedAt = remote.startedAt;
    attempt.completedAt = remote.completedAt ?? Date.now();
    this.ledger.put(attempt);
    this.ledger.releaseRemote(attempt.id, this.config);
    await this.store.release(attempt.id);
  }
  private async acknowledge(attemptId: string) {
    const attempt = this.ledger.attempt(attemptId);
    assert(attempt.remote?.delivered, "remote_delivery_unconfirmed");
    await (await this.controller(attempt.remote.workerId)).acknowledge(attempt.id);
    this.ledger.setMeta(`remote-ack:${attempt.id}`, true);
  }
  async recover(attempt: Attempt) {
    assert(attempt.remote, "remote_binding_missing");
    if (attempt.remote.delivered) {
      this.ledger.releaseRemote(attempt.id, this.config); await this.store.release(attempt.id);
      await this.acknowledge(attempt.id); return;
    }
    await this.snapshot(attempt.remote.workerId);
    const task = this.ledger.run(attempt.runId).contract.tasks.find(task => task.id === attempt.taskId);
    const status = await (await this.controller(attempt.remote.workerId)).inspect(attempt.id,
      { cancel: attempt.cancel || !this.config.artifactBackendFile && task?.execution?.disconnect !== "finish-local", reconcile: true });
    if (status.state === "completed" && status.cleanupPending === false && noInvocationCodes.has(status.error ?? "")) {
      await this.noInvocation(attempt.id, status.error!); await this.acknowledge(attempt.id); return;
    }
    assert(status.state === "completed" && status.terminal, "remote_result_unknown");
    await this.accept(attempt.id, status.terminal);
    await this.acknowledge(attempt.id);
  }
  async drain(workerId: string) { await this.snapshot(workerId); return await (await this.controller(workerId)).call("worker.drain", {}); }
  async undrain(workerId: string) { await this.snapshot(workerId); return await (await this.controller(workerId)).call("worker.undrain", {}); }
  async close() {
    this.closed = true; if (this.peerTimer) clearInterval(this.peerTimer);
    await this.peerPending;
    await Promise.allSettled([...this.controllers.values()].map(async (p) => (await p).close())); this.controllers.clear();
  }
}

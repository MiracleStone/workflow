import { createServer, type IncomingMessage, type ServerResponse } from "node:http";
import { createPrivateKey, randomBytes, sign, timingSafeEqual } from "node:crypto";
import { readFile } from "node:fs/promises";
import { WebSocketServer, WebSocket, type RawData } from "ws";
import type { Host } from "./host.js";
import { loadArtifactAccess } from "./artifact-access.js";
import { loadPrivatePeerConfig } from "./private-peer.js";
import { nativeReadViaLan } from "./private-read.js";
import { hostId } from "./local.js";
import { assert, atomicJson, canonical, id, json, SafeError, safeCode, sleep } from "./util.js";
import { CONTROL_PROTOCOL, PAGE_BYTES, challenge, endpointFields, ordered, verifyEndpoint, verifyGrant, verifySignature,
  type ControlGrant, type EndpointRecord } from "./control-protocol.js";

export interface ControlConfig {
  controllerId: string;
  teamId: string;
  port: number;
  identityFile: string;
  endpointFile: string;
  site: { url: string; authorization: string; serviceKey: string; grantKey: string };
  workers: Record<string, { hostId: string; secret: string }>;
  endpointPolicy: "temporary-test" | "stable-https";
  publicEndpoint?: string;
}
export interface ReadWorkerConfig {
  controllerId: string;
  publicKey: string;
  workerId: string;
  secret: string;
  siteUrl: string;
  siteAuthorization: string;
}
export interface ReadJob {
  id: string;
  capability: string;
  workerId: string;
  params: Record<string, unknown>;
  remainingMs: number;
}
interface PendingRead { job: ReadJob; taken: boolean; claimed: boolean; timer: NodeJS.Timeout; resolve(value: unknown): void; reject(error: Error): void; signal: AbortSignal; abort(): void; expires: number; channel?: string; withdrawn?: () => void }
interface WorkerStatus { id: string; hostId: string; runtimeHash: string | null; state: "online" | "unknown"; occupied: number; pendingDelivery: number; drain: boolean; recovering: boolean }
function same(a: unknown, b: string): boolean {
  if (typeof a !== "string") return false;
  const x = Buffer.from(a), y = Buffer.from(b);
  return x.length === y.length && timingSafeEqual(x, y);
}
function decodeFrame(data: RawData): Record<string, unknown> {
  assert(Buffer.byteLength(data.toString()) <= PAGE_BYTES + 16 * 1024, "control_frame_too_large");
  let value: unknown;
  try { value = JSON.parse(data.toString()); } catch { throw new SafeError("invalid_control_frame"); }
  assert(value && typeof value === "object" && !Array.isArray(value), "invalid_control_frame");
  return value as Record<string, unknown>;
}
function send(ws: WebSocket, value: unknown): void {
  const frame = canonical(value);
  assert(Buffer.byteLength(frame) <= PAGE_BYTES + 16 * 1024, "control_page_too_large");
  if (ws.readyState === WebSocket.OPEN) ws.send(frame);
}
export class ControlServer {
  readonly server = createServer((req, res) => this.http(req, res));
  readonly sockets = new WebSocketServer({ noServer: true, maxPayload: PAGE_BYTES + 16 * 1024, perMessageDeflate: false });
  readonly pending = new Map<string, PendingRead>();
  readonly polling = new Map<string, () => void>();
  readonly nonces = new Map<string, number>();
  private closed = false;
  private reading = 0;
  private readonly publishing = new AbortController();
  private publisher: Promise<void> | undefined;
  constructor(readonly host: Host, readonly config: ControlConfig) {
    assert(config.teamId === host.config?.teamId || !host.config, "control_team_mismatch");
    host.ledger.setMeta("control-reader-epoch", id());
    this.server.headersTimeout = 5000;
    this.server.requestTimeout = 10_000;
    this.server.on("upgrade", (request, socket, head) => {
      if (request.url !== "/agents-team/control" || request.headers.authorization || this.closed || this.sockets.clients.size >= 32) { socket.destroy(); return; }
      this.sockets.handleUpgrade(request, socket, head, ws => this.connection(ws));
    });
    host.remote.readHistory = async (attempt, cursor, limit, signal) => {
      assert(attempt.remote?.attemptId && attempt.session && attempt.remote.runId, "conversation_unavailable");
      const policy = host.config?.privatePeerFile ? await loadPrivatePeerConfig(host.config) : undefined;
      const connection = policy?.config.endpoints[attempt.remote.hostId], key = policy?.config.readPublicKeys?.[attempt.remote.hostId];
      if (connection && key) {
        const access = await loadArtifactAccess(host.config); assert(access?.authority, "private_read_authority_missing");
        const result = await nativeReadViaLan(connection, access.authority.privateKey, key, { teamId: host.config.teamId,
          projectId: host.ledger.run(attempt.runId).project.id, runId: attempt.remote.runId, attemptId: attempt.remote.attemptId,
          workerHostId: attempt.remote.hostId, runtimeHash: host.config.remoteWorkers![attempt.remote.workerId]!.runtimeHash,
          source: attempt.session, cursor, limit }, signal ?? AbortSignal.timeout(4500));
        host.ledger.setMeta("private-native-read", { at: Date.now(), attemptId: attempt.id, hostId: attempt.remote.hostId, nativeMs: result.nativeMs, elapsedMs: result.elapsedMs });
        return result.value;
      }
      return this.requestWorker(attempt.remote.workerId, {
        method: "history", attemptId: attempt.remote.attemptId,
        source: attempt.session, cursor, limit,
      }, signal ?? AbortSignal.timeout(6000));
    };
    host.remote.interaction = (attempt, operation, requestId, params, subject, signal) => {
      assert(attempt.remote?.attemptId && attempt.session, "conversation_unavailable");
      return this.requestWorker(attempt.remote.workerId, { method: operation, attemptId: attempt.remote.attemptId, source: attempt.session, requestId, params, subject }, signal ?? AbortSignal.timeout(6000));
    };
  }
  private http(_req: IncomingMessage, res: ServerResponse) {
    res.writeHead(404, { "content-type": "application/json", "cache-control": "no-store", "x-content-type-options": "nosniff" });
    res.end('{"error":"control_websocket_required"}');
  }
  async endpoint(): Promise<EndpointRecord> {
    const record = await json<EndpointRecord>(this.config.endpointFile);
    const identity = await json<{ publicKey: string }>(this.config.identityFile);
    await verifyEndpoint(record, { controllerId: this.config.controllerId, publicKey: identity.publicKey, revision: Number(this.host.ledger.getMeta("control-endpoint-revision") ?? 0) }, true);
    if (this.config.endpointPolicy === "stable-https") assert(!new URL(record.endpoint).hostname.endsWith(".trycloudflare.com") && record.endpoint.startsWith("https:"), "stable_https_required");
    this.host.ledger.setMeta("control-endpoint-revision", record.revision);
    return record;
  }
  private connection(ws: WebSocket) {
    const controller = new AbortController();
    const timeout = setTimeout(() => controller.abort(), 28_000);
    let count = 0, proved: { requestId: string; nonce: string; at: number } | undefined, working = false;
    let workerJob: PendingRead | undefined, channelWorker: string | undefined;
    const close = () => {
      controller.abort(); clearTimeout(timeout);
      if (workerJob && this.pending.get(workerJob.job.id) === workerJob) workerJob.reject(new SafeError("control_connection_closed"));
      if (ws.readyState < WebSocket.CLOSING) ws.close();
    };
    controller.signal.addEventListener("abort", close, { once: true });
    ws.on("error", close); ws.on("close", close);
    ws.on("message", data => {
      if (working || ++count > (channelWorker ? 4 : 2)) { close(); return; }
      working = true;
      void (async () => {
        const value = decodeFrame(data);
        if (!proved) {
          assert(value.kind === "challenge" && typeof value.requestId === "string" && /^[a-zA-Z0-9-]{1,80}$/.test(value.requestId)
            && typeof value.nonce === "string" && /^[A-Za-z0-9_-]{43}$/.test(value.nonce), "control_challenge_rejected");
          const now = Date.now();
          for (const [nonce, expiry] of this.nonces) if (expiry <= now) this.nonces.delete(nonce);
          assert(!this.nonces.has(value.nonce) && this.nonces.size < 4096, "control_nonce_replayed");
          const current = await this.endpoint(), record = value.record as EndpointRecord;
          await verifyEndpoint(record, { controllerId: this.config.controllerId, publicKey: current.publicKey, revision: 0 }, true);
          assert(record.endpoint === current.endpoint && record.revision <= current.revision, "endpoint_changed");
          this.nonces.set(value.nonce, now + 120_000);
          const identity = await json<{ privateKey: string }>(this.config.identityFile);
          const transcript = challenge(record, value.requestId, value.nonce);
          const signature = sign(null, Buffer.from(ordered(transcript)), createPrivateKey({ key: Buffer.from(identity.privateKey, "base64url"), format: "der", type: "pkcs8" })).toString("base64url");
          proved = { requestId: value.requestId, nonce: value.nonce, at: performance.now() };
          send(ws, { kind: "proof", requestId: value.requestId, signature });
          return;
        }
        assert((channelWorker || performance.now() - proved.at < 3000) && value.requestId === proved.requestId, "control_challenge_expired");
        if (value.kind === "worker.poll") {
          const workerId = String(value.workerId), worker = this.config.workers[workerId];
          assert(!channelWorker && worker && same(value.secret, worker.secret), "control_unauthorized");
          channelWorker = workerId;
          if (value.status) this.workerStatus(workerId, value.status);
          const job = await this.poll(workerId, controller.signal);
          if (!job) { send(ws, { kind: "job", requestId: proved.requestId, value: null }); close(); return; }
          const pending = this.pending.get(job.id);
          assert(pending && !pending.signal.aborted && pending.expires > performance.now(), "control_reply_expired");
          workerJob = pending; pending.channel = proved.requestId; pending.withdrawn = close;
          send(ws, { kind: "job", requestId: proved.requestId, value: job });
          return;
        }
        if (channelWorker) {
          const pending = workerJob;
          assert(pending && this.pending.get(pending.job.id) === pending && !pending.signal.aborted && pending.expires > performance.now()
            && pending.channel === proved.requestId && pending.job.workerId === channelWorker
            && value.jobId === pending.job.id && same(value.capability, pending.job.capability), "control_reply_expired");
          if (value.kind === "worker.claim") {
            assert(!pending.claimed, "control_claim_replayed"); pending.claimed = true;
            send(ws, { kind: "claimed", requestId: proved.requestId, jobId: pending.job.id, value: { remainingMs: Math.floor(pending.expires - performance.now()) } });
            return;
          }
          assert(value.kind === "worker.reply" && pending.claimed, "control_claim_required");
          delete pending.withdrawn;
          if (typeof value.error === "string") pending.reject(new SafeError(/^[a-z_]{1,80}$/.test(value.error) ? value.error : "conversation_unavailable"));
          else pending.resolve(value.value);
          send(ws, { kind: "accepted", requestId: proved.requestId, jobId: pending.job.id }); close(); return;
        }
        if (value.kind === "poll" || value.kind === "claim" || value.kind === "reply") {
          const workerId = String(value.workerId), worker = this.config.workers[workerId];
          assert(worker && same(value.secret, worker.secret), "control_unauthorized");
          if (value.kind === "poll") {
            if (value.status) this.workerStatus(workerId, value.status);
            const job = await this.poll(workerId, controller.signal);
            send(ws, { kind: "result", requestId: proved.requestId, value: job });
          } else {
            const pending = this.pending.get(String(value.jobId));
            assert(pending && !pending.channel && pending.taken && !pending.signal.aborted && pending.expires > performance.now()
              && pending.job.workerId === workerId && same(value.capability, pending.job.capability), "control_reply_expired");
            if (value.kind === "claim") {
              assert(!pending.claimed, "control_claim_replayed");
              pending.claimed = true;
              send(ws, { kind: "result", requestId: proved.requestId, value: { remainingMs: Math.floor(pending.expires - performance.now()) } });
            } else {
              assert(pending.claimed, "control_claim_required");
              if (typeof value.error === "string") pending.reject(new SafeError(/^[a-z_]{1,80}$/.test(value.error) ? value.error : "conversation_unavailable"));
              else pending.resolve(value.value);
              send(ws, { kind: "result", requestId: proved.requestId, value: { accepted: true } });
            }
          }
        } else {
          assert(value.kind === "request" && typeof value.grant === "string", "control_unauthorized");
          const grant = await verifyGrant(this.config.site.grantKey, value.grant);
          assert(grant.requestId === proved.requestId && grant.nonce === proved.nonce && grant.teamId === this.config.teamId, "control_scope_rejected");
          assert(!this.closed && this.reading < 4, "control_read_capacity");
          const budget = AbortSignal.any([controller.signal, AbortSignal.timeout(Math.min(6000, Math.max(1, grant.expiresAt - Date.now())))]);
          this.reading++;
          try { const result = await this.operation(grant, value.params, budget); send(ws, { kind: "result", requestId: proved.requestId, value: result }); }
          finally { this.reading--; }
        }
        close();
      })().catch(error => { send(ws, { kind: "error", requestId: proved?.requestId ?? "", error: safeCode(error) }); close(); }).finally(() => { working = false; });
    });
  }
  private workerStatus(workerId: string, input: unknown) {
    const value = input as Record<string, unknown>, expected = this.config.workers[workerId]!;
    assert(value && typeof value === "object" && value.hostId === expected.hostId
      && typeof value.runtimeHash === "string" && /^[a-f0-9]{64}$/.test(value.runtimeHash)
      && (!this.host.config?.remoteWorkers?.[workerId] || value.runtimeHash === this.host.config.remoteWorkers[workerId]!.runtimeHash)
      && [value.occupied, value.pendingDelivery].every(n => Number.isSafeInteger(n) && Number(n) >= 0 && Number(n) <= 1_000_000)
      && typeof value.drain === "boolean" && typeof value.recovering === "boolean", "worker_identity_mismatch");
    this.host.ledger.setMeta(`control-worker:${workerId}`, { epoch: this.host.ledger.getMeta("control-reader-epoch"), at: performance.now(),
      hostId: value.hostId, runtimeHash: value.runtimeHash, occupied: value.occupied, pendingDelivery: value.pendingDelivery, drain: value.drain, recovering: value.recovering });
  }
  async operation(grant: ControlGrant, input: unknown, signal: AbortSignal): Promise<unknown> {
    assert(!signal.aborted, "control_read_aborted");
    const params = input && typeof input === "object" && !Array.isArray(input) ? input as Record<string, unknown> : {};
    if (["history", "interactions", "receipt", "input", "answer", "cancel"].includes(grant.operation)) {
      const attempt = this.host.ledger.attempt(grant.attemptId), run = this.host.ledger.run(attempt.runId);
      assert(run.id === grant.runId && run.project.id === grant.projectId, "control_scope_rejected");
      if (grant.operation === "cancel") return this.host.cancel(attempt.id);
      if (grant.operation === "history") {
        const started = performance.now();
        try { return await this.host.history(attempt.id, typeof params.cursor === "string" ? params.cursor : null, typeof params.limit === "number" ? params.limit : 10,
          attempt.remote ? signal : AbortSignal.any([signal, AbortSignal.timeout(3000)])); }
        finally { if (!attempt.remote) this.host.ledger.setMeta("local-native-read", { at: Date.now(), attemptId: attempt.id, nativeMs: performance.now() - started }); }
      }
      return this.host.interact(attempt.id, grant.operation as "interactions" | "receipt" | "input" | "answer", grant.requestId, params, grant.subject, signal);
    }
    assert(grant.projectId === "*" && grant.runId === "" && grant.attemptId === "", "control_scope_rejected");
    return this.host.dispatch(grant.operation, {});
  }
  private async poll(workerId: string, signal: AbortSignal): Promise<ReadJob | null> {
    assert(!this.polling.has(workerId), "control_duplicate_reader");
    const next = () => [...this.pending.values()].find(p => p.job.workerId === workerId && !p.taken && p.expires > performance.now());
    if (!next()) await new Promise<void>(resolve => {
      const finish = () => { clearTimeout(timer); this.polling.delete(workerId); signal.removeEventListener("abort", finish); resolve(); };
      const timer = setTimeout(finish, 20_000);
      this.polling.set(workerId, finish); signal.addEventListener("abort", finish, { once: true });
      if (signal.aborted || next()) finish();
    });
    if (signal.aborted) return null;
    const pending = next();
    if (!pending) return null;
    pending.taken = true;
    return { ...pending.job, remainingMs: Math.max(1, Math.floor(pending.expires - performance.now())) };
  }
  requestWorker(workerId: string, params: Record<string, unknown>, signal: AbortSignal): Promise<unknown> {
    assert(this.config.workers[workerId] && this.pending.size < 4 && !signal.aborted, "worker_read_unavailable");
    return new Promise((resolve, reject) => {
      const job: ReadJob = { id: id(), capability: randomBytes(32).toString("base64url"), workerId, params, remainingMs: 6000 };
      const finish = (error?: Error, value?: unknown) => {
        const p = this.pending.get(job.id); if (!p) return;
        clearTimeout(p.timer); signal.removeEventListener("abort", p.abort); this.pending.delete(job.id);
        if (error) p.withdrawn?.();
        error ? reject(error) : resolve(value);
      };
      const abort = () => finish(new SafeError("control_read_aborted"));
      const pending: PendingRead = { job, taken: false, claimed: false, timer: setTimeout(() => finish(new SafeError("worker_read_timeout")), 6000),
        resolve: value => { if (Buffer.byteLength(canonical(value)) > PAGE_BYTES) finish(new SafeError("control_page_too_large")); else finish(undefined, value); },
        reject: error => finish(error), signal, abort, expires: performance.now() + 6000 };
      this.pending.set(job.id, pending); signal.addEventListener("abort", abort, { once: true }); this.polling.get(workerId)?.();
    });
  }
  async listen(): Promise<void> {
    await new Promise<void>((resolve, reject) => { this.server.once("error", reject); this.server.listen(this.config.port, "127.0.0.1", resolve); });
    if (this.config.publicEndpoint) {
      this.publisher = (async () => {
        while (!this.publishing.signal.aborted) {
          try { await publishEndpoint(this.host, this.config, this.config.publicEndpoint!, this.publishing.signal); this.host.ledger.setMeta("site-publish-state", "online"); }
          catch (error) { if (!this.closed) this.host.ledger.setMeta("site-publish-state", safeCode(error)); }
          await sleep(15_000, this.publishing.signal).catch(() => {});
        }
      })();
    }
  }
  async close(): Promise<void> {
    this.closed = true;
    this.publishing.abort();
    await this.publisher;
    for (const pending of this.pending.values()) pending.reject(new SafeError("coordinator_unavailable"));
    for (const wake of this.polling.values()) wake();
    for (const ws of this.sockets.clients) ws.terminate();
    this.sockets.close();
    await new Promise<void>(resolve => { this.server.close(() => resolve()); this.server.closeAllConnections(); });
  }
}
export async function controlCall(record: EndpointRecord, request: Record<string, unknown> | ((requestId: string, nonce: string) => Promise<Record<string, unknown>>), signal?: AbortSignal, localTest = false): Promise<unknown> {
  await verifyEndpoint(record, { controllerId: record.controllerId, publicKey: record.publicKey, revision: record.revision }, localTest);
  const requestId = id(), nonce = randomBytes(32).toString("base64url");
  const url = new URL("/agents-team/control", record.endpoint); url.protocol = url.protocol === "https:" ? "wss:" : "ws:";
  return new Promise((resolve, reject) => {
    const ws = new WebSocket(url, { perMessageDeflate: false, handshakeTimeout: 3000, maxPayload: PAGE_BYTES + 16 * 1024 });
    let settled = false, proved = false, frames = 0;
    const finish = (error?: Error, value?: unknown) => {
      if (settled) return; settled = true;
      clearTimeout(timer); signal?.removeEventListener("abort", abort); ws.terminate(); error ? reject(error) : resolve(value);
    };
    const abort = () => finish(new SafeError("control_read_aborted"));
    const timer = setTimeout(() => finish(new SafeError("control_timeout")), 25_000);
    signal?.addEventListener("abort", abort, { once: true }); if (signal?.aborted) abort();
    ws.on("open", () => send(ws, { kind: "challenge", requestId, nonce, record }));
    ws.on("error", () => finish(new SafeError("coordinator_unavailable"))); ws.on("close", () => finish(new SafeError("control_connection_closed")));
    ws.on("message", data => { void (async () => {
      const frame = decodeFrame(data); assert(++frames <= 2 && frame.requestId === requestId, "control_response_rejected");
      if (!proved) {
        assert(frame.kind === "proof" && typeof frame.signature === "string" && await verifySignature(record.publicKey, challenge(record, requestId, nonce), frame.signature), "endpoint_identity_rejected");
        proved = true; send(ws, { ...(typeof request === "function" ? await request(requestId, nonce) : request), requestId });
      } else if (frame.kind === "error") finish(new SafeError(typeof frame.error === "string" && /^[a-z_]{1,80}$/.test(frame.error) ? frame.error : "control_failed"));
      else { assert(frame.kind === "result", "control_response_rejected"); finish(undefined, frame.value); }
    })().catch(error => finish(new SafeError(safeCode(error)))); });
  });
}
export async function serveWorkerReads(host: Host, file: string, signal: AbortSignal): Promise<void> {
  const config = await json<ReadWorkerConfig>(file);
  let revision = Number(host.ledger.getMeta("read-endpoint-revision") ?? 0), endpoint: EndpointRecord | undefined;
  const active = new Set<Promise<void>>();
  while (!signal.aborted) {
    try {
      if (!endpoint || endpoint.expiresAt < Date.now() + 25_000) {
        const response = await fetch(`${config.siteUrl}/api/directory/${config.controllerId}`, { headers: { "OAI-Sites-Authorization": `Bearer ${config.siteAuthorization}` }, signal: AbortSignal.any([signal, AbortSignal.timeout(3000)]) });
        assert(response.ok && Number(response.headers.get("content-length") ?? 0) <= 16384, "directory_unavailable");
        endpoint = await response.json() as EndpointRecord;
        await verifyEndpoint(endpoint, { controllerId: config.controllerId, publicKey: config.publicKey, revision });
        revision = endpoint.revision; host.ledger.setMeta("read-endpoint-revision", revision);
      }
      if (active.size >= 4) await Promise.race(active);
      signal.throwIfAborted();
      let taken!: () => void;
      const received = new Promise<void>(resolve => { taken = resolve; });
      const pending = workerReadExchange(host, config, endpoint, signal, taken)
        .catch(() => { endpoint = undefined; })
        .finally(() => { taken(); active.delete(pending); });
      active.add(pending);
      await received;
      if (!endpoint && !signal.aborted) await sleep(500, signal).catch(() => {});
    } catch { endpoint = undefined; if (!signal.aborted) await sleep(500, signal).catch(() => {}); }
  }
  await Promise.allSettled([...active]);
}
export async function workerReadExchange(host: Host, config: ReadWorkerConfig, record: EndpointRecord, signal: AbortSignal,
  taken: () => void, localTest = false): Promise<void> {
  await verifyEndpoint(record, { controllerId: config.controllerId, publicKey: config.publicKey, revision: record.revision }, localTest);
  signal.throwIfAborted();
  const requestId = id(), nonce = randomBytes(32).toString("base64url"), stop = new AbortController();
  const url = new URL("/agents-team/control", record.endpoint); url.protocol = url.protocol === "https:" ? "wss:" : "ws:";
  const ws = new WebSocket(url, { perMessageDeflate: false, handshakeTimeout: 3000, maxPayload: PAGE_BYTES + 16 * 1024 });
  let running: Promise<void> | undefined;
  try {
    await new Promise<void>((resolve, reject) => {
      let settled = false, phase: "proof" | "job" | "claimed" | "accepted" = "proof", frames = 0, job: ReadJob | undefined;
      let claim: { resolve(value: { remainingMs: number }): void; reject(error: Error): void } | undefined;
      const finish = (error?: Error) => {
        if (settled) return; settled = true; stop.abort(); clearTimeout(timer); signal.removeEventListener("abort", abort);
        claim?.reject(error ?? new SafeError("control_connection_closed")); ws.terminate(); taken(); error ? reject(error) : resolve();
      };
      const abort = () => finish(new SafeError("control_read_aborted"));
      const timer = setTimeout(() => finish(new SafeError("control_timeout")), 27_000);
      signal.addEventListener("abort", abort, { once: true }); if (signal.aborted) abort();
      ws.on("open", () => send(ws, { kind: "challenge", requestId, nonce, record }));
      ws.on("error", () => finish(new SafeError("coordinator_unavailable")));
      ws.on("close", () => finish(new SafeError("control_connection_closed")));
      ws.on("message", data => { void (async () => {
        const frame = decodeFrame(data); assert(++frames <= 4 && frame.requestId === requestId, "control_response_rejected");
        if (frame.kind === "error") throw new SafeError(typeof frame.error === "string" && /^[a-z_]{1,80}$/.test(frame.error) ? frame.error : "control_failed");
        if (phase === "proof") {
          assert(frame.kind === "proof" && typeof frame.signature === "string" && await verifySignature(record.publicKey, challenge(record, requestId, nonce), frame.signature), "endpoint_identity_rejected");
          signal.throwIfAborted(); phase = "job";
          send(ws, { kind: "worker.poll", requestId, workerId: config.workerId, secret: config.secret,
            status: { hostId, runtimeHash: host.adapterHash, occupied: host.ledger.attempts().filter(a => a.occupancy).length,
              pendingDelivery: Object.values(host.ledger.getMeta("worker-delivery") ?? {}).filter(Boolean).length,
              drain: host.ledger.getMeta("drain") === true, recovering: host.ledger.getMeta("recovering") === true } });
        } else if (phase === "job") {
          assert(frame.kind === "job", "control_response_rejected");
          if (frame.value === null) { finish(); return; }
          job = frame.value as ReadJob; phase = "claimed"; taken();
          running = (async () => {
            let value: unknown, error: string | undefined;
            try {
              value = await executeWorkerRead(host, config, record, job!, AbortSignal.any([signal, stop.signal]), localTest, () => new Promise((resolve, reject) => {
                claim = { resolve, reject }; send(ws, { kind: "worker.claim", requestId, jobId: job!.id, capability: job!.capability });
              }));
            } catch (e) { error = safeCode(e); }
            if (!stop.signal.aborted) {
              phase = "accepted";
              send(ws, { kind: "worker.reply", requestId, jobId: job!.id, capability: job!.capability, ...(error ? { error } : { value }) });
            }
          })().catch(error => finish(new SafeError(safeCode(error))));
        } else if (phase === "claimed") {
          assert(frame.kind === "claimed" && frame.jobId === job?.id && claim, "control_response_rejected");
          const current = claim; claim = undefined; current.resolve(frame.value as { remainingMs: number });
        } else { assert(frame.kind === "accepted" && frame.jobId === job?.id, "control_response_rejected"); finish(); }
      })().catch(error => finish(new SafeError(safeCode(error)))); });
    });
  } finally { stop.abort(); ws.terminate(); await running; }
}
export async function executeWorkerRead(host: Host, config: ReadWorkerConfig, record: EndpointRecord, job: ReadJob, signal: AbortSignal, localTest = false,
  claim?: () => Promise<{ remainingMs: number }>): Promise<unknown> {
  assert(job && typeof job === "object" && job.params && typeof job.params === "object" && !signal.aborted
    && job.workerId === config.workerId && ["history", "interactions", "receipt", "input", "answer"].includes(String(job.params.method)), "control_scope_rejected");
  const attempt = host.ledger.attempt(String(job.params.attemptId));
  assert(attempt.session && attempt.session.hostId === hostId && canonical(attempt.session) === canonical(job.params.source), "native_source_mismatch");
  const started = performance.now();
  const claimed = claim ? await claim() : await controlCall(record, { kind: "claim", workerId: config.workerId, secret: config.secret, jobId: job.id, capability: job.capability }, signal, localTest) as { remainingMs: number };
  // Subtract the full claim round trip to avoid relying on clocks shared by the hosts.
  const remainingMs = Math.floor(claimed.remainingMs - (performance.now() - started));
  assert(Number.isSafeInteger(remainingMs) && remainingMs > 0 && remainingMs <= 6000 && !signal.aborted, "control_read_aborted");
  const budget = AbortSignal.any([signal, AbortSignal.timeout(Math.min(job.params.method === "history" ? 3000 : 6000, remainingMs))]);
  if (job.params.method === "history") return host.history(attempt.id, typeof job.params.cursor === "string" ? job.params.cursor : null, Number(job.params.limit), budget);
  return host.interact(attempt.id, job.params.method as "interactions" | "receipt" | "input" | "answer", String(job.params.requestId), job.params.params as Record<string, unknown>, String(job.params.subject), budget);
}
export async function publishEndpoint(host: Host, config: ControlConfig, endpoint: string, signal?: AbortSignal): Promise<EndpointRecord> {
  const identity = await json<{ privateKey: string; publicKey: string }>(config.identityFile);
  const record: EndpointRecord = { controllerId: config.controllerId, endpoint: new URL(endpoint).origin, publicKey: identity.publicKey,
    revision: Number(host.ledger.getMeta("control-publish-revision") ?? 0) + 1, expiresAt: Date.now() + 60_000, signature: "" };
  record.signature = sign(null, Buffer.from(ordered(endpointFields(record))), createPrivateKey({ key: Buffer.from(identity.privateKey, "base64url"), format: "der", type: "pkcs8" })).toString("base64url");
  await atomicJson(config.endpointFile, record); host.ledger.setMeta("control-publish-revision", record.revision);
  const progress = host.ledger.getMeta("projection-sync-cursor") as string | null;
  let cursor: string | undefined = progress ?? undefined;
  let since = Number(host.ledger.getMeta("projection-published") ?? 0);
  const workerIds = Object.keys(config.workers ?? {}).sort();
  let workerOffset = Number(host.ledger.getMeta("worker-published-offset") ?? 0);
  if (workerOffset >= workerIds.length) workerOffset = 0;
  for (let batch = 0; batch < 100; batch++) {
    const page = host.project({ limit: 40, since, ...(cursor ? { cursor } : {}) });
    const workers = workerIds.slice(workerOffset, workerOffset + 40).map(workerId => {
      const status = host.ledger.getMeta(`control-worker:${workerId}`) as (WorkerStatus & { epoch: string; at: number }) | null;
      const online = status && status.epoch === host.ledger.getMeta("control-reader-epoch") && performance.now() - status.at < 45_000;
      return { id: workerId, hostId: config.workers[workerId]!.hostId, runtimeHash: status?.runtimeHash ?? null, state: online ? "online" : "unknown",
        occupied: status?.occupied ?? 0, pendingDelivery: status?.pendingDelivery ?? 0, drain: status?.drain ?? false, recovering: status?.recovering ?? false };
    });
    const response = await fetch(`${config.site.url}/api/service/projection`, { method: "POST", headers: { "content-type": "application/json", "OAI-Sites-Authorization": `Bearer ${config.site.authorization}`, "x-agents-service-key": config.site.serviceKey },
      body: JSON.stringify({ controllerId: config.controllerId, record, page, workers, host: { hostId, drain: host.ledger.getMeta("drain") === true, recovering: host.ledger.getMeta("recovering") === true,
        occupied: host.ledger.attempts().filter(attempt => attempt.occupancy && attempt.turn).length } }), signal: AbortSignal.any([...(signal ? [signal] : []), AbortSignal.timeout(5000)]) });
    assert(response.ok, "projection_publish_failed");
    host.ledger.atomic(() => {
      host.ledger.setMeta("projection-sync-cursor", page.cursor);
      if (!page.cursor) host.ledger.setMeta("projection-published", page.version);
      host.ledger.setMeta("worker-published-offset", workerOffset + workers.length >= workerIds.length ? 0 : workerOffset + workers.length);
    });
    workerOffset += workers.length;
    if (!page.cursor && workerOffset >= workerIds.length) break;
    cursor = page.cursor ?? undefined;
    if (!cursor) since = page.version;
    assert(batch < 99, "projection_sync_budget");
  }
  return record;
}

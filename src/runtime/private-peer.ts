import { createPrivateKey, createPublicKey, randomUUID, sign, verify, X509Certificate } from "node:crypto";
import { readFile } from "node:fs/promises";
import { createServer, createConnection, type Server } from "node:net";
import { request, Agent } from "node:https";
import { checkServerIdentity } from "node:tls";
import path from "node:path";
import type { TeamConfig } from "./contracts.js";
import { loadArtifactAccess } from "./artifact-access.js";
import { assertArtifactPath } from "./lan-store.js";
import { LanArtifactClient, type LanArtifactConnection } from "./lan-artifacts.js";
import { PeerService, parseEnvelope, receipt, type PeerIdentity, type PeerEnvelope, type PeerReceipt } from "./peer.js";
import { assert, canonical, hash, safeCode } from "./util.js";
import { hostId } from "./local.js";
import { acceptPrivateRead, openPrivateRead, PRIVATE_READ_PROTOCOL, PRIVATE_READ_REPLY_BYTES } from "./private-read.js";

const protocol = "agents-team-private-peer-v1", maximum = 48 * 1024;
export interface PrivatePeerMember extends PeerIdentity { hostId: string; publicKey: string }
export interface PrivatePeerLease {
  protocol: typeof protocol; teamId: string; members: [PrivatePeerMember, PrivatePeerMember]; issuedAt: number; expiresAt: number;
}
export interface PrivatePeerConfig { endpoints: Record<string, LanArtifactConnection>; listen: boolean; leaseMs: number; readPublicKeys?: Record<string, string> }
interface Frame { protocol: typeof protocol; lease: string; fromHost: string; nonce: string; at: number; deliveries: PeerEnvelope[]; receipts: PeerReceipt[] }
interface Reply { protocol: typeof protocol; nonce: string; requestHash: string; deliveries: PeerEnvelope[]; receipts: PeerReceipt[] }
const identity = (m: PeerIdentity): PeerIdentity => ({ projectId: m.projectId, runId: m.runId, taskId: m.taskId, attemptId: m.attemptId });
const same = (a: PeerIdentity, b: PeerIdentity) => canonical(identity(a)) === canonical(identity(b));
function publicKey(value: string) { const key = createPublicKey({ key: Buffer.from(value, "base64url"), type: "spki", format: "der" }); assert(key.asymmetricKeyType === "ed25519", "peer_key_invalid"); return key; }
function seal(value: unknown, key: string): string {
  const body = Buffer.from(canonical(value)).toString("base64url");
  return body + "." + sign(null, Buffer.from(body), createPrivateKey({ key: Buffer.from(key, "base64url"), type: "pkcs8", format: "der" })).toString("base64url");
}
function unseal<T>(token: string, key?: string): T {
  assert(typeof token === "string" && Buffer.byteLength(token) <= maximum && /^[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+$/.test(token), "peer_signature_invalid");
  const [body, signature] = token.split(".") as [string, string], bytes = Buffer.from(body, "base64url"), sig = Buffer.from(signature, "base64url");
  assert(bytes.toString("base64url") === body && sig.toString("base64url") === signature && sig.length === 64, "peer_signature_invalid");
  if (key) assert(verify(null, Buffer.from(body), publicKey(key), sig), "peer_signature_invalid");
  const value = JSON.parse(bytes.toString()) as T; assert(canonical(value) === bytes.toString(), "peer_signature_invalid"); return value;
}
function leaseValue(token: string, authority: string, teamId: string): PrivatePeerLease {
  const v = unseal<PrivatePeerLease>(token, authority);
  assert(v.protocol === protocol && v.teamId === teamId && Object.keys(v).sort().join() === "expiresAt,issuedAt,members,protocol,teamId"
    && Number.isSafeInteger(v.issuedAt) && Number.isSafeInteger(v.expiresAt) && v.issuedAt <= Date.now() + 5000
    && v.expiresAt > Date.now() && v.expiresAt - v.issuedAt >= 1000 && v.expiresAt - v.issuedAt <= 3_600_000
    && Array.isArray(v.members) && v.members.length === 2, "peer_lease_invalid");
  for (const m of v.members) {
    assert(Object.keys(m).sort().join() === "attemptId,hostId,projectId,publicKey,runId,taskId" && /^[a-f0-9]{32}$/.test(m.hostId), "peer_lease_invalid");
    publicKey(m.publicKey);
  }
  const [a, b] = v.members;
  parseEnvelope({ messageId: "lease", from: identity(a), to: identity(b), type: "message", payload: "", createdAt: Date.now() });
  assert(a.hostId !== b.hostId && a.taskId !== b.taskId, "peer_lease_invalid"); return v;
}
export function issuePrivatePeerLease(teamId: string, members: PrivatePeerLease["members"], key: string, ttl: number): string {
  assert(Number.isSafeInteger(ttl) && ttl >= 1000 && ttl <= 3_600_000, "peer_lease_invalid");
  const now = Date.now(); return seal({ protocol, teamId, members, issuedAt: now, expiresAt: now + ttl }, key);
}
export async function loadPrivatePeerConfig(config: TeamConfig): Promise<{ config: PrivatePeerConfig; binding: string } | undefined> {
  if (!config.privatePeerFile) return;
  const file = path.resolve(config.privatePeerFile), relative = path.relative(config.workspaceRoot, file);
  assert(path.isAbsolute(config.privatePeerFile) && (relative.startsWith(".." + path.sep) || relative === ".." || path.isAbsolute(relative)), "peer_config_in_workspace");
  await assertArtifactPath(file, "file"); const data = await readFile(file); assert(data.length <= 64 * 1024, "peer_config_invalid");
  const v = JSON.parse(data.toString()) as PrivatePeerConfig;
  assert(["endpoints,leaseMs,listen", "endpoints,leaseMs,listen,readPublicKeys"].includes(Object.keys(v).sort().join()) && typeof v.listen === "boolean"
    && Number.isSafeInteger(v.leaseMs) && v.leaseMs >= 1000 && v.leaseMs <= 3_600_000
    && v.endpoints && Object.keys(v.endpoints).length <= 32, "peer_config_invalid");
  for (const [host, connection] of Object.entries(v.endpoints)) {
    assert(/^[a-f0-9]{32}$/.test(host), "peer_config_invalid");
    const probe = new LanArtifactClient(connection, async () => { throw new Error("unused"); }); probe.close();
  }
  if (v.readPublicKeys !== undefined) {
    assert(v.readPublicKeys && typeof v.readPublicKeys === "object" && !Array.isArray(v.readPublicKeys) && Object.keys(v.readPublicKeys).length <= 32, "peer_config_invalid");
    for (const [host, key] of Object.entries(v.readPublicKeys)) { assert(/^[a-f0-9]{32}$/.test(host) && Object.hasOwn(v.endpoints, host), "peer_config_invalid"); publicKey(key); }
  }
  assert(await loadArtifactAccess(config), "peer_identity_required"); return { config: v, binding: hash(data) };
}
export function privatePeerPipe(host: string, stateRoot: string): string {
  assert(/^[a-f0-9]{32}$/.test(host), "peer_host_invalid");
  return process.platform === "win32" ? "\\\\.\\pipe\\agents-team-peer-" + host + "-" + hash(path.resolve(stateRoot).toLowerCase()).slice(0, 16)
    : path.join(stateRoot, "private-peer.sock");
}
export function validPrivatePeerPipe(v: unknown): v is string {
  return typeof v === "string" && (process.platform === "win32"
    ? /^\\\\\.\\pipe\\agents-team-peer-[a-f0-9]{32}-[a-f0-9]{16}$/.test(v) : path.isAbsolute(v) && path.basename(v) === "private-peer.sock");
}
/** The relay has no ledger access. The owning worker verifies every signature and lease. */
export function relayPrivatePeer(pipe: string, token: string, signal?: AbortSignal, maximumReply: number = maximum): Promise<string> {
  assert(validPrivatePeerPipe(pipe) && Buffer.byteLength(token) <= maximum, "peer_pipe_invalid");
  assert(maximumReply === maximum || maximumReply === PRIVATE_READ_REPLY_BYTES, "peer_batch_limit");
  return new Promise((resolve, reject) => {
    const socket = createConnection(pipe), budget = AbortSignal.any([AbortSignal.timeout(maximumReply === maximum ? 3000 : 4500), ...(signal ? [signal] : [])]); let reply = "";
    const abort = () => socket.destroy(new Error("peer_transport_timeout")); budget.addEventListener("abort", abort, { once: true });
    socket.setEncoding("utf8"); socket.on("connect", () => socket.write(token + "\n"));
    socket.on("data", chunk => { reply += chunk; if (Buffer.byteLength(reply) > maximumReply) socket.destroy(new Error("peer_batch_limit")); });
    socket.on("error", reject); socket.on("close", () => { budget.removeEventListener("abort", abort); if (reply.endsWith("\n")) resolve(reply.trimEnd()); else reject(new Error("peer_transport_closed")); });
  });
}
async function exchange(connection: LanArtifactConnection, token: string, signal: AbortSignal): Promise<string> {
  const endpoint = new URL(connection.endpoint), cert = new X509Certificate(connection.certificate);
  assert(hash(cert.raw) === connection.certificateSha256 && cert.checkIP(endpoint.hostname), "peer_tls_invalid");
  const agent = new Agent({ keepAlive: false, maxSockets: 1, ca: connection.caCertificate, minVersion: "TLSv1.2",
    checkServerIdentity: (host, remote) => {
      const standard = checkServerIdentity(host, remote); if (standard) return standard;
      return remote.raw && hash(remote.raw) === connection.certificateSha256 ? undefined : new Error("peer_tls_identity_mismatch");
    } });
  try { return await new Promise<string>((resolve, reject) => {
    const req = request(new URL("/v1/peer", endpoint), { agent, method: "POST", signal: AbortSignal.any([signal, AbortSignal.timeout(4000)]),
      headers: { "content-length": Buffer.byteLength(token), "content-type": "text/plain" } }, res => {
      let data = ""; res.setEncoding("utf8"); res.on("data", chunk => { data += chunk; if (Buffer.byteLength(data) > maximum) req.destroy(new Error("peer_batch_limit")); });
      res.on("error", reject); res.on("end", () => res.statusCode === 200 ? resolve(data) : reject(new Error("peer_transport_rejected")));
    }); req.on("error", reject); req.end(token);
  }); } finally { agent.destroy(); }
}

export class PrivatePeerService {
  private server?: Server;
  private timer?: NodeJS.Timeout;
  private pending: Promise<void> | undefined;
  private offset = 0;
  private readonly stop = new AbortController();
  private readonly replays = new Map<string, number>();
  private initialized?: Awaited<ReturnType<typeof loadPrivatePeerConfig>>;
  private access?: NonNullable<Awaited<ReturnType<typeof loadArtifactAccess>>>;
  constructor(readonly config: TeamConfig, readonly peer: PeerService, readonly localHostId = hostId,
    private readonly readNative?: (attemptId: string, cursor: string | null, limit: number, signal: AbortSignal) => Promise<unknown>, private readonly readRuntime?: string) {}
  async start(): Promise<void> {
    if (this.timer || this.stop.signal.aborted) return;
    this.initialized = await loadPrivatePeerConfig(this.config); if (!this.initialized) return;
    this.access = (await loadArtifactAccess(this.config))!;
    if (this.initialized.config.listen) {
      this.server = createServer(socket => {
        const stop = new AbortController();
        let token = "", handled = false; socket.setEncoding("utf8"); socket.setTimeout(4500, () => socket.destroy());
        socket.once("close", () => stop.abort());
        socket.on("error", () => {});
        socket.on("data", chunk => {
          if (handled) { socket.destroy(); return; } token += chunk;
          if (Buffer.byteLength(token) > maximum) { socket.destroy(); return; }
          if (token.endsWith("\n")) {
            handled = true; const value = token.slice(0, -1);
            void (async () => {
              const header = openPrivateRead<{ protocol: string }>(value);
              if (header.protocol !== PRIVATE_READ_PROTOCOL) return this.receive(value);
              assert(this.readNative && this.readRuntime && this.access, "private_read_unavailable");
              return acceptPrivateRead(value, this.access.config.authorityPublicKey, this.access.identity.privateKey, this.config.teamId, this.localHostId, this.readRuntime,
                attemptId => { const attempt = this.peer.ledger.attempt(attemptId); return { attempt, projectId: this.peer.ledger.run(attempt.runId).project.id }; },
                this.readNative, this.replays, stop.signal);
            })().then(reply => socket.end(reply + "\n"), () => socket.destroy());
          }
        });
      });
      this.server.maxConnections = 8;
      await new Promise<void>((resolve, reject) => { this.server!.once("error", reject); this.server!.listen(privatePeerPipe(this.localHostId, this.config.stateRoot), resolve); });
    }
    this.timer = setInterval(() => { if (this.peer.ledger.closed) { if (this.timer) clearInterval(this.timer); return; }
      if (!this.pending && !this.stop.signal.aborted) this.pending = this.pump().catch(error => {
        if (!this.peer.ledger.closed) this.peer.ledger.setMeta("private-peer-error", safeCode(error));
      }).finally(() => { this.pending = undefined; });
    }, 500); this.timer.unref();
  }
  view() { return this.access ? { protocol, publicKey: this.access.identity.publicKey, authorityPublicKey: this.access.config.authorityPublicKey } : undefined; }
  private pair(token: string): { lease: PrivatePeerLease; own: PrivatePeerMember; other: PrivatePeerMember } {
    assert(this.access, "peer_private_unavailable"); const lease = leaseValue(token, this.access.config.authorityPublicKey, this.config.teamId);
    const own = lease.members.find(m => m.hostId === this.localHostId && m.publicKey === this.access!.identity.publicKey);
    assert(own, "peer_lease_scope_rejected"); const other = lease.members.find(m => m !== own)!;
    const local = this.peer.ledger.attempts().find(a => this.peer.worker ? a.operationId === own.attemptId : a.id === own.attemptId && !a.remote);
    assert(local, "peer_lease_scope_rejected"); const scope = this.peer.context(local.id);
    assert(same(scope, own) && scope.peers.includes(other.taskId), "peer_lease_scope_rejected"); return { lease, own, other };
  }
  authorize(token: string): void {
    const pair = this.pair(token), values = this.leases().filter(value => {
      try { const old = this.pair(value); return !old.lease.members.every(m => pair.lease.members.some(current => same(m, current))); } catch { return false; }
    });
    assert(values.length < 64, "peer_lease_capacity"); values.push(token); this.peer.ledger.setMeta("private-peer-leases", values);
  }
  private leases(): string[] { const values = this.peer.ledger.getMeta("private-peer-leases"); return Array.isArray(values) ? values as string[] : []; }
  private select(own: PrivatePeerMember, other: PrivatePeerMember) {
    const rows = this.peer.records(), matching = rows.filter(r => same(r.envelope.from, own) && same(r.envelope.to, other) && r.source && !r.deliveredAt && !r.rejectedAt);
    const receipts = rows.filter(r => r.targetReceipt && same(r.envelope.from, other) && same(r.envelope.to, own)).map(r => { const v = receipt(r); delete v.coordinatorAt; return v; });
    const key = "private-peer-receipt-offset:" + own.attemptId + ":" + other.attemptId, offset = Number(this.peer.ledger.getMeta(key) ?? 0) % Math.max(receipts.length, 1);
    this.peer.ledger.setMeta(key, offset + 8 >= receipts.length ? 0 : offset + 8);
    return { deliveries: matching.slice(0, 2).map(r => r.envelope), receipts: receipts.slice(offset, offset + 8) };
  }
  private accept(batch: { deliveries: PeerEnvelope[]; receipts: PeerReceipt[] }, own: PrivatePeerMember, other: PrivatePeerMember): PeerReceipt[] {
    assert(Array.isArray(batch.deliveries) && batch.deliveries.length <= 2 && Array.isArray(batch.receipts) && batch.receipts.length <= 8, "peer_batch_limit");
    for (const v of batch.receipts) {
      const row = this.peer.record(v.key);
      assert(row?.source && same(row.envelope.from, own) && same(row.envelope.to, other) && v.coordinatorAt === undefined
        && (!!v.deliveredAt || !!v.rejectedAt), "peer_receipt_mismatch");
      this.peer.applyReceipt(v);
    }
    return batch.deliveries.map(input => {
      const envelope = parseEnvelope(input); assert(same(envelope.from, other) && same(envelope.to, own), "peer_lease_scope_rejected");
      return this.peer.receiveDelivery(envelope);
    }).map(v => { delete v.coordinatorAt; return v; });
  }
  receive(token: string): string {
    const input = unseal<Frame>(token), { own, other } = this.pair(input.lease);
    unseal(token, other.publicKey);
    assert(Object.keys(input).sort().join() === "at,deliveries,fromHost,lease,nonce,protocol,receipts" && input.protocol === protocol && input.fromHost === other.hostId
      && /^[a-f0-9-]{36}$/.test(input.nonce) && Number.isSafeInteger(input.at) && Math.abs(Date.now() - input.at) <= 30_000, "peer_frame_invalid");
    for (const [key, expiry] of this.replays) if (expiry < Date.now()) this.replays.delete(key);
    const replay = other.hostId + ":" + input.nonce; assert(!this.replays.has(replay) && this.replays.size < 2048, "peer_replay_rejected"); this.replays.set(replay, Date.now() + 60_000);
    const direct = this.accept(input, own, other), outgoing = this.select(own, other);
    const receipts = [...new Map([...direct, ...outgoing.receipts].map(v => [v.key, v])).values()].slice(0, 8);
    this.peer.ledger.setMeta("private-peer-received", { at: Date.now(), hostId: other.hostId, deliveries: input.deliveries.length });
    return seal({ protocol, nonce: input.nonce, requestHash: hash(token), deliveries: outgoing.deliveries, receipts }, this.access!.identity.privateKey);
  }
  async pump(): Promise<void> {
    if (!this.initialized || !this.access || this.stop.signal.aborted) return;
    const leases = this.leases(), selected = [...leases.slice(this.offset), ...leases.slice(0, this.offset)].slice(0, 4);
    this.offset = (this.offset + 4) % Math.max(leases.length, 1);
    for (const token of selected) {
      if (this.stop.signal.aborted) return;
      try {
        let paired: ReturnType<typeof this.pair>;
        try { paired = this.pair(token); }
        catch (error) {
          const previous = this.peer.ledger.getMeta("private-peer-link") as { state?: unknown; code?: unknown } | null;
          if (previous?.state === "retrying" && previous.code === safeCode(error)) continue;
          throw error;
        }
        const { own, other } = paired, connection = this.initialized.config.endpoints[other.hostId]; if (!connection) continue;
        const outgoing = this.select(own, other), nonce = randomUUID();
        const frame = seal({ protocol, lease: token, fromHost: own.hostId, nonce, at: Date.now(), ...outgoing }, this.access.identity.privateKey);
        const response = unseal<Reply>(await exchange(connection, frame, this.stop.signal), other.publicKey);
        assert(Object.keys(response).sort().join() === "deliveries,nonce,protocol,receipts,requestHash" && response.protocol === protocol
          && response.nonce === nonce && response.requestHash === hash(frame), "peer_response_mismatch");
        this.accept(response, own, other);
        this.peer.ledger.setMeta("private-peer-link", { hostId: other.hostId, state: "connected", at: Date.now() });
      } catch (error) { this.peer.ledger.setMeta("private-peer-link", { state: "retrying", at: Date.now(), code: safeCode(error) }); }
    }
  }
  async close(): Promise<void> {
    this.stop.abort(); if (this.timer) clearInterval(this.timer); await this.pending;
    if (this.server) await new Promise<void>(resolve => this.server!.close(() => resolve()));
  }
}

import { Agent, request } from "node:https";
import { checkServerIdentity } from "node:tls";
import { createPrivateKey, createPublicKey, sign, verify, X509Certificate } from "node:crypto";
import type { Attempt } from "./ledger.js";
import type { LanArtifactConnection } from "./lan-artifacts.js";
import { PAGE_BYTES } from "./control-protocol.js";
import { assert, canonical, hash, safeCode, id, SafeError } from "./util.js";

export const PRIVATE_READ_PROTOCOL = "agents-team-private-native-read-v1";
export const PRIVATE_READ_REPLY_BYTES = 400 * 1024;
export interface PrivateReadRequest {
  protocol: typeof PRIVATE_READ_PROTOCOL;
  teamId: string;
  projectId: string;
  runId: string;
  attemptId: string;
  workerHostId: string;
  runtimeHash: string;
  source: NonNullable<Attempt["session"]>;
  nonce: string;
  issuedAt: number;
  expiresAt: number;
  cursor: string | null;
  limit: number;
}
export function sealPrivateRead(value: unknown, privateKey: string): string {
  const body = Buffer.from(canonical(value)).toString("base64url");
  return body + "." + sign(null, Buffer.from(body), createPrivateKey({ key: Buffer.from(privateKey, "base64url"), format: "der", type: "pkcs8" })).toString("base64url");
}
export function openPrivateRead<T>(token: string, publicKey?: string): T {
  assert(typeof token === "string" && Buffer.byteLength(token) <= PRIVATE_READ_REPLY_BYTES && /^[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+$/.test(token), "private_read_signature_invalid");
  const [body, signature] = token.split(".") as [string, string], bytes = Buffer.from(body, "base64url"), sig = Buffer.from(signature, "base64url");
  assert(bytes.toString("base64url") === body && sig.toString("base64url") === signature && sig.length === 64, "private_read_signature_invalid");
  if (publicKey) {
    const key = createPublicKey({ key: Buffer.from(publicKey, "base64url"), type: "spki", format: "der" });
    assert(key.asymmetricKeyType === "ed25519" && verify(null, Buffer.from(body), key, sig), "private_read_signature_invalid");
  }
  const value = JSON.parse(bytes.toString()) as T; assert(canonical(value) === bytes.toString(), "private_read_signature_invalid"); return value;
}
export async function acceptPrivateRead(token: string, authority: string, privateKey: string, teamId: string, workerHostId: string, runtimeHash: string,
  source: (attemptId: string) => { attempt: Attempt; projectId: string }, read: (attemptId: string, cursor: string | null, limit: number, signal: AbortSignal) => Promise<unknown>,
  replays: Map<string, number>, signal: AbortSignal): Promise<string> {
  assert(Buffer.byteLength(token) <= 16 * 1024, "private_read_request_limit");
  const input = openPrivateRead<PrivateReadRequest>(token, authority), now = Date.now();
  assert(Object.keys(input).sort().join() === "attemptId,cursor,expiresAt,issuedAt,limit,nonce,projectId,protocol,runId,runtimeHash,source,teamId,workerHostId"
    && input.protocol === PRIVATE_READ_PROTOCOL && input.teamId === teamId && input.workerHostId === workerHostId
    && /^[a-f0-9]{64}$/.test(input.runtimeHash) && input.runtimeHash === runtimeHash
    && Number.isSafeInteger(input.issuedAt) && Number.isSafeInteger(input.expiresAt) && input.issuedAt <= now + 1000
    && input.expiresAt > now && input.expiresAt - input.issuedAt <= 4000 && input.expiresAt - input.issuedAt > 0
    && /^[a-f0-9-]{36}$/.test(input.nonce) && Number.isSafeInteger(input.limit) && input.limit >= 1 && input.limit <= 50
    && (input.cursor === null || typeof input.cursor === "string" && input.cursor.length <= 4096), "private_read_scope_rejected");
  const local = source(input.attemptId);
  assert(local.attempt.id === input.attemptId && local.attempt.runId === input.runId && local.projectId === input.projectId
    && local.attempt.session?.hostId === workerHostId && canonical(local.attempt.session) === canonical(input.source), "private_read_source_mismatch");
  for (const [key, expiry] of replays) if (expiry <= now) replays.delete(key);
  const replay = "native:" + input.nonce; assert(!replays.has(replay) && replays.size < 2048, "private_read_replayed");
  replays.set(replay, now + 60000);
  const budget = AbortSignal.any([signal, AbortSignal.timeout(Math.max(1, Math.min(3000, input.expiresAt - now)))]);
  budget.throwIfAborted(); const started = performance.now(); let value: unknown, error: string | undefined;
  try { value = await read(input.attemptId, input.cursor, input.limit, budget); budget.throwIfAborted(); assert(Buffer.byteLength(canonical(value)) <= PAGE_BYTES, "control_page_too_large"); }
  catch (e) { error = safeCode(e); }
  signal.throwIfAborted();
  const reply = sealPrivateRead({ protocol: PRIVATE_READ_PROTOCOL, nonce: input.nonce, requestHash: hash(token), nativeMs: performance.now() - started,
    ...(error ? { error } : { value }) }, privateKey);
  assert(Buffer.byteLength(reply) <= PRIVATE_READ_REPLY_BYTES, "control_page_too_large"); return reply;
}
export async function nativeReadViaLan(connection: LanArtifactConnection, authorityPrivateKey: string, workerPublicKey: string,
  scope: Omit<PrivateReadRequest, "protocol" | "nonce" | "issuedAt" | "expiresAt">, signal: AbortSignal): Promise<{ value: unknown; nativeMs: number; elapsedMs: number }> {
  signal.throwIfAborted(); const issuedAt = Date.now(), nonce = id(), started = performance.now();
  const token = sealPrivateRead({ ...scope, protocol: PRIVATE_READ_PROTOCOL, nonce, issuedAt, expiresAt: issuedAt + 4000 }, authorityPrivateKey);
  assert(Buffer.byteLength(token) <= 16 * 1024, "private_read_request_limit");
  const endpoint = new URL(connection.endpoint), certificate = new X509Certificate(connection.certificate);
  assert(endpoint.protocol === "https:" && hash(certificate.raw) === connection.certificateSha256 && certificate.checkIP(endpoint.hostname), "private_read_tls_invalid");
  const agent = new Agent({ keepAlive: false, maxSockets: 1, ca: connection.caCertificate, minVersion: "TLSv1.2", checkServerIdentity: (host, remote) => {
    const standard = checkServerIdentity(host, remote); if (standard) return standard;
    return remote.raw && hash(remote.raw) === connection.certificateSha256 ? undefined : new Error("private_read_tls_invalid");
  } });
  try {
    const response = await new Promise<string>((resolve, reject) => {
      const req = request(new URL("/v1/native", endpoint), { method: "POST", agent, signal: AbortSignal.any([signal, AbortSignal.timeout(4500)]),
        headers: { "content-type": "text/plain", "content-length": Buffer.byteLength(token) } }, res => {
        const chunks: Buffer[] = []; let size = 0;
        res.on("data", (chunk: Buffer) => { size += chunk.length; if (size > PRIVATE_READ_REPLY_BYTES) res.destroy(new Error("private_read_reply_limit")); else chunks.push(chunk); });
        res.on("error", reject); res.on("end", () => { if (res.statusCode !== 200) reject(new Error("private_read_transport_failed")); else resolve(Buffer.concat(chunks).toString()); });
      }); req.on("error", reject); req.end(token);
    });
    const reply = openPrivateRead<{ protocol: string; nonce: string; requestHash: string; nativeMs: number; value?: unknown; error?: string }>(response, workerPublicKey);
    assert(reply.protocol === PRIVATE_READ_PROTOCOL && reply.nonce === nonce && reply.requestHash === hash(token)
      && Number.isFinite(reply.nativeMs) && reply.nativeMs >= 0 && reply.nativeMs <= 5000
      && Object.keys(reply).sort().join() === (reply.error ? "error,nativeMs,nonce,protocol,requestHash" : "nativeMs,nonce,protocol,requestHash,value"), "private_read_response_rejected");
    signal.throwIfAborted();
    if (reply.error) { assert(/^[a-z_]{1,100}$/.test(reply.error), "private_read_response_rejected"); throw new SafeError(reply.error); }
    assert(Buffer.byteLength(canonical(reply.value)) <= PAGE_BYTES, "control_page_too_large");
    return { value: reply.value, nativeMs: reply.nativeMs, elapsedMs: performance.now() - started };
  } finally { agent.destroy(); }
}

import { createPrivateKey, createPublicKey, sign, verify } from "node:crypto";
import { safeId } from "./contracts.js";
import { assert, canonical, hash } from "./util.js";

export const ARTIFACT_PROTOCOL = "agents-team-artifact-v1";
export const ARTIFACT_CHUNK_BYTES = 8 * 1024 * 1024;
export const ARTIFACT_MAX_BYTES = 64 * 1024 ** 3;
export const ARTIFACT_METADATA_BYTES = 2 * 1024 * 1024;

export interface ArtifactScope {
  backendId: string;
  teamId: string;
  projectId: string;
  runId: string;
  attemptId: string;
  sha256: string;
  bytes: number;
  transferId: string;
}
export interface ArtifactGrant extends ArtifactScope {
  protocol: typeof ARTIFACT_PROTOCOL;
  purpose: "upload" | "download";
  issuedAt: number;
  expiresAt: number;
}
export interface ArtifactPart { index: number; bytes: number; sha256: string }
export interface ArtifactReceipt extends ArtifactScope {
  protocol: typeof ARTIFACT_PROTOCOL;
  durability: "file-sync-and-sqlite-full";
  partsSha256: string;
  committedAt: number;
}
export interface ArtifactManifest { receipt: string; parts: ArtifactPart[] }
export interface ArtifactDelegation {
  protocol: typeof ARTIFACT_PROTOCOL;
  purpose: "artifact-delegation";
  backendId: string;
  teamId: string;
  projectId: string;
  runId: string;
  attemptId: string;
  hostId: string;
  workerPublicKey: string;
  permission: "upload" | "download";
  maximumBytes: number;
  object?: ArtifactScope;
  issuedAt: number;
  expiresAt: number;
}

const scopeKeys = ["backendId", "teamId", "projectId", "runId", "attemptId", "sha256", "bytes", "transferId"];
export function artifactScope(value: unknown): ArtifactScope {
  assert(value && typeof value === "object" && !Array.isArray(value), "artifact_scope_invalid");
  const v = value as Record<string, unknown>;
  for (const key of ["backendId", "teamId", "projectId", "runId", "attemptId", "transferId"]) safeId(v[key]);
  assert(typeof v.sha256 === "string" && /^[a-f0-9]{64}$/.test(v.sha256), "artifact_hash_invalid");
  assert(Number.isSafeInteger(v.bytes) && Number(v.bytes) > 0 && Number(v.bytes) <= ARTIFACT_MAX_BYTES, "artifact_size_invalid");
  return Object.fromEntries(scopeKeys.map(k => [k, v[k]])) as unknown as ArtifactScope;
}
export function artifactIdentity(value: ArtifactScope): string { return hash(canonical(artifactScope(value))); }
export function artifactObjectKey(value: ArtifactScope): string { return hash(canonical({ teamId: value.teamId, projectId: value.projectId, sha256: value.sha256 })); }
export function expectedPartBytes(bytes: number, index: number): number {
  assert(Number.isSafeInteger(index) && index >= 0 && index < Math.ceil(bytes / ARTIFACT_CHUNK_BYTES), "artifact_part_invalid");
  return Math.min(ARTIFACT_CHUNK_BYTES, bytes - index * ARTIFACT_CHUNK_BYTES);
}
export function artifactParts(value: unknown, bytes: number, complete: boolean): ArtifactPart[] {
  assert(Array.isArray(value) && value.length <= Math.ceil(bytes / ARTIFACT_CHUNK_BYTES), "artifact_parts_invalid");
  const seen = new Set<number>();
  const parts = value.map((item: unknown) => {
    assert(item && typeof item === "object" && !Array.isArray(item), "artifact_part_invalid");
    const p = item as ArtifactPart;
    assert(Object.keys(p).sort().join() === "bytes,index,sha256" && !seen.has(p.index)
      && p.bytes === expectedPartBytes(bytes, p.index) && /^[a-f0-9]{64}$/.test(p.sha256), "artifact_part_invalid");
    seen.add(p.index);
    return { index: p.index, bytes: p.bytes, sha256: p.sha256 };
  }).sort((a, b) => a.index - b.index);
  assert(!complete || parts.length === Math.ceil(bytes / ARTIFACT_CHUNK_BYTES), "artifact_parts_incomplete");
  return parts;
}
function signed(value: object, privateKey: string): string {
  const data = Buffer.from(canonical(value));
  const key = createPrivateKey({ key: Buffer.from(privateKey, "base64url"), format: "der", type: "pkcs8" });
  assert(key.asymmetricKeyType === "ed25519", "artifact_key_invalid");
  return data.toString("base64url") + "." + sign(null, data, key).toString("base64url");
}
function verified(token: unknown, publicKey: string): Record<string, unknown> {
  assert(typeof token === "string" && token.length <= 4096 && /^[A-Za-z0-9_-]+\.[A-Za-z0-9_-]{86}$/.test(token), "artifact_signature_invalid");
  const [body, signature] = token.split(".") as [string, string];
  const data = Buffer.from(body, "base64url");
  const signatureBytes = Buffer.from(signature, "base64url");
  assert(data.toString("base64url") === body && signatureBytes.toString("base64url") === signature, "artifact_signature_invalid");
  const key = createPublicKey({ key: Buffer.from(publicKey, "base64url"), format: "der", type: "spki" });
  assert(key.asymmetricKeyType === "ed25519" && verify(null, data, key, signatureBytes), "artifact_signature_invalid");
  const value: unknown = JSON.parse(data.toString());
  assert(value && typeof value === "object" && !Array.isArray(value) && canonical(value) === data.toString(), "artifact_signature_invalid");
  return value as Record<string, unknown>;
}
export function issueArtifactGrant(scope: ArtifactScope, purpose: ArtifactGrant["purpose"], privateKey: string, ttlMs = 300_000, now = Date.now()): string {
  assert((purpose === "upload" || purpose === "download") && Number.isSafeInteger(ttlMs) && ttlMs > 0 && ttlMs <= 3_600_000, "artifact_grant_invalid");
  return signed({ ...artifactScope(scope), protocol: ARTIFACT_PROTOCOL, purpose, issuedAt: now, expiresAt: now + ttlMs }, privateKey);
}
export function verifyArtifactGrant(token: unknown, publicKey: string, backendId: string, now = Date.now()): ArtifactGrant {
  const v = verified(token, publicKey), scope = artifactScope(v);
  assert(Object.keys(v).length === scopeKeys.length + 4 && v.protocol === ARTIFACT_PROTOCOL && scope.backendId === backendId
    && (v.purpose === "upload" || v.purpose === "download") && Number.isSafeInteger(v.issuedAt) && Number.isSafeInteger(v.expiresAt)
    && Number(v.issuedAt) <= now + 5000 && Number(v.expiresAt) > now && Number(v.expiresAt) - Number(v.issuedAt) > 0
    && Number(v.expiresAt) - Number(v.issuedAt) <= 3_600_000, "artifact_grant_expired_or_invalid");
  return v as unknown as ArtifactGrant;
}
export function issueArtifactReceipt(scope: ArtifactScope, parts: ArtifactPart[], privateKey: string): string {
  const value: ArtifactReceipt = { ...artifactScope(scope), protocol: ARTIFACT_PROTOCOL, durability: "file-sync-and-sqlite-full", partsSha256: hash(canonical(artifactParts(parts, scope.bytes, true))), committedAt: Date.now() };
  return signed(value, privateKey);
}
export function verifyArtifactReceipt(token: unknown, publicKey: string, expected: ArtifactScope, parts?: ArtifactPart[]): ArtifactReceipt {
  const v = verified(token, publicKey);
  assert(Object.keys(v).length === scopeKeys.length + 4 && artifactIdentity(artifactScope(v)) === artifactIdentity(expected)
    && v.protocol === ARTIFACT_PROTOCOL && v.durability === "file-sync-and-sqlite-full"
    && typeof v.partsSha256 === "string" && /^[a-f0-9]{64}$/.test(v.partsSha256) && Number.isSafeInteger(v.committedAt)
    && Number(v.committedAt) > 0 && Number(v.committedAt) <= Date.now() + 5000, "artifact_receipt_invalid");
  if (parts) assert(v.partsSha256 === hash(canonical(artifactParts(parts, expected.bytes, true))), "artifact_receipt_parts_mismatch");
  return v as unknown as ArtifactReceipt;
}

export function issueArtifactDelegation(value: Omit<ArtifactDelegation, "protocol" | "purpose" | "issuedAt" | "expiresAt">, privateKey: string, ttlMs: number, now = Date.now()): string {
  assert(Number.isSafeInteger(ttlMs) && ttlMs > 0 && ttlMs <= 86_400_000, "artifact_delegation_invalid");
  const delegation: ArtifactDelegation = { ...value, protocol: ARTIFACT_PROTOCOL, purpose: "artifact-delegation", issuedAt: now, expiresAt: now + ttlMs };
  validateDelegation(delegation, value.backendId, now);
  return signed(delegation, privateKey);
}
function validateDelegation(value: unknown, backendId: string, now: number): ArtifactDelegation {
  assert(value && typeof value === "object" && !Array.isArray(value), "artifact_delegation_invalid");
  const d = value as ArtifactDelegation;
  for (const key of ["backendId", "teamId", "projectId", "runId", "attemptId", "hostId"] as const) safeId(d[key]);
  const keys = ["protocol", "purpose", "backendId", "teamId", "projectId", "runId", "attemptId", "hostId", "workerPublicKey", "permission", "maximumBytes", "issuedAt", "expiresAt", ...(Object.hasOwn(d, "object") ? ["object"] : [])];
  assert(Object.keys(d).sort().join() === keys.sort().join() && Object.hasOwn(d, "object") === (d.permission === "download")
    && d.protocol === ARTIFACT_PROTOCOL && d.purpose === "artifact-delegation" && d.backendId === backendId
    && (d.permission === "upload" || d.permission === "download") && Number.isSafeInteger(d.maximumBytes) && d.maximumBytes > 0 && d.maximumBytes <= ARTIFACT_MAX_BYTES
    && typeof d.workerPublicKey === "string" && /^[A-Za-z0-9_-]{1,256}$/.test(d.workerPublicKey)
    && Number.isSafeInteger(d.issuedAt) && Number.isSafeInteger(d.expiresAt) && d.issuedAt <= now + 5000 && d.expiresAt > now
    && d.expiresAt - d.issuedAt > 0 && d.expiresAt - d.issuedAt <= 86_400_000, "artifact_delegation_invalid");
  const key = createPublicKey({ key: Buffer.from(d.workerPublicKey, "base64url"), format: "der", type: "spki" }); assert(key.asymmetricKeyType === "ed25519", "artifact_key_invalid");
  if (d.permission === "download") {
    const object = artifactScope(d.object);
    assert(object.backendId === d.backendId && object.teamId === d.teamId && object.projectId === d.projectId && object.bytes <= d.maximumBytes, "artifact_delegation_invalid");
  } else assert(!d.object, "artifact_delegation_invalid");
  return d;
}
export function verifyArtifactDelegation(token: unknown, authorityPublicKey: string, backendId: string, now = Date.now()): ArtifactDelegation {
  return validateDelegation(verified(token, authorityPublicKey), backendId, now);
}
export function verifyArtifactAuthorization(grantToken: unknown, delegationToken: unknown, authorityPublicKey: string, backendId: string, now = Date.now()): { grant: ArtifactGrant; delegation?: ArtifactDelegation } {
  if (delegationToken === undefined) return { grant: verifyArtifactGrant(grantToken, authorityPublicKey, backendId, now) };
  const delegation = verifyArtifactDelegation(delegationToken, authorityPublicKey, backendId, now);
  const grant = verifyArtifactGrant(grantToken, delegation.workerPublicKey, backendId, now);
  assert(grant.purpose === delegation.permission && grant.teamId === delegation.teamId && grant.projectId === delegation.projectId
    && grant.bytes <= delegation.maximumBytes && grant.expiresAt <= delegation.expiresAt && grant.issuedAt >= delegation.issuedAt - 5000, "artifact_delegation_scope_rejected");
  if (grant.purpose === "upload") assert(grant.runId === delegation.runId && grant.attemptId === delegation.attemptId, "artifact_delegation_scope_rejected");
  else assert(delegation.object && artifactIdentity(grant) === artifactIdentity(delegation.object), "artifact_delegation_scope_rejected");
  return { grant, delegation };
}

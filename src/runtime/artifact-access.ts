import path from "node:path";
import { readFile } from "node:fs/promises";
import { createPrivateKey, createPublicKey } from "node:crypto";
import type { TeamConfig } from "./contracts.js";
import type { LanArtifactConnection } from "./lan-artifacts.js";
import { LanArtifactClient } from "./lan-artifacts.js";
import type { ExternalArtifact, ArtifactWorkerAuthorization } from "./artifact-worker.js";
import { ARTIFACT_MAX_BYTES, artifactIdentity, artifactScope, issueArtifactDelegation, verifyArtifactDelegation, verifyArtifactReceipt, type ArtifactScope } from "./artifact-protocol.js";
import { assertArtifactPath } from "./lan-store.js";
import { assert, canonical, hash, json } from "./util.js";
import { hostId } from "./local.js";

export interface ArtifactAccessConfig {
  connection: LanArtifactConnection;
  authorityPublicKey: string;
  identityFile: string;
  authorityFile?: string;
  maximumAttemptBytes: number;
  deliveryTimeoutMs: number;
}
export interface ArtifactAssignment {
  scope: Omit<ArtifactScope, "sha256" | "bytes" | "transferId">;
  workerPublicKey: string;
  maximumBytes: number;
  expiresAt: number;
  upload: string;
  downloads: Record<string, string>;
}
export interface ArtifactConfigBinding { teamId: string; files: Record<string, string> }
interface Identity { privateKey: string; publicKey: string }

export async function loadArtifactAccess(config: TeamConfig): Promise<{ config: ArtifactAccessConfig; identity: Identity; authority?: Identity; binding: ArtifactConfigBinding } | undefined> {
  if (!config.artifactBackendFile) return;
  const files: Record<string, string> = {};
  async function privateFile<T>(file: string): Promise<T> {
    assert(path.isAbsolute(file), "artifact_config_invalid");
    const relative = path.relative(config.workspaceRoot, path.resolve(file));
    assert(relative === ".." || relative.startsWith(`..${path.sep}`) || path.isAbsolute(relative), "artifact_identity_in_workspace");
    await assertArtifactPath(file, "file");
    const data = await readFile(file); assert(data.length <= 64 * 1024, "artifact_config_invalid");
    files[path.resolve(file)] = hash(data); return JSON.parse(data.toString()) as T;
  }
  const access = await privateFile<ArtifactAccessConfig>(config.artifactBackendFile);
  assert(access && Number.isSafeInteger(access.maximumAttemptBytes) && access.maximumAttemptBytes > 0 && access.maximumAttemptBytes <= ARTIFACT_MAX_BYTES
    && Number.isSafeInteger(access.deliveryTimeoutMs) && access.deliveryTimeoutMs >= 1000 && access.deliveryTimeoutMs <= 6 * 3_600_000, "artifact_config_invalid");
  const probe = new LanArtifactClient(access.connection, async () => { throw new Error("unused"); }); probe.close();
  const publicKey = createPublicKey({ key: Buffer.from(access.authorityPublicKey, "base64url"), format: "der", type: "spki" });
  assert(publicKey.asymmetricKeyType === "ed25519", "artifact_key_invalid");
  async function identity(file: string): Promise<Identity> {
    const key = await privateFile<Identity>(file);
    const privateKey = createPrivateKey({ key: Buffer.from(key.privateKey, "base64url"), format: "der", type: "pkcs8" });
    assert(privateKey.asymmetricKeyType === "ed25519" && createPublicKey(privateKey).export({ format: "der", type: "spki" }).toString("base64url") === key.publicKey, "artifact_key_invalid");
    return key;
  }
  const worker = await identity(access.identityFile), authority = access.authorityFile ? await identity(access.authorityFile) : undefined;
  assert(!authority || authority.publicKey === access.authorityPublicKey, "artifact_authority_mismatch");
  return { config: access, identity: worker, ...(authority ? { authority } : {}), binding: { teamId: config.teamId, files } };
}

export async function checkArtifactBinding(config: TeamConfig, expected: ArtifactConfigBinding | undefined): Promise<ArtifactConfigBinding | undefined> {
  const access = await loadArtifactAccess(config);
  assert(canonical(access?.binding ?? null) === canonical(expected ?? null), "locked_artifact_identity_changed");
  return access?.binding;
}

export async function issueArtifactAssignment(config: TeamConfig, scope: ArtifactAssignment["scope"], workerPublicKey: string, workerHostId: string,
  maximumBytes: number, inputs: { destination: string; external: ExternalArtifact }[]): Promise<ArtifactAssignment> {
  const access = await loadArtifactAccess(config); assert(access?.authority, "artifact_authority_required");
  assert(scope.backendId === access.config.connection.backendId && scope.teamId === config.teamId && maximumBytes <= access.config.maximumAttemptBytes, "artifact_estimate_exceeded");
  const ttl = access.config.deliveryTimeoutMs + config.maxTurnMs! + 60_000;
  assert(ttl <= 86_400_000, "artifact_delegation_invalid");
  const common = { ...scope, hostId: workerHostId, workerPublicKey, maximumBytes };
  const downloads: Record<string, string> = {};
  for (const input of inputs) {
    const object = artifactScope(input.external.scope); verifyArtifactReceipt(input.external.receipt, access.config.connection.receiptPublicKey, object);
    assert(object.backendId === scope.backendId && object.teamId === scope.teamId && object.projectId === scope.projectId, "artifact_input_scope_rejected");
    downloads[input.destination] = issueArtifactDelegation({ ...common, maximumBytes: object.bytes, permission: "download", object }, access.authority.privateKey, ttl);
  }
  return { scope, workerPublicKey, maximumBytes, expiresAt: Date.now() + ttl, downloads,
    upload: issueArtifactDelegation({ ...common, permission: "upload" }, access.authority.privateKey, ttl) };
}

export async function artifactAuthorization(config: TeamConfig, assignment: ArtifactAssignment, purpose: "upload" | "download", destination?: string,
  external?: ExternalArtifact): Promise<{ connection: LanArtifactConnection; authorization: ArtifactWorkerAuthorization }> {
  const access = await loadArtifactAccess(config); assert(access && assignment.workerPublicKey === access.identity.publicKey, "artifact_worker_identity_mismatch");
  const token = purpose === "upload" ? assignment.upload : assignment.downloads[destination!];
  assert(typeof token === "string", "artifact_delegation_missing");
  const delegation = verifyArtifactDelegation(token, access.config.authorityPublicKey, access.config.connection.backendId);
  assert(delegation.permission === purpose && delegation.workerPublicKey === access.identity.publicKey
    && delegation.hostId === hostId
    && Object.entries(assignment.scope).every(([key, value]) => delegation[key as keyof typeof delegation] === value)
    && (purpose !== "upload" || delegation.maximumBytes === assignment.maximumBytes)
    && (purpose !== "download" || external && delegation.object && artifactIdentity(delegation.object) === artifactIdentity(external.scope)), "artifact_delegation_scope_rejected");
  return { connection: access.config.connection, authorization: { authorityPublicKey: access.config.authorityPublicKey,
    privateKey: access.identity.privateKey, delegation: token, expiresAt: delegation.expiresAt } };
}

export async function artifactAssignment(root: string, operationId: string): Promise<ArtifactAssignment | undefined> {
  try { return await json<ArtifactAssignment>(artifactAssignmentFile(root, operationId)); }
  catch (error) { if ((error as NodeJS.ErrnoException).code === "ENOENT") return; throw error; }
}
export function artifactAssignmentFile(root: string, operationId: string): string { return path.join(root, "artifact-assignments", `${hash(operationId)}.json`); }

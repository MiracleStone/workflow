import { createReadStream } from "node:fs";
import { createHash } from "node:crypto";
import { lstat } from "node:fs/promises";
import { StringDecoder } from "node:string_decoder";
import { createInterface } from "node:readline";
import { pathToFileURL } from "node:url";
import path from "node:path";
import { LanArtifactClient, type LanArtifactConnection } from "./lan-artifacts.js";
import { artifactIdentity, artifactScope, issueArtifactGrant, verifyArtifactAuthorization, verifyArtifactReceipt, type ArtifactScope } from "./artifact-protocol.js";
import { assertArtifactPath } from "./lan-store.js";
import { assert, atomicJson, canonical, hash, safeCode } from "./util.js";

export interface ExternalArtifact { scope: ArtifactScope; receipt: string }
export interface ArtifactWorkerAuthorization { authorityPublicKey: string; privateKey: string; delegation: string; expiresAt: number }
export type ArtifactJobInput = {
  connection: LanArtifactConnection;
  authorization: ArtifactWorkerAuthorization;
} & ({ method: "upload"; file: string; scope: Omit<ArtifactScope, "sha256" | "bytes" | "transferId">; maximumBytes: number; acceptance: { sha256?: string; contains?: string } }
  | { method: "download"; file: string; external: ExternalArtifact });
export type ArtifactJob = ArtifactJobInput & { resultFile: string };
export interface ArtifactJobResult {
  external: ExternalArtifact;
  bytes: number;
  sha256: string;
  verified: boolean;
  transferredBytes: number;
  resumedBytes: number;
  elapsedMs: number;
}
export async function performArtifactJob(job: ArtifactJob, progress: (value: { method: string; bytes: number; total: number }) => void, signal?: AbortSignal): Promise<ArtifactJobResult> {
  assert(job && (job.method === "upload" || job.method === "download") && path.isAbsolute(job.file) && path.isAbsolute(job.resultFile), "artifact_job_invalid");
  let lastProgress = 0;
  const authorize = async (purpose: "upload" | "download", scope: ArtifactScope) => {
    const now = Date.now(), remaining = job.authorization.expiresAt - now; assert(remaining > 0, "artifact_delegation_expired");
    const grant = issueArtifactGrant(scope, purpose, job.authorization.privateKey, Math.min(300_000, remaining), now);
    verifyArtifactAuthorization(grant, job.authorization.delegation, job.authorization.authorityPublicKey, job.connection.backendId);
    return { grant, delegation: job.authorization.delegation };
  };
  const client = new LanArtifactClient(job.connection, authorize);
  try {
    let scope: ArtifactScope;
    let verified = true;
    if (job.method === "upload") {
      assert(Number.isSafeInteger(job.maximumBytes) && job.maximumBytes > 0 && job.maximumBytes <= 64 * 1024 ** 3, "artifact_size_invalid");
      await assertArtifactPath(job.file, "file"); const before = await lstat(job.file);
      assert(before.size > 0 && before.size <= job.maximumBytes, "artifact_estimate_exceeded");
      assert(!job.acceptance.contains || job.acceptance.contains.length < 32768, "artifact_acceptance_invalid");
      const digest = createHash("sha256"), decoder = new StringDecoder("utf8"); let bytes = 0, tail = "", found = false;
      for await (const value of createReadStream(job.file, { highWaterMark: 1024 * 1024, ...(signal ? { signal } : {}) })) {
        const data = value as Buffer; bytes += data.length; assert(bytes <= job.maximumBytes, "artifact_estimate_exceeded"); digest.update(data);
        if (job.acceptance.contains && !found) { const text = tail + decoder.write(data); found = text.includes(job.acceptance.contains); tail = text.slice(-job.acceptance.contains.length); }
      }
      if (job.acceptance.contains && !found) found = (tail + decoder.end()).includes(job.acceptance.contains);
      const after = await lstat(job.file); assert(before.ino === after.ino && before.mtimeMs === after.mtimeMs && before.size === after.size && bytes === before.size, "artifact_source_changed");
      const sha256 = digest.digest("hex"), identity = { ...job.scope, sha256, bytes };
      scope = artifactScope({ ...identity, transferId: hash(canonical(identity)) });
      verified = !!(job.acceptance.sha256 || job.acceptance.contains) && (!job.acceptance.sha256 || job.acceptance.sha256 === sha256) && (!job.acceptance.contains || found);
    } else {
      scope = artifactScope(job.external.scope);
      verifyArtifactReceipt(job.external.receipt, job.connection.receiptPublicKey, scope);
    }
    const onPart = (part: { part: number }) => { if (!lastProgress || performance.now() - lastProgress > 500) { lastProgress = performance.now(); progress({ method: job.method, bytes: Math.min(scope.bytes, (part.part + 1) * 8 * 1024 ** 2), total: scope.bytes }); } };
    const options = { ...(signal ? { signal } : {}), onPart };
    const transfer = job.method === "upload" ? await client.upload(job.file, scope, options) : await client.download(job.file, scope, options);
    const result = { external: { scope, receipt: transfer.manifest.receipt }, bytes: scope.bytes, sha256: scope.sha256, verified,
      transferredBytes: job.method === "upload" ? transfer.uploadedBytes : transfer.downloadedBytes, resumedBytes: transfer.resumedBytes, elapsedMs: transfer.elapsedMs };
    await atomicJson(job.resultFile, result); return result;
  } finally { client.close(); }
}
async function main() {
  let received = false;
  const lines = createInterface({ input: process.stdin });
  for await (const line of lines) {
    assert(!received && Buffer.byteLength(line) <= 64 * 1024, "artifact_job_invalid"); received = true;
    const value = JSON.parse(line) as { id: string; job: ArtifactJob }; assert(typeof value.id === "string" && /^[a-f0-9-]{36}$/.test(value.id), "artifact_job_invalid");
    try {
      const result = await performArtifactJob(value.job, progress => process.stdout.write(canonical({ id: value.id, progress }) + "\n"));
      await new Promise<void>(resolve => process.stdout.write(canonical({ id: value.id, result }) + "\n", () => resolve()));
    } catch (error) { await new Promise<void>(resolve => process.stdout.write(canonical({ id: value.id, error: safeCode(error) }) + "\n", () => resolve())); process.exitCode = 1; }
    lines.close(); break;
  }
}
if (process.argv[1] && import.meta.url === pathToFileURL(path.resolve(process.argv[1])).href) await main().catch(error => { process.stderr.write(JSON.stringify({ error: safeCode(error) }) + "\n"); process.exitCode = 1; });

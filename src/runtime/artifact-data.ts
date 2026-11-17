import path from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";
import { createRequire } from "node:module";
import type { TeamConfig } from "./contracts.js";
import type { Attempt, Ledger } from "./ledger.js";
import type { ArtifactJobInput, ArtifactJobResult } from "./artifact-worker.js";
import { artifactIdentity, artifactScope, verifyArtifactReceipt } from "./artifact-protocol.js";
import { launchOwned } from "./process.js";
import { observe } from "./observation.js";
import { assert, canonical, SafeError, sleep } from "./util.js";
import type { Observation } from "./admission.js";

export async function artifactDataJob(config: TeamConfig, ledger: Ledger, source: Attempt, job: ArtifactJobInput,
  options: { signal?: AbortSignal; timeoutMs: number; onProgress?: (value: { method: string; bytes: number; total: number }) => void; observation?: () => Promise<Observation> }): Promise<ArtifactJobResult> {
  assert(Number.isSafeInteger(options.timeoutMs) && options.timeoutMs >= 1000 && options.timeoutMs <= 6 * 3_600_000, "artifact_timeout_invalid");
  const budget = AbortSignal.any([...(options.signal ? [options.signal] : []), AbortSignal.timeout(options.timeoutMs)]);
  let reader;
  for (;;) {
    assert(!budget.aborted, "artifact_aborted");
    try {
      const snapshot = await (options.observation?.() ?? observe(config, ledger)); assert(!budget.aborted, "artifact_aborted");
      reader = ledger.reserveReader(source, config, snapshot, "artifact-data"); break;
    }
    catch (error) { assert(error instanceof SafeError && ["reader_resources_unavailable", "reader_capacity"].includes(error.code), error instanceof SafeError ? error.code : "artifact_admission_failed"); await sleep(250, budget); }
  }
  const directory = path.join(config.stateRoot, "reads", reader.id), resultFile = path.join(directory, "artifact-result.json");
  let owned: Awaited<ReturnType<typeof launchOwned>> | undefined;
  const abort = () => { void owned?.stop().catch(() => {}); }; budget.addEventListener("abort", abort, { once: true });
  try {
    const sourceRuntime = import.meta.url.endsWith(".ts");
    const args = sourceRuntime ? ["--import", pathToFileURL(createRequire(import.meta.url).resolve("tsx")).href, fileURLToPath(new URL("./artifact-worker.ts", import.meta.url))]
      : [fileURLToPath(new URL("./artifact-worker.js", import.meta.url))];
    owned = await launchOwned({ executable: process.execPath, args, cwd: config.stateRoot,
      directory, token: reader.token, env: Object.fromEntries(["SystemRoot", "WINDIR", "TEMP", "TMP", "PATH", "USERDOMAIN", "USERNAME"].filter(key => process.env[key] !== undefined).map(key => [key, process.env[key]!])) });
    await owned.birth; assert(!budget.aborted, "artifact_aborted");
    const child = owned.child;
    const result = await new Promise<ArtifactJobResult>((resolve, reject) => {
      let buffer = Buffer.alloc(0), done = false;
      const finish = (error?: Error, result?: ArtifactJobResult) => { if (done) return; done = true; budget.removeEventListener("abort", cancelled); child.stdout.removeListener("data", data); child.removeListener("close", closed); child.removeListener("error", failed); child.stdin.removeListener("error", failed); if (error) reject(error); else resolve(result!); };
      const cancelled = () => finish(new SafeError("artifact_aborted"));
      const closed = () => finish(new SafeError("artifact_worker_closed"));
      const failed = () => finish(new SafeError("artifact_worker_transport_failed"));
      const data = (chunk: Buffer) => {
        try {
          assert(buffer.length + chunk.length <= 64 * 1024, "artifact_worker_frame_limit"); buffer = Buffer.concat([buffer, chunk]);
          for (;;) {
            const end = buffer.indexOf(10); if (end < 0) break;
            const frame = JSON.parse(buffer.subarray(0, end).toString()); buffer = buffer.subarray(end + 1); assert(frame.id === reader.id, "artifact_worker_identity_mismatch");
            if (frame.error) { assert(typeof frame.error === "string" && /^[a-z_]{1,100}$/.test(frame.error), "artifact_worker_invalid"); throw new SafeError(frame.error); }
            if (frame.result) {
              const r = frame.result as ArtifactJobResult, scope = artifactScope(r.external?.scope);
              verifyArtifactReceipt(r.external.receipt, job.connection.receiptPublicKey, scope);
              assert(scope.backendId === job.connection.backendId && r.sha256 === scope.sha256 && r.bytes === scope.bytes && typeof r.verified === "boolean"
                && Number.isSafeInteger(r.transferredBytes) && r.transferredBytes >= 0 && Number.isSafeInteger(r.resumedBytes) && r.resumedBytes >= 0
                && r.transferredBytes + r.resumedBytes === scope.bytes && Number.isFinite(r.elapsedMs) && r.elapsedMs >= 0, "artifact_worker_invalid");
              if (job.method === "download") assert(artifactIdentity(scope) === artifactIdentity(job.external.scope), "artifact_worker_identity_mismatch");
              else assert(Object.entries(job.scope).every(([key, value]) => scope[key as keyof typeof scope] === value) && scope.bytes <= job.maximumBytes, "artifact_worker_identity_mismatch");
              finish(undefined, r); return;
            }
            const p = frame.progress; assert(p && ["upload", "download"].includes(p.method) && Number.isSafeInteger(p.bytes) && Number.isSafeInteger(p.total) && p.bytes >= 0 && p.bytes <= p.total && p.total <= 64 * 1024 ** 3, "artifact_worker_invalid"); options.onProgress?.(p);
          }
        } catch (error) { finish(error instanceof SafeError ? error : new SafeError("artifact_worker_invalid")); }
      };
      budget.addEventListener("abort", cancelled, { once: true }); child.stdout.on("data", data); child.once("close", closed); child.once("error", failed); child.stdin.once("error", failed);
      child.stdin.write(canonical({ id: reader.id, job: { ...job, resultFile } }) + "\n");
    });
    assert(!budget.aborted, "artifact_aborted"); return result;
  } finally {
    budget.removeEventListener("abort", abort);
    if (owned) ledger.releaseReader(reader, await owned.stop());
    else {
      const { inspectJob } = await import("./process.js"); const state = await inspectJob(reader.token, directory); assert(state === "empty" || state === "absent", "artifact_worker_exit_uncertain");
      ledger.releaseReader(reader, { token: reader.token, jobName: `Local\\AgentsTeam-${reader.token}`, kind: state === "empty" ? "empty-job" : "absent-job", at: new Date().toISOString() });
    }
  }
}

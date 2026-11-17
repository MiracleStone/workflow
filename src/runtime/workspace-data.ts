import path from "node:path";
import { createRequire } from "node:module";
import { fileURLToPath, pathToFileURL } from "node:url";
import type { TeamConfig } from "./contracts.js";
import type { Attempt, Ledger, Reader } from "./ledger.js";
import type { WorkspaceJob } from "./workspace-worker.js";
import { launchOwned, inspectJob } from "./process.js";
import { closedCommandEnvironment } from "./commands.js";
import { observe } from "./observation.js";
import { assert, canonical, SafeError, sleep } from "./util.js";
import type { Observation } from "./admission.js";

export async function workspaceDataJob(config: TeamConfig, ledger: Ledger, attempt: Attempt, job: Omit<WorkspaceJob, "hooks" | "resultFile">,
  signal?: AbortSignal, observation: () => Promise<Observation> = () => observe(config, ledger)): Promise<{ bytes: number; files: number; revision: string; recipeHash: string; contentHash: string; lfsBytes: number }> {
  const budget = AbortSignal.any([AbortSignal.timeout(30 * 60_000), ...(signal ? [signal] : [])]); let reader: Reader;
  for (;;) {
    assert(!budget.aborted, "workspace_aborted");
    try { reader = ledger.reserveReader(attempt, config, await observation(), "workspace-data"); break; }
    catch (error) { if (!(error instanceof SafeError) || !["reader_resources_unavailable", "reader_capacity"].includes(error.code)) throw error; await sleep(250, budget); }
  }
  const directory = path.join(config.stateRoot, "reads", reader.id);
  let owned: Awaited<ReturnType<typeof launchOwned>> | undefined;
  const abort = () => { void owned?.stop().catch(() => {}); }; budget.addEventListener("abort", abort, { once: true });
  try {
    const args = import.meta.url.endsWith(".ts") ? ["--import", pathToFileURL(createRequire(import.meta.url).resolve("tsx")).href, fileURLToPath(new URL("./workspace-worker.ts", import.meta.url))]
      : [fileURLToPath(new URL("./workspace-worker.js", import.meta.url))];
    owned = await launchOwned({ executable: process.execPath, args, cwd: config.stateRoot, directory, token: reader.token, env: closedCommandEnvironment() });
    await owned.birth; assert(!budget.aborted, "workspace_aborted");
    const child = owned.child, input = canonical({ id: reader.id, job: { ...job, hooks: path.join(directory, "disabled-hooks"), resultFile: path.join(directory, "workspace-result.json") } });
    assert(Buffer.byteLength(input) <= 64 * 1024, "workspace_job_invalid");
    const result = await new Promise<Awaited<ReturnType<typeof import("./workspace-worker.js").performWorkspaceJob>>>((resolve, reject) => {
      let buffer = ""; let done = false;
      const cleanup = () => { budget.removeEventListener("abort", cancelled); child.stdout.removeListener("data", data); child.removeListener("close", closed); child.removeListener("error", failed); child.stdin.removeListener("error", failed); };
      const finish = (error?: Error, value?: Awaited<ReturnType<typeof import("./workspace-worker.js").performWorkspaceJob>>) => { if (done) return; done = true; cleanup(); if (error) reject(error); else resolve(value!); };
      const cancelled = () => finish(new SafeError("workspace_aborted")), closed = () => finish(new SafeError("workspace_worker_closed")), failed = () => finish(new SafeError("workspace_transport_failed"));
      const data = (chunk: Buffer) => {
        try {
          buffer += chunk.toString(); assert(Buffer.byteLength(buffer) <= 16 * 1024, "workspace_frame_limit");
          if (!buffer.endsWith("\n")) return;
          const frame = JSON.parse(buffer); assert(frame.id === reader.id, "workspace_worker_mismatch");
          if (frame.error) { assert(typeof frame.error === "string" && /^[a-z_]{1,100}$/.test(frame.error), "workspace_worker_invalid"); throw new SafeError(frame.error); }
          const r = frame.result;
          assert(r && r.revision === job.revision && /^[a-f0-9]{64}$/.test(r.recipeHash) && /^[a-f0-9]{64}$/.test(r.contentHash)
            && Number.isSafeInteger(r.bytes) && r.bytes >= 0 && r.bytes <= job.maximumBytes && Number.isSafeInteger(r.files) && r.files >= 0 && r.files <= 100_000
            && Number.isSafeInteger(r.lfsBytes) && r.lfsBytes >= 0 && r.lfsBytes <= r.bytes, "workspace_worker_invalid");
          finish(undefined, r);
        } catch (error) { finish(error instanceof SafeError ? error : new SafeError("workspace_worker_invalid")); }
      };
      budget.addEventListener("abort", cancelled, { once: true }); child.stdout.on("data", data); child.once("close", closed); child.once("error", failed); child.stdin.once("error", failed);
      child.stdin.write(input + "\n");
    });
    assert(!budget.aborted, "workspace_aborted"); return result;
  } finally {
    budget.removeEventListener("abort", abort);
    if (owned) ledger.releaseReader(reader, await owned.stop());
    else {
      const state = await inspectJob(reader.token, directory); assert(state === "empty" || state === "absent", "workspace_exit_uncertain");
      ledger.releaseReader(reader, { token: reader.token, jobName: "Local\\AgentsTeam-" + reader.token, kind: state === "empty" ? "empty-job" : "absent-job", at: new Date().toISOString() });
    }
  }
}

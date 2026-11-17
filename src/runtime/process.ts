import { spawn, type ChildProcessWithoutNullStreams } from "node:child_process";
import { access, mkdir } from "node:fs/promises";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { assert, json, SafeError, sleep } from "./util.js";

export interface Birth {
  token: string;
  jobName: string;
  pid: number;
  creationTime: string;
  supervisorPid: number;
  atomicJobList: true;
}
export interface ExitProof {
  token: string;
  jobName: string;
  kind: "empty-job" | "absent-job";
  exitCode?: number;
  at: string;
}
export interface OwnedProcess {
  child: ChildProcessWithoutNullStreams;
  token: string;
  directory: string;
  birth: Promise<Birth>;
  exited: Promise<ExitProof>;
  stop(): Promise<ExitProof>;
}
const native = fileURLToPath(
  new URL("../../native/bin/Release/net10.0/Supervisor.exe", import.meta.url),
);
function mapping(value: unknown): asserts value is Record<string, unknown> {
  assert(
    value && typeof value === "object" && !Array.isArray(value),
    "invalid_process_receipt",
  );
}
function validDate(value: unknown): value is string {
  return typeof value === "string" && Number.isFinite(Date.parse(value));
}
function jobName(token: string) {
  return `Local\\AgentsTeam-${token}`;
}
export function parseBirth(value: unknown, token: string): Birth {
  mapping(value);
  assert(
    value.token === token &&
      value.jobName === jobName(token) &&
      value.atomicJobList === true,
    "birth_mismatch",
  );
  assert(
    Number.isSafeInteger(value.pid) &&
      Number(value.pid) > 0 &&
      Number.isSafeInteger(value.supervisorPid) &&
      Number(value.supervisorPid) > 0 &&
      validDate(value.creationTime),
    "invalid_birth_identity",
  );
  return {
    token,
    jobName: jobName(token),
    atomicJobList: true,
    pid: Number(value.pid),
    supervisorPid: Number(value.supervisorPid),
    creationTime: value.creationTime,
  };
}
export function parseExit(value: unknown, token: string): ExitProof {
  mapping(value);
  assert(
    value.token === token &&
      value.jobName === jobName(token) &&
      value.kind === "empty-job" &&
      validDate(value.at),
    "exit_mismatch",
  );
  assert(
    Number.isSafeInteger(value.exitCode) && Number(value.exitCode) >= 0,
    "invalid_exit_code",
  );
  return {
    token,
    jobName: jobName(token),
    kind: "empty-job",
    at: value.at,
    exitCode: Number(value.exitCode),
  };
}
export async function nativeReady(): Promise<void> {
  assert(process.platform === "win32", "platform_unsupported");
  try {
    await access(native);
  } catch {
    throw new SafeError("native_build_required");
  }
}
export async function inventoryDirectory(
  directory: string,
  limit = 100000,
): Promise<{ bytes: number; entries: number }> {
  assert(path.isAbsolute(directory) && Number.isInteger(limit) && limit > 0 && limit <= 100000, "invalid_inventory_request");
  return collectInventory(["inventory", directory, String(limit)], "inventory", limit);
}
export async function inventoryMaintenanceDirectories(
  directories: readonly [string, string],
): Promise<{ bytes: number; entries: number }> {
  assert(directories.every(directory => path.isAbsolute(directory)), "invalid_inventory_request");
  return collectInventory(["maintenance-inventory", ...directories], "maintenance-inventory", 262144);
}
export async function inventoryRetainedDirectories(
  directories: readonly [string, string],
): Promise<{ bytes: number; entries: number }> {
  assert(directories.every(directory => path.isAbsolute(directory)), "invalid_inventory_request");
  return collectInventory(["retained-inventory", ...directories], "retained-inventory", 1048576, 15000);
}
async function collectInventory(
  args: string[], kind: string, limit: number, timeoutMs = 5000,
): Promise<{ bytes: number; entries: number }> {
  await nativeReady();
  return await new Promise((resolve, reject) => {
    const child = spawn(native, args, {
      windowsHide: true, stdio: ["ignore", "pipe", "ignore"],
    });
    let data = "", failure: SafeError | undefined;
    const stop = (code: string) => { if (!failure) { failure = new SafeError(code); child.kill(); } };
    const timer = setTimeout(() => stop("inventory_timeout"), timeoutMs);
    child.stdout.on("data", (chunk: Buffer) => {
      if (failure) return;
      if (Buffer.byteLength(data) + chunk.length > 1024) stop("inventory_response_limit");
      else data += chunk.toString();
    });
    child.once("error", () => { failure ??= new SafeError("inventory_unavailable"); });
    child.once("close", code => {
      clearTimeout(timer);
      if (failure) { reject(failure); return; }
      try {
        const value: unknown = JSON.parse(data); mapping(value);
        if (code !== 0 && value.kind === "inventory-error" && ["inventory_limit", "inventory_reparse"].includes(String(value.code))) {
          reject(new SafeError(String(value.code))); return;
        }
        assert(code === 0 && value.kind === kind && Number.isSafeInteger(value.bytes) && Number(value.bytes) >= 0
          && Number.isSafeInteger(value.entries) && Number(value.entries) >= 0 && Number(value.entries) <= limit, "invalid_inventory_response");
        resolve({ bytes: Number(value.bytes), entries: Number(value.entries) });
      } catch { reject(new SafeError("inventory_unavailable")); }
    });
  });
}
export async function acquireHostLock(machineId: string): Promise<() => void> {
  await nativeReady();
  assert(/^[a-f0-9]{32}$/.test(machineId), "invalid_machine_id");
  const child = spawn(native, ["host-lock", machineId], {
    windowsHide: true,
    stdio: "pipe",
  });
  child.stderr.resume();
  await new Promise<void>((resolve, reject) => {
    let data = "";
    const timer = setTimeout(() => {
      child.stdin.destroy();
      reject(new SafeError("host_owner_unavailable"));
    }, 5000);
    child.once("error", () => {
      clearTimeout(timer);
      reject(new SafeError("host_owner_unavailable"));
    });
    child.once("exit", () => {
      clearTimeout(timer);
      reject(new SafeError("host_already_owned"));
    });
    child.stdout.on("data", (chunk: Buffer) => {
      if (data.length + chunk.length > 64) {
        child.stdin.destroy();
        clearTimeout(timer);
        reject(new SafeError("host_owner_invalid"));
        return;
      }
      data += chunk.toString();
      if (data === "owned\r\n" || data === "owned\n") {
        clearTimeout(timer);
        resolve();
      }
    });
  });
  return () => child.stdin.destroy();
}
export async function observeJob(
  token: string,
): Promise<{ memoryBytes: number; cpu100ns: number } | null> {
  assert(/^[a-f0-9-]{36}$/.test(token), "invalid_owner_token");
  return await new Promise((resolve) => {
    const child = spawn(native, ["observe", jobName(token)], {
      windowsHide: true,
    });
    let data = "";
    const timer = setTimeout(() => {
      child.kill();
      resolve(null);
    }, 5000);
    child.stdout.on("data", (chunk: Buffer) => {
      if (Buffer.byteLength(data) + chunk.length > 4096) {
        child.kill();
        resolve(null);
      } else data += chunk.toString();
    });
    child.once("error", () => {
      clearTimeout(timer);
      resolve(null);
    });
    child.once("close", () => {
      clearTimeout(timer);
      try {
        const value: unknown = JSON.parse(data);
        mapping(value);
        assert(
          value.kind === "observation" &&
            typeof value.memoryBytes === "number" &&
            value.memoryBytes >= 0 &&
            typeof value.cpu100ns === "number" &&
            value.cpu100ns >= 0,
          "invalid_observation",
        );
        resolve({ memoryBytes: value.memoryBytes, cpu100ns: value.cpu100ns });
      } catch {
        resolve(null);
      }
    });
  });
}
export async function inspectJob(
  token: string,
  fenceDirectory?: string,
): Promise<"empty" | "absent" | "active" | "uncertain"> {
  assert(/^[a-f0-9-]{36}$/.test(token), "invalid_owner_token");
  await nativeReady();
  return await new Promise((resolve) => {
    const child = spawn(
      native,
      fenceDirectory
        ? ["fence", fenceDirectory, token]
        : ["inspect", jobName(token)],
      { windowsHide: true },
    );
    let data = "";
    const timer = setTimeout(() => {
      child.kill();
      resolve("uncertain");
    }, 5000);
    child.stdout.on("data", (chunk: Buffer) => {
      if (Buffer.byteLength(data) + chunk.length <= 4096)
        data += chunk.toString();
      else {
        child.kill();
        resolve("uncertain");
      }
    });
    child.on("error", () => {
      clearTimeout(timer);
      resolve("uncertain");
    });
    child.on("exit", () => {
      clearTimeout(timer);
      try {
        const result: unknown = JSON.parse(data);
        mapping(result);
        assert(
          ["empty", "absent", "active"].includes(String(result.kind)),
          "invalid_inspect",
        );
        if (result.kind !== "absent")
          assert(
            Number.isSafeInteger(result.active) && Number(result.active) >= 0,
            "invalid_job_count",
          );
        else assert(result.error === 2, "invalid_absence");
        resolve(result.kind as "empty" | "absent" | "active");
      } catch {
        resolve("uncertain");
      }
    });
  });
}
export async function launchOwned(options: {
  executable: string;
  args: string[];
  cwd: string;
  directory: string;
  token: string;
  env?: NodeJS.ProcessEnv;
  signal?: AbortSignal;
}): Promise<OwnedProcess> {
  await nativeReady();
  await mkdir(options.directory, { recursive: true });
  assert(!options.signal?.aborted, "cancelled");
  const child = spawn(
    native,
    [
      options.directory,
      options.token,
      options.cwd,
      options.executable,
      ...options.args,
    ],
    {
      windowsHide: true,
      stdio: "pipe",
      ...(options.env ? { env: options.env } : {}),
    },
  );
  child.stderr.resume();
  let exitError: Error | undefined;
  const closed = new Promise<void>((resolve) => {
    child.once("error", () => {
      exitError = new SafeError("supervisor_launch_failed");
      resolve();
    });
    child.once("close", () => resolve());
  });
  const birth = (async () => {
    for (let i = 0; i < 200; i++) {
      try {
        return parseBirth(
          await json<unknown>(path.join(options.directory, "birth.json")),
          options.token,
        );
      } catch (error) {
        if (error instanceof SafeError) throw error;
      }
      if (child.exitCode !== null || exitError)
        throw new SafeError("native_containment_unavailable");
      await sleep(25);
    }
    child.stdin.destroy();
    throw new SafeError("native_birth_timeout");
  })();
  const exited = (async (): Promise<ExitProof> => {
    await closed;
    try {
      return parseExit(
        await json<unknown>(path.join(options.directory, "exit.json")),
        options.token,
      );
    } catch (error) {
      if (error instanceof SafeError) throw error;
    }
    const kind = await inspectJob(options.token);
    assert(kind === "empty" || kind === "absent", "process_exit_uncertain");
    return {
      token: options.token,
      jobName: `Local\\AgentsTeam-${options.token}`,
      kind: kind === "empty" ? "empty-job" : "absent-job",
      at: new Date().toISOString(),
    };
  })();
  void birth.catch(() => {});
  void exited.catch(() => {});
  return {
    child,
    token: options.token,
    directory: options.directory,
    birth,
    exited,
    async stop() {
      child.stdin.destroy();
      return await exited;
    },
  };
}

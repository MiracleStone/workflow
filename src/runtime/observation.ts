import { cpus, freemem } from "node:os";
import { statfs, readdir, lstat } from "node:fs/promises";
import path from "node:path";
import type { Observation } from "./admission.js";
import type { TeamConfig } from "./contracts.js";
import type { Ledger } from "./ledger.js";
import { observeJob, inventoryDirectory, inventoryRetainedDirectories } from "./process.js";
import { sleep, monotonicNow } from "./util.js";

const previous = new Map<string, { at: number; cpu: number }>();
const collecting = new WeakMap<TeamConfig, WeakMap<Ledger, Promise<Observation>>>();
const METADATA_CONCURRENCY = 16;
async function directoryBytes(
  root: string,
  budget = { entries: 100000 },
): Promise<number> {
  if (process.platform === "win32") {
    const inventory = await inventoryDirectory(root, budget.entries);
    budget.entries -= inventory.entries;
    return inventory.bytes;
  }
  let total = 0, running = 0, failure: unknown;
  const pending = [root];
  await new Promise<void>((resolve, reject) => {
    const inspect = async (file: string) => {
      if (failure) return;
      if (file !== root) {
        const info = await lstat(file).catch((error: NodeJS.ErrnoException) => { if (error.code === "ENOENT") return null; throw error; });
        if (!info || info.isSymbolicLink()) return;
        if (!info.isDirectory()) { if (info.isFile()) total += info.size; return; }
      }
      const entries = await readdir(file, { withFileTypes: true }).catch((error: NodeJS.ErrnoException) => {
        if (file !== root && error.code === "ENOENT") return [];
        throw error;
      });
      if (failure) return;
      for (const entry of entries) {
        if (--budget.entries < 0) throw new Error("observation_limit");
        pending.push(path.join(file, entry.name));
      }
    };
    const pump = () => {
      while (!failure && running < METADATA_CONCURRENCY && pending.length) {
        const file = pending.pop()!; running++;
        void inspect(file).catch(error => { failure ??= error; pending.length = 0; }).finally(() => {
          running--;
          if (!running && (!pending.length || failure)) { if (failure) reject(failure); else resolve(); }
          else pump();
        });
      }
    };
    pump();
  });
  return total;
}
function cpuTimes() {
  const info = cpus();
  return {
    idle: info.reduce((s, c) => s + c.times.idle, 0),
    total: info.reduce(
      (s, c) => s + Object.values(c.times).reduce((a, b) => a + b, 0),
      0,
    ),
    count: info.length,
  };
}

export function observe(
  config: TeamConfig,
  ledger: Ledger,
): Promise<Observation> {
  if (config.unboundedExecution) {
    return Promise.resolve({
      at: monotonicNow(),
      available: { memoryBytes: 0, cpuUnits: 0, diskBytes: 0 },
      consumed: {},
      complete: false,
    });
  }
  let ledgers = collecting.get(config);
  if (!ledgers) { ledgers = new WeakMap(); collecting.set(config, ledgers); }
  const existing = ledgers.get(ledger);
  if (existing) return existing;
  const pending = collectObservation(config, ledger).finally(() => {
    if (ledgers.get(ledger) === pending) ledgers.delete(ledger);
  });
  ledgers.set(ledger, pending);
  return pending;
}

async function collectObservation(
  config: TeamConfig,
  ledger: Ledger,
): Promise<Observation> {
  const collectedAt = monotonicNow();
  const windows = process.platform === "win32";
  // Managed roots include every retained attempt, so use the native aggregate bound.
  const managedInventory = (windows
    ? inventoryRetainedDirectories([config.stateRoot, config.workspaceRoot]).then(inventory => inventory.bytes)
    : directoryBytes(config.stateRoot)
  ).then(
    bytes => ({ ok: true as const, bytes }),
    error => ({ ok: false as const, error }),
  );
  try {
    const first = cpuTimes();
    await sleep(100);
    const last = cpuTimes();
    const disk = await statfs(config.stateRoot);
    const free = Number(disk.bavail) * Number(disk.bsize);
    const consumed: Observation["consumed"] = {};
    for (const attempt of ledger
      .attempts()
      .filter((a) => a.occupancy && !a.remote && a.phase !== "uncertain")) {
      if (!attempt.born && attempt.workspace) {
        consumed[attempt.id] = { memoryBytes: 0, cpuUnits: 0, diskBytes: await directoryBytes(attempt.workspace).catch(() => 0) };
        continue;
      }
      if (attempt.phase === "delivering" && attempt.proof) {
        consumed[attempt.id] = { memoryBytes: 0, cpuUnits: 0, diskBytes: attempt.workspace ? await directoryBytes(attempt.workspace) : 0 };
        continue;
      }
      const job = await observeJob(attempt.token);
      if (!job) continue;
      let diskBytes = 0;
      try {
        if (attempt.workspace)
          diskBytes = await directoryBytes(attempt.workspace);
      } catch {}
      const now = monotonicNow(),
        old = previous.get(attempt.id);
      const cpuUnits =
        old && now > old.at
          ? Math.max(0, (job.cpu100ns - old.cpu) / 10000 / (now - old.at))
          : 0;
      previous.set(attempt.id, { at: now, cpu: job.cpu100ns });
      consumed[attempt.id] = {
        memoryBytes: job.memoryBytes,
        cpuUnits,
        diskBytes,
      };
    }
    const inventory = await managedInventory;
    if (!inventory.ok) throw inventory.error;
    const managedBytes = inventory.bytes + (windows ? 0 : await directoryBytes(config.workspaceRoot));
    return {
      at: collectedAt,
      available: {
        memoryBytes: freemem(),
        cpuUnits:
          (last.count * Math.max(0, last.idle - first.idle)) /
          Math.max(1, last.total - first.total),
        diskBytes: free,
      },
      consumed,
      retainedDiskBytes: Math.max(
        0,
        managedBytes - Object.values(consumed).reduce((sum, item) => sum + item.diskBytes, 0),
      ),
      complete: true,
    };
  } finally {
    await managedInventory;
  }
}

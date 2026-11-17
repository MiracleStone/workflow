import { readdir, lstat, statfs, mkdir, open, readFile, realpath } from "node:fs/promises";
import path from "node:path";
import type { TeamConfig } from "./contracts.js";
import type { Ledger } from "./ledger.js";
import { assert, hash, canonical } from "./util.js";

export class ArtifactStore {
  private tail = Promise.resolve();
  private roots: string[];
  private measured: { at: number; bytes: number; reserved: number; freeBytes: number; warning: boolean } | null = null;
  constructor(readonly config: TeamConfig, readonly ledger: Ledger) { this.roots = [config.stateRoot, ...(config.artifacts?.transportRoots ?? [])]; }
  addRoot(root: string) {
    const absolute = path.resolve(root);
    assert(absolute !== path.parse(absolute).root && path.parse(absolute).root.toLowerCase() === path.parse(this.config.stateRoot).root.toLowerCase(), "transport_volume_mismatch");
    this.roots.push(absolute);
  }
  summary() {
    const policy = this.config.artifacts;
    assert(policy, "artifact_policy_required");
    return { ...policy, transportRoots: undefined, measured: this.measured, retention: "until-explicit-archive", dataPath: "coordinator-bandwidth-and-disk" };
  }
  private async exclusive<T>(action: () => Promise<T> | T): Promise<T> {
    const previous = this.tail;
    let release!: () => void;
    this.tail = new Promise<void>((done) => { release = done; });
    await previous;
    try { return await action(); } finally { release(); }
  }
  async snapshot() {
    const policy = this.config.artifacts;
    assert(policy?.backend === "local", "artifact_policy_required");
    async function size(root: string): Promise<number> {
      const rootInfo = await lstat(root).catch((error: NodeJS.ErrnoException) => { if (error.code === "ENOENT") return null; throw error; });
      if (!rootInfo) return 0;
      assert(rootInfo.isDirectory() && !rootInfo.isSymbolicLink() && (await realpath(root)).toLowerCase() === path.resolve(root).toLowerCase(), "artifact_reparse_rejected");
      let bytes = 0;
      const entries = await readdir(root, { withFileTypes: true }).catch((error: NodeJS.ErrnoException) => { if (error.code === "ENOENT") return []; throw error; });
      for (const entry of entries) {
        const file = path.join(root, entry.name);
        const info = await lstat(file).catch((error: NodeJS.ErrnoException) => { if (error.code === "ENOENT") return null; throw error; });
        if (!info) continue;
        assert(!info.isSymbolicLink(), "artifact_reparse_rejected");
        bytes += info.isDirectory() ? await size(file) : info.size;
      }
      return bytes;
    }
    const roots = [...new Set(this.roots.map((root) => path.resolve(root).toLowerCase()))].sort((a, b) => a.length - b.length)
      .filter((root, index, all) => !all.slice(0, index).some((parent) => root.startsWith(parent + path.sep)));
    const bytes = (await Promise.all(roots.map((root) => size(root)))).reduce((sum, bytes) => sum + bytes, 0), volume = await statfs(this.config.stateRoot);
    const reservations = this.ledger.getMeta("artifact-reservations") as Record<string, number> | null;
    const reserved = Object.values(reservations ?? {}).reduce((sum, n) => sum + n, 0);
    const result = { backend: "local" as const, bytes, reserved, capacityBytes: policy.capacityBytes,
      freeBytes: volume.bavail * volume.bsize, warning: bytes + reserved >= policy.capacityBytes * policy.warningRatio,
      maxTransferBytes: policy.maxTransferBytes, temporaryBytes: policy.temporaryBytes,
      dataPath: "coordinator-bandwidth-and-disk" as const, retention: "until-explicit-archive" as const };
    this.measured = { at: Date.now(), bytes: result.bytes, reserved, freeBytes: result.freeBytes, warning: result.warning };
    return result;
  }
  async reserve(key: string, bytes: number) {
    return await this.exclusive(async () => {
      const policy = this.config.artifacts;
      assert(policy && Number.isSafeInteger(bytes) && bytes > 0, "artifact_policy_required");
      const reservations = (this.ledger.getMeta("artifact-reservations") ?? {}) as Record<string, number>;
      if (Object.hasOwn(reservations, key)) {
        assert(reservations[key] === bytes, "artifact_reservation_conflict");
        return;
      }
      const snapshot = await this.snapshot();
      assert(snapshot.reserved + bytes <= policy.temporaryBytes, "artifact_temporary_capacity");
      assert(snapshot.bytes + snapshot.reserved + bytes <= policy.capacityBytes, "artifact_capacity");
      assert(snapshot.freeBytes - snapshot.reserved - bytes >= policy.minimumFreeBytes, "artifact_free_space");
      reservations[key] = bytes;
      this.ledger.setMeta("artifact-reservations", reservations);
    });
  }
  async release(key: string) { await this.exclusive(() => {
    const reservations = (this.ledger.getMeta("artifact-reservations") ?? {}) as Record<string, number>;
    delete reservations[key];
    this.ledger.setMeta("artifact-reservations", reservations);
  }); }
  async put(kind: "objects" | "manifests", digest: string, data: Buffer) {
    assert(/^[a-f0-9]{64}$/.test(digest) && hash(data) === digest, "artifact_corrupt");
    const file = path.join(this.config.stateRoot, "evidence", kind, kind === "manifests" ? `${digest}.json` : digest);
    await mkdir(path.dirname(file), { recursive: true });
    try {
      const stream = await open(file, "wx");
      try { await stream.writeFile(data); await stream.sync(); }
      finally { await stream.close(); }
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code !== "EEXIST") throw error;
      assert(hash(await readFile(file)) === digest, "artifact_corrupt");
    }
  }
  async putManifest(digest: string, value: unknown) {
    await this.put("manifests", digest, Buffer.from(canonical(value)));
  }
}

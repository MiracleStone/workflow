import { createReadStream } from "node:fs";
import { createHash, createPrivateKey, createPublicKey } from "node:crypto";
import { mkdir, lstat, open, readdir, realpath, rename, statfs } from "node:fs/promises";
import { spawnSync } from "node:child_process";
import { DatabaseSync } from "node:sqlite";
import path from "node:path";
import { hostId } from "./local.js";
import { assert, atomicJson, canonical, hash, json } from "./util.js";
import { artifactIdentity, artifactObjectKey, artifactScope, ARTIFACT_CHUNK_BYTES, expectedPartBytes, issueArtifactReceipt,
  type ArtifactManifest, type ArtifactPart, type ArtifactScope, type ArtifactDelegation } from "./artifact-protocol.js";

export interface LanStoreConfig {
  backendId: string;
  root: string;
  authorityPublicKey: string;
  receiptPrivateKey: string;
  receiptPublicKey: string;
  capacityBytes: number;
  temporaryBytes: number;
  minimumFreeBytes: number;
  warningRatio: number;
  projects: Array<{ teamId: string; projectId: string; capacityBytes: number }>;
}
interface TransferRow { identity: string; scope: string; status: string; receipt: string | null }
interface ObjectRow { bytes: number; parts: string }

export async function assertArtifactPath(file: string, kind: "file" | "directory", missing = false): Promise<void> {
  const absolute = path.resolve(file);
  const info = await lstat(absolute).catch((error: NodeJS.ErrnoException) => { if (missing && error.code === "ENOENT") return null; throw error; });
  if (!info) return;
  assert(!info.isSymbolicLink() && (kind === "file" ? info.isFile() && info.nlink === 1 : info.isDirectory())
    && (await realpath(absolute)).toLowerCase() === absolute.toLowerCase(), "artifact_reparse_rejected");
  const parent = path.dirname(absolute);
  if (parent !== absolute) await assertArtifactPath(parent, "directory");
}
export async function hashArtifactFile(file: string, signal?: AbortSignal): Promise<{ sha256: string; bytes: number }> {
  const digest = createHash("sha256"); let bytes = 0;
  for await (const value of createReadStream(file, { highWaterMark: 1024 * 1024, ...(signal ? { signal } : {}) })) {
    const data = value as Buffer; bytes += data.length; digest.update(data);
  }
  return { sha256: digest.digest("hex"), bytes };
}

export class LanArtifactStore {
  private readonly locks = new Map<string, Promise<void>>();
  private pending = 0;
  private closed = false;
  private constructor(readonly config: LanStoreConfig, readonly db: DatabaseSync) {}
  static async open(config: LanStoreConfig): Promise<LanArtifactStore> {
    const receiptKey = createPrivateKey({ key: Buffer.from(config.receiptPrivateKey, "base64url"), format: "der", type: "pkcs8" });
    const authorityKey = createPublicKey({ key: Buffer.from(config.authorityPublicKey, "base64url"), format: "der", type: "spki" });
    assert(receiptKey.asymmetricKeyType === "ed25519" && authorityKey.asymmetricKeyType === "ed25519"
      && createPublicKey(receiptKey).export({ format: "der", type: "spki" }).toString("base64url") === config.receiptPublicKey, "artifact_key_invalid");
    artifactScope({ backendId: config.backendId, teamId: "validation", projectId: "validation", runId: "validation", attemptId: "validation", transferId: "validation", sha256: "0".repeat(64), bytes: 1 });
    assert(path.isAbsolute(config.root) && path.resolve(config.root) !== path.parse(config.root).root, "unsafe_artifact_root");
    for (const key of ["capacityBytes", "temporaryBytes", "minimumFreeBytes"] as const) assert(Number.isSafeInteger(config[key]) && config[key] > 0, "artifact_policy_required");
    assert(config.temporaryBytes <= config.capacityBytes && config.warningRatio > 0 && config.warningRatio < 1
      && Array.isArray(config.projects) && config.projects.length > 0 && config.projects.length <= 1000, "artifact_policy_required");
    const scopes = new Set<string>();
    for (const project of config.projects) {
      artifactScope({ backendId: config.backendId, ...project, runId: "validation", attemptId: "validation", transferId: "validation", sha256: "0".repeat(64), bytes: 1 });
      const key = canonical([project.teamId, project.projectId]);
      assert(!scopes.has(key) && Number.isSafeInteger(project.capacityBytes) && project.capacityBytes > 0 && project.capacityBytes <= config.capacityBytes, "artifact_policy_required"); scopes.add(key);
    }
    await mkdir(config.root, { recursive: true }); await assertArtifactPath(config.root, "directory");
    const entries = await readdir(config.root);
    if (!entries.length) {
      if (process.platform === "win32") {
        const user = spawnSync("whoami.exe", ["/user", "/fo", "csv", "/nh"], { encoding: "utf8", windowsHide: true });
        const sid = user.stdout?.match(/S-1-5-[0-9-]+/)?.[0]; assert(user.status === 0 && sid, "artifact_owner_unavailable");
        const acl = spawnSync("icacls.exe", [config.root, "/inheritance:r", "/grant:r", `*${sid}:(OI)(CI)F`, "*S-1-5-18:(OI)(CI)F"], { windowsHide: true, encoding: "utf8" });
        assert(acl.status === 0, "artifact_acl_failed");
      }
      await atomicJson(path.join(config.root, "owner.json"), { product: "agents-team-lan-artifacts", backendId: config.backendId, hostId });
    }
    const owner = await json<{ product: string; backendId: string; hostId: string }>(path.join(config.root, "owner.json"));
    assert(owner.product === "agents-team-lan-artifacts" && owner.backendId === config.backendId && owner.hostId === hostId, "artifact_root_not_owned");
    for (const dir of ["objects", "uploads"]) { await mkdir(path.join(config.root, dir), { recursive: true }); await assertArtifactPath(path.join(config.root, dir), "directory"); }
    await assertArtifactPath(path.join(config.root, "store.sqlite"), "file", true);
    const db = new DatabaseSync(path.join(config.root, "store.sqlite"));
    db.exec(`PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL; PRAGMA foreign_keys=ON; PRAGMA busy_timeout=5000;
      CREATE TABLE IF NOT EXISTS transfers(id TEXT PRIMARY KEY, identity TEXT NOT NULL, scope TEXT NOT NULL, status TEXT NOT NULL, receipt TEXT);
      CREATE TABLE IF NOT EXISTS parts(transfer TEXT NOT NULL REFERENCES transfers(id), idx INTEGER NOT NULL, bytes INTEGER NOT NULL, sha256 TEXT NOT NULL, PRIMARY KEY(transfer,idx));
      CREATE TABLE IF NOT EXISTS objects(id TEXT PRIMARY KEY, bytes INTEGER NOT NULL, parts TEXT NOT NULL, team TEXT NOT NULL, project TEXT NOT NULL);`);
    return new LanArtifactStore(config, db);
  }
  private async exclusive<T>(key: string, fn: () => Promise<T>): Promise<T> {
    assert(!this.closed && this.pending < 16, "artifact_store_busy"); this.pending++;
    const previous = this.locks.get(key) ?? Promise.resolve(); let release!: () => void;
    const next = new Promise<void>(resolve => { release = resolve; }); this.locks.set(key, next);
    await previous;
    try { return await fn(); }
    finally { this.pending--; release(); if (this.locks.get(key) === next) this.locks.delete(key); }
  }
  private row(scope: ArtifactScope): TransferRow {
    const row = this.db.prepare("SELECT identity,scope,status,receipt FROM transfers WHERE id=?").get(scope.transferId) as unknown as TransferRow | undefined;
    assert(row && row.identity === artifactIdentity(scope), "artifact_transfer_missing_or_mismatched"); return row;
  }
  private object(scope: ArtifactScope): ObjectRow | undefined { return this.db.prepare("SELECT bytes,parts FROM objects WHERE id=?").get(artifactObjectKey(scope)) as unknown as ObjectRow | undefined; }
  private uploadFile(scope: ArtifactScope) { return path.join(this.config.root, "uploads", hash(scope.transferId) + ".part"); }
  private objectFile(scope: ArtifactScope) { return path.join(this.config.root, "objects", artifactObjectKey(scope)); }
  private parts(scope: ArtifactScope): ArtifactPart[] { return (this.db.prepare("SELECT idx AS 'index',bytes,sha256 FROM parts WHERE transfer=? ORDER BY idx").all(scope.transferId) as unknown as ArtifactPart[]).map(p => ({ index: p.index, bytes: p.bytes, sha256: p.sha256 })); }
  private project(scope: ArtifactScope) {
    const policy = this.config.projects.find(p => p.teamId === scope.teamId && p.projectId === scope.projectId);
    assert(scope.backendId === this.config.backendId && policy, "artifact_project_forbidden"); return policy;
  }
  private totals() {
    const committed = Number(this.db.prepare("SELECT COALESCE(SUM(bytes),0) AS bytes FROM objects").get()!.bytes);
    const reserved = Number(this.db.prepare("SELECT COALESCE(SUM(json_extract(scope,'$.bytes')),0) AS bytes FROM transfers WHERE status='uploading'").get()!.bytes);
    return { committed, reserved };
  }
  async summary() {
    const totals = this.totals(), volume = await statfs(this.config.root);
    return { backendId: this.config.backendId, ...totals, freeBytes: volume.bavail * volume.bsize, capacityBytes: this.config.capacityBytes,
      temporaryBytes: this.config.temporaryBytes, warning: totals.committed + totals.reserved >= this.config.capacityBytes * this.config.warningRatio,
      retention: "until-controller-ack-and-explicit-archive", payloadPath: "direct-worker-to-lan-backend" };
  }
  async prepare(scope: ArtifactScope, delegation?: ArtifactDelegation) {
    this.project(scope);
    return await this.exclusive("prepare", async () => {
      const prior = this.db.prepare("SELECT identity FROM transfers WHERE id=?").get(scope.transferId);
      if (prior) { assert(prior.identity === artifactIdentity(scope), "artifact_transfer_conflict"); return await this.status(scope); }
      if (delegation) {
        assert(delegation.permission === "upload" && delegation.backendId === scope.backendId && delegation.teamId === scope.teamId && delegation.projectId === scope.projectId
          && delegation.runId === scope.runId && delegation.attemptId === scope.attemptId, "artifact_delegation_scope_rejected");
        const used = Number(this.db.prepare("SELECT COALESCE(SUM(json_extract(scope,'$.bytes')),0) AS bytes FROM transfers WHERE json_extract(scope,'$.teamId')=? AND json_extract(scope,'$.projectId')=? AND json_extract(scope,'$.runId')=? AND json_extract(scope,'$.attemptId')=?").get(scope.teamId, scope.projectId, scope.runId, scope.attemptId)!.bytes);
        assert(used + scope.bytes <= delegation.maximumBytes, "artifact_attempt_capacity");
      }
      const existing = this.object(scope);
      if (existing) {
        assert(existing.bytes === scope.bytes, "artifact_size_mismatch"); await assertArtifactPath(this.objectFile(scope), "file");
        const parts = JSON.parse(existing.parts) as ArtifactPart[], receipt = issueArtifactReceipt(scope, parts, this.config.receiptPrivateKey);
        this.db.prepare("INSERT INTO transfers VALUES (?,?,?,?,?)").run(scope.transferId, artifactIdentity(scope), canonical(artifactScope(scope)), "committed", receipt);
        return { status: "committed", parts, receipt };
      }
      const collision = this.db.prepare("SELECT scope FROM transfers WHERE status='uploading' AND json_extract(scope,'$.teamId')=? AND json_extract(scope,'$.projectId')=? AND json_extract(scope,'$.sha256')=?").get(scope.teamId, scope.projectId, scope.sha256);
      assert(!collision, "artifact_object_upload_in_progress");
      const summary = await this.summary(), policy = this.project(scope);
      const projectCommitted = Number(this.db.prepare("SELECT COALESCE(SUM(bytes),0) AS bytes FROM objects WHERE team=? AND project=?").get(scope.teamId, scope.projectId)!.bytes);
      const projectReserved = Number(this.db.prepare("SELECT COALESCE(SUM(json_extract(scope,'$.bytes')),0) AS bytes FROM transfers WHERE status='uploading' AND json_extract(scope,'$.teamId')=? AND json_extract(scope,'$.projectId')=?").get(scope.teamId, scope.projectId)!.bytes);
      assert(summary.reserved + scope.bytes <= this.config.temporaryBytes, "artifact_temporary_capacity");
      assert(summary.committed + summary.reserved + scope.bytes <= this.config.capacityBytes, "artifact_capacity");
      assert(projectCommitted + projectReserved + scope.bytes <= policy.capacityBytes, "artifact_project_capacity");
      assert(summary.freeBytes - summary.reserved - scope.bytes >= this.config.minimumFreeBytes, "artifact_free_space");
      const count = Number(this.db.prepare("SELECT COUNT(*) AS count FROM transfers WHERE status='uploading'").get()!.count);
      assert(count < 32, "artifact_transfer_capacity");
      this.db.prepare("INSERT INTO transfers VALUES (?,?,?,?,NULL)").run(scope.transferId, artifactIdentity(scope), canonical(artifactScope(scope)), "uploading");
      return { status: "uploading", parts: [] as ArtifactPart[], receipt: null };
    });
  }
  async status(scope: ArtifactScope) {
    this.project(scope); const row = this.row(scope);
    if (row.status === "committed") {
      const object = this.object(scope); assert(object && object.bytes === scope.bytes, "artifact_committed_object_missing");
      await assertArtifactPath(this.objectFile(scope), "file");
      assert((await lstat(this.objectFile(scope))).size === scope.bytes, "artifact_committed_object_missing");
      return { status: "committed", parts: JSON.parse(object.parts) as ArtifactPart[], receipt: row.receipt };
    }
    return { status: "uploading", parts: this.parts(scope), receipt: null };
  }
  async putPart(scope: ArtifactScope, index: number, data: Buffer, expectedSha256: string) {
    this.project(scope);
    assert(data.length === expectedPartBytes(scope.bytes, index) && hash(data) === expectedSha256, "artifact_part_corrupt");
    return await this.exclusive(scope.transferId, async () => {
      const row = this.row(scope); assert(row.status === "uploading", "artifact_already_committed");
      const prior = this.db.prepare("SELECT bytes,sha256 FROM parts WHERE transfer=? AND idx=?").get(scope.transferId, index);
      if (prior) { assert(prior.sha256 === expectedSha256 && prior.bytes === data.length, "artifact_part_conflict"); return { accepted: true, replayed: true }; }
      const disk = await statfs(this.config.root); assert(disk.bavail * disk.bsize - data.length >= this.config.minimumFreeBytes, "artifact_free_space");
      const file = this.uploadFile(scope); await assertArtifactPath(file, "file", true);
      const handle = await open(file, "r+").catch((error: NodeJS.ErrnoException) => { if (error.code === "ENOENT") return open(file, "wx+"); throw error; });
      try {
        let offset = 0;
        while (offset < data.length) { const written = await handle.write(data, offset, data.length - offset, index * ARTIFACT_CHUNK_BYTES + offset); assert(written.bytesWritten > 0, "artifact_write_failed"); offset += written.bytesWritten; }
        await handle.sync();
      } finally { await handle.close(); }
      this.db.prepare("INSERT INTO parts VALUES (?,?,?,?)").run(scope.transferId, index, data.length, expectedSha256);
      return { accepted: true, replayed: false };
    });
  }
  async commit(scope: ArtifactScope, signal?: AbortSignal): Promise<ArtifactManifest> {
    this.project(scope);
    return await this.exclusive(scope.transferId, async () => {
      const row = this.row(scope);
      if (row.status === "committed") { const status = await this.status(scope); return { receipt: status.receipt!, parts: status.parts }; }
      const parts = this.parts(scope); assert(parts.length === Math.ceil(scope.bytes / ARTIFACT_CHUNK_BYTES), "artifact_parts_incomplete");
      const existing = this.object(scope), target = this.objectFile(scope), source = this.uploadFile(scope);
      let file = existing ? target : source;
      const missing = await lstat(file).then(() => false, (e: NodeJS.ErrnoException) => { if (e.code === "ENOENT") return true; throw e; });
      if (missing && !existing) file = target; // A crash can occur after rename but before the SQLite commit.
      await assertArtifactPath(file, "file");
      const checked = await hashArtifactFile(file, signal);
      assert(checked.bytes === scope.bytes && checked.sha256 === scope.sha256, "artifact_corrupt");
      const handle = await open(file, "r+"); try { await handle.sync(); } finally { await handle.close(); }
      assert(!signal?.aborted, "artifact_aborted");
      if (file === source) {
        await assertArtifactPath(target, "file", true);
        const targetExists = await lstat(target).then(() => true, (e: NodeJS.ErrnoException) => { if (e.code === "ENOENT") return false; throw e; });
        if (targetExists) { const targetHash = await hashArtifactFile(target, signal); assert(targetHash.sha256 === scope.sha256 && targetHash.bytes === scope.bytes, "artifact_corrupt"); }
        else await rename(source, target);
      }
      const receipt = issueArtifactReceipt(scope, parts, this.config.receiptPrivateKey);
      this.db.exec("BEGIN IMMEDIATE");
      try {
        this.db.prepare("INSERT OR IGNORE INTO objects VALUES (?,?,?,?,?)").run(artifactObjectKey(scope), scope.bytes, canonical(parts), scope.teamId, scope.projectId);
        this.db.prepare("UPDATE transfers SET status='committed',receipt=? WHERE id=?").run(receipt, scope.transferId);
        this.db.exec("COMMIT");
      } catch (error) { this.db.exec("ROLLBACK"); throw error; }
      return { receipt, parts };
    });
  }
  async manifest(scope: ArtifactScope): Promise<ArtifactManifest> {
    const status = await this.status(scope); assert(status.status === "committed" && status.receipt, "artifact_not_committed");
    return { receipt: status.receipt, parts: status.parts };
  }
  async getPart(scope: ArtifactScope, index: number): Promise<{ data: Buffer; sha256: string }> {
    const manifest = await this.manifest(scope), part = manifest.parts[index];
    assert(part && part.index === index && part.bytes === expectedPartBytes(scope.bytes, index), "artifact_part_invalid");
    const handle = await open(this.objectFile(scope), "r"), data = Buffer.allocUnsafe(part.bytes);
    try {
      let offset = 0;
      while (offset < data.length) { const result = await handle.read(data, offset, data.length - offset, index * ARTIFACT_CHUNK_BYTES + offset); assert(result.bytesRead > 0, "artifact_corrupt"); offset += result.bytesRead; }
    } finally { await handle.close(); }
    assert(hash(data) === part.sha256, "artifact_corrupt"); return { data, sha256: part.sha256 };
  }
  async close() { this.closed = true; await Promise.all([...this.locks.values()]); this.db.close(); }
}

import { Agent, createServer, request as httpsRequest, type Server } from "node:https";
import { checkServerIdentity } from "node:tls";
import type { IncomingMessage, ServerResponse } from "node:http";
import { X509Certificate } from "node:crypto";
import { isIP } from "node:net";
import { link, lstat, mkdir, open, readFile, unlink } from "node:fs/promises";
import path from "node:path";
import { assert, atomicJson, canonical, hash, json, SafeError, safeCode } from "./util.js";
import { artifactIdentity, artifactParts, artifactScope, ARTIFACT_CHUNK_BYTES, ARTIFACT_METADATA_BYTES, ARTIFACT_PROTOCOL, expectedPartBytes,
  verifyArtifactAuthorization, verifyArtifactReceipt, type ArtifactGrant, type ArtifactManifest, type ArtifactScope } from "./artifact-protocol.js";
import { assertArtifactPath, hashArtifactFile, LanArtifactStore, type LanStoreConfig } from "./lan-store.js";
import { relayPrivatePeer, validPrivatePeerPipe } from "./private-peer.js";
import { openPrivateRead, PRIVATE_READ_PROTOCOL, PRIVATE_READ_REPLY_BYTES } from "./private-read.js";

const DOWNLOAD_CHECKPOINT_PARTS = 8;

export interface LanServerConfig extends LanStoreConfig {
  listenHost: string;
  port: number;
  certificateFile: string;
  keyFile: string;
  allowedAddresses: string[];
  privatePeerPipe?: string;
}
export interface LanArtifactConnection {
  backendId: string;
  endpoint: string;
  certificate: string;
  caCertificate: string;
  certificateSha256: string;
  receiptPublicKey: string;
}
export type ArtifactGrantProvider = (purpose: "upload" | "download", scope: ArtifactScope) => Promise<string | { grant: string; delegation: string }>;
export interface TransferProgress { part: number; bytes: number; resumed: boolean }
export interface TransferResult { manifest: ArtifactManifest; uploadedBytes: number; downloadedBytes: number; resumedBytes: number; elapsedMs: number }

export function privateArtifactAddress(address: string): boolean {
  if (isIP(address) !== 4) return false;
  const [a, b] = address.split(".").map(Number);
  return a === 10 || a === 127 || a === 192 && b === 168 || a === 172 && Number(b) >= 16 && Number(b) <= 31;
}
function normalizedAddress(address: string | undefined) { return address?.startsWith("::ffff:") ? address.slice(7) : address; }
async function body(req: IncomingMessage, maximum: number): Promise<Buffer> {
  assert(!req.headers["content-encoding"] && !req.headers["transfer-encoding"] && !req.headers.expect, "artifact_encoding_forbidden");
  const length = Number(req.headers["content-length"] ?? 0);
  assert(Number.isSafeInteger(length) && length >= 0 && length <= maximum, "artifact_body_limit");
  const chunks: Buffer[] = []; let size = 0;
  for await (const value of req) { const chunk = value as Buffer; size += chunk.length; assert(size <= maximum && size <= length, "artifact_body_limit"); chunks.push(chunk); }
  assert(size === length, "artifact_body_incomplete"); return Buffer.concat(chunks, size);
}
function result(res: ServerResponse, value: unknown, status = 200) {
  const bytes = Buffer.from(canonical(value)); assert(bytes.length <= ARTIFACT_METADATA_BYTES, "artifact_metadata_limit");
  res.writeHead(status, { "content-type": "application/json", "content-length": bytes.length, "cache-control": "no-store", "x-content-type-options": "nosniff" }); res.end(bytes);
}

export class LanArtifactServer {
  readonly counters = { uploadedBytes: 0, downloadedBytes: 0, requests: 0, rejected: 0 };
  private uploading = 0;
  private downloading = 0;
  private metadata = 0;
  private nativeReading = 0;
  private readonly active = new Set<Promise<void>>();
  private closed = false;
  private constructor(readonly config: LanServerConfig, readonly store: LanArtifactStore, readonly server: Server) {
    server.on("request", (req, res) => {
      const operation = this.handle(req, res).catch(error => {
        this.counters.rejected++;
        if (!res.headersSent && !res.destroyed) { res.setHeader("connection", "close"); result(res, { error: safeCode(error) }, error instanceof SafeError ? 400 : 500); }
        else res.destroy();
      }).finally(() => this.active.delete(operation));
      this.active.add(operation);
    });
    server.on("checkContinue", (_req, res) => { res.writeHead(417, { connection: "close" }); res.end(); });
    server.headersTimeout = 5000; server.requestTimeout = 60_000; server.keepAliveTimeout = 5000; server.maxHeadersCount = 32;
    server.maxConnections = 16; server.maxRequestsPerSocket = 256;
    server.setTimeout(600_000, socket => socket.destroy());
  }
  static async open(config: LanServerConfig): Promise<LanArtifactServer> {
    assert(privateArtifactAddress(config.listenHost) && Number.isSafeInteger(config.port) && config.port >= 0 && config.port <= 65535
      && Array.isArray(config.allowedAddresses) && config.allowedAddresses.length > 0 && config.allowedAddresses.length <= 32
      && config.allowedAddresses.every(privateArtifactAddress), "artifact_lan_policy_required");
    assert(config.privatePeerPipe === undefined || validPrivatePeerPipe(config.privatePeerPipe), "peer_pipe_invalid");
    const [cert, key] = await Promise.all([readFile(config.certificateFile), readFile(config.keyFile)]);
    const certificate = new X509Certificate(cert);
    assert(certificate.checkIP(config.listenHost) && Date.parse(certificate.validTo) > Date.now() && Date.parse(certificate.validFrom) <= Date.now(), "artifact_certificate_invalid");
    const store = await LanArtifactStore.open(config);
    try { return new LanArtifactServer(config, store, createServer({ cert, key, minVersion: "TLSv1.2", maxHeaderSize: 8192, requestCert: false })); }
    catch (error) { await store.close(); throw error; }
  }
  async listen(): Promise<number> {
    await new Promise<void>((resolve, reject) => { this.server.once("error", reject); this.server.listen(this.config.port, this.config.listenHost, () => { this.server.removeListener("error", reject); resolve(); }); });
    const address = this.server.address(); assert(address && typeof address === "object", "artifact_listen_failed"); return address.port;
  }
  private async handle(req: IncomingMessage, res: ServerResponse) {
    this.counters.requests++;
    assert(!this.closed && this.config.allowedAddresses.includes(normalizedAddress(req.socket.remoteAddress) ?? ""), "artifact_address_forbidden");
    if (req.url === "/v1/native") {
      assert(req.method === "POST" && this.config.privatePeerPipe && this.nativeReading < 4, "private_read_unavailable");
      this.nativeReading++; const stop = new AbortController(), abort = () => stop.abort();
      req.once("aborted", abort); res.once("close", abort);
      try {
        const token = (await body(req, 16 * 1024)).toString();
        assert(openPrivateRead<{ protocol: string }>(token).protocol === PRIVATE_READ_PROTOCOL, "private_read_scope_rejected");
        const reply = await relayPrivatePeer(this.config.privatePeerPipe, token, stop.signal, PRIVATE_READ_REPLY_BYTES);
        assert(!stop.signal.aborted && Buffer.byteLength(reply) <= PRIVATE_READ_REPLY_BYTES, "private_read_reply_limit");
        res.writeHead(200, { "content-type": "text/plain", "cache-control": "no-store", "content-length": Buffer.byteLength(reply), "x-content-type-options": "nosniff" }); res.end(reply);
      } finally { this.nativeReading--; req.removeListener("aborted", abort); res.removeListener("close", abort); }
      return;
    }
    if (req.url === "/v1/peer") {
      assert(req.method === "POST" && this.config.privatePeerPipe && this.metadata < 8, "peer_transport_unavailable");
      this.metadata++;
      try {
        const token = (await body(req, 48 * 1024)).toString();
        assert(openPrivateRead<{ protocol: string }>(token).protocol === "agents-team-private-peer-v1", "peer_protocol_rejected");
        const reply = await relayPrivatePeer(this.config.privatePeerPipe, token);
        assert(Buffer.byteLength(reply) <= 48 * 1024, "peer_batch_limit");
        res.writeHead(200, { "content-type": "text/plain", "cache-control": "no-store", "content-length": Buffer.byteLength(reply) }); res.end(reply);
      } finally { this.metadata--; }
      return;
    }
    assert(typeof req.url === "string" && /^\/v1\/(?:health|prepare|status|commit|manifest|part\/(?:0|[1-9][0-9]{0,3}))$/.test(req.url), "artifact_route_forbidden");
    if (req.url === "/v1/health") {
      assert(req.method === "GET" && !req.headers.authorization && Number(req.headers["content-length"] ?? 0) === 0, "artifact_method_forbidden");
      result(res, { protocol: ARTIFACT_PROTOCOL, backendId: this.config.backendId, counters: this.counters, uploading: this.uploading, downloading: this.downloading }); return;
    }
    const token = req.headers.authorization?.match(/^Bearer ([A-Za-z0-9_.-]+)$/)?.[1];
    const { grant, delegation } = verifyArtifactAuthorization(token, req.headers["x-artifact-delegation"], this.config.authorityPublicKey, this.config.backendId);
    const isPart = req.url.startsWith("/v1/part/"), index = isPart ? Number(req.url.split("/").at(-1)) : -1;
    const upload = req.method === "PUT" && isPart;
    const download = req.method === "GET" && isPart;
    assert(upload ? grant.purpose === "upload" : download ? grant.purpose === "download"
      : ["/v1/prepare", "/v1/commit"].includes(req.url) ? req.method === "POST" && grant.purpose === "upload"
      : req.url === "/v1/status" ? req.method === "GET" && grant.purpose === "upload"
      : req.url === "/v1/manifest" && req.method === "GET" && grant.purpose === "download", "artifact_method_forbidden");
    assert(upload ? this.uploading < 2 : download ? this.downloading < 4 : this.metadata < 8, "artifact_transfer_busy");
    if (upload) this.uploading++; else if (download) this.downloading++; else this.metadata++;
    const controller = new AbortController(), abort = () => controller.abort();
    req.on("aborted", abort); res.on("close", abort);
    const timer = setTimeout(abort, Math.min(600_000, grant.expiresAt - Date.now()));
    try {
      if (upload) {
        const bytes = expectedPartBytes(grant.bytes, index); assert(Number(req.headers["content-length"]) === bytes, "artifact_part_size_mismatch");
        const sha256 = req.headers["x-artifact-sha256"]; assert(typeof sha256 === "string" && /^[a-f0-9]{64}$/.test(sha256), "artifact_hash_invalid");
        const data = await body(req, bytes); assert(!controller.signal.aborted, "artifact_aborted");
        const accepted = await this.store.putPart(grant, index, data, sha256); this.counters.uploadedBytes += data.length; result(res, accepted);
      } else {
        assert((await body(req, 0)).length === 0, "artifact_body_forbidden");
        if (download) {
          const part = await this.store.getPart(grant, index); assert(!controller.signal.aborted, "artifact_aborted");
          this.counters.downloadedBytes += part.data.length;
          res.writeHead(200, { "content-type": "application/octet-stream", "content-length": part.data.length, "cache-control": "no-store", "x-artifact-sha256": part.sha256, "x-content-type-options": "nosniff" });
          await new Promise<void>((resolve, reject) => { res.once("error", reject); res.once("close", () => { if (!res.writableFinished) reject(new SafeError("artifact_aborted")); }); res.end(part.data, resolve); });
        } else if (req.url === "/v1/prepare") result(res, await this.store.prepare(grant, delegation));
        else if (req.url === "/v1/status") result(res, await this.store.status(grant));
        else if (req.url === "/v1/manifest") result(res, await this.store.manifest(grant));
        else result(res, await this.store.commit(grant, controller.signal));
      }
    } finally { clearTimeout(timer); req.removeListener("aborted", abort); res.removeListener("close", abort); if (upload) this.uploading--; else if (download) this.downloading--; else this.metadata--; }
  }
  async close() {
    this.closed = true;
    const closed = new Promise<void>((resolve, reject) => this.server.close(error => error ? reject(error) : resolve()));
    this.server.closeAllConnections(); await Promise.allSettled([...this.active]); await closed; await this.store.close();
  }
}

export class LanArtifactClient {
  private readonly agent: Agent;
  private readonly endpoint: URL;
  private uploads = 0;
  private downloads = 0;
  readonly counters = { uploadedBytes: 0, downloadedBytes: 0 };
  constructor(readonly connection: LanArtifactConnection, readonly grant: ArtifactGrantProvider) {
    this.endpoint = new URL(connection.endpoint);
    assert(this.endpoint.protocol === "https:" && this.endpoint.pathname === "/" && !this.endpoint.search && !this.endpoint.hash
      && !this.endpoint.username && !this.endpoint.password && privateArtifactAddress(this.endpoint.hostname), "artifact_lan_endpoint_required");
    assert(/^[a-f0-9]{64}$/.test(connection.certificateSha256) && hash(new X509Certificate(connection.certificate).raw) === connection.certificateSha256, "artifact_certificate_pin_mismatch");
    const ca = new X509Certificate(connection.caCertificate);
    assert(ca.ca && ca.verify(ca.publicKey), "artifact_ca_invalid");
    this.agent = new Agent({ keepAlive: true, maxSockets: 4, maxFreeSockets: 2, maxCachedSessions: 0, rejectUnauthorized: true,
      ca: connection.caCertificate, minVersion: "TLSv1.2", checkServerIdentity: (name, cert) => checkServerIdentity(name, cert)
        ?? (hash(cert.raw) === connection.certificateSha256 ? undefined : new SafeError("artifact_certificate_pin_mismatch")) });
  }
  private async request(method: "GET" | "POST" | "PUT", route: string, scope: ArtifactScope, purpose: ArtifactGrant["purpose"], signal?: AbortSignal, data?: Buffer): Promise<{ body: Buffer; sha256?: string }> {
    assert(scope.backendId === this.connection.backendId && !signal?.aborted, "artifact_scope_invalid");
    const authorization = await this.grant(purpose, artifactScope(scope));
    const grant = typeof authorization === "string" ? authorization : authorization.grant;
    const budget = AbortSignal.any([...(signal ? [signal] : []), AbortSignal.timeout(route === "/v1/commit" ? 600_000 : 60_000)]);
    return await new Promise((resolve, reject) => {
      const req = httpsRequest(new URL(route, this.endpoint), { method, agent: this.agent, signal: budget,
        headers: { authorization: `Bearer ${grant}`, ...(typeof authorization === "object" ? { "x-artifact-delegation": authorization.delegation } : {}), "content-length": data?.length ?? 0, ...(data ? { "content-type": "application/octet-stream", "x-artifact-sha256": hash(data) } : {}) } }, response => {
        const maximum = response.statusCode === 200 && route.startsWith("/v1/part/") ? ARTIFACT_CHUNK_BYTES : ARTIFACT_METADATA_BYTES;
        const chunks: Buffer[] = []; let bytes = 0;
        response.on("data", (chunk: Buffer) => { bytes += chunk.length; if (bytes > maximum) { response.destroy(new SafeError("artifact_response_limit")); return; } chunks.push(chunk); });
        response.once("error", (error: NodeJS.ErrnoException) => {
          const code = typeof error.code === "string" && /^[A-Z0-9_]{1,80}$/.test(error.code) ? error.code.toLowerCase() : "unknown";
          reject(error instanceof SafeError ? error : new SafeError(`artifact_transport_${code}`));
        });
        response.once("end", () => {
          const data = Buffer.concat(chunks, bytes);
          if (response.statusCode !== 200) {
            let code = "artifact_request_failed"; try { const error = JSON.parse(data.toString()).error; if (typeof error === "string" && /^artifact_[a-z_]{1,80}$/.test(error)) code = error; } catch { /* Error bodies are neither retained nor echoed. */ }
            reject(new SafeError(code));
          } else resolve({ body: data, ...(typeof response.headers["x-artifact-sha256"] === "string" ? { sha256: response.headers["x-artifact-sha256"] } : {}) });
        });
      });
      req.once("error", (error: NodeJS.ErrnoException) => {
        const code = typeof error.code === "string" && /^[A-Z0-9_]{1,80}$/.test(error.code) ? error.code.toLowerCase() : "unknown";
        reject(new SafeError(budget.aborted ? "artifact_aborted" : `artifact_transport_${code}`));
      });
      req.end(data);
    });
  }
  private async metadata(method: "GET" | "POST", route: string, scope: ArtifactScope, purpose: ArtifactGrant["purpose"], signal?: AbortSignal) {
    const response = await this.request(method, route, scope, purpose, signal); assert(response.body.length <= ARTIFACT_METADATA_BYTES, "artifact_metadata_limit");
    return JSON.parse(response.body.toString()) as Record<string, unknown>;
  }
  private manifest(value: Record<string, unknown>, scope: ArtifactScope): ArtifactManifest {
    const parts = artifactParts(value.parts, scope.bytes, true); assert(typeof value.receipt === "string", "artifact_receipt_invalid");
    verifyArtifactReceipt(value.receipt, this.connection.receiptPublicKey, scope, parts); return { receipt: value.receipt, parts };
  }
  async upload(file: string, scope: ArtifactScope, options: { signal?: AbortSignal; onPart?: (value: TransferProgress) => void } = {}): Promise<TransferResult> {
    artifactScope(scope); assert(this.uploads < 2, "artifact_transfer_busy"); this.uploads++;
    const started = performance.now(); let uploadedBytes = 0, resumedBytes = 0;
    try {
      await assertArtifactPath(file, "file");
      const identity = await lstat(file), checked = await hashArtifactFile(file, options.signal);
      assert(checked.bytes === scope.bytes && checked.sha256 === scope.sha256, "artifact_source_mismatch");
      const status = await this.metadata("POST", "/v1/prepare", scope, "upload", options.signal);
      if (status.status === "committed") return { manifest: this.manifest(status, scope), uploadedBytes: 0, downloadedBytes: 0, resumedBytes: scope.bytes, elapsedMs: performance.now() - started };
      assert(status.status === "uploading", "artifact_status_invalid"); const received = artifactParts(status.parts, scope.bytes, false);
      const done = new Map(received.map(p => [p.index, p]));
      const handle = await open(file, "r");
      try {
        for (let index = 0; index < Math.ceil(scope.bytes / ARTIFACT_CHUNK_BYTES); index++) {
          assert(!options.signal?.aborted, "artifact_aborted");
          const data = Buffer.allocUnsafe(expectedPartBytes(scope.bytes, index)); let offset = 0;
          while (offset < data.length) { const read = await handle.read(data, offset, data.length - offset, index * ARTIFACT_CHUNK_BYTES + offset); assert(read.bytesRead > 0, "artifact_source_changed"); offset += read.bytesRead; }
          const prior = done.get(index);
          if (prior) { assert(prior.sha256 === hash(data) && prior.bytes === data.length, "artifact_resume_mismatch"); resumedBytes += data.length; }
          else { await this.request("PUT", `/v1/part/${index}`, scope, "upload", options.signal, data); uploadedBytes += data.length; this.counters.uploadedBytes += data.length; }
          options.onPart?.({ part: index, bytes: data.length, resumed: !!prior });
        }
      } finally { await handle.close(); }
      const after = await lstat(file); assert(after.size === identity.size && after.mtimeMs === identity.mtimeMs && after.ino === identity.ino, "artifact_source_changed");
      const manifest = this.manifest(await this.metadata("POST", "/v1/commit", scope, "upload", options.signal), scope);
      return { manifest, uploadedBytes, downloadedBytes: 0, resumedBytes, elapsedMs: performance.now() - started };
    } finally { this.uploads--; }
  }
  async inspect(scope: ArtifactScope, signal?: AbortSignal): Promise<ArtifactManifest> { return this.manifest(await this.metadata("GET", "/v1/manifest", scope, "download", signal), scope); }
  async download(destination: string, scope: ArtifactScope, options: { signal?: AbortSignal; onPart?: (value: TransferProgress) => void } = {}): Promise<TransferResult> {
    artifactScope(scope); assert(path.isAbsolute(destination), "artifact_absolute_path_required");
    assert(this.downloads < 4, "artifact_transfer_busy"); this.downloads++;
    const started = performance.now(); let downloadedBytes = 0, resumedBytes = 0;
    try {
      const manifest = await this.inspect(scope, options.signal);
      await mkdir(path.dirname(destination), { recursive: true }); await assertArtifactPath(path.dirname(destination), "directory");
      const partial = destination + `.agents-team-${scope.transferId}.partial`, state = partial + ".json";
      const exists = await lstat(destination).then(() => true, (e: NodeJS.ErrnoException) => { if (e.code === "ENOENT") return false; throw e; });
      if (exists) {
        const info = await lstat(destination), alias = await lstat(partial).catch((e: NodeJS.ErrnoException) => { if (e.code === "ENOENT") return null; throw e; });
        if (!info.isSymbolicLink() && info.isFile() && info.nlink === 2 && alias?.isFile() && !alias.isSymbolicLink() && alias.nlink === 2
          && alias.dev === info.dev && alias.ino === info.ino) {
          await assertArtifactPath(state, "file"); const metadata = await json<{ identity: string }>(state);
          assert(metadata.identity === artifactIdentity(scope), "artifact_download_state_mismatch");
          const checked = await hashArtifactFile(destination, options.signal); assert(checked.sha256 === scope.sha256 && checked.bytes === scope.bytes, "artifact_download_corrupt");
          await unlink(partial);
        }
        await assertArtifactPath(destination, "file"); const result = await hashArtifactFile(destination, options.signal); assert(result.sha256 === scope.sha256 && result.bytes === scope.bytes, "artifact_destination_exists");
        return { manifest, uploadedBytes: 0, downloadedBytes: 0, resumedBytes: scope.bytes, elapsedMs: performance.now() - started };
      }
      await assertArtifactPath(partial, "file", true); await assertArtifactPath(state, "file", true);
      const metadata = await json<{ identity: string; parts: number[] }>(state).catch((e: NodeJS.ErrnoException) => { if (e.code === "ENOENT") return { identity: artifactIdentity(scope), parts: [] as number[] }; throw e; });
      assert(metadata.identity === artifactIdentity(scope) && Array.isArray(metadata.parts) && metadata.parts.length <= manifest.parts.length
        && metadata.parts.every(i => Number.isSafeInteger(i) && i >= 0 && i < manifest.parts.length), "artifact_download_state_mismatch");
      const done = new Set(metadata.parts), handle = await open(partial, "r+").catch((e: NodeJS.ErrnoException) => { if (e.code === "ENOENT" && !done.size) return open(partial, "wx+"); throw e; });
      let checkpointParts = 0, checkpointFailed = false;
      const checkpoint = async () => {
        if (!checkpointParts || checkpointFailed) return;
        try {
          await handle.sync();
          await atomicJson(state, { identity: artifactIdentity(scope), parts: [...done].sort((a, b) => a - b) });
          checkpointParts = 0;
        } catch (error) { checkpointFailed = true; throw error; }
      };
      try {
        for (const part of manifest.parts) {
          assert(!options.signal?.aborted, "artifact_aborted"); let data: Buffer, resumed = done.has(part.index);
          if (resumed) { data = Buffer.allocUnsafe(part.bytes); let offset = 0; while (offset < data.length) { const read = await handle.read(data, offset, data.length - offset, part.index * ARTIFACT_CHUNK_BYTES + offset); if (!read.bytesRead) break; offset += read.bytesRead; } resumed = offset === part.bytes && hash(data) === part.sha256; }
          if (resumed) resumedBytes += part.bytes;
          else {
            const response = await this.request("GET", `/v1/part/${part.index}`, scope, "download", options.signal);
            data = response.body; assert(data.length === part.bytes && hash(data) === part.sha256 && response.sha256 === part.sha256, "artifact_download_corrupt");
            let offset = 0; while (offset < data.length) { const written = await handle.write(data, offset, data.length - offset, part.index * ARTIFACT_CHUNK_BYTES + offset); assert(written.bytesWritten > 0, "artifact_write_failed"); offset += written.bytesWritten; }
            done.add(part.index); checkpointParts++;
            if (checkpointParts >= DOWNLOAD_CHECKPOINT_PARTS) await checkpoint();
            downloadedBytes += data.length; this.counters.downloadedBytes += data.length;
          }
          options.onPart?.({ part: part.index, bytes: part.bytes, resumed });
        }
      } finally {
        try {
          if (checkpointParts) await checkpoint();
          else if (!checkpointFailed) await handle.sync();
        } finally { await handle.close(); }
      }
      const checked = await hashArtifactFile(partial, options.signal); assert(checked.bytes === scope.bytes && checked.sha256 === scope.sha256, "artifact_download_corrupt");
      assert(!options.signal?.aborted, "artifact_aborted");
      // Both handles are closed; publish the immutable inode without replacing an existing destination.
      await link(partial, destination); await unlink(partial);
      await atomicJson(state, { identity: artifactIdentity(scope), parts: [...done], completed: true });
      return { manifest, uploadedBytes: 0, downloadedBytes, resumedBytes, elapsedMs: performance.now() - started };
    } finally { this.downloads--; }
  }
  close() { this.agent.destroy(); }
}

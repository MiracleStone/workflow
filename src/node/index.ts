import fs from 'node:fs';
export type { CodexTokenUsage, CodexTokenCounters } from '../runtime/codex-token-usage';
import path from 'node:path';
import { randomBytes } from 'node:crypto';

import { WorkflowConflictError, type StoredWorkflowDocument, type WorkflowStore } from '../planTypes';
import { cloneJson, contentHash, type JsonValue } from '../values';

const HASH_PATTERN = /^sha256:([a-f0-9]{64})$/;

function digest(ref: string): string {
  const match = HASH_PATTERN.exec(ref);
  if (!match) throw new Error('Invalid workflow artifact reference');
  return match[1]!;
}

function validateKey(key: string): void {
  if (typeof key !== 'string' || !key || key.length > 1024 || /[\x00-\x1f\\]/.test(key)
    || key.startsWith('/') || /^[a-z]:/i.test(key)
    || key.split('/').some((part) => !part || part === '.' || part === '..')) {
    throw new Error('Invalid workflow document key');
  }
}

function assertDirectory(directory: string): void {
  const stat = fs.lstatSync(directory);
  if (!stat.isDirectory() || stat.isSymbolicLink()) {
    throw new Error(`Workflow store directory must not be a link: ${directory}`);
  }
}

function assertRegularFile(file: string): fs.Stats | undefined {
  const stat = fs.lstatSync(file, { throwIfNoEntry: false });
  if (stat && (!stat.isFile() || stat.isSymbolicLink())) {
    throw new Error(`Workflow store file must be a regular file, not a link: ${file}`);
  }
  return stat;
}

function readRegularFile(file: string, attempts = 3): string | null {
  const before = assertRegularFile(file);
  if (!before) return null;
  const fd = fs.openSync(file, fs.constants.O_RDONLY | (fs.constants.O_NOFOLLOW ?? 0));
  try {
    const opened = fs.fstatSync(fd);
    if (!opened.isFile()) {
      throw new Error(`Workflow store file changed while opening: ${file}`);
    }
    if (opened.dev !== before.dev || opened.ino !== before.ino) {
      // A concurrent atomic rename may have replaced the complete snapshot.
      // Close this descriptor before trying the pathname again.
      if (attempts <= 1) throw new WorkflowConflictError(`Workflow store file changed while opening: ${file}`);
    } else {
      return fs.readFileSync(fd, 'utf8');
    }
  } finally {
    fs.closeSync(fd);
  }
  return readRegularFile(file, attempts - 1);
}

function processAlive(pid: number): boolean {
  try {
    process.kill(pid, 0);
    return true;
  } catch (error) {
    const code = (error as NodeJS.ErrnoException).code;
    if (code === 'ESRCH') return false;
    if (code === 'EPERM') return true;
    throw new Error(`Cannot determine workflow lock owner ${pid}`, { cause: error });
  }
}

/**
 * Single-machine, cross-process store. The root must be privately owned by the
 * caller; this is not a distributed lock or a sandbox against filesystem owners.
 * Reads see complete snapshots, and contending writes fail with a conflict.
 */
export class FileWorkflowStore implements WorkflowStore {
  readonly root: string;

  constructor(root: string) {
    const requestedRoot = path.resolve(root);
    const existing = fs.lstatSync(requestedRoot, { throwIfNoEntry: false });
    if (existing?.isSymbolicLink()) throw new Error('Workflow store root must not be a link');
    fs.mkdirSync(requestedRoot, { recursive: true });
    assertDirectory(requestedRoot);
    // Canonicalize ordinary system parents, e.g. macOS /var -> /private/var.
    this.root = fs.realpathSync(requestedRoot);
    for (const name of ['documents', 'artifacts', 'locks']) {
      const directory = path.join(this.root, name);
      try { fs.mkdirSync(directory); } catch (error) {
        if ((error as NodeJS.ErrnoException).code !== 'EEXIST') throw error;
      }
      assertDirectory(directory);
    }
  }

  async read(key: string): Promise<StoredWorkflowDocument | null> {
    validateKey(key);
    this.assertDirectories();
    return this.readDocument(key);
  }

  async acquireRun(runId: string): Promise<() => void> {
    validateKey(runId);
    return this.acquireLock(`run-${digest(contentHash(runId))}`);
  }

  async compareAndSwap(
    key: string,
    expectedRevision: number | null,
    value: JsonValue,
  ): Promise<StoredWorkflowDocument> {
    validateKey(key);
    if (expectedRevision !== null && (!Number.isSafeInteger(expectedRevision) || expectedRevision < 0)) {
      throw new Error('Expected workflow revision must be null or a non-negative safe integer');
    }
    const nextValue = cloneJson(value);
    return this.withLock(`document-${digest(contentHash(key))}`, () => {
      const current = this.readDocument(key);
      if ((current?.revision ?? null) !== expectedRevision) {
        throw new WorkflowConflictError(`Workflow document revision conflict: ${key}`);
      }
      const revision = (current?.revision ?? -1) + 1;
      if (!Number.isSafeInteger(revision)) throw new Error('Workflow document revision overflow');
      const payload = { key, revision, value: nextValue };
      this.writeAtomic(this.documentPath(key), JSON.stringify({
        formatVersion: 1,
        ...payload,
        hash: contentHash(JSON.stringify(payload)),
      }));
      return { revision, value: cloneJson(nextValue) };
    });
  }

  async putArtifact(text: string): Promise<string> {
    if (typeof text !== 'string') throw new Error('Workflow artifact must be text');
    const ref = contentHash(text);
    const hash = digest(ref);
    return this.withLock(`artifact-${hash}`, () => {
      const file = this.artifactPath(ref);
      const existing = readRegularFile(file);
      if (existing !== null) {
        if (contentHash(existing) !== ref || existing !== text) throw new Error(`Corrupt workflow artifact: ${ref}`);
      } else {
        this.writeAtomic(file, text);
      }
      return ref;
    });
  }

  async getArtifact(ref: string): Promise<string> {
    const file = this.artifactPath(ref);
    this.assertDirectories();
    const text = readRegularFile(file);
    if (text === null) throw new Error(`Workflow artifact not found: ${ref}`);
    if (contentHash(text) !== ref) throw new Error(`Corrupt workflow artifact: ${ref}`);
    return text;
  }

  private assertDirectories(): void {
    assertDirectory(this.root);
    for (const name of ['documents', 'artifacts', 'locks']) assertDirectory(path.join(this.root, name));
  }

  private documentPath(key: string): string {
    return path.join(this.root, 'documents', `${digest(contentHash(key))}.json`);
  }

  private artifactPath(ref: string): string {
    return path.join(this.root, 'artifacts', `${digest(ref)}.yaml`);
  }

  private readDocument(key: string): StoredWorkflowDocument | null {
    const text = readRegularFile(this.documentPath(key));
    if (text === null) return null;
    let parsed: Record<string, unknown>;
    try {
      const raw: unknown = JSON.parse(text);
      if (!raw || typeof raw !== 'object' || Array.isArray(raw)) throw new Error('Expected document object');
      parsed = raw as Record<string, unknown>;
      if (Object.keys(parsed).sort().join(',') !== 'formatVersion,hash,key,revision,value'
        || parsed.formatVersion !== 1 || parsed.key !== key
        || !Number.isSafeInteger(parsed.revision) || (parsed.revision as number) < 0) {
        throw new Error('Invalid document schema or version');
      }
      const value = cloneJson(parsed.value as JsonValue);
      const payload = { key, revision: parsed.revision, value };
      if (parsed.hash !== contentHash(JSON.stringify(payload))) throw new Error('Document checksum mismatch');
      return { revision: parsed.revision as number, value };
    } catch (error) {
      throw new Error(`Corrupt workflow document: ${key}`, { cause: error });
    }
  }

  private writeAtomic(file: string, text: string): void {
    this.assertDirectories();
    assertRegularFile(file);
    const temporary = `${file}.${process.pid}.${randomBytes(16).toString('hex')}.tmp`;
    let fd: number | undefined;
    try {
      fd = fs.openSync(temporary, 'wx', 0o600);
      fs.writeFileSync(fd, text, 'utf8');
      fs.fsyncSync(fd);
      fs.closeSync(fd);
      fd = undefined;
      this.assertDirectories();
      assertRegularFile(file);
      try {
        fs.renameSync(temporary, file);
      } catch (error) {
        // Windows can temporarily deny replacement while a concurrent reader
        // holds the old file. Preserve it and let the caller retry the CAS.
        if (process.platform === 'win32'
          && ['EPERM', 'EACCES', 'EBUSY'].includes((error as NodeJS.ErrnoException).code ?? '')) {
          throw new WorkflowConflictError(`Workflow store file is busy during atomic replacement: ${file}`);
        }
        throw error;
      }
    } finally {
      if (fd !== undefined) fs.closeSync(fd);
      if (fs.existsSync(temporary)) fs.unlinkSync(temporary);
    }
  }

  private withLock<T>(name: string, operation: () => T): T {
    const release = this.acquireLock(name);
    try { return operation(); } finally { release(); }
  }

  private acquireLock(name: string): () => void {
    this.assertDirectories();
    const directory = path.join(this.root, 'locks');
    const prefix = `${name}.`;
    const token = randomBytes(16).toString('hex');
    const candidate = path.join(directory, `${prefix}${process.pid}.${token}.lock`);
    const metadata = JSON.stringify({ formatVersion: 1, pid: process.pid, token });
    let released = false;
    const release = () => {
      if (released) return;
      this.assertDirectories();
      if (readRegularFile(candidate) !== metadata) throw new Error(`Workflow lock ownership changed: ${name}`);
      fs.unlinkSync(candidate);
      released = true;
    };
    const fd = fs.openSync(candidate, 'wx', 0o600);
    try {
      try { fs.writeFileSync(fd, metadata, 'utf8'); } finally { fs.closeSync(fd); }
      // Publish before inspecting competitors. Any live competitor causes a
      // conflict, so concurrent contenders may both lose but cannot both enter.
      // Unique names make dead-owner reclamation safe: a new owner never reuses
      // the file being removed. No await occurs anywhere in the critical path.
      for (const entry of fs.readdirSync(directory)) {
        if (!entry.startsWith(prefix) || entry === path.basename(candidate)) continue;
        const other = path.join(directory, entry);
        if (!assertRegularFile(other)) continue;
        const match = /^(\d+)\.([a-f0-9]{32})\.lock$/.exec(entry.slice(prefix.length));
        const pid = match ? Number(match[1]) : NaN;
        if (!Number.isSafeInteger(pid) || pid <= 0) throw new Error(`Invalid workflow lock owner: ${entry}`);
        if (processAlive(pid)) throw new WorkflowConflictError(`Workflow store is locked: ${name}`);
        try { fs.unlinkSync(other); } catch (error) {
          if ((error as NodeJS.ErrnoException).code !== 'ENOENT') throw error;
        }
      }
      this.assertDirectories();
      return release;
    } catch (error) {
      this.assertDirectories();
      assertRegularFile(candidate);
      fs.unlinkSync(candidate);
      throw error;
    }
  }
}

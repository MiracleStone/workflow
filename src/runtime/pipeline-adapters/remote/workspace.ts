import { createHash, randomBytes } from 'node:crypto';
import { execFileSync } from 'node:child_process';
import fs from 'node:fs';
import path from 'node:path';

export interface WorkspaceFile {
  path: string;
  content: string;
  /** SHA-256 of the original file bytes, before base64 encoding. */
  hash: string;
  executable?: boolean;
}

export interface WorkspaceSnapshot { files: WorkspaceFile[]; hash: string }
export interface WorkspaceChange { path: string; beforeHash: string | null; file: WorkspaceFile | null }

export const DEFAULT_WORKSPACE_MAX_BYTES = 64 * 1024 * 1024;
const EXCLUDED = new Set(['.git', 'node_modules', 'generated', '.cache', '.aws', '.ssh', '.codex',
  'dist', '_cache', '.next', '.expo', '.turbo', 'coverage', 'test-results']);
const HASH = /^[a-f0-9]{64}$/;
const INVALID_BASE64 = /[^A-Za-z0-9+/=]/;

function hash(bytes: Buffer | string): string { return createHash('sha256').update(bytes).digest('hex'); }
function executable(file: WorkspaceFile): boolean { return file.executable === true; }
function limit(value: number | null = DEFAULT_WORKSPACE_MAX_BYTES): number | null {
  if (value === null) return null;
  if (!Number.isSafeInteger(value) || value < 1) throw new Error('Workspace maxBytes must be a positive integer');
  return value;
}

function checkedPath(value: unknown): string {
  if (typeof value !== 'string' || !value || value.length > 4096 || value.includes('\\')
    || /[\x00-\x1f<>:"|?*]/.test(value) || value.startsWith('/')) throw new Error('Invalid workspace path');
  const parts = value.split('/');
  if (parts.some(part => !part || part === '.' || part === '..' || /[. ]$/.test(part)
    || /^(?:con|prn|aux|nul|com[0-9]|lpt[0-9])(?:\.|$)/i.test(part))) throw new Error(`Invalid workspace path: ${value}`);
  return value;
}

function excluded(value: string): boolean {
  // The caller keeps appending progress to this file while its selected inputs
  // execute remotely. Its location follows any configured idea state prefix.
  return /(?:^|\/)in-progress\/[^/]+\.log$/i.test(value)
    || value.split('/').some(part => EXCLUDED.has(part.toLowerCase())
    || (/^\.env(?:\.|$)/i.test(part) && !/(?:^|\.)example(?:\.|$)/i.test(part)));
}

function acceptedPath(value: unknown): string {
  const result = checkedPath(value);
  if (excluded(result)) throw new Error(`Excluded workspace path: ${result}`);
  return result;
}

function lstat(value: string): fs.Stats | null {
  try { return fs.lstatSync(value); }
  catch (error) { if (['ENOENT', 'ENOTDIR'].includes((error as NodeJS.ErrnoException).code ?? '')) return null; throw error; }
}

/** Check every existing component, including a junction used as the root. */
function assertNoLinks(value: string): void {
  const absolute = path.resolve(value), parsed = path.parse(absolute);
  let current = parsed.root;
  for (const part of absolute.slice(parsed.root.length).split(path.sep)) {
    if (!part) continue;
    current = path.join(current, part);
    const stat = lstat(current);
    if (stat?.isSymbolicLink()) throw new Error(`Workspace path contains a link: ${current}`);
  }
}

function rootPath(root: string, allowMissing = false): string {
  const result = path.resolve(root);
  assertNoLinks(result);
  const stat = lstat(result);
  if (!stat && allowMissing) return result;
  if (!stat?.isDirectory()) throw new Error('Workspace root must be a real directory');
  return result;
}

function destination(root: string, relative: string): string {
  const result = path.resolve(root, ...acceptedPath(relative).split('/'));
  const scope = path.relative(root, result);
  if (!scope || scope.startsWith(`..${path.sep}`) || scope === '..' || path.isAbsolute(scope)) throw new Error('Workspace path escapes root');
  assertNoLinks(result);
  return result;
}

function assertExistingCase(root: string, relative: string): void {
  let parent = root;
  for (const part of relative.split('/')) {
    const stat = lstat(parent);
    if (!stat?.isDirectory()) return;
    assertNoLinks(parent);
    const existing = fs.readdirSync(parent).find(name => name.toLowerCase() === part.toLowerCase());
    if (existing !== undefined && existing !== part) throw new Error(`Workspace path case collision: ${relative}`);
    parent = path.join(parent, part);
  }
}

function manifestHash(files: readonly WorkspaceFile[]): string {
  return hash(JSON.stringify([...files].sort((a, b) => a.path < b.path ? -1 : a.path > b.path ? 1 : 0)
    .map(file => [file.path, file.hash, executable(file)])));
}

function validateFiles(files: unknown, maxBytes: number | null): asserts files is WorkspaceFile[] {
  if (!Array.isArray(files) || (maxBytes !== null && files.length > 100_000)) throw new Error('Invalid workspace files');
  const names = new Set<string>();
  const spellings = new Map<string, string>();
  let bytes = 0;
  for (const file of files as WorkspaceFile[]) {
    if (!file || typeof file !== 'object' || typeof file.content !== 'string' || typeof file.hash !== 'string'
      || !HASH.test(file.hash) || (file.executable !== undefined && typeof file.executable !== 'boolean')) throw new Error('Invalid workspace file');
    acceptedPath(file.path);
    const folded = file.path.toLowerCase();
    if (names.has(folded)) throw new Error(`Workspace path case collision: ${file.path}`);
    names.add(folded);
    const parts = file.path.split('/');
    for (let index = 1; index <= parts.length; index++) {
      const original = parts.slice(0, index).join('/'), key = original.toLowerCase();
      const existing = spellings.get(key);
      if (existing !== undefined && existing !== original) throw new Error(`Workspace path case collision: ${file.path}`);
      spellings.set(key, original);
    }
    // Check encoded size before decoding an untrusted, potentially large frame.
    if ((maxBytes !== null && file.content.length > Math.ceil((maxBytes - bytes) / 3) * 4 + 4) || INVALID_BASE64.test(file.content)) throw new Error('Workspace content exceeds maxBytes or has invalid base64');
    const content = Buffer.from(file.content, 'base64');
    bytes += content.length;
    if (maxBytes !== null && bytes > maxBytes) throw new Error('Workspace content exceeds maxBytes');
    if (content.toString('base64') !== file.content || hash(content) !== file.hash) throw new Error(`Workspace file hash/base64 mismatch: ${file.path}`);
  }
  for (const file of files as WorkspaceFile[]) {
    const parts = file.path.toLowerCase().split('/');
    for (let index = 1; index < parts.length; index++) {
      if (names.has(parts.slice(0, index).join('/'))) throw new Error(`Workspace file/directory collision: ${file.path}`);
    }
  }
}

export function validateSnapshot(snapshot: WorkspaceSnapshot, maxBytes?: number | null): void {
  const maximum = limit(maxBytes);
  if (!snapshot || typeof snapshot !== 'object' || typeof snapshot.hash !== 'string' || !HASH.test(snapshot.hash)) throw new Error('Invalid workspace snapshot');
  validateFiles(snapshot.files, maximum);
  if (manifestHash(snapshot.files) !== snapshot.hash) throw new Error('Workspace snapshot hash mismatch');
}

function gitEnvironment(): NodeJS.ProcessEnv {
  const env = { ...process.env };
  for (const key of Object.keys(env)) if (key.startsWith('GIT_')) delete env[key];
  return env;
}

function gitFiles(root: string): { names: string[]; modes: Map<string, boolean> } | null {
  if (!lstat(path.join(root, '.git'))) return null;
  const options = { cwd: root, encoding: 'utf8' as const, env: gitEnvironment(), windowsHide: true, maxBuffer: 32 * 1024 * 1024 };
  const names = execFileSync('git', ['-c', 'core.fsmonitor=false', 'ls-files', '--cached', '--others', '--exclude-standard', '-z'], options).split('\0').filter(Boolean);
  const modes = new Map<string, boolean>();
  if (process.platform === 'win32') {
    for (const entry of execFileSync('git', ['-c', 'core.fsmonitor=false', 'ls-files', '--stage', '-z'], options).split('\0').filter(Boolean)) {
      const match = /^(\d+) [a-f0-9]+ (\d)\t([\s\S]+)$/.exec(entry);
      if (!match || match[2] !== '0') throw new Error('Cannot capture a workspace with unresolved Git index entries');
      modes.set(match[3]!, match[1] === '100755');
    }
  }
  return { names, modes };
}

function walk(root: string, relative: string, names: Set<string>): void {
  if (relative && excluded(checkedPath(relative))) return;
  const absolute = relative ? destination(root, relative) : root;
  const stat = lstat(absolute);
  if (!stat) return;
  if (stat.isSymbolicLink()) throw new Error(`Workspace path contains a link: ${relative}`);
  if (stat.isFile()) { names.add(relative); return; }
  if (!stat.isDirectory()) throw new Error(`Workspace path is not a regular file/directory: ${relative}`);
  for (const name of fs.readdirSync(absolute)) walk(root, relative ? `${relative}/${name}` : name, names);
}

/**
 * With includePaths, capture only those relative files/directories (explicit
 * selections may include Git-ignored source). Otherwise capture Git tracked +
 * non-ignored untracked files, or recursively capture a non-Git directory.
 * Credentials, build caches and active pipeline logs are always excluded. An
 * existing root .commit-summary.md is always included as repair/delivery context,
 * even when ignored or outside includePaths; other ignored files stay excluded
 * unless explicitly selected. Snapshot identity includes path and executable
 * mode; individual file hashes address raw content bytes.
 */
export function captureWorkspace(root: string, options: { includePaths?: string[]; maxBytes?: number | null } = {}): WorkspaceSnapshot {
  const directory = rootPath(root), maximum = limit(options.maxBytes), names = new Set<string>();
  const git = gitFiles(directory);
  if (options.includePaths !== undefined) {
    if (!Array.isArray(options.includePaths)) throw new Error('Workspace includePaths must be an array');
    for (const relative of options.includePaths) walk(directory, checkedPath(relative), names);
  } else if (git) {
    for (const relative of git.names) {
      checkedPath(relative);
      if (excluded(relative)) continue;
      const absolute = destination(directory, relative), stat = lstat(absolute);
      if (!stat) continue; // A tracked deletion is absent from the current input.
      if (!stat.isFile()) throw new Error(`Workspace input is not a regular file: ${relative}`);
      names.add(relative);
    }
  } else walk(directory, '', names);
  const summary = destination(directory, '.commit-summary.md');
  const summaryStat = lstat(summary);
  if (summaryStat) {
    if (!summaryStat.isFile()) throw new Error('Workspace commit summary must be a regular file');
    names.add('.commit-summary.md');
  }
  const files: WorkspaceFile[] = [];
  let bytes = 0;
  for (const relative of [...names].sort()) {
    const absolute = destination(directory, relative), stat = fs.lstatSync(absolute);
    if (!stat.isFile()) throw new Error(`Workspace input is not a regular file: ${relative}`);
    bytes += stat.size;
    if (maximum !== null && bytes > maximum) throw new Error('Workspace content exceeds maxBytes');
    const content = fs.readFileSync(absolute);
    const isExecutable = process.platform === 'win32' ? git?.modes.get(relative) === true : Boolean(stat.mode & 0o111);
    files.push({ path: relative, content: content.toString('base64'), hash: hash(content), ...(isExecutable ? { executable: true } : {}) });
  }
  const result = { files, hash: manifestHash(files) };
  validateSnapshot(result, maximum);
  return result;
}

function mkdirParents(directory: string, created: string[]): void {
  assertNoLinks(directory);
  const existing = lstat(directory);
  if (existing) {
    if (!existing.isDirectory()) throw new Error(`Workspace parent is not a directory: ${directory}`);
    return;
  }
  mkdirParents(path.dirname(directory), created);
  fs.mkdirSync(directory);
  created.push(directory);
}

function atomicWrite(root: string, relative: string, content: Buffer, mode: number, created: string[]): void {
  const target = destination(root, relative);
  mkdirParents(path.dirname(target), created);
  assertNoLinks(target);
  const temporary = path.join(path.dirname(target), `.nomi-write-${randomBytes(16).toString('hex')}`);
  try {
    const descriptor = fs.openSync(temporary, 'wx', mode);
    try { fs.writeFileSync(descriptor, content); fs.fsyncSync(descriptor); }
    finally { fs.closeSync(descriptor); }
    fs.chmodSync(temporary, mode);
    assertNoLinks(target);
    fs.renameSync(temporary, target);
  } finally { if (lstat(temporary)) fs.unlinkSync(temporary); }
}

export function materializeWorkspace(root: string, snapshot: WorkspaceSnapshot, maxBytes?: number | null): void {
  validateSnapshot(snapshot, maxBytes);
  const directory = rootPath(root, true), created: string[] = [];
  if (!lstat(directory)) mkdirParents(directory, created);
  try {
    if (captureWorkspace(directory, { maxBytes }).files.length) throw new Error('Materialization requires an empty workspace');
    applyWorkspaceChanges(directory, { files: [], hash: manifestHash([]) }, snapshot.files.map(file => (
      { path: file.path, beforeHash: null, file }
    )), { maxBytes });
  } catch (error) {
    for (const item of created.reverse()) if (lstat(item)?.isDirectory() && !fs.readdirSync(item).length) fs.rmdirSync(item);
    throw error;
  }
}

/** Run on the isolated, materialized remote directory; collect all safe output. */
export function diffWorkspace(root: string, baseline: WorkspaceSnapshot, maxBytes?: number | null): WorkspaceChange[] {
  validateSnapshot(baseline, maxBytes);
  const current = captureWorkspace(root, { maxBytes });
  const before = new Map(baseline.files.map(file => [file.path, file]));
  // Windows cannot express POSIX executable bits. Preserve the input's declared
  // mode there; a Git-aware consumer owns index mode changes when applying output.
  if (process.platform === 'win32') for (const file of current.files) {
    if (before.get(file.path)?.executable) file.executable = true;
  }
  const after = new Map(current.files.map(file => [file.path, file]));
  const result: WorkspaceChange[] = [];
  for (const relative of [...new Set([...before.keys(), ...after.keys()])].sort()) {
    const previous = before.get(relative), file = after.get(relative);
    if (previous?.hash !== file?.hash || Boolean(previous?.executable) !== Boolean(file?.executable)) {
      result.push({ path: relative, beforeHash: previous?.hash ?? null, file: file ?? null });
    }
  }
  return result;
}

/**
 * Validate every selected input before any write by default. Independent goal
 * workers may check only changed input files; unchanged local files remain
 * untouched, and a new remote path colliding with one is a conflict. Roll back
 * only writes made by this operation if a filesystem write fails.
 */
export function applyWorkspaceChanges(root: string, baseline: WorkspaceSnapshot, changes: WorkspaceChange[],
  options: { conflictScope?: 'all-inputs' | 'changed-files'; maxBytes?: number | null } = {}): void {
  const maximum = limit(options.maxBytes);
  validateSnapshot(baseline, maximum);
  const directory = rootPath(root), initial = new Map(baseline.files.map(file => [file.path, file]));
  if (!Array.isArray(changes)) throw new Error('Invalid workspace changes');
  if (options.conflictScope !== undefined && !['all-inputs', 'changed-files'].includes(options.conflictScope)) throw new Error('Invalid workspace conflict scope');
  // Validate the change list before selecting baseline paths from untrusted data.
  for (const change of changes) {
    if (!change || typeof change !== 'object' || Array.isArray(change) || typeof change.path !== 'string'
      || !(change.beforeHash === null || typeof change.beforeHash === 'string')
      || !(change.file === null || (change.file && typeof change.file === 'object' && !Array.isArray(change.file)))) throw new Error('Invalid workspace change');
    acceptedPath(change.path);
  }
  const changedPaths = new Set(changes.map(change => change.path));
  const git = process.platform === 'win32' ? gitFiles(directory) : null;
  for (const file of baseline.files) {
    if (options.conflictScope === 'changed-files' && !changedPaths.has(file.path)) continue;
    assertExistingCase(directory, file.path);
    const absolute = destination(directory, file.path), stat = lstat(absolute);
    if (!stat?.isFile() || hash(fs.readFileSync(absolute)) !== file.hash
      || (process.platform !== 'win32' && Boolean(stat.mode & 0o111) !== executable(file))
      || (process.platform === 'win32' && git?.modes.has(file.path) && git.modes.get(file.path) !== executable(file))) {
      throw new Error(`Workspace baseline changed: ${file.path}`);
    }
  }
  const final = new Map(initial), touched = new Set<string>();
  for (const change of changes) {
    if (!change || typeof change !== 'object') throw new Error('Invalid workspace change');
    acceptedPath(change.path);
    assertExistingCase(directory, change.path);
    if (touched.has(change.path.toLowerCase())) throw new Error(`Duplicate/case-colliding workspace change: ${change.path}`);
    touched.add(change.path.toLowerCase());
    const previous = initial.get(change.path);
    if (change.beforeHash !== (previous?.hash ?? null)) throw new Error(`Workspace beforeHash mismatch: ${change.path}`);
    const target = destination(directory, change.path);
    if (!previous && lstat(target)) throw new Error(`New workspace path already exists: ${change.path}`);
    if (change.file === null) {
      if (!previous) throw new Error(`Cannot delete an absent workspace file: ${change.path}`);
      final.delete(change.path);
    } else {
      if (!change.file || change.file.path !== change.path) throw new Error('Workspace change/file path mismatch');
      final.set(change.path, change.file);
    }
  }
  validateFiles([...final.values()], maximum);
  // Reject blocked parents before deleting or replacing any source file.
  for (const change of changes) {
    if (!change.file) continue;
    let parent = path.dirname(destination(directory, change.path));
    while (parent !== directory) {
      const stat = lstat(parent);
      const relative = path.relative(directory, parent).split(path.sep).join('/');
      if (stat && !stat.isDirectory() && !changes.some(item => item.path === relative && item.file === null)) throw new Error(`Workspace parent is not a directory: ${relative}`);
      parent = path.dirname(parent);
    }
  }
  const backups = new Map<string, { content: Buffer; mode: number }>();
  for (const change of changes) if (initial.has(change.path)) {
    const target = destination(directory, change.path);
    backups.set(change.path, { content: fs.readFileSync(target), mode: fs.lstatSync(target).mode & 0o777 });
  }
  const modified: string[] = [], created: string[] = [];
  try {
    for (const change of changes) if (!change.file) {
      fs.unlinkSync(destination(directory, change.path));
      modified.push(change.path);
    }
    for (const change of changes) if (change.file) {
      const mode = (backups.get(change.path)?.mode ?? 0o644) & ~0o111 | (executable(change.file) ? 0o111 : 0);
      atomicWrite(directory, change.path, Buffer.from(change.file.content, 'base64'), mode, created);
      modified.push(change.path);
    }
  } catch (error) {
    const rollbackErrors: unknown[] = [];
    for (const relative of [...modified].reverse()) {
      try {
        const target = destination(directory, relative);
        const stat = lstat(target);
        if (stat) {
          const expected = changes.find(change => change.path === relative)?.file;
          if (!stat.isFile() || !expected || hash(fs.readFileSync(target)) !== expected.hash) throw new Error(`Workspace changed during rollback: ${relative}`);
          fs.unlinkSync(target);
        }
      } catch (rollbackError) { rollbackErrors.push(rollbackError); }
    }
    for (const item of [...created].reverse()) {
      try { if (lstat(item)?.isDirectory() && !fs.readdirSync(item).length) fs.rmdirSync(item); }
      catch (rollbackError) { rollbackErrors.push(rollbackError); }
    }
    for (const relative of modified) {
      const backup = backups.get(relative);
      if (!backup) continue;
      try {
        if (lstat(destination(directory, relative))) throw new Error(`Workspace changed during rollback: ${relative}`);
        atomicWrite(directory, relative, backup.content, backup.mode, []);
      } catch (rollbackError) { rollbackErrors.push(rollbackError); }
    }
    if (rollbackErrors.length) throw new AggregateError([error, ...rollbackErrors], 'Workspace write failed; rollback could not restore every file');
    throw error;
  }
}

import fs from 'node:fs';
import path from 'node:path';
import type { Readable } from 'node:stream';
import { StringDecoder } from 'node:string_decoder';

export interface CliLaunch {
  command: string;
  prefixArgs: string[];
}

/** Resolve installed Windows npm entrypoints without running a cmd shell. */
export function resolveCliLaunch(
  command: string,
  packageNames: readonly string[] = [],
  env: NodeJS.ProcessEnv = process.env,
  platform: NodeJS.Platform = process.platform,
): CliLaunch {
  if (platform !== 'win32') return { command, prefixArgs: [] };
  const searchPath = env.PATH ?? env.Path ?? Object.entries(env).find(([key]) => key.toLowerCase() === 'path')?.[1] ?? '';
  const regular = (file: string): boolean => {
    try { return fs.statSync(file).isFile(); } catch { return false; }
  };
  if (path.isAbsolute(command) && path.extname(command).toLowerCase() === '.exe' && regular(command)) {
    return { command, prefixArgs: [] };
  }
  const commandName = path.basename(command).replace(/\.(?:exe|cmd)$/i, '');
  const entries = path.isAbsolute(command) ? [path.dirname(command)] : searchPath.split(';');
  for (const entry of entries) {
    const directory = entry.replace(/^"|"$/g, '');
    if (!directory || !path.isAbsolute(directory)) continue;
    const native = path.join(directory, `${commandName}.exe`);
    if (regular(native)) return { command: native, prefixArgs: [] };
    if (!regular(path.join(directory, `${commandName}.cmd`))) continue;
    for (const packageName of packageNames) {
      for (const packageRoot of [path.join(directory, 'node_modules', packageName), path.resolve(directory, '..', packageName)]) {
        try {
          const manifestFile = path.join(packageRoot, 'package.json');
          if (fs.statSync(manifestFile).size > 128 * 1024) continue;
          const manifest = JSON.parse(fs.readFileSync(manifestFile, 'utf8')) as { name?: string; bin?: string | Record<string, string> };
          if (manifest.name !== packageName) continue;
          const script = typeof manifest.bin === 'string' ? manifest.bin : manifest.bin?.[commandName];
          if (typeof script !== 'string' || !/\.(?:cjs|mjs|js)$/i.test(script) || path.isAbsolute(script)) continue;
          const file = path.resolve(packageRoot, script), relative = path.relative(packageRoot, file);
          if (relative === '..' || relative.startsWith(`..${path.sep}`) || !regular(file)) continue;
          return { command: process.execPath, prefixArgs: [file] };
        } catch { /* The next installed package or PATH entry may provide the CLI. */ }
      }
    }
  }
  // Never turn a failed resolution into shell:true or an installation attempt.
  throw new Error(`No shell-free Windows entrypoint found for ${command}; install a native executable or a supported npm CLI beforehand`);
}

export function oneLine(value: string, maximum = 800): string {
  const compact = value.replace(/\s+/g, ' ').trim();
  return compact.length > maximum ? `${compact.slice(0, maximum - 1)}…` : compact;
}

/** Strict LF JSONL, including split UTF-8 characters and Unicode separators. */
export function readCliJsonLines(
  stream: Readable,
  onEvent: (event: Record<string, unknown>) => void,
  onError: (message: string) => void,
  maximumFrameBytes = 8 * 1024 * 1024,
): { finish(): void } {
  const decoder = new StringDecoder('utf8');
  let buffer = '', failed = false, ended = false;
  const fail = (message: string) => { if (!failed) { failed = true; buffer = ''; onError(message); } };
  const record = (line: string) => {
    if (!line.trim() || failed) return;
    if (Buffer.byteLength(line, 'utf8') > maximumFrameBytes) { fail('CLI JSONL frame exceeds limit'); return; }
    try {
      const event: unknown = JSON.parse(line);
      if (!event || typeof event !== 'object' || Array.isArray(event)) throw new Error('object expected');
      onEvent(event as Record<string, unknown>);
    } catch { fail('invalid CLI JSONL event'); }
  };
  const drain = () => {
    let newline;
    while (!failed && (newline = buffer.indexOf('\n')) !== -1) {
      const line = buffer.slice(0, newline).replace(/\r$/, '');
      buffer = buffer.slice(newline + 1); record(line);
    }
    if (!failed && Buffer.byteLength(buffer, 'utf8') > maximumFrameBytes) fail('CLI JSONL frame exceeds limit');
  };
  stream.on('data', (chunk: Buffer | string) => {
    if (!failed && !ended) { buffer += typeof chunk === 'string' ? chunk : decoder.write(chunk); drain(); }
  });
  const finish = () => {
    if (ended) return;
    ended = true;
    if (!failed) { buffer += decoder.end(); drain(); if (buffer) record(buffer); buffer = ''; }
  };
  stream.once('end', finish);
  stream.on('error', () => fail('CLI stdout stream failed'));
  return { finish };
}

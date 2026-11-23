import { readdir, readFile } from "node:fs/promises";
import { lstatSync, readFileSync, realpathSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { createRequire } from "node:module";
import { spawnSync } from "node:child_process";
import type { TeamConfig } from "./contracts.js";
import { hash, canonical, assert } from "./util.js";
import { parseTestedCodexVersion } from "./protocol.js";
import { loadArtifactAccess } from "./artifact-access.js";
import { loadTrustedCommands } from "./commands.js";
import { loadPrivatePeerConfig } from "./private-peer.js";
import { loadWorkspacePolicy } from "./workspace-policy.js";

export function assertBackendRuntime(config: TeamConfig) {
  assertCodexVersion(config);
}

export function parseCodexExecutableOverride(value: unknown, provider: NonNullable<TeamConfig["backend"]>["provider"] = "codex") {
  if (value === undefined) return undefined;
  assert(provider === "codex", "codex_executable_override_requires_codex");
  assert(value !== null && typeof value === "object" && Object.keys(value).sort().join() === "path,sha256", "invalid_codex_executable_override");
  const { path: executable, sha256 } = value as Record<string, unknown>;
  assert(typeof executable === "string" && executable.length < 32768 && !executable.includes("\0") && path.isAbsolute(executable)
    && (process.platform !== "win32" || /^[a-z]:[\\/][^:]*$/i.test(executable))
    && typeof sha256 === "string" && /^[a-f0-9]{64}$/.test(sha256), "invalid_codex_executable_override");
  return { path: path.resolve(executable), sha256 };
}

function checkedCodexExecutableOverride(config: TeamConfig) {
  const pin = parseCodexExecutableOverride(config.codexExecutableOverride, config.backend?.provider);
  if (!pin) return undefined;
  assert(lstatSync(pin.path, { throwIfNoEntry: false })?.isFile(), "codex_executable_override_not_file");
  const real = realpathSync.native(pin.path);
  assert(real === pin.path || process.platform === "win32" && real.toLowerCase() === pin.path.toLowerCase(), "codex_executable_override_not_file");
  return pin;
}

function checkCodexExecutableDigest(data: Buffer, pin: NonNullable<TeamConfig["codexExecutableOverride"]>): string {
  const sha256 = hash(data);
  assert(sha256 === pin.sha256, "codex_executable_override_sha256_mismatch");
  return sha256;
}

export async function resolveCodexExecutable(config: TeamConfig): Promise<string> {
  const pin = checkedCodexExecutableOverride(config);
  if (!pin) return config.executable;
  checkCodexExecutableDigest(await readFile(pin.path), pin);
  return pin.path;
}

export async function backendExecutableHash(config: TeamConfig): Promise<string> {
  const backend = config.backend;
  const pin = checkedCodexExecutableOverride(config);
  if (pin) return checkCodexExecutableDigest(await readFile(pin.path), pin);
  if (!backend || backend.provider === "codex") return hash(await readFile(config.executable));
  if (backend.provider === "opencode") return hash(await readFile(backend.executable));
  if (backend.provider === "dsh") {
    const runtimeFiles: Record<string, string> = {};
    for (const [file, expected] of Object.entries(backend.runtimeFiles ?? {})) {
      const actual = hash(await readFile(file));
      assert(actual === expected, "locked_backend_runtime_changed"); runtimeFiles[file] = actual;
    }
    return hash(canonical({ executableHash: hash(await readFile(backend.executable)), args: backend.executableArgs ?? [], runtimeFiles }));
  }
  return hash(canonical(backend));
}

export function assertCodexVersion(config: TeamConfig) {
  const pin = checkedCodexExecutableOverride(config);
  if (config.backend && config.backend.provider !== "codex") return;
  if (pin) checkCodexExecutableDigest(readFileSync(pin.path), pin);
  const version = spawnSync(pin?.path ?? config.executable, ["--version"], { encoding: "utf8", windowsHide: true, timeout: 10000, maxBuffer: 16384 });
  assert(!version.error && version.status === 0 && parseTestedCodexVersion(version.stdout) !== undefined, "codex_version_unsupported");
}

export async function runtimeHash(config: TeamConfig): Promise<string> {
  const directory = path.dirname(fileURLToPath(import.meta.url));
  const parts: string[] = [];
  await collect(directory, directory, "runtime");
  const root = path.resolve(directory, "../..");
  const nativeRoot = path.join(root, "native/bin/Release/net10.0");
  for (const file of (await readdir(nativeRoot)).filter((name) => /\.(exe|dll|json)$/.test(name)))
    parts.push(`${file}:${hash(await readFile(path.join(root, "native/bin/Release/net10.0", file)))}`);
  parts.push(`package:${hash(await readFile(path.join(root, "package.json")))}`);
  parts.push(`node:${hash(await readFile(process.execPath))}`);
  if (!config.backend || config.backend.provider === "codex")
    parts.push(`codex:${await backendExecutableHash(config)}:${canonical(config.executableArgs)}`);
  else {
    parts.push(`backend:${canonical(config.backend)}:${await backendExecutableHash(config)}`);
    if (config.backend.provider === "opencode" && config.backend.configFile)
      parts.push(`backend-config:${hash(await readFile(config.backend.configFile))}`);
  }
  const artifacts = await loadArtifactAccess(config);
  if (artifacts) parts.push(`artifact-binding:${canonical(artifacts.binding)}`);
  const commands = await loadTrustedCommands(config);
  const privatePeer = await loadPrivatePeerConfig(config);
  const workspace = await loadWorkspacePolicy(config);
  if (workspace) parts.push("workspace:" + workspace.binding);
  if (privatePeer) parts.push("private-peer:" + privatePeer.binding);
  if (commands) parts.push(`command-binding:${canonical(commands.binding)}`);
  async function collect(base: string, directory: string, label: string): Promise<void> {
    for (const entry of await readdir(directory, { withFileTypes: true })) {
      const file = path.join(directory, entry.name);
      if (entry.isDirectory()) await collect(base, file, label);
      else if (/\.(ts|js|cjs|mjs)$/.test(entry.name)) parts.push(`${label}/${path.relative(base, file).replaceAll("\\", "/")}:${hash(await readFile(file))}`);
    }
  }
  if (config.backend?.provider === "pi" || config.backend?.provider === "opencode") {
    const sdk = config.backend.provider === "pi" ? "@earendil-works/pi-coding-agent" : "@opencode-ai/sdk";
    const sdkDirectory = path.dirname(fileURLToPath(import.meta.resolve(sdk)));
    await collect(sdkDirectory, sdkDirectory, sdk);
    parts.push(`${sdk}/package.json:${hash(await readFile(path.join(sdkDirectory, "..", "package.json")))}`);
  }
  const require = createRequire(import.meta.url);
  const workflow = path.dirname(require.resolve("@nomi-ai/workflow"));
  await collect(workflow, workflow, "workflow");
  parts.push(`workflow/package.json:${hash(await readFile(path.join(workflow, "..", "package.json")))}`);
  const yaml = path.dirname(require.resolve("yaml"));
  await collect(yaml, yaml, "yaml");
  parts.push(`yaml/package.json:${hash(await readFile(path.join(yaml, "..", "package.json")))}`);
  const ws = path.dirname(require.resolve("ws"));
  await collect(ws, ws, "ws");
  parts.push(`ws/package.json:${hash(await readFile(path.join(ws, "package.json")))}`);
  const link = path.dirname(require.resolve("@nomi/agent-link"));
  const metadata = JSON.parse(await readFile(path.join(link, "package.json"), "utf8")) as { files: string[] };
  parts.push(`agent-link/package.json:${hash(await readFile(path.join(link, "package.json")))}`);
  for (const file of metadata.files.filter((f) => f.endsWith(".cjs")))
    parts.push(`agent-link/${file}:${hash(await readFile(path.join(link, file)))}`);
  parts.sort();
  return hash(parts.join("\n") + process.version);
}

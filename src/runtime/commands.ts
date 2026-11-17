import path from "node:path";
import { readFile, lstat } from "node:fs/promises";
import type { TeamConfig, Task } from "./contracts.js";
import { assertArtifactPath, hashArtifactFile } from "./lan-store.js";
import { assert, canonical, hash } from "./util.js";

export interface TrustedCommand {
  executable: string;
  executableSha256: string;
  args: string[];
  files: Record<string, string>;
  timeoutMs?: number;
  effects: "isolated-workspace";
  interactive: false;
  network: false;
}
export interface CommandBinding { files: Record<string, string> }

export async function loadTrustedCommands(config: TeamConfig): Promise<{ commands: Record<string, TrustedCommand>; binding: CommandBinding } | undefined> {
  if (!config.commandPolicyFile) return;
  const files: Record<string, string> = {};
  async function inspect(file: string, expected?: string): Promise<string> {
    assert(path.isAbsolute(file), "command_policy_invalid");
    const inspected = files[path.resolve(file)];
    if (inspected) { assert(!expected || expected === inspected, "locked_command_tool_changed"); return inspected; }
    const relative = path.relative(config.workspaceRoot, path.resolve(file));
    assert(relative === ".." || relative.startsWith(`..${path.sep}`) || path.isAbsolute(relative), "command_tool_in_workspace");
    await assertArtifactPath(file, "file");
    assert((await lstat(file)).size <= 512 * 1024 ** 2, "command_tool_size_limit");
    const digest = (await hashArtifactFile(file)).sha256;
    assert(!expected || digest === expected, "locked_command_tool_changed");
    files[path.resolve(file)] = digest; return digest;
  }
  await inspect(config.commandPolicyFile);
  const data = await readFile(config.commandPolicyFile); assert(data.length <= 64 * 1024, "command_policy_invalid");
  const value = JSON.parse(data.toString()) as { protocol: unknown; commands: Record<string, TrustedCommand> };
  assert(value?.protocol === "agents-team-closed-commands-v1" && value.commands && typeof value.commands === "object" && !Array.isArray(value.commands)
    && Object.keys(value.commands).length > 0 && Object.keys(value.commands).length <= 32, "command_policy_invalid");
  for (const [name, command] of Object.entries(value.commands)) {
    assert(/^[a-zA-Z0-9][a-zA-Z0-9._-]{0,100}$/.test(name) && !["constructor", "prototype", "__proto__"].includes(name), "command_policy_invalid");
    const keys = "args,effects,executable,executableSha256,files,interactive,network";
    assert(command && Object.keys(command).sort().join() === (command.timeoutMs === undefined ? keys : keys + ",timeoutMs")
      && command.effects === "isolated-workspace" && command.network === false && command.interactive === false
      && (command.timeoutMs === undefined ? config.unboundedExecution === true :
        Number.isSafeInteger(command.timeoutMs) && command.timeoutMs >= 100 &&
        (config.unboundedExecution || command.timeoutMs <= config.maxTurnMs!))
      && Array.isArray(command.args) && command.args.length <= 64 && command.args.every(arg => typeof arg === "string" && arg.length < 32768 && !arg.includes("\0"))
      && command.files && typeof command.files === "object" && !Array.isArray(command.files) && Object.keys(command.files).length <= 64
      && /^[a-f0-9]{64}$/.test(command.executableSha256), "command_policy_invalid");
    await inspect(command.executable, command.executableSha256);
    for (const [file, digest] of Object.entries(command.files)) { assert(/^[a-f0-9]{64}$/.test(digest), "command_policy_invalid"); await inspect(file, digest); }
    for (const arg of command.args) if (path.isAbsolute(arg)) assert(Object.hasOwn(command.files, arg), "command_argument_unbound");
  }
  assert(files[path.resolve(config.commandPolicyFile)] === hash(data), "command_policy_changed");
  return { commands: value.commands, binding: { files } };
}

export async function trustedCommand(config: TeamConfig, task: Task, binding?: CommandBinding): Promise<TrustedCommand | undefined> {
  if (!task.execution) return;
  const policy = await loadTrustedCommands(config), command = policy?.commands[task.execution.command];
  assert(canonical(policy?.binding ?? null) === canonical(binding ?? null), "locked_command_policy_changed");
  assert(command, "trusted_command_missing");
  assert(!task.peers?.length && task.demand.exclusive.length === 0 && task.role === "worker", "closed_command_scope_rejected");
  return command;
}
export async function checkCommandBinding(config: TeamConfig, expected?: CommandBinding): Promise<CommandBinding | undefined> {
  const binding = (await loadTrustedCommands(config))?.binding;
  assert(canonical(binding ?? null) === canonical(expected ?? null), "locked_command_policy_changed"); return binding;
}
export function closedCommandEnvironment(): NodeJS.ProcessEnv {
  return Object.fromEntries(["SystemRoot", "WINDIR", "TEMP", "TMP", "PATH", "USERDOMAIN", "USERNAME"].filter(key => process.env[key] !== undefined).map(key => [key, process.env[key]!]));
}

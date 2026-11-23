import { readFile, realpath, stat, lstat } from "node:fs/promises";
import path from "node:path";
import { backendExecutableHash, parseCodexExecutableOverride } from "./runtime.js";
import { assert, canonical, hash, json } from "./util.js";
import { loadArtifactAccess, type ArtifactConfigBinding } from "./artifact-access.js";
import { loadTrustedCommands, type CommandBinding } from "./commands.js";
import { loadPrivatePeerConfig } from "./private-peer.js";
import { loadWorkspacePolicy, workspaceRecipeHash } from "./workspace-policy.js";
import { assertArtifactPath, hashArtifactFile } from "./lan-store.js";

export interface Demand {
  memoryBytes: number;
  cpuUnits: number;
  diskBytes: number;
  exclusive: string[];
}
export interface Profile {
  model: string;
  effort: "low" | "medium" | "high" | "xhigh" | "max" | "ultra";
  requireVerifiedTurns?: true;
  sandbox: "read-only" | "workspace-write" | "danger-full-access";
  network: boolean;
}
export interface RemoteWorker {
  configFile: string;
  peerId: string;
  hostId: string;
  runtimeHash: string;
  disconnect: "cancel";
  endpoint: "stable-https" | "temporary-test";
}
export interface ArtifactPolicy {
  backend: "local";
  capacityBytes: number;
  minimumFreeBytes: number;
  temporaryBytes: number;
  maxTransferBytes: number;
  warningRatio: number;
  transportRoots?: string[];
}
export type BackendConfig =
  | { provider: "codex" }
  | { provider: "pi"; providerId: string; agentDir?: string; baseUrl?: string; maxTokens?: number; maxSteps?: number }
  | { provider: "opencode"; executable: string; executableArgs?: string[]; configFile?: string; maxTokens?: number; maxSteps?: number }
  | { provider: "dsh"; executable: string; executableArgs?: string[]; profile?: "sdk-minimal" | "sdk"; maxTokens?: number; maxSteps?: number; runtimeFiles?: Record<string, string> }
  | { provider: "none" };

export interface TeamConfig {
  backend?: BackendConfig;
  teamId: string;
  stateRoot: string;
  workspaceRoot: string;
  executable: string;
  codexExecutableOverride?: { path: string; sha256: string };
  executableArgs: string[];
  codexHome: string;
  capacity: Demand;
  userReserve: Demand;
  observationMaxAgeMs: number;
  groups: Record<
    string,
    { concurrency: number; cooldownMs: number; maxCooldownMs: number }
  >;
  profiles: Record<string, Profile>;
  maxTurnMs?: number;
  unboundedExecution?: true;
  templates: Record<string, { minimum: Demand; maximum: Demand }>;
  remoteWorkers?: Record<string, RemoteWorker>;
  artifacts?: ArtifactPolicy;
  controlPlaneFile?: string;
  readWorkerFile?: string;
  nativeReaderIdleMs?: number;
  artifactBackendFile?: string;
  commandPolicyFile?: string;
  privatePeerFile?: string;
  workspacePolicyFile?: string;
}
export interface Project {
  id: string;
  root: string;
  revision: string;
  inputs: string[];
  assetLockAuthority?: "coordinator";
}
export interface Obligation {
  id: string;
  file: string;
  sha256?: string;
  contains?: string;
  independent: boolean;
}
export interface ArtifactInput {
  task: string;
  obligation: string;
  destination: string;
}
export interface NativePlanHandoff {
  sourceKey: string;
  operationId: string;
  runId: string;
  attemptId: string;
  threadId: string;
  turnId: string;
  planDigest: string;
}

export interface NativeTaskSessionRetry {
  operationId: string;
  nativeOperationId: string;
  attemptId: string;
  threadId: string;
  turnId: string;
  recoveryId: string;
}

export interface Task {
  id: string;
  dependsOn: string[];
  peers?: string[];
  /** Explicit directional native-control grant; peer messaging does not grant steer. */
  steerTargets?: string[];
  assetLocks?: string[];
  promptFile: string;
  cwd: string;
  group: string;
  profile: string;
  role: "worker" | "planner" | "verifier";
  demand: Demand;
  evidence: Obligation[];
  retries: number;
  template: string;
  inputArtifacts: ArtifactInput[];
  worker?: string;
  artifactBytes?: number;
  execution?: { kind: "closed-command"; command: string; disconnect: "cancel" | "finish-local" };
  ephemeral?: true;
  sessionPersistence?: "retained";
  sessionTitle?: string;
  taskSession?: { key: string; role: "developer" | "reviewer"; forbiddenThreadId?: string;
    predecessor?: { operationId: string; threadId: string; handoffTurnId?: string };
    planningHandoff?: NativePlanHandoff; retry?: NativeTaskSessionRetry };
  structuredOutput?: { obligation: string; schema: Record<string, unknown>; workspaceWrites?: true };
}
export interface Contract {
  id: string;
  tasks: Task[];
}
export interface LockedRun {
  id: string;
  project: Project;
  contract: Contract;
  configHash: string;
  sourceHash: string;
  inputHashes: Record<string, string>;
  adapterHash: string;
  executableHash: string;
  createdAt: number;
  workerBindings?: Record<string, { configFile: string; sha256: string }>;
  artifactBinding?: ArtifactConfigBinding;
  commandBinding?: CommandBinding;
  privatePeerBinding?: string;
  workspaceBinding?: string;
  workspaceRecipeHash?: string;
  taskWorkspaceId?: string;
}
function object(value: unknown): asserts value is Record<string, unknown> {
  assert(
    value && typeof value === "object" && !Array.isArray(value),
    "invalid_object",
  );
}
function text(value: unknown): asserts value is string {
  assert(
    typeof value === "string" && value.length > 0 && value.length < 32768,
    "invalid_text",
  );
}
export function safeId(value: unknown): asserts value is string {
  assert(
    typeof value === "string" &&
      /^[a-zA-Z0-9][a-zA-Z0-9._-]{0,100}$/.test(value),
    "invalid_id",
  );
  assert(
    !["constructor", "prototype", "__proto__"].includes(value),
    "invalid_id",
  );
}
function number(
  value: unknown,
  min = 0,
  max = Number.MAX_SAFE_INTEGER,
): asserts value is number {
  assert(
    typeof value === "number" &&
      Number.isFinite(value) &&
      value >= min &&
      value <= max,
    "invalid_number",
  );
}
function strings(value: unknown): asserts value is string[] {
  assert(
    Array.isArray(value) && value.every((x) => typeof x === "string"),
    "invalid_list",
  );
}
export function parseDemand(value: unknown): Demand {
  object(value);
  number(value.memoryBytes);
  number(value.cpuUnits);
  number(value.diskBytes);
  strings(value.exclusive);
  assert(
    value.exclusive.every((x) => /^[a-zA-Z0-9:._/\\-]{1,256}$/.test(x)),
    "invalid_exclusive",
  );
  return {
    memoryBytes: value.memoryBytes,
    cpuUnits: value.cpuUnits,
    diskBytes: value.diskBytes,
    exclusive: [...new Set(value.exclusive)],
  };
}
function parseBackend(value: unknown): BackendConfig {
  object(value);
  assert(["codex", "pi", "opencode", "dsh", "none"].includes(String(value.provider)), "backend_provider_unsupported");
  const allowed = value.provider === "pi" ? ["provider", "providerId", "agentDir", "baseUrl", "maxTokens", "maxSteps"]
    : value.provider === "opencode" ? ["provider", "executable", "executableArgs", "configFile", "maxTokens", "maxSteps"]
    : value.provider === "dsh" ? ["provider", "executable", "executableArgs", "profile", "maxTokens", "maxSteps", "runtimeFiles"] : ["provider"];
  assert(Object.keys(value).every(key => allowed.includes(key)), "backend_configuration_invalid");
  if (value.provider === "pi") text(value.providerId);
  if (value.baseUrl !== undefined) {
    text(value.baseUrl);
    assert(URL.canParse(value.baseUrl), "invalid_backend_base_url");
    const endpoint = new URL(value.baseUrl);
    assert(endpoint.protocol === "https:" && !endpoint.username && !endpoint.password && !endpoint.hash, "invalid_backend_base_url");
  }
  if (value.provider === "opencode" || value.provider === "dsh") text(value.executable);
  if (value.provider === "dsh") {
    assert(value.profile === undefined || value.profile === "sdk-minimal", "backend_profile_unsupported");
    assert(value.maxSteps === undefined, "backend_step_limit_unsupported");
    if (value.runtimeFiles !== undefined) {
      object(value.runtimeFiles);
      assert(Object.keys(value.runtimeFiles).length > 0 && Object.keys(value.runtimeFiles).length <= 16, "invalid_backend_runtime_files");
      for (const [file, digest] of Object.entries(value.runtimeFiles))
        assert(path.isAbsolute(file) && typeof digest === "string" && /^[a-f0-9]{64}$/.test(digest), "invalid_backend_runtime_files");
    }
  }
  for (const key of ["agentDir", "executable", "configFile"]) if (value[key] !== undefined) {
    text(value[key]); assert(path.isAbsolute(value[key]), "absolute_path_required");
  }
  if (value.executableArgs !== undefined) strings(value.executableArgs);
  for (const [key, limit] of [["maxTokens", 4096], ["maxSteps", 128]] as const) if (value[key] !== undefined) {
    number(value[key], 1, limit); assert(Number.isInteger(value[key]), "invalid_backend_budget");
  }
  return value as unknown as BackendConfig;
}
export function parseConfig(value: unknown): TeamConfig {
  object(value);
  const backend = value.backend === undefined ? undefined : parseBackend(value.backend);
  const standalone = backend !== undefined && backend.provider !== "codex";
  const codexExecutableOverride = parseCodexExecutableOverride(value.codexExecutableOverride, backend?.provider);
  safeId(value.teamId);
  text(value.stateRoot);
  const stateRoot = path.resolve(value.stateRoot);
  const workspaceRoot = path.resolve(
    typeof value.workspaceRoot === "string"
      ? value.workspaceRoot
      : `${stateRoot}-workspaces`,
  );
  assert(
    path.isAbsolute(
      typeof value.workspaceRoot === "string"
        ? value.workspaceRoot
        : workspaceRoot,
    ),
    "absolute_path_required",
  );
  const stateLower = stateRoot.toLowerCase(),
    workspaceLower = workspaceRoot.toLowerCase();
  assert(
    stateLower !== workspaceLower &&
      !stateLower.startsWith(workspaceLower + path.sep) &&
      !workspaceLower.startsWith(stateLower + path.sep),
    "workspace_state_overlap",
  );
  assert(
    path.parse(stateRoot).root.toLowerCase() ===
      path.parse(workspaceRoot).root.toLowerCase(),
    "workspace_volume_mismatch",
  );
  if (!standalone) {
    text(value.executable);
    text(value.codexHome);
    assert(path.isAbsolute(value.codexHome), "absolute_path_required");
    assert(
      path.isAbsolute(value.stateRoot) && path.isAbsolute(value.executable),
      "absolute_path_required",
    );
    strings(value.executableArgs);
  }
  assert(path.isAbsolute(value.stateRoot), "absolute_path_required");
  object(value.groups);
  object(value.profiles);
  object(value.templates);
  assert(value.unboundedExecution === undefined || value.unboundedExecution === true, "invalid_unbounded_execution");
  const unbounded = value.unboundedExecution === true;
  const neutral = { memoryBytes: 0, cpuUnits: 0, diskBytes: 0, exclusive: [] };
  const templates: TeamConfig["templates"] = {};
  assert(
    Object.keys(value.templates).length > 0,
    "resource_templates_required",
  );
  for (const [key, template] of Object.entries(value.templates)) {
    safeId(key);
    object(template);
    const min = parseDemand(unbounded && template.minimum === undefined ? neutral : template.minimum),
      max = parseDemand(unbounded && template.maximum === undefined ? neutral : template.maximum);
    for (const resource of ["memoryBytes", "cpuUnits", "diskBytes"] as const)
      assert(
        (unbounded || min[resource] > 0) && max[resource] >= min[resource],
        "invalid_resource_template",
      );
    assert(
      min.exclusive.every((x) => max.exclusive.includes(x)),
      "invalid_resource_template",
    );
    templates[key] = { minimum: min, maximum: max };
  }
  for (const [key, group] of Object.entries(value.groups)) {
    safeId(key);
    object(group);
    number(group.concurrency, 1, 64);
    assert(Number.isInteger(group.concurrency), "invalid_concurrency");
    number(group.cooldownMs, 10, 3600000);
    number(group.maxCooldownMs, group.cooldownMs, 86400000);
  }
  assert(Object.keys(value.groups).length > 0, "quota_cap_required");
  for (const [key, profile] of Object.entries(value.profiles)) {
    safeId(key);
    object(profile);
    text(profile.model);
    assert(profile.requireVerifiedTurns === undefined || profile.requireVerifiedTurns === true &&
      (backend?.provider ?? "codex") === "codex", "verified_turns_require_codex");
    assert(!standalone || backend?.provider === "none" || profile.sandbox === "danger-full-access" && profile.network === true, "standalone_policy_unsupported");
    assert(
      ["low", "medium", "high", "xhigh", "max", "ultra"].includes(String(profile.effort)),
      "invalid_effort",
    );
    assert(
      ["read-only", "workspace-write", "danger-full-access"].includes(
        String(profile.sandbox),
      ) && typeof profile.network === "boolean",
      "explicit_policy_required",
    );
    assert(
      profile.sandbox !== "danger-full-access" || profile.network === true,
      "full_access_has_network",
    );
  }
  if (!unbounded || value.observationMaxAgeMs !== undefined) number(value.observationMaxAgeMs, 100, 60000);
  if (!unbounded || value.maxTurnMs !== undefined) number(value.maxTurnMs, 100, 86400000);
  assert(!unbounded || !value.remoteWorkers && !value.artifactBackendFile && !value.workspacePolicyFile && !value.readWorkerFile,
    "unbounded_execution_local_only");
  if (value.remoteWorkers !== undefined) {
    object(value.remoteWorkers);
    for (const [key, worker] of Object.entries(value.remoteWorkers)) {
      safeId(key);
      assert(key !== "local", "reserved_worker_id");
      object(worker);
      text(worker.configFile);
      assert(path.isAbsolute(worker.configFile), "absolute_path_required");
      safeId(worker.peerId);
      assert(worker.peerId !== "controller", "invalid_worker_peer");
      assert(typeof worker.hostId === "string" && /^[a-f0-9]{32}$/.test(worker.hostId), "invalid_worker_host");
      assert(typeof worker.runtimeHash === "string" && /^[a-f0-9]{64}$/.test(worker.runtimeHash), "invalid_worker_runtime");
      assert(worker.disconnect === "cancel", "disconnect_policy_unsupported");
      assert(["stable-https", "temporary-test"].includes(String(worker.endpoint)), "explicit_endpoint_required");
    }
  }
  if (value.artifacts !== undefined) {
    object(value.artifacts);
    assert(value.artifacts.backend === "local", "artifact_backend_unsupported");
    number(value.artifacts.capacityBytes, 1024);
    number(value.artifacts.minimumFreeBytes, 0);
    number(value.artifacts.temporaryBytes, 1024);
    number(value.artifacts.maxTransferBytes, 1, 48 * 1024 * 1024);
    number(value.artifacts.warningRatio, 0.1, 0.99);
    if (value.artifacts.transportRoots !== undefined) {
      strings(value.artifacts.transportRoots);
      assert(value.artifacts.transportRoots.length <= 16 && value.artifacts.transportRoots.every((root) => path.isAbsolute(root)
        && path.parse(path.resolve(root)).root.toLowerCase() === path.parse(stateRoot).root.toLowerCase()
        && path.resolve(root) !== path.parse(path.resolve(root)).root), "invalid_transport_accounting_root");
    }
  }
  assert(!value.remoteWorkers || Object.keys(value.remoteWorkers).length === 0 || value.artifacts, "artifact_policy_required");
  for (const key of ["controlPlaneFile", "readWorkerFile", "artifactBackendFile", "commandPolicyFile", "privatePeerFile", "workspacePolicyFile"]) if (value[key] !== undefined) {
    text(value[key]); assert(path.isAbsolute(value[key]), "absolute_path_required");
  }
  if (value.nativeReaderIdleMs !== undefined) { number(value.nativeReaderIdleMs, 0, 60_000); assert(Number.isSafeInteger(value.nativeReaderIdleMs), "invalid_reader_idle_ms"); }
  return {
    teamId: value.teamId,
    stateRoot,
    workspaceRoot,
    codexHome: standalone ? stateRoot : path.resolve(value.codexHome as string),
    executable: standalone ? process.execPath : path.resolve(value.executable as string),
    ...(codexExecutableOverride ? { codexExecutableOverride } : {}),
    executableArgs: standalone ? [] : value.executableArgs as string[],
    ...(backend ? { backend } : {}),
    capacity: parseDemand(unbounded && value.capacity === undefined ? neutral : value.capacity),
    userReserve: parseDemand(unbounded && value.userReserve === undefined ? neutral : value.userReserve),
    observationMaxAgeMs: typeof value.observationMaxAgeMs === "number" ? value.observationMaxAgeMs : 0,
    groups: value.groups as TeamConfig["groups"],
    profiles: value.profiles as TeamConfig["profiles"],
    templates: unbounded ? templates : value.templates as TeamConfig["templates"],
    ...(typeof value.maxTurnMs === "number" ? { maxTurnMs: value.maxTurnMs } : {}),
    ...(unbounded ? { unboundedExecution: true as const } : {}),
    ...(value.remoteWorkers ? { remoteWorkers: value.remoteWorkers as NonNullable<TeamConfig["remoteWorkers"]> } : {}),
    ...(value.artifacts ? { artifacts: value.artifacts as unknown as ArtifactPolicy } : {}),
    ...(typeof value.controlPlaneFile === "string" ? { controlPlaneFile: value.controlPlaneFile } : {}),
    ...(typeof value.readWorkerFile === "string" ? { readWorkerFile: value.readWorkerFile } : {}),
    ...(typeof value.nativeReaderIdleMs === "number" ? { nativeReaderIdleMs: value.nativeReaderIdleMs } : {}),
    ...(typeof value.artifactBackendFile === "string" ? { artifactBackendFile: value.artifactBackendFile } : {}),
    ...(typeof value.commandPolicyFile === "string" ? { commandPolicyFile: value.commandPolicyFile } : {}),
    ...(typeof value.privatePeerFile === "string" ? { privatePeerFile: value.privatePeerFile } : {}),
    ...(typeof value.workspacePolicyFile === "string" ? { workspacePolicyFile: value.workspacePolicyFile } : {}),
  };
}
export async function scopedPath(root: string, input: string): Promise<string> {
  const target = path.resolve(root, input);
  const relative = path.relative(root, target);
  assert(
    relative !== ".." &&
      !relative.startsWith(`..${path.sep}`) &&
      !path.isAbsolute(relative),
    "path_outside_project",
  );
  let current = root;
  for (const part of relative.split(path.sep).filter(Boolean)) {
    current = path.join(current, part);
    assert(!(await lstat(current)).isSymbolicLink(), "reparse_path_rejected");
  }
  const resolved = await realpath(target);
  assert(
    resolved.toLowerCase() === target.toLowerCase(),
    "reparse_path_rejected",
  );
  return resolved;
}
export async function loadConfig(file: string): Promise<TeamConfig> {
  return parseConfig(await json(file));
}
export function taskWorkspacePath(workspaceRoot: string, workspaceId: string): string {
  assert(/^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/.test(workspaceId), "invalid_task_workspace_id");
  return path.resolve(workspaceRoot, "task-workspaces", workspaceId);
}
export async function lockRun(
  id: string,
  projectPath: string,
  contractPath: string,
  config: TeamConfig,
  adapterHash: string,
  taskWorkspaceId?: string,
): Promise<LockedRun> {
  safeId(id);
  const p: unknown = config.unboundedExecution ? JSON.parse(await readFile(projectPath, "utf8")) : await json<unknown>(projectPath);
  object(p);
  safeId(p.id);
  text(p.root);
  text(p.revision);
  strings(p.inputs);
  if (taskWorkspaceId !== undefined) {
    const workspace = taskWorkspacePath(config.workspaceRoot, taskWorkspaceId);
    assert(p.root === workspace, "task_workspace_root_mismatch");
    await assertArtifactPath(workspace, "directory");
  }
  const project: Project = {
    id: p.id,
    root: await realpath(p.root),
    revision: p.revision,
    inputs: p.inputs,
    ...(p.assetLockAuthority === "coordinator" ? { assetLockAuthority: "coordinator" as const } : {}),
  };
  assert(p.assetLockAuthority === undefined || p.assetLockAuthority === "coordinator", "asset_lock_authority_unsupported");
  const c = await json<unknown>(contractPath);
  object(c);
  safeId(c.id);
  assert(
    Array.isArray(c.tasks) && c.tasks.length > 0 && c.tasks.length <= 100,
    "invalid_tasks",
  );
  if (taskWorkspaceId !== undefined) assert(c.tasks.length === 1, "task_workspace_requires_single_local_task");
  const inputHashes: Record<string, string> = {};
  const tasks: Task[] = [];
  for (const t of c.tasks) {
    object(t);
    safeId(t.id);
    strings(t.dependsOn);
    if (t.peers !== undefined) {
      strings(t.peers);
      assert(t.peers.length <= 16 && new Set(t.peers).size === t.peers.length, "invalid_peers");
      t.peers.forEach(safeId);
    }
    text(t.promptFile);
    text(t.cwd);
    safeId(t.group);
    safeId(t.profile);
    safeId(t.template);
    assert(
      config.groups[t.group] && config.profiles[t.profile],
      "unknown_group_or_profile",
    );
    assert(
      ["worker", "planner", "verifier"].includes(String(t.role)),
      "invalid_role",
    );
    number(t.retries, 0, 5);
    assert(Number.isInteger(t.retries), "invalid_retries");
    if (t.steerTargets !== undefined) {
      strings(t.steerTargets);
      assert(t.steerTargets.length <= 16 && new Set(t.steerTargets).size === t.steerTargets.length, "invalid_steer_targets");
      t.steerTargets.forEach(safeId);
    }
    const cwd = await scopedPath(project.root, t.cwd);
    const template = config.templates[t.template];
    assert(template, "unknown_template");
    const demand = parseDemand(t.demand);
    assert(!demand.exclusive.some(key => key.startsWith("asset:")), "reserved_asset_lock_key");
    const assetLocks: string[] = [];
    if (t.assetLocks !== undefined) {
      strings(t.assetLocks);
      assert(project.assetLockAuthority === "coordinator" && t.assetLocks.length <= 32
        && t.assetLocks.every(key => /^[a-zA-Z0-9][a-zA-Z0-9._/-]{0,255}$/.test(key)
          && !key.split("/").some(part => !part || part === "." || part === "..")), "asset_lock_scope_rejected");
      assetLocks.push(...new Set(t.assetLocks.map(key => key.toLowerCase())));
    }
    if (t.execution !== undefined) {
      object(t.execution); safeId(t.execution.command);
      assert(Object.keys(t.execution).sort().join() === "command,disconnect,kind" && t.execution.kind === "closed-command"
        && ["cancel", "finish-local"].includes(String(t.execution.disconnect)) && config.commandPolicyFile
        && !(t.peers as string[] | undefined)?.length && demand.exclusive.length === 0 && assetLocks.length === 0 && t.role === "worker", "closed_command_scope_rejected");
      const commands = await loadTrustedCommands(config); assert(commands?.commands[t.execution.command], "trusted_command_missing");
    }
    if (t.worker !== undefined) {
      safeId(t.worker);
      assert(t.worker === "local" || config.remoteWorkers?.[t.worker], "unknown_worker");
    }
    assert(config.backend?.provider !== "none" || t.execution !== undefined || typeof t.worker === "string" && t.worker !== "local", "backend_execution_disabled");
    if (t.artifactBytes !== undefined) number(t.artifactBytes, 1);
    assert(!t.worker || t.worker === "local" || typeof t.artifactBytes === "number", "artifact_estimate_required");
    if (!config.unboundedExecution) for (const key of ["memoryBytes", "cpuUnits", "diskBytes"] as const)
      assert(
        demand[key] >= template.minimum[key] &&
          demand[key] <= template.maximum[key],
        "demand_outside_template",
      );
    assert(
      template.minimum.exclusive.every((x) => demand.exclusive.includes(x)) &&
        demand.exclusive.every((x) => template.maximum.exclusive.includes(x)),
      "demand_outside_template",
    );
    demand.exclusive.push(...assetLocks.map(asset => "asset:" + hash(project.id) + ":" + hash(asset)));
    assert(Array.isArray(t.evidence), "invalid_evidence");
    const evidence = t.evidence.map((e: unknown) => {
      object(e);
      safeId(e.id);
      text(e.file);
      assert(
        !path.isAbsolute(e.file) && !e.file.split(/[\\/]/).includes(".."),
        "invalid_evidence_path",
      );
      assert(typeof e.independent === "boolean", "invalid_independence");
      if (e.sha256 !== undefined)
        assert(
          typeof e.sha256 === "string" && /^[a-f0-9]{64}$/.test(e.sha256),
          "invalid_hash",
        );
      if (e.contains !== undefined) text(e.contains);
      return e as unknown as Obligation;
    });
    assert(
      new Set(evidence.map((e) => e.id)).size === evidence.length,
      "duplicate_obligation",
    );
    const localCodexOneShot = (config.backend?.provider ?? "codex") === "codex"
      && t.execution === undefined && (t.worker === undefined || t.worker === "local")
      && !(t.peers as string[] | undefined)?.length && !(t.steerTargets as string[] | undefined)?.length;
    if (t.ephemeral !== undefined) assert(t.ephemeral === true && localCodexOneShot, "ephemeral_session_scope_rejected");
    if (t.sessionPersistence !== undefined) assert(t.sessionPersistence === "retained" && !t.ephemeral && localCodexOneShot,
      "retained_session_scope_rejected");
    if (t.sessionTitle !== undefined) assert(t.sessionPersistence === "retained" && typeof t.sessionTitle === "string" &&
      t.sessionTitle.length > 0 && t.sessionTitle.length <= 240 && !/[\r\n\0]/.test(t.sessionTitle), "invalid_session_title");
    let taskSession: Task["taskSession"];
    if (t.taskSession !== undefined) {
      const binding = t.taskSession;
      object(binding);
      assert(t.sessionPersistence === "retained" && taskWorkspaceId !== undefined && t.retries === 0 &&
        Object.keys(binding).every(key => ["key", "role", "forbiddenThreadId", "predecessor", "planningHandoff", "retry"].includes(key)) &&
        typeof binding.key === "string" && /^[a-f0-9]{64}$/.test(binding.key) &&
        (binding.role === "developer" && (t.role === "worker" || t.role === "planner") && binding.forbiddenThreadId === undefined ||
         binding.role === "reviewer" && t.role === "verifier" && typeof binding.forbiddenThreadId === "string" &&
           binding.forbiddenThreadId.length > 0 && binding.forbiddenThreadId.length < 256), "invalid_task_session");
      const predecessor = binding.predecessor;
      if (predecessor !== undefined) {
        object(predecessor);
        assert(Object.keys(predecessor).filter(key => key !== "handoffTurnId").sort().join() === "operationId,threadId" &&
          typeof predecessor.operationId === "string" && /^[a-f0-9-]{36}$/.test(predecessor.operationId) &&
          typeof predecessor.threadId === "string" && /^[a-f0-9-]{36}$/.test(predecessor.threadId) &&
          (predecessor.handoffTurnId === undefined || binding.role === "reviewer" &&
            typeof predecessor.handoffTurnId === "string" && /^[a-f0-9-]{36}$/.test(predecessor.handoffTurnId)) &&
          predecessor.threadId !== binding.forbiddenThreadId, "invalid_task_session_predecessor");
      }
      const planningHandoff = binding.planningHandoff;
      if (planningHandoff !== undefined) {
        object(planningHandoff);
        assert(binding.role === "developer" && t.role === "worker" && !predecessor &&
          Object.keys(planningHandoff).sort().join() === "attemptId,operationId,planDigest,runId,sourceKey,threadId,turnId" &&
          [planningHandoff.sourceKey, planningHandoff.planDigest].every(value => typeof value === "string" && /^[a-f0-9]{64}$/.test(value)) &&
          planningHandoff.sourceKey !== binding.key &&
          [planningHandoff.operationId, planningHandoff.runId, planningHandoff.attemptId, planningHandoff.threadId,
            planningHandoff.turnId].every(value => typeof value === "string" && /^[a-f0-9-]{36}$/.test(value)),
        "invalid_task_session_planning_handoff");
      }
      const retry = binding.retry;
      if (retry !== undefined) {
        object(retry);
        assert(Object.keys(retry).sort().join() === "attemptId,nativeOperationId,operationId,recoveryId,threadId,turnId" &&
          [retry.attemptId, retry.operationId, retry.recoveryId, retry.threadId, retry.turnId].every(value => typeof value === "string" && /^[a-f0-9-]{36}$/.test(value)) &&
          typeof retry.nativeOperationId === "string" && /^sha256:[a-f0-9]{64}$/.test(retry.nativeOperationId) &&
          retry.threadId !== binding.forbiddenThreadId && t.role !== "planner" && !predecessor && !planningHandoff,
        "invalid_task_session_retry");
      }
      taskSession = { key: binding.key, role: binding.role, ...(binding.forbiddenThreadId && { forbiddenThreadId: binding.forbiddenThreadId }),
        ...(predecessor && { predecessor }), ...(planningHandoff && { planningHandoff }), ...(retry && { retry }) } as Task["taskSession"];
    }
    let structuredOutput: Task["structuredOutput"];
    if (t.structuredOutput !== undefined) {
      const output = t.structuredOutput;
      object(output);
      safeId(output.obligation);
      object(output.schema);
      const result = evidence.find(entry => entry.id === output.obligation);
      assert(Object.keys(output).filter(key => key !== "workspaceWrites").sort().join() === "obligation,schema" && result && localCodexOneShot,
      "structured_output_scope_rejected");
      assert(result.file.split(/[\\/]/).every(part => /^[A-Za-z0-9._-]+$/.test(part)
        && part !== "." && !part.endsWith(".") && !/^(?:con|prn|aux|nul|com[0-9]|lpt[0-9])(?:\.|$)/i.test(part)),
      "invalid_structured_output_path");
      assert(output.schema.type === "object" && output.schema.additionalProperties === false
        && Buffer.byteLength(canonical(output.schema)) <= 16 * 1024, "invalid_structured_output_schema");
      if (output.workspaceWrites !== undefined) assert(output.workspaceWrites === true && (t.ephemeral === true || t.sessionPersistence === "retained") &&
        t.role === "worker" && config.profiles[t.profile]!.sandbox === "workspace-write", "structured_output_scope_rejected");
      structuredOutput = { obligation: output.obligation, schema: output.schema,
        ...(output.workspaceWrites === true ? { workspaceWrites: true as const } : {}) };
    }
    if (taskSession) assert(structuredOutput && (t.role === "worker" || !structuredOutput.workspaceWrites), "invalid_task_session");
    const inputArtifacts: ArtifactInput[] = [];
    assert(
      t.inputArtifacts === undefined || Array.isArray(t.inputArtifacts),
      "invalid_artifact_inputs",
    );
    for (const binding of (t.inputArtifacts ?? []) as unknown[]) {
      object(binding);
      safeId(binding.task);
      safeId(binding.obligation);
      text(binding.destination);
      assert(
        !path.isAbsolute(binding.destination) &&
          !binding.destination.split(/[\\/]/).includes(".."),
        "invalid_artifact_destination",
      );
      inputArtifacts.push({
        task: binding.task,
        obligation: binding.obligation,
        destination: binding.destination,
      });
    }
    assert(
      new Set(inputArtifacts.map((x) => x.destination.toLowerCase())).size ===
        inputArtifacts.length,
      "duplicate_artifact_destination",
    );
    const promptFile = await scopedPath(project.root, t.promptFile);
    if (taskWorkspaceId !== undefined) await assertArtifactPath(promptFile, "file");
    inputHashes[promptFile] = (await hashArtifactFile(promptFile)).sha256;
    tasks.push({
      id: t.id,
      dependsOn: t.dependsOn,
      ...(t.peers ? { peers: t.peers as string[] } : {}),
      ...(t.steerTargets ? { steerTargets: t.steerTargets as string[] } : {}),
      ...(assetLocks.length ? { assetLocks } : {}),
      promptFile,
      cwd,
      group: t.group,
      profile: t.profile,
      template: t.template,
      inputArtifacts,
      role: t.role as Task["role"],
      demand,
      evidence,
      retries: t.retries,
      ...(t.worker ? { worker: t.worker as string } : {}),
      ...(t.artifactBytes ? { artifactBytes: t.artifactBytes as number } : {}),
      ...(t.execution ? { execution: t.execution as unknown as NonNullable<Task["execution"]> } : {}),
      ...(t.ephemeral === true ? { ephemeral: true as const } : {}),
      ...(t.sessionPersistence === "retained" ? { sessionPersistence: "retained" as const } : {}),
      ...(t.sessionTitle !== undefined ? { sessionTitle: t.sessionTitle as string } : {}),
      ...(taskSession ? { taskSession } : {}),
      ...(structuredOutput ? { structuredOutput } : {}),
    });
  }
  assert(
    new Set(tasks.map((t) => t.id)).size === tasks.length,
    "duplicate_task",
  );
  for (const task of tasks)
    assert(
      task.dependsOn.every(
        (dep) => tasks.some((t) => t.id === dep) && dep !== task.id,
      ),
      "invalid_dependency",
    );
  for (const task of tasks)
    assert((task.steerTargets ?? []).every(target => target !== task.id && tasks.some(other => other.id === target && !other.ephemeral && !other.structuredOutput)), "invalid_steer_scope");
  for (const task of tasks)
    assert((task.peers ?? []).every((peer) => peer !== task.id && tasks.some((other) => other.id === peer && other.peers?.includes(task.id))), "invalid_peer_scope");
  for (const task of tasks)
    for (const binding of task.inputArtifacts)
      assert(
        task.dependsOn.includes(binding.task) &&
          tasks
            .find((t) => t.id === binding.task)
            ?.evidence.some((e) => e.id === binding.obligation),
        "invalid_artifact_dependency",
      );
  for (const input of project.inputs) {
    const file = await scopedPath(project.root, input);
    assert((await stat(file)).isFile(), "input_not_file");
    if (taskWorkspaceId !== undefined) await assertArtifactPath(file, "file");
    inputHashes[file] = (await hashArtifactFile(file)).sha256;
  }
  const workerBindings: NonNullable<LockedRun["workerBindings"]> = {};
  for (const workerId of new Set(tasks.map((task) => task.worker).filter((worker): worker is string => !!worker && worker !== "local"))) {
    const worker = config.remoteWorkers![workerId]!;
    workerBindings[workerId] = { configFile: worker.configFile, sha256: hash(await readFile(worker.configFile)) };
  }
  const artifactBinding = (await loadArtifactAccess(config))?.binding;
  const commandBinding = (await loadTrustedCommands(config))?.binding;
  const privatePeerBinding = (await loadPrivatePeerConfig(config))?.binding;
  const workspace = await loadWorkspacePolicy(config), recipe = workspace?.policy.repositories[project.id];
  if (taskWorkspaceId !== undefined) {
    const task = tasks[0]!;
    assert(project.root === taskWorkspacePath(config.workspaceRoot, taskWorkspaceId), "task_workspace_root_mismatch");
    assert(task.cwd === project.root && (!task.worker || task.worker === "local") && !task.inputArtifacts.length && !recipe && !artifactBinding,
      "task_workspace_requires_single_local_task");
  }
  if (recipe) assert(/^[a-f0-9]{40}(?:[a-f0-9]{24})?$/.test(project.revision) && tasks.every(task => task.cwd === project.root), "workspace_exact_revision_required");
  return {
    id,
    project,
    contract: { id: c.id, tasks },
    configHash: hash(canonical(config)),
    sourceHash: hash(canonical({ revision: project.revision, inputHashes, workspaceRecipeHash: recipe ? workspaceRecipeHash(recipe) : undefined })),
    inputHashes,
    adapterHash,
    executableHash: await backendExecutableHash(config),
    createdAt: Date.now(),
    ...(Object.keys(workerBindings).length ? { workerBindings } : {}),
    ...(artifactBinding ? { artifactBinding } : {}),
    ...(commandBinding ? { commandBinding } : {}),
    ...(privatePeerBinding ? { privatePeerBinding } : {}),
    ...(workspace ? { workspaceBinding: workspace.binding } : {}),
    ...(recipe ? { workspaceRecipeHash: workspaceRecipeHash(recipe) } : {}),
    ...(taskWorkspaceId === undefined ? {} : { taskWorkspaceId }),
  };
}
export async function checkInputs(run: LockedRun): Promise<void> {
  for (const [file, expected] of Object.entries(run.inputHashes))
    assert((await hashArtifactFile(file)).sha256 === expected, "locked_input_changed");
}
export async function checkWorkerBindings(run: LockedRun): Promise<void> {
  for (const binding of Object.values(run.workerBindings ?? {}))
    assert(hash(await readFile(binding.configFile)) === binding.sha256, "locked_worker_identity_changed");
}
